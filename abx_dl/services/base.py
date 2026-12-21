"""Base service class for shared bus/service utilities."""

import asyncio
from pathlib import Path
from typing import ClassVar
from weakref import WeakKeyDictionary
from collections.abc import Awaitable, Callable

from abxbus import BaseEvent, EventBus

from ..events import (
    CrawlAbortEvent,
    CrawlPauseEvent,
    CrawlResumeAndRetryEvent,
    CrawlResumeAndSkipEvent,
    ProcessCompletedEvent,
    ProcessEvent,
    ProcessStartedEvent,
)


class ProcessExitedBeforeReadyError(RuntimeError):
    """A real background process failed before publishing readiness."""


def _log_tail(path: Path, limit: int = 4096) -> str:
    try:
        with path.open("rb") as log_file:
            log_file.seek(max(0, path.stat().st_size - limit))
            return log_file.read().decode(errors="replace").strip()
    except OSError:
        return ""


class BaseService:
    """Base class for services that share one EventBus."""

    LISTENS_TO: ClassVar[list[type[BaseEvent]]] = []
    EMITS: ClassVar[list[type[BaseEvent]]] = []

    def __init__(self, bus: EventBus):
        self.bus = bus


_last_running_event: WeakKeyDictionary[EventBus, str] = WeakKeyDictionary()


async def wait_for_crawl_resume(bus: EventBus) -> bool:
    """Gate scheduling on outer-runner intent; return True for whole-crawl abort.

    Read the latest control fact rather than clearing a per-hook pause flag.
    A newly spawned hook or a readiness notification must never consume Ctrl+C.
    Existing background hooks may flush logs while paused, but no next hook or
    cleanup phase starts until the user chooses. Abort releases every waiter so
    shutdown cannot deadlock behind the very pause the user is trying to exit.
    """
    while True:
        control = None
        # Every hook checks this gate repeatedly. Once a prefix is known to be
        # running, only later emissions can pause or abort it. An evicted cursor
        # naturally falls back to reading the whole retained history.
        previous = _last_running_event.get(bus)
        latest = next(reversed(bus.event_history), None)
        for event in reversed(bus.event_history.values()):
            if event.event_id == previous:
                break
            # Abort stays terminal even if a later Ctrl+C or resume was emitted.
            if event.event_type == "CrawlAbortEvent":
                return True
            if control is None and event.event_type in ("CrawlPauseEvent", "CrawlResumeAndRetryEvent", "CrawlResumeAndSkipEvent"):
                if isinstance(event, (CrawlPauseEvent, CrawlResumeAndRetryEvent, CrawlResumeAndSkipEvent)):
                    control = event
        if not isinstance(control, CrawlPauseEvent):
            if latest is not None:
                _last_running_event[bus] = latest
            return False
        # find() accepts exact event names or "*", not glob patterns. Once
        # paused, wait for the actual decision instead of repeatedly scanning
        # the entire hook-output history for every blocked scheduler. The
        # history checks above do not yield before this listener is installed.
        decision = await bus.find(
            "*",
            where=lambda event: isinstance(event, (CrawlAbortEvent, CrawlResumeAndRetryEvent, CrawlResumeAndSkipEvent)),
            past=False,
            future=True,
        )
        if decision is None:
            # Destroying the bus releases find() waiters without a decision;
            # shutdown must stop scheduling rather than act like a resume.
            return True


async def wait_for_process_start(bus: EventBus, command: ProcessEvent, timeout: float) -> ProcessStartedEvent | None:
    # ProcessService emits exactly one direct child for startup. A failure
    # before registration completes the command without a start. Normal
    # completion belongs to the started event, even for an instant exit.
    # Inspect this attempt's children before subscribing, without yielding:
    # retries have their own command and unrelated output can fill history.
    outcome = next(
        (child for child in command.event_children if isinstance(child, (ProcessStartedEvent, ProcessCompletedEvent))),
        None,
    )
    if outcome is None and timeout > 0:
        outcome = await bus.find(
            "*",
            event_parent_id=command.event_id,
            where=lambda child: isinstance(child, (ProcessStartedEvent, ProcessCompletedEvent)),
            past=False,
            future=timeout,
        )
    if isinstance(outcome, ProcessCompletedEvent) and timeout > 0:
        # Let completion observers persist the spawn failure before cleanup.
        await outcome.wait(timeout=timeout)
    return outcome if isinstance(outcome, ProcessStartedEvent) else None


async def wait_for_process_ready(
    started_event: ProcessStartedEvent,
    timeout: float,
    abort_requested: Callable[[], Awaitable[bool]] | None = None,
) -> None:
    """Wait for readiness, not for a successful ArchiveResult.

    Spawning an OS process does not mean it has installed its listeners or
    attached to Chrome. In short captures the scheduler can otherwise reach
    cleanup and kill a background hook before it has initialized. A live hook
    must write stdout only once the next hook may safely start; earlier
    diagnostics belong on stderr. Successful process exit also releases this
    barrier because there is no longer a live hook waiting to initialize.

    Read the actual stdout file, independently of JSONL parsing/event delivery
    (see 86174379). Requiring an ArchiveResult here would couple readiness to
    output production and encourage hooks to report success before capturing
    anything. Any stdout satisfies readiness; only ArchiveResultService owns
    result status, and this function must never promote it to succeeded.

    Readiness and display precedence are intentionally different contracts.
    Users need stderr progress while a hook is still initializing, but seeing
    "connecting" must not let dependent hooks run before that connection works.
    Conversely, the initial stdout readiness line must not pin the CLI's final
    summary to "started" after later diagnostics or an actual result arrive.
    LiveBusUI owns that presentation policy; do not change this barrier to make
    a progress row update, or merge stderr into stdout to make it visible.
    """
    hook_kind = "Background hook" if started_event.is_background else "Foreground hook"
    deadline = asyncio.get_running_loop().time() + timeout
    while asyncio.get_running_loop().time() < deadline:
        if abort_requested is not None and await abort_requested():
            return
        try:
            if started_event.stdout_file.stat().st_size > 0:
                return
        except FileNotFoundError:
            # Successful completion removes logs in a worker thread. Check
            # the process below even if its log disappears during readiness.
            pass

        if started_event.interruption_done is not None:
            # A deliberately stopped startup is a user decision, not a readiness
            # failure. Wait through skip/retry bookkeeping before advancing.
            await started_event.interruption_done.wait()
            return
        returncode = started_event.subprocess.returncode
        if returncode is not None:
            if not started_event.is_background or returncode == 0:
                return
            failure: type[RuntimeError] = ProcessExitedBeforeReadyError
            reason = f"exited before readiness (exit code {returncode})"
            break
        await asyncio.sleep(0.05)
    else:
        failure = RuntimeError
        reason = "did not become ready"

    # Collect diagnostics before cleanup removes the logs, including when
    # a hook stalls without exiting or writing its first stdout record.
    stdout = _log_tail(started_event.stdout_file)
    stderr = _log_tail(started_event.stderr_file)
    raise failure(
        "\n".join(
            part
            for part in (
                f"{hook_kind} {started_event.hook_name} {reason}",
                f"stdout:\n{stdout}" if stdout else "",
                f"stderr:\n{stderr}" if stderr else "",
                f"Logs: {started_event.stdout_file} {started_event.stderr_file}",
            )
            if part
        ),
    )


async def wait_for_process_completed(event: ProcessCompletedEvent | None, timeout: float | None) -> ProcessCompletedEvent | None:
    if event is None:
        return None
    await event.wait(timeout=timeout)
    await event.event_results_list()
    return event


async def wait_for_stopped_process(bus: EventBus, started: ProcessStartedEvent, timeout: float) -> None:
    # SIGTERM grace bounds the subprocess. Once it has exited, its owner
    # may still be draining stdout and inventorying files on a remote mount.
    # Join that exact task under the enclosing cleanup deadline. Shield it
    # so cancelling cleanup cannot interrupt persistence or its consumers.
    task = started._completion_task
    if started.subprocess.returncode is not None and task is not None:
        await asyncio.shield(task)
        return

    # Already settled attempts and processes still shutting down use the
    # recorded completion. Never infer success from an exit code alone.
    completed = await bus.find(ProcessCompletedEvent, event_parent_id=started.event_id, past=True, future=timeout)
    if completed is None:
        raise RuntimeError(f"Background hook {started.hook_name} did not complete")
    await wait_for_process_completed(completed, timeout)
