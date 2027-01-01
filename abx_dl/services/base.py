"""Base service class for shared bus/service utilities."""

import asyncio
import json
from pathlib import Path
from typing import Any, ClassVar
from weakref import WeakKeyDictionary

from abxbus import BaseEvent, EventBus
from abxbus.retry import retry

from ..events import (
    PROCESS_EXIT_SKIPPED,
    CrawlAbortEvent,
    CrawlPauseEvent,
    CrawlResumeAndRetryEvent,
    CrawlResumeAndSkipEvent,
    ProcessCompletedEvent,
    ProcessEvent,
    ProcessKillEvent,
    ProcessStartedEvent,
)


class ProcessExitedBeforeReadyError(RuntimeError):
    """A real background process failed before publishing readiness."""


def _log_tail(path: Path, limit: int = 4096) -> str:
    try:
        with path.open("rb") as log_file:
            log_file.seek(max(0, path.stat().st_size - limit))
            return log_file.read(limit).decode(errors="replace").strip()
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


_READY_RECORD_LIMIT = 4096
_READY_READ_SIZE = 64 * 1024


def process_ready_record(line: bytes | str) -> dict[str, Any] | None:
    """Recognize a small Process ready record, never infer readiness from progress."""
    if len(line) > _READY_RECORD_LIMIT or line.lstrip()[:1] not in (b"{", "{"):
        return None
    try:
        record = json.loads(line)
    except (ValueError, RecursionError):
        return None
    if isinstance(record, dict) and record.get("type") == "Process" and record.get("status") == "ready":
        return record
    return None


def _read_stdout(path: Path, offset: int) -> bytes:
    try:
        if path.stat().st_size > offset:
            with path.open("rb") as log:
                log.seek(offset)
                return log.read(_READY_READ_SIZE)
    except FileNotFoundError:
        # Completion may already have moved or removed the logs.
        pass
    return b""


# A nonblocking log read can fail before returning any bytes. Reuse the
# same offset and the hook's remaining readiness budget on every attempt.
@retry(max_attempts=2, retry_on_errors=(BlockingIOError, InterruptedError))
async def _read_ready_output(path: Path, offset: int) -> bytes:
    return await asyncio.to_thread(_read_stdout, path, offset)


async def wait_for_process_ready(
    started_event: ProcessStartedEvent,
    timeout: float,
    command: ProcessEvent | None = None,
    *,
    bus: EventBus | None = None,
    stop: asyncio.Event | None = None,
) -> None:
    """Wait for the hook to install listeners or hand off finite work.

    Read LF-framed Process records independently of event delivery (86174379).
    Diagnostics and ArchiveResults can arrive before readiness. A successful or
    skipped exit also releases the barrier. ArchiveResultService owns results.
    """
    offset = 0
    pending = b""
    hook_kind = "Background hook" if started_event.is_background else "Foreground hook"
    deadline = asyncio.get_running_loop().time() + timeout
    while asyncio.get_running_loop().time() < deadline:
        if (stop and stop.is_set()) or (command and command.force_stop_requested):
            return
        # A background retry is owned by the process reader after its event
        # handler returned. Only the service still has access to the bus.
        if bus is not None and await wait_for_crawl_resume(bus):
            return
        if started_event.interruption_done is not None:
            # A deliberately stopped startup is a user decision, not a readiness
            # failure. Wait through skip/retry bookkeeping before advancing.
            await started_event.interruption_done.wait()
            return
        returncode = started_event.subprocess.returncode
        if returncode is not None and (not started_event.is_background or returncode in (0, PROCESS_EXIT_SKIPPED)):
            return
        if started_event._reported_ready:
            return
        try:
            async with asyncio.timeout_at(deadline):
                chunk = await _read_ready_output(started_event.stdout_file, offset)
        except TimeoutError:
            failure = RuntimeError
            reason = "did not become ready"
            break
        if chunk:
            offset += len(chunk)
            lines = (pending + chunk).split(b"\n")
            # Keep one byte over the limit so a suffix of a long diagnostic
            # can never be mistaken for a new record on the next read.
            pending = lines.pop()[: _READY_RECORD_LIMIT + 1]
            if any(process_ready_record(line) is not None for line in lines):
                started_event._reported_ready = True
                return
            if len(chunk) == _READY_READ_SIZE:
                continue
        if started_event._reported_ready:
            return
        if returncode is not None:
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


async def stop_process(cleanup: BaseEvent, started: ProcessStartedEvent, grace: float) -> list[Exception]:
    """Stop one hook and let its completion listeners finish even if a kill listener fails."""
    errors = []
    timeout = grace + 10.0
    try:
        kill = cleanup.emit(
            ProcessKillEvent(
                plugin_name=started.plugin_name,
                hook_name=started.hook_name,
                pid=started.pid,
                grace_period=grace,
                event_timeout=timeout,
            ),
        )
        await kill.now()
        await kill.event_results_list()
    except Exception as error:
        errors.append(error)
    try:
        await wait_for_stopped_process(cleanup.bus, started, timeout)
    except Exception as error:
        errors.append(error)
    return errors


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
