"""ProcessService — owns hook subprocess execution and raw process events."""

import asyncio
import contextvars
import logging
import os
import re
import signal
import shutil
import sys
import tempfile
import select
import time
from concurrent.futures import Future, ThreadPoolExecutor
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass, field
from pathlib import Path
from threading import Lock
from typing import BinaryIO, ClassVar, Literal, TextIO
from collections import defaultdict
from collections.abc import Awaitable, Callable

import click
import psutil
from abxbus import BaseEvent, EventBus
from abxpkg.cli import resolve_script_exec

from ..events import (
    PROCESS_EXIT_SKIPPED,
    CrawlAbortEvent,
    CrawlCleanupEvent,
    CrawlEvent,
    CrawlPauseEvent,
    CrawlResumeAndRetryEvent,
    CrawlResumeAndSkipEvent,
    ProcessCompletedEvent,
    ProcessEvent,
    ProcessKillEvent,
    ProcessStartedEvent,
    ProcessStdoutEvent,
    ProcessStderrEvent,
    SnapshotCleanupEvent,
    SnapshotEvent,
)
from ..execution import plugin_process_env
from ..models import Process, now_iso, write_jsonl
from ..output_files import OutputFile, iter_output_paths, scan_output_files
from ..process_utils import (
    GRACEFUL_SHUTDOWN_TIMEOUT,
    graceful_kill_by_pid_file,
    graceful_kill_process,
    validate_pid_file,
    write_pid_file_with_mtime,
    _send_signal,
)
from .base import BaseService, process_ready_record, wait_for_crawl_resume, wait_for_process_ready, wait_for_process_start

ProcessStatus = Literal["succeeded", "failed", "skipped"]


def interrupted_hook_prompt_text(hook_name: str) -> str:
    return (
        f"Interrupted {hook_name}. Choose what to do next:\n"
        "  Enter: continue and skip the aborted hook\n"
        "  r: continue and retry the aborted hook\n"
        "  a or Ctrl+C: exit now and abort the whole crawl\n"
        "Choice [skip]: "
    )


STDOUT_POLL_INTERVAL = 0.05
# Upper bound for polling a hook that has gone quiet; see _stream_output.
STDOUT_IDLE_POLL_INTERVAL = 0.5
# Local process logs and RSS guards must not queue behind archive filesystem
# work: enough blocked remote index appends can occupy every default worker,
# hiding completed hook output and delaying memory enforcement. Keep their
# workers separate too: a PID census or a wait for killed descendants must
# never hold up the final stdout drain of every other hook in the process.
_PROCESS_MEMORY_EXECUTOR = ThreadPoolExecutor(max_workers=1, thread_name_prefix="abx-process-memory")
_PROCESS_OUTPUT_EXECUTOR = ThreadPoolExecutor(max_workers=1, thread_name_prefix="abx-process-output")
SHELL_SIGNAL_STDERR_RE = re.compile(r"(?:Terminated|Killed):\s*(\d+)")
POLITE_CLEANUP_SIGNAL_EXIT_CODES = {
    -signal.SIGINT,
    -signal.SIGTERM,
    128 + signal.SIGINT,
    128 + signal.SIGTERM,
}


def _hook_child_identity(
    *,
    real_uid: int | None = None,
    effective_uid: int | None = None,
    effective_gid: int | None = None,
) -> tuple[int, int] | None:
    """Return the permanent identity needed by a mixed-root hook child."""

    real_uid = os.getuid() if real_uid is None else real_uid
    effective_uid = os.geteuid() if effective_uid is None else effective_uid
    effective_gid = os.getegid() if effective_gid is None else effective_gid
    if real_uid == 0 and effective_uid != 0:
        return effective_uid, effective_gid
    return None


def _permanently_drop_child_privileges(uid: int, gid: int) -> Callable[[], None]:
    def drop_privileges() -> None:
        if os.getuid() == 0 and os.geteuid() != 0:
            os.seteuid(0)
        os.setgroups([gid])
        os.setgid(gid)
        os.setuid(uid)

    return drop_privileges


@dataclass
class _OutputStreamState:
    pending_line: str = ""
    stop_requested: asyncio.Event = field(default_factory=asyncio.Event)
    memory_error: str = ""
    exited: float = 0
    timings: dict[str, float] = field(default_factory=lambda: defaultdict(float))

    def elapsed(self, phase: str, start: float, end: float) -> None:
        # A read or consumer may already be running when the child exits.
        # Attribute only the part that delayed completion.
        if self.exited and end > self.exited:
            self.timings[phase] += end - max(start, self.exited)


@dataclass
class _HookMemoryCheck:
    event: ProcessStartedEvent
    limit: int
    minimum_free: int
    stream: _OutputStreamState
    first_sample: asyncio.Future[None]
    in_flight: asyncio.Future[None] | None = None
    error: Exception | None = None


def _processes_by_parent() -> dict[int, list[int]]:
    parents: dict[int, list[int]] = defaultdict(list)
    if sys.platform.startswith("linux"):
        # Read only the parent edge from each kernel stat entry. Creating a
        # psutil Process for every unrelated PID before walking the owned trees
        # would do additional identity reads unrelated to the guard.
        with os.scandir(psutil.PROCFS_PATH) as entries:
            for entry in entries:
                if not entry.name.isdecimal():
                    continue
                try:
                    # procfs supplies this record in one read. Avoid building
                    # Path and buffered stream objects for every PID on the host.
                    with open(entry.path + "/stat", "rb", buffering=0) as stream:
                        stat = stream.read()
                    _state, ppid, _rest = stat.rpartition(b") ")[2].split(None, 2)
                    parents[int(ppid)].append(int(entry.name))
                except (OSError, ValueError):
                    continue
    else:
        for process in psutil.process_iter():
            try:
                parents[process.ppid()].append(process.pid)
            except psutil.Error:
                continue
    return parents


if sys.platform == "darwin":
    import ctypes

    # libproc can enumerate one parent's immediate children directly. A
    # process_iter census queries every unrelated process on the Mac multiple
    # times, even when a new hook has no children at all.
    _proc_listchildpids = ctypes.CDLL(None, use_errno=True).proc_listchildpids
    _proc_listchildpids.argtypes = (ctypes.c_int, ctypes.c_void_p, ctypes.c_int)
    _proc_listchildpids.restype = ctypes.c_int


def _owned_descendants(process: psutil.Process, parents: dict[int, list[int]] | None) -> list[psutil.Process]:
    children: list[psutil.Process] = []
    pending = [process]
    seen = {process.pid}
    while pending:
        parent = pending.pop()
        if parents is not None:
            pids = parents.get(parent.pid, [])
        elif sys.platform == "darwin":
            buffer = (ctypes.c_int * 16)()
            # libproc takes bytes but returns a PID count. A full buffer may
            # be truncated, so grow it before checking the identities below.
            while True:
                ctypes.set_errno(0)
                count = _proc_listchildpids(parent.pid, buffer, ctypes.sizeof(buffer))
                if count < 0 or (not count and ctypes.get_errno()):
                    return process.children(recursive=True)
                if count < len(buffer):
                    break
                buffer = (ctypes.c_int * (2 * len(buffer)))()
            pids = buffer[:count]
        else:
            return process.children(recursive=True)
        for pid in pids:
            if pid in seen:
                continue
            try:
                # process_iter may retain objects across samples. The parent
                # map is only a lead; refresh every candidate's identity and
                # edge before charging memory or allowing a signal.
                child = psutil.Process(pid)
                if child.create_time() < parent.create_time() or child.ppid() != parent.pid or not parent.is_running():
                    continue
            except psutil.Error:
                continue
            seen.add(pid)
            children.append(child)
            pending.append(child)
    return children


def _available_memory() -> tuple[int, str]:
    """Return RAM headroom under both host and visible cgroup v2 limits."""
    available, scope = psutil.virtual_memory().available, "Host"
    root = Path("/sys/fs/cgroup")
    paths = [root]
    try:
        for line in Path("/proc/self/cgroup").read_text().splitlines():
            if line.startswith("0::"):
                current = root / line[3:].lstrip("/")
                if current.is_dir() and current.is_relative_to(root):
                    paths = [current, *[parent for parent in current.parents if parent.is_relative_to(root)]]
                break
    except OSError:
        pass
    for path in paths:
        try:
            limit = (path / "memory.max").read_text().strip()
            if limit == "max":
                continue
            used = int((path / "memory.current").read_text())
            stats = dict(line.split() for line in (path / "memory.stat").read_text().splitlines())
            # Clean file cache is reclaimable; dirty/writeback pages still
            # need I/O before that space can protect a growing hook process.
            cache = max(
                0,
                int(stats.get("active_file", 0))
                + int(stats.get("inactive_file", 0))
                - int(stats.get("file_dirty", 0))
                - int(stats.get("file_writeback", 0)),
            )
            headroom = max(0, int(limit) - max(0, used - cache))
            if headroom < available:
                available, scope = headroom, "Container"
        except (OSError, ValueError):
            continue
    return available, scope


def _kill_owned_hook_tree(event: ProcessStartedEvent, process: psutil.Process, children: list[psutil.Process]) -> bool | None:
    # Exec can change argv after spawn; use the subprocess handle and PID start time.
    if event.subprocess.returncode is not None or not process.is_running() or not validate_pid_file(event.pid_file, []):
        return None
    signalled = _send_signal(event.pid, signal.SIGKILL)
    # Chromium and some other tools start their own sessions. Retained child
    # identities keep these signals scoped even if a process has been reaped.
    for child in reversed(children):
        try:
            child.kill()
        except psutil.Error:
            continue
    return signalled


def _wait_for_killed_descendants(descendants: list[psutil.Process]) -> None:
    # SIGKILL delivery is asynchronous. The leader can exit before a child
    # finishes kernel I/O. Leave reaping to their subprocess owners.
    # wait_procs() competes with asyncio's child watcher for exit statuses.
    # Keep this non-reaping observation even after the temporary psutil
    # 7.2.2 exclusion is removed: its upstream pidfd/EINVAL fix does not make
    # two independent waiters safe. Only the subprocess owner may reap.
    deadline = time.monotonic() + 1.0
    while descendants:
        running = []
        for child in descendants:
            try:
                if child.is_running() and child.status() != psutil.STATUS_ZOMBIE:
                    running.append(child)
            except psutil.NoSuchProcess:
                pass
        remaining = deadline - time.monotonic()
        if not running or remaining <= 0:
            break
        descendants = running
        time.sleep(min(0.01, remaining))


def _enforce_memory_limit(
    event: ProcessStartedEvent,
    limit: int,
    minimum_free: int = 0,
    *,
    killed: list[psutil.Process],
    parents: dict[int, list[int]] | None = None,
) -> str:
    """Best-effort bound for an owned hook tree, not an OS allocation limit."""
    if not event.pid or event.subprocess.returncode is not None:
        return ""
    # The live subprocess handle and start-time PID file establish ownership.
    # Its argv legitimately changes while abxpkg execs the hook interpreter.
    if not validate_pid_file(event.pid_file, []):
        return ""
    try:
        process = psutil.Process(event.pid)
        children = _owned_descendants(process, parents)
        used = process.memory_info().rss
        for child in children:
            try:
                used += child.memory_info().rss
            except psutil.Error:
                continue
        reason = ""
        if limit > 0 and used > limit:
            reason = f"Hook memory limit exceeded: {event.hook_name} used {used} RSS bytes (limit {limit})"
        elif minimum_free > 0 and used >= 256 * 1024**2:
            # Shared Chrome legitimately needs multiple GB, so its fixed cap is
            # optional. It must still yield before exhausting the container or
            # the host alongside other services. Only stop substantial
            # owned trees: killing tiny monitors would recover little memory and
            # needlessly lose independent outputs. Reuse normal failure cleanup.
            available, scope = _available_memory()
            if available < minimum_free:
                reason = f"{scope} memory headroom {available} bytes below reserve {minimum_free}: {event.hook_name} used {used} RSS bytes"
        if not reason:
            return ""
        # The normal browser flush grace cannot contain memory growth. A
        # leader signal can miss while this verified tree still has children.
        if _kill_owned_hook_tree(event, process, children) is None:
            return ""
        killed.extend(children)
        return reason
    except (psutil.Error, OSError):
        return ""


def _enforce_memory_limits(checks: list[_HookMemoryCheck]) -> list[str | Exception]:
    # All active hooks in a pass see the same current parent census. A quiet
    # hook already known to use little RSS needs its check, not a second walk
    # of every PID on the host before almost the same set of checks.
    try:
        shared = sys.platform.startswith("linux") or (sys.platform != "darwin" and len(checks) > 1)
        parents = _processes_by_parent() if shared else None
    except (OSError, psutil.Error):
        # Without a readable process table these checks have no sample, just
        # like a failed children() call in the single-hook guard.
        return [""] * len(checks)
    results: list[str | Exception] = []
    killed: list[psutil.Process] = []
    for check in checks:
        try:
            results.append(_enforce_memory_limit(check.event, check.limit, check.minimum_free, killed=killed, parents=parents))
        except Exception as error:
            results.append(error)
    # Signal every over-limit tree before waiting once for the whole pass.
    # Wait for hook subprocesses to exit before scanning their output.
    if killed:
        _wait_for_killed_descendants(killed)
    return results


# Concurrent snapshots can use separate event loops but share the same PID
# namespace. Collect only checks already waiting when the memory worker starts.
# A hook arriving during a census must get a fresh one that includes its PID.
_memory_batch_lock = Lock()
_pending_checks: list[_HookMemoryCheck] = []
_pending_results: Future[list[str | Exception]]


def _sample_pending_checks() -> list[str | Exception]:
    with _memory_batch_lock:
        batch = _pending_checks.copy()
        _pending_checks.clear()
    return _enforce_memory_limits(batch)


async def _sample_memory_checks(checks: list[_HookMemoryCheck]) -> list[str | Exception]:
    global _pending_results
    with _memory_batch_lock:
        start = len(_pending_checks)
        if not start:
            _pending_results = _PROCESS_MEMORY_EXECUTOR.submit(_sample_pending_checks)
        _pending_checks.extend(checks)
        future = _pending_results
    # Cancelling one snapshot must not cancel the other snapshots' guard.
    results = await asyncio.shield(asyncio.wrap_future(future))
    return results[start : start + len(checks)]


def _open_process_spawn_files(
    stdout_file: Path,
    stderr_file: Path,
    reader_stack: ExitStack,
) -> tuple[ExitStack, BinaryIO, TextIO, TextIO, TextIO]:
    spawn_stack = ExitStack()
    try:
        out_fh = spawn_stack.enter_context(stdout_file.open("wb"))
        err_fh = spawn_stack.enter_context(stderr_file.open("w"))
        stdout_reader = reader_stack.enter_context(stdout_file.open(errors="replace"))
        stderr_reader = reader_stack.enter_context(stderr_file.open(errors="replace"))
    except Exception:
        spawn_stack.close()
        raise
    return spawn_stack, out_fh, err_fh, stdout_reader, stderr_reader


def _process_status(exit_code: int) -> ProcessStatus:
    """Normalize process exit codes into ArchiveResult-compatible statuses."""
    if exit_code == 0:
        return "succeeded"
    if exit_code == PROCESS_EXIT_SKIPPED:
        return "skipped"
    return "failed"


def _preserve_process_logs(output_dir: Path, *log_files: Path) -> None:
    try:
        # An object-store mount can forget an empty plugin directory while
        # the hook runs. Never recreate a deleted snapshot or its parents.
        output_dir.mkdir(exist_ok=True)
        for log_file in log_files:
            if log_file.exists():
                shutil.move(str(log_file), str(output_dir / log_file.name))
    except OSError:
        # The process has already exited. Keep unmoved logs locally and let
        # ProcessCompletedEvent release cleanup and record the real exit code.
        logging.getLogger(__name__).exception("Could not archive process logs in %s, retaining local logs %s", output_dir, log_files)


def _process_command(event: ProcessEvent) -> list[str]:
    return [event.hook_path, *event.hook_args]


@contextmanager
def _default_sigint_during_prompt():
    """Let the synchronous terminal owner's prompt turn SIGINT into abort.

    Add's supervisor transport normally queues SIGINT until its XML-RPC call
    finishes. While reading a choice there is no request to protect: a second
    SIGINT must cancel the input wait immediately instead of sitting in that
    queue. asyncio.run translates this cancellation to KeyboardInterrupt, which
    the adapter converts to an abort answer. Always restore the transport's
    handler afterward. Async terminal owners use the shared controller directly
    and never enter this temporary synchronous-adapter signal context.
    """
    try:
        previous = signal.signal(signal.SIGINT, signal.default_int_handler)
    except (ValueError, OSError):
        # Not on the main thread, or signals unavailable — leave handler alone.
        yield
        return
    try:
        yield
    finally:
        try:
            signal.signal(signal.SIGINT, previous)
        except (ValueError, OSError):
            pass


class ProcessService(BaseService):
    """Runs hook subprocesses and emits only process-level lifecycle events.

    ProcessService recognizes Process readiness and leaves result records to consumers.

    1. spawn the subprocess for a ``ProcessEvent``
    2. emit ``ProcessStartedEvent`` with the live subprocess handle and file paths
    3. stream stdout into ``ProcessStdoutEvent`` lines
    4. wait for exit or kill
    5. emit ``ProcessCompletedEvent``

    Embedders may project the final child environment with ``env_filter``;
    the parent environment and standalone defaults remain unchanged.

    Background ProcessEvent handlers return after spawn; a retained completion
    task owns each subprocess and its logs until it exits. The outer controller
    handles terminal intent independently of both foreground and background
    completion. No hook or per-hook waiter decides when to read user input.
    """

    LISTENS_TO: ClassVar[list[type[BaseEvent]]] = [
        CrawlPauseEvent,
        CrawlAbortEvent,
        ProcessEvent,
        ProcessKillEvent,
    ]
    EMITS: ClassVar[list[type[BaseEvent]]] = [
        CrawlAbortEvent,
        CrawlResumeAndRetryEvent,
        CrawlResumeAndSkipEvent,
        ProcessStartedEvent,
        ProcessStdoutEvent,
        ProcessStderrEvent,
        ProcessCompletedEvent,
        ProcessKillEvent,
    ]

    # Embedders can consume bulk records from disk. This only selects live
    # events: the process log and ProcessCompletedEvent retain every line.
    stdout_filter: Callable[[str], bool] | None = None

    def __init__(
        self,
        bus: EventBus,
        *,
        emit_jsonl: bool,
        interactive_tty: bool,
        interrupted_hook_prompt: Callable[[str], Awaitable[Literal["abort", "retry", "skip"]]] | None = None,
        env_filter: Callable[[dict[str, str]], dict[str, str]] | None = None,
    ):
        self.emit_jsonl = emit_jsonl
        self.interactive_tty = interactive_tty
        self.interrupted_hook_prompt = interrupted_hook_prompt
        self.env_filter = env_filter
        self._abort_signal = asyncio.Event()
        self._cleanup_abort = asyncio.Event()
        self._interrupt_task: asyncio.Task[None] | None = None
        self._active_hooks: dict[str, tuple[ProcessEvent, ProcessStartedEvent]] = {}
        self._interrupt_choices: dict[str, asyncio.Future[str]] = {}
        self._abort: CrawlAbortEvent | None = None
        self._active_process_event_tasks: dict[str, asyncio.Task[Process | None]] = {}
        self._background_completion_tasks: set[asyncio.Task[Process | None]] = set()
        self._shutdown_hook_ids: set[str] = set()
        self._completed_process_event_ids: set[str] = set()
        self._memory_checks: dict[str, _HookMemoryCheck] = {}
        self._memory_check_wakeup = asyncio.Event()
        self._memory_check_task: asyncio.Task[None] | None = None
        super().__init__(bus)
        self.bus.on(CrawlPauseEvent, self.on_CrawlPauseEvent)
        self.bus.on(CrawlAbortEvent, self.on_CrawlAbortEvent)
        self.bus.on(ProcessEvent, self.on_ProcessEvent)
        self.bus.on(ProcessKillEvent, self.on_ProcessKillEvent)

    async def wait_for_background_completions(self) -> None:
        """Finish owned hook readers and completion events before bus teardown."""

        while self._background_completion_tasks:
            results = await asyncio.gather(*tuple(self._background_completion_tasks), return_exceptions=True)
            for result in results:
                if isinstance(result, BaseException):
                    raise result

    async def stop(self) -> None:
        """Stop owned hooks and finish their facts before the host destroys the bus."""

        # Cancelling an outer event waiter does not await its shielded process
        # owner. Keep the bus alive until those owners have delivered completion;
        # an idle timeout followed by destroy loses real exit facts. The existing
        # takeover event also releases paused schedulers without sealing a crawl.
        # Capture before control delivery: callbacks discard finished owners,
        # including failed ones whose errors the host must still receive.
        owners = set(self._active_process_event_tasks.values())
        background = set(self._background_completion_tasks)
        # An ordinary completed crawl is not an ownership loss. Only live
        # producers or a pending prompt need a control event to unblock them.
        if not owners and not background and not self.interrupt_in_progress:
            return
        results: list[object] = []
        if not self.abort_requested:
            try:
                abort = await self.bus.emit(CrawlAbortEvent(user_initiated=False)).now()
                await abort.event_results_list()
            except Exception as error:
                results.append(error)
        owners.update(self._active_process_event_tasks.values())
        results.extend(await asyncio.gather(*owners, return_exceptions=True))
        background.update(self._background_completion_tasks)
        # Even a foreground consumer failure must not skip recorder shutdown.
        # Retain the background tasks here because their callbacks remove them
        # from the service once finished, including when a consumer failed.
        results.extend(await asyncio.gather(self.stop_background_hooks(), *background, return_exceptions=True))
        errors = [result for result in results if isinstance(result, BaseException) and not isinstance(result, asyncio.CancelledError)]
        if errors:
            error = errors[0]
            for other in errors[1:]:
                if other is not error:
                    error.add_note(f"Process shutdown also failed: {other}")
            raise error

    async def stop_background_hooks(self) -> None:
        """Stop remaining owned background hooks and record their completions."""

        running = [
            (event, started)
            for event, started in tuple(self._active_hooks.values())
            if event.is_background and started.subprocess.returncode is None
        ]
        self._shutdown_hook_ids.update(event.event_id for event, _ in running)
        await asyncio.gather(
            *(
                self.bus.emit(
                    ProcessKillEvent(
                        event_parent_id=started.event_id,
                        plugin_name=started.plugin_name,
                        hook_name=started.hook_name,
                        pid=started.pid,
                        grace_period=min(float(started.timeout), GRACEFUL_SHUTDOWN_TIMEOUT),
                    ),
                ).now()
                for _, started in running
            ),
        )
        await self.wait_for_background_completions()

    # ── Event handlers ──────────────────────────────────────────────────────

    @staticmethod
    async def read_interrupt_choice(
        hook_name: str,
        *,
        render: bool = True,
        is_active: Callable[[], bool] | None = None,
        on_abort: Callable[[], None] | None = None,
    ) -> Literal["abort", "retry", "skip"] | None:
        """Read one decision in the outer terminal without blocking its loop.

        Standalone abx-dl and direct ArchiveBox run own both terminal and event
        loop: background completion must keep rendering ABOVE the live prompt.
        Supervised add uses the same reader from its synchronous transport loop.
        Raw Ctrl+C is a byte here; an OS SIGINT still reaches the outer controller
        (or the synchronous adapter below). Hooks never inherit terminal input.
        """
        import termios
        import tty

        with ExitStack() as terminal:
            input_fd = sys.stdin.fileno() if sys.stdin.isatty() else terminal.enter_context(open("/dev/tty")).fileno()
            old_settings = termios.tcgetattr(input_fd)
            terminal.callback(termios.tcsetattr, input_fd, termios.TCSADRAIN, old_settings)
            # The UI may already have displayed the prompt (especially across
            # add's worker/parent boundary). TCSAFLUSH, used by click's helper,
            # discards an Enter or r typed in that interval and appears frozen.
            # Preserve queued input when entering raw mode; users should never
            # need to wait for an invisible terminal-mode transition.
            tty.setraw(input_fd, when=termios.TCSANOW)
            # Keep background rows' newlines anchored at column zero while
            # waiting for a key; raw mode normally clears output processing too.
            settings = termios.tcgetattr(input_fd)
            settings[1] |= termios.OPOST | termios.ONLCR
            termios.tcsetattr(input_fd, termios.TCSANOW, settings)
            if render:
                click.echo("\n" + interrupted_hook_prompt_text(hook_name), nl=False, err=True)
            while True:
                if is_active is not None and not is_active():
                    return None
                if not select.select([input_fd], [], [], 0)[0]:
                    await asyncio.sleep(0.05)
                    continue
                choice = os.read(input_fd, 1).decode("utf-8", errors="replace")
                if render:
                    click.echo("", err=True)
                if not choice or choice in ("\x03", "\x04", "1", "a", "A"):
                    # Record the decision at the keypress, before restoring
                    # terminal mode or returning to a caller that may await
                    # cleanup. The next OS SIGINT must already mean force exit.
                    if on_abort is not None:
                        on_abort()
                    return "abort"
                if choice in ("\r", "\n", "3", "s", "S"):
                    return "skip"
                if choice in ("2", "r", "R"):
                    return "retry"
                if render:
                    click.echo("Press Enter to skip, r to retry, or a/Ctrl+C to abort.", err=True)
                    click.echo("Choice [skip]: ", nl=False, err=True)

    @staticmethod
    def on_InterruptedHookPrompt(
        hook_name: str,
        *,
        render: bool = True,
        is_active: Callable[[], bool] | None = None,
        on_abort: Callable[[], None] | None = None,
    ) -> Literal["abort", "retry", "skip"] | None:
        """Synchronous adapter for add's supervisor/log transport, not hook code.

        The transport normally queues SIGINT at safe XML-RPC boundaries. While
        reading input it must instead turn a second SIGINT into an abort answer.
        Restoring the prior handler afterward preserves safe RPC transport and
        takeover semantics. Prompt liveness checks must not perform XML-RPC here.
        """
        try:
            with _default_sigint_during_prompt():
                return asyncio.run(ProcessService.read_interrupt_choice(hook_name, render=render, is_active=is_active, on_abort=on_abort))
        except (EOFError, KeyboardInterrupt, click.Abort):
            if on_abort is not None:
                on_abort()
            return "abort"

    async def on_CrawlPauseEvent(self, event: CrawlPauseEvent) -> None:
        """One outer-runner controller owns every Ctrl+C, including idle gaps.

        Signals are user intent, not subprocess I/O. Never require a foreground
        hook to notice a flag: the runner may be installing, awaiting background
        readiness, or between hooks. The pause fact gates scheduling immediately;
        stopping a selected hook and reading the answer happen independently.
        A second interrupt always aborts, even before the prompt is displayed.
        """
        if self.abort_requested:
            return
        if not self.interactive_tty or (self._interrupt_task is not None and not self._interrupt_task.done()):
            await self.bus.emit(CrawlAbortEvent()).now()
            return
        # Detached from the short signal-event handler, just like background
        # process completion. Human input has no hook/event execution deadline.
        self._interrupt_task = asyncio.create_task(self._handle_interrupt(), context=contextvars.Context())

    async def _handle_interrupt(self) -> None:
        choice_future = None
        try:
            active = [pair for pair in self._active_hooks.values() if pair[1].subprocess.returncode is None]
            # Foreground work is the scheduling barrier the user is most likely
            # waiting for. With only background work, stop the most recently
            # started hook. This selection never decides whether we can prompt.
            foreground = [pair for pair in active if not pair[0].is_background]
            selected = (foreground or active)[-1] if active else None
            if selected is not None:
                process_event, started = selected
                choice_future = asyncio.get_running_loop().create_future()
                self._interrupt_choices[process_event.event_id] = choice_future
                started.interruption_done = asyncio.Event()
                await self.bus.emit(
                    ProcessKillEvent(
                        event_parent_id=started.event_id,
                        plugin_name=started.plugin_name,
                        hook_name=started.hook_name,
                        pid=started.pid,
                        grace_period=min(float(started.timeout), GRACEFUL_SHUTDOWN_TIMEOUT),
                    ),
                ).now()
                await started.subprocess.wait()
            hook_name = selected[0].hook_name if selected else "crawl (between hooks)"
            if self.abort_requested:
                action = "abort"
            elif self.interrupted_hook_prompt is not None:
                action = await self.interrupted_hook_prompt(hook_name)
            else:
                action = await self.read_interrupt_choice(hook_name, is_active=lambda: not self.abort_requested) or "abort"
            assert action is not None
            if choice_future is not None and not choice_future.done():
                choice_future.set_result(action)
            if not self.abort_requested:
                await self.bus.emit(
                    {
                        "abort": CrawlAbortEvent,
                        "retry": CrawlResumeAndRetryEvent,
                        "skip": CrawlResumeAndSkipEvent,
                    }[action](),
                ).now()
        except asyncio.CancelledError:
            if choice_future is not None and not choice_future.done():
                choice_future.set_result("abort")
            raise
        except Exception:
            # A broken prompt must release paused schedulers into cleanup, never
            # silently strand a crawl behind a gate that nobody can reopen.
            await self.bus.emit(CrawlAbortEvent()).now()
            raise

    @property
    def abort_requested(self) -> bool:
        return self._abort is not None

    async def on_CrawlAbortEvent(self, event: CrawlAbortEvent) -> None:
        # Preserve the first resource failure for diagnostics even if an
        # operator later forces cleanup to stop the remaining processes.
        if self._abort is None or (event.error and not self._abort.error):
            self._abort = event
        self._abort_signal.set()
        if event.user_initiated or not event.error:
            self._cleanup_abort.set()
        for choice in self._interrupt_choices.values():
            if not choice.done():
                choice.set_result("abort")

    @property
    def interrupt_in_progress(self) -> bool:
        return self._interrupt_task is not None and not self._interrupt_task.done()

    async def pause_snapshot_hooks(self, snapshot: SnapshotEvent) -> None:
        # Block new hooks and interrupt only this attempt's foreground work.
        # Normal cleanup then flushes recorders before releasing shared resources.
        snapshot._force_stop_signal.set()
        running = await self.bus.filter(
            ProcessStartedEvent,
            child_of=snapshot,
            past=True,
            future=False,
            where=lambda event: not event.is_background and event.subprocess.returncode is None,
        )
        kills = [
            ProcessKillEvent(
                event_parent_id=started.event_id,
                plugin_name=started.plugin_name,
                hook_name=started.hook_name,
                pid=started.pid,
                grace_period=min(started.timeout, GRACEFUL_SHUTDOWN_TIMEOUT),
            )
            for started in running
        ]
        await asyncio.gather(*(self.bus.emit(event).now() for event in kills))

    def force_stop_snapshot(self, snapshot: SnapshotEvent) -> None:
        """Stop the process groups owned by this attempt, not its crawl or siblings."""
        snapshot._force_stop_signal.set()
        for event, started in tuple(self._active_hooks.values()):
            if event._snapshot_force_stop_signal is snapshot._force_stop_signal:
                self._force_stop_hook(started)

    def _force_stop_hook(self, started: ProcessStartedEvent) -> bool:
        if started.subprocess.returncode is not None:
            return True
        if not validate_pid_file(started.pid_file, []):
            return False
        try:
            process = psutil.Process(started.pid)
            try:
                children = process.children(recursive=True)
            except (PermissionError, psutil.AccessDenied):
                # macOS may deny system-wide process enumeration while still
                # allowing the owner to stop its verified hook process group.
                children = []
            return _kill_owned_hook_tree(started, process, children) is True
        except psutil.NoSuchProcess:
            return False

    def force_kill_owned_processes(self) -> None:
        """Immediately kill only this runner's children after a confirmed abort.

        This runs from the terminal owner's signal path, where awaiting the
        normal per-hook grace period would defeat a third Ctrl+C. Hook PID files
        carry start-time identity so a reused PID cannot receive SIGKILL; hook
        groups include browser descendants that a plain parent kill can leave
        behind. Remaining descendants cover installs still running before a
        ProcessStartedEvent exists. The caller exits only its own CLI/worker.
        """
        self._cleanup_abort.set()
        try:
            descendants = psutil.Process(os.getpid()).children(recursive=True)
        except psutil.Error:
            descendants = []
        for _event, started in tuple(self._active_hooks.values()):
            if started.subprocess.returncode is None and validate_pid_file(started.pid_file, [started.hook_path, *started.hook_args]):
                _send_signal(started.pid, signal.SIGKILL)
        for child in reversed(descendants):
            try:
                if child.is_running() and child.status() != psutil.STATUS_ZOMBIE:
                    child.kill()
            except psutil.Error:
                pass
        _wait_for_killed_descendants(descendants)

    async def on_ProcessEvent(self, event: ProcessEvent) -> Process | None:
        """Run each ProcessEvent exactly once even if the bus observes it twice."""
        if event.event_id in self._completed_process_event_ids:
            return None
        active_task = self._active_process_event_tasks.get(event.event_id)
        if active_task is not None:
            # A duplicate event observer does not own this subprocess. Cancelling
            # that observer must not cancel the original owner's task. This shield
            # is ONLY deduplication protection: the real owner remains cancellable
            # on takeover, and explicit abort uses _abort_signal through the shield.
            return await asyncio.shield(active_task)

        task = asyncio.create_task(self._run_process_event(event))
        self._active_process_event_tasks[event.event_id] = task
        try:
            result = await task
            self._completed_process_event_ids.add(event.event_id)
            return result
        finally:
            if self._active_process_event_tasks.get(event.event_id) is task:
                self._active_process_event_tasks.pop(event.event_id, None)

    async def _run_process_event(self, event: ProcessEvent) -> Process | None:
        """Spawn one hook subprocess and emit ProcessStartedEvent.

        Foreground execution holds the scheduling barrier through completion and
        retry; background execution hands lifetime ownership to a retained task.
        Both obey the same crawl-control gate. ProcessStartedEvent publishes the
        actual process identity for progress, readiness, and explicit cleanup.
        """
        if event.force_stop_requested or self._cleanup_abort.is_set():
            return None
        # A shared resource failure interrupts acquisition and stops new URLs.
        # Only consumers of settled files can start during that cleanup.
        finishing = event._wait_for_background_cleanup and self._abort and self._abort.error
        if not finishing and (await wait_for_crawl_resume(self.bus) or self.abort_requested):
            return None
        if self.env_filter is not None:
            event.env = self.env_filter(event.env)
        # Setup owns installation. A cold shebang still goes through the
        # launcher, which must use the same lookup-only policy as a warm one.
        event.env["ABXPKG_NO_INSTALL"] = "1"
        plugin_output_dir = Path(event.output_dir)
        # ProcessService guarantees the dir for direct and scheduled hooks, even
        # one removed mid-run. Remote mounts can synchronously upload a directory
        # marker on mkdir (B2 measured up to 0.8s). Never block stdout readiness,
        # background process completion, or other snapshots on this hook's
        # filesystem round trip. SnapshotService creates snapshot dirs ahead of
        # their hooks; check first, because even an EEXIST mkdir takes the
        # parent dir lock and would wait behind its in-flight mkdir of a later
        # hook's dir.
        cmd = _process_command(event)
        proc = Process(
            cmd=cmd,
            pwd=str(plugin_output_dir),
            timeout=event.timeout,
            started_at=now_iso(),
            plugin=event.plugin_name,
            hook_name=event.hook_name,
        )

        # A hook can be retried, requeued, or briefly overlap with another run
        # for the same plugin/output dir. Keep every subprocess' artifacts
        # distinct so one completion path cannot rotate/delete another's logs.
        artifact_stem = f"{event.hook_name}.{proc.id}"

        # Control files must stay local: opening a tiny log/PID file on a
        # remote archive can stall hook startup and every subsequent plugin.
        # Failed logs are archived once at completion; capture outputs stay
        # in plugin_output_dir throughout execution.
        runtime_dir = Path(event.env.get("TMP_DIR") or tempfile.gettempdir()) / "process"
        stdout_file = runtime_dir / f"{artifact_stem}.stdout.log"
        stderr_file = runtime_dir / f"{artifact_stem}.stderr.log"
        pid_file = runtime_dir / f"{artifact_stem}.pid"
        process: asyncio.subprocess.Process | None = None
        started_event: ProcessStartedEvent | None = None
        stdout_reader: TextIO | None = None
        stderr_reader: TextIO | None = None
        reader_stack: ExitStack | None = None
        completion_owns_process = False
        try:
            try:
                # Preparation failures belong to this hook just like spawn
                # failures; they must not prevent later plugins from running.
                def prepare_output() -> tuple[set[Path], list[str], dict[str, str] | None]:
                    # Keep ordered filesystem work in one worker dispatch. No
                    # descriptors change ownership until preparation succeeds.
                    if not plugin_output_dir.is_dir():
                        plugin_output_dir.mkdir(parents=True, exist_ok=True)
                    paths = event._output_paths
                    existing = set(iter_output_paths(plugin_output_dir)) if paths is None else {path for path in paths if path.exists()}
                    runtime_dir.mkdir(parents=True, exist_ok=True)
                    env = plugin_process_env(cmd[0], event.env)
                    # The normal abxpkg shebang starts a Python wrapper for every
                    # hook. Ask that same launcher for its validated exec target
                    # while already off-loop. Keep the original command in events
                    # and let the OS handle permissions and cold launches.
                    if env is not None and os.access(cmd[0], os.X_OK):
                        target = resolve_script_exec(cmd[0], cmd[1:], env=env, cwd=str(plugin_output_dir))
                        if target is not None:
                            return existing, target[1], target[2]
                    return existing, cmd, env

                files_before, spawn_cmd, spawn_env = await asyncio.to_thread(prepare_output)
                reader_stack = ExitStack()
                spawn_stack, out_fh, err_fh, stdout_reader, stderr_reader = await asyncio.to_thread(
                    _open_process_spawn_files,
                    stdout_file,
                    stderr_file,
                    reader_stack,
                )
                with spawn_stack:
                    # Open independent readers before awaiting spawn. Snapshot
                    # hooks may mutate their output tree while background hooks
                    # are still running, so there must never be a window where
                    # the only durable reference to these inodes is a pathname.
                    if event.force_stop_requested:
                        stdout_file.unlink(missing_ok=True)
                        stderr_file.unlink(missing_ok=True)
                        return None
                    child_identity = _hook_child_identity()
                    process = await asyncio.create_subprocess_exec(
                        *spawn_cmd,
                        cwd=str(plugin_output_dir),
                        stdout=out_fh,
                        stderr=err_fh,
                        env=spawn_env,
                        # Give every hook its own process group so interrupts and
                        # cleanup can target the hook explicitly instead of relying
                        # on terminal-delivered SIGINT reaching the right child.
                        start_new_session=True,
                        preexec_fn=(_permanently_drop_child_privileges(*child_identity) if child_identity is not None else None),
                    )
                # Control files now live in local TMP_DIR, not the archive mount.
                # Keep this tiny PID write and the ownership registration below
                # in one event-loop turn: a worker thread could publish the PID
                # before returning, letting Ctrl+C miss the still-unregistered
                # child. Started observers also require this file to exist.
                # Archive/log I/O remains off-loop; only this local control write
                # must complete before signals and observers can see the hook.
                write_pid_file_with_mtime(pid_file, process.pid, time.time())
            except (OSError, ValueError) as e:
                # If spawn partially succeeded, shut it down before surfacing the
                # failure as a normal ProcessCompletedEvent.
                if process is not None:
                    await graceful_kill_process(process)
                    pid_file.unlink(missing_ok=True)
                proc.exit_code = -1
                proc.status = "failed"
                proc.stderr = f"{type(e).__name__}: {e}"
                proc.ended_at = now_iso()
                await asyncio.to_thread(_preserve_process_logs, plugin_output_dir, stdout_file, stderr_file)
                index_path = plugin_output_dir.parent / "index.jsonl"
                await asyncio.to_thread(write_jsonl, index_path, proc, also_print=self.emit_jsonl)
                await event.emit(
                    ProcessCompletedEvent(
                        plugin_name=event.plugin_name,
                        hook_name=event.hook_name,
                        hook_path=event.hook_path,
                        hook_args=event.hook_args,
                        env=event.env,
                        timeout=event.timeout,
                        stdout="",
                        stderr=proc.stderr,
                        exit_code=-1,
                        status=proc.status,
                        output_dir=event.output_dir,
                        output_files=[],
                        is_background=event.is_background,
                        pid=process.pid if process is not None else 0,
                        url=event.url,
                        process_type=event.process_type,
                        worker_type=event.worker_type,
                        start_ts=proc.started_at or "",
                        end_ts=proc.ended_at or "",
                        event_timeout=event.event_timeout,
                        event_handler_timeout=event.event_handler_timeout,
                        event_handler_slow_timeout=event.event_handler_slow_timeout,
                    ),
                ).now()
                return proc
            started_event = ProcessStartedEvent(
                plugin_name=event.plugin_name,
                hook_name=event.hook_name,
                hook_path=event.hook_path,
                hook_args=event.hook_args,
                output_dir=event.output_dir,
                env=event.env,
                timeout=event.timeout,
                pid=process.pid,
                is_background=event.is_background,
                url=event.url,
                process_type=event.process_type,
                worker_type=event.worker_type,
                start_ts=proc.started_at or "",
                # These runtime-only fields carry the rest of the subprocess
                # lifetime through bus history.
                subprocess=process,
                stdout_file=stdout_file,
                stderr_file=stderr_file,
                pid_file=pid_file,
                files_before=files_before,
                event_timeout=event.timeout + 30.0,
                event_handler_timeout=event.timeout + 30.0,
                event_handler_slow_timeout=10000.0,
            )
            # Creation can yield while DELETE stops the attempt. A child that
            # was never registered must not publish results into deleted output.
            if event.force_stop_requested:
                try:
                    if not self._force_stop_hook(started_event):
                        # This child has no published owner yet. Its live handle
                        # can stop it without trusting a declined PID/group signal.
                        try:
                            process.kill()
                        except ProcessLookupError:
                            pass
                    await process.wait()
                finally:
                    pid_file.unlink(missing_ok=True)
                    stdout_file.unlink(missing_ok=True)
                    stderr_file.unlink(missing_ok=True)
                return None
            # Publish control ownership before awaiting persistence/UI observers.
            # Otherwise Ctrl+C in that await sees no active hook despite its PID
            # file already existing and lets a real subprocess escape the pause.
            self._active_hooks[event.event_id] = (event, started_event)
            # The started fact completes before a background subprocess does.
            # Keep its ancestry available to cleanup/result consumers until the
            # existing reader scope closes after ProcessCompletedEvent handling.
            assert reader_stack is not None
            reader_stack.enter_context(self.bus.event_history.retain(started_event))
            await event.emit(started_event).now()
            proc = Process(
                cmd=cmd,
                pwd=event.output_dir,
                timeout=event.timeout,
                started_at=started_event.start_ts,
                plugin=event.plugin_name,
                hook_name=event.hook_name,
            )
            assert stdout_reader is not None
            assert stderr_reader is not None

            async def complete_and_close_readers() -> Process | None:
                try:
                    return await self._complete_process_event(
                        event=event,
                        started_event=started_event,
                        proc=proc,
                        process=process,
                        plugin_output_dir=plugin_output_dir,
                        stdout_file=stdout_file,
                        stderr_file=stderr_file,
                        stdout_reader=stdout_reader,
                        stderr_reader=stderr_reader,
                        pid_file=pid_file,
                        files_before=files_before,
                    )
                finally:
                    self._active_hooks.pop(event.event_id, None)
                    self._interrupt_choices.pop(event.event_id, None)
                    if started_event.interruption_done is not None:
                        started_event.interruption_done.set()
                    if reader_stack is not None:
                        reader_stack.close()

            completion = complete_and_close_readers()
            if event.is_background:
                # This task outlives the ProcessEvent handler. Inheriting that
                # handler's context makes later stdout/completion emissions
                # look like work from a finished handler, which abxbus rejects.
                # Stdout/completion events carry their parent ID explicitly.
                completion_task = asyncio.create_task(completion, context=contextvars.Context())
                started_event._completion_task = completion_task
                self._background_completion_tasks.add(completion_task)

                def forget_background_completion(task: asyncio.Task[Process | None]) -> None:
                    started_event._completion_task = None
                    self._background_completion_tasks.discard(task)
                    try:
                        task.result()
                    except asyncio.CancelledError:
                        pass  # Task cancellation is part of cooperative shutdown.
                    except (RuntimeError, OSError, ValueError):
                        # Use the host's log handlers, not the progress pipe that
                        # may already be closed while background hooks unwind.
                        logging.getLogger(__name__).exception("Background hook completion failed")

                completion_task.add_done_callback(forget_background_completion)
                completion_owns_process = True
                return proc
            completion_owns_process = True
            return await completion
        except asyncio.CancelledError:
            if process is not None and not completion_owns_process:
                await graceful_kill_process(process)
            raise
        finally:
            if not completion_owns_process and reader_stack is not None:
                reader_stack.close()

    async def _complete_process_event(
        self,
        *,
        event: ProcessEvent,
        started_event: ProcessStartedEvent,
        proc: Process,
        process: asyncio.subprocess.Process,
        plugin_output_dir: Path,
        stdout_file: Path,
        stderr_file: Path,
        stdout_reader: TextIO,
        stderr_reader: TextIO,
        pid_file: Path,
        files_before: set[Path],
    ) -> Process | None:
        stdout_state = _OutputStreamState()
        # Independent offsets preserve both complete logs. Stderr is observed
        # for progress only: it must never satisfy stdout readiness or JSONL
        # consumers, even if a diagnostic happens to contain valid JSON.
        stderr_state = _OutputStreamState()
        stream_task = asyncio.create_task(
            self._stream_output(
                event=started_event,
                proc=proc,
                stdout_reader=stdout_reader,
                state=stdout_state,
                stderr_reader=stderr_reader,
                stderr_state=stderr_state,
            ),
        )
        interrupted = False
        timed_out = False
        cancellation: asyncio.CancelledError | None = None
        try:
            if event.is_background:
                # Cleanup owns background termination. There is no timeout or
                # foreground interrupt to race, so wait for the child directly.
                await process.wait()
            else:
                wait_task = asyncio.create_task(process.wait())
                abort_signal = self._cleanup_abort if event._wait_for_background_cleanup else self._abort_signal
                interrupt_task = asyncio.create_task(abort_signal.wait())
                try:
                    done, _ = await asyncio.wait(
                        (wait_task, interrupt_task),
                        timeout=event.timeout or None,
                        return_when=asyncio.FIRST_COMPLETED,
                    )
                finally:
                    interrupt_task.cancel()
                if not done:
                    timed_out = True
                elif wait_task not in done:
                    interrupted = True
                    await self.bus.emit(
                        ProcessKillEvent(
                            event_parent_id=started_event.event_id,
                            plugin_name=event.plugin_name,
                            hook_name=event.hook_name,
                            pid=process.pid,
                            grace_period=min(float(event.timeout), GRACEFUL_SHUTDOWN_TIMEOUT),
                        ),
                    ).now()
                    await wait_task
        except TimeoutError:
            timed_out = True
        except asyncio.CancelledError as error:
            # Keep cancellation as the process outcome, but finalize its output
            # and completion fact before letting owner cancellation propagate.
            cancellation = error
        except Exception:
            await graceful_kill_process(process)
            raise

        async def finish_process() -> str:
            nonlocal interrupted
            if timed_out or cancellation is not None:
                # Own timeout shutdown here, inside the shield. Signalling
                # again after reaping risks targeting a recycled process group.
                if process.returncode is None:
                    await graceful_kill_process(process)
                await process.wait()
            # Record the child's exit before waiting for stdout consumers,
            # remote file scans or an interrupt prompt. These can outlive the
            # process by seconds, but completion still needs all their results.
            proc.ended_at = now_iso()
            exited = stdout_state.exited = stderr_state.exited = time.monotonic()
            # Streaming consumers and both final drains share reader ownership.
            # Shield the whole finish operation: cancelling between its reads
            # and emissions must not strand final stdout bytes or skip stderr.
            stdout_state.stop_requested.set()
            await self._finish_stream_output(stream_task)
            joined = time.monotonic()
            await self._emit_new_output_lines(
                event=started_event,
                proc=proc,
                stdout_reader=stdout_reader,
                state=stdout_state,
                emit_partial=True,
            )
            await self._emit_new_output_lines(
                event=started_event,
                proc=proc,
                stdout_reader=stderr_reader,
                state=stderr_state,
                emit_partial=True,
                event_class=ProcessStderrEvent,
            )

            drained = time.monotonic()
            returncode = process.returncode if process.returncode is not None else 0

            def read_completed_output() -> tuple[str, str, list[OutputFile]]:
                reading = time.monotonic()
                stdout_state.elapsed("inventory_queue", drained, reading)
                # These readers own their inodes even if the hook removed its logs.
                # Remote reads and close can wait in the kernel after process exit.
                stdout_reader.seek(0)
                stdout = stdout_reader.read()
                stderr_reader.seek(0)
                stderr = stderr_reader.read()
                stdout_reader.close()
                stderr_reader.close()
                scanning = time.monotonic()
                stdout_state.elapsed("logs", reading, scanning)
                # Inventory only new files, after both streams have drained.
                # Keep the listing and metadata reads off the scheduler together.
                paths = event._output_paths
                new_paths = set(iter_output_paths(plugin_output_dir) if paths is None else paths) - files_before
                if not new_paths:
                    # Even resolving the containment root can cost several
                    # remote lookups. There is nothing to inspect in this case.
                    stdout_state.elapsed("scan", scanning, time.monotonic())
                    return stdout, stderr, []
                new_files = scan_output_files(
                    plugin_output_dir,
                    file_paths=new_paths,
                    containment_root=plugin_output_dir.parent,
                )
                stdout_state.elapsed("scan", scanning, time.monotonic())
                return stdout, stderr, new_files

            stdout, stderr, new_files = await asyncio.to_thread(read_completed_output)
            inventoried = time.monotonic()
            if stdout_state.memory_error:
                stderr += "\n" + stdout_state.memory_error + "\n"

            if returncode == 0 and not stdout.strip() and (signal_match := SHELL_SIGNAL_STDERR_RE.search(stderr)):
                returncode = 128 + int(signal_match.group(1))

            if timed_out:
                returncode = -1
                stderr += ("\n" if stderr and not stderr.endswith("\n") else "") + f"Hook timed out after {event.timeout} seconds"

            if cancellation is not None:
                returncode = 130
                stderr = "Hook execution cancelled"

            # A user stopping work has not discovered an extractor/site failure.
            # Carry that intent explicitly so consumers can discard the unfinished
            # attempt, without classifying organic crashes by their signal number.
            cancelled = interrupted or cancellation is not None or event.force_stop_requested or event.event_id in self._shutdown_hook_ids
            if event.is_background and self.abort_requested:
                cancelled = cancelled or await self._process_was_stopped_by_cleanup(event, process.pid)

            if (
                event.is_background
                and not timed_out
                and cancellation is None
                and returncode in POLITE_CLEANUP_SIGNAL_EXIT_CODES
                and await self._process_was_stopped_by_cleanup(event, process.pid)
            ):
                # Background hooks are long-lived resources owned by the snapshot or
                # crawl cleanup phase. When abx-dl asks one to stop with SIGTERM and
                # it exits from that signal, the crawl completed the intended
                # lifecycle; recording that Process as failed makes successful
                # archive results look broken in index.jsonl and Docker smoke tests.
                # SIGKILL escalation and organic nonzero exits still surface as
                # failures because they do not match this polite cleanup path.
                # This normalizes Process lifecycle only. A zero exit without an
                # explicit output record becomes noresult in ArchiveResultService;
                # it must never manufacture a successful capture from readiness.
                returncode = 0
                stderr = SHELL_SIGNAL_STDERR_RE.sub("", stderr).strip()

            action = "skip"
            choice_future = self._interrupt_choices.get(event.event_id)
            interrupted = interrupted or choice_future is not None
            cancelled = cancelled or interrupted
            status = _process_status(returncode)
            if interrupted:
                status = "failed"
                if self._abort and self._abort.error:
                    # The same stop signal handles resource loss and user abort.
                    # Keep the former failed: cancellation projects as a skipped
                    # result and would hide a capture stopped by a dead browser.
                    cancelled = False
                    returncode = returncode or 1
                    stderr = "\n".join(filter(None, [stderr.rstrip(), f"Hook aborted: {self._abort.error}"]))
                else:
                    returncode = 130
                    stderr = "Hook interrupted by user" if self._abort and self._abort.user_initiated else "Hook execution cancelled"
                # Completion records the stopped attempt, but never reads stdin or
                # chooses crawl control. Holding completion until the answer also
                # keeps a background-only capture from entering cleanup mid-prompt.
                action = await choice_future if choice_future is not None else "abort"

            proc.exit_code = returncode
            proc.status = status
            proc.stdout = stdout
            proc.stderr = stderr

            index_path = plugin_output_dir.parent / "index.jsonl"
            # A silent skip has no diagnostics to retain. Leaving empty logs
            # here also prevents normal snapshot cleanup from removing the dir.
            keep_logs = (
                cancelled or returncode not in (0, PROCESS_EXIT_SKIPPED) or (returncode == PROCESS_EXIT_SKIPPED and bool(stdout or stderr))
            )

            def record_completion() -> None:
                writing = time.monotonic()
                stdout_state.elapsed("write_queue", recording, writing)
                write_jsonl(index_path, proc, also_print=self.emit_jsonl)
                pid_file.unlink(missing_ok=True)
                if stdout_state.memory_error:
                    with stderr_file.open("a") as log:
                        log.write("\n" + stdout_state.memory_error + "\n")
                if keep_logs:
                    _preserve_process_logs(plugin_output_dir, stdout_file, stderr_file)
                else:
                    stdout_file.unlink(missing_ok=True)
                    stderr_file.unlink(missing_ok=True)
                stdout_state.elapsed("write", writing, time.monotonic())

            # Remote-mount metadata round trips must not stall the event loop that
            # every other hook's readiness, output, and completion share.
            recording = time.monotonic()
            await asyncio.to_thread(record_completion)
            recorded = time.monotonic()

            completed_event = await self.bus.emit(
                ProcessCompletedEvent(
                    event_parent_id=started_event.event_id,
                    plugin_name=event.plugin_name,
                    hook_name=event.hook_name,
                    hook_path=event.hook_path,
                    hook_args=event.hook_args,
                    env=event.env,
                    timeout=event.timeout,
                    stdout=stdout,
                    stderr=stderr,
                    exit_code=returncode,
                    status=status,
                    cancelled=cancelled,
                    reported_ready=started_event._reported_ready,
                    output_dir=event.output_dir,
                    output_files=new_files,
                    is_background=event.is_background,
                    pid=process.pid,
                    url=event.url,
                    process_type=event.process_type,
                    worker_type=event.worker_type,
                    start_ts=proc.started_at or "",
                    end_ts=proc.ended_at or "",
                    event_timeout=event.event_timeout,
                    event_handler_timeout=event.event_handler_timeout,
                    event_handler_slow_timeout=event.event_handler_slow_timeout,
                ),
            ).now()
            await completed_event.event_results_list()

            if recorded - exited >= 0.1 or os.environ.get("ARCHIVEBOX_PERF_TRACE") == "1":
                # The wall-clock phases partition the time before dispatch.
                # Detail fields explain waits inside each phase, including time
                # spent waiting for a worker or for the event loop to resume.
                timings = stdout_state.timings
                for key, duration in stderr_state.timings.items():
                    timings[key] += duration
                timings.update(
                    join=joined - exited,
                    drain=drained - joined,
                    inventory=inventoried - drained,
                    status=recording - inventoried,
                    record=recorded - recording,
                    dispatch=time.monotonic() - recorded,
                )
                logging.getLogger(__name__).info(
                    "PERF_TRACE label=hook_exit hook=%s pid=%s %s",
                    event.hook_name,
                    process.pid,
                    " ".join(f"{k}_ms={v * 1000:.2f}" for k, v in timings.items()),
                )

            return action

        # One task owns all finalization, including blocking file persistence
        # and terminal consumers. Its explicit event ancestry is independent of
        # the cancelled handler context; the owner only defers cancellation.
        finish_task = asyncio.create_task(finish_process(), context=contextvars.Context())
        while not finish_task.done():
            try:
                await asyncio.shield(finish_task)
            except asyncio.CancelledError as error:
                cancellation = error
        action = finish_task.result()
        if cancellation is not None:
            raise cancellation
        if action == "retry":
            retry_event = ProcessEvent(
                event_parent_id=event.event_id,
                plugin_name=event.plugin_name,
                hook_name=event.hook_name,
                hook_path=event.hook_path,
                hook_args=event.hook_args,
                is_background=event.is_background,
                output_dir=event.output_dir,
                env=event.env,
                timeout=event.timeout,
                url=event.url,
                process_type=event.process_type,
                worker_type=event.worker_type,
                event_timeout=event.event_timeout,
                event_handler_timeout=event.event_handler_timeout,
                event_handler_slow_timeout=event.event_handler_slow_timeout,
            )
            retry_event._snapshot_force_stop_signal = event._snapshot_force_stop_signal
            retry_event._wait_for_background_cleanup = event._wait_for_background_cleanup
            await self.bus.emit(retry_event).now()
            if event.is_background and not self.abort_requested:
                restarted = await wait_for_process_start(self.bus, retry_event, 0.0)
                if restarted is not None:
                    # Retrying startup must re-establish the same readiness
                    # barrier as the first attempt. Merely spawning its PID
                    # would let dependent hooks run before listeners/resources
                    # exist, recreating the original readiness race on retry.
                    await wait_for_process_ready(restarted, float(event.timeout), retry_event)
        return proc

    async def _process_was_stopped_by_cleanup(self, event: ProcessEvent, pid: int) -> bool:
        kill_events = await self.bus.filter(
            ProcessKillEvent,
            past=True,
            future=False,
            plugin_name=event.plugin_name,
            hook_name=event.hook_name,
            pid=pid,
        )
        return any(
            isinstance(self.bus.event_history.get(kill.event_parent_id or ""), (SnapshotCleanupEvent, CrawlCleanupEvent))
            for kill in kill_events
        )

    async def _finish_stream_output(self, stream_task: asyncio.Task[None]) -> None:
        """Finish reading hook stdout after the hook process exits."""
        cancellation = None
        while not stream_task.done():
            try:
                await asyncio.shield(stream_task)
            except asyncio.CancelledError as error:
                # Cancelling the owner must not abandon a thread reading this
                # file or discard output before its consumers finish. Drain
                # before cleanup can reread or close either retained reader.
                cancellation = error
        stream_task.result()
        if cancellation is not None:
            raise cancellation

    async def on_ProcessKillEvent(self, event: ProcessKillEvent) -> None:
        """Gracefully shut down a running hook.

        Cleanup emits ProcessKillEvent as a direct child of a cleanup event.
        Interactive interrupts emit it as a direct child of the current
        ProcessStartedEvent. If the process is already gone, pid-file
        validation makes this a safe no-op.
        """
        # Kill requests name their direct parent. Follow those links instead
        # of walking the entire output history for each recorder. Still require
        # a unique match within the owning snapshot or crawl before signalling.
        parent_event = self.bus.event_history.get(event.event_parent_id or "")
        if isinstance(parent_event, ProcessStartedEvent):
            started_process = parent_event
        else:
            if not isinstance(parent_event, (SnapshotCleanupEvent, CrawlCleanupEvent)):
                raise TypeError(f"Missing cleanup parent for ProcessKillEvent {event.event_id}")
            root_event = self.bus.event_history.get(parent_event.event_parent_id or "")
            root_type = SnapshotEvent if isinstance(parent_event, SnapshotCleanupEvent) else CrawlEvent
            if not isinstance(root_event, root_type):
                raise RuntimeError(f"Missing root event for ProcessKillEvent {event.event_id}")

            matches = await self.bus.filter(
                ProcessStartedEvent,
                child_of=root_event,
                past=True,
                future=False,
                plugin_name=event.plugin_name,
                hook_name=event.hook_name,
                pid=event.pid,
            )
            if len(matches) != 1:
                raise RuntimeError(
                    f"Expected exactly one ProcessStartedEvent for {event.plugin_name}:{event.hook_name}, found {len(matches)}",
                )
            started_process = matches[0]
        # Capture timeouts can be hours. A user abort still lets recorders flush,
        # but must not wait an entire capture timeout for a hook ignoring SIGTERM.
        # The abort event is visible in bus history before its parallel handlers
        # have all updated their local flags. Cleanup must honor that fact when
        # choosing a grace period for hooks that ignore SIGTERM.
        aborting = self.abort_requested or await self.bus.find(CrawlAbortEvent, past=True, future=False) is not None
        grace_period = min(event.grace_period, GRACEFUL_SHUTDOWN_TIMEOUT) if aborting else event.grace_period
        if started_process.subprocess.returncode is None:
            await graceful_kill_process(
                started_process.subprocess,
                grace_period=grace_period,
                abort_signal=self._abort_signal,
            )
            return

        await graceful_kill_by_pid_file(
            started_process.pid_file,
            [started_process.hook_path, *started_process.hook_args],
            grace_period=grace_period,
        )

    async def _run_memory_checks(self) -> None:
        loop = asyncio.get_running_loop()
        next_pass = loop.time()
        while self._memory_checks:
            self._memory_check_wakeup.clear()
            periodic = loop.time() >= next_pass
            for check in self._memory_checks.values():
                if check.stream.stop_requested.is_set() and not check.first_sample.done():
                    check.first_sample.set_result(None)
            checks = [
                check
                for check in self._memory_checks.values()
                if not check.stream.stop_requested.is_set()
                and not check.stream.memory_error
                and check.error is None
                and (periodic or not check.first_sample.done())
            ]
            if checks:
                for check in checks:
                    check.in_flight = loop.create_future()
                try:
                    results = await _sample_memory_checks(checks)
                except Exception as error:
                    results = [error] * len(checks)
                for check, result in zip(checks, results, strict=True):
                    if isinstance(result, Exception):
                        check.error = result
                    else:
                        check.stream.memory_error = result
                    if not check.first_sample.done():
                        check.first_sample.set_result(None)
                    if check.in_flight is not None:
                        check.in_flight.set_result(None)
                        check.in_flight = None
            if periodic:
                next_pass = loop.time() + 1.0
            if self._memory_checks:
                try:
                    await asyncio.wait_for(self._memory_check_wakeup.wait(), max(0.0, next_pass - loop.time()))
                except TimeoutError:
                    pass

    async def _stream_output(
        self,
        *,
        event: ProcessStartedEvent,
        proc: Process,
        stdout_reader: TextIO,
        state: _OutputStreamState,
        stderr_reader: TextIO,
        stderr_state: _OutputStreamState,
    ) -> None:
        """Stream stdout records and stderr diagnostics as separate event types.

        Hooks write stdout directly to a regular file instead of an asyncio pipe.
        Some browser/provider hooks spawn descendants that inherit stdout; if
        stdout is a pipe, asyncio keeps the process transport open until every
        descendant closes it. A file keeps live logs and decouples process
        completion from inherited descriptors.
        """
        poll_interval = STDOUT_POLL_INTERVAL
        memory_limit = int(event.env.get(f"{event.plugin_name.upper()}_MEMORY_LIMIT", event.env.get("MEMORY_LIMIT", "0")))
        minimum_free = int(event.env.get("MEMORY_MIN_FREE", "0"))
        check = None
        try:
            if (memory_limit > 0 or minimum_free > 0) and not state.stop_requested.is_set():
                first_sample: asyncio.Future[None] = asyncio.get_running_loop().create_future()
                check = _HookMemoryCheck(event, memory_limit, minimum_free, state, first_sample)
                self._memory_checks[event.event_id] = check
                self._memory_check_wakeup.set()
                if self._memory_check_task is None or self._memory_check_task.done():
                    self._memory_check_task = asyncio.create_task(self._run_memory_checks(), context=contextvars.Context())
                # A brief hook must still receive its first check immediately,
                # not disappear between two periodic samples.
                started = time.monotonic()
                await first_sample
                state.elapsed("memory", started, time.monotonic())
            while not state.stop_requested.is_set():
                if check is not None and check.error is not None:
                    raise check.error
                read_stdout = await self._emit_new_output_lines(
                    event=event,
                    proc=proc,
                    stdout_reader=stdout_reader,
                    state=state,
                    emit_partial=False,
                )
                read_stderr = await self._emit_new_output_lines(
                    event=event,
                    proc=proc,
                    stdout_reader=stderr_reader,
                    state=stderr_state,
                    emit_partial=False,
                    event_class=ProcessStderrEvent,
                )
                # Dozens of daemon hooks stay alive and silent for a whole
                # snapshot. Polling each at the full rate kept the shared event
                # loop busy reading empty logs (a remote-mount read each time):
                # back off while a hook is quiet, and return to the full rate
                # as soon as it writes. Completion sets stop_requested, which
                # wakes this at once for the final drain instead of finishing
                # the current wait first.
                if read_stdout or read_stderr:
                    poll_interval = STDOUT_POLL_INTERVAL
                else:
                    poll_interval = min(poll_interval * 2, STDOUT_IDLE_POLL_INTERVAL)
                try:
                    await asyncio.wait_for(state.stop_requested.wait(), poll_interval)
                except TimeoutError:
                    pass
            if check is not None:
                # The terminating signal may arrive before the executor has
                # reported its diagnostic. Completion must retain the reason
                # for an in-flight check, just as it waited for the old check.
                if check.in_flight is not None:
                    started = time.monotonic()
                    await asyncio.shield(check.in_flight)
                    state.elapsed("memory", started, time.monotonic())
                if check.error is not None:
                    raise check.error
        except asyncio.CancelledError:
            return
        finally:
            if check is not None:
                self._memory_checks.pop(event.event_id, None)
                self._memory_check_wakeup.set()

    async def _emit_new_output_lines(
        self,
        *,
        event: ProcessStartedEvent,
        proc: Process,
        stdout_reader: TextIO,
        state: _OutputStreamState,
        emit_partial: bool,
        event_class: type[ProcessStdoutEvent] | type[ProcessStderrEvent] = ProcessStdoutEvent,
    ) -> bool:
        """Emit complete lines read since the last call; return whether any bytes arrived."""

        # Each stream has one retained reader; read() already advances it,
        # including after EOF when the child appends more data. Re-seeking on
        # every poll adds remote I/O without changing the read position.
        def read():
            entered = time.monotonic()
            data = stdout_reader.read()
            return data, entered, time.monotonic()

        requested = time.monotonic()
        read_task = asyncio.get_running_loop().run_in_executor(_PROCESS_OUTPUT_EXECUTOR, read)
        cancellation = None
        while not read_task.done():
            try:
                await asyncio.shield(read_task)
            except asyncio.CancelledError as error:
                # Final drains run in the owning completion task too. Keep
                # its reader alive until native I/O ends before propagating
                # cancellation; retain consumed bytes for the next drain.
                cancellation = error
        chunk, entered, finished = read_task.result()
        state.elapsed("read_queue", requested, entered)
        state.elapsed("read", entered, finished)
        state.elapsed("resume", finished, time.monotonic())
        state.pending_line += chunk
        if cancellation is not None:
            raise cancellation

        if not chunk and not (emit_partial and state.pending_line):
            return False

        # TextIO normalizes CR/CRLF progress output. JSONL is LF-framed:
        # Unicode separators inside a JSON string are ordinary string data.
        complete_lines = state.pending_line.split("\n")
        state.pending_line = complete_lines.pop()
        lines = [line + "\n" for line in complete_lines]
        if emit_partial and state.pending_line:
            lines.append(state.pending_line)
            state.pending_line = ""

        # Diagnostics are not JSONL protocol records. A hook can
        # flush thousands of progress lines after it exits; dispatching each one
        # serially delays completion and unrelated hooks. Preserve every byte in
        # one diagnostic chunk per read, while stdout keeps its record boundary.
        if event_class is ProcessStderrEvent and lines:
            lines = ["".join(lines)]
        for line in lines:
            stripped = line if event_class is ProcessStderrEvent else line.strip()
            if event_class is ProcessStdoutEvent and event.is_background and not event._reported_ready and line.endswith("\n"):
                event._reported_ready = process_ready_record(line[:-1]) is not None
            # Background stdout carries readiness records and live progress.
            # Deliver both even when the application filters foreground records.
            if (
                event_class is ProcessStdoutEvent
                and not event.is_background
                and self.stdout_filter is not None
                and not self.stdout_filter(stripped)
            ):
                continue
            try:
                # Background readers can outlive the handler that spawned them.
                # Emit on the owning bus with explicit ancestry rather than using
                # event.emit(), whose ambient handler context may already be gone.
                emitting = time.monotonic()
                await self.bus.emit(
                    event_class(
                        event_parent_id=event.event_id,
                        line=stripped,
                        plugin_name=event.plugin_name,
                        hook_name=event.hook_name,
                        output_dir=event.output_dir,
                        start_ts=proc.started_at or "",
                        end_ts=now_iso(),
                    ),
                ).now()
                state.elapsed("consumers", emitting, time.monotonic())
            except RuntimeError as err:
                if "event has no bus attached" in str(err):
                    # Stdout progress events are best-effort during shutdown.
                    # The owning runner may already have detached the bus after
                    # a SIGINT/SIGTERM; do not turn that late cosmetic flush
                    # into an unhandled task exception while the process exits.
                    return True
                raise
        return True
