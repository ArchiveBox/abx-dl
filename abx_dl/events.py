"""Event schemas for the abx-dl abxbus event bus.

Events form this phase order during execution::

    CrawlEvent                                      # internal lifecycle root
    ├── CrawlSetupEvent                             # plugin on_CrawlSetup hooks run here
    │   ├── InstallEvent
    │   │   └── BinaryRequestEvent × N
    │   ├── ProcessEvent (on_CrawlSetup hooks)
    │   └── ProcessCompletedEvent
    ├── CrawlStartEvent                             # triggers snapshot phase
    │   └── SnapshotEvent (depth=0)
    │       ├── ProcessEvent (on_Snapshot hooks)
    │       │   ├── ProcessStdoutEvent
    │       │   │   ├── SnapshotDiscoveredEvent
    │       │   │   ├── TagEvent
    │       │   │   └── ArchiveResultEvent (inline)
    │       │   └── ProcessCompletedEvent
    │       │       └── ArchiveResultEvent (synthetic, on_Snapshot only)
    │       ├── SnapshotCleanupEvent
    │       │   └── ProcessKillEvent × N
    │       └── SnapshotCompletedEvent
    ├── CrawlCleanupEvent
    │   └── ProcessKillEvent × N
    └── CrawlCompletedEvent

Event types:
- **Lifecycle events** drive phases: InstallEvent, CrawlEvent, CrawlSetupEvent,
  CrawlStartEvent, SnapshotEvent, SnapshotCleanupEvent,
  SnapshotCompletedEvent, CrawlCleanupEvent, CrawlCompletedEvent
- **Routing events** decouple services: ProcessStdoutEvent
  carries each stdout line; routing services translate hook JSONL into the
  typed events used by the rest of the runtime
- **Command events** trigger actions: ProcessEvent, ProcessKillEvent,
  BinaryRequestEvent, MachineEvent
- **Fact/completion events** notify results: SnapshotDiscoveredEvent,
  ProcessCompletedEvent, ArchiveResultEvent, BinaryEvent

abxbus behavior:
- Each event has ``event_timeout`` — the hard deadline for the event and all its
  children. If exceeded, abxbus cancels pending handlers and child events.
- ``event_concurrency='parallel'`` on ProcessEvent allows bg hooks to run
  concurrently with the parent event's handler chain.
- ``event_handler_timeout`` on ProcessEvent controls the per-handler timeout
  (how long ProcessService.on_ProcessEvent can run for a single hook).
"""

import asyncio
from collections.abc import Awaitable
from pathlib import Path
from typing import Any, Literal, TypeVar

from abxbus import BaseEvent, EventConcurrencyMode, EventHandlerConcurrencyMode
from pydantic import ConfigDict, Field, PrivateAttr

from .models import Process, Snapshot
from .output_files import OutputFile


T = TypeVar("T")

PROCESS_EXIT_SKIPPED = 10


def slow_warning_timeout(timeout: float | int | None) -> float | None:
    """Warn only after most of the timeout budget has been consumed."""
    if timeout is None:
        return None
    return max(float(timeout) * 0.8, 1.0)


# ── Crawl lifecycle ──────────────────────────────────────────────────────────


class InstallEvent(BaseEvent):
    """Resolve plugin requirements during crawl setup or as a standalone command."""

    url: str
    snapshot_id: str
    output_dir: str
    event_timeout: float | None = 300.0


class CrawlEvent(BaseEvent):
    """Root event: kicks off the full crawl → snapshot → cleanup lifecycle.

    Emitted once by orchestrator.download(). CrawlLifecycleService handles
    this by emitting the lifecycle chain:
    CrawlSetupEvent → CrawlStartEvent → CrawlCleanupEvent → CrawlCompletedEvent.
    """

    url: str
    snapshot_id: str
    output_dir: str
    event_timeout: float | None = 300.0


class CrawlSetupEvent(BaseEvent):
    """Phase: run all on_CrawlSetup hooks (daemons and shared runtime setup).

    Emitted by CrawlLifecycleService. Per-hook handlers are registered
    on this event, so they run serially in hook sort order. Crawl setup hooks
    prepare shared state. Background setup hooks emit a Process ready record.
    """

    event_handler_concurrency: EventHandlerConcurrencyMode | None = EventHandlerConcurrencyMode.SERIAL

    url: str
    snapshot_id: str
    output_dir: str
    event_timeout: float | None = 300.0


class CrawlStartEvent(BaseEvent):
    """Phase: crawl setup finished, start the actual crawl (snapshot extraction).

    Emitted by CrawlLifecycleService after CrawlSetupEvent completes.
    SnapshotService emits SnapshotEvent for standalone execution.
    """

    url: str
    snapshot_id: str
    output_dir: str
    event_timeout: float | None = 300.0


class CrawlCleanupEvent(BaseEvent):
    """Phase: SIGTERM all background crawl hooks.

    Emitted by CrawlLifecycleService after snapshot phase completes.
    """

    url: str
    snapshot_id: str
    output_dir: str
    event_timeout: float | None = 30.0


class CrawlCompletedEvent(BaseEvent):
    """Fact: this crawl execution has settled, including handled failures."""

    url: str
    snapshot_id: str
    output_dir: str
    error: str = ""
    event_timeout: float | None = 10.0


class CrawlPauseEvent(BaseEvent):
    """Request an outer-runner pause, independent of the active hook or phase."""

    event_concurrency: EventConcurrencyMode | None = EventConcurrencyMode.PARALLEL
    event_handler_concurrency: EventHandlerConcurrencyMode | None = EventHandlerConcurrencyMode.PARALLEL
    event_timeout: float | None = 60.0


class CrawlPromptEvent(BaseEvent[Literal["abort", "retry", "skip"]]):
    """Ask the terminal owner how to resume after stopping a hook."""

    hook_name: str
    # A human may take longer than the interrupted hook's deadline. A
    # second signal must still be able to dispatch an abort during input.
    event_concurrency: EventConcurrencyMode | None = EventConcurrencyMode.PARALLEL
    event_timeout: float | None = 0


class CrawlAbortEvent(BaseEvent):
    """Abort the whole crawl and release all paused schedulers into cleanup."""

    user_initiated: bool = True
    # Resource loss is a handled failure, not user intent or ownership takeover.
    # Reuse the same stop/cleanup path while retaining that terminal failure.
    error: str = ""
    event_concurrency: EventConcurrencyMode | None = EventConcurrencyMode.PARALLEL
    event_handler_concurrency: EventHandlerConcurrencyMode | None = EventHandlerConcurrencyMode.PARALLEL
    event_timeout: float | None = 60.0

    @property
    def interrupted(self) -> bool:
        # User abort and a failed resource both produce terminal records.
        # A displaced worker leaves publication to its successor.
        return not self.user_initiated and not self.error


class CrawlResumeAndRetryEvent(BaseEvent):
    """Resume the crawl by retrying the hook that was interrupted."""

    event_timeout: float | None = 60.0


class CrawlResumeAndSkipEvent(BaseEvent):
    """Resume the crawl and leave the interrupted hook skipped."""

    event_timeout: float | None = 60.0


# ── Snapshot lifecycle ───────────────────────────────────────────────────────


class SnapshotEvent(BaseEvent):
    """Phase: run all on_Snapshot hooks (extraction + discovery).

    The scheduler emits one request per admitted URL. Per-hook handlers run on this event.

    Hook-emitted ``{"type": "Snapshot", ...}`` JSONL records become
    SnapshotDiscoveredEvent facts instead. Discovery cannot accidentally
    execute another snapshot.
    """

    event_handler_concurrency: EventHandlerConcurrencyMode | None = EventHandlerConcurrencyMode.SERIAL

    url: str
    snapshot_id: str
    output_dir: str
    depth: int = 0
    event_timeout: float | None = 300.0
    # The signal lives with this attempt and in-flight hook commands, even if
    # the task that waited for the attempt has already returned.
    _force_stop_signal: asyncio.Event = PrivateAttr(default_factory=asyncio.Event)
    # A flush belongs to this attempt. A later background launch invalidates it.
    _background_cleaned: bool = PrivateAttr(default=False)
    _cleanup_errors: list[Exception] = PrivateAttr(default_factory=list)

    @property
    def force_stop_requested(self) -> bool:
        return self._force_stop_signal.is_set()

    async def wait_for(self, pending: Awaitable[T], *stop: asyncio.Event) -> T | None:
        # Parked URLs and hooks waiting for startup have no process to kill.
        # Join the pending work even when the stop wins so normal cleanup sees
        # every slot acquired concurrently with cancellation.
        task = asyncio.ensure_future(pending)
        waiters = [task, asyncio.create_task(self._force_stop_signal.wait()), *(asyncio.create_task(signal.wait()) for signal in stop)]
        try:
            await asyncio.wait(waiters, return_when=asyncio.FIRST_COMPLETED)
            return task.result() if task.done() else None
        finally:
            for waiter in waiters:
                if not waiter.done():
                    waiter.cancel()
            await asyncio.gather(*waiters, return_exceptions=True)


class SnapshotDiscoveredEvent(BaseEvent):
    """Fact: a snapshot hook discovered a URL and its import metadata.

    This is deliberately separate from ``SnapshotEvent``, which is a command
    to execute snapshot hooks. Collection applications may persist these facts
    or turn them into later work without discovery recursively executing work
    inside abx-dl.
    """

    snapshot: Snapshot
    plugin_name: str = ""
    hook_name: str = ""
    event_timeout: float | None = 10.0


class SnapshotCleanupEvent(BaseEvent):
    """Phase: SIGTERM all background snapshot hooks.

    Emitted after snapshot hooks complete, or before a final-file consumer with
    finalize_snapshot=False to flush producers without marking the snapshot done.
    """

    # The owner stops recorders before later consumers publish final metadata;
    # this phase ordering must not depend on an embedder's bus-wide default.
    event_handler_concurrency: EventHandlerConcurrencyMode | None = EventHandlerConcurrencyMode.SERIAL

    url: str
    snapshot_id: str
    output_dir: str
    error: str = ""
    finalize_snapshot: bool = True
    event_timeout: float | None = 30.0


class SnapshotCompletedEvent(BaseEvent):
    """Fact: the attempt has finished, including a handled execution failure."""

    url: str
    snapshot_id: str
    output_dir: str
    error: str = ""
    event_timeout: float | None = 10.0


# ── Process (hook subprocess execution) ──────────────────────────────────────


class ProcessEvent(BaseEvent):
    """Command: run a hook subprocess.

    Handled by ProcessService.on_ProcessEvent, which spawns the subprocess,
    streams stdout, and emits ProcessStdoutEvent for each stdout
    record. Each service then handles its own record types independently.

    Uses ``event_concurrency='parallel'`` so fire-and-forget bg hooks can
    process alongside the parent event's serial handler chain. Without this,
    bg ProcessEvents would queue behind the parent and deadlock.

    ``event_handler_timeout`` must be set per-hook — otherwise abxbus uses the
    bus-level default (60s), which is too short for slow installs like puppeteer.
    Hook handlers set this to ``hook_timeout + 30s`` to allow
    overhead for process startup and JSONL parsing.
    """

    event_concurrency: EventConcurrencyMode | None = EventConcurrencyMode.PARALLEL
    event_handler_timeout: float | None = 360.0
    plugin_name: str
    hook_name: str
    hook_path: str
    hook_args: list[str]
    is_background: bool
    output_dir: str
    env: dict[str, str]
    timeout: int = 60
    url: str = ""
    process_type: str = ""
    worker_type: str = ""
    event_timeout: float | None = 360.0
    _snapshot_force_stop_signal: asyncio.Event | None = PrivateAttr(default=None)
    _wait_for_background_cleanup: bool = PrivateAttr(default=False)
    # When the host inventories the finished snapshot, only these producer
    # markers need before/after checks to make live scheduling decisions.
    _output_paths: tuple[Path, ...] | None = PrivateAttr(default=None)

    @property
    def force_stop_requested(self) -> bool:
        signal = self._snapshot_force_stop_signal
        return signal is not None and signal.is_set()


class ProcessKillEvent(BaseEvent):
    """Command: SIGTERM a running hook via its process identity.

    Emitted by cleanup event handlers as a direct child of the cleanup event
    that owns the shutdown sequence. ProcessService resolves the single matching
    ProcessStartedEvent within that crawl/snapshot ancestry using
    ``plugin_name``, ``hook_name``, and ``pid``, sends SIGTERM, waits
    ``grace_period`` seconds for clean exit, then escalates to SIGKILL. The
    grace period should be the plugin's timeout (PLUGINNAME_TIMEOUT) so
    background hooks get their configured time to flush.
    """

    plugin_name: str
    hook_name: str
    pid: int
    grace_period: float = 15.0
    event_timeout: float | None = 60.0


class ProcessStartedEvent(BaseEvent):
    """Notification: a hook subprocess started successfully."""

    event_handler_concurrency: EventHandlerConcurrencyMode | None = EventHandlerConcurrencyMode.PARALLEL
    plugin_name: str
    hook_name: str
    hook_path: str
    hook_args: list[str]
    output_dir: str
    env: dict[str, str]
    timeout: int
    pid: int = 0
    is_background: bool = False
    url: str = ""
    process_type: str = ""
    worker_type: str = ""
    start_ts: str = ""
    # Runtime-only barrier: an interrupted startup is neither readiness failure
    # nor permission to advance. Wait until skip is recorded or retry is ready.
    interruption_done: asyncio.Event | None = Field(default=None, exclude=True, repr=False)
    # The process can exit before the service has inventoried its files.
    # Only this attempt owns that work. Never serialize a running task.
    _completion_task: asyncio.Task[Process | None] | None = PrivateAttr(default=None)
    # Both the scheduler and stream drain may observe readiness first. Keep it
    # available after a fast exit moves or deletes the process logs.
    _reported_ready: bool = PrivateAttr(default=False)
    subprocess: asyncio.subprocess.Process = Field(exclude=True, repr=False)
    stdout_file: Path = Field(exclude=True, repr=False)
    stderr_file: Path = Field(exclude=True, repr=False)
    pid_file: Path = Field(exclude=True, repr=False)
    files_before: set[Path] = Field(exclude=True, repr=False)
    event_timeout: float | None = 60.0


class ProcessCompletedEvent(BaseEvent):
    """Notification: a hook subprocess finished.

    Emitted by ProcessService after the subprocess exits (or times out).
    Carries raw process-level data plus the resolved process status.
    ArchiveResultService listens for this to build ArchiveResult records
    enriched with process metadata.
    """

    plugin_name: str
    hook_name: str
    hook_path: str = ""
    hook_args: list[str] = []
    env: dict[str, str] = {}
    timeout: int = 60
    stdout: str
    stderr: str
    exit_code: int
    status: Literal["succeeded", "failed", "skipped"]
    # Set from scheduler intent, not inferred from an exit code: the same
    # signal can mean user cancellation, normal recorder cleanup, or a crash.
    cancelled: bool = False
    reported_ready: bool = False
    output_dir: str
    output_files: list[OutputFile] = Field(default_factory=list)
    is_background: bool = False
    pid: int = 0
    url: str = ""
    process_type: str = ""
    worker_type: str = ""
    start_ts: str = ""
    end_ts: str = ""
    event_timeout: float | None = 60.0


class ProcessStdoutEvent(BaseEvent):
    """A hook subprocess outputted a line to stdout.

    Emitted by ProcessService for every stdout line. Each consuming service
    parses the line and checks for the JSON shape it cares about. In the
    current hook contract:

    - background hooks emit ``{"type": "Process", "status": "ready"}`` once initialized
    - snapshot hooks emit ``{"type": "Snapshot", ...}`` → SnapshotDiscoveredEvent
    - snapshot hooks emit ``{"type": "Tag", ...}`` → TagEvent
    - snapshot hooks emit ``{"type": "ArchiveResult", ...}`` → ArchiveResultEvent

    Context fields from the parent ProcessEvent are passed through for
    services that need them.

    Uses ``await bus.emit(...).now()`` (queue-jump) so direct stdout consumers
    finish before the next line is read. Consumers may enqueue downstream domain
    events without holding the subprocess open while those event handlers run.
    """

    line: str
    plugin_name: str = ""
    hook_name: str = ""
    output_dir: str = ""
    start_ts: str = ""
    end_ts: str = ""
    output_files: list[OutputFile] = Field(default_factory=list)
    event_timeout: float | None = 360.0


class ProcessStderrEvent(BaseEvent):
    """A diagnostic chunk for live progress, NOT a hook protocol record.

    Stderr can report dependency waits, PID/CDP details or errors before/after
    the Process ready record. Giving stderr its own event lets users see those diagnostics
    without releasing the scheduler early or interpreting JSON logs as results.
    Never merge this channel into ProcessStdoutEvent for display convenience.
    ``line`` preserves complete diagnostic lines from one read; consumers that
    display a single summary should select its latest nonempty diagnostic.
    """

    line: str
    plugin_name: str = ""
    hook_name: str = ""
    output_dir: str = ""
    start_ts: str = ""
    end_ts: str = ""
    event_timeout: float | None = 360.0
    # Consumers receive diagnostics live; the process completion record and
    # hook log own their durable copy. No later runtime query needs this line.
    event_ttl: float | None = 0


# ── Machine config update ────────────────────────────────────────────────────


class MachineEvent(BaseEvent):
    """Update runtime machine config.

    Consumers reconstruct the current runtime config from these events in bus
    history. No machine config derived during a run is persisted by abx-dl.
    """

    model_config = ConfigDict(populate_by_name=True)
    method: str = Field(default="", validation_alias="_method")
    key: str = ""
    value: Any = None
    config: dict[str, Any] | None = None
    config_type: Literal["user", "derived"] = "derived"
    event_timeout: float | None = 10.0


class TagEvent(BaseEvent):
    """A hook emitted a tag to attach to the current snapshot."""

    model_config = ConfigDict(extra="ignore")

    name: str
    snapshot_id: str = ""
    event_timeout: float | None = 10.0


# ── ArchiveResult notification ────────────────────────────────────────────


class ArchiveResultEvent(BaseEvent):
    """An ArchiveResult was produced by a hook.

    Emitted by ArchiveResultService in two cases:

    1. **Inline from stdout**: when a hook outputs ``{"type": "ArchiveResult", ...}``
       JSONL during execution (via ProcessStdoutEvent routing). Output metadata
       fields (output_files, start_ts, end_ts) reflect the current process
       context at the moment the line was emitted.

    2. **Completion reconciliation**: an abnormal exit corrects any earlier
       result to failed (or skipped for the explicit skipped sentinel). Without
       a reported result, a clean exit produces noresult, never inferred success
       from files that may be metadata or leftovers from another hook/attempt.
       A cancelled event records an interrupted attempt, not an extraction
       failure. Consumers may preserve saved bytes and already-final results;
       any still-running projection must no longer imply active execution.

    Both cases carry output_files, start_ts, end_ts copied from the process context.
    """

    snapshot_id: str = ""
    plugin: str = ""
    id: str = ""
    hook_name: str = ""
    status: str = ""
    output_str: str = ""
    output_json: dict[str, Any] | None = None
    output_files: list[OutputFile] = Field(default_factory=list)
    start_ts: str = ""
    end_ts: str = ""
    error: str = ""
    event_timeout: float | None = 10.0
