"""Shared crawl lifecycle event sequencing."""

from contextlib import ExitStack
from pathlib import Path
from typing import ClassVar
import traceback

from abxbus import BaseEvent, EventBus
from abxpkg.binary_service import BinaryEvent

from ..events import (
    CrawlAbortEvent,
    CrawlCleanupEvent,
    CrawlCompletedEvent,
    CrawlEvent,
    CrawlStartEvent,
    CrawlSetupEvent,
    MachineEvent,
    ProcessCompletedEvent,
    ProcessStartedEvent,
    SnapshotCompletedEvent,
    SnapshotEvent,
    slow_warning_timeout,
)
from ..models import Snapshot
from .base import BaseService


class SnapshotAttemptError(RuntimeError):
    """Capture attempts failed after independent work and cleanup finished."""


class CrawlLifecycleService(BaseService):
    """Run setup, start, cleanup and completion on the same crawl bus."""

    LISTENS_TO: ClassVar[list[type[BaseEvent]]] = [
        CrawlEvent,
        CrawlAbortEvent,
        ProcessCompletedEvent,
        SnapshotCompletedEvent,
    ]
    EMITS: ClassVar[list[type[BaseEvent]]] = [
        CrawlSetupEvent,
        CrawlStartEvent,
        CrawlCleanupEvent,
        CrawlCompletedEvent,
    ]

    def __init__(
        self,
        bus: EventBus,
        *,
        url: str,
        snapshot: Snapshot,
        output_dir: Path,
        crawl_setup_phase_timeout: float = 300.0,
        snapshot_phase_timeout: float = 300.0,
        crawl_cleanup_phase_timeout: float = 300.0,
    ) -> None:
        self.url = url
        self.snapshot = snapshot
        self.output_dir = output_dir
        self.crawl_setup_phase_timeout = crawl_setup_phase_timeout
        self.snapshot_phase_timeout = snapshot_phase_timeout
        self.crawl_cleanup_phase_timeout = crawl_cleanup_phase_timeout
        self._abort: CrawlAbortEvent | None = None
        self._active_crawl_event_ids: set[str] = set()
        self._completed_crawl_event_ids: set[str] = set()
        self._failed_snapshots: dict[str, dict[str, str]] = {}
        self._failed_setup_hooks: dict[str, set[str]] = {}
        super().__init__(bus)
        self.bus.on(CrawlEvent, self.on_CrawlEvent)
        self.bus.on(CrawlAbortEvent, self.on_CrawlAbortEvent)
        self.bus.on(ProcessCompletedEvent, self.on_ProcessCompletedEvent)
        self.bus.on(SnapshotCompletedEvent, self.on_SnapshotCompletedEvent)

    @property
    def abort_requested(self) -> bool:
        return self._abort is not None

    async def on_CrawlEvent(self, event: CrawlEvent) -> None:
        if event.output_dir != str(self.output_dir) or event.snapshot_id != self.snapshot.id:
            return
        if event.event_id in self._active_crawl_event_ids or event.event_id in self._completed_crawl_event_ids:
            return
        self._active_crawl_event_ids.add(event.event_id)
        self._failed_snapshots[event.event_id] = {}
        self._failed_setup_hooks[event.event_id] = set()
        try:
            # A large parser can evict the install phase before the next
            # snapshot. Hooks still need the machine config and provider env,
            # including each binary's parent request to compute its env delta.
            with ExitStack() as retained:
                for fact in self.bus.event_history.values():
                    if isinstance(fact, (BinaryEvent, MachineEvent)):
                        retained.enter_context(self.bus.event_history.retain(fact))
                await self._run_root_crawl_event(event, retained)
        finally:
            self._active_crawl_event_ids.discard(event.event_id)
            self._completed_crawl_event_ids.add(event.event_id)
            self._failed_snapshots.pop(event.event_id, None)
            self._failed_setup_hooks.pop(event.event_id, None)

    async def _run_root_crawl_event(self, event: CrawlEvent, retained: ExitStack) -> None:
        failure: BaseException | None = None
        try:
            if not self.abort_requested:
                setup = await event.emit(
                    CrawlSetupEvent(
                        url=self.url,
                        snapshot_id=self.snapshot.id,
                        output_dir=str(self.output_dir),
                        event_timeout=self.crawl_setup_phase_timeout,
                        event_handler_slow_timeout=slow_warning_timeout(self.crawl_setup_phase_timeout),
                    ),
                ).now()
                await setup.event_results_list()
                # Setup now resolves the binaries. Keep its provider environments
                # and derived paths through the last snapshot and cleanup.
                for fact in self.bus.event_history.values():
                    if isinstance(fact, (BinaryEvent, MachineEvent)) and self.bus.event_is_child_of(fact, event):
                        retained.enter_context(self.bus.event_history.retain(fact))
            if not self.abort_requested:
                start = await event.emit(
                    CrawlStartEvent(
                        url=self.url,
                        snapshot_id=self.snapshot.id,
                        output_dir=str(self.output_dir),
                        event_timeout=self.snapshot_phase_timeout,
                        event_handler_slow_timeout=slow_warning_timeout(self.snapshot_phase_timeout),
                    ),
                ).now()
                await start.event_results_list()
        except BaseException as phase_error:
            failure = phase_error
        if self._abort and self._abort.error:
            if failure is None:
                failure = RuntimeError(self._abort.error)
            else:
                failure.add_note(self._abort.error)
        try:
            await self._run_cleanup(event)
        except BaseException as cleanup_error:
            if failure is None or not isinstance(cleanup_error, Exception):
                if failure is not None:
                    cleanup_error.add_note(f"Crawl execution also failed: {failure}")
                failure = cleanup_error
            else:
                failure.add_note(f"Crawl cleanup also failed: {cleanup_error}")
        if failure is not None and not isinstance(failure, Exception):
            raise failure
        # A takeover relinquishes execution to another owner. Explicit user
        # abort still finishes this crawl's lifecycle after resources stop.
        if self._abort and self._abort.interrupted:
            return
        started = await self.bus.filter(ProcessStartedEvent, child_of=event, past=True, future=False)
        if any(process.subprocess.returncode is None for process in started):
            # A consumer failure can end an execution; live output writers
            # cannot. Never publish finality merely because cleanup returned.
            if failure is not None:
                raise failure
            raise RuntimeError(f"Crawl {self.snapshot.id} still has running hook processes")
        failed_snapshots = self._failed_snapshots[event.event_id]
        if failed_snapshots:
            snapshot_failure = SnapshotAttemptError(
                f"{len(failed_snapshots)} snapshot attempt(s) failed: {', '.join(sorted(failed_snapshots))}. "
                "See hook completion records for the original errors.",
            )
            for snapshot_id, error in failed_snapshots.items():
                snapshot_failure.add_note(f"Snapshot {snapshot_id}: {error}")
            if failure is None:
                failure = snapshot_failure
            else:
                failure.add_note("".join(traceback.format_exception(snapshot_failure)))
        failed_setup_hooks = self._failed_setup_hooks[event.event_id]
        if failed_setup_hooks:
            setup_error = "; ".join(f"Crawl setup hook {hook} failed" for hook in sorted(failed_setup_hooks))
            if failure is None:
                failure = RuntimeError(setup_error)
            else:
                failure.add_note(setup_error)
        # Completion means this execution settled, not that all captures
        # succeeded or that an embedder's queue is empty. Persist its failure
        # before surfacing the original exception to the CLI caller.
        try:
            completed = await event.emit(
                CrawlCompletedEvent(
                    url=self.url,
                    snapshot_id=self.snapshot.id,
                    output_dir=str(self.output_dir),
                    error="".join(traceback.format_exception(failure)) if failure is not None else "",
                ),
            ).now()
            await completed.event_results_list()
        except Exception as completion_error:
            if failure is not None:
                failure.add_note(f"Crawl completion also failed: {completion_error}")
                raise failure from completion_error
            raise
        if failure is not None:
            raise failure

    async def _run_cleanup(self, event: CrawlEvent) -> None:
        cleanup = await event.emit(
            CrawlCleanupEvent(
                url=self.url,
                snapshot_id=self.snapshot.id,
                output_dir=str(self.output_dir),
                event_timeout=self.crawl_cleanup_phase_timeout,
                event_handler_slow_timeout=slow_warning_timeout(self.crawl_cleanup_phase_timeout),
            ),
        ).now()
        await cleanup.event_results_list()

    async def on_CrawlAbortEvent(self, event: CrawlAbortEvent) -> None:
        if self._abort is None or event.interrupted:
            self._abort = event

    async def on_ProcessCompletedEvent(self, event: ProcessCompletedEvent) -> None:
        if event.status != "failed" or event.cancelled:
            return
        crawl = await self.bus.find(
            CrawlEvent,
            past=True,
            future=False,
            where=lambda candidate: candidate.event_id in self._active_crawl_event_ids and self.bus.event_is_child_of(event, candidate),
        )
        if crawl is None:
            return
        setup = await self.bus.find(
            CrawlSetupEvent,
            past=True,
            future=False,
            where=lambda candidate: self.bus.event_is_child_of(event, candidate),
        )
        if setup is not None:
            # Only hooks that actually ran can fail setup. A catalog scan would
            # wait for deliberately disabled hooks and cannot distinguish them
            # from missing work. Optional behavior belongs in the hook's exit.
            if not event.is_background:
                self._failed_setup_hooks[crawl.event_id].add(f"{event.plugin_name}:{event.hook_name}")
            return
        if event.pid:
            return
        snapshot = await self.bus.find(
            SnapshotEvent,
            past=True,
            future=False,
            where=lambda candidate: self.bus.event_is_child_of(event, candidate),
        )
        if snapshot is not None:
            # Keep failure IDs and diagnostics while their completion facts are live:
            # database embedders may expire projected snapshot history. Report
            # preparation errors after all independent work, never ordinary
            # provider exits or user cancellations as orchestration failures.
            self._failed_snapshots[crawl.event_id].setdefault(snapshot.snapshot_id, event.stderr)

    async def on_SnapshotCompletedEvent(self, event: SnapshotCompletedEvent) -> None:
        if not event.error:
            return
        crawl = await self.bus.find(
            CrawlEvent,
            past=True,
            future=False,
            where=lambda candidate: candidate.event_id in self._active_crawl_event_ids and self.bus.event_is_child_of(event, candidate),
        )
        if crawl is not None:
            # Keep the terminal failure while its fact is live: embedders may
            # expire projected history before the queue finishes. Ordinary
            # failed hook results already have their own per-plugin semantics.
            self._failed_snapshots[crawl.event_id][event.snapshot_id] = event.error
