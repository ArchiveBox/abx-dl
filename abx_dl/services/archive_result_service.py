"""ArchiveResultService — owns ArchiveResult construction from hook output."""

import asyncio
import json
from functools import partial
from pathlib import Path
from collections.abc import Callable
from typing import Any, ClassVar

from abxbus import BaseEvent, EventBus
from abxbus.event_handler import EventHandlerAbortedError, EventHandlerCancelledError
from pydantic import ValidationError

from ..events import (
    PROCESS_EXIT_SKIPPED,
    ArchiveResultEvent,
    ProcessCompletedEvent,
    ProcessEvent,
    ProcessStartedEvent,
    ProcessStdoutEvent,
    SnapshotEvent,
)
from ..models import ArchiveResult, write_jsonl
from ..catalog import PluginCatalog
from ..output_files import OutputFile, OutputManifest, output_file_from_path, scan_output_files
from .base import BaseService


def reported_files(directory: Path, primary: str, reported: Any) -> list[OutputFile]:
    """Read only the paths named by this emission, including a shared primary."""
    from abx_plugins.plugins.base.filesystem import resolve_contained_file

    # Names are hints from a subprocess. Never trust its size, accept absolute
    # paths or chmod a path through a symlink. The final scan sanitizes the tree.
    paths = OutputManifest.from_value(reported).as_mapping()
    for line in primary.splitlines():
        if line.strip():
            paths.setdefault(line.strip(), {})

    files = {}
    for key, info in paths.items():
        path = Path(key)
        if not path.parts or path.is_absolute() or ".." in path.parts or "://" in key or ".hooks" in path.parts:
            continue
        # Host paths can be plugin-prefixed, relative to the plugin, or
        # point at another producer in this snapshot (e.g. staticfile).
        local = path.relative_to(directory.name) if path.parts[0] == directory.name else path
        candidates = [path] if info.get("root_relative") else [Path(directory.name) / local]
        if len(path.parts) > 1 and path != candidates[0]:
            candidates.append(path)
        for relative in candidates:
            try:
                with resolve_contained_file(directory.parent, relative) as (_, metadata):
                    shared = relative.parts[0] != directory.name
                    base = directory.parent if shared else directory
                    output = output_file_from_path(directory.parent / relative, relative_to=base, size=metadata.st_size)
                    if info.get("mimetype"):
                        output.mimetype = info["mimetype"]
                    if shared:
                        output = output.model_copy(update={"root_relative": True})
                    files[relative] = output
                    break
            except (OSError, ValueError):
                continue
    return list(files.values())


class ArchiveResultService(BaseService):
    """Builds ArchiveResult records from hook output and process completion.

    Listens for two events:

    1. **ProcessStdoutEvent** (type=ArchiveResult): the hook's
       self-reported result. Emits an ArchiveResultEvent and writes it to
       index.jsonl immediately.

    2. **ProcessCompletedEvent**: only for ``on_Snapshot`` hooks, reconciles
       the reported result with the actual exit:
       - Cancellation records an interrupted attempt with a ``cancelled`` event.
         Consumers may preserve saved bytes and already-final results while
         ending any still-running projection; stopping is not capture failure.
       - Nonzero exit overrides an earlier result with ``failed`` (or
         ``skipped`` for the explicit skipped sentinel).
       - Zero exit preserves a reported result; without one it produces
         ``noresult``. Finishing a process is not proof of captured output.

       Install, CrawlSetup, and BinaryRequest hooks are excluded — they don't
       produce ArchiveResults.
       Uses ``bus.find()`` to check whether an ArchiveResultEvent was already
       emitted for this hook, avoiding the need for manual pending-state tracking.

    Plain stdout is the scheduler's readiness signal, not a success record.
    Hooks must explicitly report the output they actually produced. Do not
    restore directory-based success inference (removed in 40c5e547): several
    hooks/retries share a directory containing metadata, partial or old files.
    Immediate result events let completed parsers persist discovered URLs before
    the whole snapshot finishes, but a later crash must still correct that result.
    """

    LISTENS_TO: ClassVar[list[type[BaseEvent]]] = [
        ProcessStdoutEvent,
        ProcessCompletedEvent,
    ]
    EMITS: ClassVar[list[type[BaseEvent]]] = [ArchiveResultEvent]

    shared_file: Callable[[dict[str, str], Path], bool] | None = None

    def __init__(self, bus: EventBus, *, emit_jsonl: bool, catalog: PluginCatalog | None = None):
        self.emit_jsonl = emit_jsonl
        self.catalog = catalog if catalog is not None else PluginCatalog.discover()
        super().__init__(bus)
        self.bus.on(ProcessStdoutEvent, self.on_ProcessStdoutEvent)
        self.bus.on(ProcessCompletedEvent, self.on_ProcessCompletedEvent)

    async def on_ProcessStdoutEvent(self, event: ProcessStdoutEvent) -> None:
        """Handle inline ArchiveResult records from hook stdout.

        The owning snapshot is resolved from ancestor SnapshotEvents on the bus.
        """
        try:
            record = json.loads(event.line)
        except (json.JSONDecodeError, ValueError):
            return
        if not isinstance(record, dict):
            return
        archive_result_payload: dict[str, Any] = {str(key): value for key, value in record.items()}
        if "type" not in archive_result_payload or archive_result_payload["type"] != "ArchiveResult":
            return
        started_process = await self.bus.find(
            ProcessStartedEvent,
            past=True,
            future=False,
            where=lambda candidate: self.bus.event_is_parent_of(candidate, event),
        )
        assert isinstance(started_process, ProcessStartedEvent)
        process_event = await self.bus.find(
            ProcessEvent,
            past=True,
            future=False,
            where=lambda candidate: self.bus.event_is_parent_of(candidate, started_process),
        )
        assert isinstance(process_event, ProcessEvent)
        # Standalone execute_hook() can share the capture bus without owning
        # a SnapshotEvent. Its output belongs only to its process completion.
        if process_event.event_parent_id is None:
            return
        snapshot_event = await self.bus.find(
            SnapshotEvent,
            past=True,
            future=False,
            where=lambda candidate: self.bus.event_is_child_of(process_event, candidate),
        )
        assert isinstance(snapshot_event, SnapshotEvent)

        output_dir = Path(event.output_dir)
        # Keep even individual path validation off the event loop. A remote
        # stat must not block other hooks from reporting readiness. The host
        # collects unreported side files and sanitizes them after cleanup.
        plugin = self.catalog.get(event.plugin_name)
        primary_output = "" if plugin and plugin.config.output_str_type == "text" else str(archive_result_payload.get("output_str") or "")
        if process_event._output_paths is not None:
            output_files = await asyncio.to_thread(reported_files, output_dir, primary_output, record.get("output_files"))
        else:
            output_files = await asyncio.to_thread(
                scan_output_files,
                output_dir,
                containment_root=output_dir.parent,
                primary_output=primary_output,
                shared_file=partial(self.shared_file, process_event.env) if self.shared_file else None,
            )
        archive_result_payload["snapshot_id"] = snapshot_event.snapshot_id
        archive_result_payload["plugin"] = event.plugin_name
        archive_result_payload["hook_name"] = event.hook_name
        archive_result_payload["output_files"] = output_files
        try:
            ar = ArchiveResult(**archive_result_payload)
        except ValidationError:
            return

        index_path = Path(event.output_dir).parent / "index.jsonl"
        await asyncio.to_thread(write_jsonl, index_path, ar, also_print=self.emit_jsonl)
        await event.emit(
            ArchiveResultEvent(
                snapshot_id=ar.snapshot_id,
                plugin=ar.plugin,
                id=ar.id,
                hook_name=ar.hook_name,
                status=ar.status,
                output_files=output_files,
                start_ts=event.start_ts,
                end_ts=event.end_ts,
                output_str=ar.output_str,
                output_json=ar.output_json,
                error=ar.error or "",
            ),
        ).now()

    async def on_ProcessCompletedEvent(self, event: ProcessCompletedEvent) -> None:
        """Reconcile reported results with the actual hook exit status."""
        if not event.hook_name.startswith("on_Snapshot"):
            return

        process_event = await self.bus.find(
            ProcessEvent,
            past=True,
            future=False,
            where=lambda candidate: self.bus.event_is_parent_of(candidate, event),
        )
        assert isinstance(process_event, ProcessEvent)
        # Standalone execute_hook() can share the capture bus without owning
        # a SnapshotEvent. Its output belongs only to its process completion.
        if process_event.event_parent_id is None:
            return
        started_process = await self.bus.find(
            ProcessStartedEvent,
            child_of=process_event,
            past=True,
            future=False,
        )
        # Directory/file preparation can fail before an OS process exists.
        # Successful completion still requires a real process-start event.
        assert isinstance(started_process, ProcessStartedEvent) or event.exit_code != 0
        snapshot_event = await self.bus.find(
            SnapshotEvent,
            past=True,
            future=False,
            where=lambda candidate: self.bus.event_is_child_of(process_event, candidate),
        )
        assert isinstance(snapshot_event, SnapshotEvent)
        existing = (
            await self.bus.find(
                ArchiveResultEvent,
                child_of=started_process,
                past=True,
                future=False,
            )
            if started_process is not None
            else None
        )
        # A hook may report output while its process is still alive. Returning
        # merely because a record exists would hide a later crash or user stop.
        # Only a clean, uncancelled exit needs no further completion fact.
        if existing is not None and event.exit_code == 0 and not event.cancelled:
            # Emission alone does not prove that persistence consumers completed.
            # A stored handler timeout is an error, not a user's cancellation.
            try:
                await existing.event_results_list()
            except (EventHandlerAbortedError, EventHandlerCancelledError) as error:
                raise RuntimeError(f"ArchiveResult consumers did not complete for {event.plugin_name}:{event.hook_name}") from error
            return

        if event.cancelled:
            # Failure cards and "retry failed" should describe broken captures,
            # not a user's choice to stop waiting. Report the interruption so
            # consumers can end the running attempt without discarding bytes
            # or already-final results that remain useful.
            ar = ArchiveResult(
                snapshot_id=snapshot_event.snapshot_id,
                plugin=event.plugin_name,
                hook_name=event.hook_name,
                status="cancelled",
                output_files=event.output_files,
            )
        elif event.exit_code == PROCESS_EXIT_SKIPPED:
            # The explicit skipped sentinel is distinct from a failed exit.
            ar = ArchiveResult(
                snapshot_id=snapshot_event.snapshot_id,
                plugin=event.plugin_name,
                hook_name=event.hook_name,
                status="skipped",
                output_files=event.output_files,
            )
        elif event.exit_code != 0:
            # An unexpected failure overrides even an earlier success record.
            # Controlled cancellation was handled above; do not mix it into
            # errors that a user may need to investigate before retrying.
            ar = ArchiveResult(
                snapshot_id=snapshot_event.snapshot_id,
                plugin=event.plugin_name,
                hook_name=event.hook_name,
                status="failed",
                output_files=event.output_files,
                error=event.stderr or f"Hook exited with code {event.exit_code}",
            )
        else:
            ar = ArchiveResult(
                snapshot_id=snapshot_event.snapshot_id,
                plugin=event.plugin_name,
                hook_name=event.hook_name,
                status="noresult",
                output_files=event.output_files,
            )

        if existing is not None:
            # Reconcile the same result, rather than leave a separate successful
            # record behind for JSONL consumers when the process later fails.
            ar.id = existing.id
            # Correct lifecycle status without erasing the hook's own output
            # description/error details or structured partial-result metadata.
            ar.output_str = existing.output_str
            ar.output_json = existing.output_json
            if process_event._output_paths is not None:
                # A late exit corrects status without losing the files already
                # validated on stdout. Exit only carries scheduling markers.
                ar.output_files = existing.output_files

        index_path = Path(event.output_dir).parent / "index.jsonl"
        await asyncio.to_thread(write_jsonl, index_path, ar, also_print=self.emit_jsonl)
        completed_result = await event.emit(
            ArchiveResultEvent(
                snapshot_id=ar.snapshot_id,
                plugin=ar.plugin,
                id=ar.id,
                hook_name=ar.hook_name,
                status=ar.status,
                output_files=ar.output_files,
                start_ts=event.start_ts,
                end_ts=event.end_ts,
                output_str=ar.output_str,
                output_json=ar.output_json,
                error=ar.error or "",
            ),
        ).now()
        try:
            await completed_result.event_results_list()
        except (EventHandlerAbortedError, EventHandlerCancelledError) as error:
            raise RuntimeError(f"ArchiveResult consumers did not complete for {event.plugin_name}:{event.hook_name}") from error
