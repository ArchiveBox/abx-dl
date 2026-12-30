"""SnapshotService — orchestrates the snapshot extraction phase."""

import asyncio
from graphlib import TopologicalSorter
from fnmatch import fnmatchcase
from dataclasses import dataclass, field
from ipaddress import IPv4Address
from datetime import UTC, datetime
import json
import os
import re
import stat
import traceback
from urllib.parse import urlsplit
from inspect import isawaitable
from pathlib import Path
from typing import ClassVar
from collections.abc import Awaitable, Callable

from abxbus import BaseEvent, EventBus
from abx_plugins.plugins.base.utils import matches_url

from ..catalog import PluginCatalog, order_hooks
from pydantic import ValidationError

from ..config import GlobalConfig, RuntimeConfig, get_plugin_env
from ..events import (
    ArchiveResultEvent,
    CrawlAbortEvent,
    CrawlStartEvent,
    ProcessEvent,
    ProcessCompletedEvent,
    ProcessKillEvent,
    ProcessStartedEvent,
    ProcessStdoutEvent,
    SnapshotCleanupEvent,
    SnapshotCompletedEvent,
    SnapshotDiscoveredEvent,
    SnapshotEvent,
    slow_warning_timeout,
)
from ..limits import parse_filesize_to_bytes
from ..models import Snapshot
from ..models import ArchiveResult, Hook, Plugin, PluginEnv, write_jsonl
from ..output_files import remove_empty_output_dirs
from .base import (
    BaseService,
    ProcessExitedBeforeReadyError,
    run_event_now,
    wait_for_crawl_resume,
    wait_for_process_completed,
    wait_for_process_ready,
    wait_for_process_start,
    wait_for_stopped_process,
)
from .binary_service import build_plugin_process_env


def _matches_input_url(url: str, patterns: list[str]) -> bool | None:
    # Only decide for ordinary absolute URLs whose authority also has
    # unambiguous browser semantics. The hook owns every other case.
    if not url.isascii() or any(ch.isspace() or ord(ch) < 32 or ord(ch) == 127 for ch in url) or "\\" in url:
        return None
    try:
        parsed = urlsplit(url)
        if parsed.scheme not in ("http", "https") or not re.fullmatch(r"[A-Za-z0-9.-]+(?::[0-9]+)?", parsed.netloc):
            return None
        port = parsed.port
        host = parsed.hostname
    except ValueError:
        return None
    if host is None or (port is not None and not 0 <= port <= 65535):
        return None
    labels = host.removesuffix(".").split(".")
    # WHATWG also accepts some numeric spellings and normalizes IDNA. Avoid
    # treating a hostname we cannot verify as an ordinary nonmatching URL.
    if all(label.isdecimal() for label in labels):
        try:
            IPv4Address(host)
        except ValueError:
            return None
    elif not labels[-1][:1].isalpha() or not all(
        re.fullmatch(r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?", label) and not label.startswith("xn--") for label in labels
    ):
        return None
    return matches_url(parsed, patterns)


def _read_input_urls(source: Path, requested_url: str, exit_code: int) -> tuple[str, ...] | None:
    try:
        with open(source, "rb", opener=lambda path, flags: os.open(path, flags | os.O_NOFOLLOW | os.O_NONBLOCK)) as handle:
            if not stat.S_ISREG(os.fstat(handle.fileno()).st_mode):
                return None
            raw = handle.read(65537)
        if len(raw) > 65536:
            return None
        nav = json.loads(raw)
    except (OSError, ValueError):
        return None
    # Provider hooks use this same cached pageUrl even on navigation
    # failure. Keep the original and every possible redirect in the match.
    if not isinstance(nav, dict) or exit_code not in (0, 1):
        return None
    initial_url = nav.get("url")
    observed = [nav[key] for key in ("finalUrl", "pageUrl") if nav.get(key) is not None]
    if not isinstance(initial_url, str) or not initial_url or not observed or not all(isinstance(url, str) and url for url in observed):
        return None
    # A failed request can leave the new tab on its empty document. It
    # cannot match an HTTP provider, so only the source URLs matter.
    if exit_code == 1:
        observed = [url for url in observed if url not in ("about:blank", "chrome-error://chromewebdata/")]
    return tuple(dict.fromkeys((requested_url, initial_url, *observed)))


def _write_unrelated_input_result(output_dir: Path, result: ArchiveResult, *, also_print: bool) -> bool:
    # Work for this snapshot has one owner. Check again at publication, not
    # when navigation finished, because an earlier hook can retain outputs.
    try:
        output_dir.joinpath(result.plugin).lstat()
    except FileNotFoundError:
        write_jsonl(output_dir / "index.jsonl", result, also_print=also_print)
        return True
    except OSError:
        pass
    return False


@dataclass
class _SnapshotURLs:
    pending: list[tuple[str, str, list[str]]] = field(default_factory=list)
    excluded: set[tuple[str, str]] = field(default_factory=set)
    preparing: list[asyncio.Task[None]] = field(default_factory=list)
    prepared_dirs: dict[Path, asyncio.Event] = field(default_factory=dict)


class SnapshotService(BaseService):
    """Orchestrates the snapshot phase: extraction hooks, cleanup, completion.

    The SnapshotEvent is emitted by CrawlLifecycleService after the
    install and crawl-setup phases have already completed::

        InstallEvent
        CrawlEvent
        ├── CrawlSetupEvent (crawl-setup hooks)
        ├── CrawlStartEvent
        │   └── SnapshotEvent (depth=0)                    # triggers this service
        │       │
        │       │  ── Snapshot hook handlers run serially ──
        │       │  (the event matching this service's snapshot context)
        │       │
        │       ├── Background snapshot hook
        │       │   └── ProcessEvent
        │       │       ├── ProcessStdoutEvent
        │       │       │   ├── SnapshotDiscoveredEvent
        │       │       │   └── ArchiveResultEvent (inline)
        │       │       └── ProcessCompletedEvent
        │       │           └── ArchiveResultEvent (enriched)
        │       ├── Foreground snapshot hooks
        │       ├── Final file consumers
        │       │
        │       │  ── After all hook handlers ──
        │       │
        │       ├── SnapshotCleanupEvent
        │       │   └── ProcessKillEvent × N
        │       └── SnapshotCompletedEvent
        │
        ├── CrawlCleanupEvent
        └── CrawlCompletedEvent

    Each service instance handles only the exact SnapshotEvent matching its
    injected snapshot and output directory. Hook-emitted discovery records are
    routed to SnapshotDiscoveredEvent facts, never back into executable work.

    RuntimeConfig is injected for this snapshot so shared-bus MachineEvent
    history from another snapshot cannot change its hook environment or limits.
    Run-local bookkeeping follows the hook events:
    - discovered snapshot flow is derived from ProcessStdoutEvent ancestry
    - background hook cleanup is driven by ProcessStartedEvent / ProcessCompletedEvent
    - snapshot size is accounted in memory; the embedding app owns crawl budgets
    """

    LISTENS_TO: ClassVar[list[type[BaseEvent]]] = [
        ArchiveResultEvent,
        ProcessCompletedEvent,
        CrawlAbortEvent,
        ProcessStdoutEvent,
        SnapshotEvent,
        SnapshotCleanupEvent,
    ]
    EMITS: ClassVar[list[type[BaseEvent]]] = [
        ArchiveResultEvent,
        ProcessEvent,
        ProcessKillEvent,
        SnapshotDiscoveredEvent,
        SnapshotCleanupEvent,
        SnapshotCompletedEvent,
    ]

    # Standalone callers still need a complete per-hook inventory. ArchiveBox
    # owns a final snapshot walk and can defer unreported files until then.
    defer_output_scan = False

    def __init__(
        self,
        bus: EventBus,
        *,
        url: str,
        snapshot: Snapshot,
        output_dir: Path,
        catalog: PluginCatalog,
        config: RuntimeConfig,
        snapshot_phase_timeout: float = 300.0,
        snapshot_cleanup_phase_timeout: float = 300.0,
        abort_requested: Callable[[], bool | Awaitable[bool]] | None = None,
        selected_hooks_by_plugin: dict[str, set[str] | None] | None = None,
        emit_jsonl: bool = False,
        subscribe: bool = True,
    ):
        self.url = url
        self.snapshot = snapshot
        self.output_dir = output_dir
        self.hooks: list[tuple[Plugin, Hook]] = []
        self.catalog = catalog
        for plugin in catalog.values():
            if selected_hooks_by_plugin is not None and plugin.name not in selected_hooks_by_plugin:
                continue
            selected_hook_names = selected_hooks_by_plugin.get(plugin.name) if selected_hooks_by_plugin is not None else None
            for hook in plugin.filter_hooks("Snapshot"):
                if (
                    selected_hook_names is not None
                    and hook.id not in selected_hook_names
                    and hook.name not in selected_hook_names
                    and Path(hook.name).stem not in selected_hook_names
                ):
                    continue
                self.hooks.append((plugin, hook))
        self.hooks = order_hooks(self.hooks)
        # Hosts can defer the file inventory. Watch only declared navigation
        # outputs so URL selection still sees a fresh document in that mode.
        self._navigation_paths = {
            plugin.name: self.output_dir / plugin.name / path
            for plugin in catalog.values()
            for node in plugin.manifest.get("canonical_outputs", ())
            if node.get("name") == "navigation" and (path := node.get("contentUrl"))
        }
        self._each = [
            (plugin, hook, rule) for plugin, hook in self.hooks if (rule := plugin.config.hooks.get(hook.action)) and rule.run == "each"
        ]
        self._published: dict[str, list[str]] = {}
        self._seen_inputs: set[tuple[str, str]] = set()
        self._consumed: dict[str, int] = {}
        self._readers: dict[str, asyncio.Task[None]] = {}
        self._pending_hooks = {hook.id for _, hook in self.hooks}
        self._input_context: tuple[SnapshotEvent, _SnapshotURLs, asyncio.Event] | None = None
        self.snapshot_phase_timeout = snapshot_phase_timeout
        self.snapshot_cleanup_phase_timeout = snapshot_cleanup_phase_timeout
        self.abort_requested = False
        self._crawl_resource_failed = False
        self._abort_signal = asyncio.Event()
        self.abort_error = ""
        self.abort_requested_callback = abort_requested
        self.snapshot_max_size = max(0, parse_filesize_to_bytes(config.user.model_dump(mode="json").get("SNAPSHOT_MAX_SIZE") or 0))
        # A retry must get a fresh budget, without a hidden ledger in the output
        # directory blocking it. Hook metadata already supplies file sizes;
        # count each snapshot-relative path once: another plugin may publish
        # the same saved file as its primary output without copying its bytes.
        self._output_sizes: dict[str, int] = {}
        self.config: RuntimeConfig = config
        self.emit_jsonl = emit_jsonl
        self._hook_timeouts: dict[tuple[str, str], int] = {}
        self._snapshot_by_process: dict[str, SnapshotEvent] = {}
        self._active_snapshot_event_ids: set[str] = set()
        self._completed_snapshot_event_ids: set[str] = set()
        self._execution_interrupted = False
        super().__init__(bus)
        self.completion: SnapshotCompletedEvent | None = None
        self._handler_registrations = (
            [
                (ArchiveResultEvent, self.bus.on(ArchiveResultEvent, self.on_ArchiveResultEvent)),
                (ProcessCompletedEvent, self.bus.on(ProcessCompletedEvent, self.on_ProcessCompletedEvent)),
                (CrawlAbortEvent, self.bus.on(CrawlAbortEvent, self.on_CrawlAbortEvent)),
                (ProcessStdoutEvent, self.bus.on(ProcessStdoutEvent, self.on_ProcessStdoutEvent)),
                (SnapshotEvent, self.bus.on(SnapshotEvent, self.on_SnapshotEvent)),
                (SnapshotCleanupEvent, self.bus.on(SnapshotCleanupEvent, self.on_SnapshotCleanupEvent)),
            ]
            if subscribe
            else []
        )

    def close(self) -> None:
        for event_pattern, handler in reversed(self._handler_registrations):
            self.bus.off(event_pattern, handler)
        self._handler_registrations.clear()
        self._snapshot_by_process.clear()

    async def should_abort(self) -> bool:
        # The crawl gate stays closed after a shared resource failure. Already
        # admitted snapshots can still finish their saved-file hooks, unless
        # the owner is displaced or the user subsequently aborts.
        if self._crawl_resource_failed:
            return self.abort_requested
        if self.abort_requested or await wait_for_crawl_resume(self.bus):
            return True
        if self.abort_requested_callback is None:
            return False
        callback_result = self.abort_requested_callback()
        if isawaitable(callback_result):
            callback_result = await callback_result
        if bool(callback_result):
            self.abort_requested = True
            self._abort_signal.set()
            return True
        return False

    def _capture_stopped(self) -> bool:
        return bool(self.abort_error or (self.snapshot_max_size and sum(self._output_sizes.values()) >= self.snapshot_max_size))

    async def _runnable_hook_config(self, plugin: Plugin, hook: Hook) -> PluginEnv | None:
        """Return this snapshot's config for a hook, or None if config skips it."""
        plugin_config = await get_plugin_env(
            self.bus,
            plugin=plugin,
            run_output_dir=self.output_dir,
            extra_context={
                "snapshot_id": self.snapshot.id,
                "plugin": plugin.name,
                "hook_name": hook.name,
            },
            config=self.config,
        )
        if plugin.enabled_key in plugin.config.properties and not plugin_config[plugin.enabled_key]:
            return None
        if plugin_config.DRY_RUN:
            return None
        return plugin_config

    async def _should_create_output_dir(self, plugin: Plugin, hook: Hook) -> bool:
        # Preparing directories only needs the enable switch. Building the
        # whole environment here reads browser state once per hook
        # before the first one can even start. Resolve it at execution time
        # so later hooks see the browser identity published by earlier ones.
        key = plugin.enabled_key
        prop = plugin.config.properties.get(key, {})
        user = self.config.user
        if user.DRY_RUN:
            return False
        enabled = user[key] if key in user else prop.get("default")
        if (
            isinstance(enabled, bool)
            and prop.get("type") == "boolean"
            and "x-fallback" not in prop
            and key not in self.config.derived
            and key not in os.environ
            and not any(alias in user or alias in self.config.derived or alias in os.environ for alias in prop.get("x-aliases", ()))
        ):
            return enabled
        # Aliases, string coercion and overrides need the normal resolver.
        return await self._runnable_hook_config(plugin, hook) is not None

    async def _create_plugin_output_dirs(
        self,
        plugin_output_dirs: list[Path],
        stop: asyncio.Event,
        ready: dict[Path, asyncio.Event] | None = None,
    ) -> None:
        """Create the snapshot's plugin dirs ahead of the hooks that use them.

        On remote mounts each mkdir can be a synchronous object-store write
        (B2 directory markers: median ~250ms, tail of seconds). Paid
        inside each hook's ProcessEvent, ~60 hooks put many seconds of serial
        round trips on every snapshot's critical path. Running them here, while
        the first hooks execute, takes them off that path; a hook whose dir
        already exists skips its own mkdir.

        This is deliberately sequential, in hook order. Linux holds the parent
        directory's inode lock exclusively for the whole mkdir, so sibling
        mkdirs in one snapshot dir never overlap in the filesystem anyway, and
        a parallel batch would queue ahead of the running hook's own mkdir.
        Hook-order means the next hook's dir is always the next one created.

        The first listing of a new directory is a remote round trip too: the mount
        lists the object store before it serves a dir it has not listed yet
        (B2: ~85ms), and every hook lists its dir right before it spawns to
        version the files it will change. List each dir here as soon as it
        exists, beside the next mkdir (a child dir's listing does not take the
        snapshot dir's lock), so hooks find their listing already local.
        """
        listings: list[asyncio.Task[list[str] | list[bytes]]] = []
        ready = ready or {}
        try:
            for plugin_output_dir in plugin_output_dirs:
                if stop.is_set():
                    return
                try:
                    await asyncio.to_thread(plugin_output_dir.mkdir, parents=True, exist_ok=True)
                except OSError:
                    # Only an optimization: the hook's own mkdir reports the real
                    # error in that hook's result, as it would without this pass.
                    if event := ready.get(plugin_output_dir):
                        event.set()
                    continue
                listing = asyncio.create_task(asyncio.to_thread(os.listdir, plugin_output_dir))
                listings.append(listing)
                if event := ready.get(plugin_output_dir):
                    listing.add_done_callback(lambda _listing, prepared=event: prepared.set())
        finally:
            # Like the mkdirs, listings are only an optimization; the hook's own
            # listing reports any real error.
            try:
                await asyncio.gather(*listings, return_exceptions=True)
            finally:
                for event in ready.values():
                    event.set()

    async def _wait_for_hook_outputs(self, event: SnapshotEvent, consumer: Hook, inputs: list[str]) -> None:
        # The manifest opts a specific hook in; readiness never promises files
        # are final. Only earlier, successfully spawned producers in this
        # snapshot can block their consumer, not unselected or disabled hooks.
        sources = {pattern.partition("/")[0] for pattern in inputs}
        producer_keys = set()
        for plugin, hook in self.hooks:
            if hook is consumer:
                break
            if hook.is_background and any(fnmatchcase(plugin.name, name) for name in sources):
                producer_keys.add((plugin.name, hook.name))
        if not producer_keys:
            return

        async def wait_for_producers() -> None:
            settled: set[str] = set()
            while True:
                started = await self.bus.filter(
                    ProcessStartedEvent,
                    child_of=event,
                    past=True,
                    future=False,
                    where=lambda candidate: (
                        (candidate.plugin_name, candidate.hook_name) in producer_keys and candidate.event_id not in settled
                    ),
                )
                if not started:
                    return
                for producer in started:
                    completed = await self.bus.find(
                        ProcessCompletedEvent,
                        event_parent_id=producer.event_id,
                        past=True,
                        future=True,
                    )
                    if completed is None:
                        return
                    # ProcessService emits this only after exit, file scan, and
                    # output drain. Don't make an extractor failure fatal to a
                    # consumer that can read other outputs or fetch independently.
                    await wait_for_process_completed(completed, None)
                    if producer.interruption_done is not None:
                        await producer.interruption_done.wait()
                    settled.add(producer.event_id)
                # An existing interrupt choice may have started a replacement
                # in the same attempt. Observe its real start before continuing.

        producer_wait = asyncio.create_task(wait_for_producers())
        abort_wait = asyncio.create_task(self._abort_signal.wait())
        force_stop_wait = asyncio.create_task(event._force_stop_signal.wait())
        waiters = (producer_wait, abort_wait, force_stop_wait)
        try:
            done, _ = await asyncio.wait(waiters, return_when=asyncio.FIRST_COMPLETED)
            if producer_wait in done:
                producer_wait.result()
        finally:
            for waiter in waiters:
                if not waiter.done():
                    waiter.cancel()
            await asyncio.gather(*waiters, return_exceptions=True)

    async def _prepare_input_url_outputs(
        self,
        completed: ProcessCompletedEvent,
        patterns: _SnapshotURLs,
        stop: asyncio.Event,
    ) -> None:
        if not patterns.pending or completed.cancelled:
            return
        source_dir = Path(completed.output_dir)
        matching_dirs: dict[Path, None] = {}
        for output in completed.output_files:
            source = (self.output_dir if getattr(output, "root_relative", False) else source_dir) / output.path
            # Only this foreground child publishing a new marker proves that
            # navigation belongs to the current attempt, not an earlier run.
            if source != self._navigation_paths.get(completed.plugin_name):
                continue
            candidates, patterns.pending = patterns.pending, []
            urls = await asyncio.to_thread(_read_input_urls, source, self.url, completed.exit_code)
            if urls is None:
                continue
            for plugin_name, hook_name, pattern in candidates:
                matches = [_matches_input_url(url, pattern) for url in urls]
                if True in matches:
                    matching_dirs[self.output_dir / plugin_name] = None
                elif all(value is False for value in matches):
                    patterns.excluded.add((plugin_name, hook_name))
        if matching_dirs:
            ready = {path: asyncio.Event() for path in matching_dirs if path not in patterns.prepared_dirs}
            patterns.prepared_dirs.update(ready)
            if ready:
                patterns.preparing.append(asyncio.create_task(self._create_plugin_output_dirs(list(ready), stop, ready=ready)))

    def on_SnapshotEvent__for_hook(
        self,
        plugin: Plugin,
        hook: Hook,
        patterns: _SnapshotURLs,
        stop: asyncio.Event,
        *,
        source: str | None = None,
        source_index: int = 0,
    ):
        """Create the concrete SnapshotEvent handler for one snapshot hook."""

        rule = plugin.config.hooks.get(hook.action)
        settled = bool(rule and rule.run == "all")

        async def on_SnapshotEvent__hook(event: SnapshotEvent) -> None:
            if event.output_dir != str(self.output_dir) or event.snapshot_id != self.snapshot.id:
                return

            async def should_stop() -> bool:
                # A required resource can disappear while a dependent daemon is
                # starting. Release its readiness wait so cleanup can stop it,
                # while still allowing consumers of settled files to run.
                return event._force_stop_signal.is_set() or (not settled and self._capture_stopped()) or await self.should_abort()

            if await should_stop():
                return
            plugin_config = await self._runnable_hook_config(plugin, hook)
            if plugin_config is None:
                return
            # Disabled final-file consumers must not stop the snapshot's
            # background producers as a side effect of skipping their hook.
            # Consecutive readers share one flush. Rechecking the full shutdown
            # graph and all completion records for every reader is unnecessary.
            if settled and not event._background_cleaned:
                cleanup_event = SnapshotCleanupEvent(
                    url=event.url,
                    snapshot_id=event.snapshot_id,
                    output_dir=event.output_dir,
                    finalize_snapshot=False,
                    event_timeout=self.snapshot_cleanup_phase_timeout,
                )
                await run_event_now(event.emit(cleanup_event), self.snapshot_cleanup_phase_timeout)
                event._background_cleaned = True
            if settled and self._readers:
                await self._finish_readers()
            # A full flush already joined every earlier producer, including
            # its retries. Joining a second time here would rethrow a deferred
            # consumer failure before the remaining file readers can run.
            if not event._background_cleaned and rule and isinstance(rule.inputs, list) and rule.inputs and rule.run != "each":
                await self._wait_for_hook_outputs(event, hook, rule.inputs)
            if await should_stop():
                return
            plugin_output_dir = self.output_dir / plugin.name
            if prepared := patterns.prepared_dirs.get(plugin_output_dir):
                await prepared.wait()
                if await should_stop():
                    return
            if (plugin.name, hook.name) in patterns.excluded:
                ar = ArchiveResult(
                    snapshot_id=self.snapshot.id,
                    plugin=plugin.name,
                    hook_name=hook.name,
                    status="skipped",
                    output_str=f"No matching {plugin.name} URL",
                )
                if await asyncio.to_thread(_write_unrelated_input_result, self.output_dir, ar, also_print=self.emit_jsonl):
                    now = datetime.now(UTC).isoformat()
                    await run_event_now(
                        event.emit(
                            ArchiveResultEvent(
                                snapshot_id=ar.snapshot_id,
                                plugin=ar.plugin,
                                id=ar.id,
                                hook_name=ar.hook_name,
                                status=ar.status,
                                output_str=ar.output_str,
                                start_ts=now,
                                end_ts=now,
                            ),
                        ),
                    )
                    return
            runtime_env = plugin_config.to_env()
            env = await build_plugin_process_env(
                self.bus,
                catalog=self.catalog,
                plugin=plugin,
                runtime_env=runtime_env,
            )
            env["SNAP_DIR"] = str(self.output_dir)
            # PluginEnv already resolves default personas per output directory.
            # Preserve an explicitly prepared snapshot profile from the host;
            # replacing it here silently drops the selected authentication state.
            timeout_key = f"{plugin.name.upper()}_TIMEOUT"
            timeout = plugin_config[timeout_key] if timeout_key in plugin.config.properties else plugin_config.TIMEOUT
            # Navigation can wait for a service started earlier in this snapshot.
            # Only extend the subprocess watchdog. The hook itself decides if
            # the service is active and needs the extra time.
            if (
                plugin.name in self._navigation_paths
                and not hook.is_background
                and rule
                and rule.after
                and any(
                    predecessor.is_background and predecessor.id in rule.after and (owner.name, predecessor.name) in self._hook_timeouts
                    for owner, predecessor in self.hooks
                )
            ):
                timeout += 90
            self._hook_timeouts[(plugin.name, hook.name)] = timeout
            # Snapshot background hooks own resources that are explicitly
            # shut down by SnapshotCleanupEvent. Do not give abxbus a
            # wall-clock handler timeout for them; cleanup owns termination.
            if hook.is_background:
                handler_timeout: float | None = None
                handler_slow_timeout: float | None = None
                started_wait_timeout = float(timeout or 0) + 30.0
            else:
                handler_timeout = float(timeout or 0) + 30.0
                handler_slow_timeout = slow_warning_timeout(handler_timeout)
                started_wait_timeout = handler_timeout
            process_event = ProcessEvent(
                plugin_name=plugin.name,
                hook_name=hook.name,
                hook_path=str(hook.path),
                hook_args=[f"--url={self.url}", f"--snapshot-id={self.snapshot.id}", f"--depth={self.snapshot.depth}"],
                is_background=hook.is_background,
                output_dir=str(plugin_output_dir),
                env=env,
                timeout=timeout,
                event_blocks_parent_completion=not hook.is_background,
                event_timeout=handler_timeout,
                event_handler_timeout=handler_timeout,
                event_handler_slow_timeout=handler_slow_timeout,
            )
            if source is not None:
                process_event.hook_args.extend([f"--source={self.output_dir / source}", f"--source-index={source_index}"])
            process_event._snapshot_force_stop_signal = event._force_stop_signal
            if self.defer_output_scan:
                navigation = self._navigation_paths.get(plugin.name)
                process_event._output_paths = (navigation,) if patterns.pending and navigation else ()
            process_event._wait_for_background_cleanup = settled
            if hook.is_background:
                event._background_cleaned = False
                background_process = event.emit(process_event)
                started = asyncio.create_task(wait_for_process_start(self.bus, background_process, started_wait_timeout))
                force_stopped = asyncio.create_task(event._force_stop_signal.wait())
                try:
                    # A stopped command can finish without starting an OS process.
                    # Keep the waiter tied to the attempt, not the hook timeout.
                    done, _ = await asyncio.wait((started, force_stopped), return_when=asyncio.FIRST_COMPLETED)
                    started_process = started.result() if started in done else None
                finally:
                    for waiter in (started, force_stopped):
                        if not waiter.done():
                            waiter.cancel()
                    await asyncio.gather(started, force_stopped, return_exceptions=True)
                if await should_stop():
                    return
                if started_process is None:
                    raise RuntimeError(f"Background hook {hook.name} did not start")
                # OS spawn alone is too early: short captures can reach cleanup
                # before this hook initializes. The ready record releases the
                # barrier independently of any output it publishes.
                try:
                    await wait_for_process_ready(
                        started_process,
                        started_wait_timeout,
                        should_stop,
                    )
                except ProcessExitedBeforeReadyError:
                    # Process completion retains the actual failed result. An
                    # extractor failure must not prevent unrelated captures.
                    return
            else:
                foreground_process = event.emit(process_event)
                try:
                    await run_event_now(foreground_process, handler_timeout)
                except Exception as error:
                    # A foreground hook can also finish successfully on disk
                    # while one of its completion listeners fails. Only defer
                    # that exact stored error. Spawn failures, live processes,
                    # timeouts of the owner and cancellation still stop work.
                    completed = await self.bus.find(ProcessCompletedEvent, child_of=foreground_process, past=True, future=False)
                    if (
                        completed is None
                        or not completed.pid
                        or completed.cancelled
                        or not completed.event_completed_at
                        or not any(result.error is error for result in completed.event_results.values())
                    ):
                        raise
                    event._cleanup_errors.append(error)
                    if not await self.should_abort():
                        await self._prepare_input_url_outputs(completed, patterns, stop)
                    return
                if await self.should_abort():
                    return
                completed_process = await self.bus.find(
                    ProcessCompletedEvent,
                    child_of=foreground_process,
                    past=True,
                    future=handler_timeout,
                )
                if completed_process is None:
                    raise RuntimeError(f"Foreground hook {hook.name} did not complete")
                await wait_for_process_completed(completed_process, handler_timeout)
                if await self.should_abort():
                    return
                await self._prepare_input_url_outputs(completed_process, patterns, stop)

        handler_name = f"on_SnapshotEvent__{plugin.name}__{hook.name.replace('.', '_')}__{self.snapshot.id.replace('-', '_')[-12:]}"
        on_SnapshotEvent__hook.__name__ = handler_name
        on_SnapshotEvent__hook.__qualname__ = handler_name
        return on_SnapshotEvent__hook

    def _start_reader(self, plugin: Plugin, hook: Hook) -> None:
        """Serialize one consumer's writes while unrelated capture hooks keep running."""
        if self._input_context is None:
            return
        parent, patterns, stop = self._input_context
        paths = self._published[hook.id]
        previous = self._readers.get(hook.id)
        if previous and (not previous.done() or previous.cancelled() or previous.exception() is not None):
            return

        async def read() -> None:
            while self._consumed.get(hook.id, 0) < len(paths):
                index = self._consumed.get(hook.id, 0)
                path = paths[index]
                if await self.should_abort():
                    return
                await self.on_SnapshotEvent__for_hook(plugin, hook, patterns, stop, source=path, source_index=index)(parent)
                self._consumed[hook.id] = index + 1

        self._readers[hook.id] = asyncio.create_task(read())

    async def _finish_readers(self) -> None:
        # Consumers may publish further inputs. Drain all workers before a
        # final-file consumer runs or the snapshot's last event is emitted.
        while self._readers:
            readers = dict(self._readers)
            results = await asyncio.gather(*(asyncio.shield(task) for task in readers.values()), return_exceptions=True)
            for key in readers:
                if self._readers[key] is readers[key]:
                    del self._readers[key]
            for result in results:
                if isinstance(result, BaseException):
                    raise result

    async def on_ArchiveResultEvent(self, event: ArchiveResultEvent) -> None:
        if event.snapshot_id != self.snapshot.id or not (self.snapshot_max_size or self._each):
            return
        for output in event.output_files:
            path = Path(output.path) if getattr(output, "root_relative", False) else Path(event.plugin) / output.path
            if self.snapshot_max_size:
                self._output_sizes[path.as_posix()] = output.size
            if not self._each or not output.size or event.status != "succeeded" or path.is_absolute() or ".." in path.parts:
                continue
            name = path.as_posix()
            for plugin, hook, rule in self._each:
                if event.plugin == plugin.name or not rule.matches_input(name, output.mimetype, name == event.output_str):
                    continue
                if (hook.id, name) in self._seen_inputs:
                    continue
                self._seen_inputs.add((hook.id, name))
                self._published.setdefault(hook.id, []).append(name)
                if self._pending_hooks.isdisjoint(rule.after):
                    self._start_reader(plugin, hook)

    async def on_ProcessCompletedEvent(self, event: ProcessCompletedEvent) -> None:
        # Some hooks emit no result, or write more after their last stdout line.
        # Their bytes still count, regardless of the eventual result status.
        if self.snapshot_max_size and event.hook_name.startswith("on_Snapshot") and Path(event.output_dir).parent == self.output_dir:
            for output_file in event.output_files:
                path = (
                    Path(output_file.path) if getattr(output_file, "root_relative", False) else Path(event.plugin_name) / output_file.path
                )
                self._output_sizes[path.as_posix()] = output_file.size

        if (
            self.abort_requested
            or not event.is_background
            or not event.hook_name.endswith(".daemon.bg")
            or event.status != "failed"
            or event.cancelled
            or not event.reported_ready
            or Path(event.output_dir) != self.output_dir / event.plugin_name
            or not any(event.plugin_name in plugin.config.required_plugins for plugin, _hook in self.hooks)
        ):
            return
        owner = await self.bus.find(
            SnapshotEvent,
            snapshot_id=self.snapshot.id,
            output_dir=str(self.output_dir),
            past=True,
            future=False,
            where=lambda candidate: candidate.event_id in self._active_snapshot_event_ids and self.bus.event_is_child_of(event, candidate),
        )
        if owner is None:
            return
        # Cleanup can escalate its own stop to SIGKILL, which still records a
        # real failed Process. Do not mistake that for an unexpected loss.
        stopped = await self.bus.find(
            ProcessKillEvent,
            child_of=owner,
            plugin_name=event.plugin_name,
            hook_name=event.hook_name,
            pid=event.pid,
            past=True,
            future=False,
        )
        if stopped is not None or self.abort_requested or self.abort_error:
            return
        # Resource loss ends live capture. Keep the error for completion and
        # wake waiting producers, but leave saved files available to consumers.
        self._abort_signal.set()
        self.abort_error = f"Required snapshot resource {event.plugin_name}:{event.hook_name} failed (exit {event.exit_code})"

    async def on_ProcessStdoutEvent(self, event: ProcessStdoutEvent) -> None:
        """Route type=Snapshot records to SnapshotDiscoveredEvent facts.

        Discovered snapshots inherit their parent SnapshotEvent's depth and
        increment it by one.
        """
        if Path(event.output_dir).parent != self.output_dir:
            return
        try:
            record = json.loads(event.line)
        except (json.JSONDecodeError, ValueError):
            return
        if not isinstance(record, dict):
            return
        if "type" not in record or record["type"] != "Snapshot":
            return
        snapshot_payload = {key: value for key, value in record.items() if key != "type"}
        if not snapshot_payload.get("id"):
            snapshot_payload.pop("id", None)
        try:
            discovered_snapshot = Snapshot(**snapshot_payload)
        except ValidationError:
            return
        # All records from one hook process have the same immutable ancestry.
        # Resolve it once, not once per URL: finding an older SnapshotEvent in
        # growing history for every line made bulk parser output quadratic
        # (thousands of URLs meant millions of comparisons). That bookkeeping
        # could even expire a hook deadline after its subprocess had succeeded.
        # Use the process-event identity, never plugin name: concurrent runs and
        # retries can share a plugin/output directory but must not share owners.
        process_id = event.event_parent_id
        parent_snapshot = self._snapshot_by_process.get(process_id) if process_id else None
        if parent_snapshot is None:
            parent_snapshot = await self.bus.find(
                SnapshotEvent,
                past=True,
                future=False,
                where=lambda candidate: self.bus.event_is_child_of(event, candidate),
            )
            if process_id and isinstance(parent_snapshot, SnapshotEvent):
                self._snapshot_by_process[process_id] = parent_snapshot
        if parent_snapshot is None:
            return
        assert isinstance(parent_snapshot, SnapshotEvent)
        discovered_snapshot = discovered_snapshot.model_copy(update={"depth": parent_snapshot.depth + 1})
        event.emit(
            SnapshotDiscoveredEvent(
                snapshot=discovered_snapshot,
                plugin_name=event.plugin_name,
                hook_name=event.hook_name,
            ),
        )

    async def on_SnapshotEvent(self, event: SnapshotEvent) -> None:
        """Run snapshot hooks in sort order, then emit cleanup and completion.

        The exact snapshot/output pair identifies this service's executable
        command. Discovery uses a separate event type and cannot re-enter it.
        """
        if event.output_dir != str(self.output_dir) or event.snapshot_id != self.snapshot.id:
            return
        if event.event_id in self._active_snapshot_event_ids or event.event_id in self._completed_snapshot_event_ids:
            return
        self._active_snapshot_event_ids.add(event.event_id)
        try:
            await self._run_root_snapshot_event(event)
        finally:
            self._input_context = None
            if self._readers:
                self._abort_signal.set()
                await asyncio.gather(*self._readers.values(), return_exceptions=True)
            self._active_snapshot_event_ids.discard(event.event_id)
            self._completed_snapshot_event_ids.add(event.event_id)

    async def _run_root_snapshot_event(self, event: SnapshotEvent) -> None:
        completed_event = await self.bus.find(
            SnapshotCompletedEvent,
            past=True,
            future=False,
            where=lambda candidate: self.bus.event_is_child_of(candidate, event),
            snapshot_id=self.snapshot.id,
            output_dir=str(self.output_dir),
        )
        if completed_event is not None:
            self.completion = completed_event
            return
        url = self.url
        snapshot_id = self.snapshot.id
        output_dir = str(self.output_dir)
        snapshot_error: BaseException | None = None
        stop_creating_output_dirs = asyncio.Event()
        creating_output_dirs: asyncio.Task[None] | None = None
        patterns = _SnapshotURLs()
        self._input_context = event, patterns, stop_creating_output_dirs
        try:
            # SnapshotEvent handlers are serial. An earlier real preparation
            # consumer may have failed; the owner must terminalize that failure
            # without launching hooks against incomplete inputs.
            for result in event.event_results.values():
                if result.error is not None:
                    raise result.error
            # Only hooks that config lets run get a dir, matching the per-hook
            # check, so disabled plugins never cost a remote mkdir. Dirs left
            # unused by an abort or size limit are removed by final cleanup.
            plugin_output_dirs: dict[Path, None] = {}
            for plugin, hook in self.hooks:
                if not await self._should_create_output_dir(plugin, hook):
                    continue
                # Preserve speculative mkdir for a known matching hook, but
                # decide from the current navigation's own completed output.
                pattern = plugin.urls_for(hook)
                if pattern and not hook.is_background:
                    patterns.pending.append((plugin.name, hook.name, pattern))
                else:
                    plugin_output_dirs[self.output_dir / plugin.name] = None
            creating_output_dirs = asyncio.create_task(
                self._create_plugin_output_dirs(list(plugin_output_dirs), stop_creating_output_dirs),
            )
            # Results describe attempts, not a checklist of planned hooks.
            # Inventing failures for hooks we never launch would fill the
            # user's failure list with work that simply has not happened yet.
            for plugin, hook in self.hooks:
                if await self.should_abort():
                    break
                # A size limit or lost recorder stops acquisition. Plugins that
                # explicitly wait for cleanup still need to process what survived.
                # A real abort or lost ownership takes precedence over both.
                rule = plugin.config.hooks.get(hook.action)
                if not (rule and rule.run == "all") and self._capture_stopped():
                    continue
                if rule and rule.run == "each":
                    if hook.id in self._published:
                        self._start_reader(plugin, hook)
                        await self._readers[hook.id]
                    elif plugin.config.x_accepts_internal_input:
                        # Input parsers can also read a standalone URL or saved
                        # import without an earlier producer in this attempt.
                        await self.on_SnapshotEvent__for_hook(plugin, hook, patterns, stop_creating_output_dirs)(event)
                else:
                    await self.on_SnapshotEvent__for_hook(plugin, hook, patterns, stop_creating_output_dirs)(event)
                self._pending_hooks.discard(hook.id)
                for owner, consumer, inputs in self._each:
                    if hook.id in inputs.after and self._pending_hooks.isdisjoint(inputs.after) and consumer.id in self._published:
                        self._start_reader(owner, consumer)
        except BaseException as error:
            snapshot_error = error
        finally:
            # Settle before cleanup removes empty dirs, so no late mkdir can
            # recreate one. Stopping waits for at most one in-flight mkdir.
            stop_creating_output_dirs.set()
            if creating_output_dirs is not None:
                try:
                    await asyncio.gather(creating_output_dirs, *patterns.preparing)
                except BaseException as error:
                    # Directory preparation is not allowed to bypass recorder
                    # shutdown, including when the owning task was cancelled.
                    if snapshot_error is None or not isinstance(error, Exception):
                        if snapshot_error is not None:
                            error.add_note(f"Snapshot execution also failed: {snapshot_error}")
                        snapshot_error = error
                    else:
                        snapshot_error.add_note(f"Output directory preparation also failed: {error}")
            if self.abort_error:
                if snapshot_error is None:
                    snapshot_error = RuntimeError(self.abort_error)
                else:
                    snapshot_error.add_note(self.abort_error)
            cleanup_event = SnapshotCleanupEvent(
                url=url,
                snapshot_id=snapshot_id,
                output_dir=output_dir,
                error="".join(traceback.format_exception(snapshot_error)) if isinstance(snapshot_error, Exception) else "",
                event_timeout=self.snapshot_cleanup_phase_timeout,
                event_handler_slow_timeout=slow_warning_timeout(self.snapshot_cleanup_phase_timeout),
            )
            try:
                await run_event_now(event.emit(cleanup_event), self.snapshot_cleanup_phase_timeout)
            except BaseException as error:
                if snapshot_error is None or not isinstance(error, Exception):
                    if snapshot_error is not None:
                        error.add_note(f"Snapshot execution also failed: {snapshot_error}")
                    snapshot_error = error
                else:
                    snapshot_error.add_note(f"Snapshot cleanup also failed: {error}")
        # Resource loss may arrive while cleanup awaits real filesystem I/O.
        # It must remain a failed terminal attempt, never a successful seal.
        if snapshot_error is None and self.abort_error:
            snapshot_error = RuntimeError(self.abort_error)
        if snapshot_error is not None and not isinstance(snapshot_error, Exception):
            raise snapshot_error
        if self._execution_interrupted:
            return
        started_processes = await self.bus.filter(ProcessStartedEvent, child_of=event, past=True, future=False)
        if any(started.subprocess.returncode is None for started in started_processes):
            # A handled consumer error may finish an attempt, but a still-live
            # writer cannot: its output is not final and shutdown is incomplete.
            if snapshot_error is not None:
                raise snapshot_error
            raise RuntimeError(f"Snapshot {snapshot_id} still has running hook processes")
        error = ""
        if snapshot_error is not None:
            # Cleanup can fail in several real consumers. Standard traceback
            # formatting retains every ExceptionGroup member and original note;
            # str(group) alone would hide the actual storage failures.
            error = "".join(traceback.format_exception(snapshot_error))
        # Completion describes a settled attempt, not successful extraction.
        # Publish its actual failure after all recorders stop, so consumers can
        # terminalize that attempt while independent queued work continues.
        self.completion = event.emit(
            SnapshotCompletedEvent(
                url=url,
                snapshot_id=snapshot_id,
                output_dir=output_dir,
                error=error,
                event_timeout=self.snapshot_cleanup_phase_timeout,
                event_handler_timeout=self.snapshot_cleanup_phase_timeout,
                event_handler_slow_timeout=slow_warning_timeout(self.snapshot_cleanup_phase_timeout),
            ),
        )
        await run_event_now(self.completion, self.snapshot_cleanup_phase_timeout)

    async def on_SnapshotCleanupEvent(self, event: SnapshotCleanupEvent) -> None:
        """SIGTERM all background snapshot hooks so they can flush and exit.

        Each background hook gets its plugin's timeout (PLUGINNAME_TIMEOUT) as the
        grace period before SIGKILL. The processes to terminate are resolved
        from the current root SnapshotEvent ancestry.

        Cleanup is part of capture execution: recorders may write their real
        output and ArchiveResult only when asked to stop. Wait for completion
        and its result consumers before finishing the snapshot. Do not replace
        this with immediate termination or infer success from having started.
        """
        if event.output_dir != str(self.output_dir) or event.snapshot_id != self.snapshot.id:
            return
        root_snapshot_event = await self.bus.find(
            SnapshotEvent,
            past=True,
            future=False,
            where=lambda candidate: self.bus.event_is_child_of(event, candidate),
        )
        if root_snapshot_event is None:
            return
        background_hook_keys = {(plugin.name, hook.name) for plugin, hook in self.hooks if hook.is_background}
        background_process_events = await self.bus.filter(
            ProcessEvent,
            child_of=root_snapshot_event,
            past=True,
            future=False,
            where=lambda candidate: candidate.is_background and (candidate.plugin_name, candidate.hook_name) in background_hook_keys,
        )
        grace_by_hook: dict[tuple[str, str], int] = {}
        for plugin, hook in self.hooks:
            if not hook.is_background:
                continue
            grace_by_hook[(plugin.name, hook.name)] = self._hook_timeouts.get((plugin.name, hook.name), 60)
        foreground_process = await self.bus.find(
            ProcessEvent,
            child_of=root_snapshot_event,
            past=True,
            future=False,
            where=lambda candidate: not candidate.is_background,
        )
        # If scheduling failed before reaching the foreground hooks, waiting
        # for recorders to exit on their own just delays the cleanup signal
        # they need. Keep the full dependency order and flush grace below.
        if not event.error and foreground_process is None and background_process_events:
            # With no foreground barrier, keep the capture alive until its actual
            # background attempts finish. Re-read attempts after pause/retry: a
            # fixed gather of the original events treats the stopped attempt as
            # completion and abandons the replacement subprocess. Polling here
            # also lets an abort release this wait immediately instead of waiting
            # for a plugin's potentially hour-long capture timeout.
            while not self._capture_stopped() and not await self.should_abort():
                attempts = await self.bus.filter(
                    ProcessStartedEvent,
                    child_of=root_snapshot_event,
                    past=True,
                    future=False,
                    where=lambda candidate: candidate.is_background,
                )
                pending = False
                for started in attempts:
                    if started.interruption_done is not None and not started.interruption_done.is_set():
                        pending = True
                        break
                    completed = await self.bus.find(
                        ProcessCompletedEvent,
                        past=True,
                        future=False,
                        event_parent_id=started.event_id,
                    )
                    elapsed = (datetime.now(UTC) - datetime.fromisoformat(started.start_ts)).total_seconds()
                    if completed is None and elapsed < grace_by_hook.get((started.plugin_name, started.hook_name), 60):
                        pending = True
                        break
                if not pending:
                    break
                await asyncio.sleep(0.05)
        # A retry creates another real ProcessEvent. Cleanup must own that new
        # attempt too, even when the user retried while cleanup was waiting.
        background_process_events = await self.bus.filter(
            ProcessEvent,
            child_of=root_snapshot_event,
            past=True,
            future=False,
            where=lambda candidate: candidate.is_background and (candidate.plugin_name, candidate.hook_name) in background_hook_keys,
        )
        started_processes: list[tuple[ProcessEvent, ProcessStartedEvent]] = []
        cleanup_errors = root_snapshot_event._cleanup_errors
        if event.finalize_snapshot:
            # Do not retain exception tracebacks in the bus history.
            root_snapshot_event._cleanup_errors = []
        for process_event in background_process_events:
            started_process = await wait_for_process_start(
                self.bus,
                process_event,
                0.0 if process_event.force_stop_requested else min(5.0, event.event_timeout or 5.0),
            )
            if started_process is None:
                continue
            assert isinstance(started_process, ProcessStartedEvent)
            completed_process = await self.bus.find(
                ProcessCompletedEvent,
                event_parent_id=started_process.event_id,
                past=True,
                future=False,
            )
            if completed_process is not None:
                try:
                    await wait_for_process_completed(completed_process, event.event_timeout)
                except Exception as error:
                    # The process is already gone; a failed result consumer
                    # must not leave unrelated recorders or their browser alive.
                    cleanup_errors.append(error)
                continue
            started_processes.append((process_event, started_process))
        # Dependents must flush before the resources they use are stopped.
        # For example, closing a snapshot-isolated browser cancels an active
        # static-file download even though its hook is still handling SIGTERM.
        # Include plugins without running hooks to preserve transitive edges.
        shutdown_order: TopologicalSorter[str] = TopologicalSorter()
        for plugin in self.catalog.values():
            shutdown_order.add(plugin.name.lower())
            for dependency in plugin.config.required_plugins:
                shutdown_order.add(dependency.lower(), plugin.name.lower())
        shutdown_order.prepare()

        async def stop_plugin(processes: list[tuple[ProcessEvent, ProcessStartedEvent]]) -> None:
            # bus.filter returns newest first: unwind each plugin's acquisition
            # stack before releasing the resources that plugin depends on.
            for process_event, started_process in processes:
                grace = grace_by_hook[(process_event.plugin_name, process_event.hook_name)]
                try:
                    pending_kill = event.emit(
                        ProcessKillEvent(
                            plugin_name=started_process.plugin_name,
                            hook_name=started_process.hook_name,
                            pid=started_process.pid,
                            grace_period=grace,
                            event_timeout=grace + 10.0,
                        ),
                    )
                    await run_event_now(pending_kill, pending_kill.event_timeout)
                except Exception as error:
                    cleanup_errors.append(error)
                try:
                    await wait_for_stopped_process(self.bus, started_process, grace + 10.0)
                except Exception as error:
                    cleanup_errors.append(error)

        pending_tasks: dict[asyncio.Task[None], str] = {}
        try:
            while shutdown_order.is_active():
                # Empty nodes preserve transitive edges, but must release them
                # immediately instead of waiting for unrelated finite downloads.
                while ready := shutdown_order.get_ready():
                    for name in ready:
                        processes = [(process, started) for process, started in started_processes if process.plugin_name.lower() == name]
                        if processes:
                            pending_tasks[asyncio.create_task(stop_plugin(processes))] = name
                        else:
                            shutdown_order.done(name)
                if pending_tasks:
                    finished, _ = await asyncio.wait(pending_tasks, return_when=asyncio.FIRST_COMPLETED)
                    for task in finished:
                        name = pending_tasks.pop(task)
                        task.result()
                        shutdown_order.done(name)
        finally:
            # Cancellation/takeover must not leave detached cleanup coroutines
            # delivering late process facts after this owner has been drained.
            for task in pending_tasks:
                task.cancel()
            await asyncio.gather(*pending_tasks, return_exceptions=True)
        try:
            await self._finish_readers()
        except Exception as error:
            cleanup_errors.append(error)
        if event.finalize_snapshot:
            # Even a failed result consumer must not leave unused plugin dirs.
            try:
                await asyncio.to_thread(remove_empty_output_dirs, [self.output_dir / plugin.name for plugin, _hook in self.hooks])
            except Exception as error:
                cleanup_errors.append(error)
        if cleanup_errors and not event.finalize_snapshot:
            # A failed consumer does not invalidate files already flushed by
            # other recorders. Defer its error to final cleanup only after
            # every writer and its completion consumers have actually settled.
            attempts = await self.bus.filter(ProcessStartedEvent, child_of=root_snapshot_event, past=True, future=False)
            for attempt in attempts:
                if not attempt.is_background:
                    continue
                completed = await self.bus.find(ProcessCompletedEvent, event_parent_id=attempt.event_id, past=True, future=False)
                if attempt.subprocess.returncode is None or completed is None or not completed.event_completed_at:
                    break
            else:
                return
        if cleanup_errors:
            # Report failure only after every plugin has had its
            # chance to flush and stop. The snapshot owner then distinguishes
            # a settled failed attempt from an interrupted, still-live writer.
            error = cleanup_errors[0]
            for later_error in cleanup_errors[1:]:
                if later_error is error:
                    continue
                error.add_note(f"Snapshot cleanup also failed: {later_error}")
            # Later serial cleanup consumers prepare final metadata. They need
            # the owner's failure context before writing that metadata; the
            # terminal fact itself is emitted only after all consumers settle.
            event.error = "\n".join(filter(None, [event.error, "".join(traceback.format_exception(error))]))
            raise error

    async def on_CrawlAbortEvent(self, event: CrawlAbortEvent) -> None:
        """Stop snapshot work, retaining handled failure versus owner loss."""
        if event.error and not event.user_initiated:
            self._crawl_resource_failed = True
        else:
            self.abort_requested = True
        self._abort_signal.set()
        self.abort_error = self.abort_error or event.error
        self._execution_interrupted = self._execution_interrupted or (not event.user_initiated and not event.error)


class SnapshotServices(BaseService):
    """Run independent snapshots concurrently on one crawl bus."""

    def __init__(
        self,
        bus: EventBus,
        *,
        cleanup: Callable[[SnapshotCleanupEvent], Awaitable[None]] | None = None,
        output: Callable[[str, ArchiveResultEvent | ProcessCompletedEvent], Awaitable[None]] | None = None,
        interrupted: Callable[[], bool] | None = None,
        retryable: Callable[[BaseException | None], bool] | None = None,
    ):
        super().__init__(bus)
        self.active: dict[str, SnapshotService] = {}
        self.events: dict[str, SnapshotEvent] = {}
        self._by_dir: dict[Path, SnapshotService] = {}
        self._prepare: dict[str, Callable[[SnapshotService], Awaitable[None]]] = {}
        self.cleanup = cleanup
        self.output = output
        self.interrupted = interrupted
        self.retryable = retryable
        self._listening = False

    def _listen(self) -> None:
        # Register once, after startup consumers. Preparation must be a separate
        # serial handler so its error reaches normal cleanup and completion.
        self.bus.on(SnapshotEvent, self.prepare)
        self.bus.on(SnapshotEvent, self.start)
        self.bus.on(SnapshotCleanupEvent, self.finish)
        self.bus.on(ArchiveResultEvent, self.result)
        self.bus.on(ProcessCompletedEvent, self.completed)
        self.bus.on(ProcessStdoutEvent, self.stdout)
        self.bus.on(CrawlAbortEvent, self.abort)
        if self.cleanup:
            self.bus.on(SnapshotCleanupEvent, self.cleanup)
        self._listening = True

    async def prepare(self, event: SnapshotEvent) -> None:
        if prepare := self._prepare.get(event.snapshot_id):
            await prepare(self.active[event.snapshot_id])

    async def start(self, event: SnapshotEvent) -> None:
        # A transient failure before execution leaves the attempt for retry.
        if self.retryable and any(self.retryable(result.error) for result in event.event_results.values()):
            return
        if service := self.active.get(event.snapshot_id):
            await service.on_SnapshotEvent(event)

    async def finish(self, event: SnapshotCleanupEvent) -> None:
        if service := self.active.get(event.snapshot_id):
            await service.on_SnapshotCleanupEvent(event)

    async def result(self, event: ArchiveResultEvent) -> None:
        if service := self.active.get(event.snapshot_id):
            if self.output:
                await self.output(event.snapshot_id, event)
            await service.on_ArchiveResultEvent(event)

    async def completed(self, event: ProcessCompletedEvent) -> None:
        # Process events identify the plugin directory instead of a snapshot ID.
        if service := self._by_dir.get(Path(event.output_dir).parent):
            if self.output:
                await self.output(service.snapshot.id, event)
            await service.on_ProcessCompletedEvent(event)

    async def stdout(self, event: ProcessStdoutEvent) -> None:
        if service := self._by_dir.get(Path(event.output_dir).parent):
            await service.on_ProcessStdoutEvent(event)

    async def abort(self, event: CrawlAbortEvent) -> None:
        for service in tuple(self.active.values()):
            await service.on_CrawlAbortEvent(event)

    async def run(
        self,
        parent: CrawlStartEvent,
        *,
        snapshot: Snapshot,
        output_dir: Path,
        catalog: PluginCatalog,
        config: dict,
        derived: dict,
        timeout: float,
        factory: Callable[..., SnapshotService] = SnapshotService,
        prepare: Callable[[SnapshotService], Awaitable[None]] | None = None,
        publish_config: bool = True,
        abort_requested: Callable[[], Awaitable[bool]] | None = None,
        defer_output_scan: bool = False,
        stopped: Callable[[], bool] | None = None,
    ) -> SnapshotCompletedEvent | None:
        from ..orchestrator import publish_config_events

        key = snapshot.id
        configs = await publish_config_events(self.bus, config, derived, parent=parent) if publish_config else []
        if stopped and stopped():
            return None
        service = factory(
            self.bus,
            url=snapshot.url,
            snapshot=snapshot,
            output_dir=output_dir,
            catalog=catalog,
            config=RuntimeConfig(user=GlobalConfig(**config), derived=derived),
            snapshot_phase_timeout=timeout,
            snapshot_cleanup_phase_timeout=timeout,
            abort_requested=abort_requested,
            subscribe=False,
        )
        service.defer_output_scan = defer_output_scan
        if not self._listening:
            self._listen()
        event = SnapshotEvent(
            url=snapshot.url,
            snapshot_id=key,
            output_dir=str(output_dir),
            depth=snapshot.depth,
            event_parent_id=parent.event_id,
            event_timeout=timeout,
            event_handler_timeout=timeout,
            event_handler_slow_timeout=slow_warning_timeout(timeout),
        )
        # The snapshot ID identifies reports, while the output directory
        # identifies subprocesses. Neither may refer to two active attempts.
        if key in self.active or output_dir in self._by_dir:
            raise ValueError(f"Snapshot {key} or output directory {output_dir} is already active")
        self.events[key] = event
        self.active[key] = self._by_dir[output_dir] = service
        if prepare:
            self._prepare[key] = prepare
        try:
            emitted = self.bus.emit(event)
            await emitted.now(timeout=timeout)
            await emitted.wait(timeout=timeout)
            # A displaced owner has no completion. Never wait out a phase
            # timeout or turn interrupted work into a successful attempt.
            if service._execution_interrupted or (self.interrupted and self.interrupted()):
                return None
            completed = service.completion
            if completed is None:
                await emitted.event_results_list()
                raise RuntimeError(f"Snapshot {key} did not complete")
            await completed.wait(timeout=timeout)
            await completed.event_results_list()
            # Preparation errors already reported in the terminal event
            # belong to the crawl's aggregate outcome.
            if not completed.error:
                await emitted.event_results_list()
            for item in [event, *configs, *await self.bus.filter("*", child_of=event, past=True, future=False)]:
                item.event_ttl = 0
            return None if self.interrupted and self.interrupted() else completed
        finally:
            self._prepare.pop(key, None)
            del self.events[key], self.active[key], self._by_dir[output_dir]
            service.close()
