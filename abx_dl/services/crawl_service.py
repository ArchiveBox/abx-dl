"""Plugin crawl-hook execution and cleanup listeners."""

import asyncio
from inspect import isawaitable
from pathlib import Path
from typing import ClassVar
from collections.abc import Awaitable, Callable

from abxbus import BaseEvent, EventBus

from ..catalog import PluginCatalog
from ..config import get_config, get_plugin_env
from ..events import (
    CrawlAbortEvent,
    CrawlCleanupEvent,
    CrawlEvent,
    CrawlSetupEvent,
    InstallEvent,
    ProcessCompletedEvent,
    ProcessEvent,
    ProcessKillEvent,
    ProcessStartedEvent,
    slow_warning_timeout,
)
from ..models import Snapshot
from ..models import Hook, Plugin
from ..output_files import remove_empty_output_dirs
from .base import (
    BaseService,
    run_event_now,
    wait_for_crawl_resume,
    wait_for_process_completed,
    wait_for_process_ready,
    wait_for_process_start,
    wait_for_stopped_process,
)
from .binary_service import PluginBinariesService, build_plugin_process_env, run_install_event


class CrawlService(BaseService):
    """Run plugin ``CrawlSetup`` hooks and clean up their processes.

    This service deliberately does not drive the crawl lifecycle. Embedders can
    attach it wherever plugin crawl hooks are wanted; standalone downloads also
    attach :class:`CrawlLifecycleService` to emit the phase events.
    """

    LISTENS_TO: ClassVar[list[type[BaseEvent]]] = [
        CrawlAbortEvent,
        CrawlSetupEvent,
        CrawlCleanupEvent,
        ProcessCompletedEvent,
    ]
    EMITS: ClassVar[list[type[BaseEvent]]] = [
        InstallEvent,
        ProcessEvent,
        ProcessKillEvent,
        CrawlAbortEvent,
    ]

    def __init__(
        self,
        bus: EventBus,
        *,
        url: str,
        snapshot: Snapshot,
        output_dir: Path,
        catalog: PluginCatalog,
        abort_requested: Callable[[], bool | Awaitable[bool]] | None = None,
        binaries: PluginBinariesService | None = None,
        install_timeout: float = 300.0,
        setup_timeout: float | None = None,
        prepare: Callable[[], Awaitable[None]] | None = None,
    ):
        self.url = url
        self.snapshot = snapshot
        self.output_dir = output_dir
        self.catalog = catalog
        self.binaries = binaries
        self.install_timeout = install_timeout
        self.setup_timeout = setup_timeout
        self.prepare = prepare
        self.crawl_setup_hooks: list[tuple[Plugin, Hook]] = []
        for plugin in catalog.values():
            for hook in plugin.filter_hooks("CrawlSetup"):
                self.crawl_setup_hooks.append((plugin, hook))
        self.crawl_setup_hooks.sort(key=lambda item: item[1].sort_key)
        self.abort_requested = False
        self.abort_requested_callback = abort_requested
        super().__init__(bus)
        self.bus.on(CrawlSetupEvent, self.on_CrawlSetupEvent)
        self.bus.on(CrawlAbortEvent, self.on_CrawlAbortEvent)
        self.bus.on(CrawlCleanupEvent, self.on_CrawlCleanupEvent)
        self.bus.on(ProcessCompletedEvent, self.on_ProcessCompletedEvent)

    async def on_ProcessCompletedEvent(self, event: ProcessCompletedEvent) -> None:
        if self.abort_requested or not event.is_background or event.status != "failed" or event.cancelled or not event.reported_ready:
            return
        # Snapshot background downloads may fail independently. Here only a
        # required crawl-scoped resource, already handed to capture work, can
        # invalidate future admissions; optional monitors must not abort it.
        if not any(event.plugin_name in plugin.config.required_plugins for plugin in self.catalog.values()):
            return
        setup = await self.bus.find(
            CrawlSetupEvent,
            output_dir=str(self.output_dir),
            past=True,
            future=False,
            where=lambda candidate: self.bus.event_is_child_of(event, candidate),
        )
        if setup is None:
            return
        # Include losses between publishing readiness and the first CrawlStart admission.
        cleanup = await self.bus.find(CrawlCleanupEvent, event_parent_id=setup.event_parent_id, past=True, future=False)
        if cleanup is not None:
            return
        await self.bus.emit(
            CrawlAbortEvent(
                event_parent_id=setup.event_parent_id,
                user_initiated=False,
                error=f"Required crawl resource {event.plugin_name}:{event.hook_name} failed (exit {event.exit_code})",
            ),
        ).now()

    async def should_abort(self) -> bool:
        if self.abort_requested or await wait_for_crawl_resume(self.bus):
            return True
        if self.abort_requested_callback is None:
            return False
        callback_result = self.abort_requested_callback()
        if isawaitable(callback_result):
            callback_result = await callback_result
        if bool(callback_result):
            self.abort_requested = True
            return True
        return False

    def on_CrawlSetupEvent__for_hook(self, plugin: Plugin, hook: Hook):
        """Create the concrete CrawlSetupEvent handler for one crawl hook."""

        async def on_CrawlSetupEvent__hook(event: CrawlSetupEvent) -> None:
            if event.output_dir != str(self.output_dir):
                return
            if await self.should_abort():
                return
            config = await get_config(self.bus)
            runtime = await get_plugin_env(
                self.bus,
                plugin=plugin,
                run_output_dir=self.output_dir,
                config=config,
                extra_context={
                    "snapshot_id": self.snapshot.id,
                    "plugin": plugin.name,
                    "hook_name": hook.name,
                },
            )
            if plugin.enabled_key in plugin.config.properties and not runtime[plugin.enabled_key]:
                return
            runtime_env = runtime.to_env()
            env = await build_plugin_process_env(
                self.bus,
                catalog=self.catalog,
                plugin=plugin,
                runtime_env=runtime_env,
            )
            timeout_key = f"{plugin.name.upper()}_TIMEOUT"
            timeout = runtime[timeout_key] if timeout_key in plugin.config.properties else runtime.TIMEOUT
            plugin_output_dir = self.output_dir / plugin.name
            # CrawlSetup background hooks own a crawl-scoped resource for
            # the *whole crawl* and are torn down by the explicit
            # ``CrawlCleanupEvent`` SIGTERM below — they must not have a
            # wall-clock handler_timeout.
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
                hook_args=[f"--url={self.url}"],
                is_background=hook.is_background,
                output_dir=str(plugin_output_dir),
                env=env,
                timeout=timeout,
                event_blocks_parent_completion=not hook.is_background,
                event_timeout=handler_timeout,
                event_handler_timeout=handler_timeout,
                event_handler_slow_timeout=handler_slow_timeout,
            )
            if hook.is_background:
                background_process = event.emit(process_event)
                started_process = await wait_for_process_start(self.bus, background_process, started_wait_timeout)
                if await self.should_abort():
                    return
                if started_process is None:
                    raise RuntimeError(f"Background hook {hook.name} did not start")
                await wait_for_process_ready(
                    started_process,
                    started_wait_timeout,
                    self.should_abort,
                )
            else:
                foreground_process = event.emit(process_event)
                await run_event_now(foreground_process, handler_timeout)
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

        handler_name = f"on_CrawlSetupEvent__{plugin.name}__{hook.name.replace('.', '_')}"
        on_CrawlSetupEvent__hook.__name__ = handler_name
        on_CrawlSetupEvent__hook.__qualname__ = handler_name
        return on_CrawlSetupEvent__hook

    async def on_CrawlSetupEvent(self, event: CrawlSetupEvent) -> None:
        if event.output_dir != str(self.output_dir) or event.snapshot_id != self.snapshot.id or await self.should_abort():
            return
        # Every producer needs its dependencies before the first snapshot.
        # Only launching shared processes may overlap independent downloads.
        if self.binaries is not None:
            if self.binaries.auto_install:
                await run_install_event(event, self.snapshot, self.output_dir, self.install_timeout)
            else:
                async with asyncio.timeout(self.install_timeout):
                    await self.binaries.resolve(event)
        if not await self.should_abort():
            await self.run_setup_hooks(event)

    async def run_setup_hooks(self, event: CrawlSetupEvent) -> None:
        # A concurrent scheduler can finish these hooks after the setup event
        # returns. Keep their own deadline independent of installation time.
        async with asyncio.timeout(self.setup_timeout):
            if self.prepare is not None:
                await self.prepare()
            for plugin, hook in self.crawl_setup_hooks:
                if await self.should_abort():
                    return
                await self.on_CrawlSetupEvent__for_hook(plugin, hook)(event)

    async def on_CrawlCleanupEvent(self, event: CrawlCleanupEvent) -> None:
        """SIGTERM any crawl setup hooks that should still be running."""
        if event.output_dir != str(self.output_dir):
            return
        aborting = await self.should_abort()
        setup_hook_keys = {(plugin.name, hook.name) for plugin, hook in self.crawl_setup_hooks}
        crawl_event = await self.bus.find(
            CrawlEvent,
            past=True,
            future=False,
            where=lambda candidate: self.bus.event_is_child_of(event, candidate),
        )
        crawl_setup_event = await self.bus.find(
            CrawlSetupEvent,
            past=True,
            future=False,
            where=lambda candidate: (
                candidate.output_dir == event.output_dir
                and candidate.snapshot_id == event.snapshot_id
                and (
                    self.bus.event_is_parent_of(candidate, event)
                    or (crawl_event is not None and self.bus.event_is_child_of(candidate, crawl_event))
                )
            ),
        )
        setup_process_events = await self.bus.filter(
            ProcessEvent,
            past=True,
            future=False,
            where=lambda candidate: (
                (
                    (crawl_event is not None and self.bus.event_is_child_of(candidate, crawl_event))
                    or (crawl_setup_event is not None and self.bus.event_is_child_of(candidate, crawl_setup_event))
                )
                and (candidate.plugin_name, candidate.hook_name) in setup_hook_keys
            ),
        )
        started_processes: list[tuple[ProcessEvent, ProcessStartedEvent]] = []
        cleanup_errors: list[Exception] = []
        for process_event in setup_process_events:
            started_process = await wait_for_process_start(self.bus, process_event, 0.0)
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
                    # An exited hook's consumer failure must not prevent the
                    # remaining crawl resources from receiving their stop.
                    cleanup_errors.append(error)
                continue
            if not aborting and not process_event.is_background:
                try:
                    completed = await self.bus.find(
                        ProcessCompletedEvent,
                        event_parent_id=started_process.event_id,
                        past=True,
                        future=event.event_timeout,
                    )
                    if completed is None:
                        raise RuntimeError(f"Foreground hook {process_event.hook_name} did not complete")
                    await wait_for_process_completed(
                        completed,
                        event.event_timeout,
                    )
                except Exception as error:
                    cleanup_errors.append(error)
                continue
            started_processes.append((process_event, started_process))
        pending_kills = [
            event.emit(
                ProcessKillEvent(
                    plugin_name=started_process.plugin_name,
                    hook_name=started_process.hook_name,
                    pid=started_process.pid,
                    grace_period=float(process_event.timeout),
                    event_timeout=float(process_event.timeout) + 10.0,
                ),
            )
            for process_event, started_process in started_processes
        ]

        # await the killing of any setup hooks that should still be running
        if pending_kills:
            kill_results = await asyncio.gather(
                *(run_event_now(pending_kill, pending_kill.event_timeout) for pending_kill in pending_kills),
                return_exceptions=True,
            )
            for result in kill_results:
                if isinstance(result, Exception):
                    cleanup_errors.append(result)
                elif isinstance(result, BaseException):
                    raise result

        # await the final handling of any ProcessCompletedEvent listeners
        if started_processes:
            completion_waiters = [
                wait_for_stopped_process(self.bus, started, float(process.timeout) + 10.0) for process, started in started_processes
            ]
            completion_results = await asyncio.gather(*completion_waiters, return_exceptions=True)
            for result in completion_results:
                if isinstance(result, Exception):
                    cleanup_errors.append(result)
                elif isinstance(result, BaseException):
                    raise result

        try:
            await asyncio.to_thread(remove_empty_output_dirs, [self.output_dir / plugin.name for plugin, _hook in self.crawl_setup_hooks])
        except Exception as error:
            cleanup_errors.append(error)
        if cleanup_errors:
            error = cleanup_errors[0]
            for later_error in cleanup_errors[1:]:
                error.add_note(f"Crawl cleanup also failed: {later_error}")
            raise error

    async def on_CrawlAbortEvent(self, event: CrawlAbortEvent) -> None:
        """Stop scheduling crawl work on user abort, failure, or owner loss."""
        self.abort_requested = True
