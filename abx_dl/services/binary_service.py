"""Required binary requests and in-memory plugin config projection."""

from __future__ import annotations

import os
import re
from pathlib import Path
from typing import ClassVar

from abxbus import BaseEvent, EventBus
from abxpkg import BinProvider
from abxpkg.binary_service import BinaryEvent, BinaryRequestEvent
from abxpkg.config import resolve_env_projection
from abxpkg.exceptions import BinaryOperationError

from ..catalog import PluginCatalog
from ..config import (
    RuntimeConfig,
    get_config,
    get_plugin_env,
    get_required_binary_requests,
    is_path_like_env_value,
    managed_binary_projection_target,
)
from ..events import CrawlAbortEvent, CrawlSetupEvent, InstallEvent, MachineEvent, slow_warning_timeout
from ..models import Plugin, Snapshot, uuid7
from .base import BaseService

_TEMPLATE_NAME_RE = re.compile(r"^\{([A-Z0-9_]+)\}$")


async def run_install_event(
    sender: EventBus | CrawlSetupEvent,
    snapshot: Snapshot,
    output_dir: Path,
    timeout: float,
) -> None:
    event = sender.emit(
        InstallEvent(
            url=snapshot.url,
            snapshot_id=snapshot.id,
            output_dir=str(output_dir),
            event_timeout=timeout,
            event_handler_slow_timeout=slow_warning_timeout(timeout),
        ),
    )
    await event.now()
    await event.event_results_list()


async def build_plugin_process_env(
    bus: EventBus,
    *,
    catalog: PluginCatalog,
    plugin: Plugin,
    runtime_env: dict[str, str],
) -> dict[str, str]:
    """Overlay provider-owned binary environment changes onto one hook run.

    ``BinaryEvent.env`` is the fully materialized environment from the install
    request.  A shared bus can reuse that binary for later snapshots, so
    replaying the full mapping would also replay stale request context such as
    ``SNAP_DIR`` and ``EXTRA_CONTEXT``.  Compare it to its request base and
    carry forward only values the provider actually changed.
    """
    env = runtime_env
    env_plugin_names = set(catalog.select([plugin.name]))
    binary_events = await bus.filter(
        BinaryEvent,
        past=True,
        where=lambda candidate: str(candidate.extra_context.get("plugin_name") or "") in env_plugin_names,
    )
    for binary_event in reversed(binary_events):
        if binary_event.env:
            # The parent ID already identifies this exact install request.
            # Scanning the output history for each dependency scales with
            # every previous snapshot even when the provider is unchanged.
            binary_request = bus.event_history.get(binary_event.event_parent_id or "")
            binary_env = binary_event.env
            if isinstance(binary_request, BinaryRequestEvent) and binary_request.base_env is not None:
                # A tool's virtualenv belongs to its launcher. Using it to resolve the
                # interpreter of the calling hook invalidates the host's Python cache.
                binary_env = {
                    key: value
                    for key, value in binary_event.env.items()
                    if key != "VIRTUAL_ENV" and binary_request.base_env.get(key) != value
                }
            env = BinProvider.build_exec_env(
                base_env=env,
                extra_env=binary_env,
            )
    # Installers can expose their own copy of a command that a plugin
    # explicitly requested. Keep the selected runtime first among added
    # directories without moving any of the caller's own PATH entries.
    inherited = set(runtime_env.get("PATH", "").split(os.pathsep))
    selected = {os.path.dirname(event.abspath) for event in binary_events if event.abspath} - inherited
    if selected and env.get("PATH"):
        entries = env["PATH"].split(os.pathsep)
        added = iter(sorted((path for path in entries if path not in inherited), key=lambda path: path not in selected))
        env["PATH"] = os.pathsep.join(path if path in inherited else next(added) for path in entries)
    return env


class PluginBinariesService(BaseService):
    """Emit abxpkg BinaryRequestEvents for enabled plugins' required binaries."""

    LISTENS_TO: ClassVar[list[type[BaseEvent]]] = [InstallEvent, CrawlAbortEvent]
    EMITS: ClassVar[list[type[BaseEvent]]] = [BinaryRequestEvent, MachineEvent]

    def __init__(
        self,
        bus: EventBus,
        *,
        catalog: PluginCatalog,
        auto_install: bool,
        install_plugins: list[Plugin] | None = None,
        output_dir: Path | None = None,
        snapshot: Snapshot | None = None,
        continue_on_binary_error: bool = False,
    ):
        self.auto_install = auto_install
        self.catalog = catalog
        self.install_plugins = install_plugins or []
        self.output_dir = output_dir
        self.snapshot = snapshot
        self._abort: CrawlAbortEvent | None = None
        self.continue_on_binary_error = continue_on_binary_error
        super().__init__(bus)
        self.bus.on(InstallEvent, self.on_InstallEvent)
        self.bus.on(CrawlAbortEvent, self.on_CrawlAbortEvent)

    async def on_CrawlAbortEvent(self, event: CrawlAbortEvent) -> None:
        self._abort = event

    async def on_InstallEvent(self, event: InstallEvent) -> None:
        """Emit BinaryRequestEvents for this run's enabled plugins."""
        if self.snapshot is None or event.snapshot_id != self.snapshot.id or event.output_dir != str(self.output_dir):
            return
        await self.resolve(event)

    async def resolve(self, sender: EventBus | CrawlSetupEvent | InstallEvent) -> None:
        # A parser or a capture with installation disabled still needs resolved
        # paths, but only an explicit InstallEvent may install missing packages.
        if self.output_dir is None or self._abort is not None:
            return
        auto_install = isinstance(sender, InstallEvent) and self.auto_install
        current_config = await get_config(self.bus)
        current_user_config = current_config.user
        current_derived_config = current_config.derived
        request_events: list[BinaryRequestEvent] = []
        for plugin in self.install_plugins:
            if self._abort is not None:
                break
            # Resolved *_BINARY paths are outputs of this phase, not inputs to
            # it. Feeding process-local derived values back into base_env makes
            # identical invocations alternate between two cache projections.
            runtime = await get_plugin_env(
                self.bus,
                plugin=plugin,
                run_output_dir=self.output_dir,
                include_derived=False,
                config=current_config,
            )
            # Use the same resolved switch as the hook. The raw user record
            # omits environment settings and may use an older key spelling.
            if plugin.enabled_key in plugin.config.properties and not runtime[plugin.enabled_key]:
                # Check the whole selection because a consumer with no
                # binaries of its own is absent from install_plugins.
                for consumer in self.catalog.binary_consumers(plugin):
                    if consumer.enabled_key not in consumer.config.properties:
                        break
                    consumer_env = await get_plugin_env(
                        self.bus,
                        plugin=consumer,
                        run_output_dir=self.output_dir,
                        include_derived=False,
                        config=current_config,
                    )
                    if consumer_env[consumer.enabled_key]:
                        break
                else:
                    continue
            plugin_base_env = runtime.to_env()
            plugin_output_dir = self.output_dir / plugin.name
            for record in get_required_binary_requests(
                plugin,
                plugin.config.required_binaries,
                overrides=current_user_config.model_dump(mode="json"),
                derived_overrides=current_derived_config,
                run_output_dir=self.output_dir,
            ):
                if self._abort is not None:
                    break
                request_payload = {
                    key: value
                    for key, value in record.items()
                    if key in BinaryRequestEvent.model_fields and key not in {"auto_install", "extra_context"}
                }
                if current_user_config.ABXPKG_NO_CACHE:
                    request_payload["no_cache"] = True
                request_event = BinaryRequestEvent(
                    **request_payload,
                    auto_install=auto_install,
                    lib_dir=current_user_config.ABXPKG_LIB_DIR,
                    base_env=plugin_base_env,
                    dry_run=current_user_config.DRY_RUN,
                    extra_context={
                        "plugin_name": plugin.name,
                        "hook_name": "",
                        "output_dir": str(plugin_output_dir),
                        "binary_id": uuid7(),
                        "machine_id": "",
                    },
                )
                request_events.append(request_event)
            if self._abort is not None:
                break

        failed_plugins: set[str] = set()
        for request_event in request_events:
            plugin_name = str(request_event.extra_context["plugin_name"])
            if plugin_name in failed_plugins:
                continue
            emitted_request: BaseEvent = sender.emit(request_event)
            try:
                completed_request = await emitted_request.now()
                await completed_request.event_results_list(raise_if_none=False)
                # abxpkg leaves an unavailable explicit path unresolved without
                # raising. Only a BinaryEvent for this request confirms success.
                if self.continue_on_binary_error and auto_install and not request_event.dry_run:
                    resolved = await self.bus.find(BinaryEvent, child_of=request_event, past=True, future=False, name=request_event.name)
                    if resolved is None:
                        failed_plugins.add(plugin_name)
            except BinaryOperationError:
                if not self.continue_on_binary_error:
                    raise
                # Capture still runs the real hook, which reports its own failure.
                # Its remaining installs cannot repair the failed requirement;
                # continue other plugins' requests, including shared dependencies.
                failed_plugins.add(plugin_name)


class PluginBinaryEnvService(BaseService):
    """Project resolved abxpkg binaries into the current plugin environment."""

    LISTENS_TO: ClassVar[list[type[BaseEvent]]] = [BinaryEvent]
    EMITS: ClassVar[list[type[BaseEvent]]] = [MachineEvent]

    def __init__(self, bus: EventBus, *, catalog: PluginCatalog):
        self.bus = bus
        self.catalog = catalog
        super().__init__(bus)
        self.bus.on(BinaryEvent, self.on_BinaryEvent)

    async def on_BinaryEvent(self, event: BinaryEvent) -> None:
        current_config = await get_config(self.bus)
        await self._project_binary_abspath(event, event.abspath, config=current_config)

    def _request_run_output_dir(self, output_dir: str, plugin_name: str) -> Path:
        path = Path(output_dir).expanduser()
        return path.parent if plugin_name and path.name == plugin_name else path

    async def _config_keys_for_binary_event(
        self,
        event: BinaryEvent,
        *,
        config: RuntimeConfig | None = None,
    ) -> list[str]:
        plugin_name = str(event.extra_context.get("plugin_name") or "")
        output_dir = str(event.extra_context.get("output_dir") or "")
        plugin = self.catalog.get(plugin_name)
        if plugin is None:
            return []

        runtime_env = (
            await get_plugin_env(
                self.bus,
                plugin=plugin,
                run_output_dir=self._request_run_output_dir(output_dir, plugin_name),
                include_derived=False,
                config=config,
            )
        ).to_env()
        matching_keys: list[str] = []
        for spec in plugin.config.required_binaries:
            template_name = spec.name.strip()
            match = _TEMPLATE_NAME_RE.fullmatch(template_name)
            if match is None:
                continue
            key = match.group(1)
            try:
                hydrated_name = template_name.format(**runtime_env)
            except KeyError:
                continue
            if hydrated_name == event.name:
                matching_keys.append(key)
        if matching_keys:
            return list(dict.fromkeys(matching_keys))
        for key, prop in plugin.config.properties.items():
            if not key.endswith("_BINARY"):
                continue
            configured_value = str(runtime_env[key] or prop.get("default") or "").strip()
            if not configured_value:
                continue
            if configured_value == event.name:
                matching_keys.append(key)
                continue
            if is_path_like_env_value(configured_value) and Path(configured_value).expanduser().name == event.name:
                matching_keys.append(key)
        return list(dict.fromkeys(matching_keys))

    async def _project_binary_abspath(
        self,
        event: BinaryEvent,
        abspath: str,
        *,
        config: RuntimeConfig | None = None,
    ) -> None:
        current_config = config or await get_config(self.bus)
        lib_dir = current_config.user.ABXPKG_LIB_DIR
        alias = None
        if lib_dir is not None:
            candidate = lib_dir / "env" / "bin" / Path(abspath).name
            if (target := managed_binary_projection_target(candidate, lib_dir)) and target == resolve_env_projection(abspath):
                alias = str(candidate)
        for config_key in await self._config_keys_for_binary_event(event, config=current_config):
            configured = getattr(current_config.user, config_key, None)
            # Preserve an automatically selected alias when a cached event
            # returns its launcher. Hosts can persist this value as config.
            value = alias if alias and (not is_path_like_env_value(configured) or str(configured) == alias) else abspath
            await event.emit(
                MachineEvent(
                    method="update",
                    key=f"config/{config_key}",
                    value=value,
                    config_type="derived",
                ),
            ).now()
