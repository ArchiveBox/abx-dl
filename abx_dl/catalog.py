"""Generic plugin inventory and configuration interfaces for embedders.

The catalog knows only about plugin directories, declarative manifests, and
hook files.  It deliberately has no persistence or application-framework
integration; applications such as ArchiveBox can keep those concerns in their
own adapters while sharing the exact inventory used by the abx-dl CLI.
"""

from __future__ import annotations

import json
import heapq
from graphlib import TopologicalSorter
import mimetypes
import os
from collections import defaultdict
from collections.abc import Iterable, Iterator, Mapping
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any

from abx_plugins import get_plugins_dir
from abx_plugins.plugins.base import utils as plugin_utils

from .models import Hook, Plugin, PluginCommand, PluginConfig, parse_hook_filename


def _plugin_dirs(plugins_dir: Path | None = None) -> list[Path]:
    if plugins_dir is not None:
        return [plugins_dir]

    dirs = [Path(get_plugins_dir())]
    override = os.environ.get("ABX_PLUGINS_DIR")
    if override:
        for raw_path in override.split(os.pathsep):
            path = Path(raw_path).expanduser()
            if path and path not in dirs:
                dirs.append(path)
    return dirs


def _plugin_runtime_enabled(config: PluginConfig, runtime: str | None = None) -> bool:
    allowed_runtimes = {str(item).strip().lower() for item in config.x_runtimes if str(item).strip()}
    if not allowed_runtimes:
        return True
    current_runtime = str(runtime or os.environ.get("ABX_RUNTIME") or "abx-dl").strip().lower()
    return current_runtime in allowed_runtimes


def _load_plugin(entry: os.DirEntry[str], *, runtime: str | None = None) -> Plugin | None:
    if entry.name.startswith((".", "_")) or not entry.is_dir():
        return None

    plugin_dir = Path(entry.path)
    config_file = plugin_dir / "config.json"
    # Opening the manifest already checks existence. Missing manifests remain
    # supported for hook-only plugins without a separate stat for every plugin.
    try:
        config_text = config_file.read_text()
    except FileNotFoundError:
        config_text = None
    manifest = {**plugin_utils.CONFIG_SCHEMA_DEFAULTS, **json.loads(config_text)} if config_text is not None else {}
    # Hook paths and stored result directories use the same ID. A conflicting
    # declaration could otherwise override a different plugin in the catalog.
    name = manifest.get("name", plugin_dir.name)
    if name != plugin_dir.name:
        raise ValueError(f"{plugin_dir}: config.json name {name!r} must match the plugin directory")
    config = PluginConfig.model_validate(manifest)
    if not _plugin_runtime_enabled(config, runtime=runtime):
        return None
    plugin = Plugin(name=name, path=plugin_dir, manifest=manifest, config=config)

    # Directory entries already carry ordinary file types. Keep that metadata
    # instead of discarding it in Path.glob and stat'ing every hook again in
    # each CLI/server process. is_file still follows symlinks, and access still
    # checks execute permission before a hook enters the catalog.
    # Removed bind mounts can leave empty directories that shadow packaged
    # plugins. Count any entry so manifest-free plugins still override them.
    has_entries = False
    with os.scandir(plugin_dir) as entries:
        for entry in entries:
            has_entries = True
            if entry.name == "commands" and entry.is_dir():
                with os.scandir(entry.path) as commands:
                    for command in commands:
                        if command.name.startswith(".") or not command.is_file() or not os.access(command.path, os.X_OK):
                            continue
                        name = Path(command.name).stem
                        if name in plugin.config.commands:
                            raise ValueError(f"{plugin.name}: duplicate command {name!r}")
                        plugin.config.commands[name] = [f"commands/{command.name}"]
                continue
            if not entry.name.startswith("on_") or not entry.is_file() or not os.access(entry.path, os.X_OK):
                continue
            parsed = parse_hook_filename(entry.name)
            if parsed is None:
                continue
            event, order, is_background = parsed
            hook_file = Path(entry.path)
            plugin.hooks.append(
                Hook(
                    name=hook_file.stem,
                    event=event,
                    plugin_name=plugin.name,
                    path=hook_file,
                    order=order,
                    is_background=is_background,
                ),
            )
    return plugin if has_entries else None


def order_hooks(hooks: Iterable[tuple[Plugin, Hook]]) -> list[tuple[Plugin, Hook]]:
    """Numbered order breaks ties among ready hooks in the selected event."""
    selected = sorted(hooks, key=lambda item: item[1].sort_key)
    if not any(rule.after for plugin, _ in selected for rule in plugin.config.hooks.values()):
        return selected
    positions = {hook.id: i for i, (_, hook) in enumerate(selected)}
    if len(positions) != len(selected):
        raise ValueError("Hook actions must be unique within a plugin and event")
    graph = TopologicalSorter()
    for i, (plugin, hook) in enumerate(selected):
        rule = plugin.config.hooks.get(hook.action)
        # Ordering never enables a plugin omitted by this capture.
        after = rule.after if rule else ()
        graph.add(i, *(positions[name] for name in after if name in positions))
    graph.prepare()
    ready = list(graph.get_ready())
    heapq.heapify(ready)
    ordered = []
    while ready:
        index = heapq.heappop(ready)
        ordered.append(selected[index])
        graph.done(index)
        for successor in graph.get_ready():
            heapq.heappush(ready, successor)
    return ordered


@dataclass(frozen=True)
class PluginCatalog(Mapping[str, Plugin]):
    """One immutable view of discovered plugins and their manifests."""

    plugins: dict[str, Plugin]
    stdin_path: Path | None = None

    @classmethod
    def discover(
        cls,
        plugins_dir: Path | None = None,
        *,
        extra_plugin_dirs: Iterable[Path] = (),
        runtime: str | None = None,
    ) -> PluginCatalog:
        plugins: dict[str, Plugin] = {}
        for requested_dir in (plugins_dir, *extra_plugin_dirs):
            for base_dir in _plugin_dirs(requested_dir):
                if not base_dir.exists():
                    continue
                with os.scandir(base_dir) as entries:
                    for entry in sorted(entries, key=lambda entry: entry.name):
                        plugin = _load_plugin(entry, runtime=runtime)
                        if plugin is not None:
                            plugins[plugin.name] = plugin
        # Resolve the saved source before parser selection. Selecting a single
        # parser must retain the path without running the provider's hooks.
        sources = (
            (node["position"], Path(plugin.name) / node["contentUrl"])
            for plugin in plugins.values()
            for node in plugin.manifest.get("canonical_outputs", ())
            # Leave invalid presentation metadata to the host's manifest
            # validator, which identifies the offending plugin and field.
            if isinstance(node, dict) and node.get("name") == "stdin" and node.get("contentUrl")
        )
        source = min(sources, default=None)
        return cls(plugins, stdin_path=source[1] if source else None)

    def __getitem__(self, name: str) -> Plugin:
        return self.plugins[name]

    def __iter__(self) -> Iterator[str]:
        return iter(self.plugins)

    def __len__(self) -> int:
        return len(self.plugins)

    @property
    def schemas(self) -> dict[str, dict[str, Any]]:
        """Return complete config.json documents keyed by plugin name."""
        return {name: dict(plugin.manifest) for name, plugin in self.plugins.items() if plugin.manifest}

    @property
    def properties(self) -> dict[str, dict[str, Any]]:
        """Return the flattened config-property schema owned by the catalog."""
        properties: dict[str, dict[str, Any]] = {}
        for schema in self.schemas.values():
            for key, definition in (schema.get("properties") or {}).items():
                if isinstance(definition, dict):
                    properties[str(key)] = definition
        return properties

    def select(
        self,
        names: Iterable[str] | None = None,
        *,
        disabled_names: Iterable[str] | None = None,
    ) -> PluginCatalog:
        """Select plugins and their transitive ``required_plugins`` dependencies.

        An explicitly disabled dependency can be replaced only by a declared
        fallback already requested by the caller.
        """
        disabled = {name.lower() for name in disabled_names or ()}
        requested = (
            [name for name, plugin in self.plugins.items() if plugin.config.x_auto_run and name.lower() not in disabled]
            if names is None
            else [name for name in names if name.lower() not in disabled]
        )
        if not requested:
            return replace(self, plugins={})

        plugins_by_lower = {name.lower(): plugin for name, plugin in self.plugins.items()}
        names_by_lower = {name.lower(): name for name in self.plugins}
        requested_roots = {name.lower() for name in requested if name.lower() in plugins_by_lower} if names is not None else set()
        requirements: dict[str, list[str]] = {}
        resolved: set[str] = set()
        blocked: set[str] = set()
        queue = [name.lower() for name in requested]
        while queue:
            name = queue.pop()
            if name in disabled:
                blocked.add(name)
                continue
            if name in resolved or name in blocked:
                continue
            plugin = plugins_by_lower.get(name)
            required = [dependency.lower() for dependency in plugin.config.required_plugins] if plugin else []
            if plugin is not None and requested_roots and disabled:
                fallbacks = {key.lower(): fallback.lower() for key, fallback in plugin.config.required_plugin_fallbacks.items()}
                required = [
                    fallbacks[dependency] if dependency in disabled and fallbacks.get(dependency) in requested_roots else dependency
                    for dependency in required
                ]
            requirements[name] = required
            if set(required).intersection(disabled | blocked):
                blocked.add(name)
                continue
            resolved.add(name)
            queue.extend(dependency for dependency in required if dependency not in resolved)

        while True:
            newly_blocked = {
                name
                for name, required in requirements.items()
                if name in resolved and any(dependency in blocked for dependency in required)
            }
            if not newly_blocked:
                break
            resolved.difference_update(newly_blocked)
            blocked.update(newly_blocked)

        ordered: dict[str, Plugin] = {}
        visited: set[str] = set()
        visiting: list[str] = []

        def add_with_dependencies(name: str) -> None:
            lower_name = name.lower()
            if lower_name in visited or lower_name not in resolved:
                return
            if lower_name in visiting:
                cycle_start = visiting.index(lower_name)
                cycle = [*visiting[cycle_start:], lower_name]
                raise ValueError(f"Plugin dependency cycle: {' -> '.join(cycle)}")
            plugin = plugins_by_lower.get(lower_name)
            if plugin is None:
                return
            visiting.append(lower_name)
            required = requirements[lower_name]
            for dependency in required:
                add_with_dependencies(dependency)
            visiting.pop()
            visited.add(lower_name)
            # Runtime consumers (including background cleanup) must use the
            # same dependency edges as selection. Do not mutate the inventory
            # or the original manifest used to derive other capture plans.
            if required != [dependency.lower() for dependency in plugin.config.required_plugins]:
                plugin = plugin.model_copy(update={"config": plugin.config.model_copy(update={"required_plugins": required})})
            ordered[names_by_lower[lower_name]] = plugin

        for name in self.plugins:
            if name.lower() in resolved:
                add_with_dependencies(name)
        return replace(self, plugins=ordered)

    def binary_consumers(self, plugin: Plugin) -> Iterator[Plugin]:
        """Yield selected dependents that can use a server's binaries while its route is off."""
        if plugin.config.properties.get(plugin.enabled_key, {}).get("x-scope") != "server":
            return
        # Selection already orders dependencies and rejects cycles. Follow
        # server-only edges until an enabled consumer requires the binaries.
        for consumer in self.values():
            if plugin.name in consumer.config.required_plugins:
                yield consumer
                yield from self.binary_consumers(consumer)

    def matching_output(self, output_prefixes: Iterable[str]) -> list[str]:
        """Return plugin names matching MIME types, categories, or extensions."""
        prefixes: list[str] = []
        mimetypes.init()
        for raw_prefix in output_prefixes:
            prefix = raw_prefix.strip()
            if not prefix:
                continue
            if "/" in prefix:
                prefixes.append(prefix)
                continue
            prefixes.append(f"{prefix}/")
            extension = prefix if prefix.startswith(".") else f".{prefix}"
            for type_map in (mimetypes.types_map, mimetypes.common_types):
                mimetype = type_map.get(extension)
                if mimetype and mimetype not in prefixes:
                    prefixes.append(mimetype)
            guessed, _encoding = mimetypes.guess_type(f"file{extension}")
            if guessed and guessed not in prefixes:
                prefixes.append(guessed)

        return [
            name
            for name, plugin in self.plugins.items()
            if any(
                mimetype.startswith(prefix) or prefix.startswith(mimetype)
                for mimetype in plugin.config.output_mimetypes
                for prefix in prefixes
            )
        ]

    def hooks(
        self,
        event_name: str,
        *,
        names: list[str] | None = None,
        disabled_names: list[str] | None = None,
    ) -> list[tuple[Plugin, Hook]]:
        """Return dependency-expanded hooks in their canonical execution order."""
        event_name = event_name.removesuffix("Event")
        selected = self.select(names, disabled_names=disabled_names)
        hooks = [(plugin, hook) for plugin in selected.values() for hook in plugin.filter_hooks(event_name)]
        return order_hooks(hooks)

    def groups(self, *, include_hidden: bool = False) -> dict[str, list[Plugin]]:
        """Group plugins by generic manifest category for presentation clients."""
        grouped: dict[str, list[Plugin]] = defaultdict(list)
        for plugin in self.plugins.values():
            if plugin.config.hidden and not include_hidden:
                continue
            grouped[plugin.config.category or "other"].append(plugin)
        return {
            category: sorted(plugins, key=lambda plugin: (plugin.config.display_order, plugin.name))
            for category, plugins in grouped.items()
        }

    def template_path(self, plugin_name: str, template_name: str) -> Path | None:
        """Return a plugin-owned presentation asset without interpreting it."""
        templates_root = (self.plugins[plugin_name].path / "templates").resolve()
        template = (templates_root / f"{template_name}.html").resolve()
        try:
            template.relative_to(templates_root)
        except ValueError:
            return None
        return template if template.is_file() else None

    def command(self, plugin_name: str, command_name: str) -> PluginCommand | None:
        """Resolve one plugin executable without interpreting it."""
        plugin = self.plugins[plugin_name]
        command = plugin.config.commands.get(command_name)
        if not command:
            return None
        plugin_root = plugin.path.resolve()
        command_path = (plugin_root / command[0]).resolve()
        try:
            command_path.relative_to(plugin_root)
        except ValueError:
            return None
        if not command_path.is_file() or not command_path.stat().st_mode & 0o111:
            return None
        return PluginCommand(
            name=command_name,
            plugin_name=plugin_name,
            path=command_path,
            args=list(command[1:]),
        )

    def find_command(self, command_name: str) -> PluginCommand:
        """Resolve a shared capability only when exactly one plugin provides it."""
        commands = [command for name in self if (command := self.command(name, command_name)) is not None]
        if not commands:
            raise ValueError(f"No plugin provides command {command_name!r}")
        if len(commands) != 1:
            names = ", ".join(command.plugin_name for command in commands)
            raise ValueError(f"Multiple plugins provide command {command_name!r}: {names}")
        return commands[0]


@dataclass(frozen=True)
class PluginConfigResolver:
    """Resolve declarative plugin schemas without application-framework state."""

    catalog: PluginCatalog

    @property
    def schemas(self) -> dict[str, dict[str, Any]]:
        return self.catalog.schemas

    @property
    def properties(self) -> dict[str, dict[str, Any]]:
        return self.catalog.properties

    def canonical_key(self, key: str) -> str:
        return plugin_utils.resolve_alias(key, self.schemas)

    def resolve(
        self,
        *,
        global_config: Mapping[str, Any] | None = None,
        user_config: Mapping[str, Any] | None = None,
        environ: Mapping[str, str] | None = None,
    ) -> dict[str, dict[str, Any]]:
        return plugin_utils.resolve_plugin_configs(
            self.schemas,
            global_config=dict(global_config or {}),
            user_config=dict(user_config or {}),
            environ=dict(environ or {}),
        )

    def enabled_plugin_names(
        self,
        *,
        resolved: Mapping[str, Mapping[str, Any]] | None = None,
        global_config: Mapping[str, Any] | None = None,
        user_config: Mapping[str, Any] | None = None,
        environ: Mapping[str, str] | None = None,
    ) -> list[str]:
        """Return enabled plugins with required-plugin dependencies expanded."""
        resolved_config = resolved or self.resolve(
            global_config=global_config,
            user_config=user_config,
            environ=environ,
        )
        return self.enabled_plugin_names_from_flat(
            {
                plugin.enabled_key: resolved_config[name][plugin.enabled_key]
                for name, plugin in self.catalog.items()
                if plugin.enabled_key in resolved_config.get(name, {})
            },
        )

    def enabled_plugin_names_from_flat(self, config: Mapping[str, Any]) -> list[str]:
        """Select plugins from an already-resolved flat application config."""
        enabled: list[str] = []
        disabled: list[str] = []
        for name, plugin in self.catalog.items():
            # Leave unselected command plugins available as dependencies; only
            # an explicit False should block required-plugin expansion.
            if plugin.enabled_key not in config and not plugin.config.x_auto_run:
                continue
            value = config.get(plugin.enabled_key, True)
            if isinstance(value, str):
                value = value.strip().lower() not in {"", "0", "false", "no", "off"}
            # A server switch controls its own route. Leave its binaries
            # available to selected captures that declare this dependency.
            if value:
                enabled.append(name)
            elif plugin.config.properties.get(plugin.enabled_key, {}).get("x-scope") != "server":
                disabled.append(name)
        return list(self.catalog.select(enabled, disabled_names=disabled))

    def runtime_settings(self, plugin_name: str, config: Mapping[str, Any], *, default_timeout: int = 300) -> dict[str, Any]:
        """Return conventional enabled/timeout/binary values for one plugin."""
        plugin = self.catalog[plugin_name]
        enabled_value = config.get(plugin.enabled_key, True)
        if isinstance(enabled_value, str):
            enabled_value = enabled_value.strip().lower() not in {"", "0", "false", "no", "off"}
        timeout = config.get(f"{plugin_name.upper()}_TIMEOUT") or config.get("TIMEOUT", default_timeout)
        binary = config.get(f"{plugin_name.upper()}_BINARY", plugin_name)
        return {"enabled": bool(enabled_value), "timeout": int(timeout), "binary": str(binary)}
