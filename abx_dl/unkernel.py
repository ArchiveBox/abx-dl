"""Select the Unkernel plugin's transport without changing hook scheduling."""

import json
import os
import sys
from typing import Any
from collections.abc import Mapping

from .catalog import PluginCatalog
from .events import ProcessEvent


def guest_plugins(catalog: PluginCatalog, config: Mapping[str, Any] | None = None) -> set[str]:
    plugin = catalog.get("unkernel")
    if plugin is None:
        return set()
    settings = {**os.environ, **(config or {})}
    if str(settings.get("UNKERNEL_ENABLED", True)).lower() in {"false", "0", "no"}:
        return set()
    names = settings.get("UNKERNEL_PLUGINS")
    if names:
        selected = names if isinstance(names, list) else json.loads(names) if names.startswith("[") else names.split(",")
    else:
        selected = plugin.config.properties["UNKERNEL_PLUGINS"]["default"]
    return set(selected) & set(catalog)


def guest_dependencies(catalog: PluginCatalog, config: Mapping[str, Any] | None = None) -> set[str]:
    guest = guest_plugins(catalog, config)
    if not guest:
        return set()
    # These provide native tools to the AI snapshot hooks. Preserve a host
    # install when a browser hook such as stagehand also needs the provider.
    providers = {"claudecode", "opencode"} & set(catalog)
    for name, plugin in catalog.items():
        if name not in guest and name not in providers:
            providers -= set(plugin.config.required_plugins)
    return guest | providers


def configure(catalog: PluginCatalog, config: Mapping[str, Any] | None = None):
    guest = guest_plugins(catalog, config)
    command = catalog.command("unkernel", "run") if guest else None
    if command is None:
        return catalog, None
    plugins = {}
    for name, plugin in catalog.items():
        if name in guest:
            # Existing dependency-aware shutdown drains native hooks before
            # stopping their snapshot VM. Original manifests stay untouched.
            plugin = plugin.model_copy(
                update={
                    "config": plugin.config.model_copy(
                        update={
                            "required_plugins": [*plugin.config.required_plugins, "unkernel"],
                        },
                    ),
                },
            )
        plugins[name] = plugin

    def hook_command(event: ProcessEvent) -> list[str]:
        argv = [event.hook_path, *event.hook_args]
        if event.plugin_name in guest and event.hook_name.startswith("on_Snapshot__"):
            return [sys.executable, str(command.path), *command.args, *argv]
        return argv

    return PluginCatalog(plugins), hook_command
