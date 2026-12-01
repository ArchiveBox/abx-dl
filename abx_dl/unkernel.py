"""Select the Unkernel plugin's transport without changing hook scheduling."""

import json
import os
import sys
from pathlib import Path
from typing import Any
from collections.abc import Mapping

from abxbus import EventBus

from .catalog import PluginCatalog
from .events import ProcessCompletedEvent, ProcessEvent, ProcessStartedEvent, ProcessStderrEvent, ProcessStdoutEvent


def stream_output(bus: EventBus, directory: Path, url: str) -> None:
    """Expose the runner's existing process events as a plain live log."""
    path = directory / "unkernel/stdout.txt"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(f"abx-dl {url}\n", encoding="utf-8")

    async def output(event: ProcessStdoutEvent | ProcessStderrEvent) -> None:
        channel = "stderr" if isinstance(event, ProcessStderrEvent) else "stdout"
        with path.open("a", encoding="utf-8") as log:
            log.write(f"[{event.plugin_name} {channel}] {event.line.rstrip()}\n")

    async def started(event: ProcessStartedEvent) -> None:
        with path.open("a", encoding="utf-8") as log:
            log.write(f"[STARTED] {event.plugin_name} {event.hook_name}\n")

    async def completed(event: ProcessCompletedEvent) -> None:
        with path.open("a", encoding="utf-8") as log:
            log.write(f"[{event.status.upper()}] {event.plugin_name} {event.hook_name} exit={event.exit_code}\n")

    # Observe the same events as the CLI, including host Chrome hooks. Never
    # feed displayed stderr back through the stdout readiness protocol.
    bus.on(ProcessStdoutEvent, output)
    bus.on(ProcessStderrEvent, output)
    bus.on(ProcessStartedEvent, started)
    bus.on(ProcessCompletedEvent, completed)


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
