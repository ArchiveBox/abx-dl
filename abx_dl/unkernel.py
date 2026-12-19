"""Partition a snapshot between host Chrome and one guest abx-dl command."""

import json
import os
from collections.abc import Mapping
from typing import Any

from .catalog import PluginCatalog


def configure(catalog: PluginCatalog, config: Mapping[str, Any] | None = None):
    settings = {**os.environ, **(config or {})}
    user_config = dict(config or {})
    in_guest = os.environ.get("UNKERNEL_GUEST") == "1"
    unkernel = catalog.get("unkernel")
    if not in_guest and (unkernel is None or str(settings.get("UNKERNEL_ENABLED", True)).lower() in {"false", "0", "no"}):
        return catalog, user_config
    names = settings.get("UNKERNEL_PLUGINS")
    if names:
        selected = names if isinstance(names, list) else json.loads(names) if names.startswith("[") else names.split(",")
    else:
        assert unkernel is not None
        selected = unkernel.config.properties["UNKERNEL_PLUGINS"]["default"]
    native = {name.strip() for name in selected} & set(catalog)
    providers = {"claudecode", "opencode"} & set(catalog)
    suppressed = set(catalog) - native - providers if in_guest else native | providers
    plugins = {}
    for name, plugin in catalog.items():
        if name in suppressed:
            # Keep dependency declarations and config visible, but execute each
            # side only once. Browser artifacts already exist when the guest
            # CLI starts; it must not launch another Chrome for those edges.
            plugin = plugin.model_copy(
                update={
                    "hooks": [],
                    "config": plugin.config.model_copy(update={"required_binaries": []}),
                },
            )
        plugins[name] = plugin
    if not in_guest:
        # Carry API/config-file overrides as well as the inherited environment.
        # The guest CLI resolves its original plugin schemas itself.
        user_config["UNKERNEL_CONFIG"] = {key: value for key, value in user_config.items() if key != "UNKERNEL_CONFIG"}
        user_config["UNKERNEL_PLUGINS"] = sorted(native)
        if not native:
            user_config["UNKERNEL_ENABLED"] = False
        if "UNKERNEL_TIMEOUT" not in user_config:
            from .orchestrator import compute_install_phase_timeout, compute_phase_timeout, get_install_plugins, get_phase_hooks

            guest_catalog = PluginCatalog({name: catalog[name] for name in native | providers})
            user_config["UNKERNEL_TIMEOUT"] = int(
                compute_install_phase_timeout(get_install_plugins(guest_catalog), user_config)
                # download() budgets setup and snapshot cleanup separately.
                + 2 * compute_phase_timeout(get_phase_hooks(guest_catalog, "CrawlSetup"), user_config)
                + 2 * compute_phase_timeout(get_phase_hooks(guest_catalog, "Snapshot"), user_config),
            )
    return PluginCatalog(plugins), user_config
