import json
import os
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

from abx_dl.catalog import PluginCatalog, PluginConfigResolver
from abx_dl.config import get_initial_env, get_required_binary_requests
from abx_dl.models import parse_hook_filename


def test_catalog_defers_capture_validators_until_first_use() -> None:
    result = subprocess.run(
        [
            sys.executable,
            "-c",
            """
from pydantic import ValidationError
from abx_dl.catalog import PluginCatalog
from abx_dl.models import ArchiveResult, PluginEnv, Process, Snapshot, Tag

catalog = PluginCatalog.discover(runtime="archivebox")
assert catalog["chrome"].config.required_binaries
assert catalog.hooks("Snapshot", names=["title"])
for model, valid, invalid in (
    (PluginEnv, {"TIMEOUT": "30"}, {"TIMEOUT": "invalid"}),
    (Process, {"cmd": ["archivebox", "version"]}, {"cmd": 42}),
    (Snapshot, {"url": "https://news.ycombinator.com/", "depth": "2"}, {"url": []}),
    (Tag, {"name": "startup"}, {"name": []}),
    (ArchiveResult, {"snapshot_id": "startup", "plugin": "title"}, {"snapshot_id": []}),
):
    assert not model.__pydantic_complete__, model.__name__
    instance = model.model_validate(valid)
    assert model.__pydantic_complete__, model.__name__
    assert model.model_validate_json(instance.model_dump_json()) == instance
    try:
        model.model_validate(invalid)
    except ValidationError:
        pass
    else:
        raise AssertionError(model.__name__)
""",
        ],
        text=True,
        capture_output=True,
        timeout=30,
    )
    assert result.returncode == 0, result.stdout + result.stderr


def test_runtime_catalogs_include_disabled_plugins_and_separate_server_tools() -> None:
    abx_dl = PluginCatalog.discover(runtime="abx-dl")
    archivebox = PluginCatalog.discover(runtime="archivebox")
    assert {"opendataloader", "opentimestamps", "tlsnotary", "claudechrome", "claudecode", "opencode"} <= set(abx_dl)
    assert "search_backend_sonic" not in abx_dl
    assert set(abx_dl) | {"search_backend_sonic"} <= set(archivebox)


def test_plugin_name_must_match_its_directory(tmp_path: Path) -> None:
    # A renamed plugin directory would route the hooks to a different output path.
    dom = PluginCatalog.discover()["dom"]
    renamed = tmp_path / "renamed"
    renamed.mkdir()
    # Older plugin packages only declared their name through the directory.
    config = json.loads((dom.path / "config.json").read_text())
    config["name"] = dom.name
    (renamed / "config.json").write_text(json.dumps(config))
    with pytest.raises(ValueError, match="renamed.*dom"):
        PluginCatalog.discover(tmp_path)


def test_parse_hook_filename_marks_bg_hooks() -> None:
    assert parse_hook_filename("on_Snapshot__54_papersdl.finite.bg.py") == ("Snapshot", 54, True)
    assert parse_hook_filename("on_Snapshot__9_chrome_wait.js") == ("Snapshot", 9, False)
    assert parse_hook_filename("on_Snapshot__chrome_wait.js") == ("Snapshot", 0, False)


def test_discover_plugins_marks_papersdl_as_background() -> None:
    plugins = PluginCatalog.discover()
    papersdl_hooks = plugins["papersdl"].hooks

    papersdl_hook = next(hook for hook in papersdl_hooks if "Snapshot" in hook.name and hook.order == 54)

    assert papersdl_hook.is_background is True
    assert papersdl_hook.path.parent == plugins["papersdl"].path
    assert "papersdl" in papersdl_hook.path.name


def test_discover_plugins_extension_plugins_declare_required_binaries() -> None:
    plugins = PluginCatalog.discover()

    expected = ["ublock", "istilldontcareaboutcookies", "singlefile", "twocaptcha", "claudechrome"]

    for plugin_name in expected:
        assert plugins[plugin_name].config.required_binaries


def test_discover_plugins_extends_packaged_plugins_with_runtime_plugin_dir(tmp_path: Path) -> None:
    plugin_dir = tmp_path / "runtime_only"
    plugin_dir.mkdir()
    title_hook = PluginCatalog.discover()["title"].hooks[0]
    hook = plugin_dir / title_hook.path.name
    shutil.copy2(title_hook.path, hook)

    env = os.environ.copy()
    env["ABX_PLUGINS_DIR"] = str(tmp_path)
    result = subprocess.run(
        [
            sys.executable,
            "-c",
            (
                "import json; "
                "from abx_dl.catalog import PluginCatalog; "
                "plugins = PluginCatalog.discover(runtime='archivebox'); "
                "print(json.dumps({name: [hook.name for hook in plugin.hooks] for name, plugin in plugins.items()}))"
            ),
        ],
        env=env,
        text=True,
        capture_output=True,
        timeout=30,
        check=True,
    )
    discovered_hooks = json.loads(result.stdout)

    assert "wget" in discovered_hooks
    assert "parse_html_urls" in discovered_hooks
    assert discovered_hooks["runtime_only"] == [title_hook.name]


def test_catalog_keeps_executable_hook_symlinks_and_ignores_other_entries(tmp_path: Path) -> None:
    title_hook = PluginCatalog.discover()["title"].hooks[0]
    plugin_dir = tmp_path / "title"
    plugin_dir.mkdir()
    linked_hook = plugin_dir / title_hook.path.name
    linked_hook.symlink_to(title_hook.path)
    nonexecutable = plugin_dir / "on_Snapshot__80_title.py"
    shutil.copy2(title_hook.path, nonexecutable)
    nonexecutable.chmod(0o644)
    (plugin_dir / "on_Snapshot__81_title.py").mkdir()
    (plugin_dir / "on_Snapshot__82_title.py").symlink_to(tmp_path / "missing")

    plugin = PluginCatalog.discover(plugins_dir=tmp_path)["title"]
    assert [(hook.name, hook.path) for hook in plugin.hooks] == [(title_hook.name, linked_hook)]


def test_plugin_catalog_exposes_complete_metadata_and_sorted_hooks() -> None:
    catalog = PluginCatalog.discover(runtime="archivebox")

    assert "wget" in catalog
    assert catalog["wget"].manifest["properties"]["WGET_ENABLED"]["type"] == "boolean"
    assert catalog.schemas["wget"]["title"] == catalog["wget"].config.title
    hooks = catalog.hooks("Snapshot", names=["title", "wget"])
    assert hooks == sorted(hooks, key=lambda item: item[1].sort_key)
    assert {plugin.name for plugin, _hook in hooks} == {"chrome", "title", "wget"}


def test_plugin_catalog_exposes_manifest_declared_commands() -> None:
    catalog = PluginCatalog.discover(runtime="archivebox")

    search = catalog.command("search_backend_sqlite", "search")
    flush = catalog.command("search_backend_sqlite", "flush")

    assert search is not None
    assert flush is not None
    assert search.path.name == "search.py"
    assert search.args == ["search"]
    assert flush.path == search.path
    assert flush.args == ["flush"]


def test_plugin_command_discovery_requires_unambiguous_provider() -> None:
    import pytest

    catalog = PluginCatalog.discover(runtime="archivebox")
    with pytest.raises(ValueError, match="No plugin provides"):
        catalog.find_command("not-a-command")
    with pytest.raises(ValueError, match="Multiple plugins provide"):
        catalog.find_command("search")
    search_only = PluginCatalog({"search_backend_sqlite": catalog["search_backend_sqlite"]})
    assert search_only.find_command("search") == catalog.command("search_backend_sqlite", "search")


def test_plugin_catalog_rejects_command_paths_outside_plugin(tmp_path: Path) -> None:
    plugin_dir = tmp_path / "example"
    plugin_dir.mkdir()
    (plugin_dir / "config.json").write_text(
        '{"commands":{"escape":["../outside.py"]},"properties":{}}',
    )
    (tmp_path / "outside.py").write_text("#!/bin/sh\n")
    catalog = PluginCatalog.discover(plugins_dir=tmp_path)

    assert catalog.command("example", "escape") is None


def test_plugin_catalog_extra_dirs_override_packaged_plugins(tmp_path: Path) -> None:
    plugin_dir = tmp_path / "wget"
    plugin_dir.mkdir()
    packaged = PluginCatalog.discover()["wget"]
    catalog = PluginCatalog.discover(extra_plugin_dirs=[tmp_path])
    assert catalog["wget"].path == packaged.path
    assert catalog["wget"].manifest == packaged.manifest

    (plugin_dir / "config.json").write_text('{"title":"Custom Wget","properties":{}}')
    catalog = PluginCatalog.discover(extra_plugin_dirs=[tmp_path])
    assert catalog["wget"].path == plugin_dir
    assert catalog["wget"].manifest["title"] == "Custom Wget"


def test_default_selection_excludes_plugins_that_require_explicit_selection(tmp_path: Path) -> None:
    plugin_dir = tmp_path / "explicit"
    plugin_dir.mkdir()
    (plugin_dir / "config.json").write_text('{"title":"Explicit","x-auto-run":false,"properties":{}}')
    catalog = PluginCatalog.discover(plugins_dir=tmp_path)

    assert "explicit" not in catalog.select()
    assert "explicit" in catalog.select(["explicit"])


def test_default_selection_can_be_empty() -> None:
    explicit = PluginCatalog.discover()["wget"].model_copy(
        update={"config": PluginCatalog.discover()["wget"].config.model_copy(update={"x_auto_run": False})},
    )

    assert not PluginCatalog({"explicit": explicit}).select()


def test_template_path_cannot_escape_plugin_templates(tmp_path: Path) -> None:
    plugin_dir = tmp_path / "example"
    templates_dir = plugin_dir / "templates"
    templates_dir.mkdir(parents=True)
    (plugin_dir / "config.json").write_text('{"title":"Example","properties":{}}')
    (templates_dir / "details.html").write_text("details")
    outside = tmp_path / "outside.html"
    outside.write_text("outside")
    catalog = PluginCatalog.discover(plugins_dir=tmp_path)

    assert catalog.template_path("example", "details") == templates_dir / "details.html"
    assert catalog.template_path("example", "../../outside") is None
    assert catalog.template_path("example", str(outside.with_suffix(""))) is None


def test_plugin_config_resolver_uses_manifest_aliases_and_dependencies() -> None:
    resolver = PluginConfigResolver(PluginCatalog.discover(runtime="archivebox"))

    resolved = resolver.resolve(user_config={"SAVE_WGET": "False", "UBLOCK_ENABLED": "True"}, environ={})
    enabled = resolver.enabled_plugin_names(resolved=resolved)

    assert resolver.canonical_key("SAVE_WGET") == "WGET_ENABLED"
    assert "wget" not in enabled
    assert "ublock" in enabled
    assert "chrome" in enabled
    assert "wget" not in resolver.enabled_plugin_names_from_flat({"WGET_ENABLED": False})
    assert resolver.runtime_settings("wget", {"TIMEOUT": 91, "WGET_BINARY": "/bin/wget"}) == {
        "enabled": True,
        "timeout": 91,
        "binary": "/bin/wget",
    }


def test_config_resolver_requires_opt_in_for_shipped_importer() -> None:
    catalog = PluginCatalog.discover(runtime="archivebox")
    resolver = PluginConfigResolver(catalog)
    assert catalog["importer_rss"].config.x_auto_run is False
    assert "importer_rss" not in resolver.enabled_plugin_names(environ={})
    assert "importer_rss" not in resolver.enabled_plugin_names_from_flat({})
    assert "wget" in resolver.enabled_plugin_names_from_flat({})
    assert "importer_rss" in catalog.select(["importer_rss"])
    assert "importer_rss" in resolver.enabled_plugin_names(resolved={"importer_rss": {"IMPORTER_RSS_ENABLED": True}})
    assert "importer_rss" in resolver.enabled_plugin_names_from_flat({"IMPORTER_RSS_ENABLED": True})
    assert "importer_rss" not in resolver.enabled_plugin_names_from_flat({"IMPORTER_RSS_ENABLED": False})


def test_filter_plugins_does_not_add_binary_providers_for_wget() -> None:
    plugins = PluginCatalog.discover()

    selected = plugins.select(["wget"])

    assert "wget" in selected
    assert "env" not in selected
    assert "apt" not in selected
    assert "brew" not in selected
    assert "npm" not in selected
    assert "chromewebstore" not in selected


def test_filter_plugins_includes_required_plugins_without_binary_providers() -> None:
    plugins = PluginCatalog.discover()

    selected = plugins.select(["ublock"])

    assert "ublock" in selected
    assert "chrome" in selected
    assert list(selected).index("chrome") < list(selected).index("ublock")
    assert "puppeteer" not in selected
    assert "chromewebstore" not in selected
    assert "env" not in selected
    assert "apt" not in selected
    assert "brew" not in selected
    assert "npm" not in selected

    all_selected = plugins.select()
    assert list(all_selected).index("chrome") < list(all_selected).index("ublock")


def test_filter_plugins_prunes_plugins_with_disabled_required_plugins() -> None:
    plugins = PluginCatalog.discover(runtime="archivebox")

    selected = plugins.select(["wget", "accessibility", "ublock"], disabled_names=["chrome"])

    assert "wget" in selected
    assert "chrome" not in selected
    assert "accessibility" not in selected
    assert "ublock" not in selected


def test_filter_plugins_uses_only_selected_fallback_for_disabled_dependency(tmp_path: Path) -> None:
    plugins = PluginCatalog.discover(runtime="archivebox")
    consumers = ["defuddle", "mercury", "readability"]
    # Exercise the next plugin release's additive metadata on the actual
    # currently pinned manifests and hooks, without requiring a bumped pin.
    for name in consumers:
        destination = tmp_path / name
        shutil.copytree(plugins[name].path, destination)
        config_path = destination / "config.json"
        manifest = json.loads(config_path.read_text())
        assert "required_plugins" not in manifest
        manifest["required_plugins"] = ["dom"]
        manifest["required_plugin_fallbacks"] = {"dom": "archivewebpage"}
        config_path.write_text(json.dumps(manifest))
    plugins = PluginCatalog.discover(extra_plugin_dirs=[tmp_path], runtime="archivebox")

    with_dom = plugins.select([*consumers, "archivewebpage"])
    assert "dom" in with_dom
    assert all(with_dom[name].config.required_plugins == ["dom"] for name in consumers)
    assert "archivewebpage" not in plugins.select(consumers)
    assert not plugins.select(consumers, disabled_names=["dom"])
    assert not plugins.select([*consumers, "archivewebpage"], disabled_names=["dom", "archivewebpage"])
    assert not plugins.select([*consumers, "archivewebpage"], disabled_names=["dom", "chrome"])

    with_wacz = plugins.select([*consumers, "ARCHIVEWEBPAGE"], disabled_names=["DOM"])
    assert list(with_wacz) == ["chrome", "archivewebpage", *consumers]
    assert all(with_wacz[name].config.required_plugins == ["archivewebpage"] for name in consumers)
    assert all(plugins[name].config.required_plugins == ["dom"] for name in consumers)
    hooks = with_wacz.hooks("Snapshot")
    stop = next(hook for plugin, hook in hooks if plugin.name == "archivewebpage" and "stop" in hook.name)
    assert not stop.is_background
    for name in consumers:
        extractor = next(hook for plugin, hook in hooks if plugin.name == name)
        assert stop.order < extractor.order
        assert with_wacz[name].config.hooks[extractor.action].run == "all"

    enabled = PluginConfigResolver(plugins).enabled_plugin_names_from_flat({"DOM_ENABLED": False})
    assert "dom" not in enabled
    assert {"archivewebpage", *consumers} <= set(enabled)
    no_producer = PluginConfigResolver(plugins).enabled_plugin_names_from_flat({"DOM_ENABLED": False, "ARCHIVEWEBPAGE_ENABLED": False})
    assert not ({"archivewebpage", *consumers} & set(no_producer))


def test_required_binary_requests_preserve_user_binary_overrides_and_ignore_stale_derived_paths() -> None:
    plugins = PluginCatalog.discover()
    plugin = plugins["ytdlp"]

    requests = get_required_binary_requests(
        plugin,
        plugin.config.required_binaries,
        overrides={**get_initial_env(), "YTDLP_BINARY": "/custom/tools/yt-dlp"},
        derived_overrides={
            "YTDLP_BINARY": "/does/not/exist/yt-dlp",
            "NODE_BINARY": "/does/not/exist/node",
            "FFMPEG_BINARY": "/does/not/exist/ffmpeg",
        },
        run_output_dir=Path.cwd(),
    )

    request_names = {request["name"] for request in requests}
    assert "/custom/tools/yt-dlp" in request_names
    assert "node" in request_names
    assert "ffmpeg" in request_names
    assert "yt-dlp" not in request_names
    assert "/does/not/exist/yt-dlp" not in request_names
    assert "/does/not/exist/node" not in request_names
    assert "/does/not/exist/ffmpeg" not in request_names


def test_required_binary_requests_keep_managed_aliases_version_resolvable(tmp_path: Path) -> None:
    plugin = PluginCatalog.discover(runtime="archivebox")["search_backend_word2vec"]
    lib_dir = tmp_path / "lib"
    projected = lib_dir / "env" / "bin" / "node"
    projected.parent.mkdir(parents=True)
    node = shutil.which("node")
    assert node
    external = Path(node)
    projected.symlink_to(external)

    def request_name(path: Path) -> str:
        requests = get_required_binary_requests(
            plugin,
            plugin.config.required_binaries,
            overrides={**get_initial_env(), "ABXPKG_LIB_DIR": str(lib_dir), "NODE_BINARY": str(path)},
        )
        return str(next(request["name"] for request in requests if request.get("min_version") == "24.0.0"))

    assert request_name(projected) == "node"
    assert request_name(external) == str(external)


def test_snapshot_hook_id_and_url_scopes():
    catalog = PluginCatalog.discover(runtime="archivebox")
    chrome = catalog["chrome"]
    navigate = next(hook for hook in chrome.filter_hooks("Snapshot") if "navigate" in hook.name)
    assert navigate.id == "chrome/Snapshot/navigate"
    assert not chrome.urls_for(navigate)
    bluesky = catalog["bluesky"]
    (post,) = bluesky.filter_hooks("Snapshot")
    assert post.id == "bluesky/Snapshot/bluesky"
    assert bluesky.urls_for(post) == ["https://*.bsky.app/*"]
    # Per-action configuration overrides the default without affecting siblings.
    chrome.config = type(chrome.config).model_validate(
        {"urls": bluesky.config.urls, "hooks": {"navigate": {"urls": ["https://*.archivebox.io/*"]}}},
    )
    assert chrome.urls_for(navigate) == ["https://*.archivebox.io/*"]
    assert all(chrome.urls_for(hook) == bluesky.config.urls for hook in chrome.filter_hooks("Snapshot") if hook != navigate)


def test_catalog_discovers_plugin_commands_by_executable_name() -> None:
    catalog = PluginCatalog.discover(runtime="archivebox")
    commands = {
        "hashes": "deduplicate",
        "opencode": "configure-gallery",
        "importer_readwise": "import",
        "importer_rss": "import",
        "importer_search": "import",
        "importer_sheets": "import",
        "importers_browser": "import",
    }
    for provider, name in commands.items():
        command = catalog.command(provider, name)
        assert command is not None
        assert command.path == catalog[provider].path.resolve() / "commands" / f"{name}.py"
        assert command.args == []
        assert os.access(command.path, os.X_OK)
        assert name not in catalog[provider].manifest.get("commands", {})
    assert catalog.find_command("deduplicate") == catalog.command("hashes", "deduplicate")


def test_after_reorders_selected_hooks_and_rejects_cycles() -> None:
    from graphlib import CycleError

    import pytest

    from abx_dl.models import HookConfig

    catalog = PluginCatalog.discover()
    names = ["parse_txt_urls", "parse_html_urls"]
    first, second = catalog.hooks("Snapshot", names=names)
    for (plugin, hook), (_, predecessor) in ((first, second), (second, first)):
        plugin.config.hooks[hook.action] = HookConfig(after=[predecessor.id])
        if plugin is first[0]:
            assert catalog.hooks("Snapshot", names=names) == [second, first]
            assert catalog.hooks("Snapshot", names=[plugin.name]) == [first]
    with pytest.raises(CycleError):
        catalog.hooks("Snapshot", names=names)


def test_required_binary_requests_skip_unrelated_user_agent_resolution() -> None:
    # A version check should not read the browser identity for every binary.
    # Observe the real lookup so a missing identity cannot hide the work.
    from abx_plugins.plugins.base import utils

    plugins = PluginCatalog.discover(runtime="archivebox")
    overrides = get_initial_env()
    calls = []

    def observe(frame, event, arg):
        if event == "call" and frame.f_code is utils._hydrate_user_agent.__code__:
            calls.append(frame.f_code.co_name)

    previous = sys.getprofile()
    sys.setprofile(observe)
    try:
        for plugin in plugins.values():
            binaries = plugin.config.required_binaries
            if binaries:
                requests = get_required_binary_requests(plugin, binaries, overrides=overrides)
                assert len(requests) == len(binaries)
    finally:
        sys.setprofile(previous)
    assert not calls


def test_required_binary_requests_use_resolved_settings() -> None:
    from abx_plugins.plugins.base import utils

    # An embedder already resolves aliases, dependencies and defaults for the
    # entire catalog. Rebuilding every plugin's model can also run unrelated
    # discovery while checking a single executable.
    plugins = PluginCatalog.discover(runtime="archivebox")
    settings = get_initial_env()
    sections = PluginConfigResolver(plugins).resolve(global_config=settings, environ=os.environ)
    resolved = {**settings, **{k: v for section in sections.values() for k, v in section.items()}}
    expected = {
        name: get_required_binary_requests(plugin, plugin.config.required_binaries, overrides=settings) for name, plugin in plugins.items()
    }
    calls = []

    def observe(frame, event, arg):
        if event == "call" and frame.f_code is utils.load_config.__code__:
            calls.append(frame.f_code.co_name)

    previous = sys.getprofile()
    sys.setprofile(observe)
    try:
        for name, plugin in plugins.items():
            assert get_required_binary_requests(plugin, plugin.config.required_binaries, overrides=resolved) == expected[name]
    finally:
        sys.setprofile(previous)
    assert not calls
