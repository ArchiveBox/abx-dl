import asyncio
import json
import os
import shutil
import subprocess
import sys
import sysconfig
from pathlib import Path
from typing import Any

import pytest
from abxpkg.binary_service import BinaryEvent, BinaryRequestEvent
from abx_dl.config import GlobalConfig, RuntimeConfig, get_config, get_explicit_user_env, get_initial_env, get_plugin_env
from abx_dl.events import MachineEvent
from abx_dl.catalog import PluginCatalog
from abx_dl.models import PluginEnv
from abx_dl.orchestrator import create_bus, get_plugin_timeout, install_plugins
from abx_dl.services.binary_service import build_plugin_process_env
from platformdirs import user_config_path


# Save the runner's real home before the per-test fixture isolates HOME.
_RUNNER_LIB = Path.home() / ".cache" / "abxpkg"


def assemble_env(*, overrides: dict[str, Any] | None = None, run_output_dir: Path) -> dict[str, str]:
    config = GlobalConfig(**(overrides or {})).model_dump(mode="json")
    return PluginEnv.from_config(config, run_output_dir=run_output_dir).to_env()


def test_environment_wins_over_saved_config_and_aliases() -> None:
    # CLI bootstrap and installation read the file before creating a bus.
    # Replaying it as explicit kwargs must not reverse settings precedence.
    path = Path(os.environ["CONFIG_DIR"]) / "config.env"
    saved = """TIMEOUT=64
CHROME_SANDBOX=true
WGET_TIMEOUT=65
WGET_WARC_ENABLED=true
WGET_EXTRA_ARGS='["--quiet"]'
"""
    path.write_text(saved)
    os.environ.update(TIMEOUT="77", CHROME_SANDBOX="false", WGET_TIMEOUT="88", SAVE_WARC="false", WGET_ARGS_EXTRA='["--verbose"]')
    for config in (get_explicit_user_env(), get_initial_env()):
        assert config["CHROME_SANDBOX"] is False
        assert config["TIMEOUT"] == 77
        assert config["WGET_TIMEOUT"] == 88
        assert config["WGET_WARC_ENABLED"] is False
        assert config["WGET_ARGS_EXTRA"] == ["--verbose"]
        assert "WGET_EXTRA_ARGS" not in config
    assert path.read_text() == saved


def test_hook_environment_wins_over_saved_snapshot_settings(tmp_path: Path) -> None:
    # ArchiveBox hands the runner a snapshot's saved config. Its concrete
    # output paths and plugin exclusions still belong to this specific run.
    os.environ.update(TIMEOUT="77", CHROME_SANDBOX="false", WGET_TIMEOUT="88", SAVE_WARC="false", UBLOCK_ENABLED="true")
    os.environ.update(
        SNAP_DIR=str(tmp_path / "stale"),
        COOKIES_FILE=str(tmp_path / "cookies.txt"),
        AUTH_STORAGE_FILE=str(tmp_path / "auth.json"),
    )
    saved = {
        "ABX_RUNTIME": "archivebox",
        "TIMEOUT": 64,
        "CHROME_SANDBOX": True,
        "WGET_TIMEOUT": 65,
        "WGET_WARC_ENABLED": True,
        "UBLOCK_ENABLED": False,
        "SNAP_DIR": tmp_path,
        "COOKIES_FILE": "",
        "AUTH_STORAGE_FILE": "",
    }
    config = RuntimeConfig(user=GlobalConfig(**saved), derived={})
    catalog = PluginCatalog.discover()
    for name in ("chrome", "wget"):
        plugin = catalog[name]
        runtime = asyncio.run(get_plugin_env(None, plugin=plugin, run_output_dir=tmp_path, config=config))
        env = runtime.to_env()
        assert env["TIMEOUT"] == "77"
        assert env["CHROME_SANDBOX"] == "false"
        assert env["SNAP_DIR"] == str(tmp_path)
        assert env["UBLOCK_ENABLED"] == "False"
        assert not env.get("COOKIES_FILE")
        assert not env.get("AUTH_STORAGE_FILE")
        if name == "wget":
            assert env["WGET_TIMEOUT"] == "88"
            assert env["WGET_WARC_ENABLED"] == "False"
    assert get_plugin_timeout(catalog["wget"], saved) == 88
    assert get_plugin_timeout(catalog["chrome"], saved) == 77


@pytest.mark.parametrize("enabled", [True, False])
def test_standalone_plugin_switch_respects_environment_in_both_directions(tmp_path: Path, enabled: bool) -> None:
    # A saved False is a preference just like a saved True. It must not be
    # mistaken for an access restriction imposed on an ArchiveBox snapshot.
    saved = {"WGET_ENABLED": not enabled}
    (Path(os.environ["CONFIG_DIR"]) / "config.env").write_text(f"WGET_ENABLED={not enabled}\n")
    # Exercise the alias alone. The canonical CI switch would take priority.
    plugin = PluginCatalog.discover()["wget"]
    os.environ.pop(plugin.enabled_key, None)
    os.environ["SAVE_WGET"] = str(enabled).lower()
    assert get_explicit_user_env()["WGET_ENABLED"] is enabled
    config = RuntimeConfig(user=GlobalConfig(**saved), derived={})
    runtime = asyncio.run(get_plugin_env(None, plugin=plugin, run_output_dir=tmp_path, config=config))
    assert runtime["WGET_ENABLED"] is enabled
    assert runtime.to_env()["WGET_ENABLED"] == str(enabled)


def test_archivebox_exclusion_survives_an_environment_alias(tmp_path: Path) -> None:
    # The host resolves the settings and then disables public submission for
    # a private snapshot. Reapplying the default would bypass that decision.
    os.environ.update(SAVE_ARCHIVEDOTORG="true", PERMISSIONS="public")
    plugin = PluginCatalog.discover(runtime="archivebox")["archivedotorg"]
    user = GlobalConfig(ABX_RUNTIME="archivebox", PERMISSIONS="private", ARCHIVEDOTORG_ENABLED=False)
    config = RuntimeConfig(user=user, derived={})
    runtime = asyncio.run(get_plugin_env(None, plugin=plugin, run_output_dir=tmp_path, config=config))
    assert runtime["ARCHIVEDOTORG_ENABLED"] is False
    assert runtime.to_env()["ARCHIVEDOTORG_ENABLED"] == "False"


def test_install_respects_environment_alias_for_disabled_plugin(tmp_path: Path) -> None:
    # A disabled capture must not install its binary just because the saved
    # configuration used the canonical spelling and the shell used an alias.
    selected = PluginCatalog.discover().select(["wget"])
    os.environ.pop(selected["wget"].enabled_key, None)
    os.environ["SAVE_WGET"] = "false"
    bus = create_bus(total_timeout=60.0, name=f"test_config_disabled_install_{tmp_path.name}")

    async def run() -> None:
        await install_plugins(selected, config={"WGET_ENABLED": True}, output_dir=tmp_path, bus=bus)
        requests = await bus.filter(BinaryRequestEvent, past=True, future=False)
        assert not [event for event in requests if event.extra_context.get("plugin_name") == "wget"]

    asyncio.run(run())


def test_user_agent_defaults_to_runtime_browser_identity(tmp_path: Path) -> None:
    assert GlobalConfig().USER_AGENT == ""
    assert assemble_env(run_output_dir=tmp_path)["USER_AGENT"] == ""
    assert (
        assemble_env(overrides={"USER_AGENT": "Explicit capture identity"}, run_output_dir=tmp_path)["USER_AGENT"]
        == "Explicit capture identity"
    )


def test_chrome_hook_receives_other_plugins_enabled_flags(tmp_path: Path) -> None:
    catalog = PluginCatalog.discover()
    runtime = asyncio.run(
        get_plugin_env(
            None,
            plugin=catalog["chrome"],
            run_output_dir=tmp_path,
            config=RuntimeConfig(user=GlobalConfig(UBLOCK_ENABLED=False, SINGLEFILE_ENABLED=True), derived={}),
        ),
    )
    env = runtime.to_env()
    assert env["UBLOCK_ENABLED"] == "False"
    assert env["SINGLEFILE_ENABLED"] == "True"


def test_plugin_env_prioritizes_current_runtime_when_already_on_path(tmp_path: Path) -> None:
    scripts_dir = sysconfig.get_path("scripts")
    inherited_path = os.pathsep.join(["/usr/bin", scripts_dir, "/bin"])
    result = subprocess.run(
        [sys.executable, "-c", "from abx_dl.models import PluginEnv; import json; print(json.dumps(PluginEnv().to_env()['PATH']))"],
        env={**os.environ, "PATH": inherited_path},
        capture_output=True,
        text=True,
        check=True,
    )
    assert json.loads(result.stdout).split(os.pathsep) == [scripts_dir, "/usr/bin", "/bin"]


@pytest.mark.parametrize("_fixture_case", range(2))
def test_isolated_config_shares_managed_binaries_but_isolates_mutable_state(
    _fixture_case: int,
    tmp_path: Path,
    tmp_path_factory: pytest.TempPathFactory,
) -> None:
    session_lib_dir = Path(os.environ["_ABX_DL_TEST_ABXPKG_LIB_DIR"])
    home = Path(os.environ["HOME"])
    config_dir = Path(os.environ["CONFIG_DIR"])

    assert Path(os.environ["ABXPKG_LIB_DIR"]) == session_lib_dir
    # Both xdist workers must see the browser installed by the CI preflight.
    if os.environ.get("GITHUB_ACTIONS") and session_lib_dir.is_relative_to(_RUNNER_LIB):
        assert session_lib_dir == _RUNNER_LIB / os.environ["GITHUB_REPOSITORY"] / os.environ["RUNNER_NAME"]
    assert not session_lib_dir.is_relative_to(home)
    assert not session_lib_dir.is_relative_to(tmp_path)
    assert home.parent == tmp_path.parent == tmp_path_factory.getbasetemp()
    assert home != tmp_path
    assert Path(os.environ["XDG_CONFIG_HOME"]) == home / ".config"
    assert config_dir == user_config_path("abx")
    assert config_dir.is_relative_to(home)
    assert Path(os.environ["PERSONAS_DIR"]) == config_dir / "personas"
    assert Path(os.environ["DATA_DIR"]) == tmp_path / "data"
    assert Path(os.environ["TMP_DIR"]) == tmp_path / "tmp"

    # The two runs must each get a fresh HOME, even on the same pytest worker.
    marker = home / "fixture-state"
    assert not marker.exists()
    marker.touch()


def test_plugin_env_sets_run_dirs_without_projecting_binary_paths(tmp_path: Path) -> None:
    for key in (
        "CRAWL_DIR",
        "SNAP_DIR",
        "ABXPKG_LIB_DIR",
        "PNPM_HOME",
        "PNPM_BIN_DIR",
        "NPM_HOME",
        "NODE_MODULES_DIR",
        "NODE_PATH",
        "NPM_BIN_DIR",
        "PIP_HOME",
        "PIP_BIN_DIR",
        "VIRTUAL_ENV",
    ):
        os.environ.pop(key, None)

    env = assemble_env(run_output_dir=tmp_path)
    expected_config_dir = user_config_path("abx")
    expected_lib_dir = expected_config_dir / "lib"

    assert Path(env["CONFIG_DIR"]) == expected_config_dir
    assert env["CRAWL_DIR"] == str(tmp_path)
    assert env["SNAP_DIR"] == str(tmp_path)
    assert Path(env["ABXPKG_LIB_DIR"]) == expected_lib_dir
    assert "NODE_MODULES_DIR" not in env
    assert "NODE_PATH" not in env
    assert "PIP_BIN_DIR" not in env
    assert "PNPM_BIN_DIR" not in env
    assert "NPM_BIN_DIR" not in env
    assert "PUPPETEER_CACHE_DIR" not in env
    assert "VIRTUAL_ENV" not in env
    expected_path = [entry for entry in os.environ["PATH"].split(os.pathsep) if entry]
    scripts_dir = sysconfig.get_path("scripts")
    expected_path = [scripts_dir, *(entry for entry in expected_path if entry != scripts_dir)]
    assert env["PATH"].split(os.pathsep) == expected_path


def test_plugin_timeout_defaults_only_yield_to_explicit_global_timeout(tmp_path: Path) -> None:
    plugin = PluginCatalog.discover()["claudecodecleanup"]
    default_user = GlobalConfig.__pydantic_validator__.validate_python({})
    override_user = GlobalConfig.__pydantic_validator__.validate_python({"TIMEOUT": 90})

    default_env = asyncio.run(
        get_plugin_env(
            None,
            plugin=plugin,
            run_output_dir=tmp_path,
            config=RuntimeConfig(user=default_user, derived={}),
        ),
    )
    override_env = asyncio.run(
        get_plugin_env(
            None,
            plugin=plugin,
            run_output_dir=tmp_path,
            config=RuntimeConfig(user=override_user, derived={}),
        ),
    )

    assert default_env.TIMEOUT == 60
    assert default_env["CLAUDECODE_TIMEOUT"] == 120
    assert default_env["CLAUDECODECLEANUP_TIMEOUT"] == 180
    assert override_env.TIMEOUT == 90
    assert override_env["CLAUDECODE_TIMEOUT"] == 90
    assert override_env["CLAUDECODECLEANUP_TIMEOUT"] == 90


def test_plugin_timeout_defaults_without_event_bus(tmp_path: Path) -> None:
    plugin = PluginCatalog.discover()["claudecodecleanup"]

    env = asyncio.run(
        get_plugin_env(
            None,
            plugin=plugin,
            run_output_dir=tmp_path,
        ),
    )

    assert env.TIMEOUT == 60
    assert env["CLAUDECODE_TIMEOUT"] == 120
    assert env["CLAUDECODECLEANUP_TIMEOUT"] == 180


def test_machine_event_config_rebuild_applies_events_oldest_to_newest(tmp_path: Path) -> None:
    bus = create_bus(total_timeout=10.0, name=f"test_config_machine_event_order_{tmp_path.name}")

    async def run() -> RuntimeConfig:
        await bus.emit(
            MachineEvent(config={"FAVICON_PROVIDER": "first", "ABXPKG_LIB_DIR": str(tmp_path / "lib-a")}, config_type="user"),
        ).now()
        await bus.emit(MachineEvent(config={"FAVICON_PROVIDER": "second"}, config_type="user")).now()
        await bus.emit(MachineEvent(config={"ABXPKG_LIB_DIR": str(tmp_path / "lib-b")}, config_type="derived")).now()
        await bus.emit(MachineEvent(config={"ABXPKG_LIB_DIR": str(tmp_path / "lib-c")}, config_type="derived")).now()
        return await get_config(bus)

    try:
        runtime_config = asyncio.run(run())
    finally:
        asyncio.run(bus.wait_until_idle())

    assert runtime_config.user["FAVICON_PROVIDER"] == "second"
    assert runtime_config.derived["ABXPKG_LIB_DIR"] == str(tmp_path / "lib-c")


def test_plugin_env_exports_abxpkg_runtime_after_real_install_phase(tmp_path: Path) -> None:
    os.environ.pop("VIRTUAL_ENV", None)
    run_output_dir = tmp_path / "run"
    current_output_dir = tmp_path / "current-run"
    plugins = PluginCatalog.discover()
    bus = create_bus(total_timeout=300.0, name=f"test_config_shared_runtime_{tmp_path.name}")

    async def run() -> tuple[dict[str, str], dict[str, str], dict[str, str]]:
        selected = plugins.select(["ytdlp"])
        install_config = {
            **get_explicit_user_env(),
            "EXTRA_CONTEXT": json.dumps({"snapshot_id": "install-snapshot"}),
            "SNAP_DIR": str(run_output_dir),
        }
        await install_plugins(
            selected,
            config=install_config,
            output_dir=run_output_dir,
            bus=bus,
        )
        current_config = RuntimeConfig(
            user=GlobalConfig(
                **{
                    **install_config,
                    "EXTRA_CONTEXT": json.dumps({"snapshot_id": "current-snapshot"}),
                    "SNAP_DIR": str(current_output_dir),
                },
            ),
            derived={},
        )
        base_env = (
            await get_plugin_env(
                bus,
                plugin=plugins["ytdlp"],
                run_output_dir=current_output_dir,
                config=current_config,
            )
        ).to_env()
        process_env = await build_plugin_process_env(
            bus,
            catalog=plugins,
            plugin=plugins["ytdlp"],
            runtime_env=base_env,
        )
        binary_events = await bus.filter(
            BinaryEvent,
            past=True,
            where=lambda event: event.name == "yt-dlp",
        )
        assert binary_events
        return base_env, process_env, binary_events[-1].env

    try:
        base_env, process_env, binary_env = asyncio.run(run())
    finally:
        asyncio.run(bus.wait_until_idle())

    ytdlp_binary = shutil.which(process_env["YTDLP_BINARY"], path=process_env["PATH"])
    assert "VIRTUAL_ENV" not in base_env
    assert "VIRTUAL_ENV" not in process_env
    assert ytdlp_binary
    ytdlp_path = Path(ytdlp_binary)
    assert ytdlp_path.is_file()
    assert binary_env.get("PATH")
    assert str(ytdlp_path.parent) in process_env["PATH"].split(os.pathsep)
    assert json.loads(process_env["EXTRA_CONTEXT"])["snapshot_id"] == "current-snapshot"
    assert process_env["SNAP_DIR"] == str(current_output_dir)


def test_plugin_env_keeps_chrome_sandbox_enabled_by_default(tmp_path: Path) -> None:
    # Exercise the host default independently of the CI container policy.
    os.environ.pop("CHROME_SANDBOX", None)
    os.environ.pop("IN_DOCKER", None)
    env = assemble_env(run_output_dir=tmp_path)

    assert env["CHROME_SANDBOX"] == "true"


def test_chrome_sandbox_config_sources(tmp_path: Path) -> None:
    os.environ.pop("CHROME_SANDBOX", None)
    os.environ["IN_DOCKER"] = "on"
    defaults = GlobalConfig()
    assert defaults["CHROME_SANDBOX"] == "false"
    assert "CHROME_SANDBOX" not in defaults.model_fields_set
    (Path(os.environ["CONFIG_DIR"]) / "config.env").write_text("CHROME_SANDBOX=true\n")
    assert assemble_env(run_output_dir=tmp_path)["CHROME_SANDBOX"] == "true"
    os.environ["CHROME_SANDBOX"] = "false"
    assert assemble_env(run_output_dir=tmp_path)["CHROME_SANDBOX"] == "false"
    assert assemble_env(overrides={"CHROME_SANDBOX": True}, run_output_dir=tmp_path)["CHROME_SANDBOX"] == "true"


def test_chrome_sandbox_in_docker(tmp_path: Path) -> None:
    env = {**os.environ, "IN_DOCKER": "true", "CONFIG_DIR": str(tmp_path)}
    env.pop("CHROME_SANDBOX", None)
    result = subprocess.run(
        [
            sys.executable,
            "-c",
            "from abx_dl.config import GlobalConfig; print(GlobalConfig().CHROME_SANDBOX, GlobalConfig(CHROME_SANDBOX=True).CHROME_SANDBOX)",
        ],
        env=env,
        check=True,
        capture_output=True,
        text=True,
    )
    assert result.stdout.strip() == "false true"


def test_plugin_env_strips_uv_recursion_depth_from_env_and_overrides(tmp_path: Path) -> None:
    os.environ["UV_RUN_RECURSION_DEPTH"] = "1"
    try:
        env = assemble_env(overrides={"UV_RUN_RECURSION_DEPTH": True}, run_output_dir=tmp_path)
    finally:
        os.environ.pop("UV_RUN_RECURSION_DEPTH")

    assert "UV_RUN_RECURSION_DEPTH" not in env


def test_plugin_env_run_output_dir_overrides_default_shared_snap_dirs(tmp_path: Path) -> None:
    env = assemble_env(
        overrides={
            "DATA_DIR": str(tmp_path / "data"),
            "CRAWL_DIR": str(tmp_path / "data"),
            "SNAP_DIR": str(tmp_path / "data"),
        },
        run_output_dir=tmp_path / "run",
    )

    assert env["CRAWL_DIR"] == str(tmp_path / "run")
    assert env["SNAP_DIR"] == str(tmp_path / "run")


def test_plugin_env_preserves_explicit_shared_snap_dir_override(tmp_path: Path) -> None:
    explicit_snap_dir = tmp_path / "explicit-snap"
    env = assemble_env(
        overrides={
            "DATA_DIR": str(tmp_path / "data"),
            "CRAWL_DIR": str(explicit_snap_dir),
            "SNAP_DIR": str(explicit_snap_dir),
        },
        run_output_dir=tmp_path / "run",
    )

    assert env["CRAWL_DIR"] == str(explicit_snap_dir)
    assert env["SNAP_DIR"] == str(explicit_snap_dir)


def test_plugin_env_preserves_user_runtime_dirs_when_derived_config_has_defaults(
    tmp_path: Path,
) -> None:
    for key in (
        "ABXPKG_LIB_DIR",
        "PNPM_HOME",
        "PNPM_BIN_DIR",
        "NPM_HOME",
        "NODE_MODULES_DIR",
        "NODE_PATH",
        "NPM_BIN_DIR",
        "PUPPETEER_CACHE_DIR",
    ):
        os.environ.pop(key, None)

    plugins = PluginCatalog.discover()
    bus = create_bus(total_timeout=60.0, name=f"test_config_derived_runtime_dirs_{tmp_path.name}")
    data_dir = tmp_path / "data"
    crawl_dir = tmp_path / "crawl"
    snap_dir = tmp_path / "snap"
    lib_dir = tmp_path / "data" / "lib" / "runtime"
    run_dir = tmp_path / "run"

    async def emit_runtime_config() -> None:
        await bus.emit(
            MachineEvent(
                config={
                    "DATA_DIR": str(data_dir),
                    "CRAWL_DIR": str(crawl_dir),
                    "SNAP_DIR": str(snap_dir),
                    "ABXPKG_LIB_DIR": str(lib_dir),
                },
                config_type="user",
            ),
        ).now()
        await bus.emit(MachineEvent(config={}, config_type="derived")).now()

    try:
        asyncio.run(emit_runtime_config())
        env = asyncio.run(
            get_plugin_env(
                bus,
                plugin=plugins["chrome"],
                run_output_dir=run_dir,
            ),
        ).to_env()
    finally:
        asyncio.run(bus.wait_until_idle())

    assert env["DATA_DIR"] == str(data_dir)
    assert env["CRAWL_DIR"] == str(crawl_dir)
    assert env["SNAP_DIR"] == str(snap_dir)
    assert env["ABXPKG_LIB_DIR"] == str(lib_dir)
    assert "PNPM_HOME" not in env
    assert "NPM_HOME" not in env
    assert env["NODE_MODULES_DIR"] == ""
    assert env["NODE_PATH"] == ""
    assert "PUPPETEER_CACHE_DIR" not in env


def test_plugin_env_ignores_direct_chrome_profile_env(
    tmp_path: Path,
) -> None:
    configured_profile = str(tmp_path / "stale" / "chrome_profile")

    plugins = PluginCatalog.discover()
    bus = create_bus(total_timeout=60.0, name=f"test_config_archivebox_runtime_{tmp_path.name}")

    async def emit_runtime_config() -> None:
        await bus.emit(
            MachineEvent(
                config={
                    "ABX_RUNTIME": "archivebox",
                    "DATA_DIR": str(tmp_path / "data"),
                    "CHROME_USER_DATA_DIR": configured_profile,
                },
                config_type="user",
            ),
        ).now()

    try:
        asyncio.run(emit_runtime_config())
        env = asyncio.run(
            get_plugin_env(
                bus,
                plugin=plugins["chrome"],
                run_output_dir=tmp_path / "crawl",
            ),
        ).to_env()
    finally:
        asyncio.run(bus.wait_until_idle())

    assert "CHROME_USER_DATA_DIR" not in env
    assert Path(env["PERSONAS_DIR"]).is_relative_to(Path(env["TMP_DIR"]))
    assert not Path(env["PERSONAS_DIR"]).is_relative_to(tmp_path / "crawl")
    assert env["ACTIVE_PERSONA"] == "Default"


def test_plugin_env_preserves_explicit_personas_dir(tmp_path: Path) -> None:
    explicit_personas_dir = tmp_path / "personas"

    env = assemble_env(
        overrides={"PERSONAS_DIR": str(explicit_personas_dir)},
        run_output_dir=tmp_path / "crawl",
    )

    assert env["PERSONAS_DIR"] == str(explicit_personas_dir)


def test_plugin_env_omits_none_runtime_overrides(tmp_path: Path) -> None:
    env = assemble_env(
        overrides={
            "SNAPSHOT_DEPTH": None,
            "PARENT_SNAPSHOT_ID": None,
        },
        run_output_dir=tmp_path,
    )

    assert "SNAPSHOT_DEPTH" not in env
    assert "PARENT_SNAPSHOT_ID" not in env


def test_plugin_env_accepts_structured_extra_context_from_machine_events(tmp_path: Path) -> None:
    plugins = PluginCatalog.discover()
    bus = create_bus(total_timeout=60.0, name=f"test_config_extra_context_{tmp_path.name}")

    async def emit_runtime_config() -> None:
        await bus.emit(MachineEvent(config=get_initial_env(), config_type="user")).now()
        await bus.emit(
            MachineEvent(
                config={"EXTRA_CONTEXT": {"snapshot_id": "test-snapshot", "snapshot_depth": 0}},
                config_type="user",
            ),
        ).now()

    try:
        asyncio.run(emit_runtime_config())
        env = asyncio.run(
            get_plugin_env(
                bus,
                plugin=plugins["favicon"],
                run_output_dir=tmp_path,
                extra_context={"plugin": "favicon", "hook_name": "on_Snapshot__37_favicon.finite.bg"},
            ),
        ).to_env()
    finally:
        asyncio.run(bus.wait_until_idle())

    extra_context = json.loads(env["EXTRA_CONTEXT"])
    assert extra_context["snapshot_id"] == "test-snapshot"
    assert extra_context["snapshot_depth"] == 0
    assert extra_context["plugin"] == "favicon"
