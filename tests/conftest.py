"""Fixtures for test isolation — prevent config/derived file pollution across tests."""

import hashlib
import importlib
import os
import subprocess
import sys
from pathlib import Path

import pytest
from abx_plugins import get_plugins_dir
from abxpkg.config import load_dotenv_values
from platformdirs import user_config_path

# Keys that test hooks may mirror into runtime envs.
# Clean these from os.environ before each test so a previous test's side effects
# don't leak into subprocess env dicts built by PluginEnv.to_env().
_TEST_CONFIG_KEYS = frozenset(
    {
        "CONFIG_DIR",
        "CRAWL_DIR",
        "DATA_DIR",
        "DEMO_BINARY",
        "DEMO_TOOL_BINARY",
        "DEMO_FLAG",
        "HOOK_ORDER",
        "JAVA_VERSION_CONSTRAINT",
        "ABXPKG_LIB_DIR",
        "NPM_BIN_DIR",
        "NPM_HOME",
        "NODE_MODULES_DIR",
        "NODE_PATH",
        "PERSONAS_DIR",
        "PIP_BIN_DIR",
        "PIP_HOME",
        "PNPM_BIN_DIR",
        "PNPM_HOME",
        "PUPPETEER_CACHE_DIR",
        "SNAP_DIR",
        "TMP_DIR",
        "XDG_CACHE_HOME",
        "XDG_CONFIG_HOME",
        "_ABX_DL_TEST_ABXPKG_LIB_DIR",
    },
)


def _install_test_proxy_ca(home_dir: Path) -> None:
    ca_cert = os.environ.get("ARCHIVEBOX_PROXY_CA_CERT")
    if sys.platform != "linux" or not ca_cert:
        return

    # Hooks keep the isolated HOME. Import only the CI proxy's public root,
    # not the runner's NSS database. The legacy path also works in new Chrome.
    nss_dir = home_dir / ".pki" / "nssdb"
    nss_dir.mkdir(parents=True, mode=0o700)
    database = f"sql:{nss_dir}"
    subprocess.run(["certutil", "-N", "--empty-password", "-d", database], check=True)
    subprocess.run(["certutil", "-A", "-d", database, "-n", "ArchiveBox CI proxy CA", "-t", "C,,", "-i", ca_cert], check=True)


@pytest.fixture(autouse=True)
def isolated_config(tmp_path: Path, tmp_path_factory: pytest.TempPathFactory):
    """Isolate mutable state while sharing one managed binary root per test session."""
    original_cwd = Path.cwd()
    original_env = os.environ.copy()
    provided_abxpkg_lib_dir = original_env.get("ABXPKG_LIB_DIR")
    # Some tests scan all of tmp_path as capture output; keep the browser
    # trust database and other HOME state outside that tree.
    home_dir = tmp_path_factory.mktemp("abx-home")
    _install_test_proxy_ca(home_dir)
    # Remove any env vars leaked from prior tests before setting the isolated values.
    for key in _TEST_CONFIG_KEYS:
        os.environ.pop(key, None)
    for key in list(os.environ):
        if key.endswith("_BINARY"):
            os.environ.pop(key, None)

    os.environ["HOME"] = str(home_dir)
    os.environ["XDG_CONFIG_HOME"] = str(home_dir / ".config")
    config_dir = user_config_path("abx")
    data_dir = tmp_path / "data"
    personas_dir = config_dir / "personas"
    tmp_dir = tmp_path / "tmp"
    config_dir.mkdir(parents=True, exist_ok=True)
    data_dir.mkdir(parents=True, exist_ok=True)
    personas_dir.mkdir(parents=True, exist_ok=True)
    tmp_dir.mkdir(parents=True, exist_ok=True)
    lib_dir = Path(provided_abxpkg_lib_dir) if provided_abxpkg_lib_dir else tmp_path_factory.getbasetemp() / "abxpkg-lib"
    # The persistent CI library already contains the preflight installs.
    # abxpkg locks installs across processes. Keep cold installs per worker.
    persistent = lib_dir.is_relative_to(Path(original_env["HOME"]) / ".cache" / "abxpkg") if "HOME" in original_env else False
    if (worker := os.environ.get("PYTEST_XDIST_WORKER")) and not persistent:
        lib_dir /= worker
    lib_dir.mkdir(parents=True, exist_ok=True)

    os.chdir(tmp_path)
    os.environ["CONFIG_DIR"] = str(config_dir)
    os.environ["DATA_DIR"] = str(data_dir)
    os.environ["ABXPKG_LIB_DIR"] = str(lib_dir)
    os.environ["_ABX_DL_TEST_ABXPKG_LIB_DIR"] = str(lib_dir)
    os.environ["PERSONAS_DIR"] = str(personas_dir)
    os.environ["TMP_DIR"] = str(tmp_dir)
    # Capture and installation tests need real hooks even when a fresh
    # install leaves them off. The fixture restores the caller's environment.
    os.environ.update(load_dotenv_values(get_plugins_dir().parent / "ci.env"))

    import abx_dl.config as config_mod
    import abx_dl.dependencies as dependencies_mod

    importlib.reload(config_mod)
    importlib.reload(dependencies_mod)

    try:
        yield
    finally:
        os.chdir(original_cwd)
        os.environ.clear()
        os.environ.update(original_env)
        importlib.reload(config_mod)
        importlib.reload(dependencies_mod)


@pytest.fixture
def chrome_pid_file():
    """Locate the owning browser for either the locked or updated Chrome plugin."""

    def locate(output_dir: Path) -> Path:
        session = (output_dir / "chrome").resolve()
        key = hashlib.sha256(str(session).encode()).hexdigest()
        runtime = Path(os.environ["TMP_DIR"]) / f"abx-chrome-{os.getuid()}" / key
        # During the dependency bump, exactly one location may own the PID.
        (marker,) = (path for path in (runtime / "chrome.pid", session / "chrome.pid") if path.is_file())
        return marker

    return locate
