"""Exercise the installed ripgrep CLI and its real child-process lifecycle."""

import shutil
import signal
import subprocess
import sys
import threading
import time
from pathlib import Path
from uuid import uuid4

import psutil
import pytest

from abx_dl.execution import iter_plugin_command
from abx_dl.models import PluginCommand


def test_manifest_command_does_not_import_capture_services(tmp_path):
    rg = shutil.which("rg")
    assert rg, "Install the real ripgrep binary before running this test"
    source = tmp_path / "search.txt"
    source.write_text("archivebox command import check\n")
    result = subprocess.run(
        [
            sys.executable,
            "-c",
            "import sys; from pathlib import Path; "
            "from abx_dl.execution import iter_plugin_command; "
            "from abx_dl.models import PluginCommand, PluginEnv; "
            "assert PluginEnv(TIMEOUT=30).to_env()['TIMEOUT'] == '30'; "
            "command = PluginCommand(name='search', plugin_name='ripgrep', path=Path(sys.argv[1]), args=['--no-heading', 'archivebox', sys.argv[2]]); "
            "assert list(iter_plugin_command(command)) == ['archivebox command import check']; "
            "assert not {'abx_dl.events', 'abx_dl.orchestrator', 'abxbus.event_bus'} & sys.modules.keys()",
            rg,
            str(source),
        ],
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert result.returncode == 0, result.stdout + result.stderr


@pytest.mark.parametrize("finish, timeout", [("close", 2), ("cancel", 2), ("timeout", 2), ("close", None), ("cancel", None)])
@pytest.mark.parametrize("termination_grace", [0, 0.2])
def test_search_streams_and_reaps_ripgrep(tmp_path, finish, timeout, termination_grace):
    rg = shutil.which("rg")
    assert rg, "Install the real ripgrep binary before running this test"
    snapshot_id = str(uuid4())
    root = tmp_path / "snapshots" / snapshot_id
    root.mkdir(parents=True)
    query = "needle" + uuid4().hex
    (root / "a.txt").write_text(query + "\n")
    # A sparse real archive file keeps the search busy without allocating RAM or
    # writing gigabytes. --no-mmap makes cancellation independent of page faults.
    with (root / "z.txt").open("wb") as large:
        large.truncate(8 * 1024**3)
        for offset in range(0, 8 * 1024**3, 1024**2):
            large.seek(offset)
            large.write(b"\n")
    # Exercise a real process tree without depending on an ArchiveBox search
    # provider. xargs owns the rg process that searches the two real files.
    xargs = shutil.which("xargs")
    assert xargs, "Install xargs to exercise cancellation of a process tree"
    command = PluginCommand(
        name="search",
        plugin_name="test",
        path=Path(xargs),
        args=[rg, "--line-buffered", "--no-mmap", "--text", "--files-with-matches", "-e", query],
    )
    stop = threading.Event()
    iterator = iter_plugin_command(
        command,
        stdin=[f'"{root / "a.txt"}" "{root / "z.txt"}"'],
        timeout=timeout,
        stop_event=stop if finish == "cancel" else None,
        termination_grace=termination_grace,
    )
    children = []
    try:
        assert next(iterator) == str(root / "a.txt")
        children = [child for child in psutil.Process().children(recursive=True) if query in " ".join(child.cmdline())]
        assert len(children) == 2, "Expected xargs and its rg child"
        # Suspend the real engine to make a silent, still-running search deterministic.
        # The executor must cancel/timeout it, including while no stdout arrives.
        for child in children:
            if Path(child.exe()).name == Path(rg).name:
                child.send_signal(signal.SIGSTOP)
        started = time.monotonic()
        if finish == "close":
            iterator.close()
        elif finish == "cancel":
            timer = threading.Timer(0.1, stop.set)
            timer.start()
            try:
                assert list(iterator) == []
            finally:
                timer.cancel()
        else:
            with pytest.raises(subprocess.TimeoutExpired) as error:
                list(iterator)
            assert str(command.path) in error.value.cmd
            assert error.value.stderr is not None
        assert time.monotonic() - started < 3
        _, alive = psutil.wait_procs(children, timeout=2)
        assert not alive, [(p.pid, p.status()) for p in alive]
    finally:
        iterator.close()
        # Preserve test isolation even on the old broken executor's red run.
        for child in psutil.Process().children(recursive=True):
            try:
                if query in " ".join(child.cmdline()):
                    child.kill()
            except psutil.NoSuchProcess:
                pass


def test_python_hooks_inherit_extra_site_packages_from_the_launcher(tmp_path: Path) -> None:
    import abx_plugins

    # Reproduce the split installation with the actual installed package.
    # The child runs without site initialization so an ambient install cannot
    # accidentally satisfy its import.
    packages = tmp_path / "site-packages"
    packages.mkdir()
    (packages / "abx_plugins").symlink_to(Path(abx_plugins.__file__).parent, target_is_directory=True)
    result = subprocess.run(
        [
            sys.executable,
            "-c",
            """
import os, site, subprocess, sys
from abx_dl.execution import plugin_process_env

site.addsitedir(sys.argv[1])
env = {"PYTHONPATH": sys.argv[2]}
child = plugin_process_env(sys.argv[3], env)
assert child["PYTHONPATH"].split(os.pathsep)[:2] == [sys.argv[2], sys.argv[1]]
assert plugin_process_env("node", env) == {"PYTHONPATH": sys.argv[2]}
subprocess.run([sys.executable, "-S", "-c", "import abx_plugins; print(abx_plugins.get_plugins_dir())"], env=child, check=True)
""",
            str(packages),
            str(tmp_path / "lib"),
            str(Path(abx_plugins.__file__)),
        ],
        check=True,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert Path(result.stdout.strip()) == abx_plugins.get_plugins_dir()
