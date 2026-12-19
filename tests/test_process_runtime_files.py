import asyncio
import json
import os
from pathlib import Path

import pytest

from abx_dl.catalog import PluginCatalog
from abx_dl.events import PROCESS_EXIT_SKIPPED, ProcessStartedEvent
from abx_dl.execution import execute_hook
from abx_dl.orchestrator import create_bus


def test_missing_plugin_directory_does_not_lose_process_completion(tmp_path: Path):
    hook = PluginCatalog.discover()["parse_txt_urls"].filter_hooks("Snapshot")[0]
    output = tmp_path / "archive" / hook.plugin_name
    bus = create_bus(total_timeout=30, name=f"missing_directory_{tmp_path.name}")
    started = []

    async def remove_directory(event: ProcessStartedEvent):
        # An object-store mount can forget an empty prefix between spawn and exit.
        output.rmdir()
        started.append(event)

    bus.on(ProcessStartedEvent, remove_directory)
    completed = asyncio.run(
        execute_hook(
            hook,
            output_dir=output,
            env={**os.environ, "TMP_DIR": str(tmp_path / "tmp"), "SNAP_DIR": str(output.parent)},
            arguments={"url": (tmp_path / "missing.txt").as_uri()},
            bus=bus,
        ),
    )
    assert len(started) == 1
    assert completed.pid == started[0].pid
    assert completed.exit_code != 0
    assert completed.status == "failed"
    assert (output / started[0].stdout_file.name).read_text() == completed.stdout
    assert (output / started[0].stderr_file.name).read_text() == completed.stderr


@pytest.mark.parametrize("missing_input", [False, True])
def test_hook_control_files_use_local_tmp_and_preserve_failed_logs(tmp_path: Path, missing_input: bool):
    hook = PluginCatalog.discover()["parse_txt_urls"].filter_hooks("Snapshot")[0]
    source = tmp_path / "input.txt"
    if not missing_input:
        source.write_text("https://archivebox.io/tests/\n")
    output = tmp_path / "archive" / hook.plugin_name
    runtime = tmp_path / "local-tmp"
    started = []
    observations = []
    bus = create_bus(total_timeout=30, name=f"local_process_files_{tmp_path.name}")

    async def observe_start(event: ProcessStartedEvent):
        started.append(event)
        observations.append((event.pid_file.read_text().strip(), list(output.glob("*.log")), list(output.glob("*.pid"))))

    bus.on(ProcessStartedEvent, observe_start)
    completed = asyncio.run(
        execute_hook(
            hook,
            output_dir=output,
            env={**os.environ, "TMP_DIR": str(runtime), "SNAP_DIR": str(output.parent)},
            arguments={"url": source.as_uri()},
            bus=bus,
        ),
    )
    assert len(started) == 1
    event = started[0]
    assert observations == [(str(event.pid), [], [])]
    assert all(path.parent == runtime / "process" for path in (event.stdout_file, event.stderr_file, event.pid_file))
    assert not event.pid_file.exists()
    assert not event.stdout_file.exists()
    assert not event.stderr_file.exists()
    assert not list((runtime / "process").iterdir())
    records = [json.loads(line) for line in completed.stdout.splitlines() if line.startswith("{")]
    result = next(record for record in records if record.get("type") == "ArchiveResult")
    if missing_input:
        assert completed.exit_code != 0
        assert result["status"] == "failed"
        assert (output / event.stdout_file.name).read_text() == completed.stdout
        assert (output / event.stderr_file.name).read_text() == completed.stderr
    else:
        assert completed.exit_code == 0, completed.stderr
        assert result["status"] == "succeeded"
        urls = [json.loads(line)["url"] for line in (output / "urls.jsonl").read_text().splitlines()]
        assert urls == ["https://archivebox.io/tests/"]
        assert not list(output.glob("*.log"))


def test_silent_skip_does_not_keep_process_logs(tmp_path: Path):
    # Exercise a silent skip without pulling Node or browser dependencies into the test.
    plugin_dir = tmp_path / "plugins" / "silent_skip"
    (plugin_dir / "hooks").mkdir(parents=True)
    script = plugin_dir / "hooks/on_Snapshot__10_silent_skip.sh"
    script.write_text(f"#!/bin/sh\nexit {PROCESS_EXIT_SKIPPED}\n")
    script.chmod(0o755)
    hook = PluginCatalog.discover(plugins_dir=plugin_dir.parent)["silent_skip"].filter_hooks("Snapshot")[0]
    output = tmp_path / "archive" / hook.plugin_name
    runtime = tmp_path / "local-tmp"
    completed = asyncio.run(
        execute_hook(
            hook,
            output_dir=output,
            env={**os.environ, "TMP_DIR": str(runtime), "SNAP_DIR": str(output.parent)},
        ),
    )
    assert completed.exit_code == PROCESS_EXIT_SKIPPED, completed.stderr
    assert completed.stdout == completed.stderr == ""
    assert not list(output.iterdir())
    assert not list((runtime / "process").iterdir())
