"""Loss of an owned shared browser must not consume the rest of a crawl queue."""

import asyncio
import json
from pathlib import Path

import psutil
import pytest
from abxpkg.binary_service import BinaryService
from pytest_httpserver import HTTPServer

from abx_dl.catalog import PluginCatalog
from abx_dl.config import GlobalConfig, RuntimeConfig, get_explicit_user_env
from abx_dl.events import (
    ArchiveResultEvent,
    CrawlCompletedEvent,
    CrawlEvent,
    CrawlSetupEvent,
    CrawlStartEvent,
    InstallEvent,
    MachineEvent,
    ProcessCompletedEvent,
    ProcessKillEvent,
    ProcessStartedEvent,
    SnapshotCompletedEvent,
    SnapshotEvent,
)
from abx_dl.models import Snapshot
from abx_dl.orchestrator import create_bus, get_install_plugins
from abx_dl.services.archive_result_service import ArchiveResultService
from abx_dl.services.binary_service import PluginBinariesService, PluginBinaryEnvService
from abx_dl.services.crawl_lifecycle_service import CrawlLifecycleService
from abx_dl.services.crawl_service import CrawlService
from abx_dl.services.process_service import ProcessService
from abx_dl.services.snapshot_service import SnapshotService


@pytest.mark.parametrize(
    "resource_plugin,loss_phase",
    [
        ("chrome", "during_snapshot"),
        ("chrome", "before_admission"),
        ("chrome", "starting_tab"),
        ("chrome_screencast", "during_snapshot"),
    ],
)
def test_required_crawl_browser_loss_stops_new_snapshot_admission(
    chrome_pid_file,
    tmp_path: Path,
    httpserver: HTTPServer,
    resource_plugin: str,
    loss_phase: str,
) -> None:
    for index in range(2):
        httpserver.expect_request(f"/{index}").respond_with_data(
            f"<!doctype html><title>Queued article {index}</title><p>Original article {index}</p>",
            content_type="text/html",
        )
    catalog = PluginCatalog.discover().select(["title", resource_plugin, "hashes"])
    assert "chrome" in catalog["title"].config.required_plugins
    required = resource_plugin == "chrome"
    launch_hook = "on_CrawlSetup__90_chrome_launch.daemon.bg" if required else "on_Snapshot__02_chrome_screencast.daemon.bg"
    if not required:
        assert all(resource_plugin not in plugin.config.required_plugins for plugin in catalog.values())
    output_dir = tmp_path / "crawl"
    root_snapshot = Snapshot(url=httpserver.url_for("/0"))
    config = {
        **get_explicit_user_env(),
        "CRAWL_DIR": str(output_dir),
        "TIMEOUT": 10,
        "CHROME_TIMEOUT": 5,
        "CHROME_HEADLESS": True,
        "CHROME_ISOLATION": "crawl",
    }
    bus = create_bus(total_timeout=120.0, name=f"required_browser_loss_{tmp_path.name}")
    admitted = []
    killed = []

    async def run_snapshots(event: CrawlStartEvent) -> None:
        for index in range(2):
            # Embedders already consult the owner's admission signal. A failed
            # required resource must reach that boundary before another URL.
            if await lifecycle.should_abort():
                break
            snapshot = Snapshot(url=httpserver.url_for(f"/{index}"))
            snapshot_dir = output_dir / str(index)
            service = SnapshotService(
                bus,
                url=snapshot.url,
                snapshot=snapshot,
                output_dir=snapshot_dir,
                catalog=catalog,
                config=RuntimeConfig(user=GlobalConfig(**config), derived={}),
                snapshot_phase_timeout=60.0,
                snapshot_cleanup_phase_timeout=60.0,
            )
            admitted.append(snapshot.id)
            loss = None
            try:
                attempt = event.emit(
                    SnapshotEvent(url=snapshot.url, snapshot_id=snapshot.id, output_dir=str(snapshot_dir), event_timeout=60.0),
                )
                # Browser setup has its own lifecycle and can outlast the navigation
                # observer on a cold runner. Arm it only for the first admitted
                # snapshot, just as we do for a snapshot-scoped browser.
                if index == 0 and loss_phase != "before_admission":
                    loss = asyncio.create_task(lose_owned_browser(attempt))
                await attempt.now()
                await attempt.wait()
                if loss is not None:
                    await loss
                terminal = await bus.find(SnapshotCompletedEvent, child_of=attempt, past=True, future=False)
                assert terminal is not None
                await terminal.wait()
                await terminal.event_results_list()
                if not terminal.error:
                    await attempt.event_results_list()
            finally:
                if loss is not None and not loss.done():
                    loss.cancel()
                    await asyncio.gather(loss, return_exceptions=True)
                service.close()

    lifecycle = CrawlLifecycleService(
        bus,
        url=root_snapshot.url,
        snapshot=root_snapshot,
        output_dir=output_dir,
        crawl_setup_phase_timeout=60.0,
        snapshot_phase_timeout=60.0,
        crawl_cleanup_phase_timeout=60.0,
        run_snapshots=run_snapshots,
    )

    async def lose_owned_browser(attempt: SnapshotEvent | None = None) -> None:
        # A real navigation can start only after the shared browser published
        # readiness. Kill its actual owning daemon/tree, as an RSS guard would;
        # never touch a browser found through a global process-name search.
        if loss_phase != "before_admission":
            assert attempt is not None
            hook = "on_Snapshot__01_chrome_tab.daemon.bg" if loss_phase == "starting_tab" else "on_Snapshot__30_chrome_navigate"
            dependent = await bus.find(
                ProcessStartedEvent,
                child_of=attempt,
                hook_name=hook,
                past=True,
                future=30.0,
            )
            assert dependent is not None and dependent.subprocess.returncode is None
        launch = await bus.find(ProcessStartedEvent, hook_name=launch_hook, past=True, future=False)
        assert launch is not None and launch.pid and launch.subprocess.returncode is None
        owner = psutil.Process(launch.pid)
        browser_pid = int(chrome_pid_file(output_dir).read_text())
        children = owner.children(recursive=True)
        assert (browser_pid in {child.pid for child in children}) == required
        killed.extend([owner, *children])
        owner.kill()
        for child in reversed(children):
            try:
                child.kill()
            except psutil.NoSuchProcess:
                pass
        # SIGKILL delivery is asynchronous. Complete the test's actual process
        # fault before checking cleanup; do not race the kernel's child exits.
        _, alive = await asyncio.to_thread(psutil.wait_procs, children, timeout=5.0)
        assert not alive, [(child.pid, child.status()) for child in alive]

    async def lose_ready_browser_before_admission(event: CrawlSetupEvent) -> None:
        # Registered after real setup: the browser has fully initialized, but
        # no snapshot has been admitted. Observe its real completion barrier.
        await lose_owned_browser()
        completed = await bus.find(ProcessCompletedEvent, hook_name=launch_hook, past=True, future=10.0)
        assert completed is not None
        await completed.wait()
        await completed.event_results_list()

    async def run() -> None:
        PluginBinaryEnvService(bus, catalog=catalog)
        BinaryService(bus, auto_install=True)
        PluginBinariesService(
            bus,
            catalog=catalog,
            auto_install=True,
            install_plugins=get_install_plugins(catalog),
            output_dir=output_dir,
            snapshot=root_snapshot,
        )
        processes = ProcessService(bus, emit_jsonl=False, interactive_tty=False)
        ArchiveResultService(bus, emit_jsonl=False)
        CrawlService(bus, url=root_snapshot.url, snapshot=root_snapshot, output_dir=output_dir, catalog=catalog)
        if loss_phase == "before_admission":
            bus.on(CrawlSetupEvent, lose_ready_browser_before_admission)
        try:
            await bus.emit(MachineEvent(config=config, config_type="user")).now()
            # Like download(), keep the provider environments on the crawl bus.
            # Destroying a separate install bus loses NODE_PATH for Chrome's dependencies.
            install = bus.emit(
                InstallEvent(url=root_snapshot.url, snapshot_id=root_snapshot.id, output_dir=str(output_dir), event_timeout=120.0),
            )
            await install.now()
            await install.wait()
            await install.event_results_list()
            root = bus.emit(
                CrawlEvent(url=root_snapshot.url, snapshot_id=root_snapshot.id, output_dir=str(output_dir), event_timeout=120.0),
            )
            await root.now()
            await root.wait()
            failure = None
            try:
                await root.event_results_list()
            except Exception as error:
                failure = error
            started = await bus.filter(ProcessStartedEvent, child_of=root, past=True, future=False)
            completed = await bus.filter(SnapshotCompletedEvent, child_of=root, past=True, future=False)
            crawl_completed = await bus.filter(CrawlCompletedEvent, child_of=root, past=True, future=False)
            launch = await bus.find(ProcessCompletedEvent, hook_name=launch_hook, pid=killed[0].pid, past=True, future=False)
            assert launch is not None and launch.status == "failed" and launch.exit_code == -9 and not launch.cancelled
            assert all(event.subprocess.returncode is not None for event in started)
            assert all(not child.is_running() or child.status() == psutil.STATUS_ZOMBIE for child in killed)
            (tmp_path / "lifecycle-evidence.json").write_text(
                json.dumps(
                    {
                        "admitted": admitted,
                        "snapshots": [{"id": event.snapshot_id, "error": event.error} for event in completed],
                        "crawl_errors": [event.error for event in crawl_completed],
                        "exception": str(failure),
                        "launch_exit": launch.exit_code,
                    },
                    indent=2,
                ),
            )
            expected = (0 if loss_phase == "before_admission" else 1) if required else 2
            assert len(admitted) == expected, "Losing the shared browser admitted another URL against its dead session"
            if not required:
                # Screencast's CrawlSetup hook legitimately exits after readiness;
                # its Snapshot monitor runs until cleanup. Neither its successful
                # finite setup nor a failed optional monitor invalidates Chrome.
                assert failure is None
                assert len(completed) == 2 and all(not item.error for item in completed)
                assert len(crawl_completed) == 1 and not crawl_completed[0].error
                # An optional daemon can exit without failing the crawl.
                # Check both actual navigations before reading their outputs:
                # a missing title alone loses the failing process and phase.
                navigations = await bus.filter(ProcessCompletedEvent, hook_name="on_Snapshot__30_chrome_navigate", past=True, future=False)
                assert len(navigations) == 2
                for navigation in navigations:
                    assert navigation.status == "succeeded", (navigation.url, navigation.exit_code, navigation.stderr)
                for index in range(2):
                    info = json.loads((output_dir / str(index) / "chrome/navigation.json").read_text())
                    assert info["status"] == 200 and info["finalUrl"] == httpserver.url_for(f"/{index}"), info
                    assert (output_dir / str(index) / "title/title.txt").read_text().strip() == f"Queued article {index}"
                return
            assert not (output_dir / "1").exists()
            assert len(completed) == expected
            if loss_phase == "starting_tab":
                # Cleanup must stop a tab still waiting for the lost browser,
                # before it can exhaust its own connection timeout.
                assert completed[0].snapshot_id == admitted[0] and completed[0].error
                tab = await bus.find(ProcessStartedEvent, hook_name="on_Snapshot__01_chrome_tab.daemon.bg", past=True, future=False)
                assert tab is not None
                assert await bus.find(ProcessKillEvent, pid=tab.pid, past=True, future=False) is not None
                assert not await bus.find(ProcessStartedEvent, hook_name="on_Snapshot__30_chrome_navigate", past=True, future=False)
            elif expected:
                assert completed[0].snapshot_id == admitted[0] and completed[0].error
                # Losing a required browser is not a user's choice to skip the
                # foreground hook. Its interrupted attempt must remain failed.
                navigation = await bus.find(ProcessCompletedEvent, hook_name="on_Snapshot__30_chrome_navigate", past=True, future=False)
                assert navigation is not None and navigation.status == "failed"
                assert not navigation.cancelled, navigation.stderr
                assert "Hook interrupted by user" not in navigation.stderr
                assert "Required crawl resource" in navigation.stderr
                results = await bus.filter(ArchiveResultEvent, snapshot_id=admitted[0], past=True, future=False)
                navigation_results = [item for item in results if item.hook_name == navigation.hook_name]
                assert navigation_results and navigation_results[-1].status == "failed"
                assert "Required crawl resource" in navigation_results[-1].error
                assert any(item.plugin == "hashes" and item.status == "succeeded" for item in results)
                assert (output_dir / "0/hashes/hashes.json").stat().st_size > 0
            else:
                assert not (output_dir / "0").exists()
            assert len(crawl_completed) == 1 and crawl_completed[0].error
            assert launch.hook_name in crawl_completed[0].error
            assert failure is not None and launch.hook_name in str(failure)
        finally:
            await processes.stop()
            await bus.destroy(clear=False)

    asyncio.run(run())
