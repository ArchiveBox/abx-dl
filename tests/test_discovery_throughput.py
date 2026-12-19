"""Real parser throughput and discovered-record preservation."""

import asyncio
import json
from pathlib import Path

from abx_dl.catalog import PluginCatalog
from abx_dl.events import ArchiveResultEvent, SnapshotDiscoveredEvent
from abx_dl.models import Snapshot
from abx_dl.orchestrator import create_bus, download as execute_download


def test_real_parser_discovery_keeps_all_records_without_per_line_history_search(tmp_path: Path) -> None:
    """Bulk output must not rescan a growing crawl history for every URL."""
    import cProfile

    source = tmp_path / "input.jsonl"
    expected_urls = {f"https://example.com/article/{index}" for index in range(1000)}
    source.write_text("".join(json.dumps({"url": url, "depth": 999}) + "\n" for url in sorted(expected_urls)))
    selected = PluginCatalog.discover().select(["parse_jsonl_urls"])
    bus = create_bus(total_timeout=60.0, name=f"bulk_parser_{tmp_path.name}")
    snapshot = Snapshot(url=source.as_uri())
    profiler = cProfile.Profile()

    async def run() -> None:
        try:
            profiler.enable()
            await execute_download(
                source.as_uri(),
                selected,
                tmp_path / "output",
                auto_install=False,
                bus=bus,
                snapshot=snapshot,
                emit_jsonl=False,
                interactive_tty=False,
            )
            profiler.disable()
            discoveries = await bus.filter(SnapshotDiscoveredEvent, past=True, future=False)
            assert len(discoveries) == len(expected_urls)
            assert {event.snapshot.url for event in discoveries} == expected_urls
            assert {event.snapshot.depth for event in discoveries} == {1}
            assert len({event.snapshot.id for event in discoveries}) == len(expected_urls)
            results = await bus.filter(ArchiveResultEvent, past=True, future=False)
            assert len(results) == 1
            assert results[0].status == "succeeded"
        finally:
            profiler.disable()
            await bus.destroy(clear=True)

    asyncio.run(run())
    # Count real history queries instead of imposing a machine-dependent wall
    # clock threshold. Startup/finalization need a handful; URL count must not
    # multiply them. No monkeypatched bus or abbreviated handler path is used.
    history_queries = sum(
        entry.callcount
        for entry in profiler.getstats()
        if not isinstance(entry.code, str) and entry.code.co_name == "filter" and entry.code.co_filename.endswith("abxbus/event_history.py")
    )
    assert history_queries < len(expected_urls) // 10, history_queries


def test_parser_history_eviction_preserves_crawl_binary_environment(tmp_path: Path) -> None:
    """The next hook must still be able to reconstruct the installed environment."""
    from abxpkg.binary_service import BinaryEvent, BinaryRequestEvent

    from abx_dl.events import CrawlCleanupEvent, MachineEvent

    source = tmp_path / "issues.jsonl"
    urls = [f"https://github.com/ArchiveBox/ArchiveBox/issues/{i}" for i in range(1, 201)]
    source.write_text("".join(json.dumps({"url": url}) + "\n" for url in urls))
    selected = PluginCatalog.discover().select(["git", "parse_jsonl_urls"])
    bus = create_bus(total_timeout=60.0, name=f"parser_history_{tmp_path.name}", max_history_size=100)
    installed = []
    surviving = []
    settings = []

    async def inspect_environment(event: CrawlCleanupEvent) -> None:
        for binary in await bus.filter(BinaryEvent, past=True, future=False):
            if isinstance(bus.event_history.get(binary.event_parent_id or ""), BinaryRequestEvent):
                surviving.append(binary.event_id)
        settings.extend(await bus.filter(MachineEvent, past=True, future=False))

    bus.on(BinaryEvent, lambda event: installed.append(event.event_id))
    bus.on(CrawlCleanupEvent, inspect_environment)

    async def run() -> None:
        try:
            await execute_download(
                source.as_uri(),
                selected,
                tmp_path / "output",
                config={"ABXPKG_LIB_DIR": str(tmp_path / "lib")},
                auto_install=True,
                bus=bus,
                emit_jsonl=False,
                interactive_tty=False,
            )
            await bus.wait_until_idle()
            output = tmp_path / "output" / "parse_jsonl_urls" / "urls.jsonl"
            assert {json.loads(line)["url"] for line in output.read_text().splitlines()} == set(urls)
            assert installed
            assert set(surviving) == set(installed)
            assert any(event.config_type == "user" for event in settings)
            assert len(bus.event_history) <= 100
        finally:
            await bus.destroy(clear=True)

    asyncio.run(run())
