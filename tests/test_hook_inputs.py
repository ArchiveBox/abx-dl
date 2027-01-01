import asyncio
import json
from pathlib import Path
import sqlite3
import os

import pytest

from abx_dl.catalog import PluginCatalog
from abx_dl.events import ProcessEvent
from abx_dl.models import Snapshot
from abx_dl.orchestrator import create_bus, download


def test_parse_input_uses_declared_stdin_path_with_only_parser_selected(tmp_path: Path) -> None:
    from abx_dl.orchestrator import parse_input

    # An explicit parser selection excludes the plugin that owns the saved
    # source. The import must still use that plugin's configured filename.
    installed = PluginCatalog.discover()
    assert installed.stdin_path is not None
    manifest = installed[installed.stdin_path.parts[0]].manifest
    (stdin,) = (node for node in manifest["canonical_outputs"] if node["name"] == "stdin")
    stdin["contentUrl"] = "urls.txt"
    plugin_dir = tmp_path / "plugins" / manifest["name"]
    plugin_dir.mkdir(parents=True)
    (plugin_dir / "config.json").write_text(json.dumps(manifest))
    catalog = PluginCatalog.discover(extra_plugin_dirs=[plugin_dir.parent]).select(["parse_txt_urls"])
    assert manifest["name"] not in catalog

    source = "https://news.ycombinator.com/"
    output = tmp_path / "input"
    snapshots = asyncio.run(parse_input(source, catalog, output))
    assert [snapshot.url for snapshot in snapshots] == [source]
    assert (output / manifest["name"] / "urls.txt").read_text() == source


@pytest.mark.parametrize("filter_env", [False, True])
def test_import_hook_environment_projection_is_optional_and_does_not_mutate_parent(tmp_path: Path, filter_env: bool):
    from abxpkg.binary_service import BinaryRequestEvent
    from abx_dl.events import InstallEvent, ProcessStartedEvent
    from abx_dl.orchestrator import parse_input

    os.environ["ABX_TEST_PARENT_ONLY"] = "parent-value"
    os.environ["ABX_TEST_TOOL_SETTING"] = "tool-value"
    catalog = PluginCatalog.discover().select(["parse_txt_urls", "parse_rss_urls"])
    bus = create_bus(name=f"import_env_projection_{filter_env}", total_timeout=60)
    started = []
    bus.on(ProcessStartedEvent, lambda event: started.append(event))
    source = "https://example.com/real-import"
    lib_dir = tmp_path / "parser-lib"
    os.environ["ABXPKG_LIB_DIR"] = str(lib_dir)
    snapshots = asyncio.run(
        parse_input(
            source,
            catalog,
            tmp_path / "import",
            bus=bus,
            env_filter=(lambda env: {key: value for key, value in env.items() if key != "ABX_TEST_PARENT_ONLY"}) if filter_env else None,
        ),
    )
    assert [snapshot.url for snapshot in snapshots] == [source]
    assert (tmp_path / "import/staticfile/stdin.txt").read_text() == source
    requests = [event for event in bus.event_history.values() if isinstance(event, BinaryRequestEvent)]
    assert not any(isinstance(event, InstallEvent) for event in bus.event_history.values())
    assert any(event.name == "feedparser" for event in requests)
    assert all(event.auto_install is False for event in requests)
    # A cold shebang would otherwise install the parser outside capture setup.
    assert not list(lib_dir.glob("uv/packages/*"))
    assert {event.plugin_name for event in started} == {"parse_rss_urls", "parse_txt_urls"}
    for event in started:
        assert event.env["ABX_TEST_TOOL_SETTING"] == "tool-value"
        assert event.env["ABXPKG_NO_INSTALL"] == "1"
        assert ("ABX_TEST_PARENT_ONLY" in event.env) is not filter_env
    assert os.environ["ABX_TEST_PARENT_ONLY"] == "parent-value"


@pytest.mark.parametrize("size_limit", [0, 1])
def test_download_passes_real_hook_inputs_not_context(tmp_path: Path, size_limit: int):
    output_dir = tmp_path / "run"
    (output_dir / "title").mkdir(parents=True)
    title = "界" * 70000 + " literal $(touch injected) `touch injected`"
    (output_dir / "title" / "title.txt").write_text(title)
    source = tmp_path / "urls.txt"
    source.write_text("https://example.com/child")
    snapshot = Snapshot(url=source.as_uri(), id="explicit-snapshot", depth=4, title=title)
    catalog = PluginCatalog.discover().select(["parse_txt_urls", "search_backend_sqlite"])
    bus = create_bus(name=f"explicit_hook_inputs_{size_limit}", total_timeout=60)
    processes = []
    bus.on(ProcessEvent, lambda event: processes.append(event))
    asyncio.run(
        download(
            snapshot.url,
            catalog,
            output_dir,
            auto_install=False,
            snapshot=snapshot,
            config={
                "DATA_DIR": str(output_dir),
                "CRAWL_DIR": str(output_dir),
                "SEARCH_BACKEND_SQLITE_ENABLED": True,
                "SNAPSHOT_MAX_SIZE": size_limit,
                "CRAWL_MAX_DEPTH": 5,
                "EXTRA_CONTEXT": {"snapshot_depth": "opaque-not-a-depth", "trace_id": [1, 2]},
            },
            runtime="archivebox",
            bus=bus,
            emit_jsonl=False,
            interactive_tty=False,
        ),
    )
    assert {event.plugin_name for event in processes} == {"parse_txt_urls", "search_backend_sqlite"}
    for event in processes:
        assert f"--url={snapshot.url}" in event.hook_args
        assert "--snapshot-id=explicit-snapshot" in event.hook_args
        assert "--depth=4" in event.hook_args
        context = json.loads(event.env["EXTRA_CONTEXT"])
        assert context["snapshot_depth"] == "opaque-not-a-depth"
        assert context["trace_id"] == [1, 2]
        assert "snapshot_title" not in context
        assert title not in str(event.env)
    records = [json.loads(line) for line in (output_dir / "index.jsonl").read_text().splitlines()]
    results = [record for record in records if record["type"] == "ArchiveResult"]
    assert len(results) == 2
    assert all(record["status"] == "succeeded" for record in results)
    assert all(record["snapshot_id"] == snapshot.id for record in results)
    with sqlite3.connect(output_dir / "search.sqlite3") as conn:
        assert conn.execute("SELECT snapshot_id, title FROM search_index").fetchall() == [(snapshot.id, title)]
    assert (output_dir / "title" / "title.txt").read_text() == title
    assert not list(tmp_path.rglob("injected"))
