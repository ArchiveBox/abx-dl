import os
import cProfile
import shutil
import stat
from pathlib import Path

import pytest

from abx_dl.catalog import PluginCatalog
from abx_dl.output_files import OutputManifest, iter_output_paths, remove_empty_output_dirs, scan_output_files


def test_scan_output_files_inventories_only_explicit_sibling_output(tmp_path: Path) -> None:
    plugin_dir = tmp_path / "staticfile"
    plugin_dir.mkdir()
    response = tmp_path / "responses" / "saved.png"
    response.parent.mkdir()
    response.write_bytes(b"retained image bytes")
    (response.parent / "unrelated.txt").write_text("not this hook's primary output")
    (plugin_dir / "result.json").write_text("{}")

    files = scan_output_files(plugin_dir, containment_root=tmp_path, primary_output="responses/saved.png")

    assert [file.path for file in files] == ["responses/saved.png", "result.json"]
    assert files[0].model_dump() == {
        "path": "responses/saved.png",
        "extension": "png",
        "mimetype": "image/png",
        "size": len(b"retained image bytes"),
        "root_relative": True,
    }
    assert list(plugin_dir.iterdir()) == [plugin_dir / "result.json"]


@pytest.mark.parametrize(
    "primary_output",
    ["../outside.txt", "/etc/hosts", "responses/escape.txt", "missing/file.txt", "No main response captured"],
)
def test_scan_output_files_rejects_unsafe_or_absent_primary_output(tmp_path: Path, primary_output: str) -> None:
    snapshot = tmp_path / "snapshot"
    plugin_dir = snapshot / "staticfile"
    plugin_dir.mkdir(parents=True)
    outside = tmp_path / "outside.txt"
    outside.write_text("private")
    (snapshot / "responses").mkdir()
    (snapshot / "responses/escape.txt").symlink_to(outside)

    assert scan_output_files(plugin_dir, containment_root=snapshot, primary_output=primary_output) == []
    assert outside.read_text() == "private"


@pytest.mark.parametrize("entry", [None, ".DS_Store", "saved.txt", "capture.stderr.log"])
def test_empty_output_cleanup_applies_to_every_catalog_plugin(tmp_path: Path, entry: str | None) -> None:
    directories = [tmp_path / plugin.name for plugin in PluginCatalog.discover().values()]
    assert directories
    for directory in directories:
        directory.mkdir()
        if entry:
            (directory / entry).write_bytes(b"saved content")

    remove_empty_output_dirs(directories)

    for directory in directories:
        if entry is None or entry == ".DS_Store":
            assert not directory.exists()
        else:
            assert (directory / entry).read_bytes() == b"saved content"


def test_empty_output_cleanup_only_removes_existing_metadata_and_empty_directories(tmp_path: Path) -> None:
    populated = tmp_path / "dom"
    populated.mkdir()
    (populated / "output.html").write_text("<p>Saved page</p>")
    empty = tmp_path / "wget"
    empty.mkdir()
    profile = cProfile.Profile()
    with profile:
        remove_empty_output_dirs([populated, empty, tmp_path / "missing"])

    assert (populated / "output.html").read_text() == "<p>Saved page</p>"
    assert not empty.exists()
    # A network mount can issue a remote request for each attempted unlink or rmdir.
    assert sum(entry.callcount for entry in profile.getstats() if isinstance(entry.code, str) and ".rmdir>" in entry.code) == 1
    assert sum(entry.callcount for entry in profile.getstats() if isinstance(entry.code, str) and ".unlink>" in entry.code) == 0

    metadata = populated / ".DS_Store"
    metadata.write_bytes(b"Finder metadata")
    remove_empty_output_dirs([populated])
    assert not metadata.exists()
    assert (populated / "output.html").read_text() == "<p>Saved page</p>"


def test_empty_output_cleanup_preserves_subdirectories_and_symlink_targets(tmp_path: Path) -> None:
    target = tmp_path / "target"
    target.mkdir()
    metadata = target / ".DS_Store"
    metadata.write_bytes(b"Finder metadata outside the plugin directory")
    plugin_dir = tmp_path / "plugin"
    plugin_dir.symlink_to(target, target_is_directory=True)
    nested_dir = tmp_path / "nested"
    (nested_dir / "saved-empty-directory").mkdir(parents=True)

    remove_empty_output_dirs([plugin_dir, nested_dir])

    assert plugin_dir.is_symlink()
    assert metadata.read_bytes() == b"Finder metadata outside the plugin directory"
    assert (nested_dir / "saved-empty-directory").is_dir()


def test_scan_output_files_excludes_symlinked_files_and_dirs(tmp_path: Path) -> None:
    (tmp_path / "real.txt").write_text("hello")
    (tmp_path / "real.txt.link").symlink_to(tmp_path / "real.txt")

    target_dir = tmp_path / "target-dir"
    target_dir.mkdir()
    (target_dir / "nested.txt").write_text("world")
    (tmp_path / "linked-dir").symlink_to(target_dir, target_is_directory=True)

    output_files = scan_output_files(tmp_path)

    assert [output_file.path for output_file in output_files] == ["real.txt", "target-dir/nested.txt"]
    assert sum(output_file.size for output_file in output_files) == len("hello") + len("world")


def test_scan_output_files_strips_executable_bits(tmp_path: Path) -> None:
    script = tmp_path / "script.sh.x"
    real_hook = PluginCatalog.discover()["wget"].hooks[0].path
    shutil.copy2(real_hook, script)
    assert stat.S_IMODE(script.lstat().st_mode) & 0o111

    scan_output_files(tmp_path)

    assert not stat.S_IMODE(script.lstat().st_mode) & 0o111


def test_scan_output_files_neutralizes_symlink_that_escapes(tmp_path: Path) -> None:
    snap_dir = tmp_path / "snap"
    snap_dir.mkdir()
    outside = tmp_path / "outside.txt"
    outside.write_text("secret")

    escaping_link = snap_dir / "leak"
    escaping_link.symlink_to(outside)

    scan_output_files(snap_dir)

    assert not escaping_link.exists() and not escaping_link.is_symlink()
    record = snap_dir / "leak.broken-symlink.txt"
    assert record.is_file() and not record.is_symlink()
    assert record.read_text().strip() == str(outside)


def test_scan_output_files_leaves_internal_symlinks_alone(tmp_path: Path) -> None:
    inside = tmp_path / "real.txt"
    inside.write_text("hi")
    internal_link = tmp_path / "alias"
    internal_link.symlink_to(inside)

    scan_output_files(tmp_path)

    assert internal_link.is_symlink()
    assert os.readlink(internal_link) == str(inside)
    assert not (tmp_path / "alias.broken-symlink").exists()


def test_scan_output_files_resolves_internal_link_once(tmp_path: Path) -> None:
    tmp_path = tmp_path.resolve()
    target = tmp_path / "index.html"
    target.write_text("page")
    (tmp_path / "alias").symlink_to(target.name)
    # Each readlink on a remote archive can fetch a separate object. Resolve
    # the link once and only retrieve the raw target for a forensic record.
    profile = cProfile.Profile()
    with profile:
        files = scan_output_files(tmp_path)
    assert [file.path for file in files] == ["index.html"]
    assert (tmp_path / "alias").resolve() == target.resolve()
    assert sum(entry.callcount for entry in profile.getstats() if isinstance(entry.code, str) and ".readlink>" in entry.code) == 1


def test_iter_output_paths_matches_recursive_inventory_without_following_links(tmp_path: Path) -> None:
    root = tmp_path / "responses"
    for i in range(21):
        path = root / str(i) / ".nested"
        path.mkdir(parents=True)
        (path / "body").write_bytes(b"page")
        (path / "root").symlink_to(root, target_is_directory=True)
    (root / "empty").mkdir()
    (root / "broken").symlink_to("missing")
    paths = list(iter_output_paths(root))
    assert len(paths) == len(set(paths))
    assert set(paths) == set(root.rglob("*"))


def test_scan_output_files_large_response_tree(tmp_path: Path) -> None:
    root = tmp_path / "responses"
    root.mkdir()
    outside = tmp_path / "outside"
    outside.write_bytes(b"private")
    outside.chmod(0o755)
    for i in range(70):
        path = root / f"{i:03}.html"
        path.write_bytes(b"page")
        path.chmod(0o755)
        (root / f"{i:03}.alias").symlink_to(path.name)
    escape = root / "escape"
    escape.symlink_to("../outside")
    paths = sorted(root.iterdir(), reverse=True)
    from abx_dl.services.archive_result_service import reported_files

    # A live emission must only touch the named paths, even when sharing
    # a large directory. Only the final inventory may examine other files.
    profile = cProfile.Profile()
    reported = profile.runcall(reported_files, root, "responses/000.html", {"001.html": {"size": 1}})
    assert sorted((file.path, file.size) for file in reported) == [("000.html", 4), ("001.html", 4)]
    assert not any("scandir" in str(entry.code) for entry in profile.getstats())
    assert escape.is_symlink()

    sizes = {}
    files = scan_output_files(root, iter([*paths, root / "missing"]), file_sizes=sizes)
    assert sizes == {path: path.stat().st_size for path in root.iterdir() if not path.is_symlink()}
    assert [(file.path, file.size) for file in files] == [(f"{i:03}.html", 4) for i in range(70)]
    assert all(not (root / file.path).stat().st_mode & 0o111 for file in files)
    assert all((root / f"{i:03}.alias").is_symlink() for i in range(70))
    assert not escape.is_symlink()
    assert (root / "escape.broken-symlink.txt").read_text() == "../outside\n"
    assert outside.stat().st_mode & 0o111


def test_scan_output_files_allows_symlinks_within_snapshot(tmp_path: Path) -> None:
    snap_dir = tmp_path / "snap"
    plugin_dir = snap_dir / "readability"
    response = snap_dir / "responses" / "image.svg"
    plugin_dir.mkdir(parents=True)
    response.parent.mkdir()
    response.write_text("<svg></svg>")
    link = plugin_dir / "image.svg"
    link.symlink_to(os.path.relpath(response, plugin_dir))
    outside = tmp_path / "outside.svg"
    outside.write_text("<svg></svg>")
    escaping_link = plugin_dir / "outside.svg"
    escaping_link.symlink_to(outside)

    scan_output_files(plugin_dir, containment_root=snap_dir)

    assert link.is_symlink()
    assert link.resolve() == response.resolve()
    assert not escaping_link.exists() and not escaping_link.is_symlink()
    assert (plugin_dir / "outside.svg.broken-symlink.txt").is_file()


def test_scan_output_files_symlink_neutralization_is_idempotent(tmp_path: Path) -> None:
    outside = tmp_path / "outside.txt"
    outside.write_text("x")
    snap_dir = tmp_path / "snap"
    snap_dir.mkdir()
    (snap_dir / "leak").symlink_to(outside)

    scan_output_files(snap_dir)
    scan_output_files(snap_dir)

    record = snap_dir / "leak.broken-symlink.txt"
    assert record.is_file() and not record.is_symlink()
    assert record.read_text().strip() == str(outside)
    assert not (snap_dir / "leak").exists()


def test_output_manifest_is_the_canonical_mapping_and_summary(tmp_path: Path) -> None:
    (tmp_path / "page.html").write_text("<h1>Hello</h1>")
    (tmp_path / "data.json").write_text('{"ok": true}')

    manifest = OutputManifest.scan(tmp_path)

    assert list(manifest.as_mapping()) == ["data.json", "page.html"]
    assert manifest.total_size == len("<h1>Hello</h1>") + len('{"ok": true}')
    assert manifest.mimetypes == ["text/html", "application/json"]
    assert OutputManifest.from_value(manifest.as_mapping()) == manifest


def test_output_manifest_normalizes_string_and_list_metadata() -> None:
    assert OutputManifest.from_value("page.html").files[0].model_dump() == {
        "path": "page.html",
        "extension": "html",
        "mimetype": "text/html",
        "size": 0,
    }
    assert OutputManifest.from_value('"data.json"').files[0].model_dump() == {
        "path": "data.json",
        "extension": "json",
        "mimetype": "application/json",
        "size": 0,
    }
    assert OutputManifest.from_value([{"path": "archive.warc"}]).files[0].model_dump() == {
        "path": "archive.warc",
        "extension": "warc",
        "mimetype": "application/warc",
        "size": 0,
    }


@pytest.mark.parametrize("as_list", [False, True])
def test_saved_manifest_reuses_present_metadata(tmp_path: Path, as_list: bool) -> None:
    for index in range(32):
        (tmp_path / f"page-{index}.html").write_text(f"<h1>{index}</h1>")
    original = OutputManifest.scan(tmp_path)
    saved = original.as_mapping()
    # Explicit empty and custom metadata must also survive round trips.
    saved["page-0.html"].update(extension="", mimetype="")
    saved["page-1.html"].update(extension="custom", mimetype="application/custom")
    value = [{"path": path, **metadata} for path, metadata in saved.items()] if as_list else saved

    profile = cProfile.Profile()
    with profile:
        restored = OutputManifest.from_value(value)

    assert restored.as_mapping() == saved
    assert restored.total_size == original.total_size
    assert restored.mimetypes == ["text/html", "application/custom"]
    # WHY: UI polls repeatedly parse saved manifests. Guessing types already
    # present wastes CPU for every file, even though the guesses are discarded.
    guess_calls = sum(
        entry.callcount for entry in profile.getstats() if not isinstance(entry.code, str) and entry.code.co_name == "guess_mimetype"
    )
    assert guess_calls == 0


@pytest.mark.parametrize("as_list", [False, True])
def test_saved_manifest_fills_only_absent_metadata(as_list: bool) -> None:
    saved = {"page.html": {"size": 7}, "archive.warc": {"extension": "", "mimetype": "", "size": 9}}
    value = [{"path": path, **metadata} for path, metadata in saved.items()] if as_list else saved
    manifest = OutputManifest.from_value(value)
    assert manifest.as_mapping() == {
        "archive.warc": {"extension": "", "mimetype": "", "size": 9},
        "page.html": {"extension": "html", "mimetype": "text/html", "size": 7},
    }
    assert manifest.total_size == 16
    assert manifest.mimetypes == ["text/html"]


def test_output_manifest_only_follows_host_approved_files(tmp_path: Path) -> None:
    source = tmp_path / "first/gallerydl/photo.jpg"
    source.parent.mkdir(parents=True)
    source.write_bytes(b"retained bytes")
    output = tmp_path / "next/gallerydl"
    output.mkdir(parents=True)
    link = output / source.name
    link.symlink_to(os.path.relpath(source, output))
    other = output / "other.jpg"
    other.symlink_to(link.readlink())
    manifest = OutputManifest.scan(output, containment_root=output.parent, shared_file=lambda path: path == link)
    assert manifest.as_mapping()["photo.jpg"]["size"] == len(source.read_bytes())
    assert link.is_symlink() and link.samefile(source)
    assert not other.is_symlink()
    assert (output / "other.jpg.broken-symlink.txt").is_file()
