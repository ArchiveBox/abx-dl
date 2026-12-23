"""Helpers for collecting output file metadata without reading file contents."""

from __future__ import annotations

import mimetypes
import errno
import os
import stat
from pathlib import Path
from collections import defaultdict
from collections.abc import Callable, Iterable, Mapping
from concurrent.futures import ThreadPoolExecutor
from itertools import batched
from typing import Any

from pydantic import BaseModel, ConfigDict, Field


for strict in (True, False):
    mimetypes.add_type("application/warc", ".warc", strict=strict)


OUTPUT_FILE_METADATA_SUFFIXES = (".stdout.log", ".stderr.log", ".log", ".pid", ".sh")

EXECUTABLE_BITS = 0o111
BROKEN_SYMLINK_SUFFIX = ".broken-symlink.txt"

# A remote mount may fetch one object per link. Share a fixed budget across
# concurrent snapshots rather than multiplying the request count per hook.
_OUTPUT_READS = ThreadPoolExecutor(max_workers=8, thread_name_prefix="abx-output")


def remove_empty_output_dirs(output_dirs: Iterable[Path]) -> None:
    """Remove empty plugin directories after their hook lifecycle has finished.

    Discard Finder metadata, then use atomic rmdir without removing captures,
    failed-hook logs, subdirectories, or symlink targets.
    """

    def inspect_directory(directory: Path) -> tuple[Path, bool, bool]:
        # A missing .DS_Store can cost a remote lookup per plugin. One shallow
        # listing also prevents the mount from trying to remove populated prefixes.
        try:
            if not stat.S_ISDIR(directory.lstat().st_mode):
                return directory, False, False
            has_metadata = has_output = False
            try:
                listing = os.scandir(directory)
            except PermissionError:
                # Search-only directories still allow the original exact operations.
                return directory, True, True
            with listing as entries:
                for entry in entries:
                    if entry.name == ".DS_Store":
                        has_metadata = True
                    else:
                        has_output = True
                    if has_metadata and has_output:
                        break
            return directory, has_metadata, not has_output
        except (FileNotFoundError, NotADirectoryError):
            return directory, False, False

    # Share the inventory pool across captures. Keep rmdir atomic in case a
    # writer creates a file after the listing.
    for output_dir, has_metadata, empty in _OUTPUT_READS.map(inspect_directory, set(output_dirs)):
        try:
            if has_metadata and not output_dir.is_symlink():
                (output_dir / ".DS_Store").unlink(missing_ok=True)
            if empty:
                output_dir.rmdir()
        except OSError as error:
            # An NFS mount reports EIO for rmdir on a populated
            # prefix. Recheck for a concurrent write before treating that as
            # ENOTEMPTY so real I/O errors still propagate.
            if error.errno == errno.EIO and error.filename == os.fspath(output_dir):
                with os.scandir(output_dir) as entries:
                    if next(entries, None) is not None:
                        continue
            if error.errno not in (errno.ENOENT, errno.ENOTEMPTY, errno.EEXIST, errno.ENOTDIR, errno.EISDIR):
                raise


class OutputFile(BaseModel):
    """Metadata for a file emitted by a hook."""

    model_config = ConfigDict(extra="allow")

    path: str
    extension: str = ""
    mimetype: str = ""
    size: int = 0


class OutputManifest(BaseModel):
    """Canonical normalized metadata for one hook output directory."""

    files: list[OutputFile] = Field(default_factory=list)
    total_size: int = 0
    mimetypes: list[str] = Field(default_factory=list)

    @classmethod
    def from_files(cls, files: Iterable[OutputFile | Mapping[str, Any]]) -> OutputManifest:
        normalized = [item if isinstance(item, OutputFile) else OutputFile.model_validate(item) for item in files]
        normalized.sort(key=lambda item: item.path)
        mime_sizes: dict[str, int] = defaultdict(int)
        total_size = 0
        for output_file in normalized:
            size = max(int(output_file.size or 0), 0)
            total_size += size
            if output_file.mimetype:
                mime_sizes[output_file.mimetype] += size
        mimetypes = [name for name, _size in sorted(mime_sizes.items(), key=lambda item: (-item[1], item[0]))]
        return cls(files=normalized, total_size=total_size, mimetypes=mimetypes)

    @classmethod
    def from_value(cls, value: Any) -> OutputManifest:
        if value is None:
            return cls()
        if isinstance(value, cls):
            return value
        if isinstance(value, str):
            import json

            try:
                value = json.loads(value)
            except json.JSONDecodeError:
                # Callers also pass a single unencoded path. Preserve it as one
                # file instead of silently turning malformed JSON into no output.
                pass
            if isinstance(value, str):
                value = [value]
        if isinstance(value, Mapping):
            files = []
            for path, metadata in value.items():
                payload = dict(metadata) if isinstance(metadata, Mapping) else {}
                payload["path"] = str(path)
                # WHY: saved manifests already contain these values; setdefault
                # would still recompute and discard both defaults on every poll.
                if "extension" not in payload:
                    payload["extension"] = Path(str(path)).suffix.lower().lstrip(".")
                if "mimetype" not in payload:
                    payload["mimetype"] = guess_mimetype(str(path))
                files.append(payload)
            return cls.from_files(files)
        if isinstance(value, Iterable):
            files = []
            for item in value:
                if isinstance(item, str):
                    files.append({"path": item, "extension": Path(item).suffix.lower().lstrip("."), "mimetype": guess_mimetype(item)})
                elif isinstance(item, OutputFile):
                    files.append(item)
                elif isinstance(item, Mapping) and item.get("path"):
                    path = str(item["path"])
                    payload = dict(item)
                    payload["path"] = path
                    if "extension" not in payload:
                        payload["extension"] = Path(path).suffix.lower().lstrip(".")
                    if "mimetype" not in payload:
                        payload["mimetype"] = guess_mimetype(path)
                    files.append(payload)
            return cls.from_files(files)
        return cls()

    @classmethod
    def scan(
        cls,
        output_dir: Path,
        file_paths: Iterable[Path] | None = None,
        *,
        containment_root: Path | None = None,
        shared_file: Callable[[Path], bool] | None = None,
    ) -> OutputManifest:
        return cls.from_files(scan_output_files(output_dir, file_paths, containment_root=containment_root, shared_file=shared_file))

    def as_mapping(self) -> dict[str, dict[str, Any]]:
        return {output_file.path: output_file.model_dump(exclude={"path"}) for output_file in self.files}


def guess_mimetype(path: str | Path) -> str:
    """Guess a file mimetype from its path without reading the file contents."""
    path_str = path.as_posix() if isinstance(path, Path) else str(path)
    mimetype, encoding = mimetypes.guess_type(path_str, strict=False)
    if mimetype:
        return mimetype

    if encoding == "gzip":
        inner_path = Path(path_str).with_suffix("")
        inner_mimetype, _inner_encoding = mimetypes.guess_type(inner_path.as_posix(), strict=False)
        if inner_mimetype:
            return inner_mimetype
        return "application/gzip"

    return ""


def output_file_from_path(file_path: Path, *, relative_to: Path, size: int | None = None) -> OutputFile:
    """Build OutputFile metadata from a file path using stat + extension lookup."""
    rel_path = file_path.relative_to(relative_to)
    if size is None:
        try:
            size = file_path.lstat().st_size
        except OSError:
            size = 0
    return OutputFile(
        path=str(rel_path),
        extension=file_path.suffix.lower().lstrip("."),
        mimetype=guess_mimetype(rel_path),
        size=size,
    )


def _list_output_dir(directory: Path) -> tuple[list[Path], list[Path]]:
    paths, children = [], []
    try:
        with os.scandir(directory) as entries:
            for entry in entries:
                path = Path(entry.path)
                paths.append(path)
                try:
                    if entry.is_dir(follow_symlinks=False):
                        children.append(path)
                except OSError:
                    continue
    except OSError:
        # Match Path.rglob when the running hook removes a directory mid-scan.
        pass
    return paths, children


def iter_output_paths(output_dir: Path) -> Iterable[Path]:
    # A FUSE directory listing may need a full object-store round trip. Overlap
    # independent siblings within the existing metadata pool, never per hook.
    pending = [output_dir]
    while pending:
        batch = pending[-8:]
        del pending[-8:]
        results = map(_list_output_dir, batch) if len(batch) == 1 else _OUTPUT_READS.map(_list_output_dir, batch)
        for paths, children in results:
            pending.extend(children)
            yield from paths


def _output_metadata(path: Path) -> tuple[Path, os.stat_result | None, Path | None]:
    try:
        metadata = path.lstat()
    except OSError:
        return path, None, None
    resolved = None
    if stat.S_ISLNK(metadata.st_mode):
        try:
            resolved = path.resolve(strict=False)
        except OSError:
            pass
    return path, metadata, resolved


def _read_output_metadata(paths: Iterable[Path]) -> Iterable[tuple[Path, os.stat_result | None, Path | None]]:
    # Bound prefetch even for a huge response tree. Keep small receipts on
    # the calling thread and perform all mutations in the original order.
    for batch in batched(paths, 32):
        if len(batch) < 8:
            yield from map(_output_metadata, batch)
        else:
            yield from _OUTPUT_READS.map(_output_metadata, batch)


def scan_output_files(
    output_dir: Path,
    file_paths: Iterable[Path] | None = None,
    *,
    containment_root: Path | None = None,
    primary_output: str = "",
    file_sizes: dict[Path, int] | None = None,
    shared_file: Callable[[Path], bool] | None = None,
) -> list[OutputFile]:
    """Collect metadata for real hook output files, excluding process artifacts.

    Also sanitizes the tree as it walks: strips +x from regular files, and
    replaces symlinks whose target escapes ``containment_root`` with a plain-text
    ``{name}.broken-symlink.txt`` sibling holding the original target string.
    Both operations are naturally idempotent.
    """
    if not output_dir.is_dir():
        return []

    try:
        containment_root = (containment_root or output_dir).resolve()
    except OSError:
        containment_root = containment_root or output_dir

    paths = iter_output_paths(output_dir) if file_paths is None else file_paths
    output_files = []
    for file_path, stat_result, resolved in _read_output_metadata(paths):
        if stat_result is None:
            continue
        linked = stat.S_ISLNK(stat_result.st_mode)
        if linked:
            # Only the embedding host can vouch for retained files outside
            # this snapshot. Never traverse directory links or chmod a target.
            if not shared_file or file_path.parent != output_dir or not shared_file(file_path):
                if resolved is not None and not resolved.is_relative_to(containment_root):
                    _neutralize_escaping_symlink(file_path)
                    if file_sizes is not None:
                        receipt = file_path.with_name(file_path.name + BROKEN_SYMLINK_SUFFIX)
                        if receipt.is_file() and not receipt.is_symlink():
                            file_sizes[receipt] = receipt.stat().st_size
                continue
            try:
                stat_result = file_path.stat()
            except OSError:
                continue
        if not stat.S_ISREG(stat_result.st_mode):
            continue
        # The host catalogs logs and other process artifacts as files too.
        # Reuse this exact lstat rather than listing the snapshot a second time.
        if file_sizes is not None and not linked:
            file_sizes[file_path] = stat_result.st_size
        if file_path.name == ".DS_Store":
            continue
        if ".hooks" in file_path.relative_to(output_dir).parts:
            continue
        if not linked and stat_result.st_mode & EXECUTABLE_BITS:
            try:
                file_path.chmod(stat_result.st_mode & ~EXECUTABLE_BITS)
            except OSError:
                # Best-effort: if chmod fails (read-only FS, permission denied),
                # leave the bit set rather than failing the whole scan.
                pass
        relative_path = file_path.relative_to(output_dir).as_posix()
        if any(relative_path.endswith(suffix) for suffix in OUTPUT_FILE_METADATA_SUFFIXES):
            continue
        # Reuse this walk's lstat: on remote archive mounts every stat is a
        # round trip, and scans run for each result event.
        output_files.append(output_file_from_path(file_path, relative_to=output_dir, size=stat_result.st_size))

    # WHY: a hook can reuse another plugin's captured bytes as its primary
    # output. Inventory that explicit reference at publication time, otherwise
    # DB-only cards see only the hook's receipt and cannot validate its preview.
    # Never walk sibling directories or follow a reference outside the snapshot.
    primary = Path(primary_output)
    if primary_output and not primary.is_absolute() and ".." not in primary.parts and len(primary.parts) > 1:
        try:
            target = (containment_root / primary).resolve(strict=True)
            if target.is_relative_to(containment_root) and not target.is_relative_to(output_dir.resolve()):
                metadata = target.stat()
                if stat.S_ISREG(metadata.st_mode):
                    output_files.append(
                        output_file_from_path(target, relative_to=containment_root, size=metadata.st_size).model_copy(
                            update={"path": primary.as_posix(), "root_relative": True},
                        ),
                    )
        except (OSError, RuntimeError, ValueError):
            # Missing/invalid primary output is not a captured artifact. Keep
            # the hook's actual files and reported outcome, without inventing one.
            pass

    output_files.sort(key=lambda output_file: output_file.path)
    return output_files


def _neutralize_escaping_symlink(link_path: Path) -> None:
    """Replace a symlink whose target escapes containment_root with a text record.

    Symlinks that resolve inside containment_root are left alone. Escaping links
    are deleted and a sibling ``{name}.broken-symlink.txt`` holding the original
    target string is written in their place — breaking the traversal while
    preserving the forensic reference.
    """
    try:
        target = os.readlink(link_path)
    except OSError:
        return
    record_path = link_path.with_name(link_path.name + BROKEN_SYMLINK_SUFFIX)
    try:
        link_path.unlink()
    except OSError:
        return
    try:
        record_path.write_text(str(target) + "\n", encoding="utf-8")
    except OSError:
        # Forensic record is best-effort; the symlink itself has already been
        # removed above, so sanitization has succeeded even if we can't write.
        pass
