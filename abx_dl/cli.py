"""
CLI interface for abx-dl using rich-click.
"""

import asyncio
import json
import os
import re
import signal
import sys
import time
import tomllib
from collections import defaultdict, deque
from collections.abc import Callable, Mapping
from contextlib import nullcontext
from dataclasses import dataclass
from dataclasses import field as dataclass_field
from datetime import UTC, datetime
from functools import lru_cache
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Literal, TypeVar

import rich_click as click
from abxpkg.binary_service import BinaryEvent, BinaryRequestEvent, BinaryService
from pydantic import ValidationError
from rich import box
from rich.console import Console, Group
from rich.highlighter import ReprHighlighter
from rich.live import Live
from rich.markup import escape
from rich.progress import BarColumn, Progress, SpinnerColumn, TaskID, TaskProgressColumn, TextColumn
from rich.table import Table
from rich.text import Text

from .config import (
    CONFIG_FILE,
    GlobalConfig,
    _load_plugin_config_model,
    get_explicit_user_env,
    get_initial_env,
    get_required_binary_requests,
    set_user_config,
)
from .catalog import PluginCatalog, PluginConfigResolver
from .dependencies import resolve_binary_requests
from .events import (
    ArchiveResultEvent,
    CrawlAbortEvent,
    CrawlPauseEvent,
    CrawlPromptEvent,
    CrawlResumeAndRetryEvent,
    CrawlResumeAndSkipEvent,
    ProcessCompletedEvent,
    ProcessStartedEvent,
    ProcessStdoutEvent,
    ProcessStderrEvent,
)
from .limits import parse_filesize_to_bytes
from .models import (
    LIBRARY_VERSION,
    ArchiveResult,
    Plugin,
    PluginEnv,
    Process,
    now_iso,
)
from .orchestrator import (
    compute_install_phase_timeout,
    compute_phase_timeout,
    create_bus,
    download,
    get_install_plugins,
    get_phase_hooks,
    install_plugins,
)
from .output_files import OutputFile
from .tables import binary_dependency_status, binary_dependency_table
from .services.base import process_ready_record


class ProgressConsole(Console):
    """Progress output is optional; losing its reader must not stop captures."""

    def on_broken_pipe(self) -> None:
        # Rich's default exits the application and redirects global stdout even
        # when stderr failed. That cancels hook completion and loses JSONL. Only
        # retire this dead destination; durable records and other log sinks stay.
        self.quiet = True
        with open(os.devnull, "w") as sink:
            os.dup2(sink.fileno(), self.file.fileno())


console = ProgressConsole()
stderr_console = ProgressConsole(stderr=True)

click.rich_click.USE_RICH_MARKUP = True
click.rich_click.USE_MARKDOWN = True
click.rich_click.SHOW_ARGUMENTS = True
click.rich_click.GROUP_ARGUMENTS_OPTIONS = True

REPR_HIGHLIGHTER = ReprHighlighter()
HOME_PREFIX = str(Path.home())


def _source_checkout_root() -> Path | None:
    root = Path(__file__).resolve().parent.parent
    git_marker = root / ".git"
    if git_marker.is_file():
        try:
            is_checkout = git_marker.read_text().strip().startswith("gitdir:")
        except OSError:
            return None
    else:
        is_checkout = (git_marker / "config").is_file()
    if not is_checkout:
        return None
    try:
        project_name = tomllib.loads((root / "pyproject.toml").read_text())["project"]["name"]
    except (OSError, KeyError, tomllib.TOMLDecodeError):
        return None
    return root if project_name == "abx-dl" else None


def _get_commit_hash() -> str | None:
    for env_var in ("ABX_DL_COMMIT_HASH",):
        env_commit_hash = os.environ.get(env_var, "").strip()
        if re.fullmatch(r"[0-9a-fA-F]{40}", env_commit_hash):
            return env_commit_hash

    try:
        packaged_commit_hash = (Path(__file__).resolve().parent / "COMMIT_SHA").read_text().strip()
        if re.fullmatch(r"[0-9a-fA-F]{40}", packaged_commit_hash):
            return packaged_commit_hash
    except OSError:
        pass

    def read_git_file(git_dir: Path, ref: str) -> str | None:
        try:
            loose_ref_value = git_dir.joinpath(ref).read_text().strip()
        except OSError:
            loose_ref_value = ""
        if loose_ref_value:
            return loose_ref_value

        try:
            packed_refs = git_dir.joinpath("packed-refs").read_text().splitlines()
        except OSError:
            return None

        for line in packed_refs:
            if line.startswith(("#", "^")) or not line.strip():
                continue
            commit_hash, packed_ref = line.split(" ", 1)
            if packed_ref == ref:
                return commit_hash.strip()
        return None

    try:
        checkout_root = _source_checkout_root()
        if checkout_root is None:
            return None

        git_dir = checkout_root / ".git"
        if git_dir.is_file():
            gitdir_path = git_dir.read_text().strip().removeprefix("gitdir:").strip()
            git_dir = Path(gitdir_path) if Path(gitdir_path).is_absolute() else git_dir.parent / gitdir_path

        head = (git_dir / "HEAD").read_text().strip()
        if re.fullmatch(r"[0-9a-fA-F]{40}", head):
            return head

        ref = head.removeprefix("ref:").strip()
        commit_hash = read_git_file(git_dir, ref)
        if commit_hash:
            return commit_hash
    except OSError:
        return None

    return None


STATUS_STYLES = {
    "succeeded": "green",
    "noresult": "dim",
    "noresults": "dim",
    "failed": "red",
    "cancelled": "red",
    "skipped": "dim",
    "started": "yellow",
}
BG_STARTED_STYLE = "#b45309"
SIZE_GREEN_STYLE = "#16a34a"
SIZE_YELLOW_STYLE = "#eab308"
SIZE_ORANGE_STYLE = "#f97316"
SIZE_RED_STYLE = "#dc2626"
SIZE_FLASHING_STYLE = "blink bold #ff2d55"
SIZE_GREEN_MAX = 2 * 1024 * 1024
SIZE_YELLOW_MAX = 50 * 1024 * 1024
SIZE_ORANGE_MAX = 100 * 1024 * 1024
SIZE_FLASHING_MIN = 1024 * 1024 * 1024


def _binary_display_path(path: object) -> str:
    if not path:
        return "-"
    text = str(path)
    try:
        home = str(Path.home())
        if text.startswith(home):
            return "~" + text.removeprefix(home)
    except OSError:
        return text
    return text


def _plugin_binary_row_dedupe_key(row: dict[str, str]) -> tuple[str, str, str, str, str, str] | None:
    if row["binary"] == "-":
        return None
    path = row["path"]
    if path.startswith("~/"):
        path = str(Path.home() / path.removeprefix("~/"))
    try:
        path = Path(path).expanduser().resolve(strict=False).as_posix()
    except OSError:
        path = str(path)
    return (row["plugin"], row["status"], row["binary"], row["version"], row["provider"], path)


@dataclass
class _LiveProcessRecord:
    id: str
    plugin: str
    hook_name: str
    timeout: int
    phase: str = ""
    started_at: str | None = None
    ended_at: str | None = None
    status: str = "started"
    output: str = ""
    cmd: list[str] = dataclass_field(default_factory=list)
    exit_code: int | None = None
    final_status: str | None = None
    final_output: str = ""
    final_error: str = ""
    latest_stdout: str = ""
    latest_stderr: str = ""
    final_output_is_archive_result: bool = False
    output_files: list[OutputFile] = dataclass_field(default_factory=list)


VisibleRecord = ArchiveResult | Process | _LiveProcessRecord
T = TypeVar("T")


class DefaultGroup(click.Group):
    """A click Group that runs 'dl' command by default if a URL is found in args."""

    @staticmethod
    def _looks_like_url(arg: str) -> bool:
        return "://" in arg

    def _should_default_to_dl(self, args: list[str]) -> bool:
        if not args:
            return False

        first_non_option = next((arg for arg in args if not arg.startswith("-")), None)
        if first_non_option is None:
            return False

        return self._looks_like_url(first_non_option) and first_non_option not in self.commands

    def parse_args(self, ctx, args):
        if args == ["help"]:
            args[:] = ["--help"]
        if self._should_default_to_dl(args):
            args.insert(0, "dl")
        return super().parse_args(ctx, args)

    def resolve_command(self, ctx, args):
        if not args:
            return super().resolve_command(ctx, args)
        if args[0] in self.commands:
            return super().resolve_command(ctx, args)
        if self._should_default_to_dl(args):
            return super().resolve_command(ctx, ["dl"] + args)
        return super().resolve_command(ctx, args)


def _compact_output(text: str, limit: int = 120) -> str:
    compact = _abbreviate_home_paths(" ".join(text.split()))
    if len(compact) <= limit:
        return compact
    return compact[: limit - 3] + "..."


def _flatten_output(text: str) -> str:
    return _abbreviate_home_paths(" ".join(text.split()))


def _abbreviate_home_paths(text: str) -> str:
    if not text:
        return text
    return text.replace(HOME_PREFIX, "~")


def _humanize_special_output(text: str) -> str:
    return text
    return text


def _format_binary_requested_output(text: str) -> Text | None:
    match = re.match(
        r"^Binary requested: (?P<name>\S+)(?: \((?P<abspath>[^)]+)\))?(?: binproviders: (?P<providers>.+))?$",
        text,
    )
    if not match:
        return None

    rendered = Text()
    rendered.append("Binary requested: ", style="grey62")
    rendered.append(match.group("name"), style="bold cyan")

    abspath = match.group("abspath")
    if abspath:
        rendered.append(" (", style="grey50")
        rendered.append(abspath, style="green")
        rendered.append(")", style="grey50")

    providers = match.group("providers")
    if providers:
        rendered.append(" binproviders: ", style="grey62")
        rendered.append(providers, style="yellow")

    return rendered


def _format_install_output(text: str):
    text = _compact_output(_flatten_output(_humanize_special_output(text)).replace('"', ""), limit=220)
    special = _format_binary_requested_output(text)
    if special is not None:
        return special
    return REPR_HIGHLIGHTER(text)


def _format_table_output(text: str, *, flatten: bool) -> Text:
    return _format_table_output_cached(text, flatten=flatten).copy()


@lru_cache(maxsize=2048)
def _format_table_output_cached(text: str, *, flatten: bool) -> Text:
    text = _humanize_special_output(text)
    text = (_flatten_output(text) if flatten else text).replace('"', "")
    special = _format_binary_requested_output(text)
    if special is not None:
        return special
    rendered = REPR_HIGHLIGHTER(text)
    return rendered if isinstance(rendered, Text) else Text(str(rendered))


def _record_muted_style(record: VisibleRecord) -> str | None:
    if _record_status(record) in ("noresult", "noresults", "skipped"):
        return "dim"
    return None


def _record_is_background(record: VisibleRecord) -> bool:
    return ".bg" in _record_hook_name(record)


def _record_status_style(record: VisibleRecord) -> str:
    status = _record_status(record)
    if status == "started" and _record_is_background(record):
        return BG_STARTED_STYLE
    return STATUS_STYLES.get(status, "white")


def _record_status_label(record: VisibleRecord) -> str:
    status = _record_status(record)
    if status == "started" and _record_is_background(record):
        return "running"
    return status


def _format_archive_result_line(ar: ArchiveResult) -> str:
    hook_name = escape(ar.hook_name or "-")
    status = escape(_record_status_label(ar))
    output = escape(_compact_output(_normalize_archive_result_output(ar.output_str or ar.error or "")))
    status_style = _record_status_style(ar)
    muted_style = _record_muted_style(ar)
    line = f"[dim]{'ArchiveResult':<13}[/dim] [cyan]{hook_name:<40}[/cyan] [{status_style}]{status:<10}[/{status_style}]"
    if output:
        line += f" [{muted_style}]{output}[/{muted_style}]" if muted_style else f" {output}"
    return line


def _format_install_status(label: str, *, ok: bool) -> str:
    style = "green" if ok else "red"
    if ok and label == "BinaryRequested":
        icon = "⬇️"
    else:
        icon = "✅" if ok else "❌"
    return f"[{style}]{label} {icon}[/{style}]"


def _record_type_name(record: VisibleRecord) -> str:
    if isinstance(record, _LiveProcessRecord):
        return "Process"
    return type(record).__name__


def _format_plugin_list(values: list[str]) -> str:
    return ", ".join(values) if values else "-"


def _format_plugin_badges(values: list[str], *, style: str) -> str:
    if not values:
        return "[bright_black]-[/bright_black]"
    return ", ".join(f"[{style}]{value}[/{style}]" for value in values)


def _plugin_info(plugin: Plugin) -> str:
    info_parts: list[str] = []
    title = plugin.config.title.strip()
    description = plugin.config.description.strip()

    if title and title.lower() != plugin.name.lower():
        info_parts.append(title)
    if description:
        info_parts.append(description)

    return _compact_output(" | ".join(info_parts), limit=180) if info_parts else "-"


def _advance_progress(progress: Progress, task_id: TaskID, description: str, *, headroom: int = 1) -> None:
    task = progress.tasks[task_id]
    if task.total is not None and task.completed >= task.total:
        progress.update(task_id, total=max(task.total + 1, task.completed + max(headroom, 1)))
    progress.update(task_id, advance=1, description=description)


def _progress_hook_description(hook_name: str | None) -> str:
    if not hook_name:
        return "[cyan]Running plugins...[/cyan]"
    return f"[cyan]{escape(hook_name)}[/cyan]"


def _latest_active_hook_name(active_row_keys: list[str], live_results: Mapping[str, VisibleRecord]) -> str | None:
    for row_key in reversed(active_row_keys):
        current = live_results.get(row_key)
        if isinstance(current, _LiveProcessRecord):
            return current.hook_name
    return None


def _run_with_debug_bus_log(bus, *, debug: bool, func: Callable[[], T]) -> T:
    try:
        return func()
    finally:
        if debug:
            bus.log_tree()


def _resolve_requested_plugins(plugin_names: tuple[str, ...], all_plugins: Mapping[str, Plugin]) -> list[Plugin]:
    requested: list[Plugin] = []
    for requested_name in plugin_names:
        match = next(
            (plugin for name, plugin in all_plugins.items() if name.lower() == requested_name.lower()),
            None,
        )
        if match is not None:
            requested.append(match)
    return requested


def _plugin_enabled_for_install(
    plugin: Plugin,
    *,
    initial_user_env: dict[str, object] | None = None,
    initial_derived_env: dict[str, object] | None = None,
) -> bool:
    if plugin.enabled_key not in plugin.config.properties:
        return True
    initial_user_env = initial_user_env or get_initial_env()
    plugin_config = PluginEnv.from_config(
        _load_plugin_config_model(
            plugin,
            user_env=initial_user_env,
            derived_env=initial_derived_env or {},
        ),
        run_output_dir=Path.cwd(),
    )
    return bool(plugin_config[plugin.enabled_key])


def _count_install_requests(catalog: PluginCatalog) -> int:
    seen: set[str] = set()
    initial_user_env = get_initial_env()
    initial_derived_env: dict[str, object] = {}
    for plugin in get_install_plugins(catalog):
        if not any(
            _plugin_enabled_for_install(
                consumer,
                initial_user_env=initial_user_env,
                initial_derived_env=initial_derived_env,
            )
            for consumer in (plugin, *catalog.binary_consumers(plugin))
        ):
            continue
        for record in get_required_binary_requests(
            plugin,
            plugin.config.required_binaries,
            overrides=initial_user_env,
            derived_overrides=initial_derived_env,
            run_output_dir=Path.cwd(),
        ):
            seen.add(json.dumps(record, sort_keys=True, default=str))
    return len(seen)


def _record_hook_name(record: VisibleRecord) -> str:
    if isinstance(record, ArchiveResult):
        return record.hook_name or "-"
    if isinstance(record, _LiveProcessRecord):
        return record.hook_name or "-"
    if record.hook_name:
        return record.hook_name
    for part in record.cmd:
        name = Path(part).name
        if name.startswith("on_"):
            return Path(name).stem
    return "-"


def _record_plugin_name(record: VisibleRecord) -> str:
    if isinstance(record, ArchiveResult):
        return record.plugin or ""
    if isinstance(record, _LiveProcessRecord):
        return record.plugin or ""
    return record.plugin or ""


def _render_hook_name_cell(record: VisibleRecord) -> Text:
    cell = _render_hook_name_cell_cached(
        _record_hook_name(record),
        _record_plugin_name(record).strip(),
    ).copy()
    if isinstance(record, _LiveProcessRecord) and record.phase == "Resolve" and ":" in cell.plain:
        cell.stylize("bright_green", 0, cell.plain.index(":"))
    return cell


@lru_cache(maxsize=1024)
def _render_hook_name_cell_cached(hook_name: str, plugin_name: str) -> Text:
    text = Text(hook_name)

    match = re.match(r"^(on_)([A-Za-z]+)(__)(\d{2})(.*)$", hook_name)
    if match:
        on_prefix, event_name, separator, order, rest = match.groups()
        text.stylize("grey50", 0, len(on_prefix))
        text.stylize("bold cyan", len(on_prefix), len(on_prefix) + len(event_name))
        sep_start = len(on_prefix) + len(event_name)
        text.stylize("grey50", sep_start, sep_start + len(separator))
        order_start = sep_start + len(separator)
        text.stylize("bold magenta", order_start, order_start + len(order))

        rest_offset = order_start + len(order)
        for token, style in (
            (".finite", "green"),
            (".daemon", "yellow"),
            (".bg", "blue"),
        ):
            start = rest.find(token)
            if start >= 0:
                text.stylize(style, rest_offset + start, rest_offset + start + len(token))

    if plugin_name and plugin_name != "-":
        for match in re.finditer(re.escape(plugin_name), hook_name, flags=re.IGNORECASE):
            text.stylize("bold blue", match.start(), match.end())

    for token, style in (
        ("install", "bright_green"),
        ("launch", "bright_yellow"),
        ("wait", "bright_red"),
    ):
        for match in re.finditer(token, hook_name, flags=re.IGNORECASE):
            text.stylize(style, match.start(), match.end())

    return text


def _record_phase(record: VisibleRecord) -> str:
    if isinstance(record, _LiveProcessRecord):
        return record.phase or ""
    return ""


def _record_status(record: VisibleRecord) -> str:
    if isinstance(record, ArchiveResult):
        return record.status or "-"
    if isinstance(record, _LiveProcessRecord):
        return record.status or "-"
    if record.status:
        return record.status
    if record.exit_code is None:
        return "started"
    return "succeeded" if record.exit_code == 0 else "failed"


def _record_output_size(record: VisibleRecord) -> int:
    if isinstance(record, (ArchiveResult, _LiveProcessRecord)):
        output_files = record.output_files
    else:
        output_files = []
    return sum(output_file.size for output_file in output_files)


@lru_cache(maxsize=2048)
def _format_output_size(size: int) -> str:
    if size <= 0:
        return "-"
    units = ("B", "KB", "MB", "GB", "TB")
    value = float(size)
    unit = units[0]
    for unit in units:
        if value < 1024 or unit == units[-1]:
            break
        value /= 1024
    if unit == "B":
        return f"{int(value)}{unit}"
    if unit == "KB":
        rounded_kb = round(value)
        if rounded_kb < 1000:
            return f"{rounded_kb}KB"
        value /= 1024
        unit = "MB"
    return f"{value:.1f}".rstrip("0").rstrip(".") + unit


def _render_output_size_cell(size: int, *, muted_style: str | None = None) -> Text:
    label = _format_output_size(size)
    if size <= 0:
        return Text(label, style=muted_style or "")
    if size < SIZE_GREEN_MAX:
        return Text(label, style=SIZE_GREEN_STYLE)
    if size < SIZE_YELLOW_MAX:
        return Text(label, style=SIZE_YELLOW_STYLE)
    if size < SIZE_ORANGE_MAX:
        return Text(label, style=SIZE_ORANGE_STYLE)
    if size < SIZE_FLASHING_MIN:
        return Text(label, style=SIZE_RED_STYLE)
    return Text(label, style=SIZE_FLASHING_STYLE)


def _record_output(record: VisibleRecord) -> str:
    if isinstance(record, ArchiveResult):
        if record.status == "failed":
            return record.error or _normalize_archive_result_output(record.output_str) or ""
        return _normalize_archive_result_output(record.output_str) or record.error or ""
    if isinstance(record, _LiveProcessRecord):
        if record.output:
            if record.final_output_is_archive_result:
                return _normalize_archive_result_output(record.output)
            return record.output
        if record.status == "failed":
            return f"exit={record.exit_code}" if record.exit_code is not None else "failed"
        return ""
    if record.stderr.strip():
        return _abbreviate_home_paths(record.stderr.strip())
    if record.stdout.strip():
        return _abbreviate_home_paths(record.stdout.strip())
    if _record_status(record) == "failed":
        return f"exit={record.exit_code}" if record.exit_code is not None else "failed"
    return ""


def _normalize_archive_result_output(text: str) -> str:
    stripped = text.strip()
    if not stripped or "\n" in stripped:
        return _abbreviate_home_paths(text)
    path = Path(stripped)
    if not path.is_absolute():
        return _abbreviate_home_paths(text)
    try:
        return _abbreviate_home_paths(os.path.relpath(str(path), Path.cwd()))
    except (OSError, ValueError):
        return _abbreviate_home_paths(text)


def _render_record_output(record: VisibleRecord) -> str:
    # This column answers "what is happening / what did I get?", not "show the
    # entire log". A multiline error/result would push other hooks and the Ctrl+C
    # prompt off screen. Apply the same one-line budget to EVERY status and record
    # type; retain full diagnostics in Process records and the hook log files.
    return _compact_output(_humanize_special_output(_record_output(record)))


def _render_record_output_cell(record: VisibleRecord, *, muted_style: str | None = None) -> Text:
    cell = _format_table_output(_render_record_output(record), flatten=True)
    # Flattening removes explicit newlines; no_wrap also prevents a long path or
    # diagnostic from expanding into several terminal rows at narrow widths.
    cell.no_wrap = True
    cell.overflow = "ellipsis"
    if muted_style:
        cell.stylize(muted_style)
    return cell


def _format_install_failure_label(record: VisibleRecord) -> str:
    plugin = record.plugin if isinstance(record, (ArchiveResult, _LiveProcessRecord)) else (record.plugin or "-")
    return f"{plugin} / {_record_hook_name(record)}"


def _record_start_ts(record: VisibleRecord) -> str | None:
    if isinstance(record, ArchiveResult):
        return record.start_ts
    return record.started_at


def _record_end_ts(record: VisibleRecord) -> str | None:
    if isinstance(record, ArchiveResult):
        return record.end_ts
    return record.ended_at


def _record_timeout(record: VisibleRecord, default_timeout_seconds: int) -> int:
    if isinstance(record, ArchiveResult):
        return default_timeout_seconds
    return record.timeout


def _record_key(record: VisibleRecord) -> str:
    if isinstance(record, ArchiveResult):
        return record.hook_name or record.id
    return record.id


def _phase_label_for_event(bus, event) -> str:
    phase_names = {
        "CrawlSetupEvent": "CrawlSetup",
        "SnapshotEvent": "Snapshot",
        "SnapshotCleanupEvent": "SnapshotCleanup",
        "CrawlCleanupEvent": "CrawlCleanup",
    }
    current = event
    checked_ids: set[str] = set()
    while current is not None:
        label = phase_names.get(type(current).__name__)
        if label:
            return label
        parent_id = current.event_parent_id
        if not parent_id or parent_id in checked_ids:
            break
        checked_ids.add(parent_id)
        current = bus.event_history.get_event(parent_id)

    return ""


def _format_elapsed(start_ts: str | None, end_ts: str | None, timeout_seconds: int, *, now: datetime | None = None) -> str:
    if not start_ts:
        return "-"

    start = _parse_iso_datetime(start_ts)
    if start is None:
        return "-"

    if end_ts:
        end = _parse_iso_datetime(end_ts)
        if end is None:
            end = now or datetime.now(start.tzinfo or UTC)
    else:
        end = now or datetime.now(start.tzinfo or UTC)

    if start.tzinfo is None and end.tzinfo is not None:
        start = start.replace(tzinfo=end.tzinfo)
    elif start.tzinfo is not None and end.tzinfo is None:
        end = end.replace(tzinfo=start.tzinfo)

    elapsed = max(0.0, (end - start).total_seconds())
    return f"{elapsed:.1f}s/{timeout_seconds}s"


@lru_cache(maxsize=2048)
def _parse_iso_datetime(value: str) -> datetime | None:
    try:
        return datetime.fromisoformat(value)
    except ValueError:
        return None


def _build_archive_results_table(
    results: list[VisibleRecord],
    *,
    timeout_seconds: int,
    now: datetime | None = None,
    show_header: bool = True,
    stream: bool = False,
    max_width: int | None = None,
) -> Table:
    table = Table(
        show_header=show_header,
        header_style="bold",
        box=None if stream else box.HEAVY_HEAD,
        show_edge=not stream,
        pad_edge=not stream,
        expand=True,
        width=max_width,
    )
    table.add_column("Currently Running", min_width=36, ratio=3, no_wrap=True, overflow="ellipsis")
    if not stream:
        table.add_column("Phase", width=15, no_wrap=True)
    table.add_column("Status", width=10, no_wrap=True)
    table.add_column("Size", width=8, no_wrap=True, justify="right")
    table.add_column("Elapsed", width=13 if stream else 15, no_wrap=True)
    table.add_column("Output", min_width=30 if stream else 40, ratio=4, no_wrap=True, overflow="ellipsis")

    for record in results:
        status = escape(_record_status_label(record))
        status_style = _record_status_style(record)
        muted_style = _record_muted_style(record)
        elapsed = escape(
            _format_elapsed(
                _record_start_ts(record),
                _record_end_ts(record),
                _record_timeout(record, timeout_seconds),
                now=now,
            ),
        )
        output_size = _render_output_size_cell(_record_output_size(record), muted_style=muted_style)
        output = _render_record_output_cell(record, muted_style=muted_style if _render_record_output(record) else None)
        row: list[str | Text] = [
            _render_hook_name_cell(record),
        ]
        if not stream:
            row.append(escape(_record_phase(record)))
        row.extend(
            [
                Text(status, style=status_style),
                output_size,
                f"[{muted_style}]{elapsed}[/{muted_style}]" if muted_style else elapsed,
                output,
            ],
        )
        table.add_row(*row)

    return table


class _LiveStatusView:
    def __init__(
        self,
        results: dict[str, VisibleRecord],
        processes: Mapping[str, ProcessStartedEvent],
        progress: Progress,
        timeout_seconds: int,
    ) -> None:
        self.processes = processes
        self.results = results
        self.progress = progress
        self.timeout_seconds = timeout_seconds

    def __rich_console__(self, console, options):
        # Resuming a prompt can redraw before the stopped hook finishes
        # saving its logs. Only show running processes here. Completion will
        # still print the final record once the write finishes.
        running = [
            row for key, row in self.results.items() if key not in self.processes or self.processes[key].subprocess.returncode is None
        ]
        if running:
            yield Group(
                _build_archive_results_table(
                    running,
                    timeout_seconds=self.timeout_seconds,
                    now=datetime.now(UTC),
                    stream=True,
                    max_width=options.max_width,
                ),
                self.progress,
            )
            return
        yield self.progress


class LiveBusUI:
    """Present hook progress and results without changing the hook protocol.

    Historical trap: background hooks gained a first-stdout readiness boundary
    (abx-plugins 1ff2e065 / abx-dl 8701183e). The older stdout-first completion
    fallback then mistook "started" for the final result and hid later stderr
    diagnostics. Readiness is a scheduling signal, not a display-priority rule.
    Keep channel provenance until choosing the summary; neither merging streams
    nor whichever event happened to be delivered last preserves their meaning.

    Running rows answer "what is it doing now?"; completed rows answer "what
    did I get, or why did it fail?". The handlers below spell out their different
    precedence rules. All paths share a one-physical-line Output cell so one noisy
    hook cannot displace other hooks or the interactive cancellation prompt.
    """

    def __init__(
        self,
        bus,
        *,
        total_hooks: int,
        timeout_seconds: int,
        ui_console: Console | None = None,
        interactive_tty: bool = True,
    ) -> None:
        self.bus = bus
        self.total_hooks = total_hooks
        self.timeout_seconds = timeout_seconds
        self.ui_console = ui_console or console
        self.interactive_tty = interactive_tty
        self.live_results: dict[str, VisibleRecord] = {}
        self.streamed_header = False
        self.pending_binary_rows: dict[str, deque[str]] = defaultdict(deque)
        self.completed_binary_request_ids: set[str] = set()
        self.binary_request_finalizers: set[asyncio.Task[None]] = set()
        self.row_key_by_event_id: dict[str, str] = {}
        self.process_event_by_row_key: dict[str, ProcessStartedEvent] = {}
        self.active_row_keys: list[str] = []
        self.process_row_num = 0
        self.binary_row_num = 0
        self.last_live_refresh = 0.0
        self.paused = False
        self.aborting = False

        if self.interactive_tty:
            self.progress = Progress(
                SpinnerColumn(),
                TextColumn("[progress.description]{task.description}"),
                BarColumn(),
                TaskProgressColumn(),
                console=self.ui_console,
                transient=False,
            )
            self.status_view = _LiveStatusView(self.live_results, self.process_event_by_row_key, self.progress, timeout_seconds)
            self.task_id = self.progress.add_task(_progress_hook_description(None), total=total_hooks)
            self.live = Live(
                self.status_view,
                console=self.ui_console,
                auto_refresh=False,
                refresh_per_second=2,
                transient=True,
                vertical_overflow="visible",
            )
        else:
            self.progress = None
            self.status_view = None
            self.task_id = None
            self.live = None

        for event_cls, handler in (
            (ProcessStartedEvent, self.on_ProcessStartedEvent),
            (ProcessStdoutEvent, self.on_ProcessStdoutEvent),
            (ProcessStderrEvent, self.on_ProcessStdoutEvent),
            (BinaryRequestEvent, self.on_BinaryRequestEvent),
            (BinaryEvent, self.on_BinaryEvent),
            (ArchiveResultEvent, self.on_ArchiveResultEvent),
            (ProcessCompletedEvent, self.on_ProcessCompletedEvent),
            (CrawlPauseEvent, self.on_CrawlPauseEvent),
            (CrawlAbortEvent, self.on_CrawlControlEvent),
            (CrawlResumeAndRetryEvent, self.on_CrawlControlEvent),
            (CrawlResumeAndSkipEvent, self.on_CrawlControlEvent),
        ):
            self.bus.on(event_cls, handler)

    def __enter__(self):
        if self.live is not None:
            self.live.__enter__()
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        pending_finalizers = tuple(self.binary_request_finalizers)
        for finalizer in pending_finalizers:
            finalizer.cancel()
        if pending_finalizers and not pending_finalizers[0].get_loop().is_running():
            pending_finalizers[0].get_loop().run_until_complete(asyncio.gather(*pending_finalizers, return_exceptions=True))
        if self.live is not None:
            self.live.__exit__(exc_type, exc, tb)

    def set_paused(self, paused: bool) -> None:
        if self.live is None or self.status_view is None or self.paused == paused:
            return
        self.paused = paused
        if paused and self.live.is_started:
            self.live.stop()
            return
        if not paused:
            self.live.update(self.status_view, refresh=True)
        if not paused and not self.live.is_started:
            self.live.start(refresh=True)
            self.last_live_refresh = 0.0
            self.live.refresh()

    def show_interrupt_prompt(self, hook_name: str) -> bool:
        from .services.process_service import interrupted_hook_prompt_text

        if self.live is None or not self.ui_console.is_terminal or self.ui_console.is_dumb_terminal:
            # A TTY can accept input without supporting Rich cursor rendering
            # (TERM=dumb, for example). Live.refresh may deliberately emit no
            # frame there. Never claim the prompt was shown and then wait for
            # invisible input: the terminal reader must print plain text instead.
            return False
        self.paused = True
        self.live.update(Text(interrupted_hook_prompt_text(hook_name)), refresh=False)
        if not self.live.is_started:
            self.live.start(refresh=True)
        else:
            self.live.refresh()
        return True

    def print_intro(self, *, url: str, output_dir: Path, plugins_label: str) -> None:
        if not self.interactive_tty:
            self.ui_console.print(
                Text(f"[STARTED] {url} -> {_abbreviate_home_paths(str(output_dir.absolute()))}"),
            )
            return
        self.ui_console.print(f"[bold blue]Downloading:[/bold blue] {url}")
        self.ui_console.print(f"[dim]Output: {_abbreviate_home_paths(str(output_dir.absolute()))}[/dim]")
        self.ui_console.print(f"[dim]Plugins: {plugins_label}[/dim]")
        self.ui_console.print()

    def print_summary(self, *, output_dir: Path, archive_results: list[ArchiveResultEvent]) -> None:
        # Reconciliation can emit a later state for the same result ID after the
        # hook exits. Keep both lifecycle facts in the event stream, but count
        # each result's final state once in either terminal summary.
        archive_results = list({result.id: result for result in archive_results}.values())
        if not self.interactive_tty:
            self.ui_console.print(
                Text(
                    f"[COMPLETED] {sum(1 for result in archive_results if result.status == 'succeeded')} succeeded, "
                    f"{sum(1 for result in archive_results if result.status in ('noresult', 'noresults'))} noresult, "
                    f"{sum(1 for result in archive_results if result.status == 'failed')} failed, "
                    f"{sum(1 for result in archive_results if result.status == 'skipped')} skipped -> "
                    f"{_abbreviate_home_paths(str(output_dir.absolute()))}",
                ),
            )
            return
        self.ui_console.print()
        self.ui_console.print(
            f"[green]{sum(1 for r in archive_results if r.status == 'succeeded')} succeeded[/green], "
            f"[dim]{sum(1 for r in archive_results if r.status in ('noresult', 'noresults'))} noresult[/dim], "
            f"[red]{sum(1 for r in archive_results if r.status == 'failed')} failed[/red], "
            f"[dim]{sum(1 for r in archive_results if r.status == 'skipped')} skipped[/dim]",
        )
        self.ui_console.print(f"[dim]Output: {_abbreviate_home_paths(str(output_dir.absolute()))}[/dim]")

    def _refresh_live(self, *, force: bool = False, min_interval: float = 1.0) -> None:
        if self.live is None or self.paused:
            return
        now = time.monotonic()
        if (now - self.last_live_refresh) < min_interval:
            return
        self.last_live_refresh = now
        self.live.refresh()

    def _print_completed_row(self, record: VisibleRecord) -> None:
        self.ui_console.print(
            _build_archive_results_table(
                [record],
                timeout_seconds=self.timeout_seconds,
                show_header=not self.streamed_header,
                stream=True,
            ),
        )
        self.streamed_header = True

    def _print_started_row(self, record: _LiveProcessRecord) -> None:
        line = Text()
        line.append("[STARTED]", style="green bold")
        line.append(f" {record.phase or '-'} {record.plugin or '-'} {record.hook_name or '-'}")
        self.ui_console.print(line)

    def _match_row_key(
        self,
        event: BinaryRequestEvent | BinaryEvent | ArchiveResultEvent | ProcessCompletedEvent | ProcessStdoutEvent | ProcessStderrEvent,
    ) -> str | None:
        parent_id = event.event_parent_id or ""
        checked_ids: set[str] = set()
        while parent_id and parent_id not in checked_ids:
            checked_ids.add(parent_id)
            if parent_id in self.row_key_by_event_id:
                return self.row_key_by_event_id[parent_id]
            parent_event = self.bus.event_history.get_event(parent_id)
            if parent_event is None:
                break
            parent_id = parent_event.event_parent_id or ""
        binary_name = event.name if isinstance(event, (BinaryRequestEvent, BinaryEvent)) else ""
        if binary_name and self.pending_binary_rows.get(binary_name):
            return self.pending_binary_rows[binary_name][0]
        return None

    def _apply_archive_result(self, row: _LiveProcessRecord, event: ArchiveResultEvent) -> None:
        row.final_status = event.status or row.final_status
        if event.output_files:
            row.output_files = list(event.output_files)
        # A hook's result is more useful than incidental diagnostics: e.g. a
        # saved filename remains the answer even if teardown logs arrive later.
        # Keep error and success summaries separate so a late abnormal exit cannot
        # accidentally present an earlier successful artifact as its explanation.
        row.final_error = event.error or ""
        row.final_output = event.output_str or ""
        if row.final_error or row.final_output:
            row.output = row.final_error or row.final_output
            row.final_output_is_archive_result = bool(row.final_output and not row.final_error)
        if row.ended_at:
            row.status = row.final_status or row.status

    async def on_ProcessStartedEvent(self, event: ProcessStartedEvent) -> None:
        self.process_row_num += 1
        row_key = f"process:{self.process_row_num}"
        self.row_key_by_event_id[event.event_id] = row_key
        if event.event_parent_id:
            self.row_key_by_event_id[event.event_parent_id] = row_key
        self.process_event_by_row_key[row_key] = event
        self.active_row_keys.append(row_key)
        row = _LiveProcessRecord(
            id=row_key,
            plugin=event.plugin_name,
            hook_name=event.hook_name,
            timeout=event.timeout,
            phase=_phase_label_for_event(self.bus, event),
            started_at=event.start_ts or datetime.now(UTC).isoformat(),
            cmd=[event.hook_path, *event.hook_args],
        )
        self.live_results[row_key] = row
        if self.progress is None or self.task_id is None:
            self._print_started_row(row)
            return
        current_task = self.progress.tasks[self.task_id]
        seen_hooks = max(current_task.completed + len(self.active_row_keys), 1)
        self.progress.update(self.task_id, total=seen_hooks)
        self.progress.update(self.task_id, description=_progress_hook_description(event.hook_name))
        self._refresh_live()

    async def on_BinaryRequestEvent(self, event: BinaryRequestEvent) -> None:
        # BinaryService may resolve a cached binary and emit BinaryEvent before
        # this listener receives the request. Do not reopen its completed row.
        if event.event_id in self.completed_binary_request_ids:
            return
        plugin_name = str(event.extra_context.get("plugin_name") or "")
        row_key = self.row_key_by_event_id.get(event.event_id)
        if row_key is None:
            self.binary_row_num += 1
            row_key = f"binary:{self.binary_row_num}"
            self.pending_binary_rows[event.name].append(row_key)
            self.active_row_keys.append(row_key)
        self.row_key_by_event_id[event.event_id] = row_key
        existing = self.live_results.get(row_key)
        row = (
            existing
            if isinstance(existing, _LiveProcessRecord)
            else _LiveProcessRecord(
                id=row_key,
                plugin=plugin_name or "-",
                hook_name=f"resolve:{event.name}",
                timeout=int(event.event_timeout or self.timeout_seconds),
                phase="Resolve",
                started_at=datetime.now(UTC).isoformat(),
            )
        )
        row.plugin = plugin_name or row.plugin
        row.timeout = int(event.event_timeout or self.timeout_seconds)
        row.output = _binary_event_output(event)
        row.status = "started"
        self.live_results[row_key] = row
        finalizer = asyncio.create_task(self._finalize_binary_request_when_done(event, row_key))
        self.binary_request_finalizers.add(finalizer)
        finalizer.add_done_callback(self.binary_request_finalizers.discard)
        if self.progress is None or self.task_id is None:
            # Streamed logs cannot erase a pending lookup once PATH resolves it.
            return
        current_task = self.progress.tasks[self.task_id]
        seen_hooks = max(current_task.completed + len(self.active_row_keys), 1)
        self.progress.update(self.task_id, total=seen_hooks)
        self.progress.update(self.task_id, description=_progress_hook_description(row.hook_name))
        self._refresh_live()

    async def _finalize_binary_request_when_done(self, event: BinaryRequestEvent, row_key: str) -> None:
        try:
            await event.wait(timeout=event.event_timeout)
        except TimeoutError:
            pass
        if event.event_id in self.completed_binary_request_ids:
            return
        self.completed_binary_request_ids.add(event.event_id)
        row = self.live_results.pop(row_key, None)
        if not isinstance(row, _LiveProcessRecord):
            return
        row.ended_at = now_iso()
        row.status = "failed"
        row.output = next(
            (message for result in event.event_results.values() if result.error and (message := str(result.error))),
            f"Binary request did not resolve: {event.name}",
        )
        if row_key in self.active_row_keys:
            self.active_row_keys.remove(row_key)
        if row_key in self.pending_binary_rows[event.name]:
            self.pending_binary_rows[event.name].remove(row_key)
        if not self.pending_binary_rows[event.name]:
            self.pending_binary_rows.pop(event.name, None)
        self._print_completed_row(row)
        if self.progress is not None and self.task_id is not None:
            current_task = self.progress.tasks[self.task_id]
            self.progress.update(self.task_id, total=max(current_task.completed + len(self.active_row_keys), 1))
            _advance_progress(
                self.progress,
                self.task_id,
                _progress_hook_description(_latest_active_hook_name(self.active_row_keys, self.live_results)),
                headroom=len(self.active_row_keys),
            )
            self._refresh_live(force=True)

    async def on_BinaryEvent(self, event: BinaryEvent) -> None:
        if event.event_parent_id in self.completed_binary_request_ids:
            return
        plugin_name = str(event.extra_context.get("plugin_name") or "")
        row_key = self._match_row_key(event)
        if row_key is None:
            self.binary_row_num += 1
            row_key = f"binary:{self.binary_row_num}"
        elif row_key in self.pending_binary_rows[event.name]:
            self.pending_binary_rows[event.name].remove(row_key)
        if not self.pending_binary_rows[event.name]:
            self.pending_binary_rows.pop(event.name, None)
        self.row_key_by_event_id[event.event_id] = row_key
        if event.event_parent_id:
            self.completed_binary_request_ids.add(event.event_parent_id)
            self.row_key_by_event_id[event.event_parent_id] = row_key

        # PATH hits finish the request and advance progress, but leave no
        # permanent row in the capture output.
        row = self.live_results.pop(row_key, None)
        if row_key in self.active_row_keys:
            self.active_row_keys.remove(row_key)
        if event.binprovider != "env":
            hook_name = f"{event.binprovider or 'resolve'}:{event.name}"
            if isinstance(row, _LiveProcessRecord):
                row.hook_name = hook_name
            else:
                row = _LiveProcessRecord(
                    id=row_key,
                    plugin=plugin_name or "-",
                    hook_name=hook_name,
                    timeout=int(event.event_timeout or self.timeout_seconds),
                    phase="Resolve",
                )
            record = _BinaryRecord(
                name=event.name,
                abspath=event.abspath,
                version=event.version,
                plugin=event.binprovider or "-",
                hook_name="-",
                status="installed",
            )
            row.started_at = row.started_at or datetime.now(UTC).isoformat()
            row.ended_at = now_iso()
            row.status = "succeeded"
            row.output = record.display_output
            self._print_completed_row(row)
        if self.progress is None or self.task_id is None:
            return
        current_task = self.progress.tasks[self.task_id]
        self.progress.update(self.task_id, total=max(current_task.completed + len(self.active_row_keys), 1))
        _advance_progress(
            self.progress,
            self.task_id,
            _progress_hook_description(_latest_active_hook_name(self.active_row_keys, self.live_results)),
            headroom=len(self.active_row_keys),
        )
        self._refresh_live(force=True)

    async def on_ArchiveResultEvent(self, event: ArchiveResultEvent) -> None:
        row_key = self._match_row_key(event)
        if row_key is None:
            return
        self.row_key_by_event_id[event.event_id] = row_key
        existing = self.live_results.get(row_key)
        if isinstance(existing, _LiveProcessRecord):
            self._apply_archive_result(existing, event)
            self._refresh_live()

    async def on_ProcessStdoutEvent(self, event: ProcessStdoutEvent | ProcessStderrEvent) -> None:
        """Choose a live summary without confusing protocol data with diagnostics.

        While running: explicit result > latest stderr > latest plain stdout.
        Stderr is where hooks report current activity, PID, connection details,
        warnings and stalls. Stdout can be only an old readiness announcement, so
        receiving another stdout line must not hide useful stderr diagnostics.
        Keep the streams independently: polling order is not a meaningful policy.
        The newest line WITHIN the preferred stream replaces its older message.

        Stdout JSONL is consumed by result services, never displayed verbatim here.
        Explicit results win because they identify what the hook actually produced;
        cleanup chatter must not erase that information. These rules apply to every
        plugin, with no knowledge of hook names, executables or log message text.
        """
        row_key = self._match_row_key(event)
        if row_key is None:
            return
        # Stderr arrives in complete-line chunks so a buffered progress burst
        # costs one bus dispatch. Keep the same newest-diagnostic summary while
        # the process record retains the complete text, including earlier lines.
        lines = event.line.split("\n") if isinstance(event, ProcessStderrEvent) else [event.line]
        line = next((value.strip() for value in reversed(lines) if value.strip() and not value.lstrip().startswith("{")), "")
        if not line and isinstance(event, ProcessStdoutEvent) and (ready := process_ready_record(event.line)):
            line = str(ready.get("output_str") or "").strip()
        if not line:
            return
        existing = self.live_results.get(row_key)
        if isinstance(existing, _LiveProcessRecord):
            if event.event_type == "ProcessStderrEvent":
                existing.latest_stderr = line
            else:
                existing.latest_stdout = line
            if not existing.final_output and not existing.final_error:
                existing.output = existing.latest_stderr or existing.latest_stdout
                self._refresh_live()

    async def on_ProcessCompletedEvent(self, event: ProcessCompletedEvent) -> None:
        row_key = self._match_row_key(event)
        if row_key is None:
            row_key = f"process:completed:{len(self.live_results) + 1}"
        self.row_key_by_event_id[event.event_id] = row_key
        existing = self.live_results.get(row_key)
        row = (
            existing
            if isinstance(existing, _LiveProcessRecord)
            else _LiveProcessRecord(
                id=row_key,
                plugin=event.plugin_name,
                hook_name=event.hook_name,
                timeout=self.timeout_seconds,
                phase=_phase_label_for_event(self.bus, event),
            )
        )
        row.started_at = event.start_ts or row.started_at
        row.ended_at = event.end_ts or now_iso()
        row.exit_code = event.exit_code
        row.output_files = list(event.output_files)
        if event.status == "succeeded":
            for raw_line in event.stdout.split("\n"):
                line = raw_line.strip()
                if not line.startswith("{"):
                    continue
                try:
                    record = json.loads(line)
                except json.JSONDecodeError:
                    continue
                if isinstance(record, dict) and record.get("type") == "ArchiveResult":
                    row.final_status = str(record.get("status") or row.final_status or "")
                    row.final_error = str(record.get("error") or "")
                    row.final_output = str(record.get("output_str") or "")
                    inline_output = row.final_error or row.final_output
                    if inline_output:
                        row.output = inline_output
                        row.final_output_is_archive_result = bool(record.get("output_str"))
        row.status = row.final_status or event.status
        last_non_json_stdout_line = ""
        stdout_lines = event.stdout.split("\n")
        # The first background stdout line releases the scheduler; it is not
        # a completed-result summary. Structured records retain their priority.
        if event.is_background:
            stdout_lines = stdout_lines[1:]
        for raw_line in stdout_lines:
            line = raw_line.strip()
            if line and not line.startswith("{"):
                last_non_json_stdout_line = line
        last_non_json_stderr_line = ""
        for raw_line in event.stderr.splitlines():
            line = raw_line.strip()
            if line and not line.startswith("{"):
                last_non_json_stderr_line = line
        self.live_results[row_key] = row
        process_event = self.process_event_by_row_key.get(row_key)
        if process_event is not None:
            existing_result = await self.bus.find(ArchiveResultEvent, child_of=process_event)
            if isinstance(existing_result, ArchiveResultEvent):
                self._apply_archive_result(row, existing_result)

        # Completion answers a different question from live progress:
        #   clean exit: explicit result > final plain stdout > stderr > exit code
        #   failure: explicit error > stderr > plain stdout > exit code
        # A successful hook's stdout usually describes the result; stderr can be
        # routine teardown, so it must not replace that result. On failure the
        # diagnostic tail is more actionable than an earlier "download started".
        # Background readiness is excluded above because releasing the scheduler
        # says nothing about the eventual result. Do not infer completion from it.
        # Reconcile the ArchiveResult BEFORE choosing this summary: doing it after
        # selection previously replaced a concise line with the whole stderr log.
        if row.status == "failed" or event.exit_code != 0:
            error_lines = [line.strip() for line in row.final_error.splitlines() if line.strip()]
            row.output = (
                (error_lines[-1] if error_lines else "")
                or last_non_json_stderr_line
                or last_non_json_stdout_line
                or f"exit={event.exit_code}"
            )
            row.final_output_is_archive_result = False
        else:
            row.output = row.final_output or last_non_json_stdout_line or last_non_json_stderr_line or f"exit={event.exit_code}"
            row.final_output_is_archive_result = bool(row.final_output)
        if row_key in self.active_row_keys:
            self.active_row_keys.remove(row_key)
        self.live_results.pop(row_key, None)
        # During explicit abort the user already knows why work stopped. Repeating
        # buffered request logs looks like archiving is continuing; report the
        # cancellation instead, without changing durable errors or saved logs.
        if self.aborting and event.exit_code != 0:
            row.output = f"Stopped during crawl abort (exit={event.exit_code})"
            row.final_output_is_archive_result = False
        self._print_completed_row(row)
        if self.progress is None or self.task_id is None:
            return
        current_task = self.progress.tasks[self.task_id]
        self.progress.update(self.task_id, total=max(current_task.completed + len(self.active_row_keys), 1))
        _advance_progress(
            self.progress,
            self.task_id,
            _progress_hook_description(_latest_active_hook_name(self.active_row_keys, self.live_results)),
            headroom=len(self.active_row_keys),
        )
        self._refresh_live(force=True)

    async def on_CrawlPauseEvent(self, event: CrawlPauseEvent) -> None:
        self.set_paused(True)

    async def on_CrawlControlEvent(
        self,
        event: CrawlAbortEvent | CrawlResumeAndRetryEvent | CrawlResumeAndSkipEvent,
    ) -> None:
        if isinstance(event, CrawlAbortEvent) and event.user_initiated:
            from .process_utils import GRACEFUL_SHUTDOWN_TIMEOUT

            message = Text(
                f"Aborting crawl — stopping hooks (up to {GRACEFUL_SHUTDOWN_TIMEOUT:g}s per cleanup phase)… Ctrl+C again to force exit.",
                style="yellow",
            )
            self.paused = True
            self.aborting = True
            if self.live is not None:
                self.live.stop()
            self.ui_console.print(message)
            return
        if event.event_type == "CrawlAbortEvent":
            return
        self.set_paused(False)


@click.group(cls=DefaultGroup, context_settings={"help_option_names": ["-h", "--help"]})
@click.version_option(package_name="abx-dl", message="%(version)s")
@click.pass_context
def cli(ctx):
    """
    Download everything from a URL.

    **Examples:**

        abx-dl 'https://example.com'

        abx-dl --plugins=wget,ytdlp,git 'https://example.com'

        abx-dl --no-install 'https://example.com'

        abx-dl dl 'https://example.com'

        abx-dl plugins

        abx-dl plugins wget ytdlp --install
    """
    ctx.ensure_object(dict)
    catalog = PluginCatalog.discover()
    ctx.obj["catalog"] = catalog
    ctx.obj["config_resolver"] = PluginConfigResolver(catalog)


@cli.command()
@click.option("--quiet", "-q", is_flag=True, help="Only print the abx-dl version number")
@click.pass_context
def version(ctx, quiet: bool):
    """Print the abx-dl version and build metadata."""
    print(LIBRARY_VERSION)
    if quiet:
        return

    commit_hash = _get_commit_hash()
    console.print(
        f"[dark_green]abx-dl[/dark_green] [dark_goldenrod]v{LIBRARY_VERSION}[/dark_goldenrod]",
        f"COMMIT_HASH={commit_hash[:7] if commit_hash else 'unknown'}",
    )
    console.print()
    ctx.invoke(plugins, plugin_names=(), do_install=False, dry_run=False, debug=False)


@cli.command()
@click.argument("url")
@click.option("--plugins", "-p", "plugin_list", help="Comma-separated list of plugins to use")
@click.option(
    "--output",
    "-o",
    "output_types",
    multiple=True,
    help="Output MIME types, categories, or file extensions to select plugins by (e.g. 'video,text/html,pdf,json'); repeatable",
)
@click.option("--dir", "-d", "output_dir", type=click.Path(), help="Output directory")
@click.option("--timeout", "-t", type=int, help="Timeout in seconds")
@click.option("--snapshot-max-size", default="0", help="Maximum per-snapshot size in bytes or units like 45mb / 1gb (0 = unlimited)")
@click.option("--disable", "disable_list", help="Comma-separated list of plugins to force-disable (overrides --plugins and --output)")
@click.option("--dry-run", is_flag=True, help="Enable abxpkg dry-run mode and skip running snapshot hook subprocesses")
@click.option("--no-install", "no_install", is_flag=True, help="Skip plugins with missing dependencies instead of auto-installing")
@click.option("--debug", is_flag=True, help="Print the EventBus tree on exit or abort")
@click.pass_context
def dl(
    ctx,
    url: str,
    plugin_list: str | None,
    output_types: tuple[str, ...],
    output_dir: str | None,
    timeout: int | None,
    disable_list: str | None = None,
    dry_run: bool = False,
    no_install: bool = False,
    debug: bool = False,
    snapshot_max_size: str = "0",
):
    """Download a URL using all enabled plugins.

    By default, missing plugin dependencies are lazily auto-installed as needed.
    Use --no-install to skip plugins with missing dependencies instead.

    **Examples:**

        abx-dl 'https://example.com'

        abx-dl --plugins=wget,ytdlp,git 'https://example.com'

        abx-dl --output=video,text/html 'https://example.com'

        abx-dl --output=html,json,txt,pdf,video 'https://example.com'

        abx-dl -o image -o video -o text/ 'https://example.com'

        abx-dl --disable=chrome,archivedotorg 'https://example.com'

        abx-dl --no-install 'https://example.com'

        abx-dl dl 'https://example.com'

        abx-dl dl --plugins=wget,ytdlp,git 'https://example.com'

        abx-dl dl --output=video,text/html 'https://example.com'

        abx-dl dl --no-install 'https://example.com'
    """
    catalog: PluginCatalog = ctx.obj["catalog"]
    requested = [p.strip().lower() for p in plugin_list.split(",")] if plugin_list else []
    selected = requested or None
    if output_types:
        prefixes = [t.strip() for entry in output_types for t in entry.split(",") if t.strip()]
        output_matched = catalog.matching_output(prefixes)
        if not output_matched:
            raise click.UsageError(f"No plugins found matching output types: {', '.join(prefixes)}")
        selected = list(set(selected or []) | set(output_matched))
    out_path = Path(output_dir) if output_dir else Path.cwd()
    source_checkout_root = _source_checkout_root()
    if source_checkout_root is not None and out_path.expanduser().resolve() == source_checkout_root:
        raise click.UsageError(
            "Refusing to write crawl output into the abx-dl source checkout root. Pass --dir with a path outside the checkout.",
        )
    config_overrides: dict[str, object] = {"CRAWL_DIR": out_path.expanduser().resolve()}
    if timeout:
        config_overrides["TIMEOUT"] = timeout
    try:
        snapshot_max_size_bytes = parse_filesize_to_bytes(snapshot_max_size)
    except ValueError as err:
        raise click.BadParameter(str(err), param_hint="--snapshot-max-size") from err
    if snapshot_max_size_bytes:
        config_overrides["SNAPSHOT_MAX_SIZE"] = snapshot_max_size_bytes
    if dry_run:
        config_overrides["DRY_RUN"] = True
    timeout_value = timeout if timeout else GlobalConfig().TIMEOUT
    timeout_seconds = int(timeout_value)
    stdout_is_tty = sys.stdout.isatty()
    stderr_is_tty = sys.stderr.isatty()
    interactive_tty = sys.stdin.isatty() and (stdout_is_tty or stderr_is_tty)
    ui_console = stderr_console if stderr_is_tty or not stdout_is_tty else console

    disabled = [plugin.strip() for plugin in disable_list.split(",") if plugin.strip()] if disable_list else []
    selected_catalog = catalog.select(selected, disabled_names=disabled)
    user_config = {**get_explicit_user_env(catalog), **config_overrides, "ABX_RUNTIME": "abx-dl"}
    for plugin in catalog.values():
        if plugin.enabled_key not in plugin.config.properties:
            continue
        if plugin.name not in selected_catalog:
            user_config[plugin.enabled_key] = False
        elif plugin.name in requested:
            # Naming a plugin opts into its hook, even when the shipped
            # default is off. Preserve saved switches and environment aliases.
            user_config.setdefault(plugin.enabled_key, True)
    install_timeout = compute_install_phase_timeout(get_install_plugins(selected_catalog), user_config)
    crawl_setup_hooks = get_phase_hooks(selected_catalog, "CrawlSetup")
    snapshot_hooks = get_phase_hooks(selected_catalog, "Snapshot")
    crawl_setup_timeout = compute_phase_timeout(crawl_setup_hooks, user_config)
    snapshot_timeout = compute_phase_timeout(snapshot_hooks, user_config)
    selected = list(selected_catalog)
    total_timeout = install_timeout + crawl_setup_timeout + snapshot_timeout
    # Only the interactive progress bar needs a total. Counting installs
    # resolves every dependency schema a second time before the first hook.
    total_hooks = len(crawl_setup_hooks) + len(snapshot_hooks)
    if interactive_tty:
        total_hooks += _count_install_requests(selected_catalog)
    bus = create_bus(total_timeout=total_timeout)
    live_ui = LiveBusUI(
        bus,
        total_hooks=total_hooks,
        timeout_seconds=timeout_seconds,
        ui_console=ui_console,
        interactive_tty=interactive_tty,
    )
    live_ui.print_intro(
        url=url,
        output_dir=out_path,
        plugins_label=", ".join(selected) if selected else f"all ({len(catalog)} available)",
    )

    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    previous_sigint_handler = signal.getsignal(signal.SIGINT)

    signal_handler_installed = False
    archive_results: list[ArchiveResultEvent] = []
    abort_chosen = False
    try:
        from .services.process_service import ProcessService

        def mark_abort_chosen() -> None:
            nonlocal abort_chosen
            abort_chosen = True

        def on_sigint() -> None:
            nonlocal abort_chosen
            if abort_chosen or owned_process_service.abort_requested:
                # The user already chose whole-crawl abort. A further Ctrl+C
                # means bypass graceful hook cleanup now, including Chrome's
                # normal profile-flush grace. Only this download's hook groups
                # and child installs are killed; the shell and other jobs are
                # outside the service's ownership boundary.
                os.write(sys.stderr.fileno(), b"\n[!] Forcing aborted crawl to exit now.\n")
                owned_process_service.force_kill_owned_processes()
                os._exit(130)
            if owned_process_service.interrupt_in_progress:
                # A second signal while the prompt is pending selects abort.
                # Record that decision synchronously so the very next signal
                # can force exit before async CrawlAbortEvent dispatch runs.
                abort_chosen = True

            # The shared controller decides first interrupt vs abort. Keeping a
            # second counter here drifted from background/process lifecycle and
            # made standalone and supervised runners behave differently.
            async def emit_control_event() -> None:
                await bus.emit(CrawlPauseEvent()).now()

            loop.create_task(emit_control_event())

        async def on_CrawlPromptEvent(event: CrawlPromptEvent) -> Literal["abort", "retry", "skip"]:
            hook_name = event.hook_name
            rendered = live_ui.show_interrupt_prompt(hook_name)
            choice = (
                await ProcessService.read_interrupt_choice(
                    hook_name,
                    render=not rendered,
                    is_active=lambda: not live_ui.aborting,
                    on_abort=mark_abort_chosen,
                )
                or "abort"
            )
            if choice == "abort":
                # Also cover an inactive/closed prompt that defaulted to abort.
                mark_abort_chosen()
            return choice

        # The terminal owns SIGINT and must be able to kill only its own
        # process tree, even while the bus is busy handling the first signal.
        bus.on(CrawlPromptEvent, on_CrawlPromptEvent)
        owned_process_service = ProcessService(
            bus,
            emit_jsonl=not stdout_is_tty,
            interactive_tty=interactive_tty,
        )
        loop.add_signal_handler(
            signal.SIGINT,
            on_sigint,
        )
        signal_handler_installed = True
        with live_ui:
            aborted = False
            download_task = loop.create_task(
                download(
                    url,
                    selected_catalog,
                    out_path,
                    auto_install=not no_install,
                    config=user_config,
                    emit_jsonl=not stdout_is_tty,
                    interactive_tty=interactive_tty,
                    process_service=owned_process_service,
                    bus=bus,
                ),
            )
            try:
                loop.run_until_complete(asyncio.shield(download_task))
            except KeyboardInterrupt:
                aborted = True
                loop.run_until_complete(asyncio.gather(download_task, return_exceptions=True))
            finally:
                aborted_events = loop.run_until_complete(bus.filter(CrawlAbortEvent, past=True, future=False))
                aborted = aborted or bool(aborted_events)
                if debug:
                    bus.log_tree()
                try:
                    loop.run_until_complete(owned_process_service.stop())
                    loop.run_until_complete(bus.wait_until_idle())
                    archive_results = loop.run_until_complete(bus.filter(ArchiveResultEvent, past=True, future=False))
                finally:
                    loop.run_until_complete(bus.destroy(clear=False))
    finally:
        if signal_handler_installed:
            loop.remove_signal_handler(signal.SIGINT)
        signal.signal(signal.SIGINT, previous_sigint_handler)
        asyncio.set_event_loop(None)
        loop.close()

    if aborted:
        # The live hook table is transient. Depending on terminal redraw timing,
        # its per-hook cancellation row may be cleared before Click renders the
        # final abort exception. Keep one durable confirmation after cleanup.
        click.echo("Stopped during crawl abort")
        raise click.Abort()
    live_ui.print_summary(output_dir=out_path, archive_results=archive_results)


class _BinaryRecord:
    """Lightweight record for displaying binary install results in the CLI."""

    def __init__(
        self,
        *,
        name: str,
        abspath: str,
        plugin: str,
        hook_name: str,
        status: str,
        version: str = "",
        error: str = "",
        order: int = 0,
    ) -> None:
        self.name = name
        self.abspath = abspath
        self.plugin = plugin
        self.hook_name = hook_name
        self.status = status
        self.version = version
        self.error = error
        self.order = order

    @property
    def display_output(self) -> str:
        if self.error:
            return self.error
        parts = []
        if self.abspath:
            # abxpkg links PATH tools into env/bin. Show their source without
            # changing the executable path used by the hooks.
            parts.append(os.path.realpath(self.abspath) if self.plugin == "env" else self.abspath)
        if self.version:
            parts.append(self.version)
        if not parts:
            parts.append(self.name)
        return " ".join(parts)


@dataclass
class _InstallRow:
    kind: str
    name: str
    plugin: str = "-"
    hook_name: str = "-"
    output: str = ""
    providers: tuple[str, ...] = ()
    related_names: tuple[str, ...] = ()
    failure_output: str = ""
    failure_details: str = ""
    provider_failure: bool = False
    ok: bool = True


def _binary_event_output(event: BinaryRequestEvent) -> str:
    output = f"Binary requested: {event.name}"
    if event.binproviders:
        binproviders = ",".join(event.binproviders) if isinstance(event.binproviders, list) else event.binproviders
        output += f" binproviders: {binproviders}"
    return output


def _filter_install_rows(rows: list[_InstallRow], visible_plugins: set[str], resolved_names: set[str] | None = None) -> list[_InstallRow]:
    visible_binaries = {row.name for row in rows if row.kind == "BinaryRequested" and row.plugin.lower() in visible_plugins}
    resolved_names = resolved_names or set()
    filtered: list[_InstallRow] = []

    for row in rows:
        if row.provider_failure and row.related_names and all(name in resolved_names for name in row.related_names):
            continue
        if not row.ok:
            filtered.append(row)
            continue
        if row.kind == "BinaryRequested" and row.plugin.lower() in visible_plugins:
            filtered.append(row)
            continue
        if row.kind == "Binary" and (not visible_binaries or row.name in visible_binaries):
            filtered.append(row)

    return filtered


def _build_install_table(rows: list[_InstallRow]) -> Table:
    table = Table(title="Install Results")
    table.add_column("Plugin", style="cyan")
    table.add_column("Hook")
    table.add_column("Status", no_wrap=True, min_width=18)
    table.add_column("Output", no_wrap=True, overflow="ellipsis")
    for row in rows:
        table.add_row(
            row.plugin,
            row.hook_name,
            _format_install_status(row.kind, ok=row.ok),
            _format_install_output(row.output),
        )
    return table


def _run_plugin_install(
    selected: PluginCatalog,
    *,
    visible_plugins: set[str] | None = None,
    label_plugins: list[str] | tuple[str, ...] | None = None,
    debug: bool = False,
    dry_run: bool = False,
) -> int:
    console.print(f"[bold]Installing plugin dependencies for {', '.join(label_plugins or sorted(selected))}...[/bold]\n")

    visible_plugins = {name.lower() for name in (visible_plugins or selected)}
    rows: list[_InstallRow] = []
    installed_names: set[str] = set()
    request_rows_by_name: dict[str, list[_InstallRow]] = {}
    selected_plugin_config = {plugin.enabled_key: True for plugin in selected.values() if plugin.enabled_key in plugin.config.properties}
    if dry_run:
        selected_plugin_config["DRY_RUN"] = True
    user_config = {**get_explicit_user_env(selected), **selected_plugin_config, "ABX_RUNTIME": os.environ.get("ABX_RUNTIME", "abx-dl")}
    install_timeout = compute_install_phase_timeout(get_install_plugins(selected), user_config)
    bus = create_bus(total_timeout=install_timeout)
    live = None

    async def on_BinaryRequestEvent(event: BinaryRequestEvent) -> None:
        plugin_name = str(event.extra_context.get("plugin_name") or "")
        hook_name = str(event.extra_context.get("hook_name") or "")
        binproviders = ",".join(event.binproviders) if isinstance(event.binproviders, list) else event.binproviders
        row = _InstallRow(
            kind="BinaryRequested",
            name=event.name,
            plugin=plugin_name or "-",
            hook_name=hook_name or "-",
            output=_binary_event_output(event),
            providers=tuple(provider.strip() for provider in str(binproviders).split(",") if provider.strip() and provider.strip() != "*"),
            related_names=(event.name,),
        )
        rows.append(row)
        request_rows_by_name.setdefault(row.name, []).append(row)
        if live is not None:
            live.update(_build_install_table(_filter_install_rows(rows, visible_plugins, installed_names)), refresh=True)

    async def on_BinaryEvent(event: BinaryEvent) -> None:
        plugin_name = str(event.extra_context.get("plugin_name") or "")
        hook_name = str(event.extra_context.get("hook_name") or "")
        record = _BinaryRecord(
            name=event.name,
            abspath=event.abspath,
            version=event.version,
            plugin=event.binprovider or "-",
            hook_name="-",
            status="installed",
        )
        row = _InstallRow(
            kind="Binary",
            name=event.name,
            plugin=plugin_name or record.plugin,
            hook_name=hook_name or "-",
            output=record.display_output,
            related_names=(event.name,),
        )
        rows.append(row)
        installed_names.add(event.name)
        if live is not None:
            live.update(_build_install_table(_filter_install_rows(rows, visible_plugins, installed_names)), refresh=True)

    bus.on(BinaryRequestEvent, on_BinaryRequestEvent)
    bus.on(BinaryEvent, on_BinaryEvent)

    with TemporaryDirectory(prefix="abx-dl-install-") as temp_dir:
        live_enabled = console.is_terminal
        live_cm = Live(_build_install_table([]), console=console, refresh_per_second=8) if live_enabled else nullcontext()
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        try:
            with live_cm as active_live:
                live = active_live
                _run_with_debug_bus_log(
                    bus,
                    debug=debug,
                    func=lambda: loop.run_until_complete(
                        install_plugins(
                            selected,
                            config=user_config,
                            output_dir=Path(temp_dir),
                            emit_jsonl=False,
                            bus=bus,
                        ),
                    ),
                )
        finally:
            asyncio.set_event_loop(None)
            loop.close()

    for name, request_rows in request_rows_by_name.items():
        if name in installed_names:
            continue
        for row in request_rows:
            if not row.ok:
                continue
            row.ok = False
            row.output = row.failure_output or f"Requested binary not resolved: {name}"
            row.failure_details = row.failure_details or row.output
    failed_request_rows = [row for request_rows in request_rows_by_name.values() for row in request_rows if not row.ok]
    rows = _filter_install_rows(rows, visible_plugins, installed_names)

    if rows:
        if not live_enabled:
            console.print(_build_install_table(rows))
    else:
        console.print("[yellow]No required binaries declared for the selected plugins.[/yellow]")

    if failed_request_rows:
        console.print("\n[bold red]Failure details:[/bold red]")
        for row in failed_request_rows:
            console.print(f"\n[bold cyan]{row.plugin} / {row.hook_name}[/bold cyan]")
            # Piped diagnostics must preserve complete paths, even when a
            # path exceeds Rich's default width for redirected output.
            console.print(escape(row.failure_details or row.output), soft_wrap=not console.is_terminal)
        console.print(f"\n[bold red]❌ {len(failed_request_rows)} install step(s) failed.[/bold red]")
        return 1

    console.print("\n[bold green]Done![/bold green]")
    return 0


@cli.command()
@click.argument("plugin_names", nargs=-1)
@click.option("--install", "-i", "do_install", is_flag=True, help="Install plugin dependencies")
@click.option("--dry-run", is_flag=True, help="Enable abxpkg dry-run mode during --install")
@click.option("--debug", is_flag=True, help="Print the EventBus tree on exit or abort when used with --install")
@click.pass_context
def plugins(ctx, plugin_names: tuple[str, ...], do_install: bool, dry_run: bool, debug: bool):
    """Check and show info for plugins. Optionally install dependencies.

    **Examples:**

        abx-dl plugins                           # check + show info for all plugins

        abx-dl plugins wget ytdlp git            # check + show info for these plugins

        abx-dl plugins --install                 # install all plugins

        abx-dl plugins --install wget ytdlp git  # install only these plugins
    """
    catalog: PluginCatalog = ctx.obj["catalog"]
    resolver: PluginConfigResolver = ctx.obj["config_resolver"]
    resolved_sections = get_initial_env(resolver=resolver)
    resolved_plugins = {name: resolved_sections.get(f"plugins/{name}", {}) for name in catalog}
    enabled_plugins = catalog.select(resolver.enabled_plugin_names(resolved=resolved_plugins))
    enabled_plugin_set = set(enabled_plugins)

    # Filter to selected plugins if specified (resolves required_plugins dependencies)
    if plugin_names:
        selected = catalog.select(plugin_names)
        visible_plugins = {name.lower() for name in plugin_names if name.lower() in {key.lower() for key in catalog}}
        not_found = [n for n in plugin_names if n.lower() not in {k.lower() for k in catalog}]
        if not_found:
            console.print(f"[yellow]Warning: Unknown plugins: {', '.join(not_found)}[/yellow]")
        if not selected:
            console.print("[red]No valid plugins specified.[/red]")
            console.print(f"[dim]Available: {', '.join(sorted(catalog))}[/dim]")
            return
    else:
        selected = catalog.select()
        visible_plugins = set(enabled_plugins)

    if do_install:
        install_selected = (
            selected if plugin_names else PluginCatalog({name: plugin for name, plugin in selected.items() if name in enabled_plugin_set})
        )
        raise SystemExit(
            _run_plugin_install(
                install_selected,
                visible_plugins=visible_plugins,
                label_plugins=plugin_names,
                debug=debug,
                dry_run=dry_run,
            ),
        )
    else:
        # Check + info mode (default)
        initial_user_env = get_initial_env()
        initial_derived_env: dict[str, object] = {}
        rows: list[dict[str, str]] = []
        declared_binary_specs: dict[str, dict[str, object]] = {}
        for plugin in selected.values():
            for hydrated_spec in get_required_binary_requests(
                plugin,
                plugin.config.required_binaries,
                overrides=initial_user_env,
                derived_overrides=initial_derived_env,
                run_output_dir=Path.cwd(),
            ):
                binary_signature = json.dumps(hydrated_spec, sort_keys=True, default=str)
                declared_binary_specs.setdefault(binary_signature, hydrated_spec)

        binary_bus = create_bus(name="AbxDlPluginBinaryCheck")
        configured_lib_dir = initial_user_env.get("ABXPKG_LIB_DIR")
        BinaryService(
            binary_bus,
            auto_install=False,
            lib_dir=Path(str(configured_lib_dir)).expanduser() if configured_lib_dir else None,
            no_cache=bool(initial_user_env.get("ABXPKG_NO_CACHE", False)),
        )

        async def resolve_declared_binaries() -> dict[str, BinaryEvent | None]:
            try:
                return await resolve_binary_requests(binary_bus, declared_binary_specs)
            finally:
                await binary_bus.wait_until_idle()
                await binary_bus.destroy(clear=False)

        loaded_binaries = asyncio.run(resolve_declared_binaries())
        seen_binary_rows: set[tuple[str, str, str, str, str, str]] = set()
        live_enabled = console.is_terminal
        live_cm = Live(binary_dependency_table(rows), console=console, refresh_per_second=8) if live_enabled else nullcontext()
        all_ok = True
        with live_cm as live:
            for name in sorted(selected.keys()):
                plugin = selected[name]
                plugin_enabled = name in enabled_plugin_set
                row_style = "" if plugin_enabled else "dim"

                if plugin.config.required_binaries:
                    for hydrated_spec in get_required_binary_requests(
                        plugin,
                        plugin.config.required_binaries,
                        overrides=initial_user_env,
                        derived_overrides=initial_derived_env,
                        run_output_dir=Path.cwd(),
                    ):
                        binary_signature = json.dumps(hydrated_spec, sort_keys=True, default=str)
                        binary = loaded_binaries[binary_signature]
                        valid = binary is not None
                        if not valid:
                            if plugin_enabled:
                                all_ok = False

                        row = {
                            "plugin": name,
                            "status": binary_dependency_status(enabled=plugin_enabled, valid=valid),
                            "binary": binary.name if binary is not None else str(hydrated_spec["name"]),
                            "version": str(binary.version or "-")[:15] if binary is not None else "-",
                            "provider": str(binary.binprovider or "-")[:8] if binary is not None else "-",
                            "path": _binary_display_path(binary.abspath) if binary is not None else "-",
                            "style": row_style,
                        }
                        row_key = _plugin_binary_row_dedupe_key(row)
                        if row_key is not None:
                            if row_key in seen_binary_rows:
                                continue
                            seen_binary_rows.add(row_key)
                        rows.append(row)
                        if live is not None:
                            live.update(binary_dependency_table(rows), refresh=True)
                else:
                    row = {
                        "plugin": name,
                        "status": binary_dependency_status(enabled=plugin_enabled, valid=True),
                        "binary": "-",
                        "version": "-",
                        "provider": "-",
                        "path": "-",
                        "style": row_style,
                    }
                    rows.append(row)
                    if live is not None:
                        live.update(binary_dependency_table(rows), refresh=True)
        if not live_enabled:
            console.print(binary_dependency_table(rows))

        console.print(f"\n[dim]{len(selected)} plugins[/dim]")

        if not all_ok:
            console.print("[yellow]Some dependencies missing. Run 'abx-dl plugins --install' to install them.[/yellow]")

        detail_plugins = _resolve_requested_plugins(plugin_names, catalog) if plugin_names else list(selected.values())

        if len(detail_plugins) == 1:
            plugin = detail_plugins[0]
            display_name = plugin.config.title or plugin.name

            console.print(f"\n[bold cyan]─── {display_name} ───[/bold cyan]")
            if plugin.config.title and plugin.config.title != plugin.name:
                console.print(f"[bold]Plugin:[/bold] {plugin.name}")
            console.print(f"[bold]Path:[/bold] [dim]{plugin.path}[/dim]")
            console.print(f"[bold]Description:[/bold] {plugin.config.description or '-'}")
            console.print(f"[bold]Depends on:[/bold] {_format_plugin_list(plugin.config.required_plugins)}")
            console.print(f"[bold]Outputs:[/bold] {_format_plugin_list(plugin.config.output_mimetypes)}")

            if plugin.config.properties:
                console.print("\n[bold]Config options:[/bold]")
                for key, prop in plugin.config.properties.items():
                    console.print(f"  {key}={prop.get('default', '-')}")
                    if prop.get("description"):
                        console.print(f"    [dim]{prop['description']}[/dim]")

            hooks = plugin.filter_hooks("CrawlSetup") + plugin.filter_hooks("Snapshot")
            if hooks:
                console.print("\n[bold]Hooks:[/bold]")
                for hook in hooks:
                    bg = " [dim](background)[/dim]" if hook.is_background else ""
                    console.print(f"  {hook.order:02d}: {hook.name}{bg}")

        return


@cli.command()
@click.argument("plugin_names", nargs=-1)
@click.option("--dry-run", is_flag=True, help="Enable abxpkg dry-run mode while resolving declared binary dependencies")
@click.option("--debug", is_flag=True, help="Print the EventBus tree on exit or abort")
@click.pass_context
def install(ctx, plugin_names: tuple[str, ...], dry_run: bool, debug: bool):
    """Shortcut for 'abx-dl plugins --install [plugins...]'."""
    ctx.invoke(plugins, plugin_names=plugin_names, do_install=True, dry_run=dry_run, debug=debug)


@cli.command()
@click.option("--get", "get_key", help="Get a specific config value")
@click.option("--set", "set_pair", help="Set a config value (KEY=value)")
@click.pass_context
def config(ctx, get_key: str | None, set_pair: str | None):
    """Show or modify configuration.

    **Examples:**

        abx-dl config                        # show all config

        abx-dl config --get TIMEOUT          # get a specific value

        abx-dl config --set TIMEOUT=120      # set a value persistently
    """
    import json

    # Get plugin schemas for alias resolution and full config
    resolver: PluginConfigResolver = ctx.obj["config_resolver"]

    if set_pair:
        if "=" not in set_pair:
            console.print("[red]Invalid format. Use --set KEY=value[/red]")
            return
        key, value = set_pair.split("=", 1)
        try:
            saved = set_user_config(resolver, **{key: value})
        except (KeyError, ValidationError) as err:
            raise click.BadParameter(str(err), param_hint="--set") from err
        for canonical_key, val in saved.items():
            print(f"{canonical_key}={json.dumps(val)}")
        stderr_console.print(f"[dim]Saved to {CONFIG_FILE}[/dim]")
        return

    if get_key:
        result = get_initial_env(get_key, resolver=resolver)
        value = result.get(get_key)
        if value is not None:
            print(f"{get_key}={json.dumps(value)}")
        else:
            stderr_console.print(f"[yellow]{get_key} is not set[/yellow]")
        return

    # Show all config grouped by section
    grouped = get_initial_env(resolver=resolver)
    for section, values in grouped.items():
        print(f"# {section}")
        for key, value in values.items():
            print(f"{key}={json.dumps(value)}")
        print()


def main():
    cli(obj={})


if __name__ == "__main__":
    main()
