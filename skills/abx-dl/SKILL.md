---
name: abx-dl
description: Use this when working on the abx-dl CLI, plugin hooks, configuration, and saved outputs.
---

# abx-dl

## Purpose

`abx-dl` runs ArchiveBox plugin hooks against URLs without a full ArchiveBox collection.

## Shared Rules

Before starting, read and follow the full `AGENTS.md` in this repo’s root.
For the plugin contract, read the [ArchiveBox Plugin Specification](https://archivebox.io/reference/archivebox-plugin-specification/).

For related work, see [abx-plugins](https://github.com/ArchiveBox/abx-plugins/blob/main/skills/abx-plugins/SKILL.md) for hooks, [abxpkg](https://github.com/ArchiveBox/abxpkg/blob/main/skills/abxpkg/SKILL.md) for binaries, [abxbus](https://github.com/ArchiveBox/abxbus/blob/main/skills/abxbus/SKILL.md) for events and [archivebox](https://github.com/ArchiveBox/ArchiveBox/blob/dev/skills/archivebox/SKILL.md) for collections.

## Development Setup

<!--
```bash
export UV_PROJECT_ENVIRONMENT="$(mktemp -d)/.venv"
unset VIRTUAL_ENV
```
-->
<!--pytest-codeblocks:cont-->
```bash
set -Eeuo pipefail
uv sync
version_output="$(uv run abx-dl version)"
grep -Eq '^[0-9]+\.[0-9]+\.[0-9]+$' <<<"$version_output"
```

## Configuration Inspection

```bash
set -Eeuo pipefail
timeout_config="$(uv run abx-dl config --get TIMEOUT)"
grep -Eq '^TIMEOUT=[0-9]+$' <<<"$timeout_config"
```

## Basic Usage

```bash
set -Eeuo pipefail
output_dir="$(mktemp -d)"
trap 'rm -rf "$output_dir"' EXIT
uv run abx-dl dl --plugins=wget --dir "$output_dir" 'https://example.com'
test -s "$output_dir/index.jsonl"
test -s "$output_dir/wget/example.com/index.html"
grep -q 'Example Domain' "$output_dir/wget/example.com/index.html"
grep -q '"plugin": "wget".*"status": "succeeded"' "$output_dir/index.jsonl"
```

```text
uv run abx-dl dl --plugins=title,wget,screenshot,pdf 'https://example.com'
uv run abx-dl dl --output=html,json,txt,pdf,image 'https://example.com'
uv run abx-dl install wget ytdlp chrome
uv run abx-dl config --get TIMEOUT
```

## Verification

```bash
set -Eeuo pipefail
uv run pytest tests/test_plugins.py::test_filter_plugins_does_not_add_binary_providers_for_wget -q
```

The wget example checks `index.jsonl` and `wget/example.com/index.html`.
See `README.md` for installation commands and examples that run several plugins.
