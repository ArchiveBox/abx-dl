---
name: abx-dl
description: Runs one-off URL captures with abx-dl and inspects plugin configuration, hook results and saved files. Use for standalone extraction without an ArchiveBox collection.
---

# abx-dl

## Purpose

Run `abx-dl` in a fresh output directory per URL. Check `index.jsonl` against the saved files and report failures and skips. For saved collections, server connections or [ArchiveBox Agent](https://archivebox.io/agent/#tools), use [ArchiveBox MCP](https://github.com/ArchiveBox/ArchiveBox/blob/dev/archivebox/mcp/README.md#usage).

## Shared Rules

For development, read and follow the repository’s [AGENTS.md](https://github.com/ArchiveBox/abx-dl/blob/main/AGENTS.md).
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

For verification, run all snapshot plugins on multiple live URLs as described in [AGENTS.md](https://github.com/ArchiveBox/abx-dl/blob/main/AGENTS.md#verification). Inspect the full command options with `--help`.

```bash
set -Eeuo pipefail
uv run abx-dl dl --help
uv run abx-dl install --help
```

## Verification

```bash
set -Eeuo pipefail
uv run pytest tests/test_plugins.py::test_filter_plugins_does_not_add_binary_providers_for_wget -q
```
