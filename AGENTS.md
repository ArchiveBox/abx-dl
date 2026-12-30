# abx-dl Agent Guide

`abx-dl` is the standalone CLI that runs ArchiveBox plugin hooks without a full ArchiveBox collection. Keep this repo on `main`.

See the [abx-dl skill](https://github.com/ArchiveBox/abx-dl/blob/main/skills/abx-dl/SKILL.md) for standalone captures. For collection work, see the [ArchiveBox skill](https://github.com/ArchiveBox/ArchiveBox/blob/dev/skills/archivebox/SKILL.md), [MCP setup](https://github.com/ArchiveBox/ArchiveBox/blob/dev/archivebox/mcp/README.md#usage) and [ArchiveBox Agent](https://archivebox.io/agent/#tools).

## Shared Standards

- **Code Review Rules** — **Every violation is P0 and must be fixed before merge.** This applies to every rule below, the [monorepo Shared Standards](https://github.com/ArchiveBox/monorepo/blob/main/AGENTS.md#shared-standards), all applicable `AGENTS.md` files and the [ArchiveBox Plugin Specification](https://github.com/ArchiveBox/ArchiveBox/blob/dev/docs/ArchiveBox-Plugin-Specification.md). For each violation, cite the changed line or PR description, explain WHY it matters and specify the required correction.
  - Never invent terminology, names or high-level labels. Never introduce naming drift, redundant aliases or duplicate schemas. Reuse existing helpers and fixtures. Preserve established spelling and capitalization across code, UI, config, filenames, test filenames and test names. Complex logic must have WHY comments explaining constraints, tradeoffs and alternatives.
  - Every PR description must start with WHY the change is needed, explain alternatives considered and the choice made, link relevant issues, code or references and embed inspected screenshots of the real workflow, including CLI and backend changes. Put results beside the behavior they demonstrate. Never add “Validation” or “Evidence” sections.
  - Use real end-to-end tests with existing fixtures and user-facing paths. Never use mocks or fakes, weaken assertions or skip tests. Verify actual outputs and side effects. Migrations, database schema changes and persistent indexes require a separate PR and explicit approval.
  - Never mention or special-case individual plugins in ArchiveBox, `abx-dl`, `abxpkg` or the `base` plugin. Never import a specific plugin or its SDK, even lazily, or branch on its name, settings, service, filenames or output paths. Each plugin must own its dependencies, requests, decisions, parsing and presentation. Use generic discovery, hooks and presentation contracts. Only share service-independent helpers used by multiple plugins in `base`.
  - Hooks must run independently of ArchiveBox and `abx-dl`, handle missing or malformed optional outputs without running another plugin and make no external requests when disabled. Follow the specification for `required_plugins`, hook ordering, readiness, stdout JSONL and stderr diagnostics.
  - Every plugin must have `config.json`, `conftest.py`-based pytest tests under `tests/test_*.py` and a `screenshot.json` gallery scenario. Include desktop, tablet and mobile screenshots showing the working result from a completed all-plugin run on multiple live URLs from Hacker News. Never substitute settings screens or failed captures.
  - Plugins using Chrome must use `chrome_utils.js`. Select the Snapshot page by persisted `target_id.txt` and require completed `navigation.json` before reading the settled page. Never open independent browser connections or select a page by active tab, last tab or URL.

- Use the single canonical checkout. Never create extra worktrees or duplicate clones. Before editing, read this guide and any local workspace guide, check the branch and inspect local changes.
- Read `README.md` for CLI commands, configuration, plugin hooks, and release instructions.
- Use `uv` and `uv run` for Python commands. Do not use system `python`, direct `.venv/bin/python`, or `pip` commands.
- **Never invent new terminology, names or high-level labels.** Reuse or extend existing schemas and follow the repo’s naming and implementation patterns. Use existing helper APIs, fixtures, scripts and CLI commands.
- Keep edits focused and minimal. Do not add wrappers, shims, aliases, layers of naming drift, or extra abstraction layers unless absolutely required.
- Trace root causes from observed behavior. Every time you are tempted to add a retry, timeout, or fallback branch, ask if we can go a level or two deeper and prevent the underlying issue from happening in the first place. Don't assume existing code is a constraint we must work around, you are free to question upstream design decisions and propose improvements to avoid adding downstream complexity. Remember we don't care about Python API or plugin compat at all, do not add unnecessary defensiveness or compat code. We only need compat across published stable versions (no compat within dev is needed).
- **Always write WHY comments around complex code.** Explain the constraint or tradeoff and why you ruled out alternatives. Exclude comments and docstrings from line counts and diff size limits.

- Start behavior fixes with a failing test when a test is requested or practical. Do not weaken tests or assertions, skip tests, xfail tests, or accept flaky behavior.
- For tests and verification, use real CLI commands, hooks, installs, subprocesses, DB/config rows where present, files, URLs or `pytest-httpserver`, and existing fixtures. Never bypass user-facing flows. Never use mocks, monkeypatches, fakes or simulations, including for handlers, binaries, hooks or buses.
- Assert the actual exit codes, returned values, event records, `index.jsonl`, hook statuses, config, filesystem contents, field values, output files, and side effects.
- Verify the full workflow through the same UI or CLI a user would use, with live sites and real data. Never use placeholder URLs, invented people or contrived examples. Never piece together a substitute from separate commands, browser sessions, hooks or saved outputs. Diagnose failures and rerun the workflow. Report blocked workflows as unverified.
- **Run all snapshot plugins for every archiving demo, capture verification and plugin change.** Archive multiple randomly chosen live URLs from Hacker News, even for changes to one plugin or none. Wait for completion, inspect saved outputs, report failures and skips, and use that run for all results, screenshots and demos.
- **Screenshots are mandatory for every change without exception**, including backend, CLI, tests, configuration, documentation and rules. Before pushing any batch, opening a PR or reporting completion, show the user inspected screenshots of the change working. If taking a screenshot fails, troubleshoot and retry until you get it. Switch tools if needed. Never substitute other evidence.
- **Capture the running app, browser, device or terminal directly.** Show the actual UI for UI changes. Never fabricate or reconstruct screenshots, even from real output. No `termshot`, generated images, mockups, composites or scripts that recreate a display.
- **For logs, take a screenshot of the real terminal window showing verbatim application output.** Trigger the changed application through its normal UI, CLI or public API with real data. Show only logs it naturally emits while receiving and handling the action. Never retype, reformat, splice, simulate or add output.
- Open and visually inspect every screenshot at its captured size before showing it. Check correctness, alignment of text and icons, spacing, contrast, readability, clipping, overlap, missing assets, loading states and rendering glitches. Fix problems, recapture and inspect again.

- Never open a PR, including a draft, without an explicit user request.
- **Every PR description** must explain the need for the change, the alternatives actually considered and why you chose this approach. Include relevant reasoning from WHY comments. Embed the inspected workflow screenshots directly in the description and verify they render.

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
help_output="$(uv run abx-dl --help)"
grep -q 'Usage:' <<<"$help_output"
```

## Plugin Inspection

```bash
set -Eeuo pipefail
plugin_info="$(uv run abx-dl plugins wget)"
grep -q 'WGET_BINARY=wget' <<<"$plugin_info"
grep -q 'on_Snapshot__35_wget' <<<"$plugin_info"
```

## Basic Usage

```text
uv run abx-dl dl --help
uv run abx-dl install --help
uv run abx-dl config
uv run abx-dl config --get TIMEOUT
```

## Verification

Choose multiple live links at random from [Hacker News](https://news.ycombinator.com/). Replace both URLs below. Run each capture in a separate output directory and inspect its `index.jsonl` and saved files.

```bash
set -Eeuo pipefail
for url in 'https://hforsten.com/simulating-audio-effects-with-spice.html' 'https://alexandershov.github.io/playing-chess-with-astra-and-fable/'; do
    output_dir="$(mktemp -d)"
    uv run abx-dl dl --dir "$output_dir" "$url"
    test -s "$output_dir/index.jsonl"
    grep -q '"plugin": "wget".*"status": "succeeded"' "$output_dir/index.jsonl"
    grep -riq '<title' "$output_dir/wget"
    test -s "$output_dir/hashes/hashes.json"
done
```

CI runs the repository tests. The `All plugins` job checks `ArchiveResult` records
for enabled Snapshot hooks. The `Prek` job runs `prek run --all-files`.
Background hook scheduling is based only on `bg` vs `fg`; filename words like
`daemon` and `finite` are human hints only.
A background hook signals readiness by flushing a newline-terminated
`{"type":"Process","status":"ready"}` record to stdout. A successful or skipped
exit also releases the wait. Send diagnostics to stderr.
