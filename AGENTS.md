# abx-dl Agent Guide

`abx-dl` is the standalone CLI that runs ArchiveBox plugin hooks without a full ArchiveBox collection. Keep this repo on `main`.

## Shared Standards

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
- Verify the full workflow through the same UI or CLI a user would use, with live sites and real data. Never use placeholders such as example.com, invented people or contrived examples. Never piece together a substitute from separate commands, browser sessions, hooks or saved outputs. Diagnose failures and rerun the workflow. Report blocked workflows as unverified.
- **Run all snapshot plugins for every archiving demo, capture verification and plugin change.** Archive multiple randomly chosen live URLs from Hacker News, even for changes to one plugin or none. Wait for completion, inspect saved outputs, report failures and skips, and use that run for all results, screenshots and demos. Never piece together a substitute from separate commands, browser sessions, hooks or saved outputs.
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
uv run abx-dl dl --plugins=title,wget,screenshot,pdf 'https://example.com'
uv run abx-dl dl --output=html,json,txt,pdf,image 'https://example.com'
uv run abx-dl install wget ytdlp chrome
uv run abx-dl config
uv run abx-dl config --get TIMEOUT
```

## Verification

Use this command to test plugin selection. Follow the all-plugin rule above for capture verification and demos.

```bash
set -Eeuo pipefail
project_dir="$PWD"
tmpdir="$(mktemp -d)"
cd "$tmpdir"
uv run --project "$project_dir" abx-dl dl --plugins=chrome,consolelog,headers,wget 'https://example.com'
test -s index.jsonl
```

CI runs the repository tests. The `All plugins` job checks `ArchiveResult` records
for enabled Snapshot hooks. The `Prek` job runs `prek run --all-files`.
Background hook scheduling is based only on `bg` vs `fg`; filename words like
`daemon` and `finite` are human hints only. Background hooks advance the
scheduler on their first stdout line or successful completion; that first stdout
line must mean the hook is ready for the next hook to launch, and non-ready
diagnostics belong on stderr.
