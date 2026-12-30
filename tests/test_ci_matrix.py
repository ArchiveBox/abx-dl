import json
import os
import subprocess
import textwrap
from pathlib import Path

import pytest


@pytest.mark.parametrize(
    "platform, online_runners, budget",
    [
        ("linux", 0, 0),
        ("linux", 1, 1),
        ("linux", 4, 4),
        ("linux", 5, 5),
        ("linux", 1, 6),
        ("macos", 5, 5),
        ("linux", 5, 0),
        ("linux", 5, 2),
        ("linux", 100, 100),
    ],
)
def test_ci_matrix_runs_every_file_on_linux_and_preserves_mac_coverage(tmp_path, platform, online_runners, budget):
    root = Path(__file__).resolve().parents[1]
    workflow = (root / ".github/workflows/ci.yml").read_text()
    discovery = workflow.split("      - name: Build test matrix\n", 1)[1]
    script = textwrap.dedent(discovery.split("python - <<'PY'\n", 1)[1].split("\n          PY", 1)[0])
    output = tmp_path / "github-output"
    subprocess.run(
        ["uv", "run", "--no-project", "python", "-c", script],
        cwd=root,
        env={
            **os.environ,
            "CI_TEST_PLATFORM": platform,
            "LOCAL_CI_ONLINE_RUNNERS": str(online_runners),
            "UGNAS_CI_MAX_JOBS": str(budget),
            "GITHUB_OUTPUT": str(output),
        },
        check=True,
        capture_output=True,
        text=True,
    )
    matrix = json.loads(output.read_text().removeprefix("tests="))
    files = sorted(
        str(path.relative_to(root)) for directory in (root / "tests", root / "server/tests") for path in directory.glob("test_*.py")
    )
    expected = files if platform == "linux" else [path for index, path in enumerate(files) if index % 6 >= 3]
    assert sorted(path for item in matrix for path in item["files"]) == expected
    original_python = {path: ("3.12", "3.13", "3.14")[index % 3] for index, path in enumerate(files)}
    for item in matrix:
        assert all(original_python[path] == item["python"] for path in item["files"])
        assert item["files_arg"] == " ".join(item["files"])
    # A macOS runner has the same per-job setup cost even for a file that
    # takes a few seconds to test. Keep batching on both platforms.
    assert len(matrix) < len(expected)
    assert len(expected) == len(set(expected))
    assert {item["os"] for item in matrix} == {"ubuntu-26.04" if platform == "linux" else "macos-15"}
    assert {item["python"] for item in matrix} == {"3.12", "3.13", "3.14"}
    local_available = platform == "linux" and online_runners > 0
    durations = json.loads((root / ".github/test-durations.json").read_text())
    seconds = [sum(durations.get(path, 60) for path in item["files"]) for item in matrix]
    assert seconds == sorted(seconds, reverse=True)
    # The shared selector sets the job budget independently of the runner count.
    for item in reversed(matrix):
        hosted_required = any("# ci-runner: hosted" in (root / path).read_text().splitlines()[:5] for path in item["files"])
        expected_local = local_available and not hosted_required and budget > 0
        assert item["local"] == expected_local
        if expected_local:
            budget -= 1
