import json
import os
import subprocess
import textwrap
from pathlib import Path

import pytest


@pytest.mark.parametrize("platform, online_runners", [("linux", 0), ("linux", 1), ("linux", 4), ("linux", 5), ("macos", 5)])
def test_ci_matrix_runs_every_file_on_linux_and_preserves_mac_coverage(tmp_path, platform, online_runners):
    root = Path(__file__).resolve().parents[1]
    workflow = (root / ".github/workflows/ci.yml").read_text()
    discovery = workflow.split("      - name: Build test matrix\n", 1)[1]
    script = textwrap.dedent(discovery.split("python - <<'PY'\n", 1)[1].split("\n          PY", 1)[0])
    output = tmp_path / "github-output"
    subprocess.run(
        ["uv", "run", "--no-project", "python", "-c", script],
        cwd=root,
        env={**os.environ, "CI_TEST_PLATFORM": platform, "LOCAL_CI_ONLINE_RUNNERS": str(online_runners), "GITHUB_OUTPUT": str(output)},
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
    if platform == "linux":
        assert len(matrix) < len(expected)
    assert len(expected) == len(set(expected))
    assert {item["os"] for item in matrix} == {"ubuntu-26.04" if platform == "linux" else "macos-15"}
    assert {item["python"] for item in matrix} == {"3.12", "3.13", "3.14"}
    local = [item for item in matrix if item["local"]]
    if platform == "macos" or not online_runners:
        assert not local
        return
    assert local
    for item in local:
        for path in item["files"]:
            assert "# ci-runner: hosted" not in (root / path).read_text().splitlines()[:5]
    durations = json.loads((root / ".github/test-durations.json").read_text())
    known_hosted = [
        sum(durations[path] for path in item["files"])
        for item in matrix
        if not item["local"] and all(path in durations for path in item["files"])
    ]
    costs = [sum(durations.get(path, 60) for path in item["files"]) + 38 for item in local]
    longest = max(costs)
    assert longest <= max(known_hosted)
    if len(local) > online_runners:
        assert longest + (sum(costs) - longest) / online_runners <= max(known_hosted)
