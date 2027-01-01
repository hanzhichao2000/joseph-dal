import subprocess
import sys

import pytest


@pytest.mark.parametrize("command", ["backfill-plan", "backfill-execute"])
@pytest.mark.parametrize("content", [None, "{", "[]", "{}", '{"request": null}'])
def test_invalid_backfill_input_reports_error(tmp_path, command, content):
    path = tmp_path / "input.json"
    if content is not None:
        path.write_text(content)
    result = subprocess.run(
        [sys.executable, "-m", "joseph_dal_lake.library", str(tmp_path), command, str(path)],
        check=False,
        text=True,
        capture_output=True,
    )
    assert result.returncode == 1
    assert result.stdout == ""
    assert result.stderr.startswith(command + ": ")
    assert "Traceback" not in result.stderr
