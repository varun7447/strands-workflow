"""Runs tests/test_workflow.py, which kills real worker processes, as part of the normal test command.

It runs unchanged on SQLite. Set STRANDS_WORKFLOW_TEST_DB=postgresql://... to run it on Postgres too.
"""

import os
import subprocess
import sys
from pathlib import Path

import pytest

HERE = Path(__file__).parent


@pytest.mark.parametrize("database", ["sqlite", "postgres"])
def test_crash_and_approval_scenarios(database):
    url = os.environ.get("STRANDS_WORKFLOW_TEST_DB", "")
    if database == "postgres" and not url:
        pytest.skip("set STRANDS_WORKFLOW_TEST_DB to a Postgres URL")
    env = {**os.environ, "PYTHONPATH": os.pathsep.join([str(HERE.parent / "src"), os.environ.get("PYTHONPATH", "")])}
    args = [sys.executable, str(HERE / "test_workflow.py"), *([url] if database == "postgres" else [])]
    done = subprocess.run(args, env=env, capture_output=True, text=True, timeout=900)
    assert done.returncode == 0, done.stdout[-4000:] + done.stderr[-4000:]
    assert done.stdout.count("PASS") >= 28, done.stdout
