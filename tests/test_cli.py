"""Actual separate-process replication and CLI boundaries."""

import json
import subprocess
import sys
from pathlib import Path


def invoke(*args):
    return subprocess.run(
        [sys.executable, "-m", "syncdb", *map(str, args)],
        cwd=Path(__file__).resolve().parents[1],
        capture_output=True,
        text=True,
        timeout=15,
        check=False,
    )


def test_cli_source_replica_restart_and_reconciliation(tmp_path):
    source, replica = tmp_path / "source.sqlite", tmp_path / "replica.sqlite"
    commands = [
        ("init-source", "--source", source),
        ("init-replica", "--source", source, "--replica", replica),
        (
            "mutate",
            "--source",
            source,
            "--operation",
            "insert",
            "--id",
            "a",
            "--name",
            "Alpha",
            "--amount-cents",
            125,
        ),
    ]
    for args in commands:
        result = invoke(*args)
        assert result.returncode == 0, result.stderr
        assert isinstance(json.loads(result.stdout), dict)
    mismatch = invoke("reconcile", "--source", source, "--replica", replica)
    assert mismatch.returncode == 1
    assert json.loads(mismatch.stdout)["equivalent"] is False
    applied = invoke("sync", "--source", source, "--replica", replica, "--batch-size", 1)
    assert applied.returncode == 0, applied.stderr
    assert json.loads(applied.stdout)["applied"] == 1
    matched = invoke("reconcile", "--source", source, "--replica", replica)
    assert matched.returncode == 0 and json.loads(matched.stdout)["equivalent"]
    state = invoke("status", "--source", source, "--replica", replica)
    assert state.returncode == 0 and json.loads(state.stdout)["checkpoint"] == 1
    output = invoke("records", "--db", replica)
    assert output.returncode == 0
    assert json.loads(output.stdout) == [{"id": "a", "name": "Alpha", "amount_cents": 125}]


def test_cli_errors_are_json_without_traceback(tmp_path):
    result = invoke("records", "--db", tmp_path / "missing.sqlite")
    assert result.returncode == 2
    assert "error" in json.loads(result.stderr)
    assert "Traceback" not in result.stderr


def test_help_and_invalid_usage():
    result = invoke("--help")
    assert result.returncode == 0
    for command in (
        "init-source",
        "init-replica",
        "mutate",
        "sync",
        "status",
        "reconcile",
        "records",
    ):
        assert command in result.stdout
    assert invoke("invalid").returncode == 2


def test_inprocess_cli_branches(tmp_path, capsys):
    from syncdb.__main__ import main

    source, replica = str(tmp_path / "source.sqlite"), str(tmp_path / "replica.sqlite")
    for args in [
        ["init-source", "--source", source],
        ["init-replica", "--source", source, "--replica", replica],
        [
            "mutate",
            "--source",
            source,
            "--operation",
            "insert",
            "--id",
            "a",
            "--name",
            "A",
            "--amount-cents",
            "0",
        ],
        ["sync", "--source", source, "--replica", replica],
        ["status", "--source", source, "--replica", replica],
        ["records", "--db", replica],
        ["reconcile", "--source", source, "--replica", replica],
    ]:
        assert main(args) == 0
        assert json.loads(capsys.readouterr().out) is not None
    assert main(["records", "--db", str(tmp_path / "missing")]) == 2
    assert "error" in json.loads(capsys.readouterr().err)
