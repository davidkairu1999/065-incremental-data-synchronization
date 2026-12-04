"""Actual installed CLI synchronization; all database state is temporary and owned."""

import hashlib
import json
import platform
import subprocess
import sys
from pathlib import Path
from tempfile import TemporaryDirectory


def fingerprint(path):
    return hashlib.sha256(path.read_bytes()).hexdigest(), path.stat().st_mtime_ns


def main():
    root = Path(__file__).resolve().parents[1]
    scratch = root / ".scratch"
    scratch.mkdir(exist_ok=True)
    fixture = root / "fixtures/changes.json"
    original_fixture = fingerprint(fixture)
    changes = json.loads(fixture.read_text())
    print(
        f"Project 065 actual SQLite synchronization ({platform.system()}, "
        f"Python {platform.python_version()})"
    )
    print("Source mutations are intentional; replication opens the source read-only.")
    with TemporaryDirectory(prefix="sync-demo-", dir=scratch) as directory:
        source = Path(directory) / "source.sqlite"
        replica = Path(directory) / "replica.sqlite"
        pair = ["--source", str(source), "--replica", str(replica)]

        def invoke(label, arguments, expected=0):
            process = subprocess.run(
                [sys.executable, "-I", "-m", "syncdb", *arguments],
                cwd=directory,
                text=True,
                capture_output=True,
                timeout=10,
                check=False,
            )
            assert process.returncode == expected, process.stderr
            output = process.stdout if expected in (0, 1) else process.stderr
            result = json.loads(output)
            print(f"\n$ {label}\n{json.dumps(result, indent=2, sort_keys=True)}")
            return result

        def mutation(change):
            arguments = [
                "mutate",
                "--source",
                str(source),
                "--operation",
                change["operation"],
                "--id",
                change["id"],
            ]
            if change["operation"] != "delete":
                arguments += [
                    "--name",
                    change["name"],
                    "--amount-cents",
                    str(change["amount_cents"]),
                ]
            return invoke(f"syncdb mutate {change['operation']} {change['id']}", arguments)

        invoke(
            "syncdb init-source --source <owned-temp>/source.sqlite",
            ["init-source", "--source", str(source)],
        )
        invoke(
            "syncdb init-replica --source <owned-temp>/source.sqlite "
            "--replica <owned-temp>/replica.sqlite",
            ["init-replica", *pair],
        )
        for change in changes["initial"]:
            mutation(change)
        before_sync = fingerprint(source)
        first = invoke("syncdb sync --batch-size 1", ["sync", *pair, "--batch-size", "1"])
        assert first == {"applied": 1, "checkpoint": 1, "source_head": 2, "remaining": 1}
        partial = invoke("syncdb reconcile (one pending change; exit 1)", ["reconcile", *pair], 1)
        assert not partial["equivalent"]
        invoke("syncdb sync (resume in a new process)", ["sync", *pair])
        noop = invoke("syncdb sync (no-op repeat)", ["sync", *pair])
        assert noop["applied"] == 0 and fingerprint(source) == before_sync
        for change in changes["subsequent"]:
            mutation(change)
        invoke(
            "syncdb mutate insert never --fail-after-journal (exit 2)",
            [
                "mutate",
                "--source",
                str(source),
                "--operation",
                "insert",
                "--id",
                "never",
                "--name",
                "Never committed",
                "--amount-cents",
                "999",
                "--fail-after-journal",
            ],
            2,
        )
        before_sync = fingerprint(source)
        before_replica = invoke(
            "syncdb records --db <owned-temp>/replica.sqlite", ["records", "--db", str(replica)]
        )
        invoke("syncdb sync --fail-after 1 (exit 2)", ["sync", *pair, "--fail-after", "1"], 2)
        rolled_back = invoke("syncdb status (replica rollback)", ["status", *pair])
        assert rolled_back["checkpoint"] == 2 and rolled_back["source_head"] == 5
        assert (
            invoke(
                "syncdb records (rollback preserves earlier state)",
                ["records", "--db", str(replica)],
            )
            == before_replica
        )
        resumed = invoke(
            "syncdb sync --batch-size 2 (restart/resume)", ["sync", *pair, "--batch-size", "2"]
        )
        assert resumed["checkpoint"] == 4 and resumed["remaining"] == 1
        invoke("syncdb sync (apply remaining change)", ["sync", *pair])
        final = invoke("syncdb reconcile (caught up)", ["reconcile", *pair])
        assert final["equivalent"] and final["checkpoint"] == final["source_head"] == 5
        assert final["source_sha256"] == final["replica_sha256"]
        output = invoke("syncdb records (final replica)", ["records", "--db", str(replica)])
        assert output == [
            {"id": "alpha", "name": "Synthetic Alpha Updated", "amount_cents": 500},
            {"id": "gamma", "name": "Synthetic Gamma", "amount_cents": 75},
        ]
        assert fingerprint(source) == before_sync
    assert fingerprint(fixture) == original_fixture and not Path(directory).exists()
    print(
        "\nVERIFIED: 5 source journal entries; inserts/updates/deletion propagated; "
        "final amount 575 cents."
    )
    print(
        "VERIFIED: source and replica rollback; bounded batches; restart/resume; "
        "no-op repeats; equal state hashes."
    )
    print(
        "VERIFIED: source bytes/mtimes unchanged during replication/read phases; "
        "fixture preserved; owned state removed."
    )


if __name__ == "__main__":
    main()
