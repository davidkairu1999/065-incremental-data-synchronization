# Project 065 — Incremental Data Synchronization

A local replication laboratory using two explicitly owned SQLite databases.
Source inserts, updates and deletes append a SHA-256-linked journal in the same
transaction as the source change. Bounded synchronization batches apply replica
changes and advance their durable checkpoint together. Full history and state
checks reject lineage mismatches, corrupted journals and replica drift.

This project uses Python 3.12 and standard-library SQLite. It needs no Docker,
external service, credentials or production data. Personal learning remains
**Pending**; release and verification records distinguish implementation from
the user's review, walkthrough and independent practice.

## Install

From this independent repository, with Python 3.12 available:

```sh
python3.12 -m venv .venv
.venv/bin/python -m pip install --require-hashes -r requirements-dev.txt
.venv/bin/python -m pip install --no-build-isolation --no-deps -e .
.venv/bin/python -m syncdb --help
```

Development tools are pinned with hashes. The application has no third-party
runtime dependencies. The installed `syncdb` console command and
`python -m syncdb` expose the same interface.

## Run a small example

Use a new directory for each experiment; initialization refuses existing files.
These are deterministic synthetic business records. Source UUIDs and journal
timestamps are generated at runtime.

```sh
mkdir -p .scratch
SYNC_RUN="$(mktemp -d .scratch/manual.XXXXXX)"
.venv/bin/python -m syncdb init-source --source "$SYNC_RUN/source.sqlite"
.venv/bin/python -m syncdb init-replica --source "$SYNC_RUN/source.sqlite" --replica "$SYNC_RUN/replica.sqlite"
.venv/bin/python -m syncdb mutate --source "$SYNC_RUN/source.sqlite" --operation insert --id a --name Alpha --amount-cents 125
.venv/bin/python -m syncdb mutate --source "$SYNC_RUN/source.sqlite" --operation insert --id b --name Beta --amount-cents 250
.venv/bin/python -m syncdb sync --source "$SYNC_RUN/source.sqlite" --replica "$SYNC_RUN/replica.sqlite" --batch-size 1
.venv/bin/python -m syncdb status --source "$SYNC_RUN/source.sqlite" --replica "$SYNC_RUN/replica.sqlite"
.venv/bin/python -m syncdb sync --source "$SYNC_RUN/source.sqlite" --replica "$SYNC_RUN/replica.sqlite"
```

The first batch applies sequence 1 and leaves one pending entry. The second
reaches checkpoint 2. Repeating synchronization applies zero entries. Now update
one record and delete the other:

```sh
.venv/bin/python -m syncdb mutate --source "$SYNC_RUN/source.sqlite" --operation update --id a --name "Alpha revised" --amount-cents 300
.venv/bin/python -m syncdb mutate --source "$SYNC_RUN/source.sqlite" --operation delete --id b
.venv/bin/python -m syncdb sync --source "$SYNC_RUN/source.sqlite" --replica "$SYNC_RUN/replica.sqlite" --fail-after 1
```

The last command deliberately returns exit code 2. Both destination writes and
the checkpoint roll back; the replica remains at checkpoint 2. Start a fresh
command to resume:

```sh
.venv/bin/python -m syncdb sync --source "$SYNC_RUN/source.sqlite" --replica "$SYNC_RUN/replica.sqlite"
.venv/bin/python -m syncdb reconcile --source "$SYNC_RUN/source.sqlite" --replica "$SYNC_RUN/replica.sqlite"
.venv/bin/python -m syncdb records --db "$SYNC_RUN/replica.sqlite"
```

The resulting replica contains only `a`, named `Alpha revised`, with 300 cents.
Reconciliation reports matching state hashes and checkpoint/source head 4.
`--fail-after-journal` on `mutate` similarly injects an error before its source
transaction commits. It does not leave a journal gap or partial source change.

## Commands and data contract

| Command | Result |
| --- | --- |
| `init-source --source PATH` | Create a new versioned source with a UUID. |
| `init-replica --source PATH --replica PATH` | Audit the source and create a new empty replica bound to its identity. |
| `mutate --source PATH --operation insert\|update\|delete --id ID` | Append one committed change; inserts/updates also require `--name` and integer `--amount-cents`. |
| `sync --source PATH --replica PATH [--batch-size N]` | Audit history and apply up to N entries, default 100, maximum 1,000. |
| `status --source PATH --replica PATH` | Report source head, checkpoint, pending entries and record counts after validation. |
| `reconcile --source PATH --replica PATH` | Compare validated record states and their deterministic SHA-256 hashes. |
| `records --db PATH` | Return bounded validated records sorted by identifier. |

Each record has exactly `id`, `name` and `amount_cents`. IDs contain 1–64 ASCII
letters, digits, underscores or hyphens. Names contain 1–100 characters, require
non-whitespace content and valid UTF-8, and reject ASCII control characters.
Cents are native integers from 0 through 100,000,000; zero is valid, while missing
values, booleans, floats and numeric strings are invalid at the Python API.
Deletes accept only an identifier. Inserting an existing identifier or updating
or deleting a missing one fails explicitly. A same-value update still appends a
new journal entry; deleting and later reinserting an identifier is allowed.

Successful commands print JSON. Application failures return exit code 2 with a
controlled JSON error; argparse usage failures use its normal diagnostic.
Reconciliation returns 1 when record states differ and 0 when they match.
**Equal states do not necessarily mean caught up:** an insert/delete suffix can
leave the same records while `checkpoint < source_head`. Use status `pending=0`
to confirm the replica has consumed the entire observed history.

## Verification and limits

```sh
.venv/bin/python scripts/demo.py
.venv/bin/ruff check syncdb tests scripts
.venv/bin/ruff format --check syncdb tests scripts
.venv/bin/pytest --cov=syncdb --cov-branch --cov-report=term-missing
mkdir -p evidence .scratch/build-temp
.venv/bin/python -m pip check
.venv/bin/python -m pip_audit -r requirements-dev.txt --require-hashes --disable-pip --format json --output evidence/tooling-audit.json
TMPDIR="$PWD/.scratch/build-temp" .venv/bin/python -m build --no-isolation
.venv/bin/python scripts/verify_wheel.py
```

The automated demo runs separate installed CLI processes against temporary owned
files and removes those files afterward. Its captured [transcript](docs/demo.txt)
shows five committed changes, both source and replica rollback, restart/resume,
deletion propagation and final records totaling 575 cents. This is a different
fixture from the shorter manual example above. It verifies source bytes and
modification times during read-only phases and preserves the input fixture.

See [verification](docs/verification.md) for executed evidence and the distinction
between local tests, separate-process demonstrations and published CI. This
authoring document does not assert an unobserved test count or CI result.

The source journal and live records are each capped at 10,000. Each replication
batch writes at most 1,000 journal operations, but validation replays the complete
bounded history on every synchronization: reads are linear in journal size.
SQLite uses DELETE journal mode and five-second lock waits. Files are plaintext
and intended for a trusted local operator. SHA-256 detects inconsistent history;
it is not authentication against someone able to rewrite both databases. This
project does not provide replication over a network, schema migration, history
compaction, production durability certification or distributed exactly-once
processing.

Read the [architecture](docs/architecture.md), [project report](docs/project-report.md)
and [learning guide](docs/learning-guide.md). The independent challenge—an automated
safe full-resynchronization workflow into a newly selected destination without
overwriting the existing replica—is **reserved and unimplemented**.
