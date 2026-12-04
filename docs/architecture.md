# Architecture and data contracts

The application separates fixed schema/history logic in `syncdb/core.py` from
the JSON command interface in `syncdb/__main__.py`. It replicates one owned local
source to an independently owned destination file. All SQL values are bound
parameters; the interface accepts predefined operations rather than arbitrary SQL.

```mermaid
flowchart TD
    A[Validated source mutation] --> B[Source BEGIN IMMEDIATE]
    B --> C[Audit source history and state]
    C --> D[Append journal and change source record]
    D --> E[Commit both]
    E --> F[Read-only source snapshot]
    F --> G[Audit complete bounded hash chain and source state]
    G --> H[Replica BEGIN IMMEDIATE]
    H --> I[Check source UUID, checkpoint hash and prefix state]
    I --> J[Apply bounded next journal entries]
    J --> K[Commit replica records and checkpoint together]
    K --> L[Status and state reconciliation]
```

## Ownership and schema

Initialization uses exclusive creation and mode `0600`; it never adopts or
overwrites an existing path. Parent directories must already exist. A failed
initialization can leave an incomplete file for inspection; it is not silently
deleted or treated as an initialized database. Symlinked paths and a source/
replica pair referring to the same file, including hardlink aliases, are refused.

Owned files carry SQLite application ID `65001065`, user version `1`, and one
metadata row with format `project100-syncdb`, version `1`, role and a canonical
version-4 source UUID. The replica inherits the source identity when initialized.
Schema and journal guards are validated before processing; unrelated formats,
roles and schema changes fail explicitly. This version supports DELETE rollback
journaling only; it does not silently convert a WAL database or run migrations.

| Table | Role and grain |
| --- | --- |
| `metadata` | One ownership/schema/role/source-identity row in either database. |
| `records` | One current record per stable identifier in either database. |
| `journal` | Source only: one append-only change per contiguous sequence ID. |
| `checkpoint` | Replica only: one last applied sequence and corresponding journal entry hash. |

Record schema is exactly `{id, name, amount_cents}`. Identifiers use 1–64 ASCII
letters, digits, underscores or hyphens. Names use 1–100 characters with valid
UTF-8, non-whitespace content and no ASCII controls. Cents are native integers in
`0..100000000`; missing values, booleans, floats and strings are rejected. Values
are not rounded or coerced. Names are preserved rather than trimmed or normalized.
No financial data or private personal information is required by the fixtures.

## Source journal and integrity

Each journal row contains `seq`, `operation`, `entity_id`, `before_json`,
`after_json`, `occurred_at`, `previous_hash` and `entry_hash`. Committed sequences
start at 1 and remain contiguous. Database triggers reject journal UPDATE/DELETE
and noncontiguous INSERT. The initial predecessor hash is 64 zeroes. Each entry
hash is SHA-256 of canonical JSON containing the source UUID and every preceding
journal field, including its predecessor hash. This binds ordering, identity,
operation, images and timestamp together.

Before/after images are canonical JSON records or JSON `null`. Inserts require
an absent before-image and present after-image; updates require both images;
deletes require a present before-image and absent after-image. Every non-null
image's ID must match `entity_id`. Replay checks each before-image against the
state derived from earlier entries, then compares the fully reconstructed state
with the source's actual `records` table. It rejects a self-consistently hashed
but invalid transition as well as a hash mismatch.

Journal times are canonical ISO-formatted UTC values created by the application
and validated during audit. Time records when the mutation was prepared; sequence
IDs establish ordering. The code does not require wall-clock timestamps to be
monotonic. Reconciliation hashes canonical records sorted by ID, independent of
insertion order. Source UUIDs and mutation times vary between runs; deterministic
fixture states and assertions do not require identical journal bytes across runs.

Unkeyed SHA-256 provides integrity checks, not signatures or authentication. A
privileged writer can forge a fully rewritten source and matching replica. The
ownership markers and exact schema checks are cooperative safety measures, not a
security boundary against hostile filesystem or database administrators.

## Transaction and snapshot boundaries

`mutate()` validates its request, opens the source for writing and uses
`BEGIN IMMEDIATE`. It audits existing history, checks insert/update/delete
preconditions, then writes the next journal entry and source record change within
the same transaction. An injected failure or SQL error rolls both back, allowing
the next successful mutation to use the next contiguous committed sequence.
Identical inserts are conflicts; identical updates remain explicit new changes.

`synchronize()` opens the source with SQLite URI `mode=ro` and starts a read
transaction. Ownership, full journal replay and current source state are checked
inside that snapshot. It keeps the source snapshot open while the destination
uses `BEGIN IMMEDIATE`. The destination must have the same source UUID, a
checkpoint within the observed history, and the correct hash at that sequence.
Replaying the source prefix must reproduce the destination's actual records.
An altered destination is rejected before applying a batch.

Only the next `batch_size` entries are applied. Deletes remove the destination
record; inserts/updates write the validated after-image. Data writes and
checkpoint updates share one destination transaction. Failure at any selected
entry rolls back the entire batch, including all intermediate checkpoint writes.
A new invocation resumes from the last committed checkpoint. A caught-up repeat
validates the files and applies zero changes.

The source is intentionally mutable through `mutate()`, but replication,
initialization of a replica, status and reconciliation use read-only source
connections. They do not modify source data or advance a source-side checkpoint.
The source read snapshot can delay a writer's commit in DELETE mode. Destination
writes serialize through SQLite; lock waiting is limited to five seconds per
connection. This is not an overall operation deadline or a distributed transaction
across the two files. It assumes SQLite's normal local filesystem semantics and
does not certify power-loss behavior.

## Status, reconciliation and bounds

`status()` and `reconcile()` take read transactions, audit the source and validate
the destination checkpoint/prefix before reporting. Status returns UUID, source
head, checkpoint, pending entries and record counts. Reconciliation returns
record counts, hashes and `equivalent`, plus source head and checkpoint.
`equivalent` compares current record states, not consumed history: a pending
insert followed by delete may leave equal states with a lagging checkpoint.
`pending=0` establishes caught-up status for the observed snapshot.

`records()` provides the bounded, schema-validated current rows sorted by ID. It
does not reconstruct a replica's source history without a source argument; use
status or reconciliation for the paired integrity check.

| Bound | Value |
| --- | ---: |
| Committed journal entries | 10,000 |
| Current/historical live records | 10,000 |
| Entries applied per transaction | 1–1,000; default 100 |
| Characters per before/after JSON image | 4,096 |
| SQLite value/encoded-row length limit | 16,384 bytes |
| Record ID / name length | 64 / 100 characters |
| Timestamp text length | 40 characters |
| SQLite lock timeout | 5 seconds |

SQLite row/value limits apply before ownership queries; bounded queries and
per-field validation prevent loading arbitrary corrupted payload sizes before
checking them. These are data bounds, not a whole-process memory or disk quota.
Every synchronization audits the full bounded source journal and destination
prefix; reads and replay cost are linear in history size even when only a small
write batch is selected. Repeated mutations also revalidate history. There is no
compaction, pruning or large-scale performance claim.

## Failure and recovery policy

Unknown versions or roles, altered schemas/guards, mismatched UUIDs, broken
hashes, missing sequences, malformed images/timestamps, invalid transitions,
source drift and checkpoint/prefix drift stop explicitly. Application failures
return controlled errors without raw database values. Transaction rollback
preserves the previously committed replica state; a failed replication never
skips ahead to a later checkpoint.

Inspect and preserve inconsistent files. Do not edit a checkpoint to bypass an
error, truncate journal history, overwrite an existing replica or silently adopt
another source. The application has no repair, migration or force-sync command.
New independent experiments require new explicit paths. The reserved learner
challenge is an automated safe full-resynchronization workflow into a newly
selected destination while retaining the existing replica; it is **unimplemented**.
