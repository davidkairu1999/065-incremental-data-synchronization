# Project 065 — Incremental Data Synchronization

## Implementation scope

Built a local SQLite synchronization laboratory with separately initialized
source and replica files. A versioned schema and source UUID establish lineage.
Insert, update and delete operations append contiguous SHA-256-linked journal
entries containing canonical before/after images and UTC timestamps. Source
mutations and journal entries share a transaction; replica changes and checkpoint
advancement share a bounded destination transaction.

## Engineering decisions

Read-only source snapshots hold a consistent history during synchronization.
Complete bounded journal replay checks hashes, sequence continuity and transition
preconditions against source state. The replica's UUID, checkpoint hash and
reconstructed prefix state must agree before new changes are applied. Explicit
initialization, schema/trigger checks, path checks and controlled errors refuse
unrelated files or inconsistent state rather than repairing them implicitly.

The implementation uses integer cents and a fixed record schema. Source and
replica state hashes sort records by ID. Status distinguishes checkpoint lag
from record equality: reconciliation can find equal states while unconsumed
changes cancel each other's effect. Repeat synchronization is a no-op only after
the destination has consumed the observed source history.

## Verification evidence

The captured [separate-process demonstration](demo.txt) records five committed
changes, final `alpha`/`gamma` amounts of 500/75 cents, matching state hashes,
initial replication, later updates, deletion propagation, bounded batches,
no-op repeats, source/destination rollback and restart/resume. It preserves source
bytes/mtimes during read-only phases and removes its temporary database directory.
Corruption tests exercise ownership, journal and
checkpoint failures; deterministic model checks compare synchronization with a
reference record state. The release process records actual quality, packaging,
demonstration and matching CI results in [verification.md](verification.md).
This report does not substitute planned coverage for executed results.

## Scope and limitations

This is a plaintext trusted-local-file exercise with no network service or
third-party runtime dependency. SHA-256 is an integrity mechanism, not
authentication against privileged rewrites. Every incremental write batch still
audits full bounded history. The 10,000-entry/record caps, maximum 1,000-entry
batches, SQLite length limit, DELETE journaling and five-second lock timeout
support a small laboratory; they do not establish production scalability,
distributed exactly-once processing or power-loss durability. No migration,
compaction or automatic corruption repair is implemented.

## Draft résumé evidence

Built a local SQLite replication system with atomic source change journaling,
bounded destination transactions, durable checkpoints, SHA-256 lineage checks,
deletion propagation, restart/resume handling and deterministic reconciliation.
Retain only accomplishments supported by the final verification record when
using this draft externally.

## Personal learning

Documentation review, personal code walkthrough and independent practice remain
**Pending**. The challenge to add safe full resynchronization into a newly
selected destination without overwriting the existing replica remains reserved
and **unimplemented**. Publication status and matching CI evidence belong to the
release checkpoint; they do not imply learning completion.
