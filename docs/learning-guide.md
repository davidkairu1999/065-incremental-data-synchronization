# Learning guide — pending personal study

Documentation review, personal code walkthrough and independently implemented change remain **pending**. Verified implementation behavior is separate from personal learning completion.

## Source-reading order

1. Read the fixed command examples and record contract in `README.md`, then the source/replica schemas in `syncdb/core.py`.
2. Trace ownership checks, the source UUID, exact table/trigger definitions and bounded SQLite reads.
3. Follow `_snapshot`: contiguous sequence checks, canonical before/after images, UTC timestamps, SHA-256 linkage and replayed source-state comparison.
4. Trace `mutate` from existence preconditions through journal/data writes in one transaction.
5. Trace `synchronize`: read-only source snapshot, replica lineage/checkpoint validation, bounded changes and atomic checkpoint advancement.
6. Read `status`, `reconcile`, `records`, the fixed CLI and actual `docs/demo.txt` transcript.
7. Compare the fault-path tests and seeded 40-mutation dictionary reference with the implementation.

## Prediction and debugging exercises

- Insert two records, then synchronize with a batch size of one. Predict the replica contents, checkpoint, source head and pending count before running the command.
- Update one record and delete another. Inject failure after one destination change. Explain why both data and checkpoint must roll back, then resume without injection.
- Trigger a source failure after writing its journal entry. Predict the next successful sequence ID and explain why the source record and journal cannot commit separately.
- Consider a source insert followed by deletion while the replica remains empty. Predict `reconcile.equivalent` and `status.pending`: equal current contents can coexist with unconsumed journal entries.
- Compare an identical-value update with a no-op synchronization. Explain why the first is an explicit journal operation while the second advances nothing.
- Inspect a test that recomputes hashes after corrupting a before-image. Explain why a valid checksum is insufficient without transition and current-state validation.
- Observe source bytes and modification times around replication. Distinguish intentional source mutation from the replication operation's read-only access.

## Interview questions

- What atomic boundaries prevent source/journal disagreement and destination/checkpoint disagreement?
- Why bind a replica to a source identity as well as a sequence number?
- What do before-images add to an append-only change journal?
- Why can content equivalence differ from synchronization completeness?
- What does a SHA-256 chain detect, and why is it not authentication against a malicious database owner?
- Why validate exact schema and trigger definitions rather than table names alone?
- Which costs remain linear in the bounded journal even though destination writes are incremental?
- What changes would a safely designed resynchronization workflow need to make explicit?

## Reserved independent learner challenge

**Unimplemented:** Add safe full resynchronization into a newly selected destination database without overwriting the existing replica. Define its snapshot/lineage contract, explicit destination selection, failure recovery and independent equivalence checks. Preserve the original replica and history. No destructive reset or automatic repair command is implemented here. Personal learning completion must wait for actual review, walkthrough and independent work.
