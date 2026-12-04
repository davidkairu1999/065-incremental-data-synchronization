# Verification

## Actual authoring test run

The local Python 3.12.2 test run completed **113 tests passed** in **2.78 seconds**. Package coverage measured **338/343 statements (98.54%)** and **134/138 branches (97.10%)**; combined coverage was **98.13%**. Ruff lint and formatting passed for the two test files. Final exact statement/branch percentages, complete quality gates, dependency audit, source/wheel builds and clean installed-package verification are recorded separately by the release process; these initial measurements must not be substituted for final Linux CI evidence.

## Meaningful checks

The tests use genuine SQLite source and replica files, not mocked persistence. They verify inserts, updates, deletes, repeated no-op synchronization, bounded batches, checkpoint persistence after reopening, source mutation rollback, destination batch rollback and successful resume. Actual separate-process CLI calls demonstrate independent invocation and meaningful success/mismatch/error exit codes.

Source read-only behavior is checked both through observed SQLite `mode=ro` connections and unchanged source bytes/modification times around synchronization, status and reconciliation. The suite rejects unrelated databases, role/UUID mismatches, source/destination aliases, symbolic links, changed schema/trigger definitions, unsupported journal mode, malformed paths, BLOB fields and oversized database values. Byte/record/history limits are exercised with small controlled limits.

Journal checks include sequence gaps, changed hashes, invalid canonical payloads, invalid UTC timestamps, incorrect before/after transitions and state disagreement. Corruption fixtures restore the original append-only guards after deliberate modification, so detection cannot pass merely because a trigger is missing. Additional fixtures recompute a syntactically valid hash chain around invalid transitions to verify semantic history validation independently of checksum mismatch. Replica checkpoint/hash/state corruption must fail without advancing its checkpoint.

A seeded 40-operation reference test generates valid inserts, updates and deletes against an independent Python dictionary. Periodic batches of one through three changes are compared with the dictionary state at the exact checkpoint. Injected failures must preserve the previous checkpoint/state; repeated batches eventually converge to the final reference. A separate net-zero insert/delete case proves that equal current contents can coexist with pending journal entries.

## Demonstration and evidence boundaries

`scripts/demo.py` provides the actual synthetic workflow transcript in `docs/demo.txt`. It must run against the installed package and assert initial synchronization, subsequent changes, deletion propagation, no-op repetition, interrupted-batch rollback, restart/resume, final equivalence and cleanup. Consult the final release evidence for its observed result rather than assuming a demonstration succeeded because its script exists.

No containers, broker, cloud account, private records or public service are required. Image scanning is not applicable. Python dependency auditing covers the pinned tooling inventory; the application uses standard-library SQLite. The full bounded journal is audited on each operation even though only the selected next changes are written to the replica. This is an educational local replication model, not a high-volume or distributed exactly-once claim.

SHA-256 checks verify stored integrity and lineage consistency under the cooperating local-user model; they do not authenticate a history against an adversary able to rewrite the databases and recompute hashes. SQLite transaction behavior is exercised under ordinary local filesystem operation, without a production power-loss certification. Personal learning and the full-resynchronization challenge remain pending.

## Recorded authoring verification — 2026-12-03 (America/New_York)

The full quality runner passed: Ruff lint and format, pytest, dependency consistency, hash-locked dependency audit, source/wheel builds, and a clean installed-wheel demonstration.

- Tests: 114 collected, 0 failures, 0 errors, 0 skipped.
- Statements: 338/343 (98.54%).
- Branches: 134/138 (97.10%).
- Combined coverage: 98.13%.
- Dependency audit: 39 distributions, 0 known findings at audit time.
- Installed wheel: verified package import from isolated environment; real synthetic demo passed; temporary wheel environment removed.

Machine-readable measurements: [quality.json](quality.json). Actual captured demonstration: [demo.txt](demo.txt). This authoring evidence is distinct from Linux GitHub Actions; the batch release checkpoint records the matching published SHA and successful CI run. Dependency audit coverage does not constitute a complete native-library or container image security assessment. Personal documentation review, code walkthrough and independent practice remain pending.
