"""Behavioral replication contracts against real SQLite source and replica files."""

import hashlib
import json
import sqlite3
from contextlib import closing
from uuid import UUID

import pytest

from syncdb import core
from syncdb.core import (
    SyncError,
    initialize_replica,
    initialize_source,
    mutate,
    reconcile,
    records,
    status,
    synchronize,
)


def pair(tmp_path):
    source, replica = tmp_path / "source.sqlite", tmp_path / "replica.sqlite"
    initialize_source(source)
    initialize_replica(source, replica)
    return source, replica


def write(db, statement, parameters=()):
    with closing(sqlite3.connect(db)) as connection, connection:
        connection.execute(statement, parameters)


def disable_journal_guards(db):
    with closing(sqlite3.connect(db)) as connection, connection:
        guards = connection.execute(
            "SELECT name,sql FROM sqlite_master WHERE type='trigger' AND tbl_name='journal'"
        ).fetchall()
        for name, _sql in guards:
            connection.execute('DROP TRIGGER "' + name.replace('"', '""') + '"')
    return [sql for _name, sql in guards]


def restore_guards(db, guards):
    with closing(sqlite3.connect(db)) as connection, connection:
        for sql in guards:
            connection.execute(sql)


def rehash_journal(db):
    """Rebuild checksums of deliberate corruption to exercise transition checks too."""
    with closing(sqlite3.connect(db)) as connection, connection:
        connection.row_factory = sqlite3.Row
        source_id = connection.execute("SELECT source_id FROM metadata").fetchone()[0]
        rows = connection.execute("SELECT * FROM journal ORDER BY seq").fetchall()
        previous = "0" * 64
        for row in rows:
            content = dict(row)
            content.pop("entry_hash")
            content["previous_hash"] = previous
            content["source_id"] = source_id
            digest = hashlib.sha256(
                json.dumps(content, sort_keys=True, separators=(",", ":")).encode()
            ).hexdigest()
            connection.execute(
                "UPDATE journal SET previous_hash=?,entry_hash=? WHERE seq=?",
                (previous, digest, row["seq"]),
            )
            previous = digest


def test_explicit_initialization_and_source_lineage(tmp_path):
    source, replica = tmp_path / "source.sqlite", tmp_path / "replica.sqlite"
    initialized = initialize_source(source)
    assert initialized["role"] == "source" and initialized["version"] == 1
    assert str(UUID(initialized["source_id"])) == initialized["source_id"]
    created = initialize_replica(source, replica)
    assert created == {"role": "replica", "version": 1, "source_id": initialized["source_id"]}
    assert status(source, replica) == {
        "source_id": initialized["source_id"],
        "source_head": 0,
        "checkpoint": 0,
        "pending": 0,
        "source_records": 0,
        "replica_records": 0,
    }
    result = reconcile(source, replica)
    assert result["equivalent"] and result["source_count"] == result["replica_count"] == 0
    assert result["source_sha256"] == result["replica_sha256"]
    assert len(result["source_sha256"]) == 64


def test_insert_update_delete_bounded_batches_noops_and_restart(tmp_path):
    source, replica = pair(tmp_path)
    assert mutate(source, "insert", "b", "Beta", 250) == {
        "sequence": 1,
        "operation": "insert",
        "id": "b",
    }
    mutate(source, "insert", "a", "Alpha", 0)
    first = synchronize(source, replica, batch_size=1)
    assert first == {"applied": 1, "checkpoint": 1, "source_head": 2, "remaining": 1}
    assert records(replica) == [{"id": "b", "name": "Beta", "amount_cents": 250}]
    assert not reconcile(source, replica)["equivalent"]
    assert synchronize(source, replica, batch_size=1)["checkpoint"] == 2
    assert (
        records(replica)
        == records(source)
        == [
            {"id": "a", "name": "Alpha", "amount_cents": 0},
            {"id": "b", "name": "Beta", "amount_cents": 250},
        ]
    )
    mutate(source, "update", "a", "Alpha revised", 1234)
    mutate(source, "delete", "b")
    mutate(source, "insert", "c", "Gamma", 500)
    assert synchronize(source, replica, batch_size=2) == {
        "applied": 2,
        "checkpoint": 4,
        "source_head": 5,
        "remaining": 1,
    }
    assert records(replica) == [{"id": "a", "name": "Alpha revised", "amount_cents": 1234}]
    assert synchronize(source, replica)["applied"] == 1
    assert records(replica) == records(source)
    assert synchronize(source, replica) == {
        "applied": 0,
        "checkpoint": 5,
        "source_head": 5,
        "remaining": 0,
    }
    outcome = reconcile(source, replica)
    assert outcome["equivalent"] and outcome["source_count"] == 2
    assert outcome["source_sha256"] == outcome["replica_sha256"]


def test_delete_then_reinsert_same_identifier_preserves_journal_history(tmp_path):
    source, replica = pair(tmp_path)
    mutate(source, "insert", "a", "Before", 100)
    mutate(source, "delete", "a")
    mutate(source, "insert", "a", "After", 300)
    assert synchronize(source, replica)["applied"] == 3
    assert records(replica) == [{"id": "a", "name": "After", "amount_cents": 300}]
    assert status(source, replica)["source_head"] == 3


def test_same_value_update_is_an_explicit_journal_change(tmp_path):
    source, replica = pair(tmp_path)
    mutate(source, "insert", "a", "Same", 10)
    mutate(source, "update", "a", "Same", 10)
    assert synchronize(source, replica)["applied"] == 2
    assert records(replica) == [{"id": "a", "name": "Same", "amount_cents": 10}]


@pytest.mark.parametrize("fail_after", [0, 1, 2])
def test_destination_batch_failure_rolls_back_data_and_checkpoint(tmp_path, fail_after):
    source, replica = pair(tmp_path)
    mutate(source, "insert", "a", "A", 1)
    synchronize(source, replica)
    mutate(source, "update", "a", "A revised", 2)
    mutate(source, "insert", "b", "B", 3)
    before_records, before_status = records(replica), status(source, replica)
    with pytest.raises(SyncError):
        synchronize(source, replica, batch_size=2, fail_after=fail_after)
    assert records(replica) == before_records
    assert status(source, replica) == before_status
    assert synchronize(source, replica)["checkpoint"] == 3
    assert reconcile(source, replica)["equivalent"]


def test_source_failure_rolls_back_mutation_and_journal_without_sequence_gap(tmp_path):
    source, replica = pair(tmp_path)
    with pytest.raises(SyncError):
        mutate(source, "insert", "a", "A", 100, fail_after_journal=True)
    assert records(source) == []
    assert status(source, replica)["source_head"] == 0
    assert mutate(source, "insert", "a", "A", 100)["sequence"] == 1
    assert synchronize(source, replica)["checkpoint"] == 1


@pytest.mark.parametrize("operation", ["update", "delete"])
def test_missing_record_mutation_fails_without_journal_advance(tmp_path, operation):
    source, replica = pair(tmp_path)
    options = {"name": "Missing", "amount_cents": 10} if operation == "update" else {}
    with pytest.raises(SyncError):
        mutate(source, operation, "missing", **options)
    assert status(source, replica)["source_head"] == 0


def test_insert_conflict_and_delete_extra_payload_fail(tmp_path):
    source, replica = pair(tmp_path)
    mutate(source, "insert", "a", "A", 100)
    for operation, name, cents in [
        ("insert", "Again", 200),
        ("delete", "A", None),
        ("delete", None, 0),
    ]:
        with pytest.raises(SyncError):
            mutate(source, operation, "a", name, cents)
    assert status(source, replica)["source_head"] == 1


@pytest.mark.parametrize("identifier", ["", "../other", "space id", "é", "a" * 65, 12, None])
def test_invalid_identifiers_are_rejected(tmp_path, identifier):
    source, replica = pair(tmp_path)
    with pytest.raises(SyncError):
        mutate(source, "insert", identifier, "A", 0)
    assert status(source, replica)["source_head"] == 0


@pytest.mark.parametrize("name", ["", " ", "a" * 101, "line\nbreak", "nul\x00", "\ud800", 12, None])
def test_invalid_names_are_rejected(tmp_path, name):
    source, replica = pair(tmp_path)
    with pytest.raises(SyncError):
        mutate(source, "insert", "a", name, 0)
    assert status(source, replica)["source_head"] == 0


@pytest.mark.parametrize("amount", [-1, 100000001, True, False, 1.0, "1", None])
def test_amount_requires_bounded_native_integer(tmp_path, amount):
    source, replica = pair(tmp_path)
    with pytest.raises(SyncError):
        mutate(source, "insert", "a", "A", amount)
    assert status(source, replica)["source_head"] == 0


@pytest.mark.parametrize("batch_size", [0, -1, 1001, True, 1.5, "1", None])
def test_batch_size_bounds(tmp_path, batch_size):
    source, replica = pair(tmp_path)
    with pytest.raises(SyncError):
        synchronize(source, replica, batch_size=batch_size)


@pytest.mark.parametrize("fail_after", [-1, True, 1.5, "1"])
def test_failure_injection_argument_is_strict(tmp_path, fail_after):
    source, replica = pair(tmp_path)
    with pytest.raises(SyncError):
        synchronize(source, replica, fail_after=fail_after)


@pytest.mark.parametrize("operation", ["upsert", "", None, 1])
def test_unknown_operation_is_rejected(tmp_path, operation):
    source, replica = pair(tmp_path)
    with pytest.raises(SyncError):
        mutate(source, operation, "a", "A", 1)


def test_replication_reads_source_without_modifying_bytes_or_mtime(tmp_path, monkeypatch):
    source, replica = pair(tmp_path)
    mutate(source, "insert", "a", "A", 100)
    before = source.read_bytes(), source.stat().st_mtime_ns
    actual_connect = sqlite3.connect
    source_accesses = []

    def traced_connect(database, *args, **kwargs):
        if str(source) in str(database):
            source_accesses.append((str(database), kwargs.get("uri")))
        return actual_connect(database, *args, **kwargs)

    monkeypatch.setattr(sqlite3, "connect", traced_connect)
    synchronize(source, replica)
    status(source, replica)
    reconcile(source, replica)
    assert source_accesses and all("mode=ro" in url and uri for url, uri in source_accesses)
    assert (source.read_bytes(), source.stat().st_mtime_ns) == before


def test_journal_update_delete_are_blocked_by_database_triggers(tmp_path):
    source, replica = pair(tmp_path)
    mutate(source, "insert", "a", "A", 10)
    for sql in ["UPDATE journal SET operation='delete'", "DELETE FROM journal"]:
        with closing(sqlite3.connect(source)) as connection, pytest.raises(sqlite3.DatabaseError):
            connection.execute(sql)
    assert synchronize(source, replica)["applied"] == 1


@pytest.mark.parametrize("corruption", ["hash", "gap", "payload", "date"])
def test_corrupted_journal_fails_closed_and_preserves_replica(tmp_path, corruption):
    source, replica = pair(tmp_path)
    mutate(source, "insert", "a", "A", 10)
    mutate(source, "update", "a", "B", 20)
    before = replica.read_bytes()
    guards = disable_journal_guards(source)
    changes = {
        "hash": ("UPDATE journal SET entry_hash=? WHERE seq=1", ("0" * 64,)),
        "gap": ("DELETE FROM journal WHERE seq=1", ()),
        "payload": ("UPDATE journal SET after_json=? WHERE seq=1", ('{"invalid":true}',)),
        "date": ("UPDATE journal SET occurred_at=? WHERE seq=1", ("not-a-date",)),
    }
    sql, parameters = changes[corruption]
    write(source, sql, parameters)
    restore_guards(source, guards)
    with pytest.raises(SyncError):
        synchronize(source, replica)
    assert replica.read_bytes() == before


def test_source_state_must_match_validated_journal(tmp_path):
    source, replica = pair(tmp_path)
    mutate(source, "insert", "a", "A", 10)
    write(source, "UPDATE records SET amount_cents=99")
    with pytest.raises(SyncError):
        synchronize(source, replica)
    assert records(replica) == []


def test_replica_state_must_match_its_checkpoint_history(tmp_path):
    source, replica = pair(tmp_path)
    mutate(source, "insert", "a", "A", 10)
    synchronize(source, replica)
    write(replica, "UPDATE records SET amount_cents=99")
    with pytest.raises(SyncError):
        synchronize(source, replica)


@pytest.mark.parametrize("column,value", [("last_seq", 99), ("entry_hash", "f" * 64)])
def test_corrupt_replica_checkpoint_is_not_advanced(tmp_path, column, value):
    source, replica = pair(tmp_path)
    mutate(source, "insert", "a", "A", 10)
    write(replica, f"UPDATE checkpoint SET {column}=?", (value,))
    before = replica.read_bytes()
    with pytest.raises(SyncError):
        synchronize(source, replica)
    assert replica.read_bytes() == before


def test_source_identity_mismatch_is_rejected(tmp_path):
    source, replica = pair(tmp_path)
    other = tmp_path / "other.sqlite"
    initialize_source(other)
    with pytest.raises(SyncError):
        synchronize(other, replica)


@pytest.mark.parametrize("existing", [b"", b"unrelated data"])
def test_initialization_refuses_existing_files_without_modification(tmp_path, existing):
    source = tmp_path / "source.sqlite"
    source.write_bytes(existing)
    with pytest.raises(SyncError):
        initialize_source(source)
    assert source.read_bytes() == existing


def test_unrelated_database_and_wrong_role_are_rejected(tmp_path):
    source, replica = pair(tmp_path)
    unrelated = tmp_path / "unrelated.sqlite"
    write(unrelated, "CREATE TABLE user_data(id INTEGER)")
    before = unrelated.read_bytes()
    with pytest.raises(SyncError):
        records(unrelated)
    with pytest.raises(SyncError):
        mutate(replica, "insert", "a", "A", 10)
    with pytest.raises(SyncError):
        synchronize(replica, source)
    assert unrelated.read_bytes() == before


def test_same_file_and_hardlink_aliases_are_rejected(tmp_path):
    source, replica = pair(tmp_path)
    with pytest.raises(SyncError):
        synchronize(source, source)
    with pytest.raises(SyncError):
        initialize_replica(source, source)
    alias = tmp_path / "alias.sqlite"
    alias.hardlink_to(source)
    before = source.read_bytes()
    with pytest.raises(SyncError):
        synchronize(source, alias)
    assert source.read_bytes() == before


def test_symlink_path_is_rejected(tmp_path):
    source, replica = pair(tmp_path)
    link = tmp_path / "source-link.sqlite"
    link.symlink_to(source)
    with pytest.raises(SyncError):
        synchronize(link, replica)


def test_journal_and_record_caps_preserve_existing_state(tmp_path, monkeypatch):
    source, replica = pair(tmp_path)
    monkeypatch.setattr(core, "MAX_RECORDS", 1)
    mutate(source, "insert", "a", "A", 10)
    with pytest.raises(SyncError):
        mutate(source, "insert", "b", "B", 20)
    assert records(source) == [{"id": "a", "name": "A", "amount_cents": 10}]
    monkeypatch.setattr(core, "MAX_JOURNAL_ROWS", 1)
    with pytest.raises(SyncError):
        mutate(source, "update", "a", "Again", 11)
    assert status(source, replica)["source_head"] == 1


def test_reconciliation_hash_is_order_independent_and_changes_with_records(tmp_path):
    source, replica = pair(tmp_path)
    mutate(source, "insert", "b", "B", 20)
    mutate(source, "insert", "a", "A", 10)
    synchronize(source, replica)
    first = reconcile(source, replica)
    assert first == reconcile(source, replica)
    mutate(source, "update", "a", "A", 11)
    different = reconcile(source, replica)
    assert different["source_sha256"] != first["source_sha256"]
    assert different["replica_sha256"] == first["replica_sha256"]
    synchronize(source, replica)
    assert (
        reconcile(source, replica)["source_sha256"] == reconcile(source, replica)["replica_sha256"]
    )


@pytest.mark.parametrize(
    "column,value,sequence",
    [
        ("before_json", '{"amount_cents":999,"id":"a","name":"A"}', 2),
        ("after_json", '{"amount_cents":10,"id":"different","name":"A"}', 1),
        ("after_json", "null", 1),
        ("operation", "upsert", 1),
        ("before_json", "not-json", 1),
        ("after_json", '{ "amount_cents":10,"id":"a","name":"A"}', 1),
        ("after_json", " " * 4097, 1),
        ("after_json", '{"invalid":true}', 1),
    ],
)
def test_even_rehashed_journal_must_have_valid_payloads_and_transitions(
    tmp_path, column, value, sequence
):
    source, replica = pair(tmp_path)
    mutate(source, "insert", "a", "A", 10)
    mutate(source, "update", "a", "B", 20)
    guards = disable_journal_guards(source)
    write(source, f"UPDATE journal SET {column}=? WHERE seq=?", (value, sequence))
    rehash_journal(source)
    restore_guards(source, guards)
    with pytest.raises(SyncError):
        synchronize(source, replica)
    assert records(replica) == []


@pytest.mark.parametrize(
    "timestamp", ["2026-01-01T00:00:00", "2026-01-01T00:00:00+01:00", "x" * 41]
)
def test_journal_timestamp_must_be_bounded_canonical_utc(tmp_path, timestamp):
    source, replica = pair(tmp_path)
    mutate(source, "insert", "a", "A", 10)
    guards = disable_journal_guards(source)
    write(source, "UPDATE journal SET occurred_at=?", (timestamp,))
    rehash_journal(source)
    restore_guards(source, guards)
    with pytest.raises(SyncError):
        synchronize(source, replica)


@pytest.mark.parametrize(
    "sql",
    [
        "DELETE FROM metadata",
        "UPDATE metadata SET source_id='not-a-uuid'",
        "UPDATE metadata SET source_id='00000000-0000-0000-0000-000000000000'",
        "UPDATE metadata SET version=9",
        "PRAGMA user_version=9",
        "CREATE TABLE unrelated(id INTEGER)",
        "DROP TRIGGER journal_no_update",
        "PRAGMA journal_mode=WAL",
    ],
)
def test_ownership_schema_and_guards_are_checked_before_replication(tmp_path, sql):
    source, replica = pair(tmp_path)
    write(source, sql)
    with pytest.raises(SyncError):
        synchronize(source, replica)
    assert records(replica) == []


def test_missing_checkpoint_and_corrupt_sqlite_are_controlled(tmp_path):
    source, replica = pair(tmp_path)
    write(replica, "DELETE FROM checkpoint")
    with pytest.raises(SyncError):
        synchronize(source, replica)
    corrupted = tmp_path / "corrupt.sqlite"
    corrupted.write_bytes(b"not a SQLite file")
    with pytest.raises(SyncError):
        records(corrupted)


def test_existing_replica_is_never_overwritten(tmp_path):
    source, replica = pair(tmp_path)
    before = replica.read_bytes()
    with pytest.raises(SyncError):
        initialize_replica(source, replica)
    assert replica.read_bytes() == before


def test_existing_history_larger_than_current_caps_is_rejected(tmp_path, monkeypatch):
    source, replica = pair(tmp_path)
    mutate(source, "insert", "a", "A", 1)
    mutate(source, "insert", "b", "B", 2)
    monkeypatch.setattr(core, "MAX_JOURNAL_ROWS", 1)
    with pytest.raises(SyncError):
        synchronize(source, replica)
    monkeypatch.setattr(core, "MAX_JOURNAL_ROWS", 10000)
    monkeypatch.setattr(core, "MAX_RECORDS", 1)
    with pytest.raises(SyncError):
        records(source)


@pytest.mark.parametrize("corruption", ["missing_column", "retyped_column", "changed_trigger"])
def test_correct_object_names_do_not_authorize_different_schema(tmp_path, corruption):
    source, replica = pair(tmp_path)
    if corruption == "missing_column":
        write(source, "ALTER TABLE journal RENAME COLUMN previous_hash TO absent_previous_hash")
    elif corruption == "retyped_column":
        write(source, "DROP TABLE records")
        write(
            source,
            "CREATE TABLE records(id TEXT PRIMARY KEY,name INTEGER NOT NULL,"
            "amount_cents INTEGER NOT NULL CHECK(amount_cents BETWEEN 0 AND 100000000))",
        )
    else:
        write(source, "DROP TRIGGER journal_no_update")
        write(
            source,
            "CREATE TRIGGER journal_no_update BEFORE UPDATE ON journal BEGIN SELECT 1; END",
        )
    before = replica.read_bytes()
    with pytest.raises(SyncError):
        synchronize(source, replica)
    assert replica.read_bytes() == before


@pytest.mark.parametrize(
    "column,value",
    [
        ("operation", b"insert"),
        ("entity_id", b"a"),
        ("before_json", b"null"),
        ("after_json", b"{}"),
        ("occurred_at", b"2026-01-01T00:00:00+00:00"),
        ("previous_hash", b"0" * 64),
        ("entry_hash", b"0" * 64),
        ("after_json", "x" * 20000),
        ("entity_id", "x" * 20000),
        ("occurred_at", "x" * 20000),
    ],
)
def test_blob_and_oversized_journal_columns_fail_without_uncontrolled_exception(
    tmp_path, column, value
):
    source, replica = pair(tmp_path)
    mutate(source, "insert", "a", "A", 1)
    guards = disable_journal_guards(source)
    write(source, f"UPDATE journal SET {column}=?", (value,))
    restore_guards(source, guards)
    before = replica.read_bytes()
    with pytest.raises(SyncError):
        synchronize(source, replica)
    assert replica.read_bytes() == before


@pytest.mark.parametrize(
    "column,value", [("format", "x" * 20000), ("source_id", b"invalid"), ("role", "x" * 20000)]
)
def test_corrupted_metadata_fields_are_bounded_and_controlled(tmp_path, column, value):
    source, replica = pair(tmp_path)
    write(source, f"UPDATE metadata SET {column}=?", (value,))
    with pytest.raises(SyncError):
        synchronize(source, replica)


@pytest.mark.parametrize("value", [None, "null\x00.sqlite", "x" * 5000])
def test_invalid_selected_paths_raise_controlled_errors(tmp_path, value):
    selected = None if value is None else str(tmp_path / value)
    with pytest.raises(SyncError):
        initialize_source(selected)


def test_seeded_mutation_history_matches_independent_dictionary_reference(tmp_path):
    import random

    generator = random.Random(650065)
    source, replica = pair(tmp_path)
    state = {}
    history = [{}]
    checkpoint = 0
    identifiers = [f"record-{number}" for number in range(8)]
    for step in range(40):
        available = [key for key in identifiers if key not in state]
        operations = (["insert"] if available else []) + (["update", "delete"] if state else [])
        operation = generator.choice(operations)
        identifier = generator.choice(available if operation == "insert" else sorted(state))
        if operation == "delete":
            result = mutate(source, operation, identifier)
            del state[identifier]
        else:
            name = f"Synthetic {step}"
            amount = generator.randint(0, 10000)
            result = mutate(source, operation, identifier, name, amount)
            state[identifier] = {"id": identifier, "name": name, "amount_cents": amount}
        assert result["sequence"] == step + 1
        history.append({key: dict(record) for key, record in state.items()})
        if step % 4 == 3:
            batch_size = generator.randint(1, 3)
            if step % 8 == 7:
                previous = records(replica)
                with pytest.raises(SyncError):
                    synchronize(source, replica, batch_size=batch_size, fail_after=1)
                assert records(replica) == previous
                assert status(source, replica)["checkpoint"] == checkpoint
            result = synchronize(source, replica, batch_size=batch_size)
            checkpoint = result["checkpoint"]
            assert records(replica) == [
                history[checkpoint][key] for key in sorted(history[checkpoint])
            ]
            assert records(source) == [state[key] for key in sorted(state)]
    while checkpoint < 40:
        checkpoint = synchronize(source, replica, batch_size=3)["checkpoint"]
        assert records(replica) == [history[checkpoint][key] for key in sorted(history[checkpoint])]
    assert records(replica) == [state[key] for key in sorted(state)]
    assert reconcile(source, replica)["equivalent"]


def test_equal_contents_do_not_imply_checkpoint_has_caught_up(tmp_path):
    source, replica = pair(tmp_path)
    mutate(source, "insert", "transient", "Temporary", 100)
    mutate(source, "delete", "transient")
    compared = reconcile(source, replica)
    assert compared["equivalent"] and compared["source_count"] == compared["replica_count"] == 0
    assert compared["source_head"] == 2 and compared["checkpoint"] == 0
    assert status(source, replica)["pending"] == 2
    assert synchronize(source, replica)["applied"] == 2
    assert status(source, replica)["pending"] == 0


def test_symbolic_link_loop_is_a_controlled_path_failure(tmp_path):
    loop = tmp_path / "loop.sqlite"
    loop.symlink_to(loop.name)
    with pytest.raises(SyncError):
        initialize_source(loop)
    assert loop.is_symlink()
