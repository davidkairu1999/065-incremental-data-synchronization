"""Atomic source journals and replica checkpoints with explicit lineage validation."""

from __future__ import annotations

import hashlib
import json
import os
import re
import sqlite3
import uuid
from contextlib import closing, contextmanager
from datetime import UTC, datetime
from pathlib import Path

FORMAT = "project100-syncdb"
VERSION = 1
APPLICATION_ID = 65001065
MAX_JOURNAL_ROWS = 10000
MAX_RECORDS = 10000
MAX_BATCH = 1000
MAX_SQLITE_VALUE_BYTES = 16384
GENESIS = "0" * 64
IDENTIFIER = re.compile(r"[A-Za-z0-9_-]{1,64}\Z")
HASH = re.compile(r"[0-9a-f]{64}\Z")
BASE_SCHEMA = """
CREATE TABLE metadata(singleton INTEGER PRIMARY KEY CHECK(singleton=1),
    format TEXT NOT NULL,version INTEGER NOT NULL,role TEXT NOT NULL,source_id TEXT NOT NULL);
CREATE TABLE records(id TEXT PRIMARY KEY,name TEXT NOT NULL,
    amount_cents INTEGER NOT NULL CHECK(amount_cents BETWEEN 0 AND 100000000));
"""
SOURCE_SCHEMA = """
CREATE TABLE journal(seq INTEGER PRIMARY KEY,operation TEXT NOT NULL,entity_id TEXT NOT NULL,
    before_json TEXT NOT NULL,after_json TEXT NOT NULL,occurred_at TEXT NOT NULL,
    previous_hash TEXT NOT NULL,entry_hash TEXT NOT NULL);
CREATE TRIGGER journal_no_update BEFORE UPDATE ON journal
    BEGIN SELECT RAISE(ABORT,'journal is append-only'); END;
CREATE TRIGGER journal_no_delete BEFORE DELETE ON journal
    BEGIN SELECT RAISE(ABORT,'journal is append-only'); END;
CREATE TRIGGER journal_contiguous BEFORE INSERT ON journal
    WHEN NEW.seq != (SELECT coalesce(max(seq),0)+1 FROM journal)
    BEGIN SELECT RAISE(ABORT,'noncontiguous journal sequence'); END;
"""
REPLICA_SCHEMA = """
CREATE TABLE checkpoint(singleton INTEGER PRIMARY KEY CHECK(singleton=1),
    last_seq INTEGER NOT NULL,entry_hash TEXT NOT NULL);
"""


class SyncError(ValueError):
    """A predictable identity, data, history or transaction failure."""


def _path(value):
    try:
        p = Path(os.path.abspath(value))
        if p != p.resolve() or p.is_symlink():
            raise SyncError("symbolic-link paths are not permitted")
        return p
    except (TypeError, ValueError, OSError, RuntimeError) as exc:
        raise SyncError("invalid or symbolic-link database path") from exc


def _distinct(source, replica):
    source, replica = _path(source), _path(replica)
    if source == replica or (
        source.exists() and replica.exists() and os.path.samefile(source, replica)
    ):
        raise SyncError("source and replica must be distinct files")
    return source, replica


def _canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"))


def _identifier(value):
    if not isinstance(value, str) or not IDENTIFIER.fullmatch(value):
        raise SyncError("invalid record identifier")
    return value


def _record(value):
    if not isinstance(value, dict) or set(value) != {"id", "name", "amount_cents"}:
        raise SyncError("record schema mismatch")
    _identifier(value["id"])
    name = value["name"]
    if not isinstance(name, str) or not 1 <= len(name) <= 100 or not name.strip():
        raise SyncError("invalid record name")
    try:
        name.encode("utf-8")
    except UnicodeError as exc:
        raise SyncError("invalid record text encoding") from exc
    if any(ord(c) < 32 or ord(c) == 127 for c in name):
        raise SyncError("control character in record name")
    amount = value["amount_cents"]
    if type(amount) is not int or not 0 <= amount <= 100000000:
        raise SyncError("invalid integer cents")
    return dict(value)


def _decode(text):
    if not isinstance(text, str) or len(text) > 4096:
        raise SyncError("invalid journal payload bounds")
    try:
        value = json.loads(text)
    except (ValueError, RecursionError) as exc:
        raise SyncError("invalid journal JSON") from exc
    if value is not None:
        _record(value)
    if _canonical(value) != text:
        raise SyncError("noncanonical journal payload")
    return value


def _schema_definitions():
    with closing(sqlite3.connect(":memory:")) as connection:
        connection.executescript(BASE_SCHEMA + SOURCE_SCHEMA + REPLICA_SCHEMA)
        return {
            name: " ".join(sql.split())
            for name, sql in connection.execute(
                "SELECT name,sql FROM sqlite_master WHERE type IN ('table','trigger')"
            )
        }


SCHEMA_DEFINITIONS = _schema_definitions()


def _owned(connection, expected_role=None):
    if (
        connection.execute("PRAGMA application_id").fetchone()[0] != APPLICATION_ID
        or connection.execute("PRAGMA user_version").fetchone()[0] != VERSION
    ):
        raise SyncError("unowned or unsupported database")
    definitions = connection.execute(
        "SELECT name,sql FROM sqlite_master WHERE type IN ('table','trigger') LIMIT 16"
    ).fetchall()
    names = set()
    for name, definition in definitions:
        if (
            not isinstance(definition, str)
            or name not in SCHEMA_DEFINITIONS
            or " ".join(definition.split()) != SCHEMA_DEFINITIONS[name]
        ):
            raise SyncError("database schema or guard definition mismatch")
        names.add(name)
    metadata = connection.execute(
        "SELECT singleton,format,version,role,source_id FROM metadata LIMIT 2"
    ).fetchall()
    if len(metadata) != 1:
        raise SyncError("invalid ownership metadata")
    row = dict(metadata[0])
    if (
        row["singleton"] != 1
        or row["format"] != FORMAT
        or row["version"] != VERSION
        or row["role"] not in ("source", "replica")
        or (expected_role and row["role"] != expected_role)
    ):
        raise SyncError("database role or format mismatch")
    try:
        identity = uuid.UUID(row["source_id"])
        if identity.version != 4 or str(identity) != row["source_id"]:
            raise ValueError
    except (ValueError, TypeError, AttributeError) as exc:
        raise SyncError("invalid source identity") from exc
    expected = {"metadata", "records", "checkpoint"}
    if row["role"] == "source":
        expected = {
            "metadata",
            "records",
            "journal",
            "journal_no_update",
            "journal_no_delete",
            "journal_contiguous",
        }
    if names != expected or connection.execute("PRAGMA journal_mode").fetchone()[0] != "delete":
        raise SyncError("unsupported database schema, guards or journal mode")
    return row


@contextmanager
def _connection(path, role=None, writable=False):
    p = _path(path)
    if not p.is_file():
        raise SyncError("database requires explicit initialization")
    connection = None
    try:
        connection = sqlite3.connect(
            p.as_uri() + ("?mode=rw" if writable else "?mode=ro"), uri=True, timeout=5
        )
        connection.setlimit(sqlite3.SQLITE_LIMIT_LENGTH, MAX_SQLITE_VALUE_BYTES)
        connection.row_factory = sqlite3.Row
        connection.execute("PRAGMA foreign_keys=ON")
        _owned(connection, role)
        yield connection
    except sqlite3.Error as exc:
        raise SyncError("database access or transaction failed") from exc
    finally:
        if connection is not None:
            connection.close()


def _initialize(path, role, source_id):
    p = _path(path)
    try:
        fd = os.open(p, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        os.close(fd)
    except OSError as exc:
        raise SyncError("initialization requires a new path") from exc
    try:
        with closing(sqlite3.connect(p, timeout=5)) as connection, connection:
            connection.executescript(
                BASE_SCHEMA + (SOURCE_SCHEMA if role == "source" else REPLICA_SCHEMA)
            )
            connection.execute(f"PRAGMA application_id={APPLICATION_ID}")
            connection.execute(f"PRAGMA user_version={VERSION}")
            connection.execute(
                "INSERT INTO metadata VALUES (1,?,?,?,?)", (FORMAT, VERSION, role, source_id)
            )
            if role == "replica":
                connection.execute("INSERT INTO checkpoint VALUES (1,0,?)", (GENESIS,))
    except sqlite3.Error as exc:
        raise SyncError("initialization failed; incomplete file retained") from exc
    return {"role": role, "source_id": source_id, "version": VERSION}


def initialize_source(path):
    return _initialize(path, "source", str(uuid.uuid4()))


def _read_records(connection):
    rows = connection.execute(
        "SELECT id,name,amount_cents FROM records ORDER BY id LIMIT ?", (MAX_RECORDS + 1,)
    ).fetchall()
    if len(rows) > MAX_RECORDS:
        raise SyncError("record count limit exceeded")
    return {r["id"]: _record(dict(r)) for r in rows}


def _entry_hash(source_id, entry):
    content = {
        key: entry[key]
        for key in (
            "seq",
            "operation",
            "entity_id",
            "before_json",
            "after_json",
            "occurred_at",
            "previous_hash",
        )
    }
    return hashlib.sha256(_canonical({"source_id": source_id, **content}).encode()).hexdigest()


def _apply(state, entry):
    before, after = _decode(entry["before_json"]), _decode(entry["after_json"])
    key, operation = _identifier(entry["entity_id"]), entry["operation"]
    if state.get(key) != before:
        raise SyncError("journal before-image disagrees with history")
    if operation == "insert":
        valid = before is None and after is not None
    elif operation == "update":
        valid = before is not None and after is not None
    elif operation == "delete":
        valid = before is not None and after is None
    else:
        raise SyncError("invalid journal operation")
    if not valid or (before and before["id"] != key) or (after and after["id"] != key):
        raise SyncError("invalid journal transition")
    if after is None:
        state.pop(key)
    else:
        state[key] = after
    if len(state) > MAX_RECORDS:
        raise SyncError("historical record count limit exceeded")


def _snapshot(connection):
    identity = _owned(connection, "source")["source_id"]
    entries = [
        dict(r)
        for r in connection.execute(
            "SELECT * FROM journal ORDER BY seq LIMIT ?", (MAX_JOURNAL_ROWS + 1,)
        )
    ]
    if len(entries) > MAX_JOURNAL_ROWS:
        raise SyncError("journal count limit exceeded")
    state, previous = {}, GENESIS
    for seq, entry in enumerate(entries, 1):
        for field, limit in (
            ("operation", 6),
            ("entity_id", 64),
            ("before_json", 4096),
            ("after_json", 4096),
            ("occurred_at", 40),
            ("previous_hash", 64),
            ("entry_hash", 64),
        ):
            if not isinstance(entry[field], str) or not 1 <= len(entry[field]) <= limit:
                raise SyncError("invalid journal field type or bounds")
        _decode(entry["before_json"])
        _decode(entry["after_json"])
        if (
            type(entry["seq"]) is not int
            or entry["seq"] != seq
            or entry["previous_hash"] != previous
        ):
            raise SyncError("inconsistent journal sequence or hash chain")
        timestamp = entry["occurred_at"]
        if not isinstance(timestamp, str) or len(timestamp) > 40:
            raise SyncError("invalid journal timestamp")
        try:
            parsed = datetime.fromisoformat(timestamp)
            if (
                parsed.tzinfo is None
                or parsed.utcoffset().total_seconds() != 0
                or parsed.isoformat() != timestamp
            ):
                raise ValueError
        except (ValueError, OverflowError) as exc:
            raise SyncError("invalid UTC journal timestamp") from exc
        if (
            not isinstance(entry["entry_hash"], str)
            or not HASH.fullmatch(entry["entry_hash"])
            or _entry_hash(identity, entry) != entry["entry_hash"]
        ):
            raise SyncError("journal integrity hash mismatch")
        _apply(state, entry)
        previous = entry["entry_hash"]
    if state != _read_records(connection):
        raise SyncError("source state disagrees with journal")
    return identity, entries, state


def initialize_replica(source, replica):
    source, replica = _distinct(source, replica)
    with _connection(source, "source") as connection:
        connection.execute("BEGIN")
        identity, _entries, _state = _snapshot(connection)
        return _initialize(replica, "replica", identity)


def mutate(source, operation, record_id, name=None, amount_cents=None, fail_after_journal=False):
    key = _identifier(record_id)
    if operation not in ("insert", "update", "delete"):
        raise SyncError("unknown mutation operation")
    if operation == "delete":
        if name is not None or amount_cents is not None:
            raise SyncError("delete accepts only an identifier")
        after = None
    else:
        after = _record({"id": key, "name": name, "amount_cents": amount_cents})
    with _connection(source, "source", writable=True) as connection, connection:
        connection.execute("BEGIN IMMEDIATE")
        identity, entries, state = _snapshot(connection)
        if len(entries) >= MAX_JOURNAL_ROWS:
            raise SyncError("journal capacity reached")
        before = state.get(key)
        if (operation == "insert" and before is not None) or (
            operation != "insert" and before is None
        ):
            raise SyncError("mutation existence precondition failed")
        seq = len(entries) + 1
        entry = {
            "seq": seq,
            "operation": operation,
            "entity_id": key,
            "before_json": _canonical(before),
            "after_json": _canonical(after),
            "occurred_at": datetime.now(UTC).isoformat(),
            "previous_hash": entries[-1]["entry_hash"] if entries else GENESIS,
        }
        _apply(state, entry)
        entry["entry_hash"] = _entry_hash(identity, entry)
        connection.execute("INSERT INTO journal VALUES (?,?,?,?,?,?,?,?)", tuple(entry.values()))
        if after is None:
            connection.execute("DELETE FROM records WHERE id=?", (key,))
        else:
            connection.execute(
                "INSERT INTO records VALUES (?,?,?) ON CONFLICT(id) DO UPDATE SET "
                "name=excluded.name,amount_cents=excluded.amount_cents",
                (key, after["name"], after["amount_cents"]),
            )
        if fail_after_journal:
            raise SyncError("injected source mutation failure")
        return {"sequence": seq, "operation": operation, "id": key}


def _checkpoint(connection, identity, entries):
    if _owned(connection, "replica")["source_id"] != identity:
        raise SyncError("replica belongs to another source lineage")
    rows = connection.execute("SELECT singleton,last_seq,entry_hash FROM checkpoint").fetchall()
    if len(rows) != 1 or rows[0]["singleton"] != 1:
        raise SyncError("invalid replica checkpoint")
    seq, digest = rows[0]["last_seq"], rows[0]["entry_hash"]
    if type(seq) is not int or not 0 <= seq <= len(entries):
        raise SyncError("replica checkpoint outside source history")
    expected = GENESIS if seq == 0 else entries[seq - 1]["entry_hash"]
    if digest != expected:
        raise SyncError("replica checkpoint hash mismatch")
    state = {}
    for entry in entries[:seq]:
        _apply(state, entry)
    if state != _read_records(connection):
        raise SyncError("replica state disagrees with checkpoint")
    return seq, state


def synchronize(source, replica, batch_size=100, fail_after=None):
    source, replica = _distinct(source, replica)
    if type(batch_size) is not int or not 1 <= batch_size <= MAX_BATCH:
        raise SyncError("batch_size must be an integer from 1 through 1000")
    if fail_after is not None and (type(fail_after) is not int or fail_after < 0):
        raise SyncError("fail_after must be a nonnegative integer")
    with _connection(source, "source") as source_connection:
        source_connection.execute("BEGIN")
        identity, entries, _state = _snapshot(source_connection)
        with _connection(replica, "replica", writable=True) as destination, destination:
            destination.execute("BEGIN IMMEDIATE")
            checkpoint, _prefix = _checkpoint(destination, identity, entries)
            selected = entries[checkpoint : checkpoint + batch_size]
            if fail_after == 0:
                raise SyncError("injected replication failure")
            for number, entry in enumerate(selected, 1):
                after = _decode(entry["after_json"])
                if after is None:
                    destination.execute("DELETE FROM records WHERE id=?", (entry["entity_id"],))
                else:
                    destination.execute(
                        "INSERT INTO records VALUES (?,?,?) ON CONFLICT(id) DO UPDATE SET "
                        "name=excluded.name,amount_cents=excluded.amount_cents",
                        (after["id"], after["name"], after["amount_cents"]),
                    )
                destination.execute(
                    "UPDATE checkpoint SET last_seq=?,entry_hash=? WHERE singleton=1",
                    (entry["seq"], entry["entry_hash"]),
                )
                if fail_after is not None and number >= fail_after:
                    raise SyncError("injected replication failure")
            position = selected[-1]["seq"] if selected else checkpoint
            return {
                "applied": len(selected),
                "checkpoint": position,
                "source_head": len(entries),
                "remaining": len(entries) - position,
            }


@contextmanager
def _pair(source, replica):
    source, replica = _distinct(source, replica)
    with _connection(source, "source") as src, _connection(replica, "replica") as dst:
        src.execute("BEGIN")
        dst.execute("BEGIN")
        identity, entries, current = _snapshot(src)
        checkpoint, prefix = _checkpoint(dst, identity, entries)
        yield identity, entries, current, checkpoint, prefix


def status(source, replica):
    with _pair(source, replica) as (identity, entries, current, checkpoint, prefix):
        return {
            "source_id": identity,
            "source_head": len(entries),
            "checkpoint": checkpoint,
            "pending": len(entries) - checkpoint,
            "source_records": len(current),
            "replica_records": len(prefix),
        }


def _state_hash(state):
    return hashlib.sha256(_canonical([state[key] for key in sorted(state)]).encode()).hexdigest()


def reconcile(source, replica):
    with _pair(source, replica) as (_identity, entries, current, checkpoint, prefix):
        return {
            "equivalent": current == prefix,
            "source_count": len(current),
            "replica_count": len(prefix),
            "source_sha256": _state_hash(current),
            "replica_sha256": _state_hash(prefix),
            "source_head": len(entries),
            "checkpoint": checkpoint,
        }


def records(path):
    with _connection(path) as connection:
        connection.execute("BEGIN")
        state = _read_records(connection)
        return [state[key] for key in sorted(state)]
