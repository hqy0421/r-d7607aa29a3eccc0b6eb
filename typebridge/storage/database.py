"""SQLite persistence and transaction primitives.

All resource, owner, and event mutations that describe one API operation use
the same transaction.  The higher layers decide semantics; this module makes
the commit boundary and compare-and-swap behavior explicit.
"""

from __future__ import annotations

from contextlib import contextmanager
import json
from pathlib import Path
import sqlite3
from threading import RLock
from typing import Any, Iterable, Iterator, Mapping, Sequence
import uuid

from ..errors import Conflict, Internal, NotFound
from ..model import (
    MigrationReceipt,
    OwnerEntry,
    ResourceKey,
    ResourceRecord,
    WatchEvent,
    canonical_json,
    deep_copy,
    digest_json,
    utcnow,
)


SCHEMA_VERSION = 1


DDL = """
CREATE TABLE IF NOT EXISTS meta (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS counters (
    name TEXT PRIMARY KEY,
    value INTEGER NOT NULL CHECK(value >= 0)
);
CREATE TABLE IF NOT EXISTS registry_snapshots (
    revision INTEGER PRIMARY KEY,
    fingerprint TEXT NOT NULL UNIQUE,
    content_json TEXT NOT NULL,
    active INTEGER NOT NULL CHECK(active IN (0, 1)),
    created_at TEXT NOT NULL
);
CREATE UNIQUE INDEX IF NOT EXISTS registry_one_active
ON registry_snapshots(active) WHERE active = 1;
CREATE TABLE IF NOT EXISTS resources (
    namespace TEXT NOT NULL,
    name TEXT NOT NULL,
    uid TEXT NOT NULL UNIQUE,
    generation INTEGER NOT NULL CHECK(generation > 0),
    resource_version INTEGER NOT NULL UNIQUE CHECK(resource_version > 0),
    storage_version TEXT NOT NULL,
    registry_revision INTEGER NOT NULL,
    object_json TEXT NOT NULL,
    content_hash TEXT NOT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY(namespace, name)
);
CREATE INDEX IF NOT EXISTS resources_version_idx
ON resources(resource_version);
CREATE TABLE IF NOT EXISTS owners (
    namespace TEXT NOT NULL,
    name TEXT NOT NULL,
    manager TEXT NOT NULL,
    operation TEXT NOT NULL,
    api_version TEXT NOT NULL,
    fields_json TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY(namespace, name, manager),
    FOREIGN KEY(namespace, name) REFERENCES resources(namespace, name) ON DELETE CASCADE
);
CREATE TABLE IF NOT EXISTS events (
    event_id INTEGER PRIMARY KEY AUTOINCREMENT,
    resource_version INTEGER NOT NULL UNIQUE,
    event_type TEXT NOT NULL,
    namespace TEXT NOT NULL,
    name TEXT NOT NULL,
    uid TEXT NOT NULL,
    storage_version TEXT NOT NULL,
    registry_revision INTEGER NOT NULL,
    object_json TEXT,
    owners_json TEXT NOT NULL,
    source TEXT NOT NULL,
    semantic_change INTEGER NOT NULL CHECK(semantic_change IN (0, 1)),
    created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS events_cursor_idx ON events(resource_version);
CREATE TABLE IF NOT EXISTS watch_state (
    singleton INTEGER PRIMARY KEY CHECK(singleton = 1),
    compacted_through INTEGER NOT NULL DEFAULT 0 CHECK(compacted_through >= 0)
);
CREATE TABLE IF NOT EXISTS migration_runs (
    run_id TEXT PRIMARY KEY,
    target_version TEXT NOT NULL,
    registry_revision INTEGER NOT NULL,
    state TEXT NOT NULL,
    last_resource_version INTEGER NOT NULL DEFAULT 0,
    lease_owner TEXT,
    lease_until TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS migration_receipts (
    run_id TEXT NOT NULL,
    namespace TEXT NOT NULL,
    name TEXT NOT NULL,
    source_version TEXT NOT NULL,
    target_version TEXT NOT NULL,
    before_resource_version INTEGER NOT NULL,
    after_resource_version INTEGER,
    outcome TEXT NOT NULL,
    detail TEXT NOT NULL,
    created_at TEXT NOT NULL,
    PRIMARY KEY(run_id, namespace, name, before_resource_version),
    FOREIGN KEY(run_id) REFERENCES migration_runs(run_id) ON DELETE CASCADE
);
CREATE TABLE IF NOT EXISTS fault_controls (
    name TEXT PRIMARY KEY,
    remaining INTEGER NOT NULL CHECK(remaining >= 0),
    payload_json TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS resource_quarantine (
    uid TEXT PRIMARY KEY,
    namespace TEXT NOT NULL,
    name TEXT NOT NULL,
    reason TEXT NOT NULL,
    detail TEXT NOT NULL,
    registry_revision INTEGER NOT NULL,
    storage_version TEXT NOT NULL,
    created_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS repair_receipts (
    receipt_id INTEGER PRIMARY KEY AUTOINCREMENT,
    uid TEXT NOT NULL,
    namespace TEXT NOT NULL,
    name TEXT NOT NULL,
    action TEXT NOT NULL,
    cause TEXT NOT NULL,
    before_storage_version TEXT NOT NULL,
    after_storage_version TEXT,
    before_registry_revision INTEGER NOT NULL,
    after_registry_revision INTEGER,
    detail TEXT NOT NULL,
    created_at TEXT NOT NULL
);
"""


class Database:
    def __init__(self, path: str | Path) -> None:
        self.path = str(path)
        self._lock = RLock()
        if self.path != ":memory:":
            Path(self.path).parent.mkdir(parents=True, exist_ok=True)
        self.initialize()

    def connect(self) -> sqlite3.Connection:
        connection = sqlite3.connect(self.path, timeout=30, isolation_level=None)
        connection.row_factory = sqlite3.Row
        connection.execute("PRAGMA foreign_keys = ON")
        connection.execute("PRAGMA journal_mode = WAL")
        connection.execute("PRAGMA synchronous = FULL")
        connection.execute("PRAGMA busy_timeout = 30000")
        return connection

    def initialize(self) -> None:
        with self._lock:
            connection = self.connect()
            try:
                connection.executescript(DDL)
                connection.execute(
                    "INSERT OR IGNORE INTO meta(key, value) VALUES('schema_version', ?)",
                    (str(SCHEMA_VERSION),),
                )
                connection.execute("INSERT OR IGNORE INTO counters(name, value) VALUES('resource_version', 0)")
                connection.execute("INSERT OR IGNORE INTO watch_state(singleton, compacted_through) VALUES(1, 0)")
                version = int(connection.execute("SELECT value FROM meta WHERE key='schema_version'").fetchone()[0])
                if version != SCHEMA_VERSION:
                    raise Internal("unsupported database schema version", found=version, expected=SCHEMA_VERSION)
            finally:
                connection.close()

    @contextmanager
    def transaction(self, *, immediate: bool = True) -> Iterator["Transaction"]:
        connection = self.connect()
        try:
            connection.execute("BEGIN IMMEDIATE" if immediate else "BEGIN")
            transaction = Transaction(connection)
            yield transaction
            connection.execute("COMMIT")
        except Exception:
            if connection.in_transaction:
                connection.execute("ROLLBACK")
            raise
        finally:
            connection.close()

    @contextmanager
    def read(self) -> Iterator["Transaction"]:
        connection = self.connect()
        try:
            connection.execute("BEGIN")
            yield Transaction(connection)
            connection.execute("COMMIT")
        except Exception:
            if connection.in_transaction:
                connection.execute("ROLLBACK")
            raise
        finally:
            connection.close()

    def checkpoint(self) -> tuple[int, int, int]:
        connection = self.connect()
        try:
            row = connection.execute("PRAGMA wal_checkpoint(PASSIVE)").fetchone()
            return int(row[0]), int(row[1]), int(row[2])
        finally:
            connection.close()

    def integrity_check(self) -> list[str]:
        connection = self.connect()
        try:
            return [str(row[0]) for row in connection.execute("PRAGMA integrity_check")]
        finally:
            connection.close()


class Transaction:
    def __init__(self, connection: sqlite3.Connection) -> None:
        self.connection = connection

    def allocate_resource_version(self) -> int:
        row = self.connection.execute(
            "UPDATE counters SET value = value + 1 WHERE name='resource_version' RETURNING value"
        ).fetchone()
        if row is None:
            raise Internal("resource version counter is missing")
        return int(row[0])

    def current_resource_version(self) -> int:
        row = self.connection.execute("SELECT value FROM counters WHERE name='resource_version'").fetchone()
        return int(row[0]) if row else 0

    def get_resource(self, key: ResourceKey) -> ResourceRecord | None:
        row = self.connection.execute(
            "SELECT * FROM resources WHERE namespace=? AND name=?",
            (key.namespace, key.name),
        ).fetchone()
        return None if row is None else self._resource(row)

    def require_resource(self, key: ResourceKey) -> ResourceRecord:
        record = self.get_resource(key)
        if record is None:
            raise NotFound("resource does not exist", namespace=key.namespace, name=key.name)
        return record

    def list_resources(
        self,
        *,
        namespace: str | None = None,
        after_resource_version: int = 0,
        limit: int = 100,
    ) -> list[ResourceRecord]:
        if namespace is None:
            rows = self.connection.execute(
                "SELECT * FROM resources WHERE resource_version>? ORDER BY resource_version LIMIT ?",
                (after_resource_version, limit),
            ).fetchall()
        else:
            rows = self.connection.execute(
                "SELECT * FROM resources WHERE namespace=? AND resource_version>? ORDER BY resource_version LIMIT ?",
                (namespace, after_resource_version, limit),
            ).fetchall()
        return [self._resource(row) for row in rows]

    def insert_resource(
        self,
        *,
        key: ResourceKey,
        storage_version: str,
        registry_revision: int,
        object: Mapping[str, Any],
        generation: int = 1,
        uid: str | None = None,
        resource_version: int | None = None,
    ) -> ResourceRecord:
        now = utcnow()
        version = resource_version or self.allocate_resource_version()
        uid = uid or str(uuid.uuid4())
        obj = deep_copy(object)
        try:
            self.connection.execute(
                """INSERT INTO resources(
                    namespace,name,uid,generation,resource_version,storage_version,
                    registry_revision,object_json,content_hash,created_at,updated_at
                ) VALUES(?,?,?,?,?,?,?,?,?,?,?)""",
                (
                    key.namespace,
                    key.name,
                    uid,
                    generation,
                    version,
                    storage_version,
                    registry_revision,
                    canonical_json(obj),
                    digest_json(obj),
                    now,
                    now,
                ),
            )
        except sqlite3.IntegrityError as exc:
            raise Conflict("resource already exists", namespace=key.namespace, name=key.name) from exc
        return self.require_resource(key)

    def update_resource(
        self,
        *,
        key: ResourceKey,
        expected_resource_version: int,
        storage_version: str,
        registry_revision: int,
        object: Mapping[str, Any],
        generation: int,
        resource_version: int | None = None,
    ) -> ResourceRecord:
        version = resource_version or self.allocate_resource_version()
        obj = deep_copy(object)
        cursor = self.connection.execute(
            """UPDATE resources SET
                generation=?,resource_version=?,storage_version=?,registry_revision=?,
                object_json=?,content_hash=?,updated_at=?
                WHERE namespace=? AND name=? AND resource_version=?""",
            (
                generation,
                version,
                storage_version,
                registry_revision,
                canonical_json(obj),
                digest_json(obj),
                utcnow(),
                key.namespace,
                key.name,
                expected_resource_version,
            ),
        )
        if cursor.rowcount != 1:
            current = self.get_resource(key)
            raise Conflict(
                "resource changed since it was read",
                namespace=key.namespace,
                name=key.name,
                expectedResourceVersion=str(expected_resource_version),
                currentResourceVersion=None if current is None else str(current.resource_version),
            )
        return self.require_resource(key)

    def delete_resource(self, key: ResourceKey, *, expected_resource_version: int | None = None) -> ResourceRecord:
        current = self.require_resource(key)
        if expected_resource_version is not None and current.resource_version != expected_resource_version:
            raise Conflict(
                "resource changed since it was read",
                expectedResourceVersion=str(expected_resource_version),
                currentResourceVersion=str(current.resource_version),
            )
        self.connection.execute(
            "DELETE FROM resources WHERE namespace=? AND name=?",
            (key.namespace, key.name),
        )
        return current

    def list_owners(self, key: ResourceKey) -> list[OwnerEntry]:
        rows = self.connection.execute(
            "SELECT * FROM owners WHERE namespace=? AND name=? ORDER BY manager",
            (key.namespace, key.name),
        ).fetchall()
        return [
            OwnerEntry(
                manager=str(row["manager"]),
                operation=str(row["operation"]),
                canonical_fields=frozenset(json.loads(row["fields_json"])),
                api_version=str(row["api_version"]),
                updated_at=str(row["updated_at"]),
            )
            for row in rows
        ]

    def replace_owners(self, key: ResourceKey, owners: Sequence[OwnerEntry]) -> None:
        self.connection.execute(
            "DELETE FROM owners WHERE namespace=? AND name=?",
            (key.namespace, key.name),
        )
        for owner in owners:
            self.connection.execute(
                """INSERT INTO owners(
                    namespace,name,manager,operation,api_version,fields_json,updated_at
                ) VALUES(?,?,?,?,?,?,?)""",
                (
                    key.namespace,
                    key.name,
                    owner.manager,
                    owner.operation,
                    owner.api_version,
                    canonical_json(sorted(owner.canonical_fields)),
                    owner.updated_at,
                ),
            )

    def append_event(
        self,
        *,
        resource_version: int,
        event_type: str,
        key: ResourceKey,
        uid: str,
        storage_version: str,
        registry_revision: int,
        object: Mapping[str, Any] | None,
        owners: Sequence[OwnerEntry],
        source: str,
        semantic_change: bool,
    ) -> WatchEvent:
        owners_json = canonical_json([owner.as_dict() for owner in owners])
        cursor = self.connection.execute(
            """INSERT INTO events(
                resource_version,event_type,namespace,name,uid,storage_version,
                registry_revision,object_json,owners_json,source,semantic_change,created_at
            ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?)""",
            (
                resource_version,
                event_type,
                key.namespace,
                key.name,
                uid,
                storage_version,
                registry_revision,
                None if object is None else canonical_json(object),
                owners_json,
                source,
                1 if semantic_change else 0,
                utcnow(),
            ),
        )
        row = self.connection.execute("SELECT * FROM events WHERE event_id=?", (cursor.lastrowid,)).fetchone()
        return self._event(row)

    def list_events(
        self,
        *,
        after_resource_version: int,
        namespace: str | None = None,
        limit: int = 100,
        include_physical: bool = False,
    ) -> list[WatchEvent]:
        clauses = ["resource_version > ?"]
        values: list[Any] = [after_resource_version]
        if namespace is not None:
            clauses.append("namespace = ?")
            values.append(namespace)
        if not include_physical:
            clauses.append("semantic_change = 1")
        values.append(limit)
        rows = self.connection.execute(
            f"SELECT * FROM events WHERE {' AND '.join(clauses)} ORDER BY resource_version LIMIT ?",
            tuple(values),
        ).fetchall()
        return [self._event(row) for row in rows]

    def compact_events(self, through_resource_version: int) -> int:
        current = self.compacted_through()
        target = max(current, through_resource_version)
        cursor = self.connection.execute(
            "DELETE FROM events WHERE resource_version <= ?",
            (target,),
        )
        self.connection.execute(
            "UPDATE watch_state SET compacted_through=? WHERE singleton=1",
            (target,),
        )
        return cursor.rowcount

    def compacted_through(self) -> int:
        row = self.connection.execute(
            "SELECT compacted_through FROM watch_state WHERE singleton=1"
        ).fetchone()
        return int(row[0]) if row else 0

    def save_registry_snapshot(
        self, *, revision: int, fingerprint: str, content: Mapping[str, Any], active: bool
    ) -> None:
        existing = self.connection.execute(
            "SELECT fingerprint FROM registry_snapshots WHERE revision=?",
            (revision,),
        ).fetchone()
        if existing and str(existing[0]) != fingerprint:
            raise Conflict("registry revision has different persisted content", revision=revision)
        if active:
            self.connection.execute("UPDATE registry_snapshots SET active=0 WHERE active=1")
        self.connection.execute(
            """INSERT INTO registry_snapshots(revision,fingerprint,content_json,active,created_at)
               VALUES(?,?,?,?,?)
               ON CONFLICT(revision) DO UPDATE SET active=excluded.active""",
            (revision, fingerprint, canonical_json(content), 1 if active else 0, utcnow()),
        )

    def get_registry_snapshot(self, revision: int) -> dict[str, Any] | None:
        row = self.connection.execute(
            "SELECT * FROM registry_snapshots WHERE revision=?", (revision,)
        ).fetchone()
        if row is None:
            return None
        return {
            "revision": int(row["revision"]),
            "fingerprint": str(row["fingerprint"]),
            "content": json.loads(row["content_json"]),
            "active": bool(row["active"]),
        }

    def reconcile_registry_snapshot(
        self, *, revision: int, fingerprint: str, content: Mapping[str, Any]
    ) -> None:
        """Rewrite a persisted row's fingerprint/serialization in place.

        Used only after the caller has re-parsed the stored content and proven
        it is semantically identical to ``fingerprint``. This migrates rows that
        stored a legacy fingerprint (computed from raw JSON) to the canonical
        form without changing the revision's immutable meaning or the active
        flag.
        """

        self.connection.execute(
            "UPDATE registry_snapshots SET fingerprint=?, content_json=? WHERE revision=?",
            (fingerprint, canonical_json(content), revision),
        )

    def load_registry_snapshots(self) -> list[dict[str, Any]]:
        rows = self.connection.execute(
            "SELECT * FROM registry_snapshots ORDER BY revision"
        ).fetchall()
        return [
            {
                "revision": int(row["revision"]),
                "fingerprint": str(row["fingerprint"]),
                "content": json.loads(row["content_json"]),
                "active": bool(row["active"]),
            }
            for row in rows
        ]

    def create_migration_run(self, run_id: str, target_version: str, registry_revision: int) -> None:
        now = utcnow()
        try:
            self.connection.execute(
                """INSERT INTO migration_runs(
                    run_id,target_version,registry_revision,state,last_resource_version,created_at,updated_at
                ) VALUES(?,?,?,'Pending',0,?,?)""",
                (run_id, target_version, registry_revision, now, now),
            )
        except sqlite3.IntegrityError as exc:
            raise Conflict("migration run already exists", runId=run_id) from exc

    def get_migration_run(self, run_id: str) -> dict[str, Any] | None:
        row = self.connection.execute("SELECT * FROM migration_runs WHERE run_id=?", (run_id,)).fetchone()
        return None if row is None else dict(row)

    def update_migration_run(
        self,
        run_id: str,
        *,
        state: str | None = None,
        last_resource_version: int | None = None,
        lease_owner: str | None = None,
        lease_until: str | None = None,
    ) -> None:
        current = self.get_migration_run(run_id)
        if current is None:
            raise NotFound("migration run does not exist", runId=run_id)
        self.connection.execute(
            """UPDATE migration_runs SET state=?,last_resource_version=?,lease_owner=?,lease_until=?,updated_at=?
               WHERE run_id=?""",
            (
                current["state"] if state is None else state,
                current["last_resource_version"] if last_resource_version is None else last_resource_version,
                current["lease_owner"] if lease_owner is None else lease_owner,
                current["lease_until"] if lease_until is None else lease_until,
                utcnow(),
                run_id,
            ),
        )

    def add_migration_receipt(self, receipt: MigrationReceipt) -> None:
        self.connection.execute(
            """INSERT OR REPLACE INTO migration_receipts(
                run_id,namespace,name,source_version,target_version,before_resource_version,
                after_resource_version,outcome,detail,created_at
            ) VALUES(?,?,?,?,?,?,?,?,?,?)""",
            (
                receipt.run_id,
                receipt.key.namespace,
                receipt.key.name,
                receipt.source_version,
                receipt.target_version,
                receipt.before_resource_version,
                receipt.after_resource_version,
                receipt.outcome,
                receipt.detail,
                receipt.created_at,
            ),
        )

    def migration_receipts(self, run_id: str) -> list[MigrationReceipt]:
        rows = self.connection.execute(
            "SELECT * FROM migration_receipts WHERE run_id=? ORDER BY before_resource_version,namespace,name",
            (run_id,),
        ).fetchall()
        return [
            MigrationReceipt(
                run_id=str(row["run_id"]),
                key=ResourceKey(str(row["namespace"]), str(row["name"])),
                source_version=str(row["source_version"]),
                target_version=str(row["target_version"]),
                before_resource_version=int(row["before_resource_version"]),
                after_resource_version=None if row["after_resource_version"] is None else int(row["after_resource_version"]),
                outcome=str(row["outcome"]),
                detail=str(row["detail"]),
                created_at=str(row["created_at"]),
            )
            for row in rows
        ]

    def set_fault(self, name: str, remaining: int, payload: Mapping[str, Any] | None = None) -> None:
        self.connection.execute(
            """INSERT INTO fault_controls(name,remaining,payload_json,updated_at) VALUES(?,?,?,?)
               ON CONFLICT(name) DO UPDATE SET remaining=excluded.remaining,payload_json=excluded.payload_json,updated_at=excluded.updated_at""",
            (name, remaining, canonical_json(payload or {}), utcnow()),
        )

    def add_quarantine(
        self,
        *,
        uid: str,
        key: ResourceKey,
        reason: str,
        detail: str,
        registry_revision: int,
        storage_version: str,
    ) -> None:
        self.connection.execute(
            """INSERT INTO resource_quarantine(
                uid,namespace,name,reason,detail,registry_revision,storage_version,created_at
            ) VALUES(?,?,?,?,?,?,?,?)
            ON CONFLICT(uid) DO UPDATE SET
                reason=excluded.reason,detail=excluded.detail,
                registry_revision=excluded.registry_revision,
                storage_version=excluded.storage_version,created_at=excluded.created_at""",
            (uid, key.namespace, key.name, reason, detail, registry_revision, storage_version, utcnow()),
        )

    def remove_quarantine(self, uid: str) -> bool:
        cursor = self.connection.execute("DELETE FROM resource_quarantine WHERE uid=?", (uid,))
        return cursor.rowcount > 0

    def list_quarantine(self) -> list[dict[str, Any]]:
        rows = self.connection.execute(
            "SELECT * FROM resource_quarantine ORDER BY namespace,name"
        ).fetchall()
        return [dict(row) for row in rows]

    def quarantine_for(self, uid: str) -> dict[str, Any] | None:
        row = self.connection.execute(
            "SELECT * FROM resource_quarantine WHERE uid=?", (uid,)
        ).fetchone()
        return None if row is None else dict(row)

    def add_repair_receipt(
        self,
        *,
        uid: str,
        key: ResourceKey,
        action: str,
        cause: str,
        before_storage_version: str,
        after_storage_version: str | None,
        before_registry_revision: int,
        after_registry_revision: int | None,
        detail: str,
    ) -> None:
        self.connection.execute(
            """INSERT INTO repair_receipts(
                uid,namespace,name,action,cause,before_storage_version,after_storage_version,
                before_registry_revision,after_registry_revision,detail,created_at
            ) VALUES(?,?,?,?,?,?,?,?,?,?,?)""",
            (
                uid,
                key.namespace,
                key.name,
                action,
                cause,
                before_storage_version,
                after_storage_version,
                before_registry_revision,
                after_registry_revision,
                detail,
                utcnow(),
            ),
        )

    def list_repair_receipts(self, *, uid: str | None = None) -> list[dict[str, Any]]:
        if uid is None:
            rows = self.connection.execute(
                "SELECT * FROM repair_receipts ORDER BY receipt_id"
            ).fetchall()
        else:
            rows = self.connection.execute(
                "SELECT * FROM repair_receipts WHERE uid=? ORDER BY receipt_id", (uid,)
            ).fetchall()
        return [dict(row) for row in rows]

    def all_resources(self) -> list[ResourceRecord]:
        rows = self.connection.execute("SELECT * FROM resources ORDER BY resource_version").fetchall()
        return [self._resource(row) for row in rows]

    def consume_fault(self, name: str) -> dict[str, Any] | None:
        row = self.connection.execute(
            "SELECT remaining,payload_json FROM fault_controls WHERE name=?",
            (name,),
        ).fetchone()
        if row is None or int(row["remaining"]) <= 0:
            return None
        self.connection.execute(
            "UPDATE fault_controls SET remaining=remaining-1,updated_at=? WHERE name=?",
            (utcnow(), name),
        )
        return json.loads(row["payload_json"])

    @staticmethod
    def _resource(row: sqlite3.Row) -> ResourceRecord:
        return ResourceRecord(
            key=ResourceKey(str(row["namespace"]), str(row["name"])),
            uid=str(row["uid"]),
            generation=int(row["generation"]),
            resource_version=int(row["resource_version"]),
            storage_version=str(row["storage_version"]),
            registry_revision=int(row["registry_revision"]),
            object=json.loads(row["object_json"]),
            content_hash=str(row["content_hash"]),
            created_at=str(row["created_at"]),
            updated_at=str(row["updated_at"]),
        )

    @staticmethod
    def _event(row: sqlite3.Row) -> WatchEvent:
        raw_owners = json.loads(row["owners_json"])
        owners = tuple(
            OwnerEntry(
                manager=str(item["manager"]),
                operation=str(item["operation"]),
                canonical_fields=frozenset(item.get("fields", [])),
                api_version=str(item["apiVersion"]),
                updated_at=str(item["time"]),
            )
            for item in raw_owners
        )
        return WatchEvent(
            event_id=int(row["event_id"]),
            resource_version=int(row["resource_version"]),
            event_type=str(row["event_type"]),
            key=ResourceKey(str(row["namespace"]), str(row["name"])),
            uid=str(row["uid"]),
            storage_version=str(row["storage_version"]),
            registry_revision=int(row["registry_revision"]),
            object=None if row["object_json"] is None else json.loads(row["object_json"]),
            owners=owners,
            source=str(row["source"]),
            semantic_change=bool(row["semantic_change"]),
            created_at=str(row["created_at"]),
        )
