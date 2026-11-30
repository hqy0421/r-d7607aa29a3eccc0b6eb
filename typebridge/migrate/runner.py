"""Restartable storage-version migration runner."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import json
import os
from typing import Any
import uuid

from ..errors import Conflict, Invalid, NotFound, Unavailable
from ..model import MigrationReceipt, ResourceRecord, utcnow
from ..service import TypeBridgeService


TERMINAL_STATES = {"Completed", "Failed", "Cancelled"}


@dataclass(slots=True, frozen=True)
class BatchResult:
    run_id: str
    state: str
    attempted: int
    migrated: int
    skipped: int
    conflicted: int
    quarantined: int
    last_resource_version: int

    def as_dict(self) -> dict[str, Any]:
        return {
            "runId": self.run_id,
            "state": self.state,
            "attempted": self.attempted,
            "migrated": self.migrated,
            "skipped": self.skipped,
            "conflicted": self.conflicted,
            "quarantined": self.quarantined,
            "lastResourceVersion": str(self.last_resource_version),
        }


class MigrationRunner:
    def __init__(self, service: TypeBridgeService, *, worker_id: str | None = None) -> None:
        self.service = service
        self.worker_id = worker_id or f"{os.uname().nodename if hasattr(os, 'uname') else 'worker'}-{os.getpid()}"

    def create(self, *, run_id: str | None = None, target_version: str | None = None) -> dict[str, Any]:
        snapshot = self.service.registry.current()
        target = target_version or snapshot.storage_version
        snapshot.version(target)
        if target != snapshot.storage_version:
            raise Invalid(
                "migration target must be the active storage version",
                targetVersion=target,
                activeStorageVersion=snapshot.storage_version,
            )
        identity = run_id or str(uuid.uuid4())
        with self.service.database.transaction() as tx:
            tx.create_migration_run(identity, target, snapshot.revision)
            return dict(tx.get_migration_run(identity) or {})

    def status(self, run_id: str) -> dict[str, Any]:
        with self.service.database.read() as tx:
            run = tx.get_migration_run(run_id)
            if run is None:
                raise NotFound("migration run does not exist", runId=run_id)
            receipts = tx.migration_receipts(run_id)
        result = dict(run)
        result["receipts"] = [item.as_dict() for item in receipts]
        return result

    def pause(self, run_id: str) -> dict[str, Any]:
        with self.service.database.transaction() as tx:
            run = tx.get_migration_run(run_id)
            if run is None:
                raise NotFound("migration run does not exist", runId=run_id)
            if run["state"] in TERMINAL_STATES:
                raise Conflict("terminal migration cannot be paused", state=run["state"])
            tx.update_migration_run(run_id, state="Paused")
            return dict(tx.get_migration_run(run_id) or {})

    def resume(self, run_id: str) -> dict[str, Any]:
        with self.service.database.transaction() as tx:
            run = tx.get_migration_run(run_id)
            if run is None:
                raise NotFound("migration run does not exist", runId=run_id)
            if run["state"] in TERMINAL_STATES:
                raise Conflict("terminal migration cannot be resumed", state=run["state"])
            tx.update_migration_run(run_id, state="Running")
            return dict(tx.get_migration_run(run_id) or {})

    def run_batch(
        self,
        run_id: str,
        *,
        batch_size: int = 100,
        quarantine_failures: bool = True,
        lease_seconds: int = 30,
    ) -> BatchResult:
        if not 1 <= batch_size <= 10_000:
            raise Invalid("batch size must be between 1 and 10000")
        self._acquire_lease(run_id, lease_seconds)
        with self.service.database.read() as tx:
            run = tx.get_migration_run(run_id)
            if run is None:
                raise NotFound("migration run does not exist", runId=run_id)
            if run["state"] == "Paused":
                raise Conflict("migration is paused", runId=run_id)
            if run["state"] in TERMINAL_STATES:
                return BatchResult(run_id, str(run["state"]), 0, 0, 0, 0, 0, int(run["last_resource_version"]))
            records = tx.list_resources(
                after_resource_version=int(run["last_resource_version"]),
                limit=batch_size,
            )
        migrated = skipped = conflicted = quarantined = 0
        cursor = int(run["last_resource_version"])
        for record in records:
            cursor = max(cursor, record.resource_version)
            try:
                outcome = self._migrate_one(run_id, record)
            except Exception as exc:
                if not quarantine_failures:
                    with self.service.database.transaction() as tx:
                        tx.update_migration_run(run_id, state="Failed", last_resource_version=cursor)
                    raise
                self._quarantine(run_id, record, exc)
                quarantined += 1
            else:
                if outcome == "Migrated":
                    migrated += 1
                elif outcome == "Skipped":
                    skipped += 1
                else:
                    conflicted += 1
            self._renew_and_advance(run_id, cursor, lease_seconds)

        with self.service.database.transaction() as tx:
            current = tx.get_migration_run(run_id)
            if current is None:
                raise NotFound("migration run disappeared", runId=run_id)
            remaining = tx.list_resources(after_resource_version=cursor, limit=1)
            state = "Running" if remaining else "Completed"
            tx.update_migration_run(
                run_id,
                state=state,
                last_resource_version=cursor,
                lease_owner=self.worker_id,
                lease_until=self._deadline(lease_seconds),
            )
        return BatchResult(
            run_id=run_id,
            state=state,
            attempted=len(records),
            migrated=migrated,
            skipped=skipped,
            conflicted=conflicted,
            quarantined=quarantined,
            last_resource_version=cursor,
        )

    def run_to_completion(
        self,
        run_id: str,
        *,
        batch_size: int = 100,
        quarantine_failures: bool = True,
    ) -> list[BatchResult]:
        results: list[BatchResult] = []
        while True:
            result = self.run_batch(
                run_id,
                batch_size=batch_size,
                quarantine_failures=quarantine_failures,
            )
            results.append(result)
            if result.state in TERMINAL_STATES:
                return results

    def _migrate_one(self, run_id: str, observed: ResourceRecord) -> str:
        with self.service.database.transaction() as tx:
            run = tx.get_migration_run(run_id)
            if run is None:
                raise NotFound("migration run does not exist", runId=run_id)
            snapshot = self.service.registry.at(int(run["registry_revision"]))
            current = tx.require_resource(observed.key)
            target = str(run["target_version"])
            if current.resource_version != observed.resource_version:
                receipt = MigrationReceipt(
                    run_id=run_id,
                    key=observed.key,
                    source_version=observed.storage_version,
                    target_version=target,
                    before_resource_version=observed.resource_version,
                    after_resource_version=current.resource_version,
                    outcome="Conflict",
                    detail="resource changed after batch selection; later scan will reconsider it",
                    created_at=utcnow(),
                )
                tx.add_migration_receipt(receipt)
                return "Conflict"
            if current.storage_version == target and current.registry_revision == snapshot.revision:
                tx.add_migration_receipt(
                    MigrationReceipt(
                        run_id=run_id,
                        key=current.key,
                        source_version=current.storage_version,
                        target_version=target,
                        before_resource_version=current.resource_version,
                        after_resource_version=current.resource_version,
                        outcome="Skipped",
                        detail="object already uses target storage version and registry revision",
                        created_at=utcnow(),
                    )
                )
                return "Skipped"

            fault = tx.consume_fault("migration_convert_object")
            if fault is not None:
                if fault.get("name") in {None, current.key.name}:
                    raise RuntimeError(str(fault.get("message", "injected migration conversion failure")))
                tx.set_fault("migration_convert_object", 1, fault)
            # Decode with the revision that actually recorded these bytes, then
            # encode into the run's pinned target. Using the run snapshot to
            # decode would let a newer schema reinterpret an older storage
            # format -- exactly the "current version label hides the real
            # format" failure this migration must avoid.
            try:
                stored = self.service.registry.at(current.registry_revision)
            except NotFound:
                stored = snapshot
            hub, _ = self.service.converter.canonicalize(
                current.object, current.storage_version, stored
            )
            new_object, _ = self.service.converter.project_canonical(hub, target, snapshot)
            # A storage migration changes representation, not the logical
            # resource.  Conversion failures abort or quarantine the object;
            # a successful rewrite therefore emits a physical MIGRATED event.
            semantic_change = False
            owners = tx.list_owners(current.key)
            migrated_owners = self.service.ownership.migrate_paths(
                owners,
                target_version=target,
                snapshot=snapshot,
            )
            updated = tx.update_resource(
                key=current.key,
                expected_resource_version=current.resource_version,
                storage_version=target,
                registry_revision=snapshot.revision,
                object=new_object,
                generation=current.generation,
            )
            tx.replace_owners(current.key, migrated_owners)
            fault = tx.consume_fault("after_migration_object_before_receipt")
            if fault is not None:
                raise RuntimeError(str(fault.get("message", "injected migration receipt failure")))
            tx.append_event(
                resource_version=updated.resource_version,
                event_type="MODIFIED" if semantic_change else "MIGRATED",
                key=updated.key,
                uid=updated.uid,
                storage_version=updated.storage_version,
                registry_revision=snapshot.revision,
                object=updated.object,
                owners=migrated_owners,
                source="storage-migration",
                semantic_change=semantic_change,
            )
            tx.add_migration_receipt(
                MigrationReceipt(
                    run_id=run_id,
                    key=current.key,
                    source_version=current.storage_version,
                    target_version=target,
                    before_resource_version=current.resource_version,
                    after_resource_version=updated.resource_version,
                    outcome="Migrated",
                    detail="storage bytes and owner metadata committed atomically",
                    created_at=utcnow(),
                )
            )
            return "Migrated"

    def _quarantine(self, run_id: str, record: ResourceRecord, error: Exception) -> None:
        with self.service.database.transaction() as tx:
            run = tx.get_migration_run(run_id)
            if run is None:
                raise NotFound("migration run does not exist", runId=run_id)
            tx.add_migration_receipt(
                MigrationReceipt(
                    run_id=run_id,
                    key=record.key,
                    source_version=record.storage_version,
                    target_version=str(run["target_version"]),
                    before_resource_version=record.resource_version,
                    after_resource_version=None,
                    outcome="Quarantined",
                    detail=f"{type(error).__name__}: {error}",
                    created_at=utcnow(),
                )
            )

    def _acquire_lease(self, run_id: str, lease_seconds: int) -> None:
        now = datetime.now(timezone.utc)
        with self.service.database.transaction() as tx:
            run = tx.get_migration_run(run_id)
            if run is None:
                raise NotFound("migration run does not exist", runId=run_id)
            owner = run.get("lease_owner")
            until = self._parse_time(run.get("lease_until"))
            if owner and owner != self.worker_id and until and until > now:
                raise Unavailable(
                    "migration lease is held by another worker",
                    owner=owner,
                    leaseUntil=run.get("lease_until"),
                )
            tx.update_migration_run(
                run_id,
                state="Running" if run["state"] == "Pending" else str(run["state"]),
                lease_owner=self.worker_id,
                lease_until=self._deadline(lease_seconds),
            )

    def _renew_and_advance(self, run_id: str, cursor: int, lease_seconds: int) -> None:
        with self.service.database.transaction() as tx:
            run = tx.get_migration_run(run_id)
            if run is None:
                raise NotFound("migration run does not exist", runId=run_id)
            if run.get("lease_owner") != self.worker_id:
                raise Unavailable("migration lease ownership changed", owner=run.get("lease_owner"))
            tx.update_migration_run(
                run_id,
                last_resource_version=cursor,
                lease_owner=self.worker_id,
                lease_until=self._deadline(lease_seconds),
            )

    @staticmethod
    def _deadline(seconds: int) -> str:
        return (datetime.now(timezone.utc) + timedelta(seconds=seconds)).isoformat().replace("+00:00", "Z")

    @staticmethod
    def _parse_time(value: Any) -> datetime | None:
        if not value:
            return None
        return datetime.fromisoformat(str(value).replace("Z", "+00:00"))
