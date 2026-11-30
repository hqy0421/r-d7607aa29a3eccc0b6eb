"""Product service coordinating registry, conversion, transactions and watch."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Any, Mapping, Sequence

from .conversion import ConversionEngine
from .diagnostics import DiagnosisReport, diagnose, diagnose_record
from .errors import Conflict, Invalid, NotFound, Quarantined, Unreachable
from .model import (
    OwnerEntry,
    ResourceKey,
    ResourceRecord,
    deep_copy,
    resource_envelope,
    spec_hash,
    strip_server_fields,
)
from .ownership import OwnershipManager
from .registry import Registry, RegistrySnapshot, default_registry_mapping, parse_registry
from .storage import Database, Transaction
from .watch import WatchProjector


@dataclass(slots=True, frozen=True)
class MutationResult:
    object: dict[str, Any]
    event_type: str
    conversion: dict[str, Any]
    forced_from: tuple[str, ...] = ()

    def as_dict(self) -> dict[str, Any]:
        body = deep_copy(self.object)
        body.setdefault("_typebridge", {})["conversion"] = deep_copy(self.conversion)
        if self.forced_from:
            body["_typebridge"]["forcedOwnershipFrom"] = list(self.forced_from)
        return body


class TypeBridgeService:
    def __init__(self, database: Database, registry: Registry) -> None:
        self.database = database
        self.registry = registry
        self.converter = ConversionEngine()
        self.ownership = OwnershipManager(self.converter)
        self.watch = WatchProjector(database, registry, self.converter, self.ownership)

    @classmethod
    def open(
        cls,
        database_path: str | Path,
        *,
        registry_path: str | Path | None = None,
        storage_version: str = "v1",
    ) -> "TypeBridgeService":
        database = Database(database_path)
        if registry_path is None:
            registry = Registry.from_mapping(default_registry_mapping(storage_version=storage_version))
        else:
            registry = Registry.from_file(registry_path)
        service = cls(database, registry)
        # Reconcile the supplied registry with persisted history *before*
        # persisting: a database may already hold a newer active revision, and
        # the supplied file must not roll it back or abort the restart.
        service._load_persisted_registry()
        service._persist_loaded_registry()
        return service

    def get(self, api_version: str, namespace: str, name: str) -> dict[str, Any]:
        snapshot = self.registry.current()
        snapshot.version(api_version, require_served=True)
        key = ResourceKey(namespace, name)
        with self.database.read() as tx:
            record = tx.require_resource(key)
            owners = tx.list_owners(key)
            quarantine = tx.quarantine_for(record.uid)
        self._reject_quarantined(record, quarantine)
        return self._render(record, owners, api_version, snapshot)

    def list(
        self,
        api_version: str,
        *,
        namespace: str | None = None,
        limit: int = 100,
        continue_resource_version: int = 0,
    ) -> dict[str, Any]:
        snapshot = self.registry.current()
        snapshot.version(api_version, require_served=True)
        with self.database.read() as tx:
            records = tx.list_resources(
                namespace=namespace,
                after_resource_version=continue_resource_version,
                limit=limit,
            )
            quarantine = {row["uid"] for row in tx.list_quarantine()}
            rendered = [
                self._render_list_item(record, tx.list_owners(record.key), api_version, snapshot, quarantine)
                for record in records
            ]
            current = tx.current_resource_version()
        # Quarantined or unconvertible objects are isolated from ordinary
        # listing; they stay visible through diagnostics/quarantine routes. The
        # omission is reported explicitly so it is never mistaken for absence.
        visible = [item for item in rendered if item is not None]
        omitted = len(rendered) - len(visible)
        cursor = records[-1].resource_version if records else current
        metadata: dict[str, Any] = {
            "resourceVersion": str(current),
            "continueResourceVersion": str(cursor),
        }
        if omitted:
            metadata["omittedObjects"] = omitted
            metadata["omittedReason"] = "unreachable or quarantined; run /admin/diagnostics"
        return {
            "apiVersion": f"typebridge.io/{api_version}",
            "kind": "WidgetList",
            "metadata": metadata,
            "items": visible,
        }

    def create(
        self,
        api_version: str,
        namespace: str,
        body: Mapping[str, Any],
        *,
        field_manager: str | None = None,
    ) -> MutationResult:
        snapshot = self.registry.current()
        snapshot.version(api_version, require_served=True)
        name = self._body_name(body)
        key = ResourceKey(namespace, name)
        storage = snapshot.storage_version
        projected = self.converter.convert(body, api_version, storage, snapshot)
        canonical, _ = self.converter.canonicalize(body, api_version, snapshot)
        with self.database.transaction() as tx:
            if tx.get_resource(key) is not None:
                raise Conflict("resource already exists", namespace=namespace, name=name)
            record = tx.insert_resource(
                key=key,
                storage_version=storage,
                registry_revision=snapshot.revision,
                object=projected.object,
            )
            owners = self.ownership.update(
                canonical=canonical,
                owners=(),
                manager=field_manager,
                api_version=api_version,
            )
            tx.replace_owners(key, owners)
            self._maybe_fault(tx, "after_resource_before_event")
            tx.append_event(
                resource_version=record.resource_version,
                event_type="ADDED",
                key=key,
                uid=record.uid,
                storage_version=record.storage_version,
                registry_revision=snapshot.revision,
                object=record.object,
                owners=owners,
                source="api-create",
                semantic_change=True,
            )
        return MutationResult(
            object=self._render(record, owners, api_version, snapshot),
            event_type="ADDED",
            conversion=projected.receipt.as_dict(),
        )

    def replace(
        self,
        api_version: str,
        namespace: str,
        name: str,
        body: Mapping[str, Any],
        *,
        expected_resource_version: int,
        field_manager: str | None = None,
    ) -> MutationResult:
        snapshot = self.registry.current()
        snapshot.version(api_version, require_served=True)
        key = ResourceKey(namespace, name)
        body_name = self._body_name(body)
        if body_name != name:
            raise Invalid("body metadata.name does not match request path", bodyName=body_name, pathName=name)
        storage = snapshot.storage_version
        projected = self.converter.convert(body, api_version, storage, snapshot)
        canonical, _ = self.converter.canonicalize(body, api_version, snapshot)
        with self.database.transaction() as tx:
            current = tx.require_resource(key)
            if current.resource_version != expected_resource_version:
                raise Conflict(
                    "resourceVersion precondition failed",
                    expectedResourceVersion=str(expected_resource_version),
                    currentResourceVersion=str(current.resource_version),
                )
            current_canonical, _ = self.converter.canonicalize(
                current.object, current.storage_version, self._stored_snapshot(current)
            )
            generation = current.generation + (1 if spec_hash(canonical) != spec_hash(current_canonical) else 0)
            owners = self.ownership.update(
                canonical=canonical,
                owners=tx.list_owners(key),
                manager=field_manager,
                api_version=api_version,
            )
            record = tx.update_resource(
                key=key,
                expected_resource_version=current.resource_version,
                storage_version=storage,
                registry_revision=snapshot.revision,
                object=projected.object,
                generation=generation,
            )
            tx.replace_owners(key, owners)
            self._maybe_fault(tx, "after_resource_before_event")
            tx.append_event(
                resource_version=record.resource_version,
                event_type="MODIFIED",
                key=key,
                uid=record.uid,
                storage_version=record.storage_version,
                registry_revision=snapshot.revision,
                object=record.object,
                owners=owners,
                source="api-replace",
                semantic_change=True,
            )
        return MutationResult(
            object=self._render(record, owners, api_version, snapshot),
            event_type="MODIFIED",
            conversion=projected.receipt.as_dict(),
        )

    def apply(
        self,
        api_version: str,
        namespace: str,
        name: str,
        body: Mapping[str, Any],
        *,
        field_manager: str,
        force: bool = False,
    ) -> MutationResult:
        snapshot = self.registry.current()
        snapshot.version(api_version, require_served=True)
        key = ResourceKey(namespace, name)
        body_name = self._body_name(body)
        if body_name != name:
            raise Invalid("body metadata.name does not match request path", bodyName=body_name, pathName=name)
        with self.database.transaction() as tx:
            current = tx.get_resource(key)
            current_canonical = None
            current_owners: Sequence[OwnerEntry] = ()
            if current is not None:
                current_canonical, _ = self.converter.canonicalize(
                    current.object, current.storage_version, self._stored_snapshot(current)
                )
                current_owners = tx.list_owners(key)
            decision = self.ownership.apply(
                current_canonical=current_canonical,
                desired_external=body,
                owners=current_owners,
                manager=field_manager,
                api_version=api_version,
                snapshot=snapshot,
                force=force,
            )
            storage_object, warnings = self.converter.project_canonical(
                decision.object, snapshot.storage_version, snapshot
            )
            if current is None:
                record = tx.insert_resource(
                    key=key,
                    storage_version=snapshot.storage_version,
                    registry_revision=snapshot.revision,
                    object=storage_object,
                )
                event_type = "ADDED"
            else:
                generation = current.generation + (
                    1 if spec_hash(decision.object) != spec_hash(current_canonical or {}) else 0
                )
                record = tx.update_resource(
                    key=key,
                    expected_resource_version=current.resource_version,
                    storage_version=snapshot.storage_version,
                    registry_revision=snapshot.revision,
                    object=storage_object,
                    generation=generation,
                )
                event_type = "MODIFIED"
            tx.replace_owners(key, decision.owners)
            self._maybe_fault(tx, "after_resource_before_event")
            tx.append_event(
                resource_version=record.resource_version,
                event_type=event_type,
                key=key,
                uid=record.uid,
                storage_version=record.storage_version,
                registry_revision=snapshot.revision,
                object=record.object,
                owners=decision.owners,
                source="api-apply",
                semantic_change=True,
            )
        conversion = {
            "sourceVersion": api_version,
            "targetVersion": snapshot.storage_version,
            "registryRevision": snapshot.revision,
            "warnings": list(warnings),
        }
        return MutationResult(
            object=self._render(record, decision.owners, api_version, snapshot),
            event_type=event_type,
            conversion=conversion,
            forced_from=decision.forced_from,
        )

    def delete(
        self,
        api_version: str,
        namespace: str,
        name: str,
        *,
        expected_resource_version: int | None = None,
    ) -> dict[str, Any]:
        snapshot = self.registry.current()
        snapshot.version(api_version, require_served=True)
        key = ResourceKey(namespace, name)
        with self.database.transaction() as tx:
            record = tx.require_resource(key)
            owners = tx.list_owners(key)
            try:
                tombstone = self._render(record, owners, api_version, snapshot)
            except (Unreachable, Quarantined):
                # Deleting an unreachable/quarantined object is an operator
                # repair action: the object cannot be projected, so emit a
                # minimal tombstone rather than blocking the delete forever.
                tombstone = {
                    "apiVersion": f"typebridge.io/{api_version}",
                    "kind": "Widget",
                    "metadata": {
                        "namespace": record.key.namespace,
                        "name": record.key.name,
                        "uid": record.uid,
                    },
                }
            deleted = tx.delete_resource(key, expected_resource_version=expected_resource_version)
            tx.remove_quarantine(deleted.uid)
            resource_version = tx.allocate_resource_version()
            tx.append_event(
                resource_version=resource_version,
                event_type="DELETED",
                key=key,
                uid=deleted.uid,
                storage_version=deleted.storage_version,
                # The tombstone carries the bytes recorded by the object's own
                # revision, so a later watcher must decode it with that same
                # revision, not whichever happens to be active now.
                registry_revision=deleted.registry_revision,
                object=deleted.object,
                owners=owners,
                source="api-delete",
                semantic_change=True,
            )
        tombstone["metadata"]["resourceVersion"] = str(resource_version)
        return tombstone

    def publish_registry(self, raw: Mapping[str, Any], *, source: str = "api") -> dict[str, Any]:
        candidate = self.registry.publish_mapping(raw, source=source)
        with self.database.transaction() as tx:
            tx.save_registry_snapshot(
                revision=candidate.revision,
                fingerprint=candidate.fingerprint,
                content=candidate.as_mapping(),
                active=True,
            )
        return candidate.describe()

    def repair(self, *, dry_run: bool = True) -> dict[str, Any]:
        """Repair stored objects that are unreachable through the active registry.

        Two safe outcomes, both driven by the *recorded* revision rather than a
        version label:

        * recode -- decode the bytes with the revision that recorded them, then
          re-encode and persist in the active storage version. This fixes a
          stale ``storage_version`` label and re-homes bytes after an edge was
          restored, without inventing data.
        * quarantine -- when the recorded revision is lost (bytes cannot be
          decoded faithfully) or the active graph still cannot reach a served
          version, isolate the object explicitly instead of guessing its format.

        ``dry_run`` computes the plan and writes nothing. A real run records a
        repair receipt per object and is idempotent: already-reachable objects
        are left untouched.
        """

        with self.database.read() as tx:
            records = tx.all_resources()
            quarantined = {row["uid"] for row in tx.list_quarantine()}
        active = self.registry.current()
        by_uid = {record.uid: record for record in records}
        plan: list[dict[str, Any]] = []
        # Release quarantined objects that have since become reachable (for
        # example after a previously missing revision or edge was restored), so
        # isolation does not outlive the condition that justified it.
        released: list[dict[str, Any]] = []
        for record in records:
            if record.uid not in quarantined:
                continue
            diagnosis = diagnose_record(record, self.registry, self.converter)
            if diagnosis is None:
                released.append(
                    {"uid": record.uid, "namespace": record.key.namespace, "name": record.key.name, "action": "release"}
                )
        report = diagnose(
            records,
            self.registry,
            self.converter,
            quarantined_uids=tuple(quarantined - {item["uid"] for item in released}),
        )
        for item in report.unreachable:
            if item.quarantined:
                continue
            record = by_uid[item.uid]
            action, detail, new_version, new_revision = self._plan_repair(record, active)
            plan.append(
                {
                    "uid": item.uid,
                    "namespace": item.namespace,
                    "name": item.name,
                    "cause": item.cause,
                    "action": action,
                    "detail": detail,
                    "fromStorageVersion": record.storage_version,
                    "toStorageVersion": new_version,
                    "fromRegistryRevision": record.registry_revision,
                    "toRegistryRevision": new_revision,
                }
            )
        if dry_run:
            return {"dryRun": True, "planned": released + plan}
        applied: list[dict[str, Any]] = []
        for entry in released:
            record = by_uid[entry["uid"]]
            with self.database.transaction() as tx:
                tx.remove_quarantine(record.uid)
            applied.append({**entry, "result": "released"})
        for entry in plan:
            record = by_uid[entry["uid"]]
            applied.append(self._apply_repair(record, entry))
        return {"dryRun": False, "applied": applied}

    def _plan_repair(
        self, record: ResourceRecord, active: RegistrySnapshot
    ) -> tuple[str, str, str, int]:
        """Return ``(action, detail, target_storage_version, target_revision)``."""

        try:
            stored = self.registry.at(record.registry_revision)
        except NotFound:
            return (
                "quarantine",
                "recorded registry revision is not loaded; cannot decode safely",
                record.storage_version,
                record.registry_revision,
            )
        # Recover the true format from the bytes rather than trusting the label.
        recovered = self._recover_version(record, stored)
        if recovered is None:
            return (
                "quarantine",
                "stored bytes cannot be decoded under any version of the recorded revision",
                record.storage_version,
                record.registry_revision,
            )
        target = active.storage_version
        if recovered in active.versions:
            try:
                active.plan(recovered, target)
            except Invalid:
                return (
                    "quarantine",
                    f"no conversion path from recovered version {recovered!r} to "
                    f"storage version {target!r}",
                    record.storage_version,
                    record.registry_revision,
                )
            reason = (
                "storage version label corrected"
                if recovered != record.storage_version
                else "recoded into active storage version"
            )
            return ("recode", reason, target, active.revision)
        # The stored version was removed from the active registry (e.g. renamed).
        # Decode with the recorded revision, then find any active version whose
        # schema accepts the decoded hub, and re-encode from there -- but only
        # when that active version can reach the target. This re-homes bytes
        # losslessly because the canonical hub already carries unknown fields.
        if self._active_version_accepts_hub(record, stored, recovered, active, target):
            return (
                "recode",
                f"stored version {recovered!r} was removed; re-homed by canonical form",
                target,
                active.revision,
            )
        return (
            "quarantine",
            f"stored version {recovered!r} was removed and no active version "
            f"accepts its canonical form",
            record.storage_version,
            record.registry_revision,
        )

    def _active_version_accepts_hub(
        self,
        record: ResourceRecord,
        stored: RegistrySnapshot,
        recovered: str,
        active: RegistrySnapshot,
        target: str,
    ) -> bool:
        try:
            hub, _ = self.converter.canonicalize(record.object, recovered, stored)
            self.converter.project_canonical(hub, target, active)
        except Exception:
            return False
        return True

    def _recover_version(self, record: ResourceRecord, stored: RegistrySnapshot) -> str | None:
        """Find the version of ``stored`` whose schema can decode these bytes.

        Preference order is deterministic: the labelled version first (so a
        consistent object keeps its label), then any storage version, then the
        remaining versions by name. Ties are impossible because we require the
        decode to succeed and stop at the first match.
        """

        candidates: list[str] = []
        if record.storage_version in stored.versions:
            candidates.append(record.storage_version)
        ordered = sorted(stored.versions, key=lambda name: (not stored.versions[name].storage, name))
        for name in ordered:
            if name not in candidates:
                candidates.append(name)
        for name in candidates:
            try:
                self.converter.canonicalize(record.object, name, stored)
            except Exception:
                continue
            return name
        return None

    def _apply_repair(self, record: ResourceRecord, entry: Mapping[str, Any]) -> dict[str, Any]:
        action = str(entry["action"])
        with self.database.transaction() as tx:
            current = tx.require_resource(record.key)
            if current.uid != record.uid or current.resource_version != record.resource_version:
                # The object changed since diagnosis; leave it for the next pass.
                return {**entry, "result": "skipped", "reason": "resource changed since diagnosis"}
            if action == "quarantine":
                tx.add_quarantine(
                    uid=current.uid,
                    key=current.key,
                    reason=str(entry["cause"]),
                    detail=str(entry["detail"]),
                    registry_revision=current.registry_revision,
                    storage_version=current.storage_version,
                )
                tx.add_repair_receipt(
                    uid=current.uid,
                    key=current.key,
                    action="quarantine",
                    cause=str(entry["cause"]),
                    before_storage_version=current.storage_version,
                    after_storage_version=None,
                    before_registry_revision=current.registry_revision,
                    after_registry_revision=None,
                    detail=str(entry["detail"]),
                )
                return {**entry, "result": "quarantined"}
            # Recode: decode with the recorded revision, persist in active storage.
            active = self.registry.current()
            stored = self.registry.at(current.registry_revision)
            recovered = self._recover_version(current, stored)
            if recovered is None:
                raise Invalid("repair plan is stale; bytes no longer decode", uid=current.uid)
            hub, _ = self.converter.canonicalize(current.object, recovered, stored)
            new_object, _ = self.converter.project_canonical(hub, active.storage_version, active)
            updated = tx.update_resource(
                key=current.key,
                expected_resource_version=current.resource_version,
                storage_version=active.storage_version,
                registry_revision=active.revision,
                object=new_object,
                generation=current.generation,
            )
            # Owners are keyed by canonical paths, which do not change with
            # storage format; only relabel their apiVersion to match the new
            # storage version so managedFields render cleanly.
            migrated_owners = self.ownership.migrate_paths(
                tx.list_owners(current.key),
                target_version=active.storage_version,
                snapshot=active,
            )
            tx.replace_owners(current.key, migrated_owners)
            tx.remove_quarantine(current.uid)
            # The rewrite allocates a new resourceVersion; without an event a
            # watcher would see the version gap with no explanation. Mirror the
            # migration contract: a physical, non-semantic event that ordinary
            # watchers omit and operators can opt into with includePhysical.
            tx.append_event(
                resource_version=updated.resource_version,
                event_type="MIGRATED",
                key=updated.key,
                uid=updated.uid,
                storage_version=updated.storage_version,
                registry_revision=updated.registry_revision,
                object=updated.object,
                owners=migrated_owners,
                source="storage-repair",
                semantic_change=False,
            )
            tx.add_repair_receipt(
                uid=current.uid,
                key=current.key,
                action="recode",
                cause=str(entry["cause"]),
                before_storage_version=current.storage_version,
                after_storage_version=updated.storage_version,
                before_registry_revision=current.registry_revision,
                after_registry_revision=updated.registry_revision,
                detail=str(entry["detail"]),
            )
            return {
                **entry,
                "result": "recoded",
                "afterStorageVersion": updated.storage_version,
                "afterRegistryRevision": updated.registry_revision,
            }

    def configure_fault(self, name: str, remaining: int, payload: Mapping[str, Any] | None = None) -> None:
        if remaining < 0:
            raise Invalid("fault remaining count cannot be negative")
        with self.database.transaction() as tx:
            tx.set_fault(name, remaining, payload)

    def health(self) -> dict[str, Any]:
        with self.database.read() as tx:
            version = tx.current_resource_version()
            compacted = tx.compacted_through()
            quarantine_count = len(tx.list_quarantine())
        registry = self.registry.current()
        # The registry graph itself is always checked. The object-level scan is
        # cheap (one indexed table) and is what distinguishes "the current
        # registry parses" from "every stored object can still be served".
        report = self.diagnose()
        # Quarantined objects are already isolated from serving, so they do not
        # count as live unreachable; they are reported separately. Health stays
        # "ok" only when nothing needs repair and nothing is isolated.
        unreachable = sum(1 for item in report.unreachable if not item.quarantined)
        status = "ok" if unreachable == 0 and quarantine_count == 0 else "degraded"
        return {
            "status": status,
            "resourceVersion": str(version),
            "compactedThrough": str(compacted),
            "registry": registry.describe(),
            "integrity": self.database.integrity_check(),
            "objects": {
                "healthy": report.healthy,
                "unreachable": unreachable,
                "quarantined": quarantine_count,
                "loadedRevisions": list(report.loaded_revisions),
            },
        }

    def _render(
        self,
        record: ResourceRecord,
        owners: Sequence[OwnerEntry],
        api_version: str,
        active: RegistrySnapshot,
    ) -> dict[str, Any]:
        """Render a stored object through the revision that interpreted its bytes.

        The bytes are decoded with the *recorded* revision, then re-encoded to
        the requested served version in the *active* snapshot. Decoding with the
        active snapshot instead would let a newer registry silently reinterpret
        an older storage format -- e.g. renaming a field or changing a default --
        and is exactly the shortcut this command exists to prevent. When the
        recorded revision is unavailable we fail closed with ``Unreachable``
        rather than guess.
        """

        stored = self._stored_snapshot(record)
        # The active graph must still be able to reach the served version from
        # the stored one. A stale version label, a deleted edge, or a dropped
        # version all mean there is no safe conversion; reject explicitly with
        # ``Unreachable`` instead of letting a generic ``NotFound``/``Invalid``
        # leak out or hand-encoding around the graph, so an ambiguous or severed
        # graph keeps failing closed.
        try:
            active.plan(record.storage_version, api_version)
        except (Invalid, NotFound) as exc:
            raise Unreachable(
                "no conversion path from the stored version to the requested version",
                namespace=record.key.namespace,
                name=record.key.name,
                uid=record.uid,
                storageVersion=record.storage_version,
                targetVersion=api_version,
                registryRevision=active.revision,
            ) from exc
        try:
            hub, _warnings = self.converter.canonicalize(
                record.object, record.storage_version, stored
            )
        except NotFound as exc:
            raise Unreachable(
                "stored version is not defined by the object's recorded revision",
                namespace=record.key.namespace,
                name=record.key.name,
                uid=record.uid,
                storageVersion=record.storage_version,
                registryRevision=stored.revision,
            ) from exc
        projected, encode_warnings = self.converter.project_canonical(hub, api_version, active)
        return resource_envelope(
            api_version=api_version,
            record=record,
            projected=projected,
            managed_fields=self.ownership.render(owners, api_version=api_version, snapshot=active),
        )

    def _render_list_item(
        self,
        record: ResourceRecord,
        owners: Sequence[OwnerEntry],
        api_version: str,
        active: RegistrySnapshot,
        quarantine_uids: set[str],
    ) -> dict[str, Any] | None:
        """Render a list item, isolating unreachable or quarantined objects.

        Listing must not turn one broken row into a 500 for the whole page, yet
        it must not pretend the row is healthy either. Quarantined rows are
        omitted; rows that cannot be converted are omitted from the page and
        remain visible through ``diagnose``.  Individual ``GET``/``PUT`` on such
        a row still fail closed with an explicit ``Unreachable``/``Quarantined``.
        """

        if record.uid in quarantine_uids:
            return None
        try:
            return self._render(record, owners, api_version, active)
        except (Unreachable, Quarantined):
            return None
        except Invalid:
            # A row whose stored bytes fail conversion under its own recorded
            # revision must not 500 the whole page. It is omitted like an
            # unreachable row and stays visible through ``diagnose``.
            return None

    def _stored_snapshot(self, record: ResourceRecord) -> RegistrySnapshot:
        """Return the immutable snapshot recorded on the object.

        Never falls back to the active snapshot: that fallback is what previously
        masked a real storage-format mismatch behind the current version label.
        """

        try:
            return self.registry.at(record.registry_revision)
        except NotFound as exc:
            raise Unreachable(
                "object was stored by a registry revision that is not loaded",
                namespace=record.key.namespace,
                name=record.key.name,
                uid=record.uid,
                storageVersion=record.storage_version,
                registryRevision=record.registry_revision,
                loadedRevisions=list(self.registry.loaded_revisions()),
            ) from exc

    def _reject_quarantined(
        self, record: ResourceRecord, quarantine: Mapping[str, Any] | None
    ) -> None:
        if quarantine is None:
            return
        raise Quarantined(
            "object is quarantined and cannot be served",
            namespace=record.key.namespace,
            name=record.key.name,
            uid=record.uid,
            reason=quarantine.get("reason"),
            detail=quarantine.get("detail"),
        )

    def diagnose(self) -> DiagnosisReport:
        """Read-only classification of stored objects unreachable today.

        Unlike ``health`` this inspects every stored row against the revisions
        the service actually holds, and reports why each unreachable object
        cannot be served. It never writes.
        """

        with self.database.read() as tx:
            records = tx.all_resources()
            quarantined = [row["uid"] for row in tx.list_quarantine()]
        return diagnose(records, self.registry, self.converter, quarantined_uids=quarantined)

    def quarantine_list(self) -> dict[str, Any]:
        with self.database.read() as tx:
            rows = tx.list_quarantine()
            receipts = tx.list_repair_receipts()
        return {"quarantined": rows, "repairs": receipts}

    def _persist_loaded_registry(self) -> None:
        snapshot = self.registry.current()
        with self.database.transaction() as tx:
            existing = tx.get_registry_snapshot(snapshot.revision)
            if existing is not None and existing["fingerprint"] != snapshot.fingerprint:
                # A row written by an older build may carry a fingerprint over a
                # different JSON serialization of the same registry. Rewrite it
                # only if the content re-parses to exactly this snapshot; a
                # genuinely different body still conflicts loudly.
                persisted = parse_registry(existing["content"], source="database")
                if persisted.fingerprint != snapshot.fingerprint:
                    raise Conflict(
                        "persisted registry revision has conflicting content",
                        revision=snapshot.revision,
                    )
                tx.reconcile_registry_snapshot(
                    revision=snapshot.revision,
                    fingerprint=snapshot.fingerprint,
                    content=snapshot.as_mapping(),
                )
            tx.save_registry_snapshot(
                revision=snapshot.revision,
                fingerprint=snapshot.fingerprint,
                content=snapshot.as_mapping(),
                active=True,
            )

    def _load_persisted_registry(self) -> None:
        with self.database.read() as tx:
            snapshots = tx.load_registry_snapshots()
        # Replay in revision order; ``adopt`` tolerates a file whose revision is
        # already persisted (or lower than what the database activated) instead
        # of failing the restart with "registry revision must increase".
        for item in sorted(snapshots, key=lambda row: int(row["revision"])):
            candidate = parse_registry(item["content"], source="database")
            # adopt() is a no-op for an identical already-loaded revision, and
            # a hard error for the same revision with different content.
            self.registry.adopt(candidate)

    @staticmethod
    def _body_name(body: Mapping[str, Any]) -> str:
        metadata = body.get("metadata")
        if not isinstance(metadata, Mapping) or not isinstance(metadata.get("name"), str):
            raise Invalid("metadata.name is required")
        return str(metadata["name"])

    @staticmethod
    def _maybe_fault(tx: Transaction, name: str) -> None:
        payload = tx.consume_fault(name)
        if payload is not None:
            raise RuntimeError(str(payload.get("message", f"injected fault: {name}")))
