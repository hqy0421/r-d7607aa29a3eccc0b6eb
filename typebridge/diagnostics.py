"""Read-only diagnosis of stored objects that cannot be served today.

The health endpoint reports the *current* registry: it proves the active graph
is internally consistent, not that every stored object is reachable through it.
An object can become unreachable after a restart while ``/healthz`` still says
``ok``.  This module inspects each stored row against the registry revisions the
service actually holds, classifies *why* it is unreachable, and never writes.

Three distinct causes are reported, because each needs a different repair:

``lost_revision``
    The object's ``registry_revision`` (the revision that interpreted its bytes)
    is not loaded. Only that immutable snapshot can decode the bytes faithfully;
    the current revision is not a safe substitute.

``stale_storage_version``
    The object's recorded ``storage_version`` is not defined by its recorded
    revision, or the stored bytes do not decode cleanly under that label. The
    version label is wrong independently of the current graph, and the true
    format has to be recovered from the bytes.

``missing_edge``
    The bytes and their recorded revision are internally consistent, but the
    current registry no longer has a conversion path from the stored version to
    every served version -- typically because an edge or a whole version was
    removed in a later revision.

Diagnosis is stable across restarts: it reads only persisted rows plus
immutable registry snapshots, never falls back to "the current version" to
guess a storage format, and every ordering is deterministic.
"""

from __future__ import annotations

from dataclasses import dataclass, replace
from typing import Any, Sequence

from .conversion import ConversionEngine
from .errors import NotFound
from .model import ResourceRecord
from .registry import Registry, RegistrySnapshot


CAUSE_LOST_REVISION = "lost_revision"
CAUSE_STALE_STORAGE_VERSION = "stale_storage_version"
CAUSE_MISSING_EDGE = "missing_edge"

CAUSE_DESCRIPTIONS = {
    CAUSE_LOST_REVISION: "recorded registry revision is not loaded",
    CAUSE_STALE_STORAGE_VERSION: "recorded storage version does not match its bytes/revision",
    CAUSE_MISSING_EDGE: "current registry has no conversion path for the stored version",
}


@dataclass(slots=True, frozen=True)
class Diagnosis:
    uid: str
    namespace: str
    name: str
    cause: str
    detail: str
    storage_version: str
    registry_revision: int
    has_path: bool
    repairable: bool
    quarantined: bool = False

    def as_dict(self) -> dict[str, Any]:
        return {
            "uid": self.uid,
            "namespace": self.namespace,
            "name": self.name,
            "cause": self.cause,
            "causeDescription": CAUSE_DESCRIPTIONS[self.cause],
            "detail": self.detail,
            "storageVersion": self.storage_version,
            "registryRevision": self.registry_revision,
            "hasConversionPath": self.has_path,
            "repairable": self.repairable,
            "quarantined": self.quarantined,
        }


@dataclass(slots=True, frozen=True)
class DiagnosisReport:
    active_revision: int
    loaded_revisions: tuple[int, ...]
    unreachable: tuple[Diagnosis, ...] = ()
    healthy: int = 0
    quarantined_uids: tuple[str, ...] = ()

    def as_dict(self) -> dict[str, Any]:
        counts: dict[str, int] = {}
        for item in self.unreachable:
            if item.quarantined:
                continue
            counts[item.cause] = counts.get(item.cause, 0) + 1
        needs_action = [item for item in self.unreachable if not item.quarantined]
        return {
            "activeRevision": self.active_revision,
            "loadedRevisions": list(self.loaded_revisions),
            "healthy": self.healthy,
            "unreachable": len(needs_action),
            "byCause": dict(sorted(counts.items())),
            "quarantined": list(self.quarantined_uids),
            "items": [item.as_dict() for item in self.unreachable],
        }


def _revision_for(
    registry: Registry, record: ResourceRecord
) -> tuple[RegistrySnapshot | None, str | None]:
    try:
        return registry.at(record.registry_revision), None
    except NotFound:
        return None, f"registry revision {record.registry_revision} is not loaded"


def _decodes(
    converter: ConversionEngine,
    record: ResourceRecord,
    version: str,
    snapshot: RegistrySnapshot,
) -> bool:
    try:
        converter.canonicalize(record.object, version, snapshot)
        return True
    except Exception:
        return False


def _served(snapshot: RegistrySnapshot, version: str) -> bool:
    definition = snapshot.versions.get(version)
    return bool(definition and definition.served)


def _has_path_to_all_served(active: RegistrySnapshot, source: str) -> tuple[bool, str | None]:
    for served_version in active.served_versions:
        try:
            active.plan(source, served_version)
        except Exception:
            return False, served_version
    return True, None


def diagnose_record(
    record: ResourceRecord,
    registry: Registry,
    converter: ConversionEngine,
) -> Diagnosis | None:
    """Classify one record. Returns ``None`` when it is reachable."""

    active = registry.current()
    stored, lost = _revision_for(registry, record)

    if stored is None:
        # Without the exact revision we cannot prove the bytes decode the way
        # they were written: a same-named version in a loaded revision may have
        # a different schema, and trusting it is precisely the "current label
        # hides the real format" mistake. Repair therefore isolates these rather
        # than recoding them, so they are reported as not safely repairable.
        return Diagnosis(
            uid=record.uid,
            namespace=record.key.namespace,
            name=record.key.name,
            cause=CAUSE_LOST_REVISION,
            detail=lost or "recorded revision is not loaded",
            storage_version=record.storage_version,
            registry_revision=record.registry_revision,
            has_path=False,
            repairable=False,
        )

    if record.storage_version not in stored.versions:
        return Diagnosis(
            uid=record.uid,
            namespace=record.key.namespace,
            name=record.key.name,
            cause=CAUSE_STALE_STORAGE_VERSION,
            detail=(
                f"record says storageVersion={record.storage_version!r} but revision "
                f"{stored.revision} does not define that version"
            ),
            storage_version=record.storage_version,
            registry_revision=record.registry_revision,
            has_path=_served(active, record.storage_version),
            repairable=True,
        )

    if not _decodes(converter, record, record.storage_version, stored):
        return Diagnosis(
            uid=record.uid,
            namespace=record.key.namespace,
            name=record.key.name,
            cause=CAUSE_STALE_STORAGE_VERSION,
            detail=(
                f"stored bytes do not decode as the labelled version "
                f"{record.storage_version!r}"
            ),
            storage_version=record.storage_version,
            registry_revision=record.registry_revision,
            has_path=_served(active, record.storage_version),
            repairable=True,
        )

    if record.storage_version not in active.versions:
        return Diagnosis(
            uid=record.uid,
            namespace=record.key.namespace,
            name=record.key.name,
            cause=CAUSE_MISSING_EDGE,
            detail=(
                f"stored version {record.storage_version!r} was removed from the "
                f"active registry revision {active.revision}"
            ),
            storage_version=record.storage_version,
            registry_revision=record.registry_revision,
            has_path=False,
            repairable=True,
        )

    ok, blocked = _has_path_to_all_served(active, record.storage_version)
    if not ok:
        return Diagnosis(
            uid=record.uid,
            namespace=record.key.namespace,
            name=record.key.name,
            cause=CAUSE_MISSING_EDGE,
            detail=(
                f"no conversion path from stored version {record.storage_version!r} "
                f"to served version {blocked!r} in active revision {active.revision}"
            ),
            storage_version=record.storage_version,
            registry_revision=record.registry_revision,
            has_path=True,
            repairable=True,
        )
    return None


def diagnose(
    records: Sequence[ResourceRecord],
    registry: Registry,
    converter: ConversionEngine,
    *,
    quarantined_uids: Sequence[str] = (),
) -> DiagnosisReport:
    found: list[Diagnosis] = []
    healthy = 0
    quarantine_set = set(quarantined_uids)
    for record in records:
        diagnosis = diagnose_record(record, registry, converter)
        if diagnosis is None:
            healthy += 1
            continue
        if record.uid in quarantine_set:
            # Still show why an isolated object is isolated, so a restarted
            # operator sees a stable explanation, but it no longer counts as
            # needing repair.
            diagnosis = replace(diagnosis, quarantined=True)
        found.append(diagnosis)
    found.sort(key=lambda item: (item.namespace, item.name, item.uid))
    return DiagnosisReport(
        active_revision=registry.current().revision,
        loaded_revisions=registry.loaded_revisions(),
        unreachable=tuple(found),
        healthy=healthy,
        quarantined_uids=tuple(sorted(quarantine_set)),
    )
