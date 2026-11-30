"""Persistent watch event projection."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Iterable, Sequence

from ..conversion import ConversionEngine
from ..errors import Gone, NotFound, Unreachable
from ..model import ResourceRecord, WatchEvent, resource_envelope
from ..ownership import OwnershipManager
from ..registry import Registry, RegistrySnapshot
from ..storage import Database


@dataclass(slots=True, frozen=True)
class WatchPage:
    events: tuple[dict[str, Any], ...]
    continue_resource_version: int
    compacted_through: int

    def as_dict(self) -> dict[str, Any]:
        return {
            "apiVersion": "typebridge.io/v1",
            "kind": "WatchEventList",
            "metadata": {
                "continueResourceVersion": str(self.continue_resource_version),
                "compactedThrough": str(self.compacted_through),
            },
            "items": list(self.events),
        }


class WatchProjector:
    def __init__(
        self,
        database: Database,
        registry: Registry,
        converter: ConversionEngine,
        ownership: OwnershipManager,
    ) -> None:
        self.database = database
        self.registry = registry
        self.converter = converter
        self.ownership = ownership

    def page(
        self,
        *,
        api_version: str,
        after_resource_version: int,
        namespace: str | None,
        limit: int,
        include_physical: bool = False,
    ) -> WatchPage:
        with self.database.read() as tx:
            compacted = tx.compacted_through()
            if after_resource_version < compacted:
                raise Gone(
                    "requested watch cursor has been compacted",
                    requestedResourceVersion=str(after_resource_version),
                    compactedThrough=str(compacted),
                )
            events = tx.list_events(
                after_resource_version=after_resource_version,
                namespace=namespace,
                limit=limit,
                include_physical=include_physical,
            )
            current = tx.current_resource_version()
        projected: list[dict[str, Any]] = []
        for event in events:
            try:
                projected.append(self.project(event, api_version))
            except (Unreachable, NotFound):
                # A single event whose registry revision was never persisted
                # must not break the whole replay. It stays visible as an
                # explicit tombstone-like marker; operators can run diagnose
                # for the full explanation, but other events keep flowing.
                projected.append(self._unreachable(event))
        cursor = events[-1].resource_version if events else max(after_resource_version, current)
        return WatchPage(tuple(projected), cursor, compacted)

    def project(self, event: WatchEvent, api_version: str) -> dict[str, Any]:
        snapshot = self._snapshot(event.registry_revision)
        snapshot.version(api_version, require_served=True)
        if event.object is None:
            body = {
                "apiVersion": f"typebridge.io/{api_version}",
                "kind": "Widget",
                "metadata": {
                    "namespace": event.key.namespace,
                    "name": event.key.name,
                    "uid": event.uid,
                    "resourceVersion": str(event.resource_version),
                    "managedFields": self.ownership.render(
                        event.owners, api_version=api_version, snapshot=snapshot
                    ),
                },
            }
        else:
            projected = self.converter.convert(
                event.object,
                event.storage_version,
                api_version,
                snapshot,
            )
            synthetic = ResourceRecord(
                key=event.key,
                uid=event.uid,
                generation=int(event.object.get("metadata", {}).get("generation", 1)),
                resource_version=event.resource_version,
                storage_version=event.storage_version,
                registry_revision=event.registry_revision,
                object=event.object,
                created_at=event.created_at,
                updated_at=event.created_at,
            )
            body = resource_envelope(
                api_version=api_version,
                record=synthetic,
                projected=projected.object,
                managed_fields=self.ownership.render(
                    event.owners, api_version=api_version, snapshot=snapshot
                ),
            )
        return {
            "type": event.event_type,
            "object": body,
            "source": event.source,
            "semanticChange": event.semantic_change,
            "eventTime": event.created_at,
        }

    def compact(self, through_resource_version: int) -> dict[str, Any]:
        with self.database.transaction() as tx:
            deleted = tx.compact_events(through_resource_version)
            compacted = tx.compacted_through()
        return {"deleted": deleted, "compactedThrough": str(compacted)}

    def _unreachable(self, event: WatchEvent) -> dict[str, Any]:
        return {
            "type": event.event_type,
            "object": {
                "apiVersion": "typebridge.io/v1",
                "kind": "Widget",
                "metadata": {
                    "namespace": event.key.namespace,
                    "name": event.key.name,
                    "uid": event.uid,
                    "resourceVersion": str(event.resource_version),
                },
            },
            "source": event.source,
            "semanticChange": event.semantic_change,
            "eventTime": event.created_at,
            "unreachable": True,
            "registryRevision": event.registry_revision,
        }

    def _snapshot(self, revision: int) -> RegistrySnapshot:
        try:
            return self.registry.at(revision)
        except NotFound as exc:
            raise Unreachable(
                "watch event was recorded by a registry revision that is not loaded",
                registryRevision=revision,
                loadedRevisions=list(self.registry.loaded_revisions()),
            ) from exc
