"""Server-side apply style field ownership over canonical paths."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Iterable, Mapping, Sequence

from ..conversion import ConversionEngine
from ..errors import Conflict, Invalid
from ..model import (
    OwnerEntry,
    deep_copy,
    delete_pointer,
    flatten_fields,
    get_pointer,
    set_pointer,
    utcnow,
    validate_manager,
)
from ..registry import RegistrySnapshot


@dataclass(slots=True, frozen=True)
class FieldConflict:
    path: str
    owner: str
    requested_value: Any
    current_value: Any

    def as_dict(self) -> dict[str, Any]:
        return {
            "field": self.path,
            "manager": self.owner,
            "requested": deep_copy(self.requested_value),
            "current": deep_copy(self.current_value),
        }


@dataclass(slots=True, frozen=True)
class ApplyDecision:
    object: dict[str, Any]
    owners: tuple[OwnerEntry, ...]
    changed_fields: frozenset[str]
    removed_fields: frozenset[str]
    forced_from: tuple[str, ...]


class OwnershipManager:
    def __init__(self, converter: ConversionEngine) -> None:
        self.converter = converter

    def apply(
        self,
        *,
        current_canonical: Mapping[str, Any] | None,
        desired_external: Mapping[str, Any],
        owners: Sequence[OwnerEntry],
        manager: str,
        api_version: str,
        snapshot: RegistrySnapshot,
        force: bool,
    ) -> ApplyDecision:
        validate_manager(manager)
        desired_canonical, _warnings = self.converter.canonicalize(desired_external, api_version, snapshot)
        desired_fields = self._apply_field_set(desired_canonical)
        current = deep_copy(current_canonical or {"metadata": {}, "spec": {}, "status": {}, "_unknown": {}})
        current_fields = flatten_fields(current)
        owner_map = {entry.manager: entry for entry in owners}
        previous = owner_map.get(manager)
        previously_owned = frozenset() if previous is None else previous.canonical_fields
        conflicts: list[FieldConflict] = []
        missing = object()
        for path, requested in desired_fields.items():
            current_value = current_fields.get(path, missing)
            if current_value == requested:
                continue
            for entry in owners:
                if entry.manager != manager and self._claims(entry.canonical_fields, path):
                    conflicts.append(
                        FieldConflict(
                            path,
                            entry.manager,
                            requested,
                            None if current_value is missing else current_value,
                        )
                    )
        if conflicts and not force:
            raise Conflict(
                "apply conflicts with fields owned by another manager",
                manager=manager,
                conflicts=[item.as_dict() for item in conflicts],
            )

        result = deep_copy(current)
        changed: set[str] = set()
        for path, requested in desired_fields.items():
            if current_fields.get(path, missing) != requested:
                set_pointer(result, path, requested)
                changed.add(path)

        removed: set[str] = set()
        for path in previously_owned - desired_fields.keys():
            if not any(entry.manager != manager and self._claims(entry.canonical_fields, path) for entry in owners):
                if delete_pointer(result, path):
                    removed.add(path)

        forced_from: set[str] = set()
        updated_owners: list[OwnerEntry] = []
        claimed = frozenset(desired_fields)
        for entry in owners:
            if entry.manager == manager:
                continue
            fields = entry.canonical_fields
            if force:
                retained = frozenset(path for path in fields if not any(self._paths_overlap(path, won) for won in claimed))
                if retained != fields:
                    forced_from.add(entry.manager)
                fields = retained
            if fields:
                updated_owners.append(
                    OwnerEntry(
                        manager=entry.manager,
                        operation=entry.operation,
                        canonical_fields=fields,
                        api_version=entry.api_version,
                        updated_at=entry.updated_at,
                    )
                )
        updated_owners.append(
            OwnerEntry(
                manager=manager,
                operation="Apply",
                canonical_fields=claimed,
                api_version=api_version,
                updated_at=utcnow(),
            )
        )
        updated_owners.sort(key=lambda item: item.manager)
        return ApplyDecision(
            object=result,
            owners=tuple(updated_owners),
            changed_fields=frozenset(changed),
            removed_fields=frozenset(removed),
            forced_from=tuple(sorted(forced_from)),
        )

    def update(
        self,
        *,
        canonical: Mapping[str, Any],
        owners: Sequence[OwnerEntry],
        manager: str | None,
        api_version: str,
    ) -> tuple[OwnerEntry, ...]:
        if manager is None:
            return tuple(owners)
        validate_manager(manager)
        paths = frozenset(flatten_fields(canonical))
        result = [entry for entry in owners if entry.manager != manager]
        result.append(
            OwnerEntry(
                manager=manager,
                operation="Update",
                canonical_fields=paths,
                api_version=api_version,
                updated_at=utcnow(),
            )
        )
        return tuple(sorted(result, key=lambda item: item.manager))

    def migrate_paths(
        self,
        owners: Sequence[OwnerEntry],
        *,
        target_version: str,
        snapshot: RegistrySnapshot,
    ) -> tuple[OwnerEntry, ...]:
        result: list[OwnerEntry] = []
        for entry in owners:
            result.append(
                OwnerEntry(
                    manager=entry.manager,
                    operation=entry.operation,
                    canonical_fields=entry.canonical_fields,
                    api_version=target_version,
                    updated_at=entry.updated_at,
                )
            )
        return tuple(result)

    def render(
        self,
        owners: Sequence[OwnerEntry],
        *,
        api_version: str,
        snapshot: RegistrySnapshot,
    ) -> list[dict[str, Any]]:
        rendered: list[dict[str, Any]] = []
        for entry in owners:
            fields, warnings = self.converter.canonical_to_external_paths(
                entry.canonical_fields, api_version, snapshot
            )
            item = entry.as_dict(fields)
            if warnings:
                item["conversionWarnings"] = list(warnings)
            rendered.append(item)
        return rendered

    @staticmethod
    def _apply_field_set(canonical: Mapping[str, Any]) -> dict[str, Any]:
        result: dict[str, Any] = {}
        for root in ("metadata", "spec", "status", "_unknown"):
            if root in canonical:
                result.update(flatten_fields(canonical[root], (root,)))
        return result

    @classmethod
    def _claims(cls, fields: Iterable[str], path: str) -> bool:
        return any(cls._paths_overlap(field, path) for field in fields)

    @staticmethod
    def _paths_overlap(left: str, right: str) -> bool:
        return left == right or left.startswith(right + "/") or right.startswith(left + "/")
