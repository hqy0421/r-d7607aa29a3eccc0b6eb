"""Version registry with immutable snapshots and deterministic graph plans."""

from __future__ import annotations

from collections import defaultdict, deque
from dataclasses import dataclass, field
import json
from pathlib import Path
from threading import RLock
from typing import Any, Iterable, Mapping, Sequence

from ..errors import Conflict, Invalid, NotFound
from ..model import deep_copy, digest_json, validate_version


@dataclass(slots=True, frozen=True)
class FieldRule:
    canonical: str
    external: str
    required: bool = False
    default: Any = None
    has_default: bool = False

    @classmethod
    def parse(cls, canonical: str, raw: Any) -> "FieldRule":
        if isinstance(raw, str):
            return cls(canonical=canonical, external=raw)
        if not isinstance(raw, Mapping):
            raise Invalid("field rule must be a string or object", field=canonical)
        external = raw.get("path")
        if not isinstance(external, str) or not external.startswith("/"):
            raise Invalid("field rule path must be a JSON pointer", field=canonical)
        return cls(
            canonical=canonical,
            external=external,
            required=bool(raw.get("required", False)),
            default=deep_copy(raw.get("default")),
            has_default="default" in raw,
        )


@dataclass(slots=True, frozen=True)
class VersionDefinition:
    name: str
    served: bool
    storage: bool
    deprecated: bool
    fields: tuple[FieldRule, ...]
    unknown_field_path: str

    def __post_init__(self) -> None:
        validate_version(self.name)
        if not self.unknown_field_path.startswith("/"):
            raise Invalid("unknown field path must be a JSON pointer", version=self.name)
        canonical = [item.canonical for item in self.fields]
        external = [item.external for item in self.fields]
        if len(set(canonical)) != len(canonical):
            raise Invalid("duplicate canonical field", version=self.name)
        if len(set(external)) != len(external):
            raise Invalid("duplicate external field path", version=self.name)

    @classmethod
    def parse(cls, name: str, raw: Mapping[str, Any]) -> "VersionDefinition":
        fields_raw = raw.get("fields")
        if not isinstance(fields_raw, Mapping):
            raise Invalid("version fields must be an object", version=name)
        fields = tuple(FieldRule.parse(str(key), value) for key, value in fields_raw.items())
        return cls(
            name=validate_version(name),
            served=bool(raw.get("served", True)),
            storage=bool(raw.get("storage", False)),
            deprecated=bool(raw.get("deprecated", False)),
            fields=fields,
            unknown_field_path=str(raw.get("unknownFieldPath", "/x-typebridge-unknown")),
        )

    @property
    def canonical_to_external(self) -> dict[str, str]:
        return {item.canonical: item.external for item in self.fields}

    @property
    def external_to_canonical(self) -> dict[str, str]:
        return {item.external: item.canonical for item in self.fields}


@dataclass(slots=True, frozen=True)
class EdgeDefinition:
    source: str
    target: str
    lossless: bool = True
    cost: int = 1

    def __post_init__(self) -> None:
        validate_version(self.source)
        validate_version(self.target)
        if self.source == self.target:
            raise Invalid("conversion edge cannot be a self loop")
        if self.cost < 1:
            raise Invalid("conversion edge cost must be positive")


def snapshot_to_mapping(
    revision: int,
    versions: Mapping[str, VersionDefinition],
    edges: Sequence[EdgeDefinition],
) -> dict[str, Any]:
    """Return the canonical, representation-independent form of a snapshot.

    Fingerprints and persisted ``content_json`` are both derived from this
    mapping, so a registry that round-trips through ``parse_registry`` ->
    ``as_mapping`` -> ``parse_registry`` keeps the same fingerprint. Without
    this normalization a persisted row and a freshly parsed file could disagree
    on cosmetic details (key order, shorthand vs object rules) and a restart
    would fail on an immutability check over identical semantics.
    """
    return {
        "revision": revision,
        "versions": {
            name: {
                "served": item.served,
                "storage": item.storage,
                "deprecated": item.deprecated,
                "unknownFieldPath": item.unknown_field_path,
                "fields": {
                    rule.canonical: {
                        "path": rule.external,
                        **({"required": True} if rule.required else {}),
                        **({"default": deep_copy(rule.default)} if rule.has_default else {}),
                    }
                    for rule in item.fields
                },
            }
            for name, item in versions.items()
        },
        "edges": sorted(
            (
                {
                    "from": edge.source,
                    "to": edge.target,
                    "lossless": edge.lossless,
                    "cost": edge.cost,
                }
                for edge in edges
            ),
            key=lambda item: (item["from"], item["to"], item["cost"], item["lossless"]),
        ),
    }


@dataclass(slots=True, frozen=True)
class RegistrySnapshot:
    revision: int
    versions: Mapping[str, VersionDefinition]
    edges: tuple[EdgeDefinition, ...]
    fingerprint: str
    source: str = "memory"
    _paths: dict[tuple[str, str], tuple[str, ...]] = field(default_factory=dict, compare=False, repr=False)

    def as_mapping(self) -> dict[str, Any]:
        return snapshot_to_mapping(self.revision, self.versions, self.edges)

    @property
    def storage_version(self) -> str:
        storage = [item.name for item in self.versions.values() if item.storage]
        if len(storage) != 1:
            raise Invalid("registry must define exactly one storage version", found=storage)
        return storage[0]

    @property
    def served_versions(self) -> tuple[str, ...]:
        return tuple(sorted(name for name, definition in self.versions.items() if definition.served))

    def version(self, name: str, *, require_served: bool = False) -> VersionDefinition:
        try:
            definition = self.versions[name]
        except KeyError as exc:
            raise NotFound("API version is not registered", version=name) from exc
        if require_served and not definition.served:
            raise NotFound("API version is not served", version=name)
        return definition

    def plan(self, source: str, target: str) -> tuple[str, ...]:
        self.version(source)
        self.version(target)
        if source == target:
            return (source,)
        try:
            return self._paths[(source, target)]
        except KeyError as exc:
            raise Invalid("no conversion path exists", source=source, target=target, revision=self.revision) from exc

    def describe(self) -> dict[str, Any]:
        return {
            "revision": self.revision,
            "fingerprint": self.fingerprint,
            "source": self.source,
            "storageVersion": self.storage_version,
            "servedVersions": list(self.served_versions),
            "versions": {
                name: {
                    "served": item.served,
                    "storage": item.storage,
                    "deprecated": item.deprecated,
                    "unknownFieldPath": item.unknown_field_path,
                    "fields": {rule.canonical: rule.external for rule in item.fields},
                }
                for name, item in sorted(self.versions.items())
            },
            "edges": [
                {"from": edge.source, "to": edge.target, "lossless": edge.lossless, "cost": edge.cost}
                for edge in self.edges
            ],
        }


def _shortest_unique_paths(
    versions: Mapping[str, VersionDefinition], edges: Sequence[EdgeDefinition]
) -> dict[tuple[str, str], tuple[str, ...]]:
    adjacency: dict[str, list[tuple[str, int]]] = defaultdict(list)
    for edge in edges:
        if edge.source not in versions or edge.target not in versions:
            raise Invalid("conversion edge references an unknown version", source=edge.source, target=edge.target)
        adjacency[edge.source].append((edge.target, edge.cost))
    result: dict[tuple[str, str], tuple[str, ...]] = {}
    for source in versions:
        distances: dict[str, int] = {source: 0}
        paths: dict[str, tuple[str, ...]] = {source: (source,)}
        counts: dict[str, int] = {source: 1}
        frontier: list[tuple[int, str]] = [(0, source)]
        while frontier:
            frontier.sort(reverse=True)
            distance, current = frontier.pop()
            if distance != distances[current]:
                continue
            for target, cost in sorted(adjacency[current]):
                candidate = distance + cost
                candidate_path = paths[current] + (target,)
                previous = distances.get(target)
                if previous is None or candidate < previous:
                    distances[target] = candidate
                    paths[target] = candidate_path
                    counts[target] = counts[current]
                    frontier.append((candidate, target))
                elif candidate == previous:
                    counts[target] = counts.get(target, 0) + counts[current]
                    if candidate_path < paths[target]:
                        paths[target] = candidate_path
        for target, path in paths.items():
            if target != source:
                if counts.get(target, 0) != 1:
                    raise Invalid(
                        "conversion graph has ambiguous equal-cost paths",
                        source=source,
                        target=target,
                        pathCount=counts.get(target, 0),
                    )
                result[(source, target)] = path
    return result


def parse_registry(raw: Mapping[str, Any], *, source: str = "memory") -> RegistrySnapshot:
    revision = raw.get("revision")
    if not isinstance(revision, int) or revision < 1:
        raise Invalid("registry revision must be a positive integer")
    versions_raw = raw.get("versions")
    if not isinstance(versions_raw, Mapping) or len(versions_raw) < 2:
        raise Invalid("registry must define at least two versions")
    versions = {str(name): VersionDefinition.parse(str(name), body) for name, body in versions_raw.items()}
    edges_raw = raw.get("edges")
    if not isinstance(edges_raw, list):
        raise Invalid("registry edges must be an array")
    edges: list[EdgeDefinition] = []
    seen: set[tuple[str, str]] = set()
    for raw_edge in edges_raw:
        if not isinstance(raw_edge, Mapping):
            raise Invalid("registry edge must be an object")
        edge = EdgeDefinition(
            source=str(raw_edge.get("from", "")),
            target=str(raw_edge.get("to", "")),
            lossless=bool(raw_edge.get("lossless", True)),
            cost=int(raw_edge.get("cost", 1)),
        )
        identity = (edge.source, edge.target)
        if identity in seen:
            raise Invalid("duplicate conversion edge", source=edge.source, target=edge.target)
        seen.add(identity)
        edges.append(edge)
    storage = [name for name, item in versions.items() if item.storage]
    if len(storage) != 1:
        raise Invalid("registry must define exactly one storage version", found=storage)
    paths = _shortest_unique_paths(versions, edges)
    for source_version in versions:
        for target_version in versions:
            if source_version != target_version and (source_version, target_version) not in paths:
                raise Invalid("conversion graph is not strongly connected", source=source_version, target=target_version)
    stable = snapshot_to_mapping(revision, versions, edges)
    return RegistrySnapshot(
        revision=revision,
        versions=versions,
        edges=tuple(edges),
        fingerprint=digest_json(stable),
        source=source,
        _paths=paths,
    )


class Registry:
    """Thread-safe holder that preserves old immutable snapshots."""

    def __init__(self, initial: RegistrySnapshot) -> None:
        self._lock = RLock()
        self._current = initial
        self._history: dict[int, RegistrySnapshot] = {initial.revision: initial}

    @classmethod
    def from_file(cls, path: str | Path) -> "Registry":
        source = Path(path)
        raw = json.loads(source.read_text(encoding="utf-8"))
        if not isinstance(raw, Mapping):
            raise Invalid("registry file must contain an object")
        return cls(parse_registry(raw, source=str(source)))

    @classmethod
    def from_mapping(cls, raw: Mapping[str, Any], *, source: str = "memory") -> "Registry":
        return cls(parse_registry(raw, source=source))

    def current(self) -> RegistrySnapshot:
        with self._lock:
            return self._current

    def at(self, revision: int) -> RegistrySnapshot:
        with self._lock:
            try:
                return self._history[revision]
            except KeyError as exc:
                raise NotFound("registry revision is not loaded", revision=revision) from exc

    def publish(self, candidate: RegistrySnapshot) -> RegistrySnapshot:
        with self._lock:
            if candidate.revision <= self._current.revision:
                raise Conflict(
                    "registry revision must increase",
                    current=self._current.revision,
                    candidate=candidate.revision,
                )
            previous = self._history.get(candidate.revision)
            if previous and previous.fingerprint != candidate.fingerprint:
                raise Conflict("registry revision already has different content", revision=candidate.revision)
            self._history[candidate.revision] = candidate
            self._current = candidate
            return candidate

    def adopt(self, candidate: RegistrySnapshot) -> RegistrySnapshot:
        """Load a persisted revision without demanding a monotonic increase.

        Restart is not a publish.  A database may already hold revisions above
        the one supplied on the command line, or the supplied revision may have
        been persisted on an earlier boot.  ``adopt`` keeps the immutable
        history consistent with what SQLite recorded:

        * an identical revision (same fingerprint) is a no-op;
        * a revision that is not yet loaded is inserted into history;
        * the active revision only moves forward, so a stale file never hides
          newer bytes that the database already activated.
        """

        with self._lock:
            existing = self._history.get(candidate.revision)
            if existing is not None and existing.fingerprint != candidate.fingerprint:
                raise Conflict(
                    "persisted registry revision has conflicting content",
                    revision=candidate.revision,
                )
            if existing is None:
                self._history[candidate.revision] = candidate
            if candidate.revision >= self._current.revision:
                self._current = self._history[candidate.revision]
            return self._current

    def publish_mapping(self, raw: Mapping[str, Any], *, source: str = "memory") -> RegistrySnapshot:
        return self.publish(parse_registry(raw, source=source))

    def loaded_revisions(self) -> tuple[int, ...]:
        with self._lock:
            return tuple(sorted(self._history))


def default_registry_mapping(*, storage_version: str = "v1", revision: int = 1) -> dict[str, Any]:
    if storage_version not in {"v1", "v2"}:
        raise Invalid("default registry supports v1 or v2 storage", storageVersion=storage_version)
    return {
        "revision": revision,
        "versions": {
            "v1": {
                "served": True,
                "storage": storage_version == "v1",
                "fields": {
                    "/metadata/labels": "/metadata/labels",
                    "/spec/replicas": {"path": "/spec/size", "default": 1},
                    "/spec/image": {"path": "/spec/image", "required": True},
                    "/spec/exposure": {"path": "/spec/public", "default": False},
                    "/status/readyReplicas": {"path": "/status/ready", "default": 0},
                },
                "unknownFieldPath": "/x-typebridge-unknown",
            },
            "v2": {
                "served": True,
                "storage": storage_version == "v2",
                "fields": {
                    "/metadata/labels": "/metadata/labels",
                    "/spec/replicas": {"path": "/spec/replicas", "default": 1},
                    "/spec/image": {"path": "/spec/container/image", "required": True},
                    "/spec/exposure": {"path": "/spec/network/exposure", "default": "Private"},
                    "/spec/strategy": {"path": "/spec/strategy/type", "default": "Rolling"},
                    "/status/readyReplicas": {"path": "/status/availableReplicas", "default": 0},
                },
                "unknownFieldPath": "/x-typebridge-unknown",
            },
        },
        "edges": [
            {"from": "v1", "to": "v2", "lossless": True, "cost": 1},
            {"from": "v2", "to": "v1", "lossless": True, "cost": 1},
        ],
    }
