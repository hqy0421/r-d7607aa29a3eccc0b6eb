"""Lossless version conversion through a canonical hub object."""

from __future__ import annotations

from dataclasses import dataclass
from threading import RLock
from typing import Any, Iterable, Mapping, MutableMapping, Sequence

from ..errors import Invalid
from ..model import (
    ConversionReceipt,
    deep_copy,
    delete_pointer,
    digest_json,
    flatten_fields,
    get_pointer,
    set_pointer,
    split_pointer,
    strip_server_fields,
)
from ..registry import RegistrySnapshot, VersionDefinition


MISSING = object()


@dataclass(slots=True, frozen=True)
class ProjectedObject:
    object: dict[str, Any]
    receipt: ConversionReceipt


class ConversionEngine:
    """Converts objects without treating a lossy public version as storage.

    A public version is first decoded into canonical paths.  Fields unknown to
    the source schema are carried in a sidecar keyed by their original version
    and JSON pointer.  A target projection consumes fields it understands and
    keeps the remainder in the sidecar, so a v1 client update cannot erase a
    v2-only strategy value.
    """

    def __init__(self) -> None:
        self._lock = RLock()
        self._path_cache: dict[tuple[int, str, str], tuple[str, ...]] = {}

    def clear_revision(self, revision: int) -> None:
        with self._lock:
            keys = [key for key in self._path_cache if key[0] == revision]
            for key in keys:
                del self._path_cache[key]

    def plan(self, snapshot: RegistrySnapshot, source: str, target: str) -> tuple[str, ...]:
        key = (snapshot.revision, source, target)
        with self._lock:
            cached = self._path_cache.get(key)
            if cached is not None:
                return cached
        path = snapshot.plan(source, target)
        with self._lock:
            self._path_cache[key] = path
        return path

    def convert(
        self,
        body: Mapping[str, Any],
        source_version: str,
        target_version: str,
        snapshot: RegistrySnapshot,
    ) -> ProjectedObject:
        source = snapshot.version(source_version)
        target = snapshot.version(target_version)
        path = self.plan(snapshot, source_version, target_version)
        clean = strip_server_fields(body)
        hub, warnings = self.decode(clean, source)
        output, encode_warnings = self.encode(hub, target)
        receipt = ConversionReceipt(
            source_version=source_version,
            target_version=target_version,
            registry_revision=snapshot.revision,
            path=path,
            input_hash=digest_json(clean),
            output_hash=digest_json(output),
            warnings=tuple(warnings + encode_warnings),
        )
        return ProjectedObject(output, receipt)

    def canonicalize(
        self, body: Mapping[str, Any], version: str, snapshot: RegistrySnapshot
    ) -> tuple[dict[str, Any], tuple[str, ...]]:
        definition = snapshot.version(version)
        clean = strip_server_fields(body)
        hub, warnings = self.decode(clean, definition)
        return hub, tuple(warnings)

    def project_canonical(
        self, hub: Mapping[str, Any], version: str, snapshot: RegistrySnapshot
    ) -> tuple[dict[str, Any], tuple[str, ...]]:
        definition = snapshot.version(version)
        result, warnings = self.encode(hub, definition)
        return result, tuple(warnings)

    def decode(self, source: Mapping[str, Any], definition: VersionDefinition) -> tuple[dict[str, Any], list[str]]:
        hub: dict[str, Any] = {"metadata": {}, "spec": {}, "status": {}, "_unknown": {}}
        warnings: list[str] = []
        consumed: set[str] = set()
        for rule in definition.fields:
            value = get_pointer(source, rule.external, MISSING)
            if value is MISSING:
                if rule.required:
                    raise Invalid(
                        "required field is missing",
                        version=definition.name,
                        field=rule.external,
                    )
                if rule.has_default:
                    value = deep_copy(rule.default)
                    warnings.append(f"defaulted {rule.external}")
                else:
                    continue
            value = self._normalize_to_canonical(rule.canonical, value, definition.name)
            set_pointer(hub, rule.canonical, value)
            consumed.add(rule.external)

        sidecar = get_pointer(source, definition.unknown_field_path, {})
        if sidecar is not None:
            if not isinstance(sidecar, Mapping):
                raise Invalid(
                    "unknown field sidecar must be an object",
                    version=definition.name,
                    path=definition.unknown_field_path,
                )
            for origin_version, fields in sidecar.items():
                if not isinstance(fields, Mapping):
                    raise Invalid("unknown field version bucket must be an object", version=origin_version)
                if origin_version == "canonical":
                    for pointer, value in fields.items():
                        if not isinstance(pointer, str) or not pointer.startswith("/"):
                            raise Invalid("canonical sidecar key must be a JSON pointer", path=pointer)
                        set_pointer(hub, pointer, value)
                    continue
                bucket = hub["_unknown"].setdefault(str(origin_version), {})
                for pointer, value in fields.items():
                    if not isinstance(pointer, str) or not pointer.startswith("/"):
                        raise Invalid("unknown field key must be a JSON pointer", path=pointer)
                    bucket[pointer] = deep_copy(value)
        consumed.add(definition.unknown_field_path)

        for pointer, value in flatten_fields(source).items():
            if pointer.startswith("/metadata/") and pointer.split("/")[-1] in {
                "name",
                "namespace",
                "uid",
                "generation",
                "resourceVersion",
                "creationTimestamp",
                "managedFields",
            }:
                continue
            if any(self._contains_pointer(root, pointer) for root in consumed):
                continue
            bucket = hub["_unknown"].setdefault(definition.name, {})
            bucket[pointer] = deep_copy(value)
        return hub, warnings

    def encode(self, hub: Mapping[str, Any], definition: VersionDefinition) -> tuple[dict[str, Any], list[str]]:
        output: dict[str, Any] = {"metadata": {}, "spec": {}, "status": {}}
        warnings: list[str] = []
        rendered_canonical: set[str] = set()
        for rule in definition.fields:
            value = get_pointer(hub, rule.canonical, MISSING)
            if value is MISSING:
                if rule.required:
                    raise Invalid(
                        "canonical object cannot satisfy target required field",
                        version=definition.name,
                        field=rule.external,
                    )
                if rule.has_default:
                    value = deep_copy(rule.default)
                    warnings.append(f"defaulted {rule.external}")
                else:
                    continue
            value = self._normalize_from_canonical(rule.canonical, value, definition.name)
            set_pointer(output, rule.external, value)
            rendered_canonical.add(rule.canonical)

        unknown: dict[str, dict[str, Any]] = {}
        raw_unknown = hub.get("_unknown", {})
        if raw_unknown:
            if not isinstance(raw_unknown, Mapping):
                raise Invalid("canonical unknown sidecar must be an object")
            for origin_version, fields in raw_unknown.items():
                if not isinstance(fields, Mapping):
                    raise Invalid("canonical unknown version bucket must be an object")
                for pointer, value in fields.items():
                    if origin_version == definition.name and not self._conflicts_with_rendered(pointer, definition):
                        set_pointer(output, str(pointer), value)
                    else:
                        unknown.setdefault(str(origin_version), {})[str(pointer)] = deep_copy(value)

        known_canonical = {rule.canonical for rule in definition.fields}
        for root in ("metadata", "spec", "status"):
            part = hub.get(root, {})
            for pointer, value in flatten_fields(part, (root,)).items():
                if any(self._contains_pointer(known, pointer) for known in known_canonical):
                    continue
                unknown.setdefault("canonical", {})[pointer] = deep_copy(value)
        if unknown:
            set_pointer(output, definition.unknown_field_path, unknown)
        self._prune_empty(output)
        return output, warnings

    def translate_paths(
        self,
        paths: Iterable[str],
        source_version: str,
        target_version: str,
        snapshot: RegistrySnapshot,
    ) -> tuple[frozenset[str], tuple[str, ...]]:
        source = snapshot.version(source_version)
        target = snapshot.version(target_version)
        external_to_canonical = source.external_to_canonical
        canonical_to_external = target.canonical_to_external
        rendered: set[str] = set()
        warnings: list[str] = []
        for path in paths:
            canonical = self._best_mapping(path, external_to_canonical)
            if canonical is None:
                canonical = f"/unknown/{source_version}{path}"
                warnings.append(f"unmapped source field {path}")
            external = self._best_mapping(canonical, canonical_to_external)
            if external is None:
                rendered.add(canonical)
                warnings.append(f"target {target_version} cannot render {canonical}")
            else:
                rendered.add(external)
        return frozenset(rendered), tuple(warnings)

    def external_to_canonical_paths(
        self, paths: Iterable[str], version: str, snapshot: RegistrySnapshot
    ) -> tuple[frozenset[str], tuple[str, ...]]:
        definition = snapshot.version(version)
        mapping = definition.external_to_canonical
        result: set[str] = set()
        warnings: list[str] = []
        for path in paths:
            translated = self._best_mapping(path, mapping)
            if translated is None:
                translated = f"/unknown/{version}{path}"
                warnings.append(f"unmapped source field {path}")
            result.add(translated)
        return frozenset(result), tuple(warnings)

    def canonical_to_external_paths(
        self, paths: Iterable[str], version: str, snapshot: RegistrySnapshot
    ) -> tuple[frozenset[str], tuple[str, ...]]:
        definition = snapshot.version(version)
        mapping = definition.canonical_to_external
        result: set[str] = set()
        warnings: list[str] = []
        for path in paths:
            if path.startswith("/unknown/"):
                warnings.append(f"target {version} cannot render {path}")
                result.add(path)
                continue
            translated = self._best_mapping(path, mapping)
            if translated is None:
                warnings.append(f"target {version} cannot render {path}")
                result.add(path)
            else:
                result.add(translated)
        return frozenset(result), tuple(warnings)

    @staticmethod
    def _best_mapping(path: str, mapping: Mapping[str, str]) -> str | None:
        candidates = [root for root in mapping if path == root or path.startswith(root + "/")]
        if not candidates:
            return None
        root = max(candidates, key=len)
        return mapping[root] + path[len(root) :]

    @staticmethod
    def _contains_pointer(root: str, candidate: str) -> bool:
        return candidate == root or candidate.startswith(root + "/")

    @staticmethod
    def _conflicts_with_rendered(pointer: str, definition: VersionDefinition) -> bool:
        return any(
            pointer == rule.external
            or pointer.startswith(rule.external + "/")
            or rule.external.startswith(pointer + "/")
            for rule in definition.fields
        )

    @staticmethod
    def _prune_empty(value: MutableMapping[str, Any]) -> None:
        for key in list(value):
            child = value[key]
            if isinstance(child, MutableMapping):
                ConversionEngine._prune_empty(child)
                if not child:
                    del value[key]

    @staticmethod
    def _normalize_to_canonical(path: str, value: Any, version: str) -> Any:
        if path == "/spec/exposure":
            if version == "v1":
                if not isinstance(value, bool):
                    raise Invalid("v1 spec.public must be boolean")
                return "Public" if value else "Private"
            if value not in {"Public", "Private", "Cluster"}:
                raise Invalid("invalid v2 exposure", value=value)
        if path in {"/spec/replicas", "/status/readyReplicas"}:
            if not isinstance(value, int) or isinstance(value, bool) or value < 0:
                raise Invalid("replica field must be a non-negative integer", field=path)
        if path == "/spec/image" and (not isinstance(value, str) or not value.strip()):
            raise Invalid("image must be a non-empty string")
        return deep_copy(value)

    @staticmethod
    def _normalize_from_canonical(path: str, value: Any, version: str) -> Any:
        if path == "/spec/exposure" and version == "v1":
            return value == "Public"
        return deep_copy(value)
