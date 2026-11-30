"""Domain objects and canonical JSON helpers.

The storage layer never stores arbitrary Python objects.  Every externally
visible resource is reduced to the types in this module so that hashes,
conversion receipts, event payloads, and migration comparisons agree about
the same bytes.
"""

from __future__ import annotations

from dataclasses import dataclass, field, replace
from datetime import datetime, timezone
import hashlib
import json
import re
from typing import Any, Iterable, Iterator, Mapping, MutableMapping, Sequence

from .errors import Invalid


NAME_RE = re.compile(r"^[a-z0-9]([-a-z0-9.]*[a-z0-9])?$")
MANAGER_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.:/-]{0,127}$")
VERSION_RE = re.compile(r"^v[1-9][0-9]*(?:(?:alpha|beta)[1-9][0-9]*)?$")


def utcnow() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def canonical_json(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def canonical_bytes(value: Any) -> bytes:
    return canonical_json(value).encode("utf-8")


def digest_json(value: Any) -> str:
    return hashlib.sha256(canonical_bytes(value)).hexdigest()


def deep_copy(value: Any) -> Any:
    return json.loads(canonical_json(value))


def pointer_escape(token: str) -> str:
    return token.replace("~", "~0").replace("/", "~1")


def pointer_unescape(token: str) -> str:
    return token.replace("~1", "/").replace("~0", "~")


def split_pointer(pointer: str) -> tuple[str, ...]:
    if pointer == "":
        return ()
    if not pointer.startswith("/"):
        raise Invalid("field path must be an RFC 6901 pointer", path=pointer)
    return tuple(pointer_unescape(part) for part in pointer[1:].split("/"))


def join_pointer(parts: Sequence[str]) -> str:
    return "" if not parts else "/" + "/".join(pointer_escape(part) for part in parts)


def flatten_fields(value: Any, prefix: tuple[str, ...] = ()) -> dict[str, Any]:
    """Return leaf values keyed by JSON pointer.

    Empty containers are leaves because applying an empty map is different
    from omitting the field.  Lists are atomic: TypeBridge does not assume a
    list merge key that a schema has not declared.
    """
    if isinstance(value, Mapping):
        if not value:
            return {join_pointer(prefix): {}}
        result: dict[str, Any] = {}
        for key in sorted(value):
            result.update(flatten_fields(value[key], prefix + (str(key),)))
        return result
    if isinstance(value, list):
        return {join_pointer(prefix): deep_copy(value)}
    return {join_pointer(prefix): value}


def get_pointer(value: Any, pointer: str, default: Any = None) -> Any:
    current = value
    for token in split_pointer(pointer):
        if not isinstance(current, Mapping) or token not in current:
            return default
        current = current[token]
    return current


def set_pointer(value: MutableMapping[str, Any], pointer: str, new_value: Any) -> None:
    parts = split_pointer(pointer)
    if not parts:
        if not isinstance(new_value, Mapping):
            raise Invalid("root replacement must be an object")
        value.clear()
        value.update(deep_copy(new_value))
        return
    current: MutableMapping[str, Any] = value
    for token in parts[:-1]:
        child = current.get(token)
        if not isinstance(child, MutableMapping):
            child = {}
            current[token] = child
        current = child
    current[parts[-1]] = deep_copy(new_value)


def delete_pointer(value: MutableMapping[str, Any], pointer: str) -> bool:
    parts = split_pointer(pointer)
    if not parts:
        value.clear()
        return True
    current: MutableMapping[str, Any] = value
    parents: list[tuple[MutableMapping[str, Any], str]] = []
    for token in parts[:-1]:
        child = current.get(token)
        if not isinstance(child, MutableMapping):
            return False
        parents.append((current, token))
        current = child
    if parts[-1] not in current:
        return False
    del current[parts[-1]]
    for parent, token in reversed(parents):
        child = parent.get(token)
        if isinstance(child, Mapping) and not child:
            del parent[token]
        else:
            break
    return True


def validate_name(value: str, label: str = "name") -> str:
    if not isinstance(value, str) or not NAME_RE.fullmatch(value) or len(value) > 253:
        raise Invalid(f"invalid {label}", value=value)
    return value


def validate_version(value: str) -> str:
    if not isinstance(value, str) or not VERSION_RE.fullmatch(value):
        raise Invalid("invalid API version", version=value)
    return value


def validate_manager(value: str) -> str:
    if not isinstance(value, str) or not MANAGER_RE.fullmatch(value):
        raise Invalid("invalid field manager", manager=value)
    return value


@dataclass(slots=True, frozen=True)
class ResourceKey:
    namespace: str
    name: str

    def __post_init__(self) -> None:
        validate_name(self.namespace, "namespace")
        validate_name(self.name, "name")

    @property
    def text(self) -> str:
        return f"{self.namespace}/{self.name}"


@dataclass(slots=True)
class ResourceRecord:
    key: ResourceKey
    uid: str
    generation: int
    resource_version: int
    storage_version: str
    registry_revision: int
    object: dict[str, Any]
    created_at: str
    updated_at: str
    content_hash: str = ""

    def __post_init__(self) -> None:
        validate_version(self.storage_version)
        if self.generation < 1:
            raise Invalid("generation must be positive")
        if self.resource_version < 1:
            raise Invalid("resourceVersion must be positive")
        if not self.content_hash:
            self.content_hash = digest_json(self.object)

    def with_object(
        self,
        object: Mapping[str, Any],
        *,
        resource_version: int,
        generation: int | None = None,
        storage_version: str | None = None,
        registry_revision: int | None = None,
    ) -> "ResourceRecord":
        obj = deep_copy(object)
        return replace(
            self,
            object=obj,
            content_hash=digest_json(obj),
            resource_version=resource_version,
            generation=self.generation if generation is None else generation,
            storage_version=self.storage_version if storage_version is None else storage_version,
            registry_revision=self.registry_revision if registry_revision is None else registry_revision,
            updated_at=utcnow(),
        )


@dataclass(slots=True, frozen=True)
class OwnerEntry:
    manager: str
    operation: str
    canonical_fields: frozenset[str]
    api_version: str
    updated_at: str

    def __post_init__(self) -> None:
        validate_manager(self.manager)
        validate_version(self.api_version)
        if self.operation not in {"Apply", "Update", "Migration"}:
            raise Invalid("invalid owner operation", operation=self.operation)

    def as_dict(self, rendered_fields: Iterable[str] | None = None) -> dict[str, Any]:
        fields = sorted(rendered_fields if rendered_fields is not None else self.canonical_fields)
        return {
            "manager": self.manager,
            "operation": self.operation,
            "apiVersion": self.api_version,
            "time": self.updated_at,
            "fields": fields,
        }


@dataclass(slots=True, frozen=True)
class WatchEvent:
    event_id: int
    resource_version: int
    event_type: str
    key: ResourceKey
    uid: str
    storage_version: str
    registry_revision: int
    object: dict[str, Any] | None
    owners: tuple[OwnerEntry, ...]
    source: str
    semantic_change: bool
    created_at: str

    def __post_init__(self) -> None:
        if self.event_type not in {"ADDED", "MODIFIED", "DELETED", "BOOKMARK", "MIGRATED"}:
            raise Invalid("invalid event type", event_type=self.event_type)


@dataclass(slots=True, frozen=True)
class ConversionReceipt:
    source_version: str
    target_version: str
    registry_revision: int
    path: tuple[str, ...]
    input_hash: str
    output_hash: str
    warnings: tuple[str, ...] = ()

    def as_dict(self) -> dict[str, Any]:
        return {
            "sourceVersion": self.source_version,
            "targetVersion": self.target_version,
            "registryRevision": self.registry_revision,
            "path": list(self.path),
            "inputHash": self.input_hash,
            "outputHash": self.output_hash,
            "warnings": list(self.warnings),
        }


@dataclass(slots=True, frozen=True)
class MigrationReceipt:
    run_id: str
    key: ResourceKey
    source_version: str
    target_version: str
    before_resource_version: int
    after_resource_version: int | None
    outcome: str
    detail: str
    created_at: str

    def as_dict(self) -> dict[str, Any]:
        return {
            "runId": self.run_id,
            "namespace": self.key.namespace,
            "name": self.key.name,
            "sourceVersion": self.source_version,
            "targetVersion": self.target_version,
            "beforeResourceVersion": str(self.before_resource_version),
            "afterResourceVersion": None if self.after_resource_version is None else str(self.after_resource_version),
            "outcome": self.outcome,
            "detail": self.detail,
            "createdAt": self.created_at,
        }


def resource_envelope(
    *,
    api_version: str,
    record: ResourceRecord,
    projected: Mapping[str, Any],
    managed_fields: Sequence[Mapping[str, Any]],
) -> dict[str, Any]:
    body = deep_copy(projected)
    body["apiVersion"] = f"typebridge.io/{api_version}"
    body["kind"] = "Widget"
    metadata = body.setdefault("metadata", {})
    if not isinstance(metadata, dict):
        raise Invalid("converted metadata must be an object")
    metadata.update(
        {
            "namespace": record.key.namespace,
            "name": record.key.name,
            "uid": record.uid,
            "generation": record.generation,
            "resourceVersion": str(record.resource_version),
            "creationTimestamp": record.created_at,
            "managedFields": [deep_copy(item) for item in managed_fields],
        }
    )
    return body


def strip_server_fields(body: Mapping[str, Any]) -> dict[str, Any]:
    result = deep_copy(body)
    result.pop("apiVersion", None)
    result.pop("kind", None)
    metadata = result.get("metadata")
    if metadata is None:
        result["metadata"] = {}
        metadata = result["metadata"]
    if not isinstance(metadata, dict):
        raise Invalid("metadata must be an object")
    for field_name in (
        "uid",
        "generation",
        "resourceVersion",
        "creationTimestamp",
        "managedFields",
        "storageVersion",
    ):
        metadata.pop(field_name, None)
    return result


def spec_hash(body: Mapping[str, Any]) -> str:
    return digest_json(body.get("spec", {}))


def iter_object_paths(value: Any) -> Iterator[str]:
    yield from flatten_fields(value).keys()
