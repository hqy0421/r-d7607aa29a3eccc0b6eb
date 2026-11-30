"""Stable error vocabulary shared by HTTP, migration, and tests."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Mapping


@dataclass(slots=True)
class TypeBridgeError(Exception):
    code: str
    message: str
    status: int = 400
    details: Mapping[str, Any] | None = None

    def __str__(self) -> str:
        return self.message

    def as_dict(self) -> dict[str, Any]:
        body: dict[str, Any] = {
            "apiVersion": "typebridge.io/v1",
            "kind": "Status",
            "status": "Failure",
            "reason": self.code,
            "message": self.message,
            "code": self.status,
        }
        if self.details:
            body["details"] = dict(self.details)
        return body


class NotFound(TypeBridgeError):
    def __init__(self, message: str, **details: Any) -> None:
        super().__init__("NotFound", message, 404, details)


class Conflict(TypeBridgeError):
    def __init__(self, message: str, **details: Any) -> None:
        super().__init__("Conflict", message, 409, details)


class Invalid(TypeBridgeError):
    def __init__(self, message: str, **details: Any) -> None:
        super().__init__("Invalid", message, 422, details)


class Gone(TypeBridgeError):
    def __init__(self, message: str, **details: Any) -> None:
        super().__init__("Gone", message, 410, details)


class Unavailable(TypeBridgeError):
    def __init__(self, message: str, **details: Any) -> None:
        super().__init__("Unavailable", message, 503, details)


class Unreachable(TypeBridgeError):
    """Stored bytes cannot be served through the active registry yet.

    This is deliberately distinct from ``NotFound``: the object exists, but its
    recorded storage format cannot be resolved without repair or the lost
    registry revision.  Operators should run diagnostics and repair.
    """

    def __init__(self, message: str, **details: Any) -> None:
        super().__init__("Unreachable", message, 409, details)


class Quarantined(TypeBridgeError):
    """An object was explicitly isolated because conversion is not safe."""

    def __init__(self, message: str, **details: Any) -> None:
        super().__init__("Quarantined", message, 409, details)


class Internal(TypeBridgeError):
    def __init__(self, message: str, **details: Any) -> None:
        super().__init__("Internal", message, 500, details)
