"""Small dependency-free HTTP adapter for the TypeBridge service."""

from __future__ import annotations

from dataclasses import dataclass
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import logging
import re
from typing import Any, Mapping
from urllib.parse import parse_qs, urlsplit

from ..errors import Internal, Invalid, TypeBridgeError
from ..migrate import MigrationRunner
from ..service import TypeBridgeService


LOG = logging.getLogger("typebridge.http")
RESOURCE_RE = re.compile(
    r"^/apis/typebridge\.io/(?P<version>v[^/]+)/namespaces/(?P<namespace>[^/]+)/widgets(?:/(?P<name>[^/]+))?$"
)
WATCH_RE = re.compile(r"^/apis/typebridge\.io/(?P<version>v[^/]+)/watch/widgets$")
MIGRATION_RE = re.compile(r"^/admin/migrations(?:/(?P<run_id>[^/]+)(?:/(?P<action>run|pause|resume))?)?$")


@dataclass(slots=True, frozen=True)
class Request:
    method: str
    path: str
    query: Mapping[str, list[str]]
    body: Any
    headers: Mapping[str, str]

    def one(self, name: str, default: str | None = None) -> str | None:
        values = self.query.get(name)
        return default if not values else values[-1]

    def boolean(self, name: str, default: bool = False) -> bool:
        raw = self.one(name)
        if raw is None:
            return default
        if raw.lower() in {"1", "true", "yes"}:
            return True
        if raw.lower() in {"0", "false", "no"}:
            return False
        raise Invalid("query parameter must be boolean", parameter=name, value=raw)

    def integer(self, name: str, default: int, *, minimum: int = 0, maximum: int = 1_000_000) -> int:
        raw = self.one(name)
        try:
            value = default if raw is None else int(raw)
        except ValueError as exc:
            raise Invalid("query parameter must be an integer", parameter=name, value=raw) from exc
        if value < minimum or value > maximum:
            raise Invalid("query parameter is outside allowed range", parameter=name, value=value)
        return value


class Router:
    def __init__(self, service: TypeBridgeService) -> None:
        self.service = service
        self.migrations = MigrationRunner(service)

    def dispatch(self, request: Request) -> tuple[int, Any, Mapping[str, str]]:
        if request.path == "/healthz" and request.method == "GET":
            return 200, self.service.health(), {}
        if request.path == "/admin/diagnostics" and request.method == "GET":
            return 200, self.service.diagnose().as_dict(), {}
        if request.path == "/admin/repairs":
            if request.method == "GET":
                return 200, self.service.quarantine_list(), {}
            if request.method == "POST":
                body = self._object_body(request, allow_empty=True)
                dry_run = bool(body.get("dryRun", True))
                return 200, self.service.repair(dry_run=dry_run), {}
        if request.path == "/admin/quarantine" and request.method == "GET":
            return 200, self.service.quarantine_list(), {}
        if request.path == "/admin/registry":
            if request.method == "GET":
                return 200, self.service.registry.current().describe(), {}
            if request.method == "PUT":
                return 200, self.service.publish_registry(self._object_body(request), source="http"), {}
        if request.path == "/admin/watch/compact" and request.method == "POST":
            through = request.integer("throughResourceVersion", 0)
            return 200, self.service.watch.compact(through), {}
        if request.path == "/admin/faults" and request.method == "POST":
            body = self._object_body(request)
            name = body.get("name")
            remaining = body.get("remaining", 1)
            if not isinstance(name, str) or not isinstance(remaining, int):
                raise Invalid("fault requires string name and integer remaining")
            payload = body.get("payload", {})
            if not isinstance(payload, Mapping):
                raise Invalid("fault payload must be an object")
            self.service.configure_fault(name, remaining, payload)
            return 200, {"name": name, "remaining": remaining}, {}

        migration_match = MIGRATION_RE.match(request.path)
        if migration_match:
            return self._migration(request, migration_match.groupdict())

        watch_match = WATCH_RE.match(request.path)
        if watch_match and request.method == "GET":
            version = watch_match.group("version")
            page = self.service.watch.page(
                api_version=version,
                after_resource_version=request.integer("resourceVersion", 0),
                namespace=request.one("namespace"),
                limit=request.integer("limit", 100, minimum=1, maximum=1000),
                include_physical=request.boolean("includePhysical", False),
            )
            return 200, page.as_dict(), {}

        resource_match = RESOURCE_RE.match(request.path)
        if resource_match:
            return self._resource(request, resource_match.groupdict())
        raise TypeBridgeError("NotFound", "route does not exist", 404, {"path": request.path})

    def _resource(self, request: Request, route: Mapping[str, str | None]) -> tuple[int, Any, Mapping[str, str]]:
        version = str(route["version"])
        namespace = str(route["namespace"])
        name = route.get("name")
        if request.method == "GET" and name:
            return 200, self.service.get(version, namespace, str(name)), {}
        if request.method == "GET" and not name:
            return 200, self.service.list(
                version,
                namespace=namespace,
                limit=request.integer("limit", 100, minimum=1, maximum=1000),
                continue_resource_version=request.integer("continueResourceVersion", 0),
            ), {}
        if request.method == "POST" and not name:
            result = self.service.create(
                version,
                namespace,
                self._object_body(request),
                field_manager=request.one("fieldManager"),
            )
            return 201, result.as_dict(), {"X-TypeBridge-Event": result.event_type}
        if request.method == "PUT" and name:
            body = self._object_body(request)
            expected = self._resource_version_precondition(request, body)
            result = self.service.replace(
                version,
                namespace,
                str(name),
                body,
                expected_resource_version=expected,
                field_manager=request.one("fieldManager"),
            )
            return 200, result.as_dict(), {"X-TypeBridge-Event": result.event_type}
        if request.method == "PATCH" and name:
            manager = request.one("fieldManager")
            if manager is None:
                raise Invalid("fieldManager is required for apply")
            result = self.service.apply(
                version,
                namespace,
                str(name),
                self._object_body(request),
                field_manager=manager,
                force=request.boolean("force", False),
            )
            return 200, result.as_dict(), {"X-TypeBridge-Event": result.event_type}
        if request.method == "DELETE" and name:
            raw = request.one("resourceVersion")
            expected = None if raw is None else int(raw)
            return 200, self.service.delete(
                version,
                namespace,
                str(name),
                expected_resource_version=expected,
            ), {}
        raise TypeBridgeError("MethodNotAllowed", "method is not allowed for route", 405)

    def _migration(self, request: Request, route: Mapping[str, str | None]) -> tuple[int, Any, Mapping[str, str]]:
        run_id = route.get("run_id")
        action = route.get("action")
        if request.method == "POST" and run_id is None:
            body = self._object_body(request, allow_empty=True)
            result = self.migrations.create(run_id=body.get("runId"), target_version=body.get("targetVersion"))
            return 201, result, {}
        if request.method == "GET" and run_id and action is None:
            return 200, self.migrations.status(run_id), {}
        if request.method == "POST" and run_id and action == "run":
            body = self._object_body(request, allow_empty=True)
            result = self.migrations.run_batch(
                run_id,
                batch_size=int(body.get("batchSize", 100)),
                quarantine_failures=bool(body.get("quarantineFailures", True)),
            )
            return 200, result.as_dict(), {}
        if request.method == "POST" and run_id and action == "pause":
            return 200, self.migrations.pause(run_id), {}
        if request.method == "POST" and run_id and action == "resume":
            return 200, self.migrations.resume(run_id), {}
        raise TypeBridgeError("MethodNotAllowed", "method is not allowed for migration route", 405)

    @staticmethod
    def _object_body(request: Request, allow_empty: bool = False) -> dict[str, Any]:
        if request.body is None and allow_empty:
            return {}
        if not isinstance(request.body, dict):
            raise Invalid("request body must be a JSON object")
        return request.body

    @staticmethod
    def _resource_version_precondition(request: Request, body: Mapping[str, Any]) -> int:
        header = request.headers.get("if-match")
        if header:
            header = header.strip('"')
            try:
                return int(header)
            except ValueError as exc:
                raise Invalid("If-Match must contain a resourceVersion") from exc
        metadata = body.get("metadata")
        if not isinstance(metadata, Mapping) or "resourceVersion" not in metadata:
            raise Invalid("replace requires metadata.resourceVersion or If-Match")
        try:
            return int(str(metadata["resourceVersion"]))
        except ValueError as exc:
            raise Invalid("metadata.resourceVersion must be an integer") from exc


class Handler(BaseHTTPRequestHandler):
    server_version = "TypeBridge/0.1"
    protocol_version = "HTTP/1.1"

    @property
    def router(self) -> Router:
        return self.server.router  # type: ignore[attr-defined]

    def do_GET(self) -> None:
        self._handle()

    def do_POST(self) -> None:
        self._handle()

    def do_PUT(self) -> None:
        self._handle()

    def do_PATCH(self) -> None:
        self._handle()

    def do_DELETE(self) -> None:
        self._handle()

    def _handle(self) -> None:
        try:
            request = self._request()
            status, body, headers = self.router.dispatch(request)
        except TypeBridgeError as exc:
            status, body, headers = exc.status, exc.as_dict(), {}
        except json.JSONDecodeError as exc:
            error = Invalid("request body is not valid JSON", line=exc.lineno, column=exc.colno)
            status, body, headers = error.status, error.as_dict(), {}
        except Exception as exc:
            LOG.exception("unhandled request error")
            error = Internal("internal server error", errorType=type(exc).__name__)
            status, body, headers = error.status, error.as_dict(), {}
        self._respond(status, body, headers)

    def _request(self) -> Request:
        target = urlsplit(self.path)
        content_length = int(self.headers.get("Content-Length", "0"))
        if content_length > 4 * 1024 * 1024:
            raise TypeBridgeError("RequestEntityTooLarge", "request body exceeds 4 MiB", 413)
        raw = self.rfile.read(content_length) if content_length else b""
        body = None if not raw else json.loads(raw.decode("utf-8"))
        return Request(
            method=self.command,
            path=target.path,
            query=parse_qs(target.query, keep_blank_values=True),
            body=body,
            headers={key.lower(): value for key, value in self.headers.items()},
        )

    def _respond(self, status: int, body: Any, headers: Mapping[str, str]) -> None:
        payload = json.dumps(body, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(payload)))
        self.send_header("Cache-Control", "no-store")
        for key, value in headers.items():
            self.send_header(key, value)
        self.end_headers()
        self.wfile.write(payload)

    def log_message(self, format: str, *args: Any) -> None:
        LOG.info("%s - %s", self.address_string(), format % args)


class TypeBridgeHTTPServer(ThreadingHTTPServer):
    daemon_threads = True

    def __init__(self, address: tuple[str, int], service: TypeBridgeService) -> None:
        self.router = Router(service)
        super().__init__(address, Handler)


def serve(service: TypeBridgeService, host: str = "127.0.0.1", port: int = 8080) -> None:
    server = TypeBridgeHTTPServer((host, port), service)
    LOG.info("TypeBridge listening on http://%s:%s", host, port)
    try:
        server.serve_forever()
    finally:
        server.server_close()
