# TypeBridge

TypeBridge is a runnable Kubernetes-style resource API for studying a hard control-plane boundary: one logical resource remains available while clients, stored objects, watch consumers, and field managers use different API versions. It stores resources, ownership, watch events, registry snapshots, and migration progress in SQLite. The implementation uses only the Python standard library, so the same source runs in the supplied Docker image without downloading dependencies.

## What is authoritative

- Every resource has a stable UID, a semantic generation, a globally monotonic `resourceVersion`, a physical `storageVersion`, and the registry revision that interpreted its bytes.
- The immutable registry snapshot selects one storage version and a deterministic conversion path. Equal-cost graph ambiguity is rejected.
- Unknown fields travel in a version-tagged sidecar. A v1 update does not erase v2-only state, and conversion receipts expose the exact input/output hashes and path.
- Field ownership is decided on canonical paths. External paths such as v1 `/spec/size` and v2 `/spec/replicas` therefore conflict as the same field.
- A resource mutation, owner-set replacement, and persistent watch event share one SQLite transaction. A configured failure after the resource write rolls the entire operation back.
- A watch event stores the object and owner snapshot at commit time. Later ownership transfers do not rewrite history.
- Storage migration pins a registry revision, uses resource-version compare-and-swap, atomically writes representation and ownership, persists per-object receipts, and resumes from a durable run.

## Quick start

From this directory:

```bash
python -m unittest discover -s tests -v
python -m scripts.demo --database ./var/demo.db --output ./var/demo.json
python -m typebridge serve --database ./var/typebridge.db --registry ./config/registry-v1-storage.json
```

The server listens on `127.0.0.1:8080` by default. With Docker:

```bash
docker build -t typebridge:local .
docker run --rm -p 8080:8080 -v "$PWD/var:/data" typebridge:local
```

## HTTP API

Resource routes use `/apis/typebridge.io/{version}/namespaces/{namespace}/widgets`.

- `POST .../widgets?fieldManager=alice` creates an object.
- `GET .../widgets/{name}` reads through the requested version.
- `PUT .../widgets/{name}` replaces an object and requires `metadata.resourceVersion` or `If-Match`.
- `PATCH .../widgets/{name}?fieldManager=bob&force=true` performs server-side apply.
- `DELETE .../widgets/{name}?resourceVersion=7` deletes with an optional precondition.
- `GET /apis/typebridge.io/v1/watch/widgets?namespace=default&resourceVersion=0` resumes the persistent watch.
- `GET /admin/registry` describes the active immutable snapshot; `PUT` publishes a higher revision.
- `POST /admin/migrations`, then `POST /admin/migrations/{run}/run`, drives a restartable batch.
- `POST /admin/watch/compact?throughResourceVersion=10` advances the watch compaction boundary.
- `GET /admin/diagnostics` lists stored objects that cannot be served today, with a cause; `POST /admin/repairs` (dry run by default) recodes or isolates them.
- `GET /admin/quarantine` shows isolated objects and repair receipts.
- `POST /admin/faults` enables a deterministic fault; this endpoint is intended for local verification.

Example create body:

```json
{
  "apiVersion": "typebridge.io/v1",
  "kind": "Widget",
  "metadata": {"name": "web", "labels": {"tier": "frontend"}},
  "spec": {"size": 3, "image": "example/web:1", "public": true}
}
```

The corresponding v2 read exposes `spec.replicas`, `spec.container.image`, and `spec.network.exposure`. Fields that only one version understands are preserved rather than silently dropped.

## Storage-version rollout

Start with `config/registry-v1-storage.json`, create or seed resources, then publish `config/registry-v2-storage.json`. A migration run freezes revision 2 and rewrites each eligible object. Successful physical rewrites emit `MIGRATED` events that normal watchers omit; `includePhysical=true` exposes them for operators. If a client changes an object after batch selection, the compare-and-swap receipt records `Conflict` and a later scan reconsiders the newer resource version. Conversion failures can be quarantined without being mistaken for migrated objects.

The sample loader creates real v1 stock with unknown fields and ownership:

```bash
python -m typebridge seed --database ./var/typebridge.db --sample ./samples/legacy-v1.json
```

## Restart, reachability, and unreachable stock

A restart is not a publish. On startup the service reconstructs the immutable
registry history it finds in SQLite and adopts it, so reopening with a later
registry file (or one already persisted on a previous boot) never fails with
"registry revision must increase" and a stale file never rolls the active
revision back. Fingerprints and persisted snapshots use one canonical form, so
a database written by an older build is reconciled by semantics rather than
rejected on serialization differences.

`/healthz` reports the *current* registry plus an object scan: `status` is
`degraded`, with an `objects.unreachable` count, whenever a stored object cannot
be served, even though the active graph still validates. Stored bytes are
always decoded with the revision that **recorded** them, never with the current
version label, so a newer schema cannot silently reinterpret an older storage
format.

`GET /admin/diagnostics` (or `python -m typebridge diagnose`) classifies each
unreachable UID by cause and never writes:

| Cause | Meaning |
| --- | --- |
| `lost_revision` | the revision that recorded the bytes is not loaded |
| `stale_storage_version` | the recorded `storageVersion` disagrees with its revision or its bytes |
| `missing_edge` | the current graph has no path from the stored version to a served version |

`POST /admin/repairs` (or `python -m typebridge repair`, dry run unless `--apply`)
re-encodes objects whose bytes decode under the recorded revision into the active
storage version, restoring reads; objects whose real format cannot be proven
(lost revision, severed graph) are moved into explicit quarantine, where they
leave ordinary listing but remain visible through diagnostics and quarantine
routes. Each action records a repair receipt. Diagnosis output is deterministic
and identical across restarts.

## Deterministic fault entry points

Faults live in the same database so a separate process can arm them. The native tests cover these entry points:

| Fault name | Boundary |
| --- | --- |
| `after_resource_before_event` | after a resource/owner write but before watch insertion; the enclosing transaction must roll back |
| `migration_convert_object` | before one selected object's conversion; optional payload `name` targets an object |
| `after_migration_object_before_receipt` | after the migration update but before event and receipt; the object update must roll back |

Example body for `POST /admin/faults`:

```json
{"name":"migration_convert_object","remaining":1,"payload":{"name":"legacy-web","message":"poison fixture"}}
```

## Layout

- `typebridge/registry`: immutable version definitions, graph validation, and snapshot publication.
- `typebridge/conversion`: canonical hub conversion, unknown-field sidecars, receipts, and path translation.
- `typebridge/storage`: SQLite schema and explicit transaction operations.
- `typebridge/ownership`: canonical field ownership, conflict reporting, and force transfer.
- `typebridge/watch`: historical event projection and compaction behavior.
- `typebridge/migrate`: leases, checkpoints, compare-and-swap, quarantine, and receipts.
- `typebridge/api`: dependency-free HTTP adapter.
- `tests`: native unit/integration coverage for restart, migration, watch, ownership, and failures.

## Deliberate scope

TypeBridge is a local control-plane product, not a Kubernetes API server replacement. It does not implement authentication, admission webhooks, OpenAPI discovery, protobuf transport, or HA SQLite replication. The storage and concurrency contracts above are real and testable; those omitted concerns are not simulated by fixed responses.
