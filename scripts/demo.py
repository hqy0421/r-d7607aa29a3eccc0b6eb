"""Run the principal product flows without starting an HTTP listener."""

from __future__ import annotations

import argparse
import json
from pathlib import Path
import tempfile

from typebridge.migrate import MigrationRunner
from typebridge.registry import default_registry_mapping
from typebridge.service import TypeBridgeService


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--database")
    parser.add_argument("--output")
    args = parser.parse_args()
    temporary = None
    if args.database is None:
        temporary = tempfile.TemporaryDirectory(prefix="typebridge-demo-")
        database = str(Path(temporary.name) / "typebridge.db")
    else:
        database = args.database
    service = TypeBridgeService.open(database, storage_version="v1")
    created = service.create(
        "v1",
        "default",
        {
            "metadata": {"name": "demo", "labels": {"app": "demo"}},
            "spec": {"size": 2, "image": "demo:v1", "public": True, "legacyColor": "blue"},
        },
        field_manager="old-client",
    )
    read_v2 = service.get("v2", "default", "demo")
    applied = service.apply(
        "v2",
        "default",
        "demo",
        {
            "metadata": {"name": "demo"},
            "spec": {
                "replicas": 3,
                "container": {"image": "demo:v2"},
                "network": {"exposure": "Public"},
                "strategy": {"type": "BlueGreen"},
            },
        },
        field_manager="new-client",
        force=True,
    )
    watch_before = service.watch.page(
        api_version="v1", after_resource_version=0, namespace="default", limit=100
    ).as_dict()
    service.publish_registry(default_registry_mapping(storage_version="v2", revision=2), source="demo")
    runner = MigrationRunner(service, worker_id="demo-worker")
    run = runner.create(run_id="demo-migration")
    batches = [item.as_dict() for item in runner.run_to_completion("demo-migration", batch_size=2)]
    read_v1_after = service.get("v1", "default", "demo")
    watch_after = service.watch.page(
        api_version="v2", after_resource_version=0, namespace="default", limit=100, include_physical=True
    ).as_dict()
    output = {
        "database": database,
        "created": created.as_dict(),
        "readV2": read_v2,
        "appliedV2": applied.as_dict(),
        "watchBeforeMigration": watch_before,
        "migration": {"run": run, "batches": batches, "status": runner.status("demo-migration")},
        "readV1AfterMigration": read_v1_after,
        "watchAfterMigration": watch_after,
        "health": service.health(),
    }
    text = json.dumps(output, ensure_ascii=False, sort_keys=True, indent=2)
    if args.output:
        Path(args.output).write_text(text + "\n", encoding="utf-8")
    else:
        print(text)
    if temporary is not None:
        temporary.cleanup()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
