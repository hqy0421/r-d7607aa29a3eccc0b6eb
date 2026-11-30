"""Command line entry points for operators and repeatable demonstrations."""

from __future__ import annotations

import argparse
import json
import logging
from pathlib import Path
import sys
from typing import Any, Sequence

from .api import serve
from .errors import TypeBridgeError
from .migrate import MigrationRunner
from .service import TypeBridgeService


def parser() -> argparse.ArgumentParser:
    root = argparse.ArgumentParser(prog="typebridge")
    root.add_argument("--log-level", default="INFO")
    commands = root.add_subparsers(dest="command", required=True)

    serve_command = commands.add_parser("serve", help="run the HTTP JSON API")
    _database_options(serve_command)
    serve_command.add_argument("--host", default="127.0.0.1")
    serve_command.add_argument("--port", type=int, default=8080)

    migrate = commands.add_parser("migrate", help="manage storage-version migration")
    _database_options(migrate)
    migrate_commands = migrate.add_subparsers(dest="migration_command", required=True)
    create = migrate_commands.add_parser("create")
    create.add_argument("--run-id")
    create.add_argument("--target-version")
    run = migrate_commands.add_parser("run")
    run.add_argument("run_id")
    run.add_argument("--batch-size", type=int, default=100)
    run.add_argument("--once", action="store_true")
    run.add_argument("--fail-fast", action="store_true")
    status = migrate_commands.add_parser("status")
    status.add_argument("run_id")
    pause = migrate_commands.add_parser("pause")
    pause.add_argument("run_id")
    resume = migrate_commands.add_parser("resume")
    resume.add_argument("run_id")

    seed = commands.add_parser("seed", help="load the deterministic legacy sample")
    _database_options(seed)
    seed.add_argument("--sample", default=str(Path(__file__).resolve().parents[1] / "samples" / "legacy-v1.json"))

    diagnose = commands.add_parser("diagnose", help="classify stored objects unreachable today")
    _database_options(diagnose)

    repair = commands.add_parser("repair", help="recode or quarantine unreachable objects")
    _database_options(repair)
    repair.add_argument("--apply", action="store_true", help="write repairs; default is a dry run")
    return root


def _database_options(command: argparse.ArgumentParser) -> None:
    command.add_argument("--database", default="./var/typebridge.db")
    command.add_argument("--registry")
    command.add_argument("--storage-version", default="v1")


def _service(args: argparse.Namespace) -> TypeBridgeService:
    return TypeBridgeService.open(
        args.database,
        registry_path=args.registry,
        storage_version=args.storage_version,
    )


def main(argv: Sequence[str] | None = None) -> int:
    args = parser().parse_args(argv)
    logging.basicConfig(
        level=getattr(logging, str(args.log_level).upper(), logging.INFO),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    try:
        if args.command == "serve":
            serve(_service(args), args.host, args.port)
            return 0
        if args.command == "migrate":
            runner = MigrationRunner(_service(args))
            if args.migration_command == "create":
                output = runner.create(run_id=args.run_id, target_version=args.target_version)
            elif args.migration_command == "run":
                if args.once:
                    output = runner.run_batch(
                        args.run_id,
                        batch_size=args.batch_size,
                        quarantine_failures=not args.fail_fast,
                    ).as_dict()
                else:
                    output = [
                        item.as_dict()
                        for item in runner.run_to_completion(
                            args.run_id,
                            batch_size=args.batch_size,
                            quarantine_failures=not args.fail_fast,
                        )
                    ]
            elif args.migration_command == "status":
                output = runner.status(args.run_id)
            elif args.migration_command == "pause":
                output = runner.pause(args.run_id)
            else:
                output = runner.resume(args.run_id)
            _print(output)
            return 0
        if args.command == "seed":
            output = seed(_service(args), Path(args.sample))
            _print(output)
            return 0
        if args.command == "diagnose":
            output = _service(args).diagnose().as_dict()
            _print(output)
            return 0
        if args.command == "repair":
            output = _service(args).repair(dry_run=not args.apply)
            _print(output)
            return 0
    except TypeBridgeError as exc:
        _print(exc.as_dict(), stream=sys.stderr)
        return 2
    return 1


def seed(service: TypeBridgeService, path: Path) -> dict[str, Any]:
    raw = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(raw, list):
        raise ValueError("sample must contain a JSON array")
    created: list[dict[str, Any]] = []
    for item in raw:
        namespace = str(item.get("metadata", {}).get("namespace", "default"))
        result = service.create("v1", namespace, item, field_manager="legacy-importer")
        created.append(result.as_dict())
    return {"created": len(created), "items": created}


def _print(value: Any, *, stream: Any = sys.stdout) -> None:
    json.dump(value, stream, ensure_ascii=False, sort_keys=True, indent=2, default=str)
    stream.write("\n")


def serve_main() -> int:
    return main(["serve", *sys.argv[1:]])


def migrate_main() -> int:
    return main(["migrate", *sys.argv[1:]])


if __name__ == "__main__":
    raise SystemExit(main())
