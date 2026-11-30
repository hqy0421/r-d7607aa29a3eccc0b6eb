from __future__ import annotations

from pathlib import Path
import tempfile
import unittest

from typebridge.migrate import MigrationRunner
from typebridge.registry import default_registry_mapping
from typebridge.service import TypeBridgeService


class MigrationTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory()
        self.path = Path(self.temp.name) / "db.sqlite"
        self.service = TypeBridgeService.open(self.path)
        for index in range(3):
            self.service.create(
                "v1",
                "default",
                {
                    "metadata": {"name": f"item-{index}"},
                    "spec": {"size": index + 1, "image": f"example:{index}", "public": bool(index % 2)},
                },
                field_manager="seed",
            )
        self.service.publish_registry(default_registry_mapping(storage_version="v2", revision=2), source="test")
        self.runner = MigrationRunner(self.service, worker_id="test-worker")

    def tearDown(self) -> None:
        self.temp.cleanup()

    def test_migration_rewrites_storage_and_suppresses_semantic_watch(self) -> None:
        self.runner.create(run_id="run-1")
        batches = self.runner.run_to_completion("run-1", batch_size=2)
        self.assertEqual(batches[-1].state, "Completed")
        status = self.runner.status("run-1")
        migrated = [item for item in status["receipts"] if item["outcome"] == "Migrated"]
        self.assertEqual(len(migrated), 3)
        with self.service.database.read() as tx:
            records = tx.list_resources(limit=100)
        self.assertTrue(all(item.storage_version == "v2" for item in records))
        semantic_page = self.service.watch.page(
            api_version="v1", after_resource_version=3, namespace="default", limit=100
        )
        self.assertEqual(semantic_page.events, ())
        physical_page = self.service.watch.page(
            api_version="v1", after_resource_version=3, namespace="default", limit=100, include_physical=True
        )
        self.assertTrue(any(item["type"] == "MIGRATED" for item in physical_page.events))

    def test_quarantine_does_not_hide_failed_object(self) -> None:
        self.runner.create(run_id="run-bad")
        self.service.configure_fault(
            "migration_convert_object", 1, {"name": "item-1", "message": "poison object"}
        )
        self.runner.run_to_completion("run-bad", batch_size=10)
        status = self.runner.status("run-bad")
        quarantined = [item for item in status["receipts"] if item["outcome"] == "Quarantined"]
        self.assertEqual(len(quarantined), 1)
        self.assertEqual(quarantined[0]["name"], "item-1")
        with self.service.database.read() as tx:
            record = tx.require_resource(__import__("typebridge.model", fromlist=["ResourceKey"]).ResourceKey("default", "item-1"))
        self.assertEqual(record.storage_version, "v1")

    def test_restart_resumes_from_persisted_run(self) -> None:
        self.runner.create(run_id="run-restart")
        first = self.runner.run_batch("run-restart", batch_size=1)
        self.assertEqual(first.state, "Running")
        restarted = TypeBridgeService.open(self.path, storage_version="v1")
        runner = MigrationRunner(restarted, worker_id="test-worker")
        results = runner.run_to_completion("run-restart", batch_size=2)
        self.assertEqual(results[-1].state, "Completed")
        self.assertEqual(restarted.get("v1", "default", "item-2")["spec"]["size"], 3)


if __name__ == "__main__":
    unittest.main()
