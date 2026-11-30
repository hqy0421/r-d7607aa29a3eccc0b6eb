from __future__ import annotations

from pathlib import Path
import tempfile
import unittest

from typebridge.errors import Conflict, Gone
from typebridge.service import TypeBridgeService


class ServiceTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory()
        self.service = TypeBridgeService.open(Path(self.temp.name) / "db.sqlite")

    def tearDown(self) -> None:
        self.temp.cleanup()

    def body(self, name: str = "demo", size: int = 2) -> dict:
        return {
            "metadata": {"name": name, "labels": {"team": "platform"}},
            "spec": {"size": size, "image": "demo:v1", "public": True, "legacyFlag": "keep"},
            "status": {"ready": 1},
        }

    def test_create_v1_read_v2_and_restart(self) -> None:
        created = self.service.create("v1", "default", self.body(), field_manager="old-client")
        self.assertEqual(created.object["metadata"]["generation"], 1)
        new = self.service.get("v2", "default", "demo")
        self.assertEqual(new["spec"]["replicas"], 2)
        self.assertEqual(new["spec"]["container"]["image"], "demo:v1")
        restarted = TypeBridgeService.open(Path(self.temp.name) / "db.sqlite")
        old = restarted.get("v1", "default", "demo")
        self.assertEqual(old["spec"]["legacyFlag"], "keep")
        self.assertEqual(old["metadata"]["uid"], created.object["metadata"]["uid"])

    def test_replace_requires_current_resource_version(self) -> None:
        created = self.service.create("v1", "default", self.body())
        rv = int(created.object["metadata"]["resourceVersion"])
        changed = self.body(size=3)
        result = self.service.replace("v1", "default", "demo", changed, expected_resource_version=rv)
        self.assertEqual(result.object["metadata"]["generation"], 2)
        with self.assertRaises(Conflict):
            self.service.replace("v1", "default", "demo", changed, expected_resource_version=rv)

    def test_fault_rolls_back_resource_and_event_together(self) -> None:
        self.service.configure_fault("after_resource_before_event", 1, {"message": "stop"})
        with self.assertRaises(RuntimeError):
            self.service.create("v1", "default", self.body())
        listing = self.service.list("v1", namespace="default")
        self.assertEqual(listing["items"], [])
        page = self.service.watch.page(api_version="v1", after_resource_version=0, namespace="default", limit=10)
        self.assertEqual(page.events, ())

    def test_apply_conflict_and_force_transfer(self) -> None:
        self.service.apply("v1", "default", "demo", self.body(), field_manager="alpha")
        desired = self.body(size=7)
        with self.assertRaises(Conflict):
            self.service.apply("v1", "default", "demo", desired, field_manager="beta")
        forced = self.service.apply("v1", "default", "demo", desired, field_manager="beta", force=True)
        self.assertIn("alpha", forced.forced_from)
        self.assertEqual(forced.object["spec"]["size"], 7)

    def test_watch_is_snapshot_and_compaction_rejects_old_cursor(self) -> None:
        first = self.service.create("v1", "default", self.body(), field_manager="alpha")
        rv = int(first.object["metadata"]["resourceVersion"])
        self.service.apply("v1", "default", "demo", self.body(size=4), field_manager="beta", force=True)
        page = self.service.watch.page(api_version="v1", after_resource_version=0, namespace="default", limit=10)
        first_event = page.events[0]
        managers = [item["manager"] for item in first_event["object"]["metadata"]["managedFields"]]
        self.assertEqual(managers, ["alpha"])
        self.service.watch.compact(rv)
        with self.assertRaises(Gone):
            self.service.watch.page(api_version="v1", after_resource_version=0, namespace="default", limit=10)

    def test_delete_event_retains_tombstone(self) -> None:
        first = self.service.create("v1", "default", self.body(), field_manager="alpha")
        deleted = self.service.delete("v1", "default", "demo")
        page = self.service.watch.page(api_version="v2", after_resource_version=0, namespace="default", limit=10)
        self.assertEqual(page.events[-1]["type"], "DELETED")
        self.assertEqual(page.events[-1]["object"]["spec"]["container"]["image"], "demo:v1")


if __name__ == "__main__":
    unittest.main()
