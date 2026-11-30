"""Diagnosis and repair of stored objects unreachable through the active graph.

These tests pin the contract this command exists for: after a restart some
stored objects may no longer be convertible even though ``/healthz`` reports the
current registry as healthy. Diagnosis must name the cause (lost revision,
stale storage-version label, deleted edge) and list the affected UIDs without
mutating data; repair must make safe objects readable again and isolate the
rest explicitly.
"""

from __future__ import annotations

import json
from pathlib import Path
import sqlite3
import tempfile
import unittest

from typebridge.errors import Quarantined, Unreachable
from typebridge.migrate import MigrationRunner
from typebridge.registry import default_registry_mapping
from typebridge.service import TypeBridgeService


CONFIG = Path(__file__).resolve().parents[1] / "config"


def v2_registry() -> dict:
    return json.loads((CONFIG / "registry-v2-storage.json").read_text(encoding="utf-8"))


def body(name: str, size: int = 2) -> dict:
    return {
        "metadata": {"name": name, "labels": {"team": "platform"}},
        "spec": {"size": size, "image": f"example/{name}:1", "public": True, "legacyFlag": "keep"},
        "status": {"ready": 1},
    }


class DiagnosisTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory()
        self.path = Path(self.temp.name) / "db.sqlite"

    def tearDown(self) -> None:
        self.temp.cleanup()

    def _sql(self, statement: str, parameters: tuple = ()) -> None:
        connection = sqlite3.connect(str(self.path))
        try:
            connection.execute(statement, parameters)
            connection.commit()
        finally:
            connection.close()

    def _service(self, **kwargs) -> TypeBridgeService:
        return TypeBridgeService.open(self.path, **kwargs)

    def test_health_is_degraded_when_a_stored_object_is_unreachable(self) -> None:
        service = self._service()
        service.create("v1", "default", body("a"), field_manager="seed")
        self._sql("UPDATE resources SET storage_version='v9' WHERE name='a'")

        restarted = self._service()
        health = restarted.health()
        # The registry graph is fine, but the stored object is not: health must
        # not keep claiming "ok" purely because the current registry parses.
        self.assertEqual(health["status"], "degraded")
        self.assertEqual(health["objects"]["unreachable"], 1)

    def test_diagnose_classifies_stale_storage_version_and_lists_uid(self) -> None:
        service = self._service()
        created = service.create("v1", "default", body("a"), field_manager="seed")
        uid = created.object["metadata"]["uid"]
        self._sql("UPDATE resources SET storage_version='v9' WHERE name='a'")

        report = self._service().diagnose().as_dict()
        self.assertEqual(report["byCause"], {"stale_storage_version": 1})
        self.assertEqual(report["items"][0]["uid"], uid)
        self.assertEqual(report["items"][0]["storageVersion"], "v9")
        self.assertTrue(report["items"][0]["repairable"])

    def test_diagnose_reports_lost_revision(self) -> None:
        service = self._service()
        service.create("v1", "default", body("a"), field_manager="seed")
        self._sql("UPDATE resources SET registry_revision=99 WHERE name='a'")

        report = self._service().diagnose().as_dict()
        self.assertEqual(report["byCause"], {"lost_revision": 1})
        self.assertFalse(report["items"][0]["repairable"])

    def test_diagnose_reports_missing_edge_when_version_dropped(self) -> None:
        service = self._service()
        service.create("v1", "default", body("a"), field_manager="seed")
        service.publish_registry(v2_registry(), source="test")
        runner = MigrationRunner(service, worker_id="w")
        runner.create(run_id="run")
        runner.run_to_completion("run")
        # A later revision keeps only v1 and a renamed v3 that shares v2's schema.
        dropped = {
            "revision": 3,
            "versions": {
                "v1": {**json.loads((CONFIG / "registry-v1-storage.json").read_text())["versions"]["v1"], "storage": False},
                "v3": {**json.loads((CONFIG / "registry-v1-storage.json").read_text())["versions"]["v2"], "storage": True},
            },
            "edges": [{"from": "v1", "to": "v3", "cost": 1}, {"from": "v3", "to": "v1", "cost": 1}],
        }
        service.publish_registry(dropped, source="test")

        restarted = self._service()
        report = restarted.diagnose().as_dict()
        self.assertEqual(report["byCause"], {"missing_edge": 1})
        with self.assertRaises(Unreachable):
            restarted.get("v1", "default", "a")

    def test_diagnosis_is_stable_across_restarts(self) -> None:
        service = self._service()
        service.create("v1", "default", body("a"), field_manager="seed")
        service.create("v1", "default", body("b"), field_manager="seed")
        self._sql("UPDATE resources SET storage_version='v9' WHERE name='a'")
        self._sql("UPDATE resources SET registry_revision=42 WHERE name='b'")

        first = self._service().diagnose().as_dict()
        second = self._service().diagnose().as_dict()
        third = self._service().diagnose().as_dict()
        self.assertEqual(first, second)
        self.assertEqual(second, third)
        self.assertEqual(first["byCause"], {"stale_storage_version": 1, "lost_revision": 1})

    def test_diagnose_never_mutates_data(self) -> None:
        service = self._service()
        created = service.create("v1", "default", body("a"), field_manager="seed")
        self._sql("UPDATE resources SET storage_version='v9' WHERE name='a'")
        target = self._service()
        before = self._dump_resources()
        target.diagnose()
        self.assertEqual(before, self._dump_resources())

    def _dump_resources(self) -> list[tuple]:
        connection = sqlite3.connect(str(self.path))
        try:
            return list(connection.execute(
                "SELECT uid,resource_version,storage_version,registry_revision,object_json FROM resources ORDER BY name"
            ))
        finally:
            connection.close()

    def test_repair_recodes_stale_label_and_restores_reads(self) -> None:
        service = self._service()
        created = service.create("v1", "default", body("a", size=5), field_manager="seed")
        uid = created.object["metadata"]["uid"]
        self._sql("UPDATE resources SET storage_version='v9' WHERE name='a'")

        restarted = self._service()
        dry = restarted.repair(dry_run=True)
        self.assertTrue(dry["dryRun"])
        self.assertEqual(dry["planned"][0]["action"], "recode")
        # A dry run writes nothing: the object is still unreachable.
        with self.assertRaises(Unreachable):
            restarted.get("v1", "default", "a")

        applied = restarted.repair(dry_run=False)
        self.assertEqual(applied["applied"][0]["result"], "recoded")
        self.assertEqual(restarted.get("v1", "default", "a")["spec"]["size"], 5)
        self.assertEqual(restarted.diagnose().as_dict()["unreachable"], 0)
        receipts = restarted.quarantine_list()["repairs"]
        self.assertEqual(receipts[0]["uid"], uid)
        self.assertEqual(receipts[0]["action"], "recode")

    def test_repair_quarantines_lost_revision_and_hides_from_listing(self) -> None:
        service = self._service()
        created = service.create("v1", "default", body("a"), field_manager="seed")
        uid = created.object["metadata"]["uid"]
        service.create("v1", "default", body("b"), field_manager="seed")
        self._sql("UPDATE resources SET registry_revision=99 WHERE name='a'")

        restarted = self._service()
        applied = restarted.repair(dry_run=False)
        self.assertEqual(applied["applied"][0]["result"], "quarantined")

        listing = restarted.list("v1", namespace="default")["items"]
        self.assertEqual([item["metadata"]["name"] for item in listing], ["b"])
        with self.assertRaises(Quarantined):
            restarted.get("v1", "default", "a")
        # Diagnosis keeps explaining the isolated object, flagged as quarantined.
        report = restarted.diagnose().as_dict()
        flagged = [item for item in report["items"] if item["uid"] == uid]
        self.assertEqual(len(flagged), 1)
        self.assertTrue(flagged[0]["quarantined"])
        # It no longer counts as needing repair.
        self.assertEqual(report["unreachable"], 0)

    def test_repair_rehomes_dropped_version_losslessly(self) -> None:
        service = self._service()
        service.create("v1", "default", body("a", size=4), field_manager="seed")
        service.publish_registry(v2_registry(), source="test")
        runner = MigrationRunner(service, worker_id="w")
        runner.create(run_id="run")
        runner.run_to_completion("run")
        dropped = {
            "revision": 3,
            "versions": {
                "v1": {**json.loads((CONFIG / "registry-v1-storage.json").read_text())["versions"]["v1"], "storage": False},
                "v3": {**json.loads((CONFIG / "registry-v1-storage.json").read_text())["versions"]["v2"], "storage": True},
            },
            "edges": [{"from": "v1", "to": "v3", "cost": 1}, {"from": "v3", "to": "v1", "cost": 1}],
        }
        service.publish_registry(dropped, source="test")

        restarted = self._service()
        applied = restarted.repair(dry_run=False)
        self.assertEqual(applied["applied"][0]["result"], "recoded")
        self.assertEqual(restarted.get("v1", "default", "a")["spec"]["size"], 4)
        self.assertEqual(restarted.get("v3", "default", "a")["spec"]["replicas"], 4)

    def test_repair_releases_object_once_its_revision_is_restored(self) -> None:
        service = self._service()
        created = service.create("v1", "default", body("a"), field_manager="seed")
        uid = created.object["metadata"]["uid"]
        self._sql("UPDATE resources SET registry_revision=99 WHERE name='a'")

        restarted = self._service()
        restarted.repair(dry_run=False)  # quarantines: revision 99 is lost
        with self.assertRaises(Quarantined):
            restarted.get("v1", "default", "a")

        # Operator restores the missing revision into history, then the next
        # repair releases the object instead of leaving it isolated forever.
        self._sql("UPDATE resources SET registry_revision=1 WHERE name='a'")
        released = restarted.repair(dry_run=False)
        self.assertEqual(released["applied"][0]["result"], "released")
        self.assertEqual(restarted.get("v1", "default", "a")["metadata"]["uid"], uid)

    def test_repair_is_idempotent(self) -> None:
        service = self._service()
        service.create("v1", "default", body("a"), field_manager="seed")
        self._sql("UPDATE resources SET storage_version='v9' WHERE name='a'")
        restarted = self._service()
        restarted.repair(dry_run=False)
        second = restarted.repair(dry_run=False)
        self.assertEqual(second["applied"], [])

    def test_list_reports_omitted_objects_instead_of_hiding_them(self) -> None:
        service = self._service()
        service.create("v1", "default", body("a"), field_manager="seed")
        service.create("v1", "default", body("b"), field_manager="seed")
        self._sql("UPDATE resources SET storage_version='v9' WHERE name='a'")
        listing = self._service().list("v1", namespace="default")
        self.assertEqual([item["metadata"]["name"] for item in listing["items"]], ["b"])
        self.assertEqual(listing["metadata"]["omittedObjects"], 1)

    def test_watch_isolates_event_with_lost_revision(self) -> None:
        service = self._service()
        service.create("v1", "default", body("a"), field_manager="seed")
        self._sql("UPDATE events SET registry_revision=99")
        page = self._service().watch.page(
            api_version="v1", after_resource_version=0, namespace="default", limit=10
        )
        self.assertEqual(len(page.events), 1)
        self.assertTrue(page.events[0]["unreachable"])
        self.assertEqual(page.events[0]["object"]["metadata"]["name"], "a")


class RestartRegistryTests(unittest.TestCase):
    """Restarting with a later registry file must not fail or roll back state."""

    def setUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory()
        self.path = Path(self.temp.name) / "db.sqlite"

    def tearDown(self) -> None:
        self.temp.cleanup()

    def test_restart_with_newer_file_adopts_instead_of_conflicting(self) -> None:
        service = TypeBridgeService.open(self.path)
        service.create("v1", "default", body("a"), field_manager="seed")
        # Database only knows revision 1; the supplied file is revision 2.
        restarted = TypeBridgeService.open(self.path, registry_path=CONFIG / "registry-v2-storage.json")
        self.assertEqual(restarted.registry.current().revision, 2)
        self.assertEqual(restarted.get("v1", "default", "a")["spec"]["size"], 2)

    def test_restart_with_same_file_is_idempotent(self) -> None:
        TypeBridgeService.open(self.path, registry_path=CONFIG / "registry-v2-storage.json")
        service = TypeBridgeService.open(self.path, registry_path=CONFIG / "registry-v2-storage.json")
        self.assertEqual(service.registry.current().revision, 2)
        # History from the database and the file agree on the fingerprint.
        self.assertEqual(service.registry.loaded_revisions(), (2,))

    def test_stale_file_does_not_roll_back_active_revision(self) -> None:
        service = TypeBridgeService.open(self.path)
        service.create("v1", "default", body("a"), field_manager="seed")
        service.publish_registry(v2_registry(), source="test")
        # Restart with the older v1 file: the database's active revision wins.
        restarted = TypeBridgeService.open(self.path, registry_path=CONFIG / "registry-v1-storage.json")
        self.assertEqual(restarted.registry.current().revision, 2)
        self.assertIn(1, restarted.registry.loaded_revisions())
        self.assertEqual(restarted.get("v2", "default", "a")["spec"]["replicas"], 2)

    def test_persisted_bytes_use_storage_format_not_current_label(self) -> None:
        # A v1-stored object must keep decoding as v1 even after the active
        # registry declares v2 the storage version, because its recorded
        # revision (and stored bytes) are v1.
        service = TypeBridgeService.open(self.path)
        service.create("v1", "default", body("a", size=6), field_manager="seed")
        service.publish_registry(v2_registry(), source="test")
        # Do not migrate; the object is still physically v1.
        restarted = TypeBridgeService.open(self.path, registry_path=CONFIG / "registry-v2-storage.json")
        self.assertEqual(restarted.get("v2", "default", "a")["spec"]["replicas"], 6)
        with restarted.database.read() as tx:
            from typebridge.model import ResourceKey
            record = tx.require_resource(ResourceKey("default", "a"))
        self.assertEqual(record.storage_version, "v1")

    def test_object_is_decoded_with_its_recorded_revision_not_active_schema(self) -> None:
        # Revision 2 renames v1's external replica path from /spec/size to
        # /spec/count. An object written under revision 1 must still decode with
        # revision 1's schema; otherwise the new label would silently reinterpret
        # its real storage format (size -> count).
        service = TypeBridgeService.open(self.path)
        service.create(
            "v1", "default",
            {"metadata": {"name": "a"}, "spec": {"size": 7, "image": "i", "public": True}},
            field_manager="seed",
        )
        renamed = default_registry_mapping(storage_version="v1", revision=2)
        renamed["versions"]["v1"]["fields"]["/spec/replicas"] = {"path": "/spec/count", "default": 1}
        service.publish_registry(renamed, source="test")

        restarted = TypeBridgeService.open(self.path)
        rendered = restarted.get("v1", "default", "a")["spec"]
        self.assertEqual(rendered["count"], 7)
        self.assertNotIn("size", rendered)


if __name__ == "__main__":
    unittest.main()
