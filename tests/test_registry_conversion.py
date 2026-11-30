from __future__ import annotations

import unittest

from typebridge.conversion import ConversionEngine
from typebridge.errors import Invalid
from typebridge.registry import Registry, default_registry_mapping


class RegistryConversionTests(unittest.TestCase):
    def setUp(self) -> None:
        self.registry = Registry.from_mapping(default_registry_mapping())
        self.snapshot = self.registry.current()
        self.engine = ConversionEngine()

    def test_round_trip_preserves_unknown_and_v2_only_fields(self) -> None:
        v2 = {
            "metadata": {"name": "demo", "labels": {"a": "b"}},
            "spec": {
                "replicas": 4,
                "container": {"image": "x:v2"},
                "network": {"exposure": "Cluster"},
                "strategy": {"type": "BlueGreen"},
                "vendor": {"flag": True},
            },
        }
        old = self.engine.convert(v2, "v2", "v1", self.snapshot)
        self.assertEqual(old.object["spec"]["size"], 4)
        self.assertFalse(old.object["spec"]["public"])
        restored = self.engine.convert(old.object, "v1", "v2", self.snapshot)
        self.assertEqual(restored.object["spec"]["strategy"]["type"], "BlueGreen")
        self.assertEqual(restored.object["spec"]["vendor"]["flag"], True)

    def test_required_image_is_enforced(self) -> None:
        with self.assertRaises(Invalid):
            self.engine.convert({"metadata": {"name": "x"}, "spec": {"size": 1}}, "v1", "v2", self.snapshot)

    def test_path_translation_uses_canonical_names(self) -> None:
        canonical, warnings = self.engine.external_to_canonical_paths(
            ["/spec/size", "/spec/image"], "v1", self.snapshot
        )
        self.assertEqual(canonical, {"/spec/replicas", "/spec/image"})
        rendered, warnings = self.engine.canonical_to_external_paths(canonical, "v2", self.snapshot)
        self.assertEqual(rendered, {"/spec/replicas", "/spec/container/image"})

    def test_ambiguous_equal_cost_graph_is_rejected(self) -> None:
        raw = default_registry_mapping()
        raw["versions"]["v3"] = {
            "served": True,
            "storage": False,
            "fields": raw["versions"]["v2"]["fields"],
        }
        raw["edges"][0]["cost"] = 2
        raw["edges"][1]["cost"] = 2
        raw["edges"] += [
            {"from": "v1", "to": "v3", "cost": 1},
            {"from": "v3", "to": "v1", "cost": 1},
            {"from": "v2", "to": "v3", "cost": 1},
            {"from": "v3", "to": "v2", "cost": 1},
        ]
        with self.assertRaises(Invalid):
            Registry.from_mapping(raw)


if __name__ == "__main__":
    unittest.main()
