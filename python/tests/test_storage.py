"""A10. Exercise durable results through the installed binding."""

import json
import tempfile
from pathlib import Path
from unittest import TestCase

import tokeiflow as tf

FIXTURE = Path(__file__).resolve().parents[2] / "fixtures" / "persistence-v1.json"


def chain(workspace, value, calls, cache="persistent"):
    graph = tf.GraphBuilder(workspace=workspace)
    graph.add_input("a", int, value)

    @graph.computation("double", version=(1, 0, 0), inputs={"x": int}, output=int, cache=cache)
    def double(x):
        calls.append(x)
        return x * 2

    graph.add_node("b", "double", {"x": "a"})
    graph.add_node("c", "double", {"x": "b"})
    return graph


class Persistence(TestCase):
    def test_shared_restart_fixture(self):
        fixture = json.loads(FIXTURE.read_text(encoding="utf-8"))
        self.assertEqual(fixture["version"], 1)
        with tempfile.TemporaryDirectory() as root:
            for step in fixture["steps"]:
                calls = []
                store = tf.Storage(Path(root).resolve(), budget=1024)
                graph = chain(fixture["workspace"], step["input"], calls)
                engine = graph.build(storage=store)
                engine.plan("c")
                self.assertEqual(calls, [])
                report = engine.evaluate("c")
                self.assertEqual(report.value, step["output"])
                self.assertEqual(len(calls), step["executions"])
                self.assertEqual(engine.inspect_catalog()["validated_count"], 0)
                self.assertEqual(store.inspect()["issues"], [])
                del engine, store

    def test_pin_and_lease_protect_upstream_across_reopen(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
            store = tf.Storage(root, 1024)
            engine = chain("example", 7, []).build(storage=store)
            key = engine.evaluate("c").computation_key
            store.set_pinned(key, True)
            del engine, store
            store = tf.Storage(root, 0)
            self.assertGreater(store.inspect()["pressure"], 0)
            with store.lease(key):
                store.set_pinned(key, False)
                self.assertEqual(len(store.inspect()["entries"]), 2)
            self.assertEqual(store.inspect()["entries"], [])
            with self.assertRaises(ValueError):
                store.lease("../edits")

    def test_combined_coordinator_and_invalidation(self):
        calls = []
        with tempfile.TemporaryDirectory() as root:
            store = tf.Storage(Path(root).resolve(), 1024)
            engine = chain("app", 5, calls).build(storage=store)
            engine.evaluate("c")
            with chain("app", 5, calls, "combined").build_coordinator(storage=store) as coord:
                self.assertEqual(coord.request("c").value, 20)
                self.assertEqual(coord.inspect_catalog()["validated_count"], 2)
                self.assertEqual(calls, [5, 10])
                self.assertEqual(coord.invalidate("c"), 1)
                self.assertEqual(coord.request("c").value, 20)
                self.assertEqual(calls, [5, 10, 10])

    def test_inline_and_external_values(self):
        with tempfile.TemporaryDirectory() as root:
            store = tf.Storage(Path(root).resolve(), 1 << 20)
            for value in [
                False,
                -0.0,
                "hello",
                b"abc",
                [None, 1.2],
                {"a": b"x"},
                tf.ExternalRef(bytes(32)),
            ]:
                graph = tf.GraphBuilder()
                graph.add_input("x", type(value), value)
                graph.register(
                    "identity",
                    lambda x: x,
                    version=(1, 0, 0),
                    inputs={"x": type(value)},
                    output=type(value),
                    cache="persistent",
                )
                graph.add_node("y", "identity", {"x": "x"})
                engine = graph.build(storage=store)
                first = engine.evaluate("y")
                second = engine.evaluate("y")
                self.assertEqual(second.value, first.value)
                self.assertEqual(second.artifact_id, first.artifact_id)
                self.assertEqual(second.explanation["executed_count"], 0)

    def test_provisional_outputs_never_reach_storage(self):
        graph = tf.GraphBuilder()
        graph.add_input("base", int, 1)
        graph.add_input("player", int, 10)
        graph.register(
            "add",
            lambda base, player: base + (player or 0),
            version=(1, 0, 0),
            inputs={"base": int},
            optional={"player": int},
            output=int,
            cache="combined",
        )
        graph.add_node("out", "add", {"base": "base", "player": "player"})
        with tempfile.TemporaryDirectory() as root:
            store = tf.Storage(Path(root).resolve(), 1024)
            with graph.build_coordinator(
                policies={"out": tf.NodePolicy(preview_ports=["player"])}, storage=store
            ) as coord:
                self.assertEqual(coord.request("out").value, 11)
                before = store.inspect()
                coord.set_input("player", tf.pending("next"))
                coord.set_input("base", 2)
                preview = coord.request("out", mode="preview")
                self.assertTrue(preview.is_provisional)
                self.assertEqual(preview.value, 12)
                self.assertEqual(store.inspect(), before)
                self.assertFalse(coord.request("out").is_current)
                self.assertEqual(store.inspect(), before)
