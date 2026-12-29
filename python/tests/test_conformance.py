"""Replay the versioned Rust conformance scenario against the installed wheel."""

import json
from pathlib import Path
from unittest import TestCase

import tokeiflow as tf

FIXTURE = Path(__file__).resolve().parents[2] / "fixtures" / "incremental-v1.json"


class Conformance(TestCase):
    def test_shared_incremental_v1(self):
        fixture = json.loads(FIXTURE.read_text(encoding="utf-8"))
        self.assertEqual(fixture["version"], 1)
        graph = tf.GraphBuilder()
        graph.add_input("A", int)
        graph.add_input("B", int)
        calls = []

        @graph.computation("abs", version=(1, 0, 0), inputs={"x": int}, output=int)
        def magnitude(x):
            calls.append("C")
            return abs(x)

        @graph.computation(
            "plus", version=(1, 0, 0), inputs={"x": int}, optional={"y": int}, output=int
        )
        def plus(x, y):
            calls.append("D")
            return x + (0 if y is None else y)

        graph.add_node("C", "abs", {"x": "A"})
        graph.add_node("D", "plus", {"x": "C", "y": "B"})
        engine = graph.build()
        states = {
            "absent": tf.ABSENT,
            "pending": tf.pending("1"),
            "failed": tf.failed("bad", "oops"),
        }
        for step in fixture["steps"]:
            with self.subTest(step=step):
                calls.clear()
                engine.set_input("A", step["a"])
                engine.set_input("B", states.get(step["b"], step["b"]))
                plan = engine.plan("D")
                self.assertEqual(plan, engine.plan("D"))
                self.assertIn(step["plan"], plan["nodes"]["D"]["status"])
                self.assertEqual(calls, [])
                if "blocked" in step:
                    with self.assertRaises(tf.BlockedError) as exc:
                        engine.evaluate("D")
                    reason = exc.exception.details["Blocked"]["reasons"][0]
                    self.assertEqual(reason[step["blocked"]]["upstream"], "B")
                    self.assertEqual(calls, [])
                    continue
                result = engine.evaluate("D")
                self.assertEqual(calls, step["calls"])
                self.assertEqual(result.value, step["value"])
                self.assertEqual(
                    result.value, abs(step["a"]) + (0 if step["b"] == "absent" else step["b"])
                )
                ids = fixture["identity_v1"][str(result.value)]
                self.assertEqual(result.artifact_id, ids["artifact"])
                self.assertEqual(result.computation_key, ids["key"])
                explanation = result.explanation
                self.assertEqual(explanation["pruned_edge_count"], step["pruned"])
                self.assertEqual(explanation["executed_count"], len(calls))
                status = explanation["nodes"]["D"]["status"]
                if "Executed" in status:
                    self.assertEqual(status["Executed"]["miss_reason"], step["reason"])
                else:
                    self.assertEqual(status["Reused"]["source"], step["reason"])
