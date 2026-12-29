"""Acceptance tests at the Python/native boundary. Run against an installed wheel."""

import gc
import hashlib
import json
import random
import weakref
from unittest import TestCase

import tokeiflow as tf

V1 = (1, 0, 0)


def unary(function, value=2, *, output=int, cache=True):
    graph = tf.GraphBuilder()
    graph.add_input("source", type(value), value)
    graph.register("f", function, version=V1, inputs={"x": type(value)}, output=output, cache=cache)
    graph.add_node("result", "f", {"x": "source"})
    return graph.build()


class Values(TestCase):
    def test_round_trip(self):
        for value in [
            True,
            -(2**63),
            2**63 - 1,
            -0.0,
            "⏱",
            b"\x00\xfe",
            [None, True, 1, 2.0, b"a", {"key": "🕘"}],
            {"x": [1]},
        ]:
            with self.subTest(value=value):
                engine = unary(lambda x: x, value, output=type(value))
                source = engine.evaluate("source")
                result = engine.evaluate("result")
                self.assertIsNone(source.computation_key)
                self.assertEqual(result.artifact_id, source.artifact_id)
                self.assertEqual(result.value, value)
                self.assertIs(type(result.value), type(value))

    def test_exact_float_and_invalid_updates(self):
        engine = unary(lambda x: x, 0.0, output=float)
        before = engine.evaluate("result")
        engine.set_input("source", -0.0)
        after = engine.evaluate("result")
        self.assertNotEqual(before.artifact_id, after.artifact_id)
        with self.assertRaises(tf.IdentityError):
            engine.set_input("source", float("nan"))
        for value in [True, 1, b"1"]:
            with self.assertRaises(tf.EvaluationError) as error:
                engine.set_input("source", value)
            self.assertIn("InputSchemaMismatch", error.exception.details)
        self.assertEqual(engine.evaluate("result").artifact_id, after.artifact_id)

    def test_invalid_inline_values(self):
        cyclic = []
        cyclic.append(cyclic)
        for value, error in [
            (2**63, OverflowError),
            (None, TypeError),
            (object(), TypeError),
            ({1: "bad key"}, TypeError),
            (cyclic, ValueError),
            ([""] * 16_384, ValueError),
            (b"x" * (2**20 + 1), ValueError),
            ([float("nan")], tf.IdentityError),
        ]:
            with self.subTest(error=error), self.assertRaises(error):
                tf.GraphBuilder().add_input("x", int, value)

    def test_immutable_snapshots(self):
        def mutate(x):
            x["data"].append(2)
            return x

        value = {"data": [1], "tag": "v1"}
        engine = unary(mutate, value, output=dict)
        value["data"].clear()
        result = engine.evaluate("result")
        result.value["data"].clear()
        result.explanation.clear()
        engine.set_input("source", {"tag": "v1", "data": [1]})
        self.assertEqual(engine.evaluate("result").explanation["executed_count"], 0)
        engine.clear_catalog()
        self.assertEqual(engine.evaluate("source").value["data"], [1])
        del engine
        self.assertEqual(result.value["data"], [1, 2])
        self.assertEqual(result.explanation["executed_count"], 1)

    def test_external_content_references(self):
        payload = b"x" * (2**20 + 1)
        digest = hashlib.sha256(payload).digest()
        hosts = {tf.ExternalRef(digest): payload}
        engine = unary(lambda x: x, tf.ExternalRef(digest), output=tf.ExternalRef)
        handle = engine.evaluate("result")
        self.assertIs(hosts[handle.value], payload)
        self.assertEqual(handle.value.digest, digest)
        self.assertNotEqual(
            handle.artifact_id,
            unary(lambda x: x, digest, output=bytes).evaluate("result").artifact_id,
        )
        engine.set_input("source", tf.ExternalRef(digest))
        self.assertEqual(engine.evaluate("result").explanation["executed_count"], 0)
        engine.set_input("source", tf.ExternalRef(bytes(32)))
        self.assertNotEqual(handle.artifact_id, engine.evaluate("result").artifact_id)
        del engine
        self.assertEqual(handle.value.digest, digest)
        with self.assertRaises(ValueError):
            tf.ExternalRef(b"short")
        with self.assertRaises(TypeError):
            tf.ExternalRef("/path/to/clip.mov")


class Registration(TestCase):
    def test_positional_only_registration_and_parameter_validation(self):
        graph = tf.GraphBuilder()
        graph.register(
            "absolute", abs, version=V1, inputs={"x": int}, positional=("x",), output=int
        )
        graph.add_input("a", int, -3)
        graph.add_node("out", "absolute", {"x": "a"})
        self.assertEqual(graph.build().evaluate("out").value, 3)

        graph = tf.GraphBuilder()
        graph.register("abs", abs, version=V1, inputs={"x": int}, output=int)
        graph.add_input("source", int, 2)
        graph.add_node("out", "abs", {"x": "source"}, params={"x": 42})
        with self.assertRaises(tf.GraphError) as error:
            graph.build()
        self.assertIn("InvalidParameter", error.exception.details)

    def test_positional_port_order_and_keyword_parameters(self):
        graph = tf.GraphBuilder()

        @graph.computation(
            "diff", version=V1, inputs={"a": int, "b": int}, positional=("b", "a"), output=int
        )
        def diff(first, second, /, *, scale):
            return (first - second) * scale

        graph.add_input("left", int, 3)
        graph.add_input("right", int, 12)
        graph.add_node("out", "diff", {"a": "left", "b": "right"}, params={"scale": 2})
        self.assertEqual(graph.build().evaluate("out").value, 18)
        with self.assertRaises(ValueError):
            tf.GraphBuilder().register(
                "invalid", abs, inputs={"x": int}, output=int, positional=("y",), version=V1
            )

    def test_deep_cycle_is_reported_without_recursion(self):
        graph = tf.GraphBuilder()
        graph.register("abs", abs, version=V1, inputs={"x": int}, output=int)
        for index in range(4096):
            graph.add_node(str(index), "abs", {"x": str((index + 1) % 4096)})
        with self.assertRaises(tf.GraphError) as error:
            graph.build()
        path = error.exception.details["CycleDetected"]["path"]
        self.assertEqual(len(path), 4097)
        self.assertEqual(path[0], path[-1])

    def test_graph_errors(self):
        for bindings, error in [
            ({"x": "out"}, "CycleDetected"),
            ({"x": "missing"}, "DanglingDependency"),
            ({"x": "text"}, "IncompatiblePortSchema"),
            ({"x": None}, "RequiredPortCannotBeAbsent"),
            ({}, "MissingRequiredPort"),
        ]:
            graph = tf.GraphBuilder()
            graph.add_input("text", str, "s")
            graph.register("f", lambda x: x, version=V1, inputs={"x": int}, output=int)
            graph.add_node("out", "f", bindings)
            with self.subTest(error=error), self.assertRaises(tf.GraphError) as exc:
                graph.build()
            self.assertIn(error, exc.exception.details)
            with self.assertRaises(RuntimeError):
                graph.build()

    def test_duplicate_port_and_bad_declarations(self):
        graph = tf.GraphBuilder()
        with self.assertRaises(tf.GraphError):
            graph.register(
                "f", lambda x: x, version=V1, inputs={"x": int}, optional={"x": int}, output=int
            )
        with self.assertRaises(TypeError):
            graph.add_input("a", object)
        with self.assertRaises(TypeError):
            graph.register("f", 0, version=V1, inputs={}, output=int)
        with self.assertRaises(TypeError):
            graph.register("f", int, version=(True, 0, 1), inputs={}, output=int)

    def test_decorator_params_scope_and_inspection(self):
        graph = tf.GraphBuilder(workspace="demo")
        graph.add_input("secret", str, "private-input")

        @graph.computation(
            "label", version=(1, 2, 3), inputs={"s": str}, optional={"note": str}, output=str
        )
        def label(s, prefix, note):
            return prefix + s + (note or "")

        self.assertEqual(label("a", "b", None), "ba")
        for name, scope in [("a", None), ("b", None), ("c", ("segment", "42"))]:
            graph.add_node(
                name,
                "label",
                {"s": "secret"},
                params={"prefix": "private-param"},
                selection=name,
                scope=scope,
            )
        engine = graph.build()
        a, b, c = (engine.evaluate(name) for name in "abc")
        self.assertEqual(a.value, "private-paramprivate-input")
        self.assertEqual(a.computation_key, b.computation_key)
        self.assertNotEqual(a.computation_key, c.computation_key)
        self.assertEqual(b.explanation["executed_count"], 0)
        self.assertEqual(engine.provenance("a")["artifact_id"], a.artifact_id)
        self.assertEqual(engine.provenance("a")["target"]["workspace"], "demo")
        for view in [
            engine.inspect_graph(),
            engine.inspect_catalog(),
            engine.plan("a"),
            engine.provenance("a"),
            a.explanation,
        ]:
            self.assertNotIn("private-", json.dumps(view))

    def test_demand_force_and_invalidate(self):
        engine = unary(lambda x: x + 1)
        self.assertEqual(engine.inspect_catalog()["validated_count"], 0)
        for mode in ["none", "target", "subgraph"]:
            self.assertEqual(engine.plan("result", force=mode)["outcome"], "NeedsExecution")
            self.assertEqual(engine.evaluate("result", force=mode).explanation["executed_count"], 1)
        self.assertEqual(engine.invalidate("result"), 1)
        self.assertIsNone(engine.provenance("result"))
        with self.assertRaises(ValueError):
            engine.evaluate("result", force="bogus")
        with self.assertRaises(tf.EvaluationError):
            engine.plan("missing")
        engine = unary(lambda x: x, cache=False)
        for _ in range(2):
            self.assertEqual(engine.evaluate("result").explanation["executed_count"], 1)

    def test_random_edits_against_clean_algorithm(self):
        randomizer = random.Random(42)
        engine = unary(lambda x: x**2)
        seen = set()
        for _ in range(200):
            x = randomizer.randrange(-20, 21)
            engine.set_input("source", x)
            result = engine.evaluate("result")
            self.assertEqual(result.value, x**2)
            self.assertEqual(result.explanation["executed_count"], int(x not in seen))
            seen.add(x)


class FailuresAndOwnership(TestCase):
    def test_callback_exception_and_retry(self):
        graph = tf.GraphBuilder()
        attempts = []

        def flaky():
            attempts.append(1)
            if len(attempts) == 1:
                raise LookupError("private-text")
            return 2

        graph.register("source", flaky, version=V1, inputs={}, output=int)
        graph.register("plus", lambda x: x + 1, version=V1, inputs={"x": int}, output=int)
        graph.add_node("C", "source", {})
        graph.add_node("D", "plus", {"x": "C"})
        engine = graph.build()
        with self.assertRaises(tf.CallbackError) as error:
            engine.evaluate("D")
        self.assertIsInstance(error.exception.__cause__, LookupError)
        self.assertEqual(error.exception.node, "C")
        self.assertNotIn("private-text", json.dumps(error.exception.details))
        self.assertEqual(engine.inspect_catalog()["validated_count"], 0)
        self.assertEqual(engine.evaluate("D").value, 3)
        self.assertEqual(len(attempts), 2)

    def test_invalid_return_and_interrupt(self):
        with self.assertRaises(tf.EvaluationError) as error:
            unary(lambda x: True).evaluate("result")
        self.assertIn("OutputSchemaMismatch", error.exception.details)
        with self.assertRaises(tf.CallbackError) as error:
            unary(lambda x: object()).evaluate("result")
        self.assertIsInstance(error.exception.__cause__, TypeError)

        def stop(x):
            raise KeyboardInterrupt

        with self.assertRaises(KeyboardInterrupt):
            unary(stop).evaluate("result")

    def test_conflicting_results_are_quarantined(self):
        values = iter([1, 2])
        engine = unary(lambda x: next(values))
        first = engine.evaluate("result")
        with self.assertRaises(tf.ConflictError):
            engine.evaluate("result", force="target")
        self.assertEqual(engine.plan("result")["outcome"], "Blocked")
        self.assertEqual(first.value, 1)

    def test_callback_cycle_is_collectable_and_result_survives(self):
        class Owner:
            def run(self, x):
                return x

        owner = Owner()
        ref = weakref.ref(owner)
        owner.engine = unary(owner.run)
        result = owner.engine.evaluate("result")
        del owner
        gc.collect()
        self.assertIsNone(ref())
        self.assertEqual(result.value, 2)

    def test_reentry_fails_without_deadlock(self):
        engine = unary(lambda x: engine.evaluate("result").value)
        with self.assertRaises(tf.CallbackError) as error:
            engine.evaluate("result")
        self.assertIsInstance(error.exception.__cause__, RuntimeError)
        self.assertEqual(engine.plan("result")["outcome"], "NeedsExecution")
