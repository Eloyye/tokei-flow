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

    def test_shared_tooling_v1(self):
        fixture = json.loads(FIXTURE.with_name("tooling-v1.json").read_text(encoding="utf-8"))
        self.assertEqual(fixture["version"], 1)
        graph = tf.GraphBuilder()
        graph.add_input("A", int)
        graph.add_input("B", int)
        graph.register(
            "abs", abs, version=(1, 0, 0), inputs={"x": int}, output=int, positional=("x",)
        )
        graph.register(
            "plus",
            lambda x, y: x + (y or 0),
            version=(1, 0, 0),
            inputs={"x": int},
            optional={"y": int},
            output=int,
        )
        graph.add_node("C", "abs", {"x": "A"})
        graph.add_node("D", "plus", {"x": "C", "y": "B"})
        engine = graph.build()
        engine.start_profiling()
        before = None
        for step in fixture["steps"]:
            engine.set_input("A", step["a"])
            engine.set_input("B", tf.ABSENT if step["b"] == "absent" else step["b"])
            if step["request"]:
                engine.evaluate("D")
            after = engine.export_snapshot(step["name"])
            if before is not None:
                comparison = tf.compare_snapshots(before, after)
                changes = {
                    entry["node"]: [entry["outcome"], entry["causes"]]
                    for entry in comparison["nodes"]
                    if entry["outcome"] != "Unchanged"
                }
                self.assertEqual(changes, step["changes"], step["name"])
            before = after
        self.assertEqual(json.loads(before)["snapshot"]["nodes"], fixture["last_records"])
        for entry in engine.stop_profiling()["nodes"]:
            self.assertEqual(entry["completed"], fixture["completed"][entry["node"]])
            self.assertEqual(entry["reused"], fixture["reused"][entry["node"]])

    def test_shared_interactive_v1(self):
        interactive_fixture = (
            Path(__file__).resolve().parents[2] / "fixtures" / "interactive-v1.json"
        )
        fixture = json.loads(interactive_fixture.read_text(encoding="utf-8"))
        self.assertEqual(fixture["version"], 1)

        flight_calls = 0
        events_calls = 0
        graph = tf.GraphBuilder(workspace=fixture["workspace"])
        for name in (
            "ball_path",
            "court_cal",
            "recorded_shots",
            "repeated_frames",
            "players",
        ):
            graph.add_input(name, int)

        @graph.computation(
            "ball_flight",
            version=(1, 0, 0),
            inputs={"ball_path": int, "court_cal": int, "recorded_shots": int},
            optional={"players": int},
            output=int,
        )
        def ball_flight(ball_path, court_cal, recorded_shots, players):
            nonlocal flight_calls
            flight_calls += 1
            return (
                ball_path + court_cal + recorded_shots * 100 + (0 if players is None else players)
            )

        @graph.computation(
            "automatic_events",
            version=(1, 0, 0),
            inputs={"ball_path": int, "repeated_frames": int},
            optional={"players": int},
            output=int,
        )
        def automatic_events(ball_path, repeated_frames, players):
            nonlocal events_calls
            events_calls += 1
            return ball_path + repeated_frames * 1000 + (0 if players is None else players)

        graph.add_node(
            "flight",
            "ball_flight",
            {
                "ball_path": "ball_path",
                "court_cal": "court_cal",
                "recorded_shots": "recorded_shots",
                "players": "players",
            },
            selection="seg:145",
            scope=("segment", "145"),
        )
        graph.add_node(
            "events",
            "automatic_events",
            {
                "ball_path": "ball_path",
                "repeated_frames": "repeated_frames",
                "players": "players",
            },
            selection="seg:145",
            scope=("segment", "145"),
        )

        policy = tf.NodePolicy(preview_ports=["players"])
        with graph.build_coordinator(policies={"flight": policy, "events": policy}) as coord:
            prev_flight_gen = coord.generation("flight")
            for step in fixture["steps"]:
                with self.subTest(step=step["name"]):
                    flight_calls = 0
                    events_calls = 0
                    for name, raw in step["inputs"].items():
                        if isinstance(raw, int):
                            coord.set_input(name, raw)
                        elif "pending" in raw:
                            coord.set_input(name, tf.pending(raw["pending"]))
                        elif "failed" in raw:
                            coord.set_input(name, tf.failed(raw["failed"][0], raw["failed"][1]))

                    expect = step["expect"]
                    f_strict = coord.request("flight", mode="strict")
                    e_strict = coord.request("events", mode="strict")
                    if step["name"] == "undo_recovers_history_with_new_generation":
                        self.assertGreater(f_strict.generation, prev_flight_gen)
                    prev_flight_gen = f_strict.generation

                    for snap, key in ((f_strict, "flight_strict"), (e_strict, "events_strict")):
                        exp = expect[key]
                        self.assertEqual(snap.freshness, exp["freshness"])
                        if "value" in exp:
                            self.assertEqual(snap.value, exp["value"])
                        if "reused" in exp:
                            self.assertEqual(snap.reused, exp["reused"])
                        if "failure_code" in exp:
                            self.assertEqual(snap.failure["code"], exp["failure_code"])

                    repeats = step.get("repeat_preview_reads", 1)
                    for target, key in (("flight", "flight_preview"), ("events", "events_preview")):
                        exp = expect.get(key)
                        if exp is None:
                            continue
                        for idx in range(repeats):
                            preview = coord.request(target, mode="preview")
                            self.assertEqual(preview.freshness, "Provisional")
                            self.assertEqual(preview.value, exp["value"])
                            info = preview.provisional
                            self.assertIsNotNone(info)
                            if "desired" in exp:
                                self.assertEqual(
                                    info["desired_inputs"][0]["desired"], exp["desired"]
                                )
                            if "strict_status" in exp:
                                self.assertEqual(info["strict_status"], exp["strict_status"])
                            if "failure_code" in exp:
                                self.assertEqual(preview.failure["code"], exp["failure_code"])
                            if idx > 0 and exp.get("second_read_reused"):
                                self.assertTrue(info["reused_preview"])

                    self.assertEqual(flight_calls, expect["flight_calls"])
                    self.assertEqual(events_calls, expect["events_calls"])

    def test_shared_scheduling_v1(self):
        import time

        scheduling_fixture = Path(__file__).resolve().parents[2] / "fixtures" / "scheduling-v1.json"
        fixture = json.loads(scheduling_fixture.read_text(encoding="utf-8"))
        self.assertEqual(fixture["version"], 1)

        graph = tf.GraphBuilder(workspace=fixture["workspace"])
        for name, val in fixture["initial_inputs"].items():
            graph.add_input(name, int, val)

        @graph.computation("double", version=(1, 0, 0), inputs={"x": int}, output=int)
        def double(x):
            return x * 2

        @graph.computation("shift", version=(1, 0, 0), inputs={"x": int}, output=int)
        def shift(x):
            return x + 5

        @graph.computation("manual_op", version=(1, 0, 0), inputs={"x": int}, output=int)
        def manual_op(x):
            return x + 100

        @graph.computation(
            "uncached", version=(1, 0, 0), inputs={"x": int}, output=int, cache="disabled"
        )
        def uncached(x):
            return x * 3

        graph.add_node("interactive_out", "double", {"x": "x"})
        graph.add_node("bg_out", "shift", {"x": "y"})
        graph.add_node("opt_out", "shift", {"x": "z"})
        graph.add_node("manual_out", "manual_op", {"x": "x"})
        graph.add_node("uncached_out", "uncached", {"x": "x"})

        pools = {
            name: tf.PoolConfig(
                max_concurrency=raw["max_concurrency"],
                max_queue_size=raw["max_queue_size"],
                fairness_aging_steps=raw.get("fairness_aging_steps"),
                max_speculative_concurrency=raw.get("max_speculative_concurrency"),
            )
            for name, raw in fixture["pools"].items()
        }
        policies = {
            "interactive_out": tf.NodePolicy(
                pool="interactive", priority="high", allow_speculative=True
            ),
            "bg_out": tf.NodePolicy(
                pool="background", priority="background", allow_speculative=True
            ),
            "opt_out": tf.NodePolicy(pool="background", priority="normal", allow_speculative=False),
            "manual_out": tf.NodePolicy(
                pool="interactive", execution="manual", allow_speculative=True
            ),
            "uncached_out": tf.NodePolicy(pool="background", allow_speculative=True),
        }

        with graph.build_coordinator(pools=pools, policies=policies) as coord:
            for step in fixture["steps"]:
                name = step["name"]
                with self.subTest(step=name):
                    if name == "verify_initial_pools_and_priorities":
                        sched = coord.inspect_scheduler()
                        self.assertEqual([p["pool"] for p in sched["pools"]], step["expect_pools"])
                        for node, prio in step["expect_priorities"].items():
                            self.assertEqual(coord.target_priority(node), prio)
                    elif name == "dynamic_priority_update_and_clear":
                        target = step["target"]
                        coord.set_target_priority(target, step["set_priority"])
                        self.assertEqual(coord.target_priority(target), step["expect_after_set"])
                        prev = coord.clear_target_priority(target)
                        self.assertEqual(prev, step["expect_cleared"])
                        self.assertEqual(coord.target_priority(target), step["expect_after_clear"])
                    elif name == "prefetch_authorization_gates":
                        for item in step["denied"]:
                            receipt = coord.prefetch(item["target"])
                            self.assertEqual(receipt.status, {"Skipped": item["reason"]})
                        allowed = step["allowed_target"]
                        receipt = coord.prefetch(allowed)
                        deadline = time.monotonic() + 3.0
                        while receipt.status != "Completed":
                            self.assertLess(time.monotonic(), deadline)
                            time.sleep(0.005)
                        snap = coord.request(allowed, mode="strict")
                        self.assertTrue(snap.is_current)
                        self.assertTrue(snap.reused)
                        self.assertEqual(snap.value, step["expect_value"])
                    elif name == "transient_scope_isolated_scrub_and_discard":
                        target = step["prime_target"]
                        primed = coord.request(target, mode="strict")
                        self.assertEqual(primed.value, step["expect_committed"])
                        scope = coord.begin_transient_scope()
                        for item in step["scrub_values"]:
                            scope.set_input(step["scrub_input"], item["input"])
                            snap = scope.request(target, mode="strict")
                            self.assertEqual(snap.freshness, "Provisional")
                            self.assertTrue(snap.is_transient)
                            self.assertEqual(snap.provisional["reason"], "TransientOverride")
                            self.assertEqual(snap.value, item["expect_preview"])
                            committed = coord.status(target, mode="strict")
                            self.assertTrue(committed.is_current)
                            self.assertFalse(committed.is_transient)
                            self.assertEqual(committed.value, step["expect_committed"])
                        manual = scope.request(step["manual_target"], mode="strict")
                        self.assertEqual(manual.work_status, "Idle")
                        scope.discard()
                        self.assertTrue(scope.is_closed())
                        self.assertEqual(coord.active_transient_scope_count(), 0)
                        self.assertEqual(
                            coord.status(target, mode="strict").value,
                            step["expect_committed_after_discard"],
                        )
                        self.assertTrue(coord.verify_clean(target)["matches"])
                    elif name == "transient_scope_commit_promotes_atomically":
                        target = step["target"]
                        with coord.begin_transient_scope() as scope:
                            scope.set_input(step["override_input"], step["override_value"])
                            preview = scope.request(target, mode="strict")
                            self.assertTrue(preview.is_transient)
                            self.assertEqual(preview.value, step["expect_preview"])
                            self.assertEqual(
                                coord.status(target, mode="strict").value,
                                step["expect_committed_before"],
                            )
                            scope.commit()
                        after = coord.request(target, mode="strict")
                        self.assertTrue(after.is_current)
                        self.assertFalse(after.is_transient)
                        self.assertEqual(after.value, step["expect_committed_after"])
                        self.assertTrue(coord.verify_clean(target)["matches"])
                    elif name == "prefetch_window_declarative_replacement":
                        upd = step["update_input"]
                        coord.set_input(upd["node"], upd["value"])
                        receipts = coord.set_prefetch_window(step["window"])
                        self.assertEqual(len(receipts), len(step["window"]))
                        snap = coord.request(step["window"][0], mode="strict")
                        self.assertEqual(snap.value, step["expect_value"])
                        self.assertEqual(coord.set_prefetch_window([]), [])
                    else:
                        self.fail(f"unknown step {name}")
