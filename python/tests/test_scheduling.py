"""Python M6 tests: named pools, dynamic priorities, transient scopes, and speculative prefetch."""

import tempfile
import threading
import time
from pathlib import Path
from unittest import IsolatedAsyncioTestCase, TestCase

import tokeiflow as tf


class SchedulingSyncTests(TestCase):
    def test_pool_isolation_background_block_does_not_stall_interactive(self):
        bg_started = threading.Event()
        bg_release = threading.Event()

        g = tf.GraphBuilder(workspace="py-m6-pools")
        g.add_input("x", int, 5)
        g.add_input("y", int, 9)

        @g.computation("fast", version=(1, 0, 0), inputs={"x": int}, output=int)
        def fast(x):
            return x * 10

        @g.computation("slow", version=(1, 0, 0), inputs={"y": int}, output=int)
        def slow(y):
            bg_started.set()
            bg_release.wait(timeout=5.0)
            return y + 1

        g.add_node("ui", "fast", {"x": "x"})
        g.add_node("bg", "slow", {"y": "y"})

        pools = {
            "interactive": tf.PoolConfig(max_concurrency=1, max_queue_size=8),
            "background": tf.PoolConfig(max_concurrency=1, max_queue_size=8),
        }
        policies = {
            "ui": tf.NodePolicy(pool="interactive", priority="high"),
            "bg": tf.NodePolicy(pool="background", priority="background"),
        }

        with g.build_coordinator(pools=pools, policies=policies) as coord:
            bg_handle = coord.request_async("bg")
            self.assertTrue(bg_started.wait(timeout=3.0))
            ui_snap = coord.request("ui", timeout=2.0)
            self.assertTrue(ui_snap.is_current)
            self.assertEqual(ui_snap.value, 50)
            bg_release.set()
            self.assertEqual(bg_handle.result(timeout=2.0).value, 10)

    def test_dynamic_priority_ordering_and_handle_reprioritization(self):
        gate = threading.Event()
        started = threading.Event()
        order: list[str] = []
        lock = threading.Lock()

        g = tf.GraphBuilder(workspace="py-m6-prio")
        for name in ("hold", "low_a", "norm_b", "high_c"):
            g.add_input(f"in_{name}", int, 1)

        @g.computation("hold_op", version=(1, 0, 0), inputs={"x": int}, output=int)
        def hold_op(x):
            started.set()
            gate.wait(timeout=5.0)
            return x

        for name in ("low_a", "norm_b", "high_c"):

            def _make(label: str):
                def _fn(x: int) -> int:
                    with lock:
                        order.append(label)
                    return x

                return _fn

            g.register(f"op_{name}", _make(name), version=(1, 0, 0), inputs={"x": int}, output=int)

        g.add_node("hold", "hold_op", {"x": "in_hold"})
        for name in ("low_a", "norm_b", "high_c"):
            g.add_node(name, f"op_{name}", {"x": f"in_{name}"})

        policies = {
            "low_a": tf.NodePolicy(priority="background"),
            "norm_b": tf.NodePolicy(priority="normal"),
            "high_c": tf.NodePolicy(priority="high"),
        }

        with g.build_coordinator(
            max_concurrency=1, fairness_aging_steps=100, policies=policies
        ) as coord:
            h_hold = coord.request_async("hold")
            self.assertTrue(started.wait(timeout=3.0))
            h_low = coord.request_async("low_a")
            h_norm = coord.request_async("norm_b")
            h_high = coord.request_async("high_c")
            self.assertTrue(h_low.set_priority("critical"))
            gate.set()
            h_hold.result(timeout=2.0)
            h_low.result(timeout=2.0)
            h_norm.result(timeout=2.0)
            h_high.result(timeout=2.0)

        self.assertEqual(order, ["low_a", "high_c", "norm_b"])

    def test_transient_scope_and_speculative_zero_persistent_storage_writes(self):
        calls = 0
        g = tf.GraphBuilder(workspace="py-m6-storage")
        g.add_input("x", int, 10)

        @g.computation(
            "durable", version=(1, 0, 0), inputs={"x": int}, output=int, cache="combined"
        )
        def durable(x):
            nonlocal calls
            calls += 1
            return x * 10

        g.add_node("out", "durable", {"x": "x"})
        policies = {"out": tf.NodePolicy(allow_speculative=True)}

        with tempfile.TemporaryDirectory() as tmp:
            storage = tf.Storage(Path(tmp).resolve(), 1024 * 1024)
            with g.build_coordinator(
                policies=policies, storage=storage, preview_capacity=8
            ) as coord:
                # 1. Rapid transient scrubbing writes zero durable entries.
                with coord.begin_transient_scope() as scope:
                    for v in range(1, 25):
                        scope.set_input("x", v)
                        snap = scope.request("out")
                        self.assertTrue(snap.is_transient)
                        self.assertEqual(snap.transient_scope, scope.id)
                        self.assertEqual(snap.value, v * 10)
                    self.assertEqual(scope.overrides(), {"x": "Available"})
                    scope.clear_override("x")
                    self.assertEqual(scope.overrides(), {})
                self.assertTrue(scope.is_closed())
                with self.assertRaises(tf.TransientScopeClosedError):
                    scope.set_input("x", 99)
                self.assertEqual(len(storage.inspect()["entries"]), 0)
                self.assertEqual(coord.inspect_catalog()["validated_count"], 0)
                self.assertLessEqual(coord.inspect_previews()["entry_count"], 8)

                # 2. Purely speculative prefetch warms memory without writing persistent storage.
                receipt = coord.prefetch("out")
                deadline = time.monotonic() + 3.0
                while receipt.status != "Completed":
                    self.assertLess(time.monotonic(), deadline)
                    time.sleep(0.005)
                self.assertEqual(len(storage.inspect()["entries"]), 0)
                self.assertEqual(coord.inspect_catalog()["validated_count"], 1)

                before = calls
                hit = coord.request("out")
                self.assertTrue(hit.is_current)
                self.assertTrue(hit.reused)
                self.assertEqual(hit.value, 100)
                self.assertEqual(calls, before)

                # 3. Committed real demand writes to persistent storage.
                coord.set_input("x", 42)
                real = coord.request("out")
                self.assertEqual(real.value, 420)
                self.assertEqual(len(storage.inspect()["entries"]), 1)

    def test_prefetch_window_and_cancel_speculative(self):
        gate = threading.Event()
        started = threading.Event()

        g = tf.GraphBuilder(workspace="py-m6-nav")
        for i in range(4):
            g.add_input(f"x{i}", int, i + 1)

        @g.computation("slow_spec", version=(1, 0, 0), inputs={"x": int}, output=int)
        def slow_spec(x):
            started.set()
            for _ in range(200):
                if tf.is_cancelled():
                    raise tf.RequestCancelledError("cancelled")
                if gate.wait(timeout=0.01):
                    break
            return x * 5

        for i in range(4):
            g.add_node(f"s{i}", "slow_spec", {"x": f"x{i}"})

        policies = {f"s{i}": tf.NodePolicy(allow_speculative=True) for i in range(4)}
        with g.build_coordinator(
            max_concurrency=1,
            max_speculative_in_flight=1,
            max_speculative_queued=4,
            policies=policies,
        ) as coord:
            r1 = coord.set_prefetch_window(["s0", "s1"])
            self.assertEqual(len(r1), 2)
            self.assertTrue(started.wait(timeout=3.0))
            # Navigate away from s0, keep s1, add s2.
            r2 = coord.set_prefetch_window(["s1", "s2"])
            self.assertEqual(r1[0].status, "Cancelled")
            self.assertEqual(r2[0].id, r1[1].id)
            gate.set()
            deadline = time.monotonic() + 3.0
            while r2[1].status != "Completed":
                self.assertLess(time.monotonic(), deadline)
                time.sleep(0.01)
            self.assertEqual(coord.request("s1").value, 10)
            self.assertEqual(coord.request("s2").value, 15)


class SchedulingAsyncTests(IsolatedAsyncioTestCase):
    async def test_async_transient_scope_and_priority_subscription(self):
        g = tf.GraphBuilder(workspace="py-m6-async")
        g.add_input("x", int, 3)

        @g.computation("scale", version=(1, 0, 0), inputs={"x": int}, output=int)
        def scale(x):
            return x * 4

        g.add_node("out", "scale", {"x": "x"})

        async with (
            g.build_coordinator() as coord,
            coord.subscribe("out", mode="strict", priority="high") as sub,
        ):
            sub.set_priority("critical")
            first = await coord.request_async("out", priority="critical")
            self.assertEqual(first.value, 12)
            async with coord.begin_transient_scope() as scope:
                scope.set_input("x", 9)
                preview = await scope.request_async("out", priority="critical")
                self.assertTrue(preview.is_transient)
                self.assertEqual(preview.value, 36)
                # Committed remains 12 before commit
                self.assertEqual(coord.status("out").value, 12)
                scope.commit()
            committed = await coord.request_async("out")
            self.assertTrue(committed.is_current)
            self.assertEqual(committed.value, 36)
