"""Interactive M3 Coordinator, asyncio, policy, preview, and GC boundary tests."""

import asyncio
import concurrent.futures
import gc
import json
import threading
import weakref
from unittest import TestCase

import tokeiflow as tf

V1 = (1, 0, 0)


def unary_coordinator(
    fn,
    value=1,
    *,
    policy=None,
    max_concurrency=4,
    max_queued_jobs=256,
    max_event_buffer=64,
    preview_capacity=64,
    session_epoch=1,
    manual_clock=False,
):
    graph = tf.GraphBuilder(workspace="test-m3")
    graph.add_input("x", type(value), value)
    graph.register("f", fn, version=V1, inputs={"x": type(value)}, output=type(value))
    graph.add_node("y", "f", {"x": "x"})
    policies = {"y": policy} if policy is not None else {}
    return graph.build_coordinator(
        policies=policies,
        max_concurrency=max_concurrency,
        max_queued_jobs=max_queued_jobs,
        max_event_buffer=max_event_buffer,
        preview_capacity=preview_capacity,
        session_epoch=session_epoch,
        manual_clock=manual_clock,
    )


class CoalescingAndCancellation(TestCase):
    def test_a15_fifty_concurrent_sync_and_async_requests_coalesce(self):
        started = threading.Event()
        release = threading.Event()
        calls = 0
        lock = threading.Lock()

        def compute(x):
            nonlocal calls
            with lock:
                calls += 1
            started.set()
            release.wait(timeout=5.0)
            return x * 10

        # Sync 50-thread coalescing
        with unary_coordinator(compute, 3, max_concurrency=4) as coord:
            with concurrent.futures.ThreadPoolExecutor(max_workers=50) as pool:
                futures = [pool.submit(coord.request, "y", mode="strict") for _ in range(50)]
                self.assertTrue(started.wait(timeout=5.0))
                release.set()
                snaps = [f.result(timeout=5.0) for f in futures]
            self.assertEqual(calls, 1)
            self.assertTrue(all(s.is_current and s.value == 30 for s in snaps))
            attempt_ids = {s.attempt_id for s in snaps}
            self.assertEqual(len(attempt_ids), 1)

        # Asyncio 50-task coalescing + partial cancellation
        started.clear()
        release.clear()
        calls = 0

        async def run_async():
            with unary_coordinator(compute, 4, max_concurrency=4) as coord:
                handles = [coord.request_async("y", mode="strict") for _ in range(50)]
                self.assertTrue(started.wait(timeout=5.0))
                # Cancel 49 of 50; the 50th MUST still succeed!
                for h in handles[:-1]:
                    self.assertTrue(h.cancel())
                release.set()
                winner = await handles[-1]
                self.assertEqual(winner.value, 40)
                self.assertTrue(winner.is_current)
                self.assertEqual(calls, 1)
                with self.assertRaises(tf.RequestCancelledError):
                    await handles[0]

        asyncio.run(run_async())

    def test_a16_asyncio_task_cancel_and_dropped_handle_cancel_worker(self):
        started = threading.Event()
        cancelled_seen = threading.Event()

        def cooperative(x):
            started.set()
            for _ in range(500):
                if tf.is_cancelled():
                    cancelled_seen.set()
                    raise tf.RequestCancelledError("stopped cooperatively")
                threading.Event().wait(0.005)
            return x

        async def run_cancel():
            with unary_coordinator(cooperative, 7) as coord:
                handle = coord.request_async("y", mode="strict")
                task = asyncio.create_task(self._await_handle(handle))
                await asyncio.sleep(0)
                self.assertTrue(started.wait(timeout=5.0))
                task.cancel()
                with self.assertRaises(asyncio.CancelledError):
                    await task
                self.assertTrue(cancelled_seen.wait(timeout=5.0))
                self.assertEqual(coord.status("y", mode="strict").freshness, "Unavailable")

        asyncio.run(run_cancel())

        # Dropping an unfinished RequestHandle cancels work cleanly without leaks
        started.clear()
        cancelled_seen.clear()
        with unary_coordinator(cooperative, 8) as coord:
            handle = coord.request_async("y", mode="strict")
            self.assertTrue(started.wait(timeout=5.0))
            del handle
            gc.collect()
            self.assertTrue(cancelled_seen.wait(timeout=5.0))

    @staticmethod
    async def _await_handle(handle):
        return await handle

    def test_a16_callback_cycle_is_gc_collectable_and_snapshot_survives(self):
        class Owner:
            def run(self, x):
                return x + 100

        owner = Owner()
        ref = weakref.ref(owner)
        owner.coord = unary_coordinator(owner.run, 5)
        snap = owner.coord.request("y", mode="strict")
        self.assertEqual(snap.value, 105)
        del owner
        gc.collect()
        self.assertIsNone(ref())
        self.assertEqual(snap.value, 105)
        self.assertTrue(snap.is_current)


class SupersessionPoliciesAndRetries(TestCase):
    def test_a08_supersession_complete_for_reuse_retains_without_stale_publication(self):
        a_started = threading.Event()
        a_release = threading.Event()
        b_done = threading.Event()
        calls = []

        def compute(x):
            calls.append(x)
            if x == 1:
                a_started.set()
                a_release.wait(timeout=5.0)
            res = x * 100
            if x == 2:
                b_done.set()
            return res

        policy = tf.NodePolicy(execution="immediate", supersession="complete_for_reuse")
        with (
            unary_coordinator(compute, 1, policy=policy, max_concurrency=2) as coord,
            coord.subscribe("y", mode="strict") as sub,
        ):
            self.assertTrue(a_started.wait(timeout=5.0))
            # Supersede A(1) -> B(2) while A(1) is blocked
            coord.set_input("x", 2)
            self.assertTrue(b_done.wait(timeout=5.0))
            # Wait for B(2) to publish
            snap_b = coord.request("y", mode="strict", timeout=5.0)
            self.assertEqual(snap_b.value, 200)
            # Now let stale A(1) finish late — it MUST NOT overwrite B(2)!
            a_release.set()
            # Wait briefly until A finishes retaining in catalog
            for _ in range(200):
                if coord.active_attempt_count() == 0:
                    break
                threading.Event().wait(0.005)
            self.assertEqual(sub.snapshot().value, 200)
            # Undo back to A(1) -> retained entry reused with 0 new calls!
            calls_before = len(calls)
            coord.set_input("x", 1)
            snap_a = coord.request("y", mode="strict", timeout=5.0)
            self.assertEqual(snap_a.value, 100)
            self.assertTrue(snap_a.reused)
            self.assertGreater(snap_a.generation, snap_b.generation)
            self.assertEqual(len(calls), calls_before)

    def test_a17_manual_on_demand_latest_only_and_debounced_policies(self):
        calls = []

        def double(x):
            calls.append(x)
            return x * 2

        # 1. Manual: edits run zero work until explicit trigger()
        with (
            unary_coordinator(
                double, 1, policy=tf.NodePolicy(execution="manual"), manual_clock=True
            ) as coord,
            coord.subscribe("y", mode="strict"),
        ):
            coord.set_input("x", 2)
            coord.set_input("x", 3)
            self.assertEqual(calls, [])
            self.assertEqual(coord.trigger("y").result(timeout=5.0).value, 6)
            self.assertEqual(calls, [3])

        # 2. Debounced with deterministic ManualClock (zero sleeps!)
        calls.clear()
        policy = tf.NodePolicy(execution="debounced", debounce_ms=100)
        with (
            unary_coordinator(double, 1, policy=policy, manual_clock=True) as coord,
            coord.subscribe("y", mode="strict") as sub,
        ):
            self.assertEqual(coord.poll_timers(), 0)
            coord.advance_clock(0.06)
            coord.set_input("x", 5)
            coord.advance_clock(0.06)
            self.assertEqual(coord.poll_timers(), 0)
            self.assertIn("Debouncing", sub.snapshot().work_status)
            coord.advance_clock(0.05)
            self.assertEqual(coord.poll_timers(), 1)
            ev = sub.next_event(timeout=5.0)
            while ev is not None and "ResultPublished" not in ev["kind"]:
                ev = sub.next_event(timeout=5.0)
            self.assertEqual(sub.snapshot().value, 10)
            self.assertEqual(calls, [5])

        # 3. LatestOnly collapses rapid edits while 1st attempt is running
        gate = threading.Event()
        first_started = threading.Event()
        seen = []

        def gated(x):
            seen.append(x)
            if x == 1:
                first_started.set()
                gate.wait(timeout=5.0)
            return x * 3

        with (
            unary_coordinator(gated, 1, policy=tf.NodePolicy(execution="latest_only")) as coord,
            coord.subscribe("y", mode="strict") as sub,
        ):
            self.assertTrue(first_started.wait(timeout=5.0))
            for v in range(2, 31):
                coord.set_input("x", v)
            gate.set()
            # Wait for latest value (30 * 3 = 90) to publish
            while sub.snapshot().value != 90:
                ev = sub.next_event(timeout=5.0)
                if ev is None:
                    break
            self.assertEqual(sub.snapshot().value, 90)
            self.assertEqual(seen, [1, 30])

    def test_a15_failure_preservation_redaction_temp_auto_retry_and_retry_coalescing(self):
        # Permanent failure: preserved across reads, redacted, explicit retry coalesces
        attempts = 0
        fail_flag = True
        retry_started = threading.Event()
        retry_release = threading.Event()

        def flaky(x):
            nonlocal attempts
            attempts += 1
            if fail_flag:
                raise RuntimeError("secret-db-password-123")
            retry_started.set()
            retry_release.wait(timeout=5.0)
            return x + 1

        with unary_coordinator(flaky, 10) as coord:
            s1 = coord.request("y", mode="strict")
            self.assertEqual(s1.freshness, "Unavailable")
            self.assertEqual(s1.failure["code"], "python_callback")
            self.assertNotIn("secret-db-password-123", json.dumps(s1.metadata))
            # Second read preserves failure with 0 extra attempts
            s2 = coord.request("y", mode="strict")
            self.assertEqual(s2.failure["code"], "python_callback")
            self.assertEqual(attempts, 1)

            # Explicit concurrent retries coalesce into ONE execution
            fail_flag = False
            r1 = coord.retry("y")
            r2 = coord.retry("y")
            self.assertTrue(retry_started.wait(timeout=5.0))
            retry_release.set()
            self.assertEqual(r1.result(timeout=5.0).value, 11)
            self.assertEqual(r2.result(timeout=5.0).value, 11)
            self.assertEqual(attempts, 2)

        # Explicit TemporaryFailure auto-retries up to max_auto_retries with manual backoff
        temp_calls = 0

        def transient(x):
            nonlocal temp_calls
            temp_calls += 1
            if temp_calls < 3:
                raise tf.TemporaryFailure("rpc_busy", "try again")
            return x * 5

        policy = tf.NodePolicy(execution="on_demand", max_auto_retries=2, retry_backoff_ms=50)
        with unary_coordinator(transient, 4, policy=policy, manual_clock=True) as coord:
            handle = coord.request_async("y", mode="strict")
            # Drive both backoff intervals deterministically
            for expected_calls in (1, 2):
                for _ in range(200):
                    if temp_calls == expected_calls and coord.active_attempt_count() == 0:
                        break
                    threading.Event().wait(0.005)
                coord.advance_clock(0.05)
                coord.poll_timers()
            snap = handle.result(timeout=5.0)
            self.assertTrue(snap.is_current)
            self.assertEqual(snap.value, 20)
            self.assertEqual(temp_calls, 3)


class BoundsEventsProgressAndVerification(TestCase):
    def test_a13_async_events_progress_verify_clean_and_redaction(self):
        graph = tf.GraphBuilder(workspace="secure-m3")
        graph.add_input("secret", str, "top-secret-token")

        @graph.computation("measure", version=V1, inputs={"s": str}, output=int)
        def measure(s):
            tf.report_progress(0.5, "halfway")
            return len(s)

        graph.add_node("length", "measure", {"s": "secret"})

        async def run():
            policy = tf.NodePolicy(execution="immediate")
            async with graph.build_coordinator(
                policies={"length": policy}, session_epoch=9
            ) as coord:
                self.assertEqual(coord.session_epoch, 9)
                async with coord.subscribe("length", mode="strict") as sub:
                    snap = await coord.request_async("length", mode="strict")
                    self.assertEqual(snap.value, 16)
                    self.assertEqual(snap.session_epoch, 9)
                    seen_progress = False
                    seen_published = False
                    async for ev in sub:
                        kind = ev["kind"]
                        if "Progress" in kind and abs(kind["Progress"]["fraction"] - 0.5) < 1e-5:
                            seen_progress = True
                        if "ResultPublished" in kind:
                            seen_published = True
                            break
                    self.assertTrue(seen_progress)
                    self.assertTrue(seen_published)

                clean = coord.verify_clean("length")
                self.assertTrue(clean["matches"])
                for blob in (
                    snap.metadata,
                    coord.inspect_graph(),
                    coord.inspect_catalog(),
                    coord.inspect_previews(),
                ):
                    self.assertNotIn("top-secret-token", json.dumps(blob))

        asyncio.run(run())

    def test_a14_queue_saturation_preview_eviction_and_event_lag(self):
        # 1. Bounded queue saturation
        started = threading.Event()
        release = threading.Event()
        graph = tf.GraphBuilder(workspace="bounds")
        graph.add_input("x", int, 1)

        @graph.computation("slow", version=V1, inputs={"x": int}, output=int)
        def slow(x, slot):
            if slot == 0:
                started.set()
            release.wait(timeout=5.0)
            return x + slot

        for i in range(4):
            graph.add_node(f"n{i}", "slow", {"x": "x"}, params={"slot": i})

        with graph.build_coordinator(max_concurrency=1, max_queued_jobs=1) as coord:
            h0 = coord.request_async("n0", mode="strict")
            self.assertTrue(started.wait(timeout=5.0))
            h1 = coord.request_async("n1", mode="strict")
            with self.assertRaises(tf.QueueSaturatedError) as exc:
                coord.request_async("n2", mode="strict")
            self.assertIn("QueueSaturated", exc.exception.details)
            release.set()
            self.assertEqual(h0.result(timeout=5.0).value, 1)
            self.assertEqual(h1.result(timeout=5.0).value, 2)

        # 2. Preview cache bounded LRU eviction
        g2 = tf.GraphBuilder(workspace="lru")
        g2.add_input("base", int, 1)
        g2.add_input("opt", int, 10)
        g2.register(
            "add",
            lambda base, opt: base + (0 if opt is None else opt),
            version=V1,
            inputs={"base": int},
            optional={"opt": int},
            output=int,
        )
        g2.add_node("out", "add", {"base": "base", "opt": "opt"})
        with g2.build_coordinator(
            policies={"out": tf.NodePolicy(preview_ports=["opt"])},
            preview_capacity=2,
        ) as coord:
            self.assertEqual(coord.request("out", mode="strict").value, 11)
            coord.set_input("opt", tf.pending("P2"))
            for base in (2, 3, 4):
                coord.set_input("base", base)
                self.assertEqual(coord.request("out", mode="preview").value, base + 10)
            info = coord.inspect_previews()
            self.assertEqual(info["capacity"], 2)
            self.assertLessEqual(info["entry_count"], 2)
            self.assertGreaterEqual(info["eviction_count"], 1)
            coord.clear_previews()
            self.assertEqual(coord.inspect_previews()["entry_count"], 0)

        # 3. Event buffer lag recovery via snapshot()
        with (
            unary_coordinator(lambda x: x * 2, 1, max_event_buffer=2) as coord,
            coord.subscribe("y", mode="strict") as sub,
        ):
            for i in range(2, 12):
                coord.set_input("x", i)
            saw_lagged = False
            while (ev := sub.poll()) is not None:
                if "EventsLagged" in ev["kind"]:
                    saw_lagged = True
                    break
            self.assertTrue(saw_lagged)
            self.assertEqual(coord.request("y", mode="strict").value, 22)
            self.assertEqual(sub.snapshot().value, 22)

    def test_validation_and_error_edges(self):
        with self.assertRaises(ValueError):
            tf.NodePolicy(execution="bogus")
        with self.assertRaises(ValueError):
            tf.NodePolicy(execution="debounced")
        with self.assertRaises(ValueError):
            tf.NodePolicy(supersession="bogus")

        gate = threading.Event()
        with unary_coordinator(lambda x: (gate.wait(timeout=5.0), x)[1], 1) as coord:
            with self.assertRaises(ValueError):
                coord.status("y", mode="bogus")  # type: ignore[arg-type]
            with self.assertRaises(ValueError):
                coord.advance_clock(0.1)
            with self.assertRaises(ValueError):
                coord.request("y", timeout=-1.0)
            with self.assertRaises(tf.RequestTimeoutError):
                coord.request("y", timeout=0.02)
            gate.set()
            coord.shutdown()
            with self.assertRaises(tf.CoordinatorError):
                coord.request("y")
