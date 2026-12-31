"""Snapshots, comparison, profiling and the offline page through the installed package."""

import json
import subprocess
import sys
import tempfile
import threading
from pathlib import Path
from unittest import TestCase

import tokeiflow as tf


def make_graph(version=(1, 0, 0), offset=1):
    graph = tf.GraphBuilder()
    graph.add_input("path", str, "private-input")
    graph.add_input("window", int, 3)

    @graph.computation("measure", version=version, inputs={"text": str}, output=int)
    def measure(text):
        if text == "fail":
            raise tf.TemporaryFailure("later", "not yet")
        return len(text)

    @graph.computation("shift", version=(1, 0, 0), inputs={"x": int, "by": int}, output=int)
    def shift(x, by, offset):
        return x + by + offset

    graph.add_node("length", "measure", {"text": "path"})
    graph.add_node("total", "shift", {"x": "length", "by": "window"}, params={"offset": offset})
    return graph


def cli(*args, data=None):
    return subprocess.run(
        [sys.executable, "-I", "-m", "tokeiflow", *args],
        input=data,
        capture_output=True,
        check=False,
        encoding="utf-8",
    )


class Snapshots(TestCase):
    def test_comparison_explains_a_change_between_two_builds(self):
        old, new = make_graph().build(), make_graph(version=(2, 0, 0), offset=2).build()
        snapshots = []
        for name, engine in (("old", old), ("new", new)):
            engine.evaluate("total")
            snapshots.append(engine.export_snapshot(name))
            self.assertNotIn("private-input", snapshots[-1])
        comparison = tf.compare_snapshots(*snapshots)
        self.assertEqual((comparison["before"], comparison["after"]), ("old", "new"))
        nodes = {entry["node"]: entry for entry in comparison["nodes"]}
        self.assertEqual(nodes["path"]["outcome"], "Unchanged")
        self.assertEqual(nodes["length"]["outcome"], "SameResult")
        self.assertIn("Definition", nodes["length"]["causes"][0])
        self.assertEqual(nodes["total"]["outcome"], "ResultChanged")
        self.assertEqual(nodes["total"]["causes"], [{"Parameter": "offset"}])

    def test_invalid_input_raises(self):
        engine = make_graph().build()
        with self.assertRaises(tf.IdentityError):
            engine.export_snapshot("")
        snapshot = engine.export_snapshot("empty")
        for before, after in ((snapshot, "private"), (engine.export_graph(), snapshot)):
            with self.assertRaises(ValueError) as error:
                tf.compare_snapshots(before, after)
            self.assertNotIn("private", str(error.exception))

    def test_coordinator_and_engine_agree(self):
        graph = make_graph()
        engine = make_graph().build()
        engine.evaluate("total")
        with graph.build_coordinator() as coordinator:
            coordinator.request("total")
            self.assertEqual(coordinator.export_snapshot("s"), engine.export_snapshot("s"))
            with coordinator.begin_transient_scope() as scope:
                scope.set_input("window", 9)
                scope.request("total")
                self.assertEqual(coordinator.export_snapshot("s"), engine.export_snapshot("s"))


class Profiling(TestCase):
    def test_engine_profile(self):
        engine = make_graph().build()
        self.assertIsNone(engine.profile())
        self.assertIsNone(engine.stop_profiling())
        with self.assertRaises(ValueError):
            engine.export_profile()
        engine.start_profiling()
        engine.evaluate("total")
        engine.set_input("path", "private-other")
        engine.evaluate("total")
        engine.set_input("path", "fail")
        with self.assertRaises(tf.TokeiFlowError):
            engine.evaluate("total")
        exported = engine.export_profile()
        report = engine.stop_profiling()
        self.assertIsNone(engine.profile())
        self.assertNotIn("private", exported)
        nodes = {entry["node"]: entry for entry in report["nodes"]}
        self.assertEqual((nodes["length"]["completed"], nodes["length"]["failed"]), (2, 1))
        # Both strings have 13 characters, so `total` was reused.
        self.assertEqual((nodes["total"]["completed"], nodes["total"]["reused"]), (1, 1))
        self.assertGreater(nodes["length"]["run_total_ns"], 0)
        self.assertGreaterEqual(report["elapsed_ns"], nodes["length"]["run_total_ns"])

    def test_coordinator_profile_uses_the_injected_clock(self):
        started, release = threading.Event(), threading.Event()
        graph = tf.GraphBuilder()
        graph.add_input("x", int, 1)

        @graph.computation("slow", version=(1, 0, 0), inputs={"x": int}, output=int)
        def slow(x):
            started.set()
            release.wait(10)
            return x

        graph.add_node("out", "slow", {"x": "x"})
        with graph.build_coordinator(manual_clock=True) as coordinator:
            coordinator.start_profiling()
            handle = coordinator.request_async("out")
            self.assertTrue(started.wait(10))
            coordinator.advance_clock(0.25)
            # Reading a report while the function runs must not deadlock.
            self.assertEqual(coordinator.profile()["nodes"], [])
            release.set()
            handle.result(10)
            (entry,) = coordinator.stop_profiling()["nodes"]
        self.assertEqual((entry["completed"], entry["run_total_ns"]), (1, 250_000_000))


class OfflineTools(TestCase):
    def test_commands_read_exported_files(self):
        engine = make_graph().build()
        engine.start_profiling()
        engine.evaluate("total")
        with tempfile.TemporaryDirectory() as directory:
            before, after, profile = (Path(directory) / name for name in ("a", "b", "p"))
            before.write_text(engine.export_snapshot("before edit"), encoding="utf-8")
            engine.set_input("window", 4)
            engine.evaluate("total")
            after.write_text(engine.export_snapshot("after edit"), encoding="utf-8")
            profile.write_text(engine.export_profile(), encoding="utf-8")

            compared = cli("compare", str(before), str(after))
            self.assertEqual(compared.returncode, 0, compared.stderr)
            self.assertEqual(
                compared.stdout.splitlines(),
                [
                    '"before edit" -> "after edit"',
                    "Changed: 2  Unchanged: 2",
                    '"window"  input changed',
                    '"total"  result changed',
                    '    input "by" changed, from "window"',
                ],
            )
            table = cli("profile", str(profile))
            self.assertIn('"total"', table.stdout)
            page = cli("inspect", str(after), "--html", "--profile", str(profile))
            self.assertTrue(page.stdout.startswith("<!doctype html>"))
            self.assertIn("after edit", page.stdout)
            self.assertNotIn("private-input", page.stdout)
            same = cli("compare", str(before), "-", "--json", data=before.read_text("utf-8"))
            document = json.loads(same.stdout)
            self.assertEqual({n["outcome"] for n in document["comparison"]["nodes"]}, {"Unchanged"})
        wrong = cli("compare", "missing")
        self.assertEqual((wrong.returncode, wrong.stdout), (2, ""))
        self.assertIn("Usage:", wrong.stderr)
