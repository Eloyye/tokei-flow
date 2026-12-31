"""Exercise installed entry points and offline graph validation."""

import base64
import hashlib
import json
import subprocess
import sys
import tempfile
from pathlib import Path
from unittest import TestCase

import tokeiflow as tf


class OfflineInspection(TestCase):
    def test_export_and_filter_without_running_work(self):
        graph = tf.GraphBuilder()
        graph.add_input("A", int, 1)
        graph.add_input("B", str, "private-input")
        graph.register("double", self.fail, version=(1, 0, 0), inputs={"x": int}, output=int)
        graph.add_node("C", "double", {"x": "A"})
        engine = graph.build()
        document = engine.export_graph()
        self.assertNotIn("private-input", document)
        self.assertEqual(json.loads(document)["graph"], engine.inspect_graph())
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "graph.json"
            path.write_text(document, encoding="utf-8")
            filtered = subprocess.check_output(
                [
                    sys.executable,
                    "-I",
                    "-m",
                    "tokeiflow",
                    "inspect",
                    path,
                    "--target",
                    "C",
                    "--json",
                ],
                text=True,
            )
            self.assertEqual(path.read_text(encoding="utf-8"), document)
        graph = json.loads(filtered)["graph"]
        self.assertEqual([n["id"] for n in graph["nodes"]], ["A", "C"])
        self.assertEqual(graph["edges"], [{"from": "A", "to": "C", "port": "x"}])
        text = subprocess.check_output(
            [str(Path(sys.executable).with_name("tokeiflow")), "inspect", "-"],
            input=filtered,
            text=True,
        )
        self.assertIn('"A" -> "C"."x"', text)

    def test_viewer_policy_matches_inline_assets(self):
        graph = tf.GraphBuilder()
        graph.add_input("A", int, 1)
        page = subprocess.check_output(
            [sys.executable, "-I", "-m", "tokeiflow", "inspect", "-", "--html"],
            input=graph.build().export_graph(),
            text=True,
        )
        policy = page.split('http-equiv="Content-Security-Policy" content="', 1)[1].split('"', 1)[0]
        self.assertNotIn("'unsafe-inline'", policy)
        for tag in ("style", "script"):
            body = page.split(f"<{tag}>", 1)[1].split(f"</{tag}>", 1)[0]
            digest = base64.b64encode(hashlib.sha256(body.encode()).digest()).decode()
            self.assertIn(f"{tag}-src 'sha256-{digest}'", policy)

    def test_invalid_document_is_rejected_without_echoing_data(self):
        for data in [b"private-text", b"[" * 10000, b"x" * (2**20 + 1)]:
            result = subprocess.run(
                [sys.executable, "-I", "-m", "tokeiflow", "inspect", "-"],
                input=data,
                capture_output=True,
                check=False,
            )
            self.assertEqual(result.returncode, 2)
            self.assertFalse(result.stdout)
            self.assertNotIn(b"private-text", result.stderr)
            self.assertLess(len(result.stderr), 200)
