"""A01–A05, A14. Exercise the same absolute frame edits through the installed wheel."""

import copy
import json
from pathlib import Path
from unittest import TestCase

import tokeiflow as tf

FIXTURE = Path(__file__).resolve().parents[2] / "fixtures" / "temporal-v1.json"
ARTIFACT = "ab" * 32


def samples(frames):
    return [
        {"frame": f, "observation": "Empty" if f % 10 == 0 else {"Value": f"{f:064x}"}}
        for f in frames
    ]


class TemporalTests(TestCase):
    def setUp(self):
        fixture = json.loads(FIXTURE.read_text())
        self.assertEqual(fixture["version"], 1)
        self.request = fixture["original"]
        self.edits = fixture["edits"]
        self.prior = samples(fixture["prior"])
        self.index = tf.TemporalIndex(self.request["profile"], "Independent")
        self.index.insert(ARTIFACT, self.request, self.prior[::-1])

    def test_sparse_replay_and_assembly(self):
        for edit in self.edits:
            query = copy.deepcopy(self.request)
            query["sampling"].update({k: edit[k] for k in ("start", "end", "origin")})
            plan = self.index.plan(query, "Sparse")
            decision = plan.inspect()
            self.assertEqual(decision["required"], edit["required"])
            self.assertEqual(decision["work"], edit["missing"])
            self.assertEqual([m["frame"] for m in decision["missing"]], edit["missing"])
            self.assertEqual({h["artifact"] for h in decision["reused"]}, {ARTIFACT})
            self.assertEqual(
                self.index.assemble(plan, "Sparse", samples(edit["missing"])),
                samples(edit["required"]),
            )

    def test_proposal_is_immutable_and_rechecked(self):
        plan = self.index.plan(self.request, "Unavailable")
        self.assertEqual(plan.inspect()["action"], {"ReadExact": ARTIFACT})
        plan.inspect()["reused"].clear()
        self.assertEqual(self.index.assemble(plan, "Unavailable", []), self.prior)
        with self.assertRaises(ValueError):
            self.index.recheck(plan, "Whole")
        self.assertTrue(self.index.remove(ARTIFACT))
        with self.assertRaises(ValueError):
            self.index.assemble(plan, "Unavailable", [])
        self.assertEqual(
            self.index.plan(self.request, "Unavailable").inspect()["action"], "Blocked"
        )

    def test_conservative_default_and_edited_background(self):
        index = tf.TemporalIndex(self.request["profile"])
        with self.assertRaises(ValueError):
            index.plan(self.request, "Sparse")
        self.request["context"] = {"Segment": {"background": "bg"}}
        index.insert(ARTIFACT, self.request, self.prior)
        plan = index.plan(self.request, "Unavailable")
        self.assertEqual(index.assemble(plan, "Unavailable", []), self.prior)
        self.request["context"]["Segment"]["background"] = "bg2"
        self.assertEqual(index.plan(self.request, "Sparse").inspect()["reused"], [])

    def test_untrusted_inputs_and_partial_worker_output(self):
        for field, value in (("stride", 0), ("start", -1), ("end", 2**32 - 1), ("end", 2**32)):
            query = copy.deepcopy(self.request)
            query["sampling"][field] = value
            with self.assertRaises(ValueError):
                self.index.plan(query, "Sparse")
        with self.assertRaises(ValueError):
            self.index.plan(dict(self.request, dependency="Independent"), "Sparse")
        with self.assertRaises(ValueError):
            self.index.insert("bad digest", self.request, self.prior)
        with self.assertRaises(ValueError):
            self.index.plan(self.request, "Unknown")
        self.request["sampling"]["end"] = 111
        plan = self.index.plan(self.request, "WholeWithAssembly")
        self.assertEqual(plan.inspect()["work"], [100, 104, 108, 111])
        with self.assertRaises(ValueError):
            self.index.assemble(plan, "WholeWithAssembly", samples([111]))
