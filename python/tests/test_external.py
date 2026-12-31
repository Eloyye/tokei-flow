"""Python M7 tests: authorized external execution against a simulated provider."""

import contextlib
import gc
import json
import tempfile
import threading
import weakref
from pathlib import Path
from unittest import TestCase
from unittest.mock import patch

import tokeiflow as tf

PROFILE = "sim.gpu.v1"


class Provider:
    """Simulated service that outlives coordinators. It multiplies its input by ten."""

    def __init__(self, profile=PROFILE):
        self.profile = profile
        self.revision = "terms-0"
        self.mode = "accept"
        self.offline = False
        self.jobs = {}
        self.submit_calls = 0
        self.lock = threading.Lock()

    def capabilities(self):
        return tf.BackendCapabilities(self.revision, {self.profile})

    def estimate(self, work):
        return tf.ResourceEstimate(
            wall_time_ms=1500,
            resources={"gpu_seconds": 2},
            cost=tf.CostEstimate("USD", 250_000),
        )

    def submit(self, submission, work):
        with self.lock:
            self.submit_calls += 1
            if self.mode == "reject":
                raise tf.SubmissionRejected("quota", "no credit left")
            if self.mode == "crash":
                raise ConnectionError("reset by peer")
            if submission not in self.jobs:
                status = tf.JobStatus.running(f"job-{len(self.jobs) + 1}")
                self.jobs[submission] = {"work": work, "status": status}
            job = self.jobs[submission]
            return None if self.mode == "lose_reply" else job["status"].remote_id

    def lookup(self, submission, remote_id):
        if self.offline:
            return tf.JobStatus.unknown()
        job = self.jobs.get(submission)
        return tf.JobStatus.absent() if job is None else job["status"]

    def cancel(self, submission, remote_id):
        job = self.jobs[submission]
        if job["status"].state == "running":
            job["status"] = tf.JobStatus.cancelled(remote_id)
        return True

    def finish(self, value=None):
        for job in list(self.jobs.values()):
            if job["status"].state == "running":
                result = job["work"].inputs["x"] * 10 if value is None else value
                job["status"] = tf.JobStatus.succeeded(job["status"].remote_id, result)


class DictJournal:
    """Host-owned journal. Storing JSON text proves that records are plain metadata."""

    def __init__(self):
        self.records = {}
        self.fail = False

    def load(self):
        return [json.loads(record) for record in self.records.values()]

    def commit(self, changed, removed):
        if self.fail:
            raise OSError("disk full")
        for submission in removed:
            self.records.pop(submission, None)
        for record in changed:
            self.records[record["submission"]] = json.dumps(record)


def build(inputs=None, *, workspace="py-m7", profile=PROFILE):
    g = tf.GraphBuilder(workspace=workspace)
    for name, value in (inputs or {"a": 1, "b": 7}).items():
        g.add_input(name, int, value)
    g.external("model", version=(1, 0, 0), profile=profile, inputs={"x": int}, output=int)
    g.register("report", lambda x: x + 5, version=(1, 0, 0), inputs={"x": int}, output=int)
    g.register(
        "sum", lambda x, y: x + y, version=(1, 0, 0), inputs={"x": int, "y": int}, output=int
    )
    g.add_node("segment", "model", {"x": "a"})
    g.add_node("track", "model", {"x": "b"})
    g.add_node("report", "report", {"x": "segment"})
    g.add_node("both", "sum", {"x": "segment", "y": "track"})
    return g.build_coordinator()


def start(journal, provider, authority=lambda proposal, approval: True):
    external = tf.ExternalCoordinator(journal=journal, authority=authority, manual_clock=True)
    external.register_backend("sim", provider)
    return external


def buy(external, coord, target="track"):
    approval = external.propose(coord, target, "sim").approve("user:42")
    return external.dispatch(coord, approval)["updates"][0]["submission"]


def tag(value):
    """Name of an externally tagged enum value."""
    return next(iter(value)) if isinstance(value, dict) else value


def external_status(coord, target):
    for reason in coord.request(target).metadata["block_reasons"]:
        if "ExternalResultRequired" in reason:
            return tag(reason["ExternalResultRequired"]["status"])
    return None


class ExternalTests(TestCase):
    def test_only_an_approved_dispatch_starts_external_work(self):
        provider = Provider()
        external = start(DictJournal(), provider)
        with build() as coord:
            for force in ("none", "target", "subgraph"):
                snapshot = coord.request("report", force=force, timeout=10)
                self.assertIsNone(snapshot.value)
            coord.retry("track").result(timeout=10)
            coord.trigger("track").result(timeout=10)
            self.assertEqual(coord.plan("report")["outcome"], "NeedsExternalExecution")
            self.assertEqual(external_status(coord, "track"), "AuthorizationRequired")
            proposal = external.propose(coord, "report", "sim")
            self.assertEqual(provider.submit_calls, 0)

            facts = proposal.inspect()
            self.assertEqual(facts["items"][0]["target"]["node"], "segment")
            self.assertEqual(facts["total"]["cost"], {"currency": "USD", "micros": 250_000})
            self.assertIsNone(facts["total"]["transfer_bytes"])
            report = external.dispatch(coord, proposal.approve("user:42"))
            self.assertIsNone(report["journal_error"])
            provider.finish()
            external.reconcile(coord)
            self.assertEqual(coord.request("report").value, 15)
            self.assertEqual(provider.submit_calls, 1)

            work = next(iter(provider.jobs.values()))["work"]
            self.assertEqual((work.target, dict(work.inputs)), ("segment", {"x": 1}))
            submission = next(iter(provider.jobs))
            self.assertEqual(len(submission), 64)

    def test_synchronous_engine_reports_external_work_as_blocked(self):
        g = tf.GraphBuilder()
        g.add_input("a", int, 1)
        g.external("model", version=(1, 0, 0), profile=PROFILE, inputs={"x": int}, output=int)
        g.add_node("segment", "model", {"x": "a"})
        with self.assertRaises(tf.BlockedError):
            g.build().evaluate("segment")
        with self.assertRaises(tf.GraphError):
            tf.GraphBuilder().external(
                "model", version=(1, 0, 0), profile=PROFILE, inputs={}, output=int, cache=False
            )

    def test_authority_fails_closed(self):
        provider = Provider()
        replies = iter([None, 1, "over budget", RuntimeError("policy bug"), True])
        seen = []

        def authority(proposal, approval):
            seen.append((proposal.backend, approval.reference))
            reply = next(replies)
            if isinstance(reply, Exception):
                raise reply
            return reply

        external = start(DictJournal(), provider, authority)
        with build() as coord:
            approval = external.propose(coord, "track", "sim").approve("ticket-9")
            reasons = []
            with patch("sys.unraisablehook") as hook:
                for _ in range(4):
                    with self.assertRaises(tf.DispatchDeniedError) as raised:
                        external.dispatch(coord, approval)
                    self.assertEqual(raised.exception.details["decision"], "DeniedByHost")
                    reasons.append(raised.exception.details["reason"])
            self.assertEqual(hook.call_count, 1)
            self.assertEqual(reasons[2], "over budget")
            self.assertEqual(provider.submit_calls, 0)
            external.dispatch(coord, approval)
            self.assertEqual(provider.submit_calls, 1)
            self.assertEqual(seen[0], ("sim", "ticket-9"))

    def test_approvals_expire_and_cannot_be_forged(self):
        provider = Provider()
        external = start(DictJournal(), provider)
        with build() as coord:
            proposal = external.propose(coord, "track", "sim", valid_for=60)
            brief = proposal.approve("user:42", expires_at=external.now() + 5)
            late = proposal.approve("user:42", expires_at=external.now() + 1e6)
            self.assertEqual(late.expires_at, proposal.expires_at)
            external.advance_clock(5)
            with self.assertRaises(tf.DispatchDeniedError) as raised:
                external.dispatch(coord, brief)
            self.assertEqual(raised.exception.details["decision"], "DeniedExpired")
            with self.assertRaises(TypeError):
                tf.Approval()
            with self.assertRaises(TypeError):
                tf.ExternalProposal()
            with self.assertRaises(ValueError):
                external.propose(coord, "track", "sim", valid_for=float("nan"))

    def test_transport_errors_stay_uncertain_and_rejections_do_not(self):
        provider = Provider()
        external = start(DictJournal(), provider)
        with build() as coord:
            provider.mode = "crash"
            with patch("sys.unraisablehook") as hook:
                submission = buy(external, coord)
            self.assertIsInstance(hook.call_args.args[0].exc_value, ConnectionError)
            self.assertEqual(external_status(coord, "track"), "Uncertain")
            self.assertEqual(external.propose(coord, "track", "sim").inspect()["items"], [])
            external.confirm_never_submitted(submission)
            with self.assertRaises(tf.ExternalError) as raised:
                external.confirm_submitted(submission, "job-1")
            self.assertEqual(raised.exception.details["kind"], "invalid_phase")

            provider.mode = "reject"
            buy(external, coord)
            failure = coord.request("track").failure
            self.assertEqual(failure["code"], "quota")
            self.assertNotIn("no credit left", json.dumps(external.inspect()))

    def test_malformed_replies_never_lose_a_job_or_publish(self):
        provider = Provider()
        external = start(DictJournal(), provider)
        with build() as coord:
            submission = buy(external, coord)
            replies = [
                tf.JobStatus("succeeded", "job-1", object()),
                tf.JobStatus("finished", "job-1"),
                tf.JobStatus.succeeded("job-2", 70),
                tf.JobStatus.running("bad id\n"),
                None,
            ]
            with patch("sys.unraisablehook"):
                for reply in replies:
                    with patch.object(provider, "lookup", return_value=reply):
                        update = external.reconcile(coord)["updates"][0]
                    self.assertEqual(update["phase"], "Active", reply)
                    self.assertIsNotNone(update["issue"], reply)
            provider.finish("wrong type")
            update = external.reconcile(coord, submission=submission)["updates"][0]
            self.assertEqual(update["phase"], "Failed")
            self.assertEqual(tag(update["delivery"]), "Rejected")
            self.assertIsNone(coord.request("track").value)

    def test_file_journal_recovers_jobs_after_restart(self):
        provider = Provider()
        with tempfile.TemporaryDirectory() as tmp:
            root = str(Path(tmp).resolve())
            provider.mode = "lose_reply"
            external = tf.ExternalCoordinator(
                journal=Path(root), authority=lambda proposal, approval: True
            )
            external.register_backend("sim", provider)
            with build() as coord:
                submission = buy(external, coord)
            with self.assertRaises(tf.ExternalError) as raised:
                tf.ExternalCoordinator(journal=root, authority=lambda p, a: True)
            self.assertEqual(raised.exception.details["kind"], "journal")
            del external
            gc.collect()

            provider.finish()
            external = start(root, provider)
            self.assertEqual(external.inspect()["submissions"][0]["phase"], "Uncertain")
            with build() as coord:
                external.reconcile(coord)
                self.assertEqual(coord.request("track").value, 70)
            external.forget(submission)
            self.assertEqual(external.inspect()["submissions"], [])
            self.assertEqual(provider.submit_calls, 1)

    def test_host_journal_failure_prevents_submission(self):
        provider, journal = Provider(), DictJournal()
        external = start(journal, provider)
        with build() as coord:
            approval = external.propose(coord, "track", "sim").approve("user:42")
            journal.fail = True
            with self.assertRaisesRegex(tf.ExternalError, "disk full"):
                external.dispatch(coord, approval)
            self.assertEqual(provider.submit_calls, 0)
            journal.fail = False
            external.dispatch(coord, approval)
            self.assertEqual(len(journal.records), 1)

            broken = DictJournal()
            broken.records["x"] = json.dumps({"submission": "x"})
            with self.assertRaises(tf.ExternalError):
                start(broken, provider)

            # Tampered approval_reference (control characters or oversized) must be rejected.
            valid_record = json.loads(next(iter(journal.records.values())))
            for bad_ref in ("", "line1\nline2", "x" * 513):
                tampered = DictJournal()
                mutated = dict(valid_record, approval_reference=bad_ref)
                tampered.records[mutated["submission"]] = json.dumps(mutated)
                with self.assertRaises(tf.ExternalError):
                    start(tampered, provider)

            # Oversized backend estimate metadata must fail closed.
            class HugeEstimateProvider(Provider):
                def estimate(self, work):
                    return tf.ResourceEstimate(
                        cost=tf.CostEstimate("U" * (1 << 20), 1),
                    )

            bounded = start(DictJournal(), HugeEstimateProvider())
            with self.assertRaisesRegex(tf.ExternalError, "external metadata exceeds"):
                bounded.propose(coord, "track", "sim")

            # Failed backend registration must not leave stale entries or overwrite existing ones.
            with self.assertRaises(tf.IdentityError):
                external.register_backend("bad\nname", provider)
            self.assertNotIn("bad\nname", external._host.backends)
            with self.assertRaises(tf.ExternalError):
                external.register_backend("sim", Provider())
            self.assertIs(external._host.backends["sim"]._backend, provider)

    def test_host_journal_encoding_stops_at_budget(self):
        class OversizedJournal(DictJournal):
            def load(self):
                # The encoder must stop before reaching the non-serializable sentinel.
                return [{"padding": "x" * 65536}] * 513 + [object()]

        with self.assertRaisesRegex(tf.ExternalError, "external metadata exceeds"):
            start(OversizedJournal(), Provider())

    def test_cancellation_and_workspace_switches(self):
        provider = Provider()
        external = start(DictJournal(), provider)
        with build() as coord, build(workspace="other") as other:
            submission = buy(external, coord)
            self.assertEqual(external.leave_workspace("py-m7", jobs="detach"), 1)
            provider.finish()
            external.reconcile(other)
            self.assertIsNone(other.request("track").value)
            external.reconcile(coord)
            self.assertEqual(coord.request("track").value, 70)
            self.assertEqual(len(submission), 64)

            submission = buy(external, coord, "segment")
            self.assertEqual(external.cancel(submission), "accepted")
            external.reconcile(coord)
            self.assertIsNone(coord.request("segment").value)
            with self.assertRaises(ValueError):
                external.leave_workspace("py-m7", jobs="forget")

    def test_concurrent_dispatch_reconcile_and_requests_do_not_deadlock(self):
        provider = Provider()
        external = start(DictJournal(), provider)
        with build() as coord:
            approval = external.propose(coord, "track", "sim").approve("user:42")
            barrier = threading.Barrier(24)
            started = []

            def work(index):
                barrier.wait()
                with contextlib.suppress(tf.DispatchDeniedError):
                    external.dispatch(coord, approval)
                    started.append(index)
                provider.finish()
                external.reconcile(coord)
                external.inspect()
                coord.request("track")

            threads = [threading.Thread(target=work, args=(i,), daemon=True) for i in range(24)]
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join(timeout=30)
                self.assertFalse(thread.is_alive(), "deadlock")
            self.assertEqual((len(started), provider.submit_calls), (1, 1))
            external.reconcile(coord)
            self.assertEqual(coord.request("track").value, 70)

    def test_callbacks_in_a_reference_cycle_are_collected(self):
        def cycle():
            provider = Provider()
            external = start(DictJournal(), provider, lambda p, a: provider is not None)
            provider.external = external
            return weakref.ref(external)

        alive = cycle()
        gc.collect()
        self.assertIsNone(alive())


class SharedScenarioTests(TestCase):
    def test_shared_external_v1(self):
        path = Path(__file__).resolve().parents[2] / "fixtures" / "external-v1.json"
        fixture = json.loads(path.read_text())
        self.assertEqual(fixture["version"], 1)
        inputs = dict(fixture["inputs"])
        options = {"workspace": fixture["workspace"], "profile": fixture["profile"]}
        provider, journal = Provider(fixture["profile"]), DictJournal()
        external, coord = start(journal, provider), build(inputs, **options)
        proposals, keys = {}, {}

        def updates(report):
            self.assertIsNone(report["journal_error"])
            return [[u["phase"], tag(u["delivery"])] for u in report["updates"]]

        for step in fixture["steps"]:
            with self.subTest(step=step):
                op = step["op"]
                if op == "request":
                    self.assertEqual(coord.request(step["target"]).value, step["value"])
                elif op == "status":
                    self.assertEqual(external_status(coord, step["target"]), step["external"])
                elif op == "propose":
                    valid = {"valid_for": step["valid_for"]} if "valid_for" in step else {}
                    proposal = external.propose(coord, step["target"], fixture["backend"], **valid)
                    facts = proposal.inspect()
                    for item in facts["items"]:
                        keys.setdefault(item["target"]["node"], item["computation_key"])
                    items = [item["target"]["node"] for item in facts["items"]]
                    self.assertEqual(items, step["items"])
                    excluded = {e["target"]["node"]: tag(e["reason"]) for e in facts["excluded"]}
                    self.assertEqual(excluded, step["excluded"])
                    cost = facts["total"]["cost"]
                    self.assertEqual(cost and cost["micros"], step["cost_micros"])
                    proposals[step["as"]] = proposal
                elif op == "dispatch":
                    approval = proposals[step["proposal"]].approve("user:42")
                    if "denied" in step:
                        with self.assertRaises(tf.DispatchDeniedError) as raised:
                            external.dispatch(coord, approval)
                        self.assertEqual(raised.exception.details["decision"], step["denied"])
                    else:
                        self.assertEqual(
                            updates(external.dispatch(coord, approval)), step["updates"]
                        )
                elif op == "reconcile":
                    self.assertEqual(updates(external.reconcile(coord)), step["updates"])
                elif op == "cancel":
                    record = external.inspect()["submissions"][step["submission"]]
                    self.assertEqual(external.cancel(record["submission"]), step["reply"])
                elif op == "provider":
                    provider.mode, provider.offline = step["submit"], step["offline"]
                elif op == "finish":
                    provider.finish()
                elif op == "advance":
                    external.advance_clock(step["seconds"])
                elif op == "set_input":
                    inputs[step["node"]] = step["value"]
                    coord.set_input(step["node"], step["value"])
                elif op == "restart":
                    coord.shutdown()
                    external, coord = start(journal, provider), build(inputs, **options)
                else:
                    self.fail(f"unknown step {op}")
        coord.shutdown()
        self.assertEqual(provider.submit_calls, fixture["expect_submit_calls"])
        self.assertEqual(keys, fixture["computation_keys"])
