"""Reference-only service probe. No footage or vision backend."""

import json
import os
import resource
import statistics
import sys
from contextlib import ExitStack
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter_ns
from unittest.mock import patch

import pb_tokei.ball_tracking as tracking
import test_ball_events as e
import test_ball_flight as f
from pb_tokei.annotate import ball

assert Path(ball.__file__).resolve().is_relative_to(Path(os.environ["REF"]).resolve())


def measure(call):
    start = perf_counter_ns()
    answer = call()
    return answer, round((perf_counter_ns() - start) / 1e6, 4)


def quantiles(samples):
    return {
        "p50_ms": round(statistics.median(samples), 4),
        "p95_ms": sorted(samples)[94],
    }


def fixture(root, n):
    sha = "a" * 64
    cache = f.BallTrackingCache(root / "ball", model=f.DEFAULT_BALL_MODEL_ID)
    cal = (f.Calibration(f.CameraView.MAIN, 0, 0, f.LOW.placed(0)),)
    segments = tuple(
        f.PlaySegment(i * 200, i * 200 + 199, f.CameraView.MAIN) for i in range(n)
    )
    image = f._noisy(f._seen_by(f.LOW, f.TRUTH[:200]))
    points = tuple(
        f.BallPoint(float(x), float(y), 0.9) if 0 <= x <= 1 and 0 <= y <= 1 else None
        for x, y in image
    )
    for seg in segments:
        data = f.SegmentBall(
            seg.start_frame,
            seg.end_frame,
            f.DEFAULT_BALL_MODEL_ID,
            points,
            f.DeviceKind.CPU,
        )
        cache.put(sha, seg, f.encode_payload(cache.request(sha, seg), data))
    service = e.BallTrackingService(
        lambda: cache,
        e.CameraMotionCache(root / "motion"),
        e.RepeatedFramesCache(root / "repeats"),
    )
    return cache, sha, cal, segments, service


def replay(root, n, capacity, expected):
    cache, sha, cal, segments, svc = fixture(root, n)
    seen, counts = [], {"event": 0, "flight": 0, "l2_bytes": 0}
    players = e._StaticPlayerLookup()
    state = e.Layer2SolveState.SOLVING
    original_detector = ball.detect_ball_events
    original_fitter = ball.solve_ball_flights
    original_solve = svc._solved_ball
    provisional = ball._Lru(capacity)
    # The probe is serial, so each call's evidence is captured before detect().
    # An actual host change would put this lookup directly inside events().
    event_key = None

    def solve(*args):
        nonlocal event_key
        event_key = (args[2], args[-1])
        return original_solve(*args)

    def detect(track, actual, repeats):
        if capacity:
            key = cache.events_key(*event_key, None, repeats)
            previous = provisional.get(key)
            if previous is not None and previous[0] is actual:
                return previous[1]
        counts["event"] += 1
        result = original_detector(track, actual, repeats)
        if capacity:
            provisional.put(key, (actual, result))
        return result

    def fit(*args):
        counts["flight"] += 1
        return original_fitter(*args)

    def events():
        return svc.events(
            None, sha, segments, cal, player_tracking=players, player_solve=state
        )

    def flights(shots=()):
        return svc.flights(
            None,
            sha,
            segments[0],
            segments,
            cal,
            shots,
            player_tracking=players,
            player_solve=state,
        )

    # Compare like with like: warm disk once, then use a fresh service with an empty LRU.
    events()
    svc = e.BallTrackingService(
        lambda: cache,
        e.CameraMotionCache(root / "motion"),
        e.RepeatedFramesCache(root / "repeats"),
    )
    original_solve = svc._solved_ball
    original_decode = tracking.decode_layer2

    def count_decode(key, seg, data, **kwargs):
        counts["l2_bytes"] += len(data)
        return original_decode(key, seg, data, **kwargs)

    with ExitStack() as stack:
        stack.enter_context(patch.object(tracking, "decode_layer2", count_decode))
        stack.enter_context(patch.object(svc, "_solved_ball", solve))
        stack.enter_context(patch.object(ball, "detect_ball_events", detect))
        stack.enter_context(patch.object(ball, "solve_ball_flights", fit))
        first, cold = measure(events)
        assert first.events and first.player_solve == state
        if expected is not None:
            assert first == expected
        for i in range(110):
            if i == 10:
                before = counts.copy()
            answer, duration = measure(events)
            assert answer == first
            if i >= 10:
                seen.append(duration)
        row = dict(
            segments=n,
            event_preview_slots=capacity,
            cold_ms=cold,
            l2_bytes_100=counts["l2_bytes"] - before["l2_bytes"],
            process_peak_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
            * (1 if sys.platform == "darwin" else 1024),
            starts_100=counts["event"] - before["event"],
            **quantiles(seen),
        )
        assert row["starts_100"] == (0 if capacity >= n else 100 * n)
        # Same nominal lookup, different player evidence. No hit permitted.
        previous = counts["event"]
        players = e._StaticPlayerLookup()
        events()
        assert counts["event"] - previous == n
        # Change one repeat set, then compare the result with fresh detection.
        with patch.object(
            svc._repeated_frames,
            "in_segments",
            return_value={
                s: frozenset([88]) if i == 0 else frozenset()
                for i, s in enumerate(segments)
            },
        ):
            previous = counts["event"]
            changed = events()
            assert counts["event"] - previous == (1 if capacity >= n else n)
            with patch.object(ball, "detect_ball_events", original_detector):
                assert changed == events()
        if n == 1:
            initial, first_ms = measure(flights)
            timings = []
            for i in range(110):
                result, duration = measure(flights)
                assert result == initial
                if i >= 10:
                    timings.append(duration)
            assert counts["flight"] == 1
            for bounce in [86, 89, 86]:
                result = flights(
                    (f.RecordedShot(30, None, bounce, f.CourtPoint(-5.5, 17)),)
                )
                assert any(ev.recorded and ev.frame == bounce for ev in result.events)
            assert counts["flight"] == 3
            row["flight"] = dict(
                first_ms=first_ms,
                **quantiles(timings),
                fits_including_two_edits_and_undo=counts["flight"],
            )
        assert not list((root / "ball").glob("ball_events_*.json"))
        assert not list((root / "ball").glob("ball_flights_*.json"))
    print(json.dumps(row), flush=True)
    return first


def roundtrip(root, n):
    cache, sha, cal, segments, svc = fixture(root, n)
    players = e._StaticPlayerLookup()

    def events(service):
        return service.events(
            None,
            sha,
            segments,
            cal,
            player_tracking=players,
            player_solve=e.Layer2SolveState.SOLVING,
        ).model_dump()

    fresh = events(svc)
    repeat = events(svc)
    reopened = e.BallTrackingService(
        lambda: cache,
        e.CameraMotionCache(root / "motion"),
        e.RepeatedFramesCache(root / "repeats"),
    )
    disk = events(reopened)
    assert events(reopened) == disk
    assert len(disk["events"]) == len(fresh["events"])
    changes = {}
    different = 0
    for left, right in zip(fresh["events"], disk["events"], strict=True):
        different += left != right
        for k, v in left.items():
            if v != right[k]:
                assert (
                    k in ("court_x", "court_y") and float(f.np.float32(v)) == right[k]
                )
                changes[k] = max(changes.get(k, 0), abs(v - right[k]))
    assert (fresh == repeat) == (n <= 16) and different == 3 * n
    print(
        json.dumps(
            {
                "probe": "roundtrip",
                "segments": n,
                "event_count": len(disk["events"]),
                "changed_events": different,
                "immediate_equal": fresh == repeat,
                "reload_equal": fresh == disk,
                "max_delta": changes,
            }
        ),
        flush=True,
    )


if __name__ == "__main__":
    for n in (1, 16, 17):
        with TemporaryDirectory() as d:
            roundtrip(Path(d), n)
    for n in (1, 8, 24):
        expected = None
        for capacity in [0, 16, 32] if n > 16 else [0, 16]:
            with TemporaryDirectory() as d:
                expected = replay(Path(d), n, capacity, expected)
