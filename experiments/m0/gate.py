"""Count real fits/detections on synthetic HTTP fixtures with player completion gated."""

import json
import os
import tempfile
import threading
from collections import Counter
from contextlib import ExitStack
from pathlib import Path
from time import monotonic, sleep
from unittest.mock import patch

import test_ball_flight as f
from pb_tokei import ball_tracking as disk
from pb_tokei.annotate import ball, layer2


def probe(root):
    os.environ["PB_TOKEI_STATE_DIR"] = str(root / "state")
    app, match, db, roster = f._app_with_rally(root)
    hold = threading.Event()
    started = threading.Event()
    counts = Counter()

    def gated(cache, inputs, **kwargs):
        started.set()
        assert hold.wait(20)
        return layer2.solve_and_encode(cache, inputs)

    def counter(name, fn):
        def call(*args, **kwargs):
            counts[name] += 1
            return fn(*args, **kwargs)

        return call

    with ExitStack() as stack:
        for module, attr, label in [
            (ball, "detect_ball_events", "preview_detect"),
            (disk, "detect_ball_events", "final_detect"),
            (ball, "solve_ball_flights", "fit"),
        ]:
            stack.enter_context(
                patch.object(module, attr, counter(label, getattr(module, attr)))
            )
        stack.enter_context(patch.object(layer2, "solve_in_child_process", gated))
        client = stack.enter_context(
            f.TestClient(app, base_url=f.LOCAL, headers={"Origin": f.LOCAL})
        )
        data = [
            {
                "frame": 0,
                "player_id": str(roster.team_a_players[0].id),
                "kind": "position",
                "image_x": 0.5,
                "image_y": 0.6,
            }
        ]
        assert client.put(f"{match}/player-anchors", json=data).status_code == 200

        def read(stage):
            params = {"start_frame": 0} if stage == "flights" else {}
            response = client.get(f"{match}/ball-tracking/{stage}", params=params)
            assert response.status_code == 200
            return response.json()

        def pair():
            return [read(stage) for stage in ("flights", "events")]

        def files():
            return [
                len(list(f.default_ball_cache_dir(db).glob(f"ball_{s}_*.json")))
                for s in ("flights", "events")
            ]

        try:
            first = pair()
            assert started.wait(5) and all(
                x["player_solve"] == "solving" for x in first
            )
            assert first[0]["frames"] and first[1]["events"] and pair() == first
            assert counts == {"fit": 1, "preview_detect": 2} and files() == [0, 0]
            snapshot = dict(counts)
        finally:
            hold.set()
        start = monotonic()
        while read("flights")["player_solve"] == "solving":
            assert monotonic() - start < 20
            sleep(0.01)
        current = pair()
        assert all(x["player_solve"] == "idle" for x in current) and files() == [1, 1]
        final = dict(counts)
        assert (
            pair() == current
            and counts == final
            and final == {"fit": 2, "preview_detect": 2, "final_detect": 1}
        )
        print(
            json.dumps(
                {
                    "pending": snapshot,
                    "cumulative": final,
                    "final_files": files(),
                    "release_to_verified_pair_ms": round(
                        (monotonic() - start) * 1000, 2
                    ),
                }
            )
        )


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as directory:
        probe(Path(directory))
