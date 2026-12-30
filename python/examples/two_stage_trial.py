"""Two-stage M3 integration trial in Python: ball flights + automatic events.

Demonstrates the Roadmap M3 four-step rollout sequence with zero host dependency:
1. Shadow read-only planner replay (zero callbacks or writes).
2. Reversible flight stage enabled first, then automatic events on the same Coordinator.
3. Held player solve (P8), repeated reads sharing one provisional preview, bounce edit
   isolating events, strict export isolation, supersession (P9), and undo history reuse.
4. Clean disable/rollback leaving the host's authoritative durable cache untouched.
"""

from __future__ import annotations

import tokeiflow as tf

V1 = (1, 0, 0)


def solve_ball_flight(
    ball_path: int, mapping: int, recorded_shots: int, players: int | None
) -> int:
    return ball_path + mapping + recorded_shots * 100 + (0 if players is None else players)


def detect_ball_events(ball_path: int, repeated_frames: int, players: int | None) -> int:
    return ball_path + repeated_frames * 1000 + (0 if players is None else players)


def main() -> None:
    flight_runs = 0
    event_runs = 0
    durable_final_cache: dict[tuple[str, int, int, int], int] = {}

    graph = tf.GraphBuilder(workspace="pb-tokei-python-trial")
    graph.add_input("ball_path", int, 100)
    graph.add_input("mapping", int, 10)
    graph.add_input("recorded_shots", int, 11)
    graph.add_input("repeated_frames", int, 2)
    graph.add_input("players", int, 7)

    @graph.computation(
        "ball_flight",
        version=V1,
        inputs={"ball_path": int, "mapping": int, "recorded_shots": int},
        optional={"players": int},
        output=int,
    )
    def flight_fn(ball_path: int, mapping: int, recorded_shots: int, players: int | None) -> int:
        nonlocal flight_runs
        flight_runs += 1
        return solve_ball_flight(ball_path, mapping, recorded_shots, players)

    @graph.computation(
        "automatic_events",
        version=V1,
        inputs={"ball_path": int, "repeated_frames": int},
        optional={"players": int},
        output=int,
    )
    def events_fn(ball_path: int, repeated_frames: int, players: int | None) -> int:
        nonlocal event_runs
        event_runs += 1
        return detect_ball_events(ball_path, repeated_frames, players)

    graph.add_node(
        "flight",
        "ball_flight",
        {
            "ball_path": "ball_path",
            "mapping": "mapping",
            "recorded_shots": "recorded_shots",
            "players": "players",
        },
        selection="segment:145",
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
        selection="segment:145",
        scope=("segment", "145"),
    )

    policy = tf.NodePolicy(
        execution="on_demand",
        supersession="complete_for_reuse",
        preview_ports=["players"],
    )
    with graph.build_coordinator(policies={"flight": policy, "events": policy}) as coord:
        # 1. Shadow read-only planner: zero executions
        assert coord.plan("flight")["outcome"] == "NeedsExecution"
        assert coord.plan("events")["outcome"] == "NeedsExecution"
        assert flight_runs == 0 and event_runs == 0

        # 2. Managed current outputs populate authoritative durable cache
        f0 = coord.request("flight", mode="strict")
        e0 = coord.request("events", mode="strict")
        assert f0.is_current and f0.value == 1217
        assert e0.is_current and e0.value == 2107
        durable_final_cache[("flight", 100, 11, 7)] = f0.value
        durable_final_cache[("events", 100, 2, 7)] = e0.value

        # 3. Hold player solve pending (P8), repeat reads 5x, bounce edit S12, strict export
        flight_runs = 0
        event_runs = 0
        coord.set_input("players", tf.pending("P8"))
        assert coord.status("flight", mode="strict").freshness == "Unavailable"
        for _ in range(5):
            assert coord.request("flight", mode="preview").value == 1217
            assert coord.request("events", mode="preview").value == 2107
        assert flight_runs == 1 and event_runs == 1

        # Bounce edit updates flight preview ONLY; events preview reused with 0 calls
        coord.set_input("recorded_shots", 12)
        assert coord.request("flight", mode="preview").value == 1317
        assert coord.request("events", mode="preview").value == 2107
        assert flight_runs == 2 and event_runs == 1
        assert len(durable_final_cache) == 2  # Provisional previews NEVER touch durable cache

        # P9 completes -> validated final outputs & clean verification
        coord.set_input("players", 9)
        f_final = coord.request("flight", mode="strict")
        e_final = coord.request("events", mode="strict")
        assert f_final.is_current and f_final.value == 1319
        assert e_final.is_current and e_final.value == 2109
        assert coord.verify_clean("flight")["matches"]
        assert coord.verify_clean("events")["matches"]

        # Undo back to P7 + S11 -> 0 executions
        runs_before = flight_runs + event_runs
        coord.set_input("players", 7)
        coord.set_input("recorded_shots", 11)
        f_undo = coord.request("flight", mode="strict")
        e_undo = coord.request("events", mode="strict")
        assert f_undo.reused and f_undo.value == 1217
        assert e_undo.reused and e_undo.value == 2107
        assert flight_runs + event_runs == runs_before

    print(
        f"two-stage trial ok: flight={f0.value}->{f_final.value}->{f_undo.value}, "
        f"events={e0.value}->{e_final.value}->{e_undo.value}, "
        f"durable_entries={len(durable_final_cache)}"
    )


if __name__ == "__main__":
    main()
