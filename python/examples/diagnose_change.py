"""Find out why a result changed. Run with an installed tokeiflow wheel.

    python diagnose_change.py --out report

writes files for tokeiflow compare, tokeiflow profile and tokeiflow inspect --html.
"""

import argparse
from pathlib import Path

import tokeiflow as tf


def make_engine(smoothing_version):
    """A small pipeline. A release that changes smoothing gets a new version."""
    graph = tf.GraphBuilder(workspace="diagnose-change")
    graph.add_input("positions", list, [1, 2, 9, 4, 5])
    graph.add_input("court_width", int, 10)

    @graph.computation("smooth", version=smoothing_version, inputs={"positions": list}, output=list)
    def smooth(positions):
        radius = 1 if smoothing_version < (2, 0, 0) else 2
        windows = (positions[max(0, i - radius) : i + radius + 1] for i in range(len(positions)))
        return [sum(window) // len(window) for window in windows]

    @graph.computation(
        "furthest", version=(1, 0, 0), inputs={"path": list, "width": int}, output=int
    )
    def furthest(path, width):
        return min(max(path), width)

    @graph.computation("in_court", version=(1, 0, 0), inputs={"x": int, "width": int}, output=bool)
    def in_court(x, width):
        return x <= width

    graph.add_node("path", "smooth", {"positions": "positions"})
    graph.add_node("reach", "furthest", {"path": "path", "width": "court_width"})
    graph.add_node("valid", "in_court", {"x": "reach", "width": "court_width"})
    return graph.build()


def outcomes(comparison):
    """Return the nodes that differ, with the direct reasons."""
    return {
        entry["node"]: (entry["outcome"], entry["causes"])
        for entry in comparison["nodes"]
        if entry["outcome"] != "Unchanged"
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, help="write the exported files to this directory")
    out = parser.parse_args().out

    before = make_engine((1, 0, 0))
    before.evaluate("valid")
    old = before.export_snapshot("release 1")

    after = make_engine((2, 0, 0))
    after.start_profiling()
    after.evaluate("valid")
    new = after.export_snapshot("release 2")

    for node, (outcome, causes) in outcomes(tf.compare_snapshots(old, new)).items():
        print(f"{node}: {outcome}")
        for cause in causes:
            print(f"    {cause}")
    for entry in after.profile()["nodes"]:
        print(f"{entry['node']}: ran {entry['completed']}, reused {entry['reused']}")

    if out:
        out.mkdir(parents=True, exist_ok=True)
        for name, text in (
            ("before.json", old),
            ("after.json", new),
            ("profile.json", after.export_profile()),
        ):
            (out / name).write_text(text, encoding="utf-8")


if __name__ == "__main__":
    main()
