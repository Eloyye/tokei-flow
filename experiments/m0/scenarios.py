"""Small executable acceptance examples, independent of both the host and Rust."""

import json
from collections import defaultdict


def sampling():
    def samples(span, origin):
        a, b = span
        return {a, b} | {i for i in range(a, b + 1) if (i - origin) % 4 == 0}

    cases = [
        ("split", [(100, 120)], [(100, 111), (112, 120)], 1, 1),
        ("resize", [(100, 120)], [(101, 120)], 5, 1),
        ("merge", [(100, 109), (110, 120)], [(100, 120)], 2, 0),
    ]
    for name, before, after, relative, default in cases:
        for grid, missing in [("relative", relative), ("global", default)]:

            def frames(s, grid=grid):
                return samples(s, s[0] if grid == "relative" else 0)

            old = set.union(*map(frames, before))
            new = set.union(*map(frames, after))
            assert len(new - old) == missing
            assert all(s not in before for s in after)
            yield {
                "case": name,
                "grid": grid,
                "required": sorted(new),
                "missing": sorted(new - old),
                "exact_only": len(new),
                "sparse": missing,
            }


def lifecycle():
    # Scripted control-plane oracle only. No threads, worker execution or host claims.
    waiting = defaultdict(set)
    running = {}
    failed = set()
    published = []
    trace = []
    next_id = 0
    for action, gen, key, consumer, attempt in [
        ("subscribe", 1, "A", "left", 1),
        ("subscribe", 1, "A", "right", 1),
        ("detach", 1, "A", "left", 1),
        ("edit", 2, "B", "right", 2),
        ("edit", 3, "A", "right", 3),
        ("complete", 2, "B", "", 2),
        ("complete", 1, "A", "", 1),
        ("complete", 3, "A", "", 3),
        ("subscribe", 4, "C", "left", 4),
        ("detach", 4, "C", "left", 4),
        ("complete", 4, "C", "", 4),
        ("subscribe", 5, "D", "left", 5),
        ("fail", 5, "D", "", 5),
        ("poll", 5, "D", "left", 5),
        ("retry", 5, "D", "left", 6),
        ("retry", 5, "D", "right", 6),
        ("complete", 5, "D", "", 6),
    ]:
        if action in ("subscribe", "edit", "retry"):
            if action == "retry":
                failed.discard(key)
            desired = gen, key
            if desired not in running:
                next_id += 1
                running[desired] = next_id
            assert running[desired] == attempt
            waiting[attempt].add(consumer)
        elif action == "detach":
            waiting[attempt].remove(consumer)
            if not waiting[attempt]:
                running.pop((gen, key))
        elif action == "poll":
            assert key in failed and (gen, key) not in running
        elif action == "fail":
            failed.add(key)
            running.pop((gen, key))
        elif action == "complete":
            eligible = running.get((gen, key)) == attempt and bool(waiting[attempt])
            if eligible:
                running.pop((gen, key))
                if desired == (gen, key):
                    published.append(attempt)
        trace.append([action, gen, key, consumer, attempt, next_id, published.copy()])
    assert published == [3, 6] and next_id == 6 and not running
    return trace


if __name__ == "__main__":
    print(
        json.dumps({"coverage": list(sampling()), "lifecycle": lifecycle()}, indent=2)
    )
