"""Run with an installed tokeiflow wheel. No host application or media required."""

import argparse

from tokeiflow import GraphBuilder


def double(x):
    return 2 * x


def make_engine():
    graph = GraphBuilder()
    a = graph.add_input("A", int, 5)
    b = graph.add_input("B", int, 10)
    graph.register("double", double, version=(1, 0, 0), inputs={"x": int}, output=int)

    @graph.computation("add_five", version=(1, 0, 0), inputs={"x": int}, output=int)
    def add_five(x):
        return x + 5

    @graph.computation("sum", version=(1, 0, 0), inputs={"lhs": int, "rhs": int}, output=int)
    def total(lhs, rhs):
        return lhs + rhs

    c = graph.add_node("C", "double", {"x": a})
    d = graph.add_node("D", "add_five", {"x": b})
    graph.add_node("E", "sum", {"lhs": c, "rhs": d})
    return graph.build()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--export", action="store_true", help="write graph JSON to stdout and exit")
    engine = make_engine()
    if parser.parse_args().export:
        print(engine.export_graph())
        raise SystemExit(0)
    for a in (5, 7, 5):
        engine.set_input("A", a)
        result = engine.evaluate("E")
        print(f"A={a} E={result.value} executed={result.explanation['executed_count']}")
