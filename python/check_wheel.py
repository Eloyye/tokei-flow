"""Test an installed release wheel from outside the source tree.

Pass a wheel built for this interpreter, or nothing to build one first.
"""

import platform
import subprocess
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def main():
    print(platform.platform(), sys.version, flush=True)
    (ROOT / "target").mkdir(exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="check-wheel-", dir=ROOT / "target") as tmp:
        work = Path(tmp)
        if len(sys.argv) > 1:
            wheel = Path(sys.argv[1]).resolve()
        else:
            subprocess.run(
                ["maturin", "build", "--release", "--locked", "-i", sys.executable, "--out", work],
                cwd=ROOT,
                check=True,
            )
            (wheel,) = work.glob("*.whl")
        env = work / "clean"
        subprocess.run([sys.executable, "-m", "venv", env], check=True)
        python = env / "bin" / "python"

        def run(*args, capture=False):
            return subprocess.run(
                [python, "-I", *args], check=True, cwd=work, capture_output=capture
            ).stdout

        run("-m", "pip", "install", "--no-index", "--no-deps", wheel)
        run("-m", "unittest", "discover", "-v", "-s", ROOT / "python" / "tests")
        example = ROOT / "python" / "examples" / "basic_incremental.py"
        run(example)
        run(ROOT / "python" / "examples" / "two_stage_trial.py")
        (work / "graph.json").write_bytes(run(example, "--export", capture=True))
        run(ROOT / "python" / "examples" / "diagnose_change.py", "--out", work)
        graph, before, after, profile = (
            work / name for name in ("graph.json", "before.json", "after.json", "profile.json")
        )
        for arguments in (
            ["inspect", graph, "--target", "C", "--json"],
            ["inspect", after, "--html", "--profile", profile],
            ["compare", before, after],
            ["profile", profile],
        ):
            wheel_output, native_output = (
                subprocess.run(
                    [*command, *arguments], check=True, cwd=ROOT, capture_output=True
                ).stdout
                for command in (
                    [env / "bin" / "tokeiflow"],
                    ["cargo", "run", "--locked", "-q", "-p", "tokeiflow-inspect", "--"],
                )
            )
            if wheel_output != native_output:
                raise RuntimeError(f"native and wheel output differs for {arguments[0]}")


if __name__ == "__main__":
    main()
