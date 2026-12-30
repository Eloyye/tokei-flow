"""Build and test the installed release wheel from outside the source tree."""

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
        document = run(example, "--export", capture=True)
        outputs = []
        for command in (
            [env / "bin" / "tokeiflow"],
            ["cargo", "run", "--locked", "-q", "-p", "tokeiflow-inspect", "--"],
        ):
            outputs.append(
                subprocess.run(
                    [*command, "inspect", "-", "--target", "C", "--json"],
                    input=document,
                    check=True,
                    cwd=ROOT,
                    capture_output=True,
                ).stdout
            )
        if outputs[0] != outputs[1]:
            raise RuntimeError("native and wheel CLI output differs")


if __name__ == "__main__":
    main()
