# M2 · Python integration

[Roadmap](../roadmap.md) · [RFC interfaces](../rfcs/0001-tokeiflow.md#6-public-interfaces) · [Verification](../verification/strategy.md)

## Session handoff

Base is the merged M1 core (6b1c63f). The M2 request authorizes proceeding. Keep M3 coordination, persistence, publication and host changes out of this milestone.

- Work in progress on the PyO3 0.30.1 adapter and maturin mixed package. Keep the Rust core the default workspace member and the single evaluator.
- Next checks include shared semantic fixtures, exception and ownership tests, offline inspection, example, wheel installation and CI on Linux x86-64 and macOS arm64. M0 packaging results do not verify M2.
- On the original cloud machine, run `export CARGO_HOME=/workspace/.cargo RUSTUP_HOME=/workspace/.rustup PATH=/workspace/.cargo/bin:$PWD/.venv/bin:$PATH` if Cargo is absent from PATH. The local .venv contains maturin 1.17.3 on CPython 3.12.

### First checkpoint

The adapter, Python API and example are implemented. `maturin build --locked -i python`, installation into .venv and `python -I python/examples/basic_incremental.py` passed locally (25, 29, 25 with 3, 2, 0 executions). Adapter Clippy passed. Start next with the shared fixture and boundary tests, then the offline CLI, CI, documentation and full validation.

### Conformance checkpoint

First binding commit adca3f9. The shared v1 fixture passed in Rust and Python, including exact artifacts, keys, reasons, pruning and blocked inputs. All 16 Python tests passed via `python -I -m unittest discover -s python/tests -v`. Rust `cargo test --locked --all-features --test conformance` and workspace all-feature Clippy passed. Remaining work starts with versioned offline graph inspection, CI and a clean release-wheel test, documentation and full validation.

### Tooling checkpoint

The standalone Rust CLI and installed Python command share a bounded v1 graph inspector. The Linux x86-64 release wheel passed `python python/check_wheel.py` on CPython 3.12.14 with 18 tests and matching CLI output. Rust core tests with no default features, three inspector tests and strict Python facade type checking passed. The CI matrix requests Python 3.10 and 3.15 on Ubuntu and macOS. Mac hardware has not been verified here. Next run the final wheel and workspace checks, review boundary cases and update README, roadmap and this handoff.
