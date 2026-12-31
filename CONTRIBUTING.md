# Contributing to TokeiFlow

Thank you for your interest in contributing to TokeiFlow!

By participating in this project, you agree to abide by the [Code of Conduct](CODE_OF_CONDUCT.md). All contributions are licensed under the [MIT License](LICENSE).

## Prerequisites

- **Rust:** `1.88+` stable with `rustfmt` and `clippy` (see [`rust-toolchain.toml`](rust-toolchain.toml))
- **Python:** `3.10+` GIL-enabled CPython with `venv` support
- **Python dev tools:** `maturin`, `ruff`, and `mypy` (versions pinned in [`.github/workflows/ci.yml`](.github/workflows/ci.yml))
- **Supported platforms:** Linux x86-64 and macOS arm64

## Getting Started

1. Fork and clone the repository:

   ```sh
   git clone https://github.com/Eloyye/tokei-flow.git
   cd tokei-flow
   ```

2. Create a Python virtual environment and install the package in editable or local build mode:

   ```sh
   python3 -m venv .venv
   . .venv/bin/activate
   python -m pip install .
   ```

3. Run the standalone Rust core tests (requires no Python installation):

   ```sh
   cargo test --locked -p tokeiflow --no-default-features
   ```

## Local Verification Checklist

Before opening a pull request, run the same checks enforced by [CI](.github/workflows/ci.yml):

### Rust

```sh
cargo fmt --all -- --check
cargo test --locked -p tokeiflow --no-default-features
cargo clippy --locked --workspace --all-targets --all-features -- -D warnings
cargo test --locked --workspace --all-features
RUSTDOCFLAGS="-D warnings" cargo doc --locked --workspace --no-deps --all-features
```

### Python & Wheel

```sh
ruff format --check python
ruff check python
mypy --strict python/tokeiflow
python python/check_wheel.py
```

### Extended Verification (When Modifying Core Semantics)

If your change affects identity hashing, publication authority, temporal grid arithmetic, scheduling decisions, or external dispatch authorization, also consider running:

```sh
PROPTEST_CASES=1024 cargo test --locked --test proptest_differential --all-features
cargo kani --tests -p tokeiflow --output-format=terse --jobs
```

## Coding & Verification Standards

- **Safe Rust core:** The workspace enforces `unsafe_code = "forbid"`, strict Clippy (`pedantic`, `unwrap_used`, `expect_used`, `panic`), and `missing_docs = "warn"`. Avoid `unwrap()`/`expect()`/`panic!()` in library code.
- **No silent approximations:** Numerical identity uses exact IEEE-754 bit representations by default (rejecting `NaN`). Any non-exact equivalence must be explicit, opt-in, and versioned.
- **Shared cross-language conformance:** Behavior changes exposed to both Rust and Python should be covered in the shared versioned fixtures under [`fixtures/`](fixtures/) and exercised by both Rust (`crates/tokeiflow/tests/conformance.rs`) and Python (`python/tests/test_conformance.py`).
- **Observable behavior over internals:** Follow the [Verification Strategy](docs/verification/strategy.md)—prefer behavioral assertions, clean-run oracle comparisons, and controlled clocks/executors over fragile sleep-based or implementation-coupled tests.
- **Preserve core independence:** Keep [`crates/tokeiflow`](crates/tokeiflow/README.md) buildable and testable with `--no-default-features` and zero Python or host-application dependencies.

## Pull Request Process

1. Create a focused branch off `main` (for example, `fix/cycle-diagnostic` or `feat/snapshot-filter`).
2. Keep commits clean and descriptive.
3. Update relevant documentation under [`docs/`](docs/README.md) and add an entry under `[Unreleased]` in [`CHANGELOG.md`](CHANGELOG.md) for user-visible changes.
4. Open a pull request against `main` describing the motivation, changes, and verification performed.

## Releasing

1. Set the version in `Cargo.toml`, run `cargo check --workspace` to update `Cargo.lock`, and move the `[Unreleased]` changelog entries under the new version.
2. After that is on `main`, push a tag named after the version, such as `v0.1.1`. [`release.yml`](.github/workflows/release.yml) builds and tests the wheels, then publishes them with the changelog entry.

## Reporting Bugs & Feature Requests

- Open a [GitHub Issue](https://github.com/Eloyye/tokei-flow/issues) with a minimal reproduction (graph definition, inputs, expected vs. observed behavior, and Rust/Python versions).
- For security vulnerabilities, **do not** open a public issue; follow [SECURITY.md](SECURITY.md).
