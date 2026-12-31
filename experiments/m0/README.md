# M0 Baseline Probes

[Project README](../../README.md) · [M0 Findings](../../docs/history/milestones/M0-findings.md) · [ADR 0001](../../docs/history/decisions/0001-m0-engine.md)

> [!NOTE]
> **Archived M0 experiment.** This directory preserves the standalone feasibility probes, traces, and recorded measurements that informed [ADR 0001](../../docs/history/decisions/0001-m0-engine.md). It is explicitly excluded from the production Cargo workspace (`Cargo.toml`). The production library lives in [`crates/tokeiflow`](../../crates/tokeiflow/README.md).

These are bounded experiments whose graph shape, data types, and test instrumentation are specific to the M0 fixtures. Run commands from this directory (`experiments/m0`). Replay scripts overwrite their named result files—copy the directory first if you want to retain the original recorded measurements.

## Standalone descriptor comparison

Use Rust 1.95.0 and Python 3.15 for the recorded environment. No `pb-tokei` import is needed for this section.

```sh
cargo fetch --locked
cargo run --locked --offline --release -- check
sh bench.sh
python3 scenarios.py
```

[trace.tsv](trace.tsv) is an ordered script of raw input descriptors, expected strict decisions and first changed inputs. A synthetic calibration value divided by two gives the resolved geometry identifier. The actual player version participates in both keys. A different desired version defers strict reads. A pending flight can use the last actual player version under the preview rule.

The [explicit](src/explicit.rs) and [tracked](src/tracked.rs) candidates derive two dependency tuples. The [driver](src/main.rs) checks both against directly calculated tuples, inspects twice, compares against hand-written decisions and only then simulates completed evidence. There are no worker calls. History, first-change explanations and the provisional catalog live in the common driver. The candidate comparison isolates descriptor work.

[Planning results](results/planning.csv) are nanoseconds per **whole sweep** of both targets for every segment. Each case discards 10 iterations and records 100. The reported p50 and p95 use sorted observations 50 and 95. Cold includes construction and drop. The two edit loops alternate one value in the first segment. Use a quiet machine. A single-segment time close to timer resolution has little comparative value. [Memory](results/memory.csv) uses the macOS process high-water mark for each separate run up to 3,000 segments. The timing script needs access to process accounting on macOS.

[scenarios.py](scenarios.py) contains independent sampling and lifecycle examples. The lifecycle trace columns are action, generation, target key, consumer, attempt ID, cumulative starts and the list of attempts allowed to publish. These are specification examples, not concurrent runtime tests.

## Reference host

Use a clean temporary export of the pinned commit. The existing checkout remains untouched. The fixture tests need the locked runtime and test dependencies. No application database, real media, credentials, model weights or cloud jobs are required.

```sh
set -eu
host=../../../pb-tokei
scratch=$(mktemp -d)
export REF="$scratch/ref"
export HOST_PY="$scratch/venv/bin/python"
mkdir "$REF"
git -C "$host" archive 9bffe4eb2aaa1013cdf8fa5ff2b5d1711e57ca00 src tests pyproject.toml uv.lock | tar -x -C "$REF"
uv venv --python 3.15.2 "$scratch/venv"
(cd "$REF" && uv export --frozen --no-emit-project --no-header -o "$scratch/all.txt" >/dev/null)
uv pip install --python "$HOST_PY" --no-deps --require-hashes -r "$scratch/all.txt"
sh replay.sh
```

- [host_cases.txt](host_cases.txt) selects existing host regressions using synthetic data and fakes.
- [gate.py](gate.py) holds a player solve, asks both HTTP endpoints twice and checks final publication after release. It uses the real flight fitter and local event detector.
- [host.py](host.py) generates consecutive copies of a seeded 200-frame synthetic rally. It first compares fresh and reloaded outputs. It then primes disk and replaces the in-memory service before timing repeated pending reads. The serial wrapper adds a bounded preview lookup after ball retrieval, leaving the host source unchanged. It is deliberately unsuitable for concurrent production use.
- [Service results](results/service.jsonl) include a fresh-service observation followed by median and p95 milliseconds after 10 warm-ups. Worker starts and compressed bytes passed to the layer-2 decoder cover only the 100 measured requests. Process peak memory is cumulative, including imports. Bytes decoded do not measure physical disk reads.

## Python boundary

With maturin 1.17.3 on PATH, a fresh Python 3.15 environment and the locked Cargo dependencies, build and install into a separate interpreter.

```sh
work=$(mktemp -d)
uv venv --python 3.15.2 "$work/iso"
maturin build --release --locked --offline -m binding/Cargo.toml -i "$work/iso/bin/python" -o "$work/wheels"
uv pip install --offline --python "$work/iso/bin/python" "$work"/wheels/*.whl
"$work/iso/bin/python" -I binding/check.py
```

[The binding](binding/src/lib.rs) owns a callable and forwards a numeric handle. [The check](binding/check.py) exercises error translation and object lifetime. Times are p50 and p95 nanoseconds per call from 100 batches of 10,000 calls after 10 warm-up batches. The numbers include the harness call. They do not model arrays, threading or subscription overhead.

### Linux x86-64 compatibility

Use a dedicated build context with only the probes and vendored dependencies. The image references are pinned to the manifests used for this run.

```sh
ctx=$(mktemp -d)
mkdir "$ctx/.cargo"
cp -R Cargo.toml Cargo.lock src trace.tsv binding linux.Dockerfile "$ctx/"
cargo vendor --locked --offline "$ctx/vendor" >/dev/null
printf '[source.crates-io]\nreplace-with="local"\n[source.local]\ndirectory="/input/vendor"\n' > "$ctx/.cargo/config.toml"
docker build --platform linux/amd64 --progress=plain -f "$ctx/linux.Dockerfile" "$ctx"
```

### Relocated macOS backend

After the reference export and macOS wheel build above, use a new temporary bundle. The interpreter below must be the staged, disposable copy. The host source is copied directly for the import check.

```sh
uv python install 3.15.2 --no-bin --install-dir "$work/runtime"
app="$work/M0.app"
mkdir -p "$app/Contents/Resources"
cp -R "$work"/runtime/cpython-3.15.2-macos-aarch64-none "$app/Contents/Resources/python"
backend="$app/Contents/Resources/python/bin/python3"
(cd "$REF" && uv export --frozen --no-dev --no-emit-project --no-header -o "$work/runtime.txt" >/dev/null)
uv pip install --python "$backend" --break-system-packages --link-mode copy --require-hashes --no-deps -r "$work/runtime.txt"
uv pip install --python "$backend" --break-system-packages --link-mode copy "$work"/wheels/*.whl
sh binding/bundle.sh "$app" "$REF/src"
mv "$app" "$work/Relocated.app"
PB_TOKEI_STATE_DIR="$work/state" "$work/Relocated.app/Contents/MacOS/Probe"
```

This invokes the relocated app's backend entry point with an isolated interpreter and a real host sampler. It omits the desktop frontend, distribution signing, notarization and DMG installation.

## License

Licensed under the [MIT License](../../LICENSE).
