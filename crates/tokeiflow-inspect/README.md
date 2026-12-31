# `tokeiflow-inspect`

Read-only offline graph, snapshot, and profile inspector library and `tokeiflow` CLI binary for [TokeiFlow](../../README.md).

`tokeiflow-inspect` validates and inspects versioned JSON documents exported by `tokeiflow` without loading application code, executing callbacks, or modifying input files. It powers both the standalone Rust `tokeiflow` binary and the `tokeiflow` command installed by the Python wheel.

## CLI Usage

Run directly via Cargo from the workspace root:

```sh
cargo run --locked -p tokeiflow-inspect -- inspect graph.json
cargo run --locked -p tokeiflow-inspect -- inspect graph.json --target C --json
cargo run --locked -p tokeiflow-inspect -- compare before.json after.json
cargo run --locked -p tokeiflow-inspect -- profile profile.json
cargo run --locked -p tokeiflow-inspect -- inspect after.json --html --profile profile.json > graph.html
```

Or use `-` to read a document from standard input:

```sh
python -I python/examples/basic_incremental.py --export \
  | cargo run --locked -q -p tokeiflow-inspect -- inspect - --target C
```

### Subcommands

| Command | Description |
|---|---|
| `inspect FILE [--target NODE] [--json \| --html [--profile PROFILE]]` | Inspect an exported graph or provenance snapshot, optionally restricted to a target's upstream dependency closure or rendered as a self-contained offline HTML graph viewer |
| `compare BEFORE AFTER [--json]` | Explain which nodes changed between two provenance snapshots and list their direct causes |
| `profile FILE` | Display per-node run counts, reuse counts, queue waits, and execution durations |

## Library API

As a Rust library, `tokeiflow_inspect` exposes helpers for exporting, comparing, and rendering documents:

- `export` / `export_snapshot` / `export_profile` — serialize validated v1 JSON documents
- `compare` — produce structured `SnapshotComparison` reports
- `view` — render the self-contained offline HTML viewer
- `run` — programmatic entry point matching the CLI interface

## Document Limits & Privacy

- Graph exports are capped at **1 MiB**; snapshots and profiles are capped at **16 MiB**.
- All documents are validated before use; invalid inputs exit with status code `2` and never echo document contents in error messages.
- Exported files contain structural names, content/key hashes, and timings—never input, parameter, or result values.
- The `--html` viewer embeds all assets inline and sets a strict Content Security Policy blocking all network requests.

## Testing

```sh
cargo test --locked -p tokeiflow-inspect --all-features
```

## Documentation

See the [Developer Tooling Guide](../../docs/guides/tooling.md) for snapshot comparison semantics, profiling fields, and viewer keyboard controls.

## License

Licensed under the [MIT License](../../LICENSE).
