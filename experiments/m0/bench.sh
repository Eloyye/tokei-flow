#!/bin/sh
set -eu
cargo build --locked --offline --release
probe="${CARGO_TARGET_DIR:-target}/release/m0-comparison"
"$probe" check > results/trace.csv
echo 'engine,segments,case,p50_ns,p95_ns' > results/planning.csv
echo 'engine,peak_rss_bytes' > results/memory.csv
for mode in explicit salsa; do
  if [ "$(uname -s)" = Darwin ]; then
    timing=$(mktemp)
    if ! /usr/bin/time -l "$probe" "$mode" >> results/planning.csv 2>"$timing"; then
      cat "$timing" >&2
      exit 1
    fi
    awk -v mode="$mode" '/maximum resident set size/ {print mode "," $1}' "$timing" >> results/memory.csv
  else
    "$probe" "$mode" >> results/planning.csv
  fi
done
