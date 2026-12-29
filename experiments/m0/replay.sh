#!/bin/sh
# Input is a clean export of the RFC commit, plus its locked virtual environment.
set -eu
: "${REF:?Set REF to the absolute path of a clean 9bffe4e export}"
: "${HOST_PY:?Set HOST_PY to its absolute Python executable}"
export PYTHONPATH="$REF/src:$REF/tests" PYTHONDONTWRITEBYTECODE=1
here="$PWD"
work=$(mktemp -d)
(cd "$REF" && "$HOST_PY" -m pytest -v --tb=short -p no:cacheprovider @"$here/host_cases.txt") > "$work/tests.log" || {
  cat "$work/tests.log"
  exit 1
}
grep -E 'PASSED|passed in' "$work/tests.log" > results/host-tests.txt
"$HOST_PY" gate.py > "$work/gate.json"
"$HOST_PY" host.py > "$work/service.jsonl"
cp "$work/gate.json" "$work/service.jsonl" results/
