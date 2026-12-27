#!/bin/sh
# Run sequentially. Only one scheduler under test is active at a time.
set -eu
cd "$(dirname "$0")"
: "${BENCH_DIR:?run setup.sh with a dedicated BENCH_DIR first}"
out="${BENCH_DIR}/results"
mkdir -p "$out"
export PYTHONDONTWRITEBYTECODE=1
python3 verify_gangs.py > "$out/checks.jsonl"
cat "$out/checks.jsonl"
python3 run.py --cases train,inference,mixed-gpu --rounds 3 --out "$out"
for mode in backlog live; do
    python3 run.py --sides mini --cases flow500,flow1000,ark,flow-topo,ark-topo --mode "$mode" --rounds 3 --out "$out"
done
python3 run.py --cases pressure --mode backlog --rounds 3 --out "$out"
python3 run.py --cases train,inference --mode live --rounds 3 --out "$out"
python3 run.py --cases stock --sides mini,stock --rounds 3 --out "$out"
python3 audit.py "$out"
python3 report.py "$out" "$out/report.html"
