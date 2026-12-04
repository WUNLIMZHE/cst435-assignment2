#!/usr/bin/env bash
# Baseline: run the SAME mapper and reducer with plain Linux pipes on one
# machine, with no Hadoop at all:  cat | mapper | sort | reducer
#
# Usage:
#   ./local_baseline.sh <local-data-dir> [label]
# Example:
#   ./local_baseline.sh data/1gb plain-python
#
# Adds a line to results.csv and writes the word counts to local_output.txt.
set -euo pipefail

if [ $# -lt 1 ]; then
  sed -n '2,10p' "$0"; exit 1
fi

DATA_DIR="$1"
LABEL="${2:-plain-python}"
HERE="$(cd "$(dirname "$0")" && pwd)"
RESULTS="$HERE/results.csv"
INPUT_MB="$(du -sm "$DATA_DIR" | awk '{print $1}')"

echo "== Local pipeline on $DATA_DIR (${INPUT_MB} MB), no Hadoop"
START=$(date +%s.%N)
cat "$DATA_DIR"/* | python3 "$HERE/mapper.py" | LC_ALL=C sort | python3 "$HERE/reducer.py" > "$HERE/local_output.txt"
END=$(date +%s.%N)
SECONDS_TAKEN="$(awk -v s="$START" -v e="$END" 'BEGIN{printf "%.1f", e-s}')"

[ -f "$RESULTS" ] || echo "timestamp,label,active_nodes,input,input_mb,reducers,combiner,seconds,status" > "$RESULTS"
echo "$(date '+%Y-%m-%d %H:%M:%S'),$LABEL,0,$DATA_DIR,$INPUT_MB,1,0,$SECONDS_TAKEN,ok" >> "$RESULTS"

echo "== Finished in ${SECONDS_TAKEN}s. Logged to $RESULTS"
echo "== Top 10 words:"
sort -t$'\t' -k2,2nr "$HERE/local_output.txt" | head -n 10
