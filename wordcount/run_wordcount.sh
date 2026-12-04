#!/usr/bin/env bash
# Run the Python word count on Hadoop, time it, and log the result.
#
# Usage:
#   ./run_wordcount.sh <hdfs-input-dir> <label> [reducers]
#
# Examples:
#   ./run_wordcount.sh input/books   single-node
#   ./run_wordcount.sh input/1gb     3-workers 3
#   COMBINER=1 ./run_wordcount.sh input/1gb 3-workers-combiner 3
#
# Every run adds one line to results.csv (in this folder) so you can build
# the performance table/chart for your report.
set -uo pipefail

if [ $# -lt 2 ]; then
  sed -n '2,13p' "$0"; exit 1
fi

INPUT="$1"
LABEL="$2"
REDUCERS="${3:-2}"
HERE="$(cd "$(dirname "$0")" && pwd)"
OUTPUT="output/wordcount-${LABEL}"
RESULTS="$HERE/results.csv"

: "${HADOOP_HOME:?HADOOP_HOME is not set - did you add it to ~/.bashrc and run 'source ~/.bashrc'?}"
JAR="$(ls "$HADOOP_HOME"/share/hadoop/tools/lib/hadoop-streaming-*.jar 2>/dev/null | head -n1)"
[ -n "$JAR" ] || { echo "hadoop-streaming jar not found under $HADOOP_HOME"; exit 1; }

ACTIVE_NODES="$(yarn node -list 2>/dev/null | awk '$2=="RUNNING"{n++} END{print n+0}')"
INPUT_BYTES="$(hdfs dfs -du -s "$INPUT" 2>/dev/null | awk '{print $1}')"
[ -n "$INPUT_BYTES" ] || { echo "Input '$INPUT' not found in HDFS (try: hdfs dfs -ls $INPUT)"; exit 1; }
INPUT_MB="$(awk -v b="$INPUT_BYTES" 'BEGIN{printf "%.1f", b/1048576}')"

EXTRA=()
if [ "${COMBINER:-0}" = "1" ]; then
  EXTRA+=(-combiner "python3 reducer.py")
fi

echo "== Word count: input=$INPUT (${INPUT_MB} MB), active NodeManagers=$ACTIVE_NODES, reducers=$REDUCERS, combiner=${COMBINER:-0}"
hdfs dfs -rm -r -f -skipTrash "$OUTPUT" >/dev/null 2>&1

START=$(date +%s.%N)
# Generic options (-D, -files) must come BEFORE the streaming options.
hadoop jar "$JAR" \
  -D mapreduce.job.name="wordcount-${LABEL}" \
  -D mapreduce.job.reduces="$REDUCERS" \
  -files "$HERE/mapper.py,$HERE/reducer.py" \
  -mapper "python3 mapper.py" \
  -reducer "python3 reducer.py" \
  "${EXTRA[@]}" \
  -input "$INPUT" \
  -output "$OUTPUT"
RC=$?
END=$(date +%s.%N)

SECONDS_TAKEN="$(awk -v s="$START" -v e="$END" 'BEGIN{printf "%.1f", e-s}')"
STATUS=$([ $RC -eq 0 ] && echo ok || echo FAILED)

[ -f "$RESULTS" ] || echo "timestamp,label,active_nodes,input,input_mb,reducers,combiner,seconds,status" > "$RESULTS"
echo "$(date '+%Y-%m-%d %H:%M:%S'),$LABEL,$ACTIVE_NODES,$INPUT,$INPUT_MB,$REDUCERS,${COMBINER:-0},$SECONDS_TAKEN,$STATUS" >> "$RESULTS"

echo
echo "== Finished in ${SECONDS_TAKEN}s (status: $STATUS). Logged to $RESULTS"
if [ $RC -eq 0 ]; then
  echo "== Top 10 words:"
  hdfs dfs -cat "$OUTPUT"/part-* | sort -t$'\t' -k2,2nr | head -n 10
  echo "(full output in HDFS: $OUTPUT)"
fi
exit $RC
