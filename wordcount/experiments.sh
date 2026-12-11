#!/bin/bash
# Runs every configuration until it has $RUNS successful runs in results.csv.
# Safe to stop at any time and start again: it continues where it left off.
cd "$(dirname "$0")"
RUNS=${RUNS:-3}
done_runs() { awk -F, -v l="$1" '$2==l && $9=="ok"{n++} END{print n+0}' results.csv 2>/dev/null || echo 0; }

for rep in $(seq 1 "$RUNS"); do
  echo "===== Round $rep of $RUNS ====="
  for n in 1 2 3 4; do
    label="${n}-vm"; [ "$n" -gt 1 ] && label="${n}-vms"
    todo=()
    for job in "input/books:${label}-books" "input/50mb:${label}-50mb" "input/1gb:${label}"; do
      [ "$(done_runs "${job#*:}")" -lt "$rep" ] && todo+=("$job")
    done
    [ ${#todo[@]} -eq 0 ] && continue
    ./set_workers.sh "$n"
    for job in "${todo[@]}"; do ./run_wordcount.sh "${job%%:*}" "${job#*:}" 4; done
  done
  if [ "$(done_runs 4-vms-combiner)" -lt "$rep" ]; then
    ./set_workers.sh 4
    COMBINER=1 ./run_wordcount.sh input/1gb 4-vms-combiner 4
  fi
  for d in books 50mb 1gb; do
    [ "$(done_runs "plain-python-$d")" -lt "$rep" ] && ./local_baseline.sh "data/$d" "plain-python-$d"
  done
done
echo "===== ALL DONE ====="
