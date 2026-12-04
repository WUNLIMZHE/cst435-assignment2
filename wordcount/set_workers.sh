#!/usr/bin/env bash
# Multi-node (VM / real machines) only. Run on the MASTER.
#
# Choose how many workers do COMPUTING for the next experiment, by starting
# the YARN NodeManager on the first N hosts in the workers file and stopping
# it on the rest. HDFS (DataNodes) keeps running everywhere, so the data
# stays where it is and only the number of computers doing work changes.
#
# Usage:
#   ./set_workers.sh <N>
# Example:
#   ./set_workers.sh 1    # only worker1 runs tasks
#   ./set_workers.sh 3    # worker1..worker3 run tasks
set -euo pipefail

N="${1:?Usage: ./set_workers.sh <number-of-workers>}"
: "${HADOOP_HOME:?HADOOP_HOME is not set}"
WORKERS_FILE="${HADOOP_CONF_DIR:-$HADOOP_HOME/etc/hadoop}/workers"
YARN="$HADOOP_HOME/bin/yarn"

mapfile -t HOSTS < <(grep -v '^\s*#' "$WORKERS_FILE" | sed '/^\s*$/d')
if [ "$N" -lt 1 ] || [ "$N" -gt "${#HOSTS[@]}" ]; then
  echo "N must be between 1 and ${#HOSTS[@]} (hosts in $WORKERS_FILE)"; exit 1
fi

for i in "${!HOSTS[@]}"; do
  host="${HOSTS[$i]}"
  if [ "$i" -lt "$N" ]; then
    echo "start NodeManager on $host"
    ssh "$host" "$YARN --daemon start nodemanager" 2>&1 | grep -v 'is running as process' || true
  else
    echo "stop  NodeManager on $host"
    ssh "$host" "$YARN --daemon stop nodemanager" 2>&1 | grep -v 'no nodemanager to stop' || true
  fi
done

echo "Waiting for the ResourceManager to update..."
sleep 15
yarn node -list
