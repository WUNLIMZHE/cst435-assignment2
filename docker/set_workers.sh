#!/usr/bin/env bash
# Docker version of set_workers.sh. Run on YOUR LAPTOP, inside the docker folder.
#
# Starts the YARN NodeManager on worker1..workerN and stops it on the others,
# so only N containers do computing. HDFS keeps running on all workers.
#
# Usage:   ./set_workers.sh <N>        (N = 1, 2 or 3)
set -euo pipefail
N="${1:?Usage: ./set_workers.sh <number-of-workers 1-3>}"
cd "$(dirname "$0")"

for i in 1 2 3; do
  if [ "$i" -le "$N" ]; then
    echo "start NodeManager on worker$i"
    docker compose exec -T "worker$i" yarn --daemon start nodemanager 2>&1 | grep -v 'is running as process' || true
  else
    echo "stop  NodeManager on worker$i"
    docker compose exec -T "worker$i" yarn --daemon stop nodemanager 2>&1 | grep -v 'no nodemanager to stop' || true
  fi
done

echo "Waiting for the ResourceManager to update..."
sleep 15
docker compose exec -T master yarn node -list
