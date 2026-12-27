#!/usr/bin/env bash
# =============================================================================
# Full performance experiment: the original books corpus + 1, 2, 4 and 8 GB.
#
# Datasets are done ONE AT A TIME, so the disks never hold more than one big
# dataset:
#   1. generate it locally and upload it to HDFS (if it isn't there yet)
#   2. run every configuration until it has $RUNS successful runs:
#        Hadoop on 1, 2, 3, 4 VMs, Hadoop + combiner on 4 VMs, plain Python
#   3. delete the generated 1/2/4/8 GB data again to free the disk for the next one
#
# Safe to stop at any time and start again: runs already in results.csv are
# skipped. Meant for a freshly deployed cluster (empty results.csv).
#
# Start it from Cloud Shell with:  ./cluster.sh experiment
# or on the master, so it keeps running after you close SSH:
#   nohup ./experiments.sh >> experiments.log 2>&1 &
#   tail -f experiments.log            # watch (Ctrl+C stops watching, not the job)
#
# Settings (put them in front of the command):
#   RUNS=3                        successful runs per configuration
#   DATASETS="books 1gb 2gb 4gb 8gb"
#   VMS="1 2 3 4"                 Hadoop VM counts for every dataset
#   BIG_DATASETS=""               datasets that only use BIG_VMS. Empty (default) = every VM count
#                                 on every dataset, about 35 h. BIG_DATASETS=8gb = only 4 VMs,
#                                 combiner and plain Python at 8 GB, about 22 h
#   BIG_VMS="4"                   VM counts for BIG_DATASETS
#   REDUCERS=4                    keep the same in every run
#   CLEANUP="1gb 2gb 4gb 8gb"     generated datasets deleted after their runs
#   SKIP_DISK_CHECK=1             don't stop when free disk looks too small
# =============================================================================
set -uo pipefail
cd "$(dirname "$0")" || exit 1

RUNS="${RUNS:-3}"
DATASETS="${DATASETS:-books 1gb 2gb 4gb 8gb}"
VMS="${VMS:-1 2 3 4}"
BIG_DATASETS="${BIG_DATASETS:-}"
BIG_VMS="${BIG_VMS:-4}"
REDUCERS="${REDUCERS:-4}"
CLEANUP="${CLEANUP:-1gb 2gb 4gb 8gb}"
SKIP_DISK_CHECK="${SKIP_DISK_CHECK:-0}"
FILES_PER_DATASET=8                  # 8 files: 1 GB -> 128 MB each, 8 GB -> 1 GB each
MAX_VMS=$(echo "$VMS" | tr ' ' '\n' | sort -n | tail -n1)

log() { echo "[$(date '+%Y-%m-%d %H:%M:%S')] $*"; }
done_runs() {
  [ -f results.csv ] || { echo 0; return; }
  awk -F, -v l="$1" '$2==l && $9=="ok"{n++} END{print n+0}' results.csv
}
in_list() { case " $2 " in *" $1 "*) return 0 ;; esac; return 1; }
size_gb() { case "$1" in *gb) echo "${1%gb}" ;; *) echo 0 ;; esac; }   # books -> 0
vm_label() { if [ "$1" -eq 1 ]; then echo "1-vm-$2"; else echo "$1-vms-$2"; fi; }

# ---- switch the number of VMs doing work, only when it changes ----------------
CURRENT_VMS=""
use_vms() {
  if [ "$CURRENT_VMS" != "$1" ]; then
    ./set_workers.sh "$1"
    CURRENT_VMS="$1"
  fi
}

# ---- free disk (GB) on master and every other node ----------------------------
free_gb_local() { df -BG --output=avail / | tail -n1 | tr -dc '0-9'; }
check_disk() {   # check_disk <dataset> <factor for master> <factor for workers>
  local gb master_need worker_need free host
  gb=$(size_gb "$1"); [ "$gb" -gt 0 ] || return 0
  [ "$SKIP_DISK_CHECK" = 1 ] && return 0
  master_need=$(( gb * $2 + 2 )); worker_need=$(( gb * $3 + 2 ))
  free=$(free_gb_local)
  if [ "$free" -lt "$master_need" ]; then
    log "STOP: $1 needs about ${master_need} GB free on master, only ${free} GB free."
    log "      Make master's disk bigger (see the guide), then start this script again."
    exit 1
  fi
  for host in $(grep -v '^\s*#' "${HADOOP_CONF_DIR:-$HADOOP_HOME/etc/hadoop}/workers" | sed '/^\s*$/d'); do
    [ "$host" = "$(hostname -s)" ] && continue
    free=$(ssh "$host" "df -BG --output=avail / | tail -n1" 2>/dev/null | tr -dc '0-9')
    if [ -n "$free" ] && [ "$free" -lt "$worker_need" ]; then
      log "STOP: $1 needs about ${worker_need} GB free on $host, only ${free} GB free."
      log "      Make $host's disk bigger (see the guide), then start this script again."
      exit 1
    fi
  done
}

# ---- make sure the dataset is on local disk (plain Python) and in HDFS --------
prepare() {
  local d="$1" gb
  gb=$(size_gb "$d")
  if [ ! -d "data/$d" ] || [ -z "$(ls -A "data/$d" 2>/dev/null)" ]; then
    [ "$gb" -gt 0 ] || { log "STOP: data/$d is missing (it should come from the startup script)."; exit 1; }
    check_disk "$d" 6 3
    log "Generating data/$d ($((gb * 1024)) MB in $FILES_PER_DATASET files)"
    rm -rf "data/$d.tmp"
    python3 generate_data.py --size-mb $((gb * 1024)) --files "$FILES_PER_DATASET" --out "data/$d.tmp" \
      && mv "data/$d.tmp" "data/$d" || { log "STOP: generating $d failed"; exit 1; }
  fi
  if ! hdfs dfs -test -d "input/$d" 2>/dev/null; then
    check_disk "$d" 5 3
    log "Uploading data/$d to HDFS input/$d"
    hdfs dfs -mkdir -p input
    hdfs dfs -rm -r -f -skipTrash "input/$d.tmp" >/dev/null 2>&1
    hdfs dfs -put "data/$d" "input/$d.tmp" && hdfs dfs -mv "input/$d.tmp" "input/$d" \
      || { log "STOP: uploading $d failed"; exit 1; }
  fi
  check_disk "$d" 4 2      # room for map output, shuffle and the plain-Python sort
  log "Map tasks for $d: $(hdfs fsck "input/$d" -files -blocks 2>/dev/null | grep -c 'blk_') (one per 64 MB block)"
}

labels_for() {   # every label this dataset needs, one per line
  local d="$1" vms="$VMS" n
  in_list "$d" "$BIG_DATASETS" && vms="$BIG_VMS"
  for n in $vms; do vm_label "$n" "$d"; done
  echo "${MAX_VMS}-vms-combiner-$d"
  echo "plain-python-$d"
}

dataset_done() {
  local l
  for l in $(labels_for "$1"); do [ "$(done_runs "$l")" -ge "$RUNS" ] || return 1; done
  return 0
}

# ---- main loop ------------------------------------------------------------------
log "Datasets: $DATASETS | VMs: $VMS${BIG_DATASETS:+ ($BIG_DATASETS: $BIG_VMS)} | runs: $RUNS | reducers: $REDUCERS"
for d in $DATASETS; do
  if dataset_done "$d"; then
    log "===== $d: already complete, skipping ====="
  else
    log "===== $d ====="
    prepare "$d"
    vms="$VMS"; in_list "$d" "$BIG_DATASETS" && vms="$BIG_VMS"
    for rep in $(seq 1 "$RUNS"); do
      log "--- $d, round $rep of $RUNS ---"
      for n in $vms; do
        label=$(vm_label "$n" "$d")
        if [ "$(done_runs "$label")" -lt "$rep" ]; then
          use_vms "$n"
          ./run_wordcount.sh "input/$d" "$label" "$REDUCERS"
        fi
      done
      label="${MAX_VMS}-vms-combiner-$d"
      if [ "$(done_runs "$label")" -lt "$rep" ]; then
        use_vms "$MAX_VMS"
        COMBINER=1 ./run_wordcount.sh "input/$d" "$label" "$REDUCERS"
      fi
      label="plain-python-$d"
      if [ "$(done_runs "$label")" -lt "$rep" ]; then
        ./local_baseline.sh "data/$d" "$label"
      fi
    done
  fi

  if in_list "$d" "$CLEANUP" && [ -d "data/$d" ]; then
    if dataset_done "$d"; then
      log "Deleting $d from HDFS and local disk to free space"
      hdfs dfs -rm -r -f -skipTrash "input/$d" >/dev/null 2>&1
      rm -rf "data/$d" local_output.txt
    else
      log "Keeping $d: some runs failed. Start the script again to retry them."
    fi
  fi
done

# ---- summary -----------------------------------------------------------------------
log "===== FINISHED ====="
missing=0
for d in $DATASETS; do
  for l in $(labels_for "$d"); do
    c=$(done_runs "$l")
    if [ "$c" -lt "$RUNS" ]; then echo "  $l: $c of $RUNS successful runs"; missing=1; fi
  done
done
if [ "$missing" = 0 ]; then
  log "Every configuration has $RUNS successful runs. Next: ./cluster.sh results in Cloud Shell."
else
  log "Some configurations are short of $RUNS runs (listed above). Start the script again to retry."
fi
