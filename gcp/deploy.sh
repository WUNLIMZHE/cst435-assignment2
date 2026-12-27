#!/usr/bin/env bash
# =============================================================================
# One-command Hadoop cluster on Google Compute Engine.
#
# Run it in Google Cloud Shell (gcloud is already installed and logged in):
#
#     cd ~/hadoop-kit/gcp
#     ./deploy.sh
#
# Default: 4 VMs (master + worker1..3), e2-standard-2, 70 GB disk each,
#          Ubuntu 24.04, Singapore, and ALL 4 VMs run tasks (the master is
#          also a worker). 70 GB is enough for the 8 GB experiment.
#
# Change a setting by putting it in front of the command, for example:
#     WORKERS=2 ./deploy.sh                       # 3 VMs instead of 4
#     WORKERS=0 ./deploy.sh                       # a single-VM "cluster"
#     DISK_GB=100 ./deploy.sh                     # bigger disks
#     ZONE=us-central1-a ./deploy.sh              # another region
#     ALLOW_UI_FROM=203.0.113.7/32 ./deploy.sh    # open the web UIs to YOUR IP
#     DRY_RUN=1 ./deploy.sh                       # only show what would happen
#
# Then manage it with ./cluster.sh (status, log, ssh, experiment, progress,
# results, ui, stop, start, destroy).
# =============================================================================
set -euo pipefail
cd "$(dirname "$0")"

PROJECT="${PROJECT:-$(gcloud config get-value project 2>/dev/null || true)}"
ZONE="${ZONE:-asia-southeast1-b}"
MACHINE_TYPE="${MACHINE_TYPE:-e2-standard-2}"
WORKERS="${WORKERS:-3}"
DISK_GB="${DISK_GB:-70}"
HADOOP_VERSION="${HADOOP_VERSION:-3.4.3}"
YARN_MEMORY_MB="${YARN_MEMORY_MB:-4096}"   # per node, for YARN tasks
TASK_MEMORY_MB="${TASK_MEMORY_MB:-1024}"   # per map/reduce task
ALLOW_UI_FROM="${ALLOW_UI_FROM:-}"         # e.g. 203.0.113.7/32 (your IP); empty = UIs closed
NETWORK="${NETWORK:-default}"
IMAGE_FAMILY="${IMAGE_FAMILY:-ubuntu-2404-lts-amd64}"
IMAGE_PROJECT="ubuntu-os-cloud"
TAG="hadoop-cluster"
DRY_RUN="${DRY_RUN:-0}"
KEY=".keys/hadoop_cluster_key"
WC="../wordcount"

run() { echo "+ $*"; [ "$DRY_RUN" = 1 ] || "$@"; }
die() { echo "ERROR: $*" >&2; exit 1; }

# ---- work out the node names -------------------------------------------------
WORKER_NAMES=""
for i in $(seq 1 "$WORKERS"); do WORKER_NAMES="$WORKER_NAMES worker$i"; done
WORKER_NAMES="${WORKER_NAMES# }"
ALL_NODES="master${WORKER_NAMES:+ $WORKER_NAMES}"
COMPUTE_NODES="$ALL_NODES"                     # the master also runs tasks
NODE_COUNT=$(echo "$ALL_NODES" | wc -w)
REPLICATION=$(( NODE_COUNT < 4 ? NODE_COUNT : 4 ))

case "${MACHINE_TYPE##*-}" in
  ''|*[!0-9]*) VCPUS=2 ;;                      # e2-medium etc.
  *)           VCPUS="${MACHINE_TYPE##*-}" ;;
esac
TOTAL_VCPUS=$(( NODE_COUNT * VCPUS ))

# ---- checks -------------------------------------------------------------------
command -v ssh-keygen >/dev/null || die "ssh-keygen not found (it is preinstalled in Cloud Shell)"
[ -n "$PROJECT" ] || die "No project selected. Run:  gcloud config set project <YOUR_PROJECT_ID>"
for f in startup.sh "$WC/mapper.py" "$WC/reducer.py" "$WC/generate_data.py" \
         "$WC/run_wordcount.sh" "$WC/set_workers.sh" "$WC/local_baseline.sh" "$WC/experiments.sh"; do
  [ -f "$f" ] || die "Missing $f - run this from the gcp/ folder of the kit"
done

cat <<EOF
================ Hadoop on Compute Engine ================
 Project       : $PROJECT
 Zone          : $ZONE
 VMs           : $ALL_NODES   ($NODE_COUNT x $MACHINE_TYPE, ${DISK_GB} GB disk)
 Compute nodes : $COMPUTE_NODES
 HDFS copies   : $REPLICATION      YARN per node: ${YARN_MEMORY_MB} MB, task: ${TASK_MEMORY_MB} MB
 Hadoop        : $HADOOP_VERSION on $IMAGE_FAMILY
 Web UIs open to: ${ALLOW_UI_FROM:-nobody (use ./cluster.sh ui for options)}
==========================================================
EOF
if [ "$TOTAL_VCPUS" -gt 8 ]; then
  echo "NOTE: this uses $TOTAL_VCPUS vCPUs. Free-trial accounts are limited to 8 vCPUs running at once."
fi

if [ "$DRY_RUN" != 1 ]; then
  existing=$(gcloud compute instances list --project="$PROJECT" \
    --filter="name~'^(master|worker[0-9]+)$' AND zone:($ZONE)" --format="value(name)" 2>/dev/null || true)
  [ -z "$existing" ] || die "These VMs already exist in $ZONE: $(echo $existing). Use ./cluster.sh destroy first."
fi

# ---- 1. API, network, firewall ------------------------------------------------
# Never let gcloud stop and wait for a hidden yes/no question.
export CLOUDSDK_CORE_DISABLE_PROMPTS=1

API_ON=$(gcloud services list --enabled --project="$PROJECT" \
  --filter="config.name=compute.googleapis.com" --format="value(config.name)" 2>/dev/null || true)
if [ -z "$API_ON" ]; then
  echo "Enabling the Compute Engine API (first time only, about 1 minute)..."
  if [ "$DRY_RUN" = 1 ]; then
    echo "  (DRY_RUN: not enabled. Run 'gcloud services enable compute.googleapis.com' first"
    echo "   if you want the dry run to check the network and firewall rules.)"
  fi
fi
run gcloud services enable compute.googleapis.com --project="$PROJECT"

if ! gcloud compute networks describe "$NETWORK" --project="$PROJECT" >/dev/null 2>&1; then
  run gcloud compute networks create "$NETWORK" --project="$PROJECT" --subnet-mode=auto
fi

ensure_fw() {
  local name=$1; shift
  if gcloud compute firewall-rules describe "$name" --project="$PROJECT" >/dev/null 2>&1; then
    echo "  firewall rule '$name' already exists"
  else
    run gcloud compute firewall-rules create "$name" --project="$PROJECT" --network="$NETWORK" \
      --target-tags="$TAG" "$@"
  fi
}
# All traffic between the cluster VMs (HDFS, YARN, shuffle, SSH between nodes)
ensure_fw hadoop-internal --allow=tcp,udp,icmp --source-tags="$TAG" \
  --description="Hadoop: all traffic between cluster VMs"
# SSH from Cloud Shell / your laptop (key-based login only)
ensure_fw hadoop-ssh --allow=tcp:22 --source-ranges=0.0.0.0/0 \
  --description="Hadoop: SSH to cluster VMs"
# Optional: web UIs, only from the address range you give
if [ -n "$ALLOW_UI_FROM" ]; then
  ensure_fw hadoop-web-ui --allow=tcp:9870,tcp:8088,tcp:19888,tcp:8042,tcp:9864 \
    --source-ranges="$ALLOW_UI_FROM" --description="Hadoop: web UIs from one address"
fi

# ---- 2. SSH key shared by the cluster's hadoop user ----------------------------
mkdir -p .keys
if [ ! -f "$KEY" ]; then
  ssh-keygen -t ed25519 -N "" -C "hadoop-cluster" -f "$KEY" -q
  echo "  created cluster SSH key $KEY"
fi

# ---- 3. Create the VMs ----------------------------------------------------------
COMMON=(--project="$PROJECT" --zone="$ZONE" --machine-type="$MACHINE_TYPE"
        --image-family="$IMAGE_FAMILY" --image-project="$IMAGE_PROJECT"
        --boot-disk-size="${DISK_GB}GB" --boot-disk-type=pd-balanced
        --network="$NETWORK" --tags="$TAG")
MD="hadoop-nodes=$COMPUTE_NODES,hadoop-version=$HADOOP_VERSION,hadoop-replication=$REPLICATION"
MD="$MD,yarn-memory-mb=$YARN_MEMORY_MB,task-memory-mb=$TASK_MEMORY_MB"
FILES="startup-script=startup.sh,hadoop-ssh-private=$KEY,hadoop-ssh-public=$KEY.pub"
WC_FILES="wc-mapper=$WC/mapper.py,wc-reducer=$WC/reducer.py,wc-generate-data=$WC/generate_data.py"
WC_FILES="$WC_FILES,wc-run-wordcount=$WC/run_wordcount.sh,wc-set-workers=$WC/set_workers.sh"
WC_FILES="$WC_FILES,wc-local-baseline=$WC/local_baseline.sh,wc-experiments=$WC/experiments.sh"

run gcloud compute instances create master "${COMMON[@]}" \
  --metadata="hadoop-role=master,$MD" --metadata-from-file="$FILES,$WC_FILES"

if [ -n "$WORKER_NAMES" ]; then
  # shellcheck disable=SC2086
  run gcloud compute instances create $WORKER_NAMES "${COMMON[@]}" \
    --metadata="hadoop-role=worker,$MD" --metadata-from-file="$FILES"
fi

# ---- 4. Remember the settings for cluster.sh ------------------------------------
if [ "$DRY_RUN" != 1 ]; then
  cat > .deploy.env <<EOF
PROJECT="$PROJECT"
ZONE="$ZONE"
ALL_NODES="$ALL_NODES"
TAG="$TAG"
ALLOW_UI_FROM="$ALLOW_UI_FROM"
EOF
fi

cat <<EOF

Done. The VMs are now installing Java + Hadoop by themselves and downloading the
books corpus (about 5-10 minutes). The experiment makes the 1-8 GB data itself.

Next:
  ./cluster.sh log         # follow progress on master; wait for "CLUSTER READY" (Ctrl+C to stop)
  ./cluster.sh status      # all VMs RUNNING and $NODE_COUNT Hadoop nodes listed?
  ./cluster.sh experiment  # start the full experiment in the background (about 35 hours)
  ./cluster.sh progress    # check how far it has got
  ./cluster.sh results     # when it has finished: copy results.csv here
  ./cluster.sh destroy     # IMPORTANT: delete the VMs and disks when you are done
EOF
