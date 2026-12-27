#!/usr/bin/env bash
# =============================================================================
# Manage the Hadoop cluster created by deploy.sh. Run in Cloud Shell, in gcp/.
#
#   ./cluster.sh status      VM states and IPs + Hadoop nodes that are alive
#   ./cluster.sh log         follow the master's startup log ("CLUSTER READY")
#   ./cluster.sh ssh         open a shell on master as the hadoop user
#   ./cluster.sh experiment  start experiments.sh on master in the background
#   ./cluster.sh progress    is it running? last log lines, runs done, free disk
#   ./cluster.sh ui          how to open the HDFS / YARN web pages
#   ./cluster.sh results     copy master's results.csv to Cloud Shell (results-gcp.csv)
#   ./cluster.sh stop        stop all VMs   (no CPU charges; disks and data kept)
#   ./cluster.sh start       start all VMs  (Hadoop starts again by itself)
#   ./cluster.sh destroy     delete the VMs, their disks and the firewall rules
# =============================================================================
set -uo pipefail
cd "$(dirname "$0")" || exit 1
[ -f .deploy.env ] || { echo "No .deploy.env found - run ./deploy.sh first."; exit 1; }
# shellcheck disable=SC1091
source .deploy.env
G=(--project="$PROJECT" --zone="$ZONE")

on_master() { gcloud compute ssh master "${G[@]}" --command "$1"; }
# Run the script given on standard input on master, as the hadoop user (login shell,
# so HADOOP_HOME and PATH are set).
as_hadoop_on_master() { gcloud compute ssh master "${G[@]}" --command 'sudo -u hadoop -H bash -l -s'; }

case "${1:-}" in
  status)
    gcloud compute instances list --project="$PROJECT" --filter="tags.items=$TAG" \
      --format="table(name,status,networkInterfaces[0].networkIP:label=INTERNAL_IP,networkInterfaces[0].accessConfigs[0].natIP:label=EXTERNAL_IP)"
    echo
    on_master 'sudo -iu hadoop yarn node -list 2>/dev/null; sudo -iu hadoop hdfs dfsadmin -report 2>/dev/null | grep "^Live datanodes"'
    ;;
  log)
    on_master 'sudo tail -n 40 -f /var/log/hadoop-startup.log'
    ;;
  ssh)
    gcloud compute ssh master "${G[@]}" -- -t sudo -iu hadoop
    ;;
  experiment)
    # Started with setsid + nohup and no terminal attached, so it keeps running
    # after this command returns and after you close Cloud Shell.
    as_hadoop_on_master <<'EOF'
cd ~/wordcount || { echo "~/wordcount not found - is the cluster ready? (./cluster.sh log)"; exit 1; }
[ -x experiments.sh ] || { echo "experiments.sh is missing on master"; exit 1; }
if pgrep -u hadoop -f 'experiments\.sh$' >/dev/null; then
  echo "The experiment is already running. Check it with: ./cluster.sh progress"
  exit 0
fi
setsid nohup ./experiments.sh >> experiments.log 2>&1 < /dev/null &
sleep 3
if pgrep -u hadoop -f 'experiments\.sh$' >/dev/null; then
  echo "Experiment started on master (log: ~/wordcount/experiments.log)."
  echo "You can close Cloud Shell. Check it with: ./cluster.sh progress"
else
  echo "It stopped straight away. Last lines of the log:"; tail -n 20 experiments.log
fi
EOF
    ;;
  progress)
    as_hadoop_on_master <<'EOF'
cd ~/wordcount 2>/dev/null || { echo "~/wordcount not found"; exit 1; }
if pgrep -u hadoop -f 'experiments\.sh$' >/dev/null; then
  echo "Experiment: RUNNING"
else
  echo "Experiment: NOT running (finished, stopped, or not started yet)"
fi
echo
echo "---- last lines of experiments.log ----"
tail -n 12 experiments.log 2>/dev/null || echo "(no log yet)"
echo
if [ -f results.csv ]; then
  awk -F, 'NR>1 { t++; if ($9 == "ok") ok++ }
           END  { printf "Runs logged: %d   ok: %d   failed: %d   (default plan: 90 ok runs)\n", t, ok, t - ok }' results.csv
else
  echo "No results.csv yet"
fi
echo "Free disk on master: $(df -h --output=avail / | tail -n1 | tr -d ' ')"
EOF
    ;;
  ui)
    ip=$(gcloud compute instances describe master "${G[@]}" \
         --format="value(networkInterfaces[0].accessConfigs[0].natIP)")
    if [ -n "$ALLOW_UI_FROM" ]; then
      echo "Open these in your browser (allowed from $ALLOW_UI_FROM):"
      echo "  HDFS:         http://$ip:9870"
      echo "  YARN:         http://$ip:8088"
      echo "  Job history:  http://$ip:19888"
    else
      cat <<EOF
The web UIs are closed to the internet (safer). Two ways to open them:

 A) Allow only your own IP (find it by searching "what is my ip" in your browser):
      gcloud compute firewall-rules create hadoop-web-ui --project=$PROJECT --network=default \\
        --target-tags=$TAG --allow=tcp:9870,tcp:8088,tcp:19888 --source-ranges=<YOUR_IP>/32
    then open  http://$ip:9870  and  http://$ip:8088
    (and add ALLOW_UI_FROM="<YOUR_IP>/32" to .deploy.env so this command shows the links)

 B) Cloud Shell Web Preview: run
      gcloud compute ssh master --project=$PROJECT --zone=$ZONE -- -N -L 8080:localhost:8088
    then click "Web Preview" > "Preview on port 8080" in Cloud Shell (YARN page).
EOF
    fi
    ;;
  results)
    on_master 'sudo cat /home/hadoop/wordcount/results.csv' > results-gcp.csv &&
      echo "Saved $(pwd)/results-gcp.csv ($(($(wc -l < results-gcp.csv) - 1)) runs)." &&
      echo "Download it: Cloud Shell menu (three dots) > Download > enter this path."
    ;;
  stop)
    # shellcheck disable=SC2086
    gcloud compute instances stop $ALL_NODES "${G[@]}"
    echo "Stopped. You now pay only for the disks (about \$1 a day for 4 x 70 GB)."
    echo "When you have your results, delete everything with: ./cluster.sh destroy"
    ;;
  start)
    # shellcheck disable=SC2086
    gcloud compute instances start $ALL_NODES "${G[@]}"
    echo "Started. Hadoop comes back by itself in 1-2 minutes. Check with: ./cluster.sh status"
    echo "(External IPs may have changed - see ./cluster.sh status)"
    ;;
  destroy)
    read -r -p "Delete VMs '$ALL_NODES', their disks (all HDFS data) and the firewall rules? Type yes: " ans
    [ "$ans" = "yes" ] || { echo "Cancelled."; exit 0; }
    # shellcheck disable=SC2086
    gcloud compute instances delete $ALL_NODES "${G[@]}" --quiet
    for fw in hadoop-internal hadoop-ssh hadoop-web-ui; do
      gcloud compute firewall-rules delete "$fw" --project="$PROJECT" --quiet 2>/dev/null || true
    done
    rm -f .deploy.env
    echo "Everything deleted. (The SSH key in .keys/ is kept for the next deploy.)"
    ;;
  *)
    sed -n '3,15p' "$0"
    exit 1
    ;;
esac
