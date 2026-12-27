#!/bin/bash
# =============================================================================
# Hadoop node bootstrap for Google Compute Engine  ("user data" for each VM)
#
# deploy.sh attaches this file as the VM's "startup-script" metadata, so
# Compute Engine runs it AS ROOT ON EVERY BOOT of every VM in the cluster.
#
#   First boot : install Java 11 + Python 3 + Hadoop, create the 'hadoop' user,
#                install the cluster SSH key, write the Hadoop configs,
#                format HDFS (master), start the daemons, and (master only)
#                copy in the word-count and experiment scripts, download the
#                books corpus and upload it to HDFS. (experiments.sh makes the
#                synthetic 1-8 GB data itself.)
#   Every boot : rewrite the configs and start the daemons again
#                (so 'stop' + 'start' of the VMs brings the cluster back).
#
# Progress log on each VM:  /var/log/hadoop-startup.log
#   master prints "CLUSTER READY" at the end;  workers print "NODE READY".
#
# Settings come from instance metadata written by deploy.sh:
#   hadoop-role, hadoop-nodes, hadoop-version, hadoop-replication,
#   yarn-memory-mb, task-memory-mb, hadoop-ssh-private, hadoop-ssh-public,
#   wc-* (the word-count files, master only)
# =============================================================================
set -uo pipefail   # deliberately no "-e": one failed step is logged, not fatal

LOG=/var/log/hadoop-startup.log
HUSER=hadoop
HHOME=/home/$HUSER
HADOOP_HOME=/opt/hadoop
CONF_DIR=$HADOOP_HOME/etc/hadoop
DATA_DIR=/opt/hadoop_data
ARCH=$(dpkg --print-architecture 2>/dev/null || echo amd64)
JAVA_HOME=/usr/lib/jvm/java-11-openjdk-${ARCH}
MASTER=master

log()  { echo "[$(date '+%F %T')] $*" | tee -a "$LOG"; }
fail() { log "ERROR: $*"; exit 1; }

# Read one custom metadata value (empty string if it doesn't exist).
md() {
  curl -sf -H "Metadata-Flavor: Google" \
    "http://metadata.google.internal/computeMetadata/v1/instance/attributes/$1" 2>/dev/null || true
}

load_settings() {
  ROLE=$(md hadoop-role);                 ROLE=${ROLE:-worker}
  NODES=$(md hadoop-nodes);               NODES=${NODES:-$MASTER}
  HADOOP_VERSION=$(md hadoop-version);    HADOOP_VERSION=${HADOOP_VERSION:-3.4.3}
  REPLICATION=$(md hadoop-replication);   REPLICATION=${REPLICATION:-3}
  YARN_MB=$(md yarn-memory-mb);           YARN_MB=${YARN_MB:-4096}
  TASK_MB=$(md task-memory-mb);           TASK_MB=${TASK_MB:-1024}
  YARN_VCORES=$(nproc)
}

# Run a command as the hadoop user with the Hadoop environment.
as_hadoop() {
  sudo -u "$HUSER" -H env JAVA_HOME="$JAVA_HOME" HADOOP_HOME="$HADOOP_HOME" \
    HADOOP_CONF_DIR="$CONF_DIR" PATH="$HADOOP_HOME/bin:$HADOOP_HOME/sbin:/usr/local/bin:/usr/bin:/bin" \
    "$@"
}

# -----------------------------------------------------------------------------
# 1. Software (first boot only)
# -----------------------------------------------------------------------------
install_software() {
  if [ -f "$HADOOP_HOME/.installed" ]; then
    log "Software already installed - skipping"
    return
  fi
  log "Installing Java 11, Python 3 and tools"
  export DEBIAN_FRONTEND=noninteractive
  for attempt in 1 2 3 4 5; do
    apt-get -o DPkg::Lock::Timeout=300 update -y >>"$LOG" 2>&1 &&
    apt-get -o DPkg::Lock::Timeout=300 install -y openjdk-11-jdk-headless python3 rsync curl >>"$LOG" 2>&1 && break
    log "apt attempt $attempt failed, retrying in 20 s"; sleep 20
  done
  [ -x "$JAVA_HOME/bin/java" ] || fail "Java 11 was not installed (see $LOG)"

  id "$HUSER" >/dev/null 2>&1 || useradd -m -s /bin/bash "$HUSER"
  echo "$HUSER ALL=(ALL) NOPASSWD:ALL" > /etc/sudoers.d/90-hadoop
  chmod 440 /etc/sudoers.d/90-hadoop

  log "Downloading Hadoop $HADOOP_VERSION"
  local f="hadoop-${HADOOP_VERSION}.tar.gz" ok=0
  for attempt in 1 2 3; do
    for mirror in https://dlcdn.apache.org/hadoop/common https://archive.apache.org/dist/hadoop/common; do
      if curl -fsSL --retry 3 -o "/tmp/$f" "$mirror/hadoop-${HADOOP_VERSION}/$f"; then ok=1; break 2; fi
    done
    sleep 15
  done
  [ "$ok" = 1 ] || fail "Could not download Hadoop $HADOOP_VERSION"
  tar -xzf "/tmp/$f" -C /opt && rm -f "/tmp/$f"
  rm -rf "$HADOOP_HOME"
  mv "/opt/hadoop-${HADOOP_VERSION}" "$HADOOP_HOME"
  rm -rf "$HADOOP_HOME/share/doc"

  mkdir -p "$DATA_DIR/pids" "$DATA_DIR/logs"
  # Hadoop's own scripts read hadoop-env.sh (not ~/.bashrc)
  cat >> "$CONF_DIR/hadoop-env.sh" <<EOF

# ---- added by GCP startup.sh ----
export JAVA_HOME=$JAVA_HOME
export HADOOP_PID_DIR=$DATA_DIR/pids
export HADOOP_LOG_DIR=$HADOOP_HOME/logs
EOF
  # Environment for interactive logins (sudo su - hadoop, ssh)
  cat > /etc/profile.d/hadoop.sh <<EOF
export JAVA_HOME=$JAVA_HOME
export HADOOP_HOME=$HADOOP_HOME
export HADOOP_CONF_DIR=$CONF_DIR
export PATH=\$PATH:$HADOOP_HOME/bin:$HADOOP_HOME/sbin
export PDSH_RCMD_TYPE=ssh
EOF
  grep -q profile.d/hadoop.sh "$HHOME/.bashrc" 2>/dev/null ||
    echo '[ -f /etc/profile.d/hadoop.sh ] && . /etc/profile.d/hadoop.sh' >> "$HHOME/.bashrc"

  chown -R "$HUSER:$HUSER" "$HADOOP_HOME" "$DATA_DIR"
  touch "$HADOOP_HOME/.installed"
  log "Software installed"
}

# -----------------------------------------------------------------------------
# 2. Cluster SSH key (lets the master's start/stop scripts log in to every node)
# -----------------------------------------------------------------------------
setup_ssh() {
  local priv pub
  priv=$(md hadoop-ssh-private); pub=$(md hadoop-ssh-public)
  if [ -z "$priv" ] || [ -z "$pub" ]; then
    log "WARNING: no cluster SSH key in metadata - start-dfs.sh / set_workers.sh won't work"
    return
  fi
  install -d -m 700 -o "$HUSER" -g "$HUSER" "$HHOME/.ssh"
  printf '%s\n' "$priv" > "$HHOME/.ssh/id_ed25519"
  printf '%s\n' "$pub"  > "$HHOME/.ssh/id_ed25519.pub"
  touch "$HHOME/.ssh/authorized_keys"
  grep -qF "$pub" "$HHOME/.ssh/authorized_keys" || printf '%s\n' "$pub" >> "$HHOME/.ssh/authorized_keys"
  # No "Are you sure you want to continue connecting?" prompts inside the cluster
  cat > "$HHOME/.ssh/config" <<'EOF'
Host *
  StrictHostKeyChecking accept-new
  LogLevel ERROR
EOF
  chown -R "$HUSER:$HUSER" "$HHOME/.ssh"
  chmod 600 "$HHOME/.ssh/id_ed25519" "$HHOME/.ssh/authorized_keys" "$HHOME/.ssh/config"
  chmod 644 "$HHOME/.ssh/id_ed25519.pub"
}

# -----------------------------------------------------------------------------
# 3. Name resolution: GCP's internal DNS resolves VM names (master, worker1...)
# -----------------------------------------------------------------------------
fix_hosts() {
  # A "127.0.1.1 <hostname>" line would make the NameNode listen on loopback only.
  sed -i '/^127\.0\.1\.1[[:space:]]/d' /etc/hosts
}

wait_for_dns() {
  local n waited=0
  for n in $MASTER $NODES; do
    until getent hosts "$n" | grep -v '^127\.' >/dev/null; do
      [ $waited -ge 300 ] && { log "WARNING: '$n' does not resolve yet - continuing anyway"; break; }
      sleep 5; waited=$((waited + 5))
    done
  done
}

# -----------------------------------------------------------------------------
# 4. Hadoop configuration (identical on every node)
# -----------------------------------------------------------------------------
prop() { printf '  <property>\n    <name>%s</name>\n    <value>%s</value>\n  </property>\n' "$1" "$2"; }

write_configs() {
  local dir="${1:-$CONF_DIR}" n
  local head='<?xml version="1.0" encoding="UTF-8"?>
<!-- Generated by gcp/startup.sh at every boot. Edit the settings in deploy.sh instead. -->
<configuration>'
  {
    echo "$head"
    prop fs.defaultFS "hdfs://$MASTER:9000"
    prop hadoop.tmp.dir "$DATA_DIR/tmp"
    echo '</configuration>'
  } > "$dir/core-site.xml"
  {
    echo "$head"
    prop dfs.replication "$REPLICATION"
    prop dfs.blocksize 64m
    prop dfs.namenode.name.dir "file://$DATA_DIR/namenode"
    prop dfs.datanode.data.dir "file://$DATA_DIR/datanode"
    prop dfs.namenode.rpc-bind-host 0.0.0.0
    echo '</configuration>'
  } > "$dir/hdfs-site.xml"
  {
    echo "$head"
    prop mapreduce.framework.name yarn
    prop mapreduce.application.classpath "$HADOOP_HOME/share/hadoop/mapreduce/*:$HADOOP_HOME/share/hadoop/mapreduce/lib/*"
    prop yarn.app.mapreduce.am.env "HADOOP_MAPRED_HOME=$HADOOP_HOME"
    prop mapreduce.map.env "HADOOP_MAPRED_HOME=$HADOOP_HOME"
    prop mapreduce.reduce.env "HADOOP_MAPRED_HOME=$HADOOP_HOME"
    prop yarn.app.mapreduce.am.resource.mb "$TASK_MB"
    prop mapreduce.map.memory.mb "$TASK_MB"
    prop mapreduce.reduce.memory.mb "$TASK_MB"
    prop mapreduce.jobhistory.address "$MASTER:10020"
    prop mapreduce.jobhistory.webapp.address "$MASTER:19888"
    echo '</configuration>'
  } > "$dir/mapred-site.xml"
  {
    echo "$head"
    prop yarn.resourcemanager.hostname "$MASTER"
    prop yarn.resourcemanager.bind-host 0.0.0.0
    prop yarn.nodemanager.aux-services mapreduce_shuffle
    prop yarn.nodemanager.env-whitelist "JAVA_HOME,HADOOP_COMMON_HOME,HADOOP_HDFS_HOME,HADOOP_CONF_DIR,CLASSPATH_PREPEND_DISTCACHE,HADOOP_YARN_HOME,HADOOP_HOME,PATH,LANG,TZ,HADOOP_MAPRED_HOME"
    prop yarn.nodemanager.resource.memory-mb "$YARN_MB"
    prop yarn.nodemanager.resource.cpu-vcores "$YARN_VCORES"
    prop yarn.scheduler.minimum-allocation-mb 256
    prop yarn.scheduler.maximum-allocation-mb "$YARN_MB"
    prop yarn.nodemanager.vmem-check-enabled false
    prop yarn.nodemanager.pmem-check-enabled false
    prop yarn.log-aggregation-enable true
    echo '</configuration>'
  } > "$dir/yarn-site.xml"
  : > "$dir/workers"
  for n in $NODES; do echo "$n" >> "$dir/workers"; done
  [ "$dir" = "$CONF_DIR" ] && chown "$HUSER:$HUSER" "$dir"/*.xml "$dir/workers"
  return 0
}

# -----------------------------------------------------------------------------
# 5. systemd units: daemons start in the right order and stop cleanly when the
#    VM is stopped (so HDFS is shut down properly).
# -----------------------------------------------------------------------------
write_units() {
  local d cmd
  for d in namenode datanode resourcemanager nodemanager historyserver; do
    case $d in
      namenode|datanode)            cmd=hdfs ;;
      resourcemanager|nodemanager)  cmd=yarn ;;
      historyserver)                cmd=mapred ;;
    esac
    cat > "/etc/systemd/system/hadoop-$d.service" <<EOF
[Unit]
Description=Hadoop $d
After=network-online.target
Wants=network-online.target

[Service]
Type=oneshot
RemainAfterExit=yes
User=$HUSER
Environment=JAVA_HOME=$JAVA_HOME HADOOP_HOME=$HADOOP_HOME HADOOP_CONF_DIR=$CONF_DIR
ExecStart=$HADOOP_HOME/bin/$cmd --daemon start $d
ExecStop=-$HADOOP_HOME/bin/$cmd --daemon stop $d
TimeoutStartSec=180
TimeoutStopSec=120

[Install]
WantedBy=multi-user.target
EOF
  done
  systemctl daemon-reload
}

start_unit() { systemctl restart "hadoop-$1" && log "started $1" || log "WARNING: $1 failed to start (see $HADOOP_HOME/logs)"; }

is_compute_node() { [[ " $NODES " == *" $(hostname -s) "* ]]; }

wait_for_port() {  # host port timeout_seconds
  local waited=0
  until (echo > "/dev/tcp/$1/$2") 2>/dev/null; do
    [ $waited -ge "$3" ] && return 1
    sleep 5; waited=$((waited + 5))
  done
}

# -----------------------------------------------------------------------------
# 6. Master: word-count files + books corpus (first boot only)
# -----------------------------------------------------------------------------
install_wordcount() {
  local wc=$HHOME/wordcount key file
  install -d -o "$HUSER" -g "$HUSER" "$wc"
  for pair in wc-mapper:mapper.py wc-reducer:reducer.py wc-generate-data:generate_data.py \
              wc-run-wordcount:run_wordcount.sh wc-set-workers:set_workers.sh wc-local-baseline:local_baseline.sh \
              wc-experiments:experiments.sh; do
    key=${pair%%:*}; file=${pair#*:}
    [ -f "$wc/$file" ] && continue           # never overwrite your own edits
    md "$key" > "$wc/$file"
    [ -s "$wc/$file" ] || { rm -f "$wc/$file"; continue; }
    sed -i 's/\r$//' "$wc/$file"
    chmod 755 "$wc/$file"
  done
  chown -R "$HUSER:$HUSER" "$wc"
}

prepare_data() {
  [ -f "$DATA_DIR/.data-prepared" ] && return
  local expected live waited=0
  expected=$(echo $NODES | wc -w)
  log "Waiting for $expected DataNodes to join HDFS"
  while :; do
    live=$(as_hadoop hdfs dfsadmin -report 2>/dev/null | awk -F'[()]' '/^Live datanodes/{print $2}')
    [ "${live:-0}" -ge "$expected" ] && break
    [ $waited -ge 900 ] && { log "WARNING: only ${live:-0}/$expected DataNodes after 15 min - uploading anyway"; break; }
    sleep 10; waited=$((waited + 10))
  done
  as_hadoop hdfs dfsadmin -safemode wait >/dev/null 2>&1
  fetch_books
  # Only the real books are prepared at boot. The synthetic 1, 2, 4 and 8 GB datasets
  # are generated by experiments.sh, one at a time, and deleted after their runs.
  log "Uploading the books to HDFS"
  as_hadoop bash -c "
    cd $HHOME/wordcount &&
    hdfs dfs -mkdir -p /user/$HUSER/input &&
    hdfs dfs -rm -r -f -skipTrash input/books &&
    { ls data/books/*.txt >/dev/null 2>&1 && hdfs dfs -put data/books input/books || true; }
  " >>"$LOG" 2>&1 && touch "$DATA_DIR/.data-prepared" && log "Books ready in HDFS: input/books"
}

# Real text: 18 public-domain classics (NLTK's "Project Gutenberg Selections"),
# downloaded from GitHub because gutenberg.org often refuses automated downloads.
BOOKS_URL=https://raw.githubusercontent.com/nltk/nltk_data/gh-pages/packages/corpora/gutenberg.zip
fetch_books() {
  local dest=$HHOME/wordcount/data/books
  ls "$dest"/*.txt >/dev/null 2>&1 && return 0
  mkdir -p "$dest"
  if curl -fsSL --retry 3 -o /tmp/gutenberg.zip "$BOOKS_URL"; then
    python3 - "$dest" <<'PY'
import os, sys, zipfile
dest = sys.argv[1]
with zipfile.ZipFile("/tmp/gutenberg.zip") as z:
    for name in z.namelist():
        if name.endswith(".txt"):
            with open(os.path.join(dest, os.path.basename(name)), "wb") as f:
                f.write(z.read(name))
PY
    rm -f /tmp/gutenberg.zip
    log "Downloaded $(ls "$dest"/*.txt 2>/dev/null | wc -l) books into $dest"
  else
    log "WARNING: could not download the books - input/books will be missing"
  fi
  chown -R "$HUSER:$HUSER" "$HHOME/wordcount/data"
}

# -----------------------------------------------------------------------------
# main
# -----------------------------------------------------------------------------
main() {
  log "===== Hadoop startup on $(hostname -s) ====="
  load_settings
  log "role=$ROLE nodes='$NODES' replication=$REPLICATION yarn=${YARN_MB}MB/${YARN_VCORES}vcores task=${TASK_MB}MB"

  install_software
  setup_ssh
  fix_hosts
  write_configs
  write_units
  wait_for_dns

  if [ "$ROLE" = master ]; then
    if [ ! -d "$DATA_DIR/namenode/current" ]; then
      log "Formatting HDFS (first boot)"
      as_hadoop hdfs namenode -format -nonInteractive -force -clusterId gcp-hadoop >>"$LOG" 2>&1
    fi
    start_unit namenode
    start_unit resourcemanager
    start_unit historyserver
    if is_compute_node; then start_unit datanode; start_unit nodemanager; fi
    install_wordcount
    prepare_data
    log "CLUSTER READY. Live nodes:"
    as_hadoop yarn node -list 2>/dev/null | tee -a "$LOG"
  else
    log "Waiting for the master's NameNode ($MASTER:9000)"
    wait_for_port "$MASTER" 9000 1800 || log "WARNING: master not reachable after 30 min - starting anyway"
    start_unit datanode
    start_unit nodemanager
    log "NODE READY"
  fi
}

# Run main only when executed (not when sourced for testing).
if [[ "${BASH_SOURCE[0]}" == "$0" ]]; then
  main "$@"
fi
