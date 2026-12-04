#!/bin/bash
# Starts the right Hadoop daemons for this container's role.
#   master : NameNode (HDFS), ResourceManager (YARN), JobHistory server
#   worker : DataNode (HDFS), NodeManager (YARN)
set -uo pipefail

ROLE="${HADOOP_ROLE:-worker}"
LOGS="$HADOOP_HOME/logs"
mkdir -p "$LOGS"

stop_all() {
  echo "Stopping Hadoop daemons ($ROLE)..."
  if [ "$ROLE" = "master" ]; then
    mapred --daemon stop historyserver
    yarn --daemon stop resourcemanager
    hdfs --daemon stop namenode
  else
    yarn --daemon stop nodemanager
    hdfs --daemon stop datanode
  fi
  exit 0
}
trap stop_all SIGTERM SIGINT

if [ "$ROLE" = "master" ]; then
  if [ ! -d /opt/hadoop_data/namenode/current ]; then
    echo "First start: formatting HDFS"
    hdfs namenode -format -nonInteractive -force -clusterId hadoop-assignment
  fi
  hdfs --daemon start namenode
  yarn --daemon start resourcemanager
  mapred --daemon start historyserver
  # Create the user's home folder in HDFS once HDFS is ready (in the background).
  ( hdfs dfsadmin -safemode wait >/dev/null 2>&1 && hdfs dfs -mkdir -p /user/hadoop ) &
else
  echo "Waiting for the master's NameNode (master:9000)..."
  until (echo > /dev/tcp/master/9000) 2>/dev/null; do sleep 2; done
  hdfs --daemon start datanode
  yarn --daemon start nodemanager
fi

echo "Hadoop $ROLE started on $(hostname)."
# Keep the container running and show the daemon logs in 'docker compose logs'.
tail -F "$LOGS"/*.log &
wait $!
