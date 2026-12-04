#!/usr/bin/env bash
# Installs Java 11 + Hadoop on ONE Ubuntu machine (22.04 or 24.04).
# Run it as the user that will run Hadoop (NOT with sudo in front):
#
#     bash install_hadoop.sh
#
# Run it on every machine of your cluster (master and all workers).
# It does Steps 2.2 - 2.4 of GUIDE.md for you. Safe to run twice.
set -euo pipefail

HADOOP_VERSION="${HADOOP_VERSION:-3.4.3}"
ARCH="$(dpkg --print-architecture)"            # amd64 or arm64
JAVA_HOME_PATH="/usr/lib/jvm/java-11-openjdk-${ARCH}"

echo "== 1/4 Installing Java 11, Python 3, SSH, rsync"
sudo apt-get update -y
sudo apt-get install -y openjdk-11-jdk-headless python3 openssh-server openssh-client rsync curl
sudo systemctl enable --now ssh || true

echo "== 2/4 Downloading Hadoop $HADOOP_VERSION"
if [ ! -d /opt/hadoop ]; then
  cd /tmp
  FILE="hadoop-${HADOOP_VERSION}.tar.gz"
  CANDIDATES=()
  # ARM machines (Apple Silicon VMs, Raspberry Pi, AWS Graviton) prefer the aarch64 build.
  [ "$ARCH" = "arm64" ] && CANDIDATES+=("hadoop-${HADOOP_VERSION}-aarch64.tar.gz")
  CANDIDATES+=("$FILE")
  OK=0
  for f in "${CANDIDATES[@]}"; do
    for mirror in "https://dlcdn.apache.org/hadoop/common" "https://archive.apache.org/dist/hadoop/common"; do
      if curl -fSL -o "$FILE" "${mirror}/hadoop-${HADOOP_VERSION}/${f}"; then OK=1; break 2; fi
    done
  done
  [ "$OK" = 1 ] || { echo "Download failed - check the version number and your internet connection"; exit 1; }
  sudo tar -xzf "$FILE" -C /opt
  sudo mv "/opt/hadoop-${HADOOP_VERSION}" /opt/hadoop
  rm -f "$FILE"
else
  echo "/opt/hadoop already exists - skipping download"
fi
sudo mkdir -p /opt/hadoop_data
sudo chown -R "$USER:$USER" /opt/hadoop /opt/hadoop_data

echo "== 3/4 Setting environment variables in ~/.bashrc"
if ! grep -q "HADOOP_HOME=/opt/hadoop" ~/.bashrc; then
  cat >> ~/.bashrc <<EOF

# ---- Hadoop ----
export JAVA_HOME=${JAVA_HOME_PATH}
export HADOOP_HOME=/opt/hadoop
export HADOOP_CONF_DIR=\$HADOOP_HOME/etc/hadoop
export PATH=\$PATH:\$HADOOP_HOME/bin:\$HADOOP_HOME/sbin
export PDSH_RCMD_TYPE=ssh
EOF
fi

echo "== 4/4 Setting JAVA_HOME in hadoop-env.sh"
if ! grep -q "^export JAVA_HOME=" /opt/hadoop/etc/hadoop/hadoop-env.sh; then
  echo "export JAVA_HOME=${JAVA_HOME_PATH}" >> /opt/hadoop/etc/hadoop/hadoop-env.sh
fi

echo
echo "Done. Now run:   source ~/.bashrc   and then:   hadoop version"
