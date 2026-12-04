# One image for every node. The HADOOP_ROLE variable (set in docker-compose.yml)
# decides whether a container acts as the master or as a worker.
FROM ubuntu:22.04

ARG HADOOP_VERSION=3.4.3
ENV DEBIAN_FRONTEND=noninteractive

# Java 11 (supported by Hadoop 3.4), Python 3 (runs mapper.py / reducer.py), tools.
RUN apt-get update \
 && apt-get install -y --no-install-recommends \
      openjdk-11-jdk-headless python3 curl ca-certificates procps nano less \
 && rm -rf /var/lib/apt/lists/* \
 && ln -s "$(dirname "$(dirname "$(readlink -f "$(command -v java)")")")" /opt/java

# Download and unpack Hadoop to /opt/hadoop (the same path as the VM guide).
RUN set -eux; \
    f="hadoop-${HADOOP_VERSION}.tar.gz"; \
    curl -fSL -o "/tmp/$f" "https://dlcdn.apache.org/hadoop/common/hadoop-${HADOOP_VERSION}/$f" \
      || curl -fSL -o "/tmp/$f" "https://archive.apache.org/dist/hadoop/common/hadoop-${HADOOP_VERSION}/$f"; \
    tar -xzf "/tmp/$f" -C /opt; \
    mv "/opt/hadoop-${HADOOP_VERSION}" /opt/hadoop; \
    rm -rf "/tmp/$f" /opt/hadoop/share/doc

# Run Hadoop as a normal user called "hadoop" (uid 1000 matches most Linux hosts,
# so files written into the mounted wordcount folder belong to you).
RUN useradd -m -u 1000 -s /bin/bash hadoop \
 && mkdir -p /opt/hadoop_data \
 && chown -R hadoop:hadoop /opt/hadoop /opt/hadoop_data

ENV JAVA_HOME=/opt/java \
    HADOOP_HOME=/opt/hadoop \
    HADOOP_CONF_DIR=/opt/hadoop/etc/hadoop \
    PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin:/opt/hadoop/bin:/opt/hadoop/sbin

COPY --chown=hadoop:hadoop config/ /opt/hadoop/etc/hadoop/
COPY entrypoint.sh /entrypoint.sh
# Strip Windows line endings in case the files were edited on Windows.
RUN sed -i 's/\r$//' /entrypoint.sh /opt/hadoop/etc/hadoop/*.xml && chmod 755 /entrypoint.sh

USER hadoop
WORKDIR /home/hadoop
ENTRYPOINT ["/entrypoint.sh"]
