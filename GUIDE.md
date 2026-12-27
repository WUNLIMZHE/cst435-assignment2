# Running a Python MapReduce program on Hadoop: one computer, then many

This step-by-step guide is for CST435 Assignment 2. You'll go through the following stages:

1. **Stage 1:** test the Python word-count program with plain Linux pipes, without Hadoop.
2. **Stage 2:** run it on **Hadoop on one computer** (a "single-node cluster").
3. **Stage 3:** run it on **Hadoop on several computers** (a "multi-node cluster").
4. **Stage 4:** time the runs and compare them. This comparison is what the assignment asks for.

**Appendix A** builds the whole multi-node cluster on **Google Cloud with one command**. Every VM installs and starts Hadoop by itself.

> **Just want our cluster?** Go straight to [Appendix A](#appendix-a--google-cloud-the-whole-cluster-with-one-command) (or the shorter [DEPLOY.md](DEPLOY.md)). All our experiments ran on Google Cloud VMs. Stages 2 and 3 show the same installation done by hand on Ubuntu VMs.

**Versions used:** Ubuntu 22.04 or 24.04, **Hadoop 3.4.3**, **Java 11**, and Python 3.
(Hadoop 3.5.0 is newer, but it needs Java 17, and most guides and error fixes online are still written for 3.4.)

The program is a word count. It's the same idea as Michael Noll's tutorial "Writing an Hadoop MapReduce Program in Python", updated for Hadoop 3.

### Conventions used in this guide

- **Where to type each command.** Everything goes in a Linux terminal: **Cloud Shell** for the `gcp/` scripts, and the **VM's own terminal** (over SSH) for Hadoop commands.
- **Where the kit lives.** All commands assume the kit is at **`~/hadoop-kit`** (your Ubuntu home folder) and use full paths such as `~/hadoop-kit/wordcount`, so they work from any folder. If you keep the kit in a Git repo with another name (for example `~/cst435-assignment2`), replace `hadoop-kit` with that name.
- **Your Linux user** is assumed to be `hadoop`. `$USER` in a command fills in your Linux user name automatically, so type it as written.

---

## What's in this kit

```
hadoop-kit/
├── GUIDE.md                  <- this file
├── .gitignore                <- keeps generated data and local results out of Git
├── .gitattributes            <- keeps Linux line endings, even if cloned on Windows
├── install_hadoop.sh         <- installs Java + Hadoop on one Ubuntu machine
├── wordcount/
│   ├── mapper.py             <- map step:    text  -> "word<TAB>1"
│   ├── reducer.py            <- reduce step: "word<TAB>1" lines -> "word<TAB>total"
│   ├── generate_data.py      <- makes big text files (MBs to GBs) for timing tests
│   ├── local_baseline.sh     <- runs mapper|sort|reducer with NO Hadoop (baseline time)
│   ├── run_wordcount.sh      <- runs the job on Hadoop, times it, logs to results.csv
│   ├── set_workers.sh        <- (multi-node) choose how many workers do the computing
│   ├── experiments.sh        <- (Google Cloud) books + 1/2/4/8 GB, every configuration 3 times; resumable
│   └── analyze_results.py    <- averages runs, speedup/efficiency table + chart for the report
├── config-single-node/       <- Hadoop config for Stage 2
├── config-multi-node/        <- Hadoop config for Stage 3 (+ workers, hosts.example)
└── gcp/                      <- Appendix A: one-command cluster on Google Cloud
    ├── deploy.sh             <-   creates the VMs, firewall rules and cluster SSH key
    ├── startup.sh            <-   runs on every VM at every boot: installs + starts Hadoop
    └── cluster.sh            <-   status / log / ssh / experiment / progress / ui / results / stop / start / destroy
```

> **Using Git?** The included `.gitignore` leaves out `wordcount/data/`, which you can rebuild at any time with `generate_data.py` (the same seed gives the same files), and the per-machine `wordcount/results.csv`. When an experiment is finished, copy the CSV into a `results/` folder under a clear name, such as `results/gcp-cluster.csv`, and commit that.

---

## Stage 0 — What you need

| For | You need |
|---|---|
| Stage 1 | Any Linux machine with Python 3 (Cloud Shell or a VM) |
| Stage 2 | **One** Ubuntu VM. At least 2 CPUs, 4 GB RAM and 20 GB disk |
| Stage 3 | **Two to four** Ubuntu VMs on the same network, with 8 GB RAM each. The plan below uses **4: one master and three workers** |

> **Tip:** the easiest way to get these VMs is **Google Cloud with one command** ([Appendix A](#appendix-a--google-cloud-the-whole-cluster-with-one-command)), which does Stages 2 and 3 for you.

### 0.1 Get the kit

On the machine you're using:

```bash
cd ~
git clone <your-repo-url> hadoop-kit

# make sure the scripts have Linux line endings and are executable
sed -i 's/\r$//' ~/hadoop-kit/*.sh ~/hadoop-kit/*/*.sh ~/hadoop-kit/wordcount/*.py
chmod +x ~/hadoop-kit/*.sh ~/hadoop-kit/*/*.sh ~/hadoop-kit/wordcount/*.py
```

---

## Stage 1 — Test the program without Hadoop

Hadoop streaming connects your scripts like this: `input | mapper | sort | reducer`. So you can test the whole program with ordinary Linux pipes. **Always do this first.** A bug is much easier to find here than inside Hadoop.

```bash
cd ~/hadoop-kit/wordcount

# 1. Small test
echo "the cat sat on the mat the end" | python3 mapper.py
echo "the cat sat on the mat the end" | python3 mapper.py | LC_ALL=C sort | python3 reducer.py

# 2. Real data: 18 public-domain classic books (NLTK's "Project Gutenberg Selections", hosted on GitHub)
wget -O /tmp/gutenberg.zip https://raw.githubusercontent.com/nltk/nltk_data/gh-pages/packages/corpora/gutenberg.zip
rm -rf data/books && mkdir -p data/books
unzip -j /tmp/gutenberg.zip 'gutenberg/*.txt' -d data/books
ls -lh data/books        # 18 .txt files (Austen, Shakespeare, Melville, the King James Bible, ...), about 12 MB
cat data/books/*.txt | python3 mapper.py | LC_ALL=C sort | python3 reducer.py | sort -t$'\t' -k2,2nr | head

# 3. Generated data for the timing tests (fast; the same seed always gives the same files)
python3 generate_data.py --size-mb 1024 --files 8 --out data/1gb
```

> **Why not gutenberg.org directly?** Project Gutenberg's own site often refuses automated downloads with `503 Service Unavailable`, and is sometimes down for maintenance. The NLTK project (a Python language-processing library) keeps this ready-made selection of public-domain Gutenberg books on GitHub, which is far more reliable. If `unzip` is missing, run `sudo apt install -y unzip`. These files use the older Latin-1 text encoding; `mapper.py` handles that.
>
> **For your report ("data sources"):** *Project Gutenberg Selections* from the NLTK data collection: 18 public-domain English texts, about 12 MB. They're used to check correctness. For timing, use the generated data from step 3, whose size you control.

**How the code works** (useful for the "Explain your algorithm" section of your report):

- `mapper.py` reads text from standard input, lowercases it, finds the words, and prints `word<TAB>1` for each one.
- Hadoop then **sorts** all mapper output by word, so every line for the same word reaches the same reducer, next to each other.
- `reducer.py` reads those sorted lines and keeps a running total for each word. When the word changes, it prints the total for the previous word.
- Because adding up counts is associative, `reducer.py` can also be used as a **combiner**. That's a mini-reduce that runs on each mapper's output before it goes over the network. You'll test its effect in Stage 4.

---

## Stage 2 — Hadoop on ONE computer (single node)

On a single node, all the Hadoop daemons run on one machine: NameNode, DataNode, ResourceManager and NodeManager. This is the same setup as the Medium tutorial.

### 2.1 Use a `hadoop` user

Using the same user name on every machine makes Stage 3 easier. Create it like this. Another user name is also fine, as long as every machine uses the same one.

```bash
sudo adduser hadoop
sudo usermod -aG sudo hadoop
su - hadoop
```

### 2.2–2.4 Install Java and Hadoop and set the environment variables

**Recommended: run the install script.** Run it **as your normal user, without `sudo`**. It asks for your password when it needs it:

```bash
bash ~/hadoop-kit/install_hadoop.sh
source ~/.bashrc
```

Check the result:

```bash
hadoop version | head -1    # Hadoop 3.4.3
java -version               # openjdk version "11.0.x"
echo $HADOOP_HOME           # /opt/hadoop
grep "^export JAVA_HOME" $HADOOP_HOME/etc/hadoop/hadoop-env.sh   # one line
```

If all four look right, **go straight to 2.5.**

<details>
<summary><b>Manual install (only if you did NOT run the script)</b></summary>

These commands are exactly what the script does. Don't run them **after** the script, or you'll just get duplicate lines in your config files. They're here so you know what happened, for the "installation process" part of your report.

```bash
# 2.2 Java 11, Python 3, SSH
sudo apt update
sudo apt install -y openjdk-11-jdk-headless python3 openssh-server openssh-client rsync curl
sudo systemctl enable --now ssh
java -version                       # should say 11.x

# 2.3 Download Hadoop into /opt/hadoop
cd /tmp
wget https://dlcdn.apache.org/hadoop/common/hadoop-3.4.3/hadoop-3.4.3.tar.gz
#   (if that link is gone, use https://archive.apache.org/dist/hadoop/common/hadoop-3.4.3/hadoop-3.4.3.tar.gz)
sudo tar -xzf hadoop-3.4.3.tar.gz -C /opt
sudo mv /opt/hadoop-3.4.3 /opt/hadoop
sudo mkdir -p /opt/hadoop_data
sudo chown -R $USER:$USER /opt/hadoop /opt/hadoop_data

# 2.4 Environment variables (added to the end of ~/.bashrc)
cat >> ~/.bashrc <<'EOF'
export JAVA_HOME=/usr/lib/jvm/java-11-openjdk-amd64     # on ARM machines: ...-arm64
export HADOOP_HOME=/opt/hadoop
export HADOOP_CONF_DIR=$HADOOP_HOME/etc/hadoop
export PATH=$PATH:$HADOOP_HOME/bin:$HADOOP_HOME/sbin
export PDSH_RCMD_TYPE=ssh
EOF
source ~/.bashrc

# Hadoop's start scripts don't read ~/.bashrc, so JAVA_HOME must also go here:
echo "export JAVA_HOME=$JAVA_HOME" >> $HADOOP_HOME/etc/hadoop/hadoop-env.sh
```

</details>

### 2.5 Passwordless SSH to this machine

**Why:** `start-dfs.sh` and `start-yarn.sh` don't start the daemons directly. They log in over SSH to each machine that should run something, even when that's the same computer, and start it there. Without passwordless SSH they'd stop and ask for your password for each daemon. In Stage 3, the same method lets the master start the daemons on every worker.

```bash
ssh-keygen -t ed25519 -N "" -f ~/.ssh/id_ed25519
cat ~/.ssh/id_ed25519.pub >> ~/.ssh/authorized_keys
chmod 600 ~/.ssh/authorized_keys
ssh localhost exit        # type "yes" once
ssh 0.0.0.0 exit          # type "yes" once
```

| Line | What it does |
|---|---|
| `ssh-keygen ...` | Creates a **key pair**: a private key (`~/.ssh/id_ed25519`, which never leaves this machine) and a public key (`~/.ssh/id_ed25519.pub`, like a lock only your key opens). `-N ""` means no passphrase, so the scripts can use it unattended |
| `cat ... >> authorized_keys` | Adds your public key to the list of keys **allowed to log in** to this account |
| `chmod 600 ...` | Makes that list private to you. SSH ignores it if others could edit it |
| `ssh localhost exit` | A test login that logs straight back out. The first time, SSH asks *"Are you sure you want to continue connecting?"*; type `yes` |
| `ssh 0.0.0.0 exit` | The same test for `0.0.0.0`, the address Hadoop uses to start the **SecondaryNameNode** (a helper that backs up HDFS's metadata). SSH treats it as a separate host, so it needs its own `yes` |

**What you should see:** both `ssh` commands return to your prompt **without asking for a password**. The message `Warning: Permanently added 'localhost' (ED25519) to the list of known hosts.` is **normal**. SSH is saying it remembered this machine, so it won't ask again. Only the much louder `REMOTE HOST IDENTIFICATION HAS CHANGED!` needs attention; see Troubleshooting.

> If you get `ssh: connect to host localhost port 22: Connection refused`, run `sudo systemctl enable --now ssh`.

### 2.6 Configure Hadoop

Copy the four single-node config files over the default ones:

```bash
cp ~/hadoop-kit/config-single-node/*.xml $HADOOP_HOME/etc/hadoop/
grep -A1 "fs.defaultFS" $HADOOP_HOME/etc/hadoop/core-site.xml    # shows hdfs://localhost:9000
```

| File | What it sets |
|---|---|
| `core-site.xml` | `fs.defaultFS = hdfs://localhost:9000`, the address of HDFS |
| `hdfs-site.xml` | 1 copy of each block, 64 MB blocks, and where HDFS stores its files (`/opt/hadoop_data`) |
| `mapred-site.xml` | run MapReduce on YARN, and 512 MB per task |
| `yarn-site.xml` | the ResourceManager's address, shuffle support, and how much RAM and CPU YARN may use (2 GB, 2 cores) |

Each file has comments explaining every setting.

### 2.7 Format HDFS (once only)

```bash
hdfs namenode -format
```

Look for `Storage directory /opt/hadoop_data/namenode has been successfully formatted`. **Don't run this again** unless you want to wipe HDFS. See Troubleshooting if you do.

### 2.8 Start Hadoop

```bash
start-dfs.sh
start-yarn.sh
mapred --daemon start historyserver
jps
```

`jps` should list: `NameNode`, `DataNode`, `SecondaryNameNode`, `ResourceManager`, `NodeManager`, `JobHistoryServer`.

### 2.9 Check the web pages

| Page | URL (from outside the VM, use the VM's IP) |
|---|---|
| HDFS (NameNode) | http://localhost:9870 → "Datanodes" tab shows 1 live node |
| YARN (ResourceManager) | http://localhost:8088 → "Nodes" shows 1 node |
| Job history | http://localhost:19888 |

### 2.10 Put the input data into HDFS

**From here on, work in `~/hadoop-kit/wordcount`.** The data, the scripts and `results.csv` all live there.

```bash
cd ~/hadoop-kit/wordcount
hdfs dfs -mkdir -p input
hdfs dfs -put data/books  input/books
hdfs dfs -put data/1gb    input/1gb
```

Check that each folder holds the `.txt` files **directly**:

```bash
hdfs dfs -ls input            # input/1gb  input/books
hdfs dfs -ls input/1gb        # input/1gb/part-000.txt ... part-007.txt
```

**Two things to know about HDFS paths:**

- **Relative paths live in your HDFS home folder.** `input/books` means `/user/<your Linux user>/input/books`, which is `/user/hadoop/input/books` here. If you ever type a full path, use `/user/$USER/...`. Any other name there creates a separate, unused folder.
- **Run each `-put` only once.** `hdfs dfs -put data/1gb input/1gb` works like `cp`. If `input/1gb` doesn't exist yet, the files go straight into it. If it **already exists**, for example because you ran the command twice, the whole folder is copied *inside* it, giving `input/1gb/1gb/part-000.txt`. Hadoop then fails with `Not a file: .../input/1gb/1gb`. To fix it, delete and upload again:
  ```bash
  hdfs dfs -rm -r -f -skipTrash input/1gb
  hdfs dfs -put data/1gb input/1gb
  ```

### 2.11 Run the Python job on Hadoop

Still in `~/hadoop-kit/wordcount`:

```bash
./run_wordcount.sh input/books single-node-books
```

`./` means "the script in **this** folder", so this only works from `~/hadoop-kit/wordcount`. From anywhere else, use the full path: `~/hadoop-kit/wordcount/run_wordcount.sh ...`.

The script runs the same `hadoop jar hadoop-streaming-*.jar ...` command as the tutorials, with your Python files sent to the nodes using `-files`. You'll see progress such as `map 0% reduce 0%` up to `map 100% reduce 100%`, then the top 10 words, and the time is added to `results.csv`. Open http://localhost:8088 while the job runs to watch it.

Then try the bigger input:

```bash
./run_wordcount.sh input/1gb  single-node-1gb 3
```

Check that Hadoop got the **same answer** as the plain-pipeline version:

```bash
hdfs dfs -cat output/wordcount-single-node-books/part-* | LC_ALL=C sort > hadoop_result.txt
cat data/books/*.txt | python3 mapper.py | LC_ALL=C sort | python3 reducer.py | LC_ALL=C sort > local_result.txt
diff -q hadoop_result.txt local_result.txt && echo "Identical results"
```

### 2.12 Stop Hadoop

```bash
mapred --daemon stop historyserver
stop-yarn.sh
stop-dfs.sh
```

Next time, start it again with step 2.8. **Don't format again.** Your HDFS files are kept.

**You now have the "single computer" result.** Stage 3 adds more computers.

---

## Stage 3 — Hadoop on MULTIPLE computers (multi-node cluster)

This stage uses the following plan. Change the IPs to match yours.

| Hostname | Example IP | Runs | Role |
|---|---|---|---|
| `master` | 192.168.56.10 | NameNode, ResourceManager, JobHistoryServer, **plus** DataNode, NodeManager | Coordinates, and also stores blocks and runs tasks |
| `worker1` | 192.168.56.11 | DataNode, NodeManager | Stores blocks, runs map and reduce tasks |
| `worker2` | 192.168.56.12 | DataNode, NodeManager | Same as worker1 |
| `worker3` | 192.168.56.13 | DataNode, NodeManager | Same as worker1 |

> This is the same layout as our Google Cloud cluster (Appendix A): all 4 machines store data and run tasks.
>
> With only 3 machines, use master plus 2 workers, list just those 3 in `workers`, and set `dfs.replication` to 3.

### 3.1 Put the machines on one network

All machines must be able to `ping` each other.

- **Recommended: use [Appendix A](#appendix-a--google-cloud-the-whole-cluster-with-one-command) instead of doing 3.2–3.8 by hand.** One command creates the VMs, and each VM installs, configures and starts Hadoop by itself.
- To do it by hand, create 4 Ubuntu VMs with 2 vCPUs and 8 GB RAM each (`e2-standard-2`), in the **same VPC and subnet**.
- Firewall: allow **all traffic between the cluster VMs**, using the VPC's internal range. Allow SSH (22) and, if you want the web pages, 9870, 8088 and 19888 **from your own IP only**.
- Use the **private IPs** in `/etc/hosts`.
- **Stop the VMs when you're not using them** so they don't use up your credits.

### 3.2 Install Hadoop on every machine

On **every** machine, do Stage 2.1–2.5: **same user name**, same `/opt/hadoop` path, same Java. `install_hadoop.sh` makes this quick. Each machine needs its own copy of the kit, which is easiest with `git clone`.

### 3.3 Set hostnames and `/etc/hosts` on every machine

Set the hostname:

```bash
sudo hostnamectl set-hostname master       # worker1 / worker2 / worker3 on the others
```

Then edit `/etc/hosts` on **every** machine:

```bash
sudo nano /etc/hosts
```

Add the lines from `~/hadoop-kit/config-multi-node/hosts.example`, using your own IPs. **Delete the line `127.0.1.1  <hostname>`.** If it stays, the NameNode listens only on 127.0.1.1 and the workers can't connect to it. Find each machine's IP with `hostname -I`.

Test from every machine:

```bash
ping -c 2 master && ping -c 2 worker1 && ping -c 2 worker2 && ping -c 2 worker3
```

### 3.4 Passwordless SSH from master to every machine

`start-dfs.sh` and `start-yarn.sh` on the master log in to each worker over SSH to start its daemons. This is the same idea as 2.5, but the master's key now has to be accepted by every machine. Run this **on master**:

```bash
ssh-keygen -t ed25519 -N "" -f ~/.ssh/id_ed25519      # skip if the key already exists
for h in master worker1 worker2 worker3; do ssh-copy-id $h; done
for h in master worker1 worker2 worker3 0.0.0.0; do ssh $h hostname; done   # type "yes" for each
```

Each `ssh $h hostname` should print that machine's name **without asking for a password**.

> **Cloud VMs** usually don't allow password login, so `ssh-copy-id` fails. Instead, print the key with `cat ~/.ssh/id_ed25519.pub` on master and paste it as a new line into `~/.ssh/authorized_keys` on each worker.

### 3.5 Configure Hadoop on master, then copy the config to the workers

On **master**:

```bash
cp ~/hadoop-kit/config-multi-node/*.xml  $HADOOP_HOME/etc/hadoop/
cp ~/hadoop-kit/config-multi-node/workers $HADOOP_HOME/etc/hadoop/workers
```

What changes compared with the single-node config:

| File | Change | Why |
|---|---|---|
| `core-site.xml` | `hdfs://localhost:9000` → `hdfs://master:9000` | Every node needs to know where the NameNode is |
| `yarn-site.xml` | `localhost` → `master`; 4096 MB for tasks per node | Every NodeManager needs to know where the ResourceManager is; 4096 MB runs about 4 tasks at once |
| `hdfs-site.xml` | `dfs.replication` 1 → 4 | Every machine holds a copy of every block, so any machine can process any block locally |
| `mapred-site.xml` | adds the job history address `master:10020`; 1024 MB per task | Workers report finished jobs to the master |
| `workers` | `master worker1 worker2 worker3` | Tells the start scripts where to start DataNodes and NodeManagers |

Then copy the **same** config to every worker:

```bash
for h in worker1 worker2 worker3; do
  rsync -av $HADOOP_HOME/etc/hadoop/ $h:$HADOOP_HOME/etc/hadoop/
done
```

> These are the settings of our Google Cloud cluster, for machines with **8 GB of RAM**. On 4 GB machines, change `yarn.nodemanager.resource.memory-mb` and `yarn.scheduler.maximum-allocation-mb` to `2048`, and the three `1024` task sizes in `mapred-site.xml` to `512`, before copying. Keep the values **the same on every node**. The Stage 2 single-node config uses 2048/512, so for a fair one-machine result use `./set_workers.sh 1` on this cluster (Stage 4).

### 3.6 Clear old data, format, and start (on master only)

```bash
# Only if these machines ran Stage 2 before: stop it and wipe the old single-node HDFS everywhere
stop-yarn.sh; stop-dfs.sh
for h in master worker1 worker2 worker3; do ssh $h 'rm -rf /opt/hadoop_data/*'; done

hdfs namenode -format          # on master, once
start-dfs.sh                   # starts NameNode here + DataNodes on all 4 machines (via SSH)
start-yarn.sh                  # starts ResourceManager here + NodeManagers on all 4 machines
mapred --daemon start historyserver
```

### 3.7 Check that the nodes are talking

```bash
for h in master worker1 worker2 worker3; do echo "== $h"; ssh $h jps; done
hdfs dfsadmin -report | grep -E "Live datanodes|^Name:"     # expect: Live datanodes (4)
yarn node -list                                             # expect: Total Nodes:4, all RUNNING
```

- master should show `NameNode`, `SecondaryNameNode`, `ResourceManager`, `JobHistoryServer`, `DataNode` and `NodeManager`.
- Each worker should show `DataNode` and `NodeManager`.
- In a browser, open `http://<master-ip>:9870` (Datanodes tab) and `http://<master-ip>:8088` (Nodes). Take screenshots for your report.

### 3.8 Run the same job on the cluster

On **master**, in the same folder as in Stage 2:

```bash
cd ~/hadoop-kit/wordcount
python3 generate_data.py --size-mb 1024 --files 8 --out data/1gb     # if not already on master
hdfs dfs -mkdir -p input
hdfs dfs -put data/books input/books      # run each -put once (see 2.10)
hdfs dfs -put data/1gb   input/1gb
./run_wordcount.sh input/books 4-vms-books 4
```

While it runs, the "Applications" view at `:8088` shows map tasks running on all 4 machines at the same time. That is the parallel processing working.

---

## Stage 4 — The performance comparison

### 4.1 What to measure

Use the **same program and the same data** in every run, and change only the number of computers doing the work:

| Run | Where | Label to use |
|---|---|---|
| A | Plain Python pipeline, no Hadoop (one process) | `plain-python` |
| B | Hadoop, single-node cluster (Stage 2) | `single-node` |
| C | Multi-node cluster, 1 machine running tasks (the master) | `1-vm` |
| D | Multi-node cluster, 2 machines running tasks | `2-vms` |
| E | Multi-node cluster, 3 machines running tasks | `3-vms` |
| F | Multi-node cluster, 4 machines running tasks | `4-vms` |
| (bonus) | F with a combiner | `4-vms-combiner` |

Run each one **3 times** and use the average. Do it on a small dataset (`books`) and a large one (`1gb`). Don't run anything else on the cluster meanwhile, so background load doesn't distort the times.

### 4.2 Commands

```bash
cd ~/hadoop-kit/wordcount

# A: no Hadoop (on one machine)
./local_baseline.sh data/1gb plain-python

# B: on the single-node cluster (Stage 2)
./run_wordcount.sh input/1gb single-node 4

# C-F: on the multi-node cluster (Stage 3), on master.
# set_workers.sh keeps HDFS on all 4 machines but lets only the first N in 'workers' run tasks.
# Keep the number of reducers (4) the same in every run, so only the machine count changes.
./set_workers.sh 1 && ./run_wordcount.sh input/1gb 1-vm  4
./set_workers.sh 2 && ./run_wordcount.sh input/1gb 2-vms 4
./set_workers.sh 3 && ./run_wordcount.sh input/1gb 3-vms 4
./set_workers.sh 4 && ./run_wordcount.sh input/1gb 4-vms 4

# Bonus: the combiner reduces the data sent over the network in the shuffle
COMBINER=1 ./run_wordcount.sh input/1gb 4-vms-combiner 4
```

All results go into `~/hadoop-kit/wordcount/results.csv`, which you can open in Excel or Google Sheets to make your table and chart. If you use Git, copy it into `results/` under a clear name when you're done (see "What's in this kit").

### 4.3 Working out speedup

`analyze_results.py` does the averaging and the arithmetic for you, and draws the chart for the report:

```bash
python3 analyze_results.py results.csv          # or results-gcp.csv from ./cluster.sh results
# -> prints a table, writes summary.csv and summary.png (needs: sudo apt install -y python3-matplotlib)
```


- **Speedup** with N machines = time with 1 machine ÷ time with N machines
- **Efficiency** = speedup ÷ N. 100% would be perfect; real clusters are lower.

### 4.4 What you'll probably see, and why (for your discussion)

- **On small data (books), Hadoop is *slower* than plain Python.** Every job pays for starting JVMs, scheduling, and writing to HDFS, and that overhead is bigger than the actual work. On our cluster the books took 77.5 s on 4 VMs against 4.0 s in plain Python.
- **On large data (1 GB and up), adding machines helps.** With 64 MB blocks, 1 GB gives 16 map tasks. One machine runs about 3–4 of them at a time, and four machines run about four times as many. We measured a speedup of 2.91× on 4 VMs at 1 GB and 3.11× at 8 GB (all results are in the [README](README.md#results-google-cloud-mean--stdev-of-3-runs)).
- **The speedup is less than ideal** because of the fixed job overhead, the shuffle (all reducers fetching from all mappers over the network), and the final step having to wait for the slowest task.
- **The combiner** usually helps noticeably, because word count produces many repeated `word 1` lines that can be added up before the shuffle.
- **Data locality:** the job page at `:19888` shows "Data-local map tasks". With a copy of every block on every machine, almost every map task reads its block from the local disk.

### 4.5 Material to collect for the report

- screenshots of `jps` on each node, the NameNode "Datanodes" page, and the YARN "Nodes" page
- the output of `hdfs dfsadmin -report` and `yarn node -list`
- a running job at `:8088`, showing tasks on different workers
- `results.csv` turned into a table and a chart
- the top words from the output and the `diff` check that shows Hadoop's answer matches plain Python
- the machine specs (CPU, RAM, OS, cloud VM type, network) for the "deployment environment" section

---

## Appendix A — Google Cloud: the whole cluster with one command

Instead of installing every machine by hand, `gcp/deploy.sh` creates the VMs and gives each one `gcp/startup.sh` as its **startup script**. That's Google Cloud's version of AWS "user data": Compute Engine runs it as root **on every boot** of every VM. The script:

| When | What `startup.sh` does on each VM |
|---|---|
| First boot | Installs Java 11 and Python 3, downloads Hadoop 3.4.3 to `/opt/hadoop`, creates the `hadoop` user, installs a shared cluster SSH key, writes the Hadoop config, formats HDFS (master), starts the daemons, and on the master copies in the word-count and experiment scripts, downloads the books and uploads them to HDFS (`experiments.sh` generates the 1/2/4/8 GB data later, one at a time) |
| Every later boot | Rewrites the config and starts the daemons again, so **stopping and starting the VMs brings the whole cluster back** |
| VM shutdown | Stops the daemons cleanly (they run as `hadoop-*` systemd services), so HDFS isn't damaged |

> **For your report:** `startup.sh` is the installation process written as code ("infrastructure as code"). Its steps are the same as Stage 2.2–2.6 and Stage 3, and its comments explain each one. You can describe it in the "installation process" section and attach it with your source code.

**Default cluster:** 4 VMs (`master`, `worker1`, `worker2`, `worker3`), each `e2-standard-2` (2 vCPUs, 8 GB RAM, 70 GB disk, enough for the 8 GB dataset), Ubuntu 24.04, in Singapore (`asia-southeast1-b`). **All 4 VMs run tasks**: the master runs the NameNode and ResourceManager **and** a DataNode and NodeManager, just like a single-node machine. HDFS keeps **4 copies** of every block, so any VM can process any block from its own disk.

### A.1 Before you start

1. **A Google Cloud account with credits.** New accounts get a $300 free trial for 90 days (a card is needed to sign up, but you aren't charged during the trial). Free-trial accounts can run at most **8 vCPUs at once**, which is exactly 4 × `e2-standard-2`.
2. **A project.** Go to [console.cloud.google.com](https://console.cloud.google.com) → project picker at the top → **New project**, for example `cst435-hadoop`. Note its **Project ID**.
3. **(Recommended) A budget alert.** Go to Billing → Budgets & alerts → Create budget, for example $20 with emails at 50% and 90%.

**Cost:** an `e2-standard-2` costs roughly $0.08 per hour, so the 4-VM cluster costs about **$0.33 per hour while running**. The full experiment runs about 35 hours, so about $12. Stopped VMs still pay for their disks (about $1 a day for 4 × 70 GB), so run `./cluster.sh destroy` once the results are downloaded.

### A.2 Open Cloud Shell and get the kit

Click the **Cloud Shell** icon (`>_`, top right of the console). It's a free Linux terminal in your browser with `gcloud` already installed and logged in, so **nothing needs installing on your laptop**.

Get the kit into Cloud Shell, either from your Git repo:

```bash
git clone <your-repo-url> hadoop-kit
```

or by uploading the zip: Cloud Shell's **⋮** menu → **Upload** → choose `hadoop-kit.zip`, then:

```bash
unzip -o hadoop-kit.zip
```

Then:

```bash
cd ~/hadoop-kit/gcp
sed -i 's/\r$//' *.sh ../wordcount/*.sh ../wordcount/*.py   # in case of Windows line endings
chmod +x *.sh ../wordcount/*.sh
gcloud config set project <YOUR_PROJECT_ID>
```

### A.3 Deploy

**Optional first:** run `DRY_RUN=1 ./deploy.sh` to see every `gcloud` command it would run, without creating anything.

```bash
./deploy.sh
```

If Cloud Shell asks you to **Authorize** gcloud, click Authorize. The script enables the Compute Engine API (the first time this can take a minute), creates the firewall rules and the VMs, and finishes in about 1–2 minutes. **The VMs then install everything by themselves, which takes about 5–10 minutes.** Follow the master's progress:

```bash
./cluster.sh log          # Ctrl+C to stop watching
```

The first `gcloud compute ssh` asks to create an SSH key for Cloud Shell. Press **Enter** at the passphrase questions to leave them empty. Wait until the log shows **`CLUSTER READY`** and lists the nodes, then check:

```bash
./cluster.sh status       # 4 VMs RUNNING, "Total Nodes:4", "Live datanodes (4)"
```

**Options** (put them in front of `./deploy.sh`):

| Setting | Default | Example |
|---|---|---|
| `WORKERS` | `3` (4 VMs in total) | `WORKERS=0` gives a single VM; `WORKERS=2` gives 3 VMs |
| `ZONE` | `asia-southeast1-b` | `ZONE=us-central1-a` (a little cheaper) |
| `MACHINE_TYPE` | `e2-standard-2` | Avoid `e2-medium`: it's shared-core and its CPU bursts make timings inconsistent |
| `ALLOW_UI_FROM` | empty (web UIs closed) | `ALLOW_UI_FROM=203.0.113.7/32` opens 9870/8088/19888 to **your** IP only |
| `YARN_MEMORY_MB` / `TASK_MEMORY_MB` | `4096` / `1024` | Memory for tasks per node, and per task. This gives about 4 tasks at once per VM |
| `DRY_RUN` | `0` | `DRY_RUN=1` only prints the commands |

### A.4 Run the experiments

**Full experiment (recommended).** From Cloud Shell:

```bash
./cluster.sh experiment   # starts ~/wordcount/experiments.sh on master in the background
./cluster.sh progress     # running? last log lines, runs done / failed, free disk
```

It runs books, 1 GB, 2 GB, 4 GB and 8 GB, one dataset at a time (generate → upload → Hadoop on 1, 2, 3, 4 VMs, 4 VMs + combiner, plain Python, 3 rounds → delete the 1/2/4/8 GB data). That's 90 runs in about 35 hours, and you can close Cloud Shell meanwhile. If it stops, run `./cluster.sh experiment` again: it skips runs already in `results.csv`. Timeline, settings (`RUNS`, `BIG_DATASETS=8gb`, …) and troubleshooting are in [`DEPLOY.md`](DEPLOY.md). Don't run test jobs by hand on the same cluster first, because every run is logged to `results.csv`.

**By hand** (for a quick check or the demo):

```bash
./cluster.sh ssh          # you're now on master as the hadoop user
```

On master:

```bash
cd ~/wordcount
hdfs dfs -ls input                       # input/books is already there
cat $HADOOP_CONF_DIR/workers             # master worker1 worker2 worker3

# 1 GB isn't made at boot (experiments.sh makes and deletes it), so make it once for manual runs
python3 generate_data.py --size-mb 1024 --files 8 --out data/1gb
hdfs dfs -put data/1gb input/1gb         # once only (see 2.10)

# 1 -> 4 VMs doing the computing. Keep 4 reducers in every run.
./set_workers.sh 1 && ./run_wordcount.sh input/1gb 1-vm   4
./set_workers.sh 2 && ./run_wordcount.sh input/1gb 2-vms  4
./set_workers.sh 3 && ./run_wordcount.sh input/1gb 3-vms  4
./set_workers.sh 4 && ./run_wordcount.sh input/1gb 4-vms  4

# small data (shows Hadoop's fixed overhead), combiner, and plain Python on one VM
./run_wordcount.sh input/books 4-vms-books 4
COMBINER=1 ./run_wordcount.sh input/1gb 4-vms-combiner 4
./local_baseline.sh data/1gb plain-python-1vm
```

Repeat each run 3 times and average, as in Stage 4. The **books** (`input/books`) are also downloaded and uploaded automatically, so you can run the correctness check from Stage 2.11 on the cluster: `./run_wordcount.sh input/books 4-vms-books 4`.

**About the "1 VM" result:** `set_workers.sh 1` leaves only the master's NodeManager running, so all the computing happens on one VM. Because every VM holds a full copy of the data, the master reads everything from its own disk, just like a single machine. If you want a **completely separate** single-VM run for the report, do it before or after the 4-VM cluster: `./cluster.sh destroy`, then `WORKERS=0 ./deploy.sh`, run the same commands, and destroy it again.

When you're done, copy the results to Cloud Shell and download them:

```bash
exit                      # leave master
./cluster.sh results      # saves results-gcp.csv; then ⋮ > Download in Cloud Shell
python3 ../wordcount/analyze_results.py results-gcp.csv   # summary table, summary.png, summary-scaling.png
```

### A.5 Web pages

```bash
./cluster.sh ui
```

This prints the links if you deployed with `ALLOW_UI_FROM=<your IP>/32`. Otherwise it shows how to open them safely, either by allowing only your IP or through Cloud Shell's **Web Preview**.

### A.6 Stop, start, delete

| Command | What it does | Cost afterwards |
|---|---|---|
| `./cluster.sh stop` | Stops all VMs; HDFS data is kept | Disks only (about $1 a day for 4 × 70 GB) |
| `./cluster.sh start` | Starts them; Hadoop comes back by itself in 1–2 minutes | VMs running again |
| `./cluster.sh destroy` | Deletes the VMs, disks and firewall rules (asks first) | Nothing |

Destroy the cluster after your demo video and final runs.

### A.7 Troubleshooting (Google Cloud)

| Problem | Fix |
|---|---|
| `Quota 'CPUS' exceeded` or `IN_USE_ADDRESSES` | Free-trial limit. Use `WORKERS=2`, or stop other VMs in the project |
| `ZONE_RESOURCE_POOL_EXHAUSTED` | That zone is out of this machine type. Run `./cluster.sh destroy` (if anything was created), then `ZONE=asia-southeast1-a ./deploy.sh` |
| `These VMs already exist` | A cluster is already deployed. Use it, or `./cluster.sh destroy` first |
| `./cluster.sh log` never reaches `CLUSTER READY` | Look for `ERROR` or `WARNING` lines. Check a worker's log: `gcloud compute ssh worker1 --zone=<ZONE> --command 'sudo tail -50 /var/log/hadoop-startup.log'` |
| A node is missing from `status` | Rerun its startup script: `gcloud compute ssh <node> --zone=<ZONE> --command 'sudo google_metadata_script_runner startup'` |
| `Permission denied (publickey)` from `./cluster.sh` | Delete Cloud Shell's key with `rm ~/.ssh/google_compute_engine*` and run the command again; it creates a new one |
| Results look slower than expected | Make sure no other jobs are running (`yarn application -list`) and that `./set_workers.sh N` really shows N RUNNING nodes |

---

## Appendix B — Troubleshooting

**Scripts and SSH**

| Problem | Fix |
|---|---|
| `bad interpreter`, `$'\r': command not found` | Windows line endings. Run the `sed` line from Stage 0.1 |
| `Permission denied` running a `.sh` script | The script isn't executable. Run the `chmod` line from Stage 0.1 |
| `ssh: connect to host localhost port 22: Connection refused` | `sudo systemctl enable --now ssh`, or `sudo service ssh start` |

**Folders and HDFS paths**

| Problem | Fix |
|---|---|
| `cp: cannot stat 'hadoop-kit/config-single-node/*.xml'` | You're not in your home folder. Use the full path: `cp ~/hadoop-kit/config-single-node/*.xml $HADOOP_HOME/etc/hadoop/` |
| `./run_wordcount.sh: No such file or directory` | The script is in `wordcount/`. Run `cd ~/hadoop-kit/wordcount` first |
| `Not a file: .../input/1gb/1gb`, or `hdfs dfs -ls -R input` shows `input/1gb/1gb/...` | You ran `-put` twice. `hdfs dfs -rm -r -f -skipTrash input/1gb`, then `-put` once (2.10) |
| Your files ended up in `/user/<another name>/...` or another odd folder | Use relative paths (`input/...`) or `/user/$USER/...`. Remove the wrong folder with `hdfs dfs -rm -r -f -skipTrash /user/<wrong name>` |
| `ERROR 503: Service Unavailable` from `wget ... gutenberg.org` | Project Gutenberg is refusing downloads or is under maintenance. Use the GitHub copy of the books from Stage 1, step 2 |
| `Input 'input/...' not found in HDFS` | Check with `hdfs dfs -ls input`. Upload the data (2.10) |

**Hadoop**

| Problem | Fix |
|---|---|
| `JAVA_HOME is not set and could not be found` | Add `export JAVA_HOME=/usr/lib/jvm/java-11-openjdk-amd64` to `$HADOOP_HOME/etc/hadoop/hadoop-env.sh` on **every** node |
| `pdsh@...: rcmd: socket: Permission denied` | `export PDSH_RCMD_TYPE=ssh` (in `~/.bashrc`), or `sudo apt remove pdsh` |
| `WARNING: REMOTE HOST IDENTIFICATION HAS CHANGED!` | A machine at that name or IP now has a new SSH key (recreated VM, or the IP was reused). Run `ssh-keygen -R <hostname>` and connect again |
| `Connection refused` to `master:9000` | Is the NameNode running (`jps` on master)? Did you delete the `127.0.1.1 master` line in `/etc/hosts`? Is a firewall blocking it? |
| `hdfs dfsadmin -report` shows fewer live DataNodes than expected | Look at the log on that worker: `tail -50 $HADOOP_HOME/logs/*datanode*.log`. Usually the cause is `/etc/hosts`, the firewall, or mismatched cluster IDs (see the next row) |
| DataNodes don't start: `Incompatible clusterIDs` | Stop HDFS, run `rm -rf /opt/hadoop_data/*` on the workers, then run `start-dfs.sh` again. (After re-formatting the NameNode, always wipe the DataNode folders too) |
| Job stays at `ACCEPTED`, `map 0%`, forever | No NodeManagers, or not enough memory. Check `yarn node -list`. Memory per task must fit inside `yarn.nodemanager.resource.memory-mb` |
| `Could not find or load main class ...MRAppMaster` | The `mapred-site.xml` from this kit fixes it. Check that Hadoop is really at `/opt/hadoop` |
| `PipeMapRed.waitOutputThreads(): subprocess failed with code 1` | The Python script crashed. Test it with Stage 1 pipes, and see the error with `yarn logs -applicationId <id> \| less` |
| `... subprocess failed with code 127` | `python3` is missing on a worker. Run `sudo apt install python3` on every node |
| `Output directory ... already exists` | `run_wordcount.sh` deletes it for you. By hand: `hdfs dfs -rm -r output/<name>` |
| `Name node is in safe mode` | Wait about 30 s after starting, or run `hdfs dfsadmin -safemode leave` |
| `WARN util.NativeCodeLoader: Unable to load native-hadoop library` | Harmless; ignore it |

**Useful log locations:** `$HADOOP_HOME/logs/` on each node (one file per daemon), and `yarn logs -applicationId <application_id>` for the output of your mapper and reducer tasks.

---

## Appendix C — Command cheat sheet

```bash
# Ubuntu: start / stop Hadoop (on master)
start-dfs.sh;  start-yarn.sh;  mapred --daemon start historyserver
mapred --daemon stop historyserver;  stop-yarn.sh;  stop-dfs.sh

# Health
jps                                  # which Hadoop daemons are running here
hdfs dfsadmin -report                # DataNodes and disk space
yarn node -list                      # NodeManagers
yarn application -list               # running jobs

# HDFS files (relative paths = /user/$USER/...)
hdfs dfs -ls input
hdfs dfs -put localdir input/name    # once only: a second run nests the folder
hdfs dfs -cat output/wordcount-X/part-* | head
hdfs dfs -rm -r output/wordcount-X
hdfs fsck input/1gb -files -blocks -locations   # which worker holds which block

# Job (from ~/hadoop-kit/wordcount)
./run_wordcount.sh <hdfs-input> <label> [reducers]
yarn logs -applicationId <id>
```

## References

- Apache Hadoop 3.4 documentation: "Single Node Setup" and "Cluster Setup" — https://hadoop.apache.org/docs/r3.4.3/
- Hadoop Streaming documentation — https://hadoop.apache.org/docs/r3.4.3/hadoop-streaming/HadoopStreaming.html
- Google Cloud, "Use startup scripts on Linux VMs" — https://cloud.google.com/compute/docs/instances/startup-scripts/linux
- Google Cloud, "Free Google Cloud features and trial offer" — https://cloud.google.com/free/docs/free-cloud-features
- M. G. Noll, "Writing an Hadoop MapReduce Program in Python" — https://www.michael-noll.com/tutorials/writing-an-hadoop-mapreduce-program-in-python/
- R. DeFilippi, "Your First Map Reduce — Using Hadoop with Python and OSX", Medium
