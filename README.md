# CST435 Assignment 2: Python MapReduce Word Count on Hadoop

A word-count program written in Python and run on Hadoop 3.4.3 through **Hadoop Streaming**. We ran it in two environments and compared it against plain Python:

1. **Plain Python**: `mapper | sort | reducer` on one machine, with no Hadoop
2. **Single-node Hadoop**: a Windows laptop running Ubuntu 24.04 in WSL2
3. **Four-VM Hadoop cluster on Google Cloud**: `master` + `worker1..3`, created by one script (`gcp/deploy.sh`) and installed automatically by VM startup scripts

**Stack:** Ubuntu 24.04, Hadoop 3.4.3, OpenJDK 11, Python 3.

> The full step-by-step instructions are in **[GUIDE.md](GUIDE.md)**: WSL2 setup, single-node install, multi-node cluster, the Google Cloud deployment (Appendix B), troubleshooting, and a command cheat sheet. This README is the short overview.

---

## Repository layout

```
.
├── GUIDE.md                  # full setup and experiment guide (start here)
├── install_hadoop.sh         # installs Java 11 + Hadoop 3.4.3 on one Ubuntu machine
├── wordcount/
│   ├── mapper.py             # map:    text -> "word<TAB>1"
│   ├── reducer.py            # reduce: sorted "word<TAB>1" -> "word<TAB>total" (also used as combiner)
│   ├── generate_data.py      # deterministic synthetic text generator (Zipf-like vocabulary)
│   ├── local_baseline.sh     # runs the no-Hadoop baseline and logs the time
│   ├── run_wordcount.sh      # submits the streaming job, times it, logs a row to results.csv
│   ├── set_workers.sh        # chooses how many VMs run tasks (starts/stops NodeManagers)
│   ├── experiments.sh        # runs all 16 configurations x 3 in rounds; resumable
│   └── analyze_results.py    # averages runs, computes speedup/efficiency, draws the chart
├── gcp/
│   ├── deploy.sh             # creates firewall rules, cluster SSH key and the VMs (run in Cloud Shell)
│   ├── startup.sh            # VM startup script: installs, configures and starts Hadoop on every boot
│   ├── cluster.sh            # status / log / ssh / ui / results / stop / start / destroy
│   └── README.md
├── config-single-node/       # Hadoop *-site.xml for the laptop single node
├── config-multi-node/        # *-site.xml, workers, hosts.example for a hand-built cluster
├── docker/                   # alternative: 1 master + 3 workers in containers
├── results.csv               # single-node (laptop) run
├── results-gcp.csv           # all 48 runs on the Google Cloud cluster
└── summary-gcp.csv           # per-configuration mean / stdev / speedup / efficiency (from analyze_results.py)
```

## How the algorithm works

- **`mapper.py`** reads its split from stdin as UTF-8 (replacing bad bytes), lowercases each line, extracts words with `[^\W_]+(?:'[^\W_]+)*` (keeps inner apostrophes, as in *don't*), and prints `word\t1` for each one.
- **Shuffle and sort.** Hadoop hashes each word to one of R reducers and sorts each reducer's input, so all lines for the same word arrive together.
- **`reducer.py`** keeps only the current word and a running total, and prints `word\ttotal` when the word changes. Memory use is constant; malformed lines are skipped.
- **Combiner.** Addition is associative and commutative, so `reducer.py` also runs as a combiner on each map task's output, shrinking what is sent over the network.

## Deployment environment

| Environment | Machines | Hardware | Software |
|---|---|---|---|
| Laptop, single node | 1 | Windows 11, 8 GB RAM; WSL2 limited to 6 GB / 6 CPUs | Ubuntu 24.04 (WSL2), OpenJDK 11, Hadoop 3.4.3 |
| Google Cloud cluster | 4 VMs: `master`, `worker1..3` | `e2-standard-2` (2 vCPU, 8 GB RAM, 30 GB balanced disk) each, zone `asia-southeast1-b` | Ubuntu 24.04 LTS, OpenJDK 11, Hadoop 3.4.3 |

The master also runs a DataNode and NodeManager, so all four VMs store data and run tasks. Main cluster settings: `dfs.replication=4` (every VM holds every block), 64 MB blocks, 4096 MB / 2 vcores of YARN memory per node, 1024 MB per task, 4 reducers per job. Four `e2-standard-2` VMs (8 vCPUs) is the free-trial limit; the cluster cost about US$0.30/hour and was stopped between sessions.

## Test data

| Dataset | HDFS path | Size | Files | Map tasks | Used for |
|---|---|---|---|---|---|
| books | `input/books` | 11.2 MB | 18 | 18 | correctness on real text |
| 50mb | `input/50mb` | 50.4 MB (2 × 25 MB) | 2 | 2 | shows Hadoop's fixed job overhead |
| 1gb | `input/1gb` | 1026.3 MB (8 × 128 MB) | 8 | 16 | shows the speedup from adding VMs |

**books** is the "Project Gutenberg Selections" corpus from NLTK data (18 public-domain classics: Austen, Shakespeare, Melville, the King James Bible, …). gutenberg.org returned HTTP 503 during the project, so `startup.sh` downloads NLTK's copy from GitHub.

**Synthetic data** comes from [`generate_data.py`](wordcount/generate_data.py) (run automatically on the master at first boot). It uses a fixed seed (`435`) so the files are byte-identical everywhere; a vocabulary of 264 common English words plus 20,000 invented 2–4-syllable words; Zipf (1/rank) frequencies; and a pool of 50,000 sentences of 6–16 words sampled into each file. Because it is reproducible, `wordcount/data/` is in `.gitignore`.

## Quick start

### Test locally (no Hadoop needed)

```bash
cd wordcount
echo "the cat sat on the mat the end" | python3 mapper.py | LC_ALL=C sort | python3 reducer.py
```

### Google Cloud cluster (what we used)

In **Google Cloud Shell**:

```bash
cd ~/hadoop-kit/gcp
gcloud config set project <YOUR_PROJECT_ID>
./deploy.sh              # 4 x e2-standard-2: master + worker1..3
./cluster.sh log         # wait for "CLUSTER READY" (data is generated and uploaded to HDFS automatically)
./cluster.sh ssh         # then on master:
#   cd ~/wordcount && ./run_wordcount.sh input/1gb 4-vms 4
#   nohup ./experiments.sh > experiments.log 2>&1 &     # the full 48-run experiment, resumable
./cluster.sh results     # copy results-gcp.csv back to Cloud Shell
./cluster.sh stop        # stop paying for CPUs when you're done
```

See GUIDE.md Appendix B for details. **Never commit `gcp/.keys/`** — it holds the cluster's private SSH key (already in `.gitignore`).

### Single node (laptop / WSL2)

```bash
bash install_hadoop.sh && source ~/.bashrc    # as the hadoop user, not with sudo
# copy config-single-node/*.xml into $HADOOP_HOME/etc/hadoop/, format HDFS, start daemons (GUIDE.md Stage 2)
cd wordcount && ./run_wordcount.sh input/books single-node-books 2
```

## Performance experiment

Only one thing changes at a time: the number of VMs running tasks (`set_workers.sh N` starts the YARN NodeManager on the first N VMs and stops the rest; HDFS stays on all four with replication 4, so data placement never changes). Everything else is fixed: same VMs, program, data, 64 MB blocks, 4 reducers.

- 16 configurations: 3 inputs × 1–4 VMs, plus 4 VMs + combiner on 1 GB, plus the no-Hadoop baseline on each input
- Each run 3 times (48 runs), in three rounds by `experiments.sh`, so a temporary cloud slowdown is spread across configurations
- **Speedup(N)** = T(1 VM) ÷ T(N VMs), **Efficiency(N)** = Speedup(N) ÷ N

```bash
python3 wordcount/analyze_results.py results-gcp.csv --out summary-gcp   # table + summary-gcp.csv (+ .png with matplotlib)
```

## Results (Google Cloud, mean ± stdev of 3 runs)

| Configuration | VMs | books (s) | 50 MB (s) | 1 GB (s) | Speedup (1 GB) | Efficiency (1 GB) |
|---|---|---|---|---|---|---|
| Plain Python, no Hadoop | 1 | 2.4 ± 0.1 | 9.0 ± 0.0 | 195.7 ± 1.9 | — | — |
| Hadoop, 1 VM | 1 | 114.8 ± 2.9 | 64.6 ± 4.5 | 547.4 ± 24.5 | 1.00× | 100% |
| Hadoop, 2 VMs | 2 | 72.3 ± 2.4 | 52.0 ± 1.6 | 346.2 ± 62.3 | 1.58× | 79% |
| Hadoop, 3 VMs | 3 | 62.2 ± 3.5 | 54.7 ± 2.6 | 284.5 ± 42.4 | 1.92× | 64% |
| Hadoop, 4 VMs | 4 | 55.5 ± 2.2 | 47.8 ± 0.7 | 204.0 ± 5.0 | 2.68× | 67% |
| Hadoop, 4 VMs + combiner | 4 | — | — | 126.6 ± 14.2 | — | — |

Speedup on books: 1.59×, 1.85×, 2.07×; on 50 MB: 1.24×, 1.18×, 1.35× (2, 3, 4 VMs). Raw runs: [`results-gcp.csv`](results-gcp.csv); summary: [`summary-gcp.csv`](summary-gcp.csv). The laptop single-node books run (68.7 s, 2 reducers) is in [`results.csv`](results.csv).

**Correctness.** The books corpus has 2,182,044 words, 43,825 distinct; top ten: the (133,602), and (95,442), of (71,269), to (48,057), a (33,944), in (33,562), i (29,134), that (28,434), he (25,566), it (21,875). The sorted 4-VM Hadoop output and the plain pipeline's output are identical (`diff`).

### Key findings

- **Small inputs: overhead dominates.** Even on 4 VMs Hadoop was 23× (books) and 5× (50 MB) slower than plain Python — a fixed cost of roughly 40–50 s per job (job submission, ApplicationMaster, a JVM per task, replicated HDFS output). The 50 MB input has only 2 map tasks, so more than 2 VMs cannot help.
- **1 GB: adding VMs helps, less than linearly.** 2.68× on 4 VMs (67% efficiency). Limits: serial/network work (Amdahl, s ≈ 0.16), task slots that grow in steps (16 maps, ~4 containers per VM), and only 2 vCPUs per VM.
- **Variability.** The 2- and 3-VM 1 GB runs vary widely (first-day runs 418 s and 236 s vs. 305–314 s later) — shared cloud hosts make single runs misleading, hence 3 repeats.
- **Hadoop vs. one machine.** Plain Python did 1 GB in 195.7 s; Hadoop only drew level on 4 VMs (204.0 s). With the combiner (126.6 s) it was 1.61× faster than without and **1.55× faster than plain Python** — Hadoop wins here only when the job also reduces the data it shuffles.

## References

- Apache Hadoop 3.4.3 documentation: Single Node Setup, Cluster Setup, Hadoop Streaming
- J. Dean and S. Ghemawat, "MapReduce: Simplified data processing on large clusters," CACM, 2008
- Michael G. Noll, *Writing an Hadoop MapReduce Program in Python*
- Google Cloud, "Use startup scripts on Linux VMs"
- NLTK Data, "Project Gutenberg Selections"
- See GUIDE.md § References for the full list.
