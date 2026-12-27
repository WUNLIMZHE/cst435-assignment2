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
├── DEPLOY.md                 # Google Cloud: deploy the cluster and run the full experiment
├── install_hadoop.sh         # installs Java 11 + Hadoop 3.4.3 on one Ubuntu machine
├── wordcount/
│   ├── mapper.py             # map:    text -> "word<TAB>1"
│   ├── reducer.py            # reduce: sorted "word<TAB>1" -> "word<TAB>total" (also used as combiner)
│   ├── generate_data.py      # deterministic synthetic text generator (Zipf-like vocabulary)
│   ├── local_baseline.sh     # runs the no-Hadoop baseline and logs the time
│   ├── run_wordcount.sh      # submits the streaming job, times it, logs a row to results.csv
│   ├── set_workers.sh        # chooses how many VMs run tasks (starts/stops NodeManagers)
│   ├── experiments.sh        # full experiment: books + 1/2/4/8 GB, one dataset at a time; resumable
│   └── analyze_results.py    # averages runs, speedup/efficiency/vs-Python, per-dataset + scaling charts
├── gcp/
│   ├── deploy.sh             # creates firewall rules, cluster SSH key and the VMs (run in Cloud Shell)
│   ├── startup.sh            # VM startup script: installs, configures and starts Hadoop on every boot
│   ├── cluster.sh            # status / log / ssh / experiment / progress / ui / results / stop / start / destroy
│   └── README.md
├── config-single-node/       # Hadoop *-site.xml for the laptop single node
├── config-multi-node/        # same settings as the Google Cloud cluster, for building one by hand
├── docker/                   # alternative: 1 master + 3 workers in containers
├── results.csv               # single-node (laptop) run
├── results-gcp.csv           # every run on the Google Cloud cluster (90 successful, 3 failed and retried)
├── summary-gcp.csv           # per-configuration mean / stdev / speedup / efficiency / vs Python (from analyze_results.py)
├── summary-gcp.png           # job time against number of VMs, one panel per dataset
└── summary-gcp-scaling.png   # job time and parallel efficiency against data size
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
| Google Cloud cluster | 4 VMs: `master`, `worker1..3` | `e2-standard-2` (2 vCPU, 8 GB RAM, 70 GB balanced disk) each, zone `asia-southeast1-b` | Ubuntu 24.04 LTS, OpenJDK 11, Hadoop 3.4.3 |

The master also runs a DataNode and NodeManager, so all four VMs store data and run tasks. Main cluster settings: `dfs.replication=4` (every VM holds every block), 64 MB blocks, 4096 MB / 2 vcores of YARN memory per node, 1024 MB per task, 4 reducers per job. Four `e2-standard-2` VMs (8 vCPUs) is the free-trial limit; the cluster costs about US$0.33/hour while running.

## Test data

| Dataset | HDFS path | Size | Files | Map tasks | Used for |
|---|---|---|---|---|---|
| books | `input/books` | 11.2 MB | 18 | 18 | correctness on real text |
| 1gb | `input/1gb` | 1026.3 MB (8 × 128 MB) | 8 | 16 | speedup from adding VMs |
| 2gb | `input/2gb` | 2049.8 MB (8 × 256 MB) | 8 | 32 | how speedup changes with data size |
| 4gb | `input/4gb` | 4096.8 MB (8 × 512 MB) | 8 | 64 | how speedup changes with data size |
| 8gb | `input/8gb` | 8193.4 MB (8 × 1 GB) | 8 | 128 | how speedup changes with data size |

Only the books are prepared at first boot. `experiments.sh` generates 1/2/4/8 GB on the master one at a time, uploads it to HDFS and deletes it after its runs.

**books** is the "Project Gutenberg Selections" corpus from NLTK data (18 public-domain classics: Austen, Shakespeare, Melville, the King James Bible, …). gutenberg.org returned HTTP 503 during the project, so `startup.sh` downloads NLTK's copy from GitHub.

**Synthetic data** comes from [`generate_data.py`](wordcount/generate_data.py) (run on the master by `experiments.sh`). It uses a fixed seed (`435`) so the files are byte-identical everywhere; a vocabulary of 264 common English words plus 20,000 invented 2–4-syllable words; Zipf (1/rank) frequencies; and a pool of 50,000 sentences of 6–16 words sampled into each file. Because it is reproducible, `wordcount/data/` is in `.gitignore`.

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
./cluster.sh log         # wait for "CLUSTER READY" (the books are downloaded and uploaded automatically)
./cluster.sh experiment  # the full 90-run experiment in the background (~35 h), resumable
./cluster.sh progress    # check how far it has got
./cluster.sh results     # copy results-gcp.csv back to Cloud Shell
./cluster.sh destroy     # delete the VMs and disks when you're done
```

See [DEPLOY.md](DEPLOY.md) for the step-by-step run and GUIDE.md Appendix B for details. **Never commit `gcp/.keys/`** — it holds the cluster's private SSH key (already in `.gitignore`).

### Single node (laptop / WSL2)

```bash
bash install_hadoop.sh && source ~/.bashrc    # as the hadoop user, not with sudo
# copy config-single-node/*.xml into $HADOOP_HOME/etc/hadoop/, format HDFS, start daemons (GUIDE.md Stage 2)
cd wordcount && ./run_wordcount.sh input/books single-node-books 2
```

## Performance experiment

Only one thing changes at a time: the number of VMs running tasks (`set_workers.sh N` starts the YARN NodeManager on the first N VMs and stops the rest; HDFS stays on all four with replication 4, so data placement never changes). Everything else is fixed: same VMs, program, data, 64 MB blocks, 4 reducers.

- The experiment (`experiments.sh`): 5 datasets (books, 1 GB, 2 GB, 4 GB, 8 GB) × 6 configurations (Hadoop on 1, 2, 3, 4 VMs, Hadoop + combiner on 4 VMs, plain Python) × 3 successful runs = **90 runs**, unattended. Ours took 37.5 hours, including retrying 3 failed runs
- Datasets are processed one at a time; the 1/2/4/8 GB data is generated on the master (8 files each), uploaded to HDFS, run, then deleted to free the disk. Labels look like `3-vms-4gb`, `4-vms-combiner-8gb`, `plain-python-2gb`
- Within a dataset the runs go in three rounds, so a temporary cloud slowdown is spread across configurations
- **Speedup(N)** = T(1 VM) ÷ T(N VMs), **Efficiency(N)** = Speedup(N) ÷ N

```bash
python3 wordcount/analyze_results.py results-gcp.csv --out summary-gcp
# table + summary-gcp.csv; with matplotlib also summary-gcp.png (per dataset)
# and summary-gcp-scaling.png (job time and parallel efficiency against data size)
```

## Results (Google Cloud, mean ± stdev of 3 runs)

Run on 25–27 December 2026. Job time in seconds:

| Configuration | VMs | books | 1 GB | 2 GB | 4 GB | 8 GB |
|---|---|---|---|---|---|---|
| Plain Python, no Hadoop | 1 | 4.0 ± 0.1 | 314.6 ± 0.9 | 645.6 ± 7.8 | 1331.3 ± 5.6 | 2700.1 ± 24.7 |
| Hadoop | 1 | 183.6 ± 6.3 | 982.9 ± 12.9 | 1892.9 ± 15.6 | 3747.3 ± 10.5 | 7530.6 ± 31.2 |
| Hadoop | 2 | 105.7 ± 3.4 | 537.8 ± 36.8 | 1061.5 ± 6.4 | 2091.4 ± 187.7 | 4105.8 ± 305.0 |
| Hadoop | 3 | 84.9 ± 3.7 | 410.8 ± 15.6 | 715.5 ± 53.5 | 1377.8 ± 114.6 | 3767.7 ± 23.0 |
| Hadoop | 4 | 77.5 ± 8.9 | 337.3 ± 8.8 | 639.6 ± 44.3 | 1212.7 ± 136.0 | 2417.9 ± 125.6 |
| Hadoop + combiner | 4 | 77.0 ± 10.3 | 199.5 ± 3.8 | 368.2 ± 15.8 | 683.2 ± 37.4 | **1325.6 ± 23.9** |

Speedup and efficiency are relative to Hadoop on 1 VM. "vs Python" is plain-Python time ÷ Hadoop time, so above 1× means Hadoop was faster:

| Dataset | Speedup (2 / 3 / 4 VMs) | Efficiency (2 / 3 / 4 VMs) | 4 VMs vs Python | 4 VMs + combiner vs Python |
|---|---|---|---|---|
| books | 1.74× / 2.16× / 2.37× | 87% / 72% / 59% | 0.05× | 0.05× |
| 1 GB | 1.83× / 2.39× / 2.91× | 91% / 80% / 73% | 0.93× | 1.58× |
| 2 GB | 1.78× / 2.65× / 2.96× | 89% / 88% / 74% | 1.01× | 1.75× |
| 4 GB | 1.79× / 2.72× / 3.09× | 90% / 91% / 77% | 1.10× | 1.95× |
| 8 GB | 1.83× / 2.00× / 3.11× | 92% / 67% / 78% | 1.12× | **2.04×** |

![Job time against number of VMs, one panel per dataset](summary-gcp.png)

![Job time and parallel efficiency against data size](summary-gcp-scaling.png)

Raw runs: [`results-gcp.csv`](results-gcp.csv); summary: [`summary-gcp.csv`](summary-gcp.csv). The raw file has 93 rows: 90 successful runs plus 3 `FAILED` attempts (round 3 of 4 GB on 2, 3 and 4 VMs). Those three were run again after the 8 GB runs, and the averages use successful runs only. The laptop single-node books run (68.7 s, 2 reducers) is in [`results.csv`](results.csv).

**Correctness.** The books corpus has 2,182,044 words, 43,825 distinct; top ten: the (133,602), and (95,442), of (71,269), to (48,057), a (33,944), in (33,562), i (29,134), that (28,434), he (25,566), it (21,875). The sorted 4-VM Hadoop output and the plain pipeline's output are identical (`diff`).

### Key findings

- **Small inputs: overhead dominates.** On the 11.2 MB books, Hadoop was 46× slower than plain Python on 1 VM and still 19× slower on 4 VMs. The 18 small files need 18 map tasks, each with its own start-up cost.
- **On one machine, plain Python always wins.** From 1 GB up, Hadoop on 1 VM took 2.8–3.1× as long.
- **Adding VMs helps, less than linearly.** Four VMs gave 2.91× at 1 GB and 3.11× at 8 GB. Their efficiency rose with data size, from 59% (books) to 78% (8 GB), as fixed costs became a smaller share of the job.
- **Break-even without a combiner is about 2 GB on 4 VMs** (639.6 s against 645.6 s, a tie within the noise). At 8 GB, 4 VMs were 1.12× faster than plain Python.
- **The combiner matters most.** From 1 GB up it made the 4-VM job 1.7–1.8× faster, and 1.58–2.04× faster than plain Python. It made no difference on the books.
- **Exception: 3 VMs at 8 GB.** Efficiency fell from 91% (4 GB) to 67%. All three runs agree (3747–3793 s), so it isn't random noise, but the timings alone don't show the cause.
- **Variability.** The largest spreads were on 2 VMs at 4 GB (±188 s) and 8 GB (±305 s), and 4 VMs at 4 GB (±136 s), so small differences between those results shouldn't be over-read.

## References

- Apache Hadoop 3.4.3 documentation: Single Node Setup, Cluster Setup, Hadoop Streaming
- J. Dean and S. Ghemawat, "MapReduce: Simplified data processing on large clusters," CACM, 2008
- Michael G. Noll, *Writing an Hadoop MapReduce Program in Python*
- Google Cloud, "Use startup scripts on Linux VMs"
- NLTK Data, "Project Gutenberg Selections"
- See GUIDE.md § References for the full list.
