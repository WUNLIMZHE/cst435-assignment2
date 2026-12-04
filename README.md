# CST435 Assignment 2: Python MapReduce Word Count on Hadoop

A word-count program written in Python and run on Hadoop through **Hadoop Streaming**. We run it in three settings and compare the times:

1. **Plain Python**: `mapper | sort | reducer` on one machine, with no Hadoop
2. **Single-node Hadoop cluster**: one computer
3. **Multi-node Hadoop cluster**: one master and 1 to 3 workers (separate machines or Docker containers)

**Stack:** Ubuntu 22.04/24.04 (or WSL2), Hadoop 3.4.3, Java 11, Python 3.

> The full step-by-step instructions are in **[GUIDE.md](GUIDE.md)**: Windows/WSL2 setup, installing Hadoop, configuring the cluster, troubleshooting, and a command cheat sheet. This README is the short overview.

---

## Repository layout

```
.
├── GUIDE.md                  # full setup and experiment guide (start here)
├── install_hadoop.sh         # installs Java 11 + Hadoop on one Ubuntu machine
├── wordcount/
│   ├── mapper.py             # map:    text -> "word<TAB>1"
│   ├── reducer.py            # reduce: sorted "word<TAB>1" -> "word<TAB>total" (also used as combiner)
│   ├── generate_data.py      # makes reproducible large text inputs (MBs to GBs)
│   ├── local_baseline.sh     # runs the no-Hadoop baseline and logs the time
│   ├── run_wordcount.sh      # runs the streaming job on Hadoop and logs the time to results.csv
│   └── set_workers.sh        # (multi-node) choose how many workers run tasks
├── config-single-node/       # Hadoop *-site.xml for a single-node cluster
├── config-multi-node/        # Hadoop *-site.xml, workers, hosts.example for the multi-node cluster
├── docker/                   # Dockerfile + docker-compose.yml: 1 master + 3 workers in containers
└── results.csv               # recorded timing results
```

## How the algorithm works

- **`mapper.py`** reads lines from stdin, lowercases them, extracts the words, and prints `word\t1` for each one.
- **Shuffle and sort.** Hadoop sorts the mapper output by key, so all lines for the same word go to the same reducer, one after another.
- **`reducer.py`** keeps a running total while the word stays the same, and prints `word\ttotal` when the word changes.
- **Combiner.** Addition is associative and commutative, so `reducer.py` can also run as a combiner on each mapper's output. This shrinks the data sent over the network during the shuffle.

## Test data

We use two kinds of input: real books to check that the output is correct, and generated text in larger sizes to measure performance.

| Dataset | Local folder | HDFS path | Size | Files | Used for |
|---|---|---|---|---|---|
| Gutenberg books | `wordcount/data/books` | `input/books` | a few MB | 3 | checking correctness on real text |
| Generated (small) | `wordcount/data/50mb` | `input/50mb` | 50 MB | 2 | timing: shows Hadoop's fixed job overhead |
| Generated (large) | `wordcount/data/1gb` | `input/1gb` | 1 GB | 8 | timing: shows the speedup from adding workers |

**Gutenberg books.** These are the same three public-domain books used in Michael Noll's tutorial, downloaded from Project Gutenberg:

- [#20417](https://www.gutenberg.org/ebooks/20417): *The Outline of Science, Vol. 1*, J. Arthur Thomson
- [#5000](https://www.gutenberg.org/ebooks/5000): *The Notebooks of Leonardo da Vinci*
- [#4300](https://www.gutenberg.org/ebooks/4300): *Ulysses*, James Joyce

**Generated data.** Real books are only a few MB each, far too small to show Hadoop's speedup, so [`generate_data.py`](wordcount/generate_data.py) writes English-like text in any size. It is a one-time preparation step that runs locally with plain Python. It is **not** part of the Hadoop job: the files it writes are uploaded with `hdfs dfs -put`, and Hadoop only runs `mapper.py` and `reducer.py` on them. How the text is generated:

- The vocabulary has about 20,200 words: around 200 common English words plus 20,000 made-up words built from syllables.
- Word frequencies follow a Zipf-like distribution (weight 1/rank), so a few words are very common and most are rare, as in real text. This gives the combiner many repeated `word 1` pairs to add up.
- The text is sentences of 6 to 16 words, split evenly across `part-000.txt`, `part-001.txt`, and so on.
- The default seed `435` makes the output **deterministic**: every group member and every run uses exactly the same input. That is why `wordcount/data/` is in `.gitignore` instead of being committed.

With HDFS's 64 MB block size, the 1 GB dataset splits into about 16 map tasks, enough to keep 3 workers busy.

## Quick start

### 1. Test locally (no Hadoop needed)

```bash
cd wordcount
echo "the cat sat on the mat the end" | python3 mapper.py | LC_ALL=C sort | python3 reducer.py

# Generate the benchmark inputs (the same seed always gives the same files)
python3 generate_data.py --size-mb 50   --files 2 --out data/50mb
python3 generate_data.py --size-mb 1024 --files 8 --out data/1gb
```

### 2. Install Hadoop (on every machine)

```bash
bash install_hadoop.sh        # run as the hadoop user, NOT with sudo in front
source ~/.bashrc
```

Then copy `config-single-node/` or `config-multi-node/` into `$HADOOP_HOME/etc/hadoop/`, format HDFS, and start the daemons. See GUIDE.md Stages 2 and 3 for the details.

### 3. Load data and run the job

```bash
hdfs dfs -mkdir -p input
hdfs dfs -put wordcount/data/1gb input/1gb

cd wordcount
./run_wordcount.sh input/1gb single-node 3            # <hdfs-input> <label> [reducers]
COMBINER=1 ./run_wordcount.sh input/1gb 3-workers-combiner 3
```

### Alternative: Docker cluster

```bash
cd docker
docker compose up -d --build                # master + worker1..3 (needs about 11 GB RAM)
docker compose exec master bash             # wordcount/ is mounted at ~/wordcount
```

Web UIs: NameNode at http://localhost:9870, YARN at http://localhost:8088, Job History at http://localhost:19888.

## Performance experiment

The program and the data stay the same in every run. Only the number of nodes doing the work changes, and the number of reducers stays at 3.

| Run | Setup | Command |
|---|---|---|
| A | Plain Python, no Hadoop | `./local_baseline.sh data/1gb plain-python` |
| B | Single-node Hadoop | `./run_wordcount.sh input/1gb single-node 3` |
| C | Multi-node, 1 worker | `./set_workers.sh 1 && ./run_wordcount.sh input/1gb 1-worker 3` |
| D | Multi-node, 2 workers | `./set_workers.sh 2 && ./run_wordcount.sh input/1gb 2-workers 3` |
| E | Multi-node, 3 workers | `./set_workers.sh 3 && ./run_wordcount.sh input/1gb 3-workers 3` |
| Bonus | E with a combiner | `COMBINER=1 ./run_wordcount.sh input/1gb 3-workers-combiner 3` |

Run each one 3 times on both the `50mb` and `1gb` datasets and use the average.

- **Speedup(N)** = T(1 worker) ÷ T(N workers)
- **Efficiency(N)** = Speedup(N) ÷ N

Every run adds a row to `wordcount/results.csv`:

```
timestamp,label,active_nodes,input,input_mb,reducers,combiner,seconds,status
```

**What to expect.** On small inputs Hadoop is slower than plain Python, because each job has a fixed startup cost of roughly 15 to 40 seconds. On 1 GB and larger, adding workers cuts the run time. The speedup is less than linear because of job overhead, network traffic in the shuffle, and slow nodes holding up the rest ("stragglers"). The combiner helps a lot, because word count produces many repeated `word 1` pairs that can be added up before the shuffle. GUIDE.md §4.4 explains these effects in more detail.

## Results

Recorded runs are in [`results.csv`](results.csv).

| Label | Active nodes | Input | Reducers | Combiner | Time (s) |
|---|---|---|---|---|---|
| single-node-books | 1 | `input/books` (3 Gutenberg books) | 2 | no | 68.7 |

*(Add the remaining runs as you finish the experiments.)*

## References

- Apache Hadoop 3.4.3 documentation: Hadoop Streaming, Single Node Setup, Cluster Setup
- Michael G. Noll, *Writing an Hadoop MapReduce Program in Python*
- See GUIDE.md § References for the full list.
