# Hadoop on Google Cloud with one command

Run in **Google Cloud Shell**:

```bash
cd ~/hadoop-kit/gcp
gcloud config set project <YOUR_PROJECT_ID>
./deploy.sh              # 4 x e2-standard-2 (70 GB disk each): master + worker1..3 (all 4 compute)
./cluster.sh log         # wait for "CLUSTER READY"
./cluster.sh experiment  # full experiment (books, 1/2/4/8 GB) in the background, ~35 h
./cluster.sh progress    # running? last log lines, runs done, free disk
./cluster.sh results     # copy results.csv here as results-gcp.csv
./cluster.sh destroy     # delete the VMs and disks when you're done
```

| File | Purpose |
|---|---|
| `deploy.sh` | Creates firewall rules, a cluster SSH key and the VMs (`DRY_RUN=1` to preview, `DISK_GB=100` for bigger disks) |
| `startup.sh` | The VMs' startup script ("user data"): runs on every boot, installs and starts Hadoop, installs the word-count and experiment scripts |
| `cluster.sh` | `status`, `log`, `ssh`, `experiment`, `progress`, `ui`, `results`, `stop`, `start`, `destroy` |

Full instructions: **[`../DEPLOY.md`](../DEPLOY.md)** (step by step, timeline, troubleshooting) and **Appendix A** of `../GUIDE.md`.

**Never commit `.keys/`**: it holds the cluster's private SSH key (already in `.gitignore`).
