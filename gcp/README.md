# Hadoop on Google Cloud with one command

Run in **Google Cloud Shell**:

```bash
cd ~/hadoop-kit/gcp
gcloud config set project <YOUR_PROJECT_ID>
./deploy.sh              # 4 x e2-standard-2: master + worker1..3 (all 4 compute)
./cluster.sh log         # wait for "CLUSTER READY"
./cluster.sh ssh         # then: cd ~/wordcount && ./run_wordcount.sh input/1gb 4-vms 4
./cluster.sh stop        # stop paying for CPUs when you're done for the day
```

| File | Purpose |
|---|---|
| `deploy.sh` | Creates firewall rules, a cluster SSH key and the VMs (`DRY_RUN=1` to preview) |
| `startup.sh` | The VMs' startup script ("user data"): runs on every boot, installs and starts Hadoop |
| `cluster.sh` | `status`, `log`, `ssh`, `ui`, `results`, `stop`, `start`, `destroy` |

Full instructions: **Appendix B** of `../GUIDE.md`.

**Never commit `.keys/`**: it holds the cluster's private SSH key (already in `.gitignore`).
