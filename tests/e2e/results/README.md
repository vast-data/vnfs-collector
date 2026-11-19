# vnfs-collector load baselines

JSON baselines from `tests/e2e/test_load.py` (RSS/CPU + Prometheus scrape size).

This directory is under `tests/e2e/`, which is **not** collected by the default
suite (`pytest tests/`). Run load tests explicitly.

## Prerequisites

- root, `nfs-kernel-server` / `nfs-common`, `bcc`
- **`pahole`** (package **`dwarves`**) — required so mnt_id segmentation stays on::

  ```bash
  sudo apt-get install -y dwarves
  ```

## Capture a baseline (before fixes)

```bash
sudo VNFS_E2E=1 VNFS_LOAD_TAG=baseline \
  VNFS_LOAD_MOUNTS=1024 VNFS_LOAD_DURATION=90 \
  VNFS_LOAD_UNIQUE_COMMS=2800 \
  venv/bin/pytest tests/e2e/test_load.py -m load -v -s
```

Writes `{tag}_latest.json` only (e.g. `baseline_latest.json`), overwritten each run.

## Capture after a fix

```bash
sudo VNFS_E2E=1 VNFS_LOAD_TAG=after-fix \
  VNFS_LOAD_MOUNTS=1024 VNFS_LOAD_DURATION=90 \
  venv/bin/pytest tests/e2e/test_load.py -m load -v -s
```

Compare `resources.collector.peak_mb` / `cpu_avg_pct` / `scrape_summary.bytes_max`
between `baseline_latest.json` and `after-fix_latest.json`.

## Customer shape

Collector runs with **both** `-d file` and `-d prometheus`. A background
thread GETs `/metrics` every `VNFS_LOAD_SCRAPE_INTERVAL` seconds (default 15)
— that is the collector-side work of a real Prometheus scrape. We do **not**
start a Prometheus server; TSDB/config would not change collector RSS/CPU.

Each scrape records response bytes, render time, and collector RSS before/after
(`scrape_summary` + per-scrape rows in the JSON).

## Knobs

| Env | Default | Meaning |
|-----|---------|---------|
| `VNFS_LOAD_MOUNTS` | 1024 | NFS bind-mount count |
| `VNFS_LOAD_DURATION` | 90 | load seconds |
| `VNFS_LOAD_BURST` | 200 | short-lived readers / burst |
| `VNFS_LOAD_UNIQUE_COMMS` | 2800 | `iou-wrk-*` / `iou-sqp-*` COMM pool size |
| `VNFS_LOAD_INTERVAL` | 10 | collector `-i` |
| `VNFS_LOAD_SINK_BATCH` | 6 | `--sink-batch-size` (exporter updates every N collects) |
| `VNFS_LOAD_FLUSH_WAIT` | `batch*interval*3` | max seconds to wait for first non-empty `/metrics` |
| `VNFS_LOAD_MAP_SIZE` | 65536 | `--counts-map-size` |
| `VNFS_LOAD_VACUUM` | 600 | `--vaccum` |
| `VNFS_LOAD_SCRAPE_INTERVAL` | 15 | fake Prometheus scrape period |
| `VNFS_LOAD_TAG` | `baseline` | result filename stem |

**Note:** with `sink_batch_size=6`, Prometheus stays empty until 6 `collect_stats`
passes finish. Under load each pass can take tens of seconds, so the harness
waits after the NFS churn for a non-empty scrape (see `VNFS_LOAD_FLUSH_WAIT`).
