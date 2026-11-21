"""Multi-mount NFS load test with RSS/CPU baseline capture.

Requires root, nfs-kernel-server, bcc, pahole (dwarves), and::

  sudo VNFS_E2E=1 venv/bin/pytest tests/e2e/test_load.py -m load -v -s

Optional env knobs (defaults match a busy-node-ish profile)::

  VNFS_LOAD_MOUNTS=1024          # bind mounts of the NFS export
  VNFS_LOAD_DURATION=90          # seconds of NFS reader churn
  VNFS_LOAD_BURST=200            # short-lived readers per burst
  VNFS_LOAD_UNIQUE_COMMS=2800    # iou-wrk-/iou-sqp- style COMM pool (customer ~2.4k)
  VNFS_LOAD_INTERVAL=10          # collector -i
  VNFS_LOAD_SINK_BATCH=6         # --sink-batch-size (customer default in report)
  VNFS_LOAD_FLUSH_WAIT=270       # max seconds waiting for first non-empty /metrics
  VNFS_LOAD_MAP_SIZE=65536       # --counts-map-size
  VNFS_LOAD_VACUUM=600           # --vaccum
  VNFS_LOAD_SAMPLE_INTERVAL=2    # RSS/CPU sample period
  VNFS_LOAD_SCRAPE_INTERVAL=15   # fake Prometheus scrape period (GET /metrics)
  VNFS_LOAD_PROM_PORT=19000      # prometheus exporter port
  VNFS_LOAD_TAG=baseline         # results filename stem (baseline / after-fix)
  VNFS_LOAD_NORMALIZE_COMM=0     # --normalize-comm (opt-in)
  VNFS_LOAD_OMIT_ZERO_SAMPLES=1  # --omit-zero-samples (default on; set 0 for old zeros)
  VNFS_LOAD_EXPORT_METRICS=      # --export-metrics allowlist (comma-separated)

Requires ``pahole`` (package ``dwarves``) so mount-id segmentation stays enabled —
without it BPF silently falls back to sbdev-only and the CPU hot path is wrong.
"""

from __future__ import annotations

import json
import os
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

import pytest

from tests.e2e._resource_sampler import ProcessResourceSampler, rss_kb

RESULTS_DIR = Path(__file__).resolve().parent / "results"


def _env_int(name: str, default: int) -> int:
    raw = os.environ.get(name)
    if raw is None or raw == "":
        return default
    return int(raw)


def _env_float(name: str, default: float) -> float:
    raw = os.environ.get(name)
    if raw is None or raw == "":
        return default
    return float(raw)


def _env_bool(name: str, default: bool = False) -> bool:
    raw = os.environ.get(name)
    if raw is None or raw == "":
        return default
    return raw.strip().lower() in ("1", "true", "yes", "on")


def _log(msg: str) -> None:
    print(f"[vnfs-load] {msg}", flush=True)


def _collector_cmd(*extra):
    exe = shutil.which("vnfs-collector")
    if exe:
        return [exe, *extra]
    return [
        sys.executable,
        "-c",
        "from vnfs_collector.main import main; raise SystemExit(main())",
        *extra,
    ]


def _tee_pipe(pipe, log_path: Path, stop: threading.Event):
    with log_path.open("a") as log_f:
        while not stop.is_set():
            line = pipe.readline()
            if line == "":
                break
            sys.stdout.write(line)
            sys.stdout.flush()
            log_f.write(line)
            log_f.flush()


def _have_pahole() -> bool:
    for path in ("/usr/bin/pahole", "/usr/sbin/pahole", "/bin/pahole"):
        if os.path.isfile(path) and os.access(path, os.X_OK):
            return True
    return shutil.which("pahole") is not None


def _have_load_prereqs():
    if os.environ.get("VNFS_E2E") != "1":
        return False, "set VNFS_E2E=1 to enable privileged NFS load tests"
    if os.geteuid() != 0:
        return False, "must run as root (BPF kprobes + NFS mount/export)"
    for tool in ("exportfs", "mount.nfs", "systemctl"):
        if not shutil.which(tool):
            return False, f"missing {tool} (install nfs-kernel-server / nfs-common)"
    if not _have_pahole():
        return (
            False,
            "pahole required for mnt_id segmentation (install: sudo apt-get install -y dwarves)",
        )
    try:
        subprocess.run(
            [sys.executable, "-c", "import bcc"],
            check=True,
            capture_output=True,
            timeout=30,
        )
    except (subprocess.CalledProcessError, subprocess.TimeoutExpired) as e:
        return False, f"bcc not importable: {e}"
    return True, ""


def _free_port(preferred: int) -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        try:
            s.bind(("127.0.0.1", preferred))
            return preferred
        except OSError:
            s.bind(("127.0.0.1", 0))
            return s.getsockname()[1]


def _count_nfs_mounts() -> int:
    n = 0
    try:
        with open("/proc/self/mountinfo") as f:
            for line in f:
                # mountinfo: ... - fstype ...
                parts = line.split()
                try:
                    dash = parts.index("-")
                except ValueError:
                    continue
                if dash + 1 < len(parts) and "nfs" in parts[dash + 1]:
                    n += 1
    except OSError:
        return 0
    return n


def _scrape_metrics(port: int, collector_pid: int | None = None, timeout: float = 30.0) -> dict:
    """One GET /metrics — same collector-side work as a Prometheus scrape."""
    url = f"http://127.0.0.1:{port}/metrics"
    rss_before = rss_kb(collector_pid) if collector_pid else None
    t0 = time.perf_counter()
    try:
        with urllib.request.urlopen(url, timeout=timeout) as resp:
            body = resp.read()
        elapsed_ms = (time.perf_counter() - t0) * 1000.0
        rss_after = rss_kb(collector_pid) if collector_pid else None
        text = body.decode("utf-8", "replace")
        # Approximate label-group count: unique COMM label values in vnfs_ lines.
        comms = set()
        sample_lines = 0
        for line in text.splitlines():
            if not line.startswith("vnfs_") or line.startswith("#"):
                continue
            sample_lines += 1
            if 'COMM="' in line:
                start = line.index('COMM="') + 6
                end = line.index('"', start)
                comms.add(line[start:end])
        delta_kb = None
        if rss_before is not None and rss_after is not None:
            delta_kb = rss_after - rss_before
        return {
            "ok": True,
            "bytes": len(body),
            "elapsed_ms": elapsed_ms,
            "vnfs_sample_lines": sample_lines,
            "distinct_comm": len(comms),
            "rss_before_kb": rss_before,
            "rss_after_kb": rss_after,
            "rss_delta_kb": delta_kb,
        }
    except (urllib.error.URLError, TimeoutError, OSError) as e:
        return {
            "ok": False,
            "error": str(e),
            "bytes": 0,
            "elapsed_ms": (time.perf_counter() - t0) * 1000.0,
            "rss_before_kb": rss_before,
            "rss_after_kb": rss_kb(collector_pid) if collector_pid else None,
            "rss_delta_kb": None,
        }


class _PrometheusScrapeLoop:
    """Background GET /metrics loop — stands in for a customer Prometheus scrape."""

    def __init__(self, port: int, collector_pid: int, interval_sec: float):
        self.port = port
        self.collector_pid = collector_pid
        self.interval_sec = interval_sec
        self.scrapes: list[dict] = []
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self._lock = threading.Lock()
        self._t0 = 0.0

    def start(self) -> None:
        self._t0 = time.monotonic()
        self._stop.clear()
        self._thread = threading.Thread(
            target=self._run, daemon=True, name="vnfs-prom-scrape-loop"
        )
        self._thread.start()

    def stop(self) -> list[dict]:
        self._stop.set()
        if self._thread:
            self._thread.join(timeout=self.interval_sec + 35)
            self._thread = None
        with self._lock:
            return list(self.scrapes)

    def max_bytes(self) -> int:
        with self._lock:
            return max((s.get("bytes") or 0) for s in self.scrapes) if self.scrapes else 0

    def _run(self) -> None:
        # First scrape immediately (like Prometheus after target discovery).
        self._one("loop")
        while not self._stop.wait(self.interval_sec):
            self._one("loop")

    def _one(self, phase: str) -> None:
        row = {
            "phase": phase,
            "elapsed_s": time.monotonic() - self._t0,
            **_scrape_metrics(self.port, collector_pid=self.collector_pid),
        }
        with self._lock:
            self.scrapes.append(row)
        if row.get("ok"):
            delta = row.get("rss_delta_kb")
            delta_s = (
                f" rss_Δ={delta/1024:+.1f}M" if isinstance(delta, int) else ""
            )
            _log(
                f"scrape t={row['elapsed_s']:.0f}s bytes={row['bytes']} "
                f"ms={row['elapsed_ms']:.0f} lines={row.get('vnfs_sample_lines')} "
                f"comms={row.get('distinct_comm')}{delta_s}"
            )
        else:
            _log(f"scrape t={row['elapsed_s']:.0f}s FAILED: {row.get('error')}")


def _scrape_summary(scrapes: list[dict]) -> dict:
    ok = [s for s in scrapes if s.get("ok")]
    if not ok:
        return {"n": 0, "n_ok": 0}
    bytes_ = [s["bytes"] for s in ok]
    ms = [s["elapsed_ms"] for s in ok]
    deltas = [s["rss_delta_kb"] for s in ok if isinstance(s.get("rss_delta_kb"), int)]
    return {
        "n": len(scrapes),
        "n_ok": len(ok),
        "bytes_min": min(bytes_),
        "bytes_max": max(bytes_),
        "bytes_last": ok[-1]["bytes"],
        "elapsed_ms_max": max(ms),
        "rss_delta_kb_max": max(deltas) if deltas else None,
        "vnfs_sample_lines_max": max(
            (s.get("vnfs_sample_lines") or 0) for s in ok
        ),
        "distinct_comm_max": max((s.get("distinct_comm") or 0) for s in ok),
    }


@pytest.fixture(scope="module")
def multi_mount_nfs():
    """One loopback NFS export + N bind mounts (unique mnt_ids, nfs fstype)."""
    ok, reason = _have_load_prereqs()
    if not ok:
        pytest.skip(reason)

    n_mounts = _env_int("VNFS_LOAD_MOUNTS", 1024)
    if n_mounts < 1:
        pytest.skip("VNFS_LOAD_MOUNTS must be >= 1")

    tmp = Path(tempfile.mkdtemp(prefix="vnfs-load-"))
    export_dir = tmp / "export"
    primary = tmp / "mnt-primary"
    binds_root = tmp / "binds"
    export_dir.mkdir()
    primary.mkdir()
    binds_root.mkdir()
    (export_dir / "payload").write_bytes(b"x" * 4096)

    bind_dirs: list[Path] = []

    _log("starting nfs-server")
    subprocess.run(
        ["systemctl", "start", "nfs-server"],
        check=False,
        capture_output=True,
        timeout=60,
    )
    _log(f"exporting {export_dir}")
    subprocess.run(
        [
            "exportfs",
            "-o",
            "rw,sync,no_root_squash,insecure,fsid=21602",
            f"127.0.0.1:{export_dir}",
        ],
        check=True,
        capture_output=True,
        text=True,
        timeout=30,
    )
    try:
        _log(f"primary NFS mount -> {primary}")
        subprocess.run(
            [
                "mount",
                "-t",
                "nfs",
                "-o",
                "vers=4.2,addr=127.0.0.1",
                f"127.0.0.1:{export_dir}",
                str(primary),
            ],
            check=True,
            capture_output=True,
            text=True,
            timeout=60,
        )
    except subprocess.CalledProcessError as e:
        subprocess.run(
            ["exportfs", "-u", f"127.0.0.1:{export_dir}"],
            check=False,
            capture_output=True,
        )
        shutil.rmtree(tmp, ignore_errors=True)
        pytest.skip(f"NFS mount failed: {e.stderr or e.stdout or e}")

    _log(f"creating {n_mounts} bind mounts of NFS primary")
    t0 = time.perf_counter()
    try:
        for i in range(n_mounts):
            d = binds_root / f"{i:05d}"
            d.mkdir()
            subprocess.run(
                ["mount", "--bind", str(primary), str(d)],
                check=True,
                capture_output=True,
                text=True,
                timeout=30,
            )
            bind_dirs.append(d)
            if (i + 1) % 256 == 0 or i + 1 == n_mounts:
                _log(f"  bind mounts: {i + 1}/{n_mounts}")
    except subprocess.CalledProcessError as e:
        _log(f"bind mount failed after {len(bind_dirs)}: {e.stderr or e}")
        for d in reversed(bind_dirs):
            subprocess.run(["umount", "-l", str(d)], check=False, capture_output=True)
        subprocess.run(["umount", "-f", str(primary)], check=False, capture_output=True)
        subprocess.run(
            ["exportfs", "-u", f"127.0.0.1:{export_dir}"],
            check=False,
            capture_output=True,
        )
        shutil.rmtree(tmp, ignore_errors=True)
        pytest.fail(f"bind mount failed: {e.stderr or e.stdout or e}")

    setup_s = time.perf_counter() - t0
    nfs_in_mountinfo = _count_nfs_mounts()
    _log(
        f"multi-mount ready: binds={len(bind_dirs)} "
        f"setup={setup_s:.1f}s nfs_in_mountinfo≈{nfs_in_mountinfo}"
    )
    yield {
        "export": export_dir,
        "primary": primary,
        "binds": bind_dirs,
        "tmp": tmp,
        "n_mounts": len(bind_dirs),
        "setup_s": setup_s,
        "nfs_in_mountinfo": nfs_in_mountinfo,
    }

    _log("cleaning up bind + NFS mounts")
    for d in reversed(bind_dirs):
        subprocess.run(["umount", "-l", str(d)], check=False, capture_output=True)
    subprocess.run(["umount", "-f", str(primary)], check=False, capture_output=True)
    subprocess.run(
        ["exportfs", "-u", f"127.0.0.1:{export_dir}"],
        check=False,
        capture_output=True,
    )
    shutil.rmtree(tmp, ignore_errors=True)


# prctl before open so bpf_get_current_comm sees iou-wrk-* (TASK_COMM_LEN=16).
_READER_SCRIPT = (
    "import ctypes,os,sys\n"
    "PR_SET_NAME=15\n"
    "ctypes.CDLL(None).prctl(PR_SET_NAME, sys.argv[1].encode()[:15], 0, 0, 0)\n"
    "p=sys.argv[2]\n"
    "fd=os.open(p, os.O_RDONLY)\n"
    "os.read(fd, 4096)\n"
    "os.close(fd)\n"
)

# Stable COMMs mixed in (~customer: most are iou-wrk-*, a few real tools).
_STABLE_COMMS = (
    "bash",
    "git",
    "gcc",
    "ld",
    "pytest",
    "python3",
    "make",
    "cc1",
)


def _worker_comm(seq: int, unique_comms: int) -> str:
    """Customer-like COMM: mostly iou-wrk-<n>, some iou-sqp-<n>, few stable names."""
    slot = seq % max(1, unique_comms)
    # ~4% stable, ~4% iou-sqp, rest iou-wrk (matches ~94% iou-wrk share in the report).
    r = slot % 25
    if r == 0:
        return _STABLE_COMMS[slot % len(_STABLE_COMMS)]
    if r == 1:
        return f"iou-sqp-{slot}"[:15]
    return f"iou-wrk-{slot}"[:15]


def _burst_nfs_readers(
    mount_dirs: list[Path],
    n: int,
    *,
    unique_comms: int,
    seq_start: int,
    child_env: dict | None = None,
) -> int:
    """Spawn n short-lived NFS readers with diverse COMMs across mount points.

    Returns the next seq index so COMM names stay stable across bursts (pool reuse)
    while PIDs stay unique (MountsMap / PidEnvMap pressure).
    """
    if not mount_dirs:
        return seq_start
    procs = []
    seq = seq_start
    for i in range(n):
        comm = _worker_comm(seq, unique_comms)
        target = mount_dirs[i % len(mount_dirs)] / "payload"
        procs.append(
            subprocess.Popen(
                [sys.executable, "-c", _READER_SCRIPT, comm, str(target)],
                env=child_env,
            )
        )
        seq += 1
    for p in procs:
        try:
            p.wait(timeout=60)
        except subprocess.TimeoutExpired:
            p.kill()
            p.wait(timeout=10)
    return seq


@pytest.mark.e2e
@pytest.mark.load
def test_collector_load_baseline_rss_cpu(multi_mount_nfs, tmp_path):
    """Drive a full counts map + large mountinfo; record RSS/CPU + scrape size."""
    n_mounts = multi_mount_nfs["n_mounts"]
    duration = _env_float("VNFS_LOAD_DURATION", 90.0)
    burst = _env_int("VNFS_LOAD_BURST", 200)
    unique_comms = _env_int("VNFS_LOAD_UNIQUE_COMMS", 2800)
    interval = _env_int("VNFS_LOAD_INTERVAL", 10)
    sink_batch = _env_int("VNFS_LOAD_SINK_BATCH", 6)
    map_size = _env_int("VNFS_LOAD_MAP_SIZE", 65536)
    vacuum = _env_int("VNFS_LOAD_VACUUM", 600)
    sample_interval = _env_float("VNFS_LOAD_SAMPLE_INTERVAL", 2.0)
    scrape_interval = _env_float("VNFS_LOAD_SCRAPE_INTERVAL", 15.0)
    prom_port = _free_port(_env_int("VNFS_LOAD_PROM_PORT", 19000))
    tag = os.environ.get("VNFS_LOAD_TAG", "baseline").strip() or "baseline"
    normalize_comm = _env_bool("VNFS_LOAD_NORMALIZE_COMM", False)
    omit_zero = _env_bool("VNFS_LOAD_OMIT_ZERO_SAMPLES", True)
    export_metrics = os.environ.get("VNFS_LOAD_EXPORT_METRICS", "").strip()

    samples_path = tmp_path / "samples.jsonl"
    log_path = tmp_path / "collector.log"
    log_path.write_text("")

    mounts = multi_mount_nfs["binds"]
    # Same dual-sink shape as the customer report: file + prometheus,
    # interval 10, sink_batch 6, squash-pid, two env tags, mnt_id on.
    # Export flags via VNFS_LOAD_* (omit-zero defaults on; normalize/export opt-in).
    cmd = _collector_cmd(
        "-d",
        "file",
        "--samples-path",
        str(samples_path),
        "-d",
        "prometheus",
        "--prom-exporter-host",
        "127.0.0.1",
        "--prom-exporter-port",
        str(prom_port),
        "-i",
        str(interval),
        "--sink-batch-size",
        str(sink_batch),
        "--counts-map-size",
        str(map_size),
        "--vaccum",
        str(vacuum),
        "--squash-pid",
        "true",
        "--mnt-id-segmentation",
        "true",
        "--normalize-comm",
        "true" if normalize_comm else "false",
        "--omit-zero-samples",
        "true" if omit_zero else "false",
        "-e",
        "VNFS_LOAD_TAG,CI_JOB",
    )
    if export_metrics:
        cmd.extend(["--export-metrics", export_metrics])
    env = {
        **os.environ,
        "PYTHONUNBUFFERED": "1",
        "VNFS_LOAD_TAG": tag,
        "CI_JOB": "load-e2e",
    }
    # Readers carry the same env tags CI jobs would — feeds PidEnvMap + TAGS labels.
    reader_env = {
        **os.environ,
        "VNFS_LOAD_TAG": tag,
        "CI_JOB": f"job-{tag}",
    }
    _log(f"starting collector: {' '.join(cmd)}")
    proc = subprocess.Popen(
        cmd,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        env=env,
        bufsize=1,
    )
    stop_tee = threading.Event()
    tee = threading.Thread(
        target=_tee_pipe,
        args=(proc.stdout, log_path, stop_tee),
        daemon=True,
    )
    tee.start()

    scrapes: list[dict] = []
    scrape_stats: dict = {}
    summary: dict = {}
    sampler = None
    scrape_loop: _PrometheusScrapeLoop | None = None
    load_bursts = 0
    load_readers = 0
    t_load0 = None
    t_load1 = None

    try:
        _log("waiting for BPF compile/attach...")
        deadline = time.time() + 180
        while time.time() < deadline:
            if proc.poll() is not None:
                stop_tee.set()
                tee.join(timeout=5)
                pytest.fail(
                    f"collector exited early rc={proc.returncode}: {log_path.read_text()}"
                )
            text = log_path.read_text()
            if "Mount-id segmentation requested but disabled" in text:
                stop_tee.set()
                tee.join(timeout=5)
                if proc.poll() is None:
                    proc.send_signal(signal.SIGINT)
                    proc.wait(timeout=30)
                pytest.fail(
                    "mnt_id segmentation disabled at runtime (need pahole/dwarves). "
                    "Install: sudo apt-get install -y dwarves\n"
                    f"{text[-2000:]}"
                )
            if "StatsCollector has been attached" in text:
                _log("collector attached (mnt_id segmentation active)")
                break
            time.sleep(0.5)
        else:
            stop_tee.set()
            tee.join(timeout=5)
            pytest.fail(f"timeout waiting for BPF attach:\n{log_path.read_text()}")

        # Let first idle sample settle so baseline RSS is meaningful.
        time.sleep(min(5.0, float(interval)))

        sampler = ProcessResourceSampler(
            targets={"collector": proc.pid},
            interval_sec=sample_interval,
            line_writer=_log,
        )
        sampler.start()
        sampler.start_live_reporting(interval_sec=max(5.0, sample_interval * 2))

        # Fake customer Prometheus: periodic GET /metrics while load runs.
        scrape_loop = _PrometheusScrapeLoop(
            port=prom_port,
            collector_pid=proc.pid,
            interval_sec=scrape_interval,
        )
        scrape_loop.start()
        _log(
            f"prometheus scrape loop every {scrape_interval:g}s -> "
            f"http://127.0.0.1:{prom_port}/metrics"
        )

        _log(
            f"load: duration={duration}s burst={burst} mounts={n_mounts} "
            f"unique_comms={unique_comms} map_size={map_size} "
            f"interval={interval} sink_batch={sink_batch} "
            f"drivers=file+prometheus"
        )
        comm_seq = 0
        t_load0 = time.monotonic()
        while time.monotonic() - t_load0 < duration:
            if proc.poll() is not None:
                pytest.fail(
                    f"collector died under load rc={proc.returncode}: "
                    f"{log_path.read_text()[-4000:]}"
                )
            comm_seq = _burst_nfs_readers(
                mounts,
                burst,
                unique_comms=unique_comms,
                seq_start=comm_seq,
                child_env=reader_env,
            )
            load_bursts += 1
            load_readers += burst
            # Keep the counts map under pressure between collector drains.
            time.sleep(0.05)
        t_load1 = time.monotonic()

        # sink_batch_size=N means prometheus/file only update every N collect_stats
        # cycles. Under this load each cycle can take tens of seconds, so a short
        # post-wait leaves /metrics empty for the whole run. Wait until the scrape
        # loop sees a non-empty body (or timeout).
        flush_wait = _env_float(
            "VNFS_LOAD_FLUSH_WAIT",
            float(sink_batch * max(interval, 15) * 3),
        )
        _log(
            f"waiting up to {flush_wait:g}s for first prometheus sink flush "
            f"(sink_batch={sink_batch}; collect_stats is slow under load)"
        )
        flush_deadline = time.monotonic() + flush_wait
        while time.monotonic() < flush_deadline:
            if scrape_loop is not None and scrape_loop.max_bytes() > 0:
                _log(
                    f"prometheus has metrics "
                    f"(bytes_max={scrape_loop.max_bytes()})"
                )
                # One more scrape interval so a hot scrape is sampled post-flush.
                time.sleep(scrape_interval)
                break
            if proc.poll() is not None:
                break
            time.sleep(2.0)
        else:
            _log(
                "WARNING: prometheus /metrics still empty after flush wait — "
                "sink batch may not have flushed yet"
            )
    finally:
        if scrape_loop is not None:
            scrapes = scrape_loop.stop()
            scrape_stats = _scrape_summary(scrapes)
            _log(
                f"scrape summary: n={scrape_stats.get('n')} "
                f"bytes_max={scrape_stats.get('bytes_max')} "
                f"ms_max={scrape_stats.get('elapsed_ms_max')} "
                f"rss_Δ_max_kb={scrape_stats.get('rss_delta_kb_max')} "
                f"lines_max={scrape_stats.get('vnfs_sample_lines_max')} "
                f"comms_max={scrape_stats.get('distinct_comm_max')}"
            )
        if sampler is not None:
            sampler.stop()
            summary = sampler.report(
                title=(
                    f"vnfs-collector load  mounts={n_mounts} "
                    f"duration={duration:g}s map={map_size}"
                )
            )
        if proc.poll() is None:
            _log("stopping collector (SIGINT)")
            proc.send_signal(signal.SIGINT)
            try:
                proc.wait(timeout=60)
            except subprocess.TimeoutExpired:
                _log("collector did not exit; killing")
                proc.kill()
                proc.wait(timeout=10)
        stop_tee.set()
        if proc.stdout:
            try:
                proc.stdout.close()
            except Exception:
                pass
        tee.join(timeout=5)

    err = log_path.read_text()
    assert proc.returncode in (0, -signal.SIGINT, 130), (
        f"collector failed rc={proc.returncode}\n{err[-4000:]}"
    )
    assert sampler is not None and summary.get("collector", {}).get("n", 0) >= 2, (
        "expected RSS/CPU samples for collector"
    )

    file_rows = 0
    if samples_path.exists():
        with samples_path.open() as f:
            for line in f:
                if line.strip():
                    file_rows += 1

    drop_warnings = err.count("counts map full: dropped")
    payload = {
        "tag": tag,
        "captured_at": datetime.now(timezone.utc).isoformat(),
        "config": {
            "n_mounts": n_mounts,
            "nfs_in_mountinfo": multi_mount_nfs["nfs_in_mountinfo"],
            "mount_setup_s": multi_mount_nfs["setup_s"],
            "duration_s": duration,
            "burst": burst,
            "unique_comms": unique_comms,
            "interval": interval,
            "sink_batch_size": sink_batch,
            "counts_map_size": map_size,
            "vaccum": vacuum,
            "squash_pid": True,
            "mnt_id_segmentation": True,
            "sample_interval_s": sample_interval,
            "scrape_interval_s": scrape_interval,
            "prom_port": prom_port,
            "drivers": ["file", "prometheus"],
            "env_tags": ["VNFS_LOAD_TAG", "CI_JOB"],
            "normalize_comm": normalize_comm,
            "omit_zero_samples": omit_zero,
            "export_metrics": export_metrics or None,
        },
        "load": {
            "bursts": load_bursts,
            "readers": load_readers,
            "wall_s": None if t_load0 is None or t_load1 is None else (t_load1 - t_load0),
        },
        "collector": {
            "pid": proc.pid,
            "returncode": proc.returncode,
            "file_sample_rows": file_rows,
            "drop_warning_count": drop_warnings,
        },
        "resources": summary,
        "scrape_summary": scrape_stats,
        "scrapes": scrapes,
        "samples": [
            {
                "elapsed_s": s.ts - sampler._t0,
                "name": s.name,
                "rss_kb": s.rss_kb,
                "threads": s.threads,
                "cpu_pct": s.cpu_pct,
            }
            for s in sampler.all_samples()
        ],
    }

    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    out_latest = RESULTS_DIR / f"{tag}_latest.json"
    out_latest.write_text(json.dumps(payload, indent=2))
    _log(f"wrote results: {out_latest}")

    coll = summary["collector"]
    _log(
        f"RESULT tag={tag} peak_rss={coll.get('peak_mb', 0):.1f}MB "
        f"end_rss={coll.get('end_mb', 0):.1f}MB "
        f"cpu_avg={coll.get('cpu_avg_pct')} "
        f"cpu_peak={coll.get('cpu_peak_pct')} "
        f"file_rows={file_rows} drops={drop_warnings} "
        f"scrape_bytes_max={scrape_stats.get('bytes_max')} "
        f"scrape_rss_Δ_max_kb={scrape_stats.get('rss_delta_kb_max')}"
    )

    # Baseline stage: record only — no resource budget asserts yet.
    assert out_latest.exists()
    assert coll.get("peak_mb", 0) > 0
    assert scrape_stats.get("bytes_max", 0) > 0, (
        "prometheus /metrics stayed empty for the whole run. "
        "With sink_batch_size>1 the exporter only updates every N collect cycles; "
        "increase VNFS_LOAD_DURATION / VNFS_LOAD_FLUSH_WAIT, or set "
        "VNFS_LOAD_SINK_BATCH=1 for a quicker smoke. "
        f"scrape_summary={scrape_stats}"
    )
