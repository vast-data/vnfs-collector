#!/usr/bin/env python3
# @lint-avoid-python-3-compatibility-imports
#
# SPDX-License-Identifier: Apache-2.0
# Copyright (c) 2025 Vast Data Ltd.
#
# nfsops:  Track NFS operations by process.
#          For Linux, uses BCC, eBPF.
#
# uses in-kernel eBPF maps to store per process summaries for efficiency.

import os
import re
import sys
import argparse
import time

import numpy
import socket
from itertools import compress
from typing import Optional
from threading import Thread
from datetime import datetime
from pathlib import Path
from bcc import BPF
import pandas as pd

from vnfs_collector.logger import get_logger, COLORS

logger = get_logger("nfsops", COLORS.magenta)

class hashabledict(dict):
    def __hash__(self):
        return hash(tuple(sorted(self.items())))

    def __eq__(self, other):
        if isinstance(other, hashabledict):
            return dict(self) == dict(other)
        return NotImplemented

    def __lt__(self, other):
        if isinstance(other, hashabledict):
            return sorted(self.items()) < sorted(other.items())
        return NotImplemented

    def __repr__(self):
        return f"{self.__class__.__name__}({dict(self)})"


STATKEYS = {
        "OPEN_COUNT":       "Number of NFS OPEN calls",
        "OPEN_ERRORS":      "Number of NFS OPEN errors",
        "OPEN_DURATION":    "Total NFS OPEN duration (in seconds)",
        "CLOSE_COUNT":      "Number of NFS CLOSE calls",
        "CLOSE_ERRORS":     "Number of NFS CLOSE errors",
        "CLOSE_DURATION":   "Total NFS CLOSE duration (in seconds)",
        "READ_COUNT":       "Number of NFS READ calls",
        "READ_ERRORS":      "Number of NFS READ errors",
        "READ_DURATION":    "Total NFS READ duration (in seconds)",
        "READ_BYTES":       "Total NFS READ bytes",
        "WRITE_COUNT":      "Number of NFS WRITE calls",
        "WRITE_ERRORS":     "Number of NFS WRITE errors",
        "WRITE_DURATION":   "Total NFS WRITE duration (in seconds)",
        "WRITE_BYTES":      "Total NFS WRITE bytes",
        "GETATTR_COUNT":    "Number of NFS GETATTR calls",
        "GETATTR_ERRORS":   "Number of NFS GETATTR errors",
        "GETATTR_DURATION": "Total NFS GETATTR duration (in seconds)",
        "SETATTR_COUNT":    "Number of NFS SETATTR calls",
        "SETATTR_ERRORS":   "Number of NFS SETATTR errors",
        "SETATTR_DURATION": "Total NFS SETATTR duration (in seconds)",
        "FLUSH_COUNT":      "Number of NFS FLUSH calls",
        "FLUSH_ERRORS":     "Number of NFS FLUSH errors",
        "FLUSH_DURATION":   "Total NFS FLUSH duration (in seconds)",
        "FSYNC_COUNT":      "Number of NFS FSYNC calls",
        "FSYNC_ERRORS":     "Number of NFS FSYNC errors",
        "FSYNC_DURATION":   "Total NFS FSYNC duration (in seconds)",
        "LOCK_COUNT":       "Number of NFS LOCK calls",
        "LOCK_ERRORS":      "Number of NFS LOCK errors",
        "LOCK_DURATION":    "Total NFS LOCK duration (in seconds)",
        "MMAP_COUNT":       "Number of NFS MMAP calls",
        "MMAP_ERRORS":      "Number of NFS MMAP errors",
        "MMAP_DURATION":    "Total NFS MMAP duration (in seconds)",
        "READDIR_COUNT":    "Number of NFS READDIR calls",
        "READDIR_ERRORS":   "Number of NFS READDIR errors",
        "READDIR_DURATION": "Total NFS READDIR duration (in seconds)",
        "CREATE_COUNT":     "Number of NFS CREATE calls",
        "CREATE_ERRORS":    "Number of NFS CREATE errors",
        "CREATE_DURATION":  "Total NFS CREATE duration (in seconds)",
        "LINK_COUNT":       "Number of NFS LINK calls",
        "LINK_ERRORS":      "Number of NFS LINK errors",
        "LINK_DURATION":    "Total NFS LINK duration (in seconds)",
        "UNLINK_COUNT":     "Number of NFS UNLINK calls",
        "UNLINK_ERRORS":    "Number of NFS UNLINK errors",
        "UNLINK_DURATION":  "Total NFS UNLINK duration (in seconds)",
        "SYMLINK_COUNT":    "Number of NFS SYMLINK calls",
        "SYMLINK_ERRORS":   "Number of NFS SYMLINK errors",
        "SYMLINK_DURATION": "Total NFS SYMLINK duration (in seconds)",
        "LOOKUP_COUNT":     "Number of NFS LOOKUP calls",
        "LOOKUP_ERRORS":    "Number of NFS LOOKUP errors",
        "LOOKUP_DURATION":  "Total NFS LOOKUP duration (in seconds)",
        "RENAME_COUNT":     "Number of NFS RENAME calls",
        "RENAME_ERRORS":    "Number of NFS RENAME errors",
        "RENAME_DURATION":  "Total NFS RENAME duration (in seconds)",
        "ACCESS_COUNT":     "Number of NFS ACCESS calls",
        "ACCESS_ERRORS":    "Number of NFS ACCESS errors",
        "ACCESS_DURATION":  "Total NFS ACCESS duration (in seconds)",
        "MKDIR_COUNT":     "Number of NFS MKDIR calls",
        "MKDIR_ERRORS":    "Number of NFS MKDIR errors",
        "MKDIR_DURATION":  "Total NFS MKDIR duration (in seconds)",
        "RMDIR_COUNT":     "Number of NFS RMDIR calls",
        "RMDIR_ERRORS":    "Number of NFS RMDIR errors",
        "RMDIR_DURATION":  "Total NFS RMDIR duration (in seconds)",
        "LISTXATTR_COUNT":  "Number of NFS LISTXATTR calls",
        "LISTXATTR_ERRORS": "Number of NFS LISTXATTR errors",
        "LISTXATTR_DURATION": "Total NFS LISTXATTR duration (in seconds)",
}

def nstosec(val_in_ns):
    return float(val_in_ns) / 1000000000


def normalize_comm(comm: str) -> str:
    """Strip trailing -<pid> from io_uring worker names (cardinality explosion)."""
    if not comm:
        return comm
    if comm.startswith("iou-wrk-") or comm.startswith("iou-sqp-"):
        base, sep, rest = comm.rpartition("-")
        if sep and rest.isdigit():
            return base
    return comm


def resolve_export_metrics(names: Optional[list]) -> Optional[list]:
    """Validate/normalize --export-metrics names; None means all STATKEYS.
    prometheus format with prefix is also acceptable. For instance:
    vnfs_READ_BYTES, vnfs_WRITE_COUNT
    """
    if not names:
        return None
    resolved = []
    for raw in names:
        name = raw.strip()
        if name.startswith("vnfs_"):
            name = name[len("vnfs_"):]
        name = name.upper()
        if name not in STATKEYS:
            raise ValueError(name)
        if name not in resolved:
            resolved.append(name)
    return resolved


# Attribute fields a stats row can be grouped by, in output order. Fields listed
# in squash_fields are removed from the group key.
GROUP_FIELDS = ("MOUNT", "PID", "COMM", "TAGS", "UID", "REMOTE_PATH")


def resolve_group_fields(squash_fields=None):
    """Return the group key fields: GROUP_FIELDS minus squashed fields."""
    squashed = set(squash_fields or ())
    unknown = squashed.difference(GROUP_FIELDS)
    if unknown:
        raise ValueError(f"Unknown squash fields: {', '.join(sorted(unknown))}")
    return [f for f in GROUP_FIELDS if f not in squashed]


def group_stats(data: pd.DataFrame, group_fields: list):
    """
    Group dataframe by provided group fields.
    Aggregates using sum for statistical columns and last for other columns.
    Lest say we have dataframe of 4 rows:
    [
        {'PID': 1, 'MOUNT': '/mnt', 'COMM': 'ls' ...
        {'PID': 1, 'MOUNT': '/mnt', 'COMM': 'ls' ...
        {'PID': 2, 'MOUNT': '/mnt', 'COMM': 'ls', ...
        {'PID': 2, 'MOUNT': '/mnt', 'COMM': 'bash' ...
    ]
    Aggregation by PID produces 2 rows cause there are 2 unique pids:
        COMM  OPEN_COUNT  OPEN_ERRORS  ...      HOSTNAME   UID  TAGS
        bash           0            0  ...  47fcdb40cfb7  1000    {}
         ls           0            0  ...  47fcdb40cfb7  1000    {}

    Aggregation by MOUNT produces 1 row cause mount is common for all entries:
        MOUNT  OPEN_COUNT  OPEN_ERRORS  ...      HOSTNAME   UID  TAGS
        /mnt           0            0  ...  47fcdb40cfb7  1000    {}

    Aggregation by COMM and PID produces 3 columns cause among 4 entries only 1 pair where COMM and PID are the same:
        COMM  PID  OPEN_COUNT  ...      HOSTNAME   UID  TAGS
        bash  2           0  ...  47fcdb40cfb7  1000    {}
        ls    1           0  ...  47fcdb40cfb7  1000    {}
        ls    2           0  ...  47fcdb40cfb7  1000    {}
    """
    # Define aggregation functions for statistical fields present in the frame
    # (may be a subset when --export-metrics is set).
    agg_funcs = {col: "sum" for col in STATKEYS.keys() if col in data.columns}
    # Define aggregation functions for non-statistical fields
    agg_funcs.update(
        {
            col: "last"
            for col in data.columns
            if col not in STATKEYS and col not in group_fields
        }
    )
    if not group_fields:
        # Everything squashed: a single row. groupby() needs at least one key.
        return data.assign(_ALL=0).groupby("_ALL").agg(agg_funcs).reset_index(drop=True)
    # Aggregate DataFrame
    return data.groupby(group_fields).agg(agg_funcs).reset_index()


def filter_stats(data: pd.DataFrame, filter_tags: list, filter_condition: str):
    """
    Filter statistics based on tags.
    """
    if filter_condition == "any":
        # Verifies if any of the filter tags are present in the TAGS dictionary
        # and filters the DataFrame accordingly.
        return data[data["TAGS"].apply(lambda tags: any(filter_tag in tags for filter_tag in filter_tags))]
    elif filter_condition == "all":
        # Verifies if all the filter tags are present in the TAGS dictionary
        # and filters the DataFrame based on this condition.
        return data[data["TAGS"].apply(lambda tags: all(filter_tag in tags for filter_tag in filter_tags))]
    else:
        raise NotImplementedError(f"Filter condition {filter_condition} is not implemented.")


def anonymize_stats(data: pd.DataFrame, anon_fields: list):
    """Anonymize fields in the DataFrame."""
    def projection_fn(value):
        if isinstance(value, str):
            return "--"
        elif isinstance(value, (int, float, numpy.integer, numpy.floating)):
            return 0
        elif isinstance(value, hashabledict):
            return hashabledict({k: "--" for k in value.keys()})
        else:
            raise ValueError(f"Unsupported type {type(value)} for anonymization.")

    # Apply projection_fn directly to the specified columns
    for field in anon_fields:
        data[field] = data[field].apply(projection_fn)

    return data

def get_pid_envs(pid, envs):
    res = {}
    try:
        environ = open("/proc/%d/environ" % pid).read().split('\x00')[:-1]
    except:
        return res

    def match(envs, env):
        for e in envs:
            if env.startswith(e):
                return True
        return False

    try:
        res = {env.split('=')[0]: env.split('=')[1] for env in environ if match(envs, env)}
    except:
        pass
    return res

class MountInfo:

    def __init__(self, mountpoint, device):
        self.mountpoint = mountpoint
        self.device = device  # <ip>:/<path>

    @property
    def remote_path(self):
        match = re.search(r".*:(/.*)$", self.device)
        if match:
            return match.group(1)
        return ""

    def __str__(self):
        return f"{self.mountpoint} remote={self.remote_path} dev={self.device}"

    __repr__ = __str__


class MutableEnvsMixin:
    """Mixin to provide a mutable `envs` property for managing environment variables."""

    def __init__(self, _args: argparse.Namespace):
        self._args = _args

    @property
    def envs(self):
        return self._args.envs

    @envs.setter
    def envs(self, value):
        self._args.envs = value


class MountsMap:
    """NFS mount cache keyed by mount namespace (not per pid).

    One mountinfo table is shared by all tasks in the same mnt ns. Dead pids fall
    back to the collector's own ns. Each ns table is re-read at most once per
    collection pass (begin_pass), and unresolvable (mnt_id, sbdev) pairs are
    remembered for the rest of the pass.
    """

    def __init__(self, mnt_id_segmentation=True):
        # ns_key -> {"by_mnt_id": {mnt_id: MountInfo}, "by_devt": {devt: MountInfo}}
        self.ns_maps = {}
        # pid (str) -> ns_key
        self.pid_to_ns = {}
        self._self_ns = None
        self.mnt_id_segmentation = mnt_id_segmentation
        self._refreshed_ns = set()
        self._unresolved = set()
        self.refresh_map_mountinfo("self")

    def begin_pass(self):
        """Start a collection pass: allow one more re-read per ns, forget misses."""
        self._refreshed_ns = set()
        self._unresolved = set()

    @property
    def pid_maps(self):
        """Test/compat view: pid -> mount maps (via pid_to_ns). Includes 'self'."""
        out = {}
        self_ns = self._ns_key_for_pid("self")
        if self_ns is not None and self_ns in self.ns_maps:
            out["self"] = self.ns_maps[self_ns]
        for pid, ns in self.pid_to_ns.items():
            if ns in self.ns_maps:
                out[pid] = self.ns_maps[ns]
        return out

    def get_mountinfo(self, pid):
        return f"/proc/{pid}/mountinfo"

    @staticmethod
    def _pid_key(pid):
        return str(pid)

    @staticmethod
    def _read_ns(pid):
        """Read the current mount-ns link of pid (uncached), or None if gone."""
        try:
            return sys.intern(os.readlink(f"/proc/{pid}/ns/mnt"))
        except OSError:
            return None

    def _ns_key_for_pid(self, pid):
        """Return mount-ns identity for pid, or None if the process is gone."""
        key = self._pid_key(pid)
        if key == "self":
            if self._self_ns is None:
                self._self_ns = self._read_ns("self") or "self"
            return self._self_ns
        cached = self.pid_to_ns.get(key)
        if cached is not None:
            return cached
        ns = self._read_ns(key)
        if ns is None:
            return None
        self.pid_to_ns[key] = ns
        return ns

    def note_pid(self, pid):
        """Remember a live pid's mount ns so its mounts resolve after it exits.

        Reads mountinfo only the first time a namespace is seen.
        """
        key = self._pid_key(pid)
        ns = self._read_ns(key)
        if ns is None:
            return
        self.pid_to_ns[key] = ns
        if ns not in self.ns_maps:
            self.refresh_map_mountinfo(key)

    def purge_stale_pids(self):
        """Drop pid→ns links for exited processes; drop ns tables with no users."""
        for pid in list(self.pid_to_ns):
            if not Path("/proc/%s" % pid).exists():
                del self.pid_to_ns[pid]
        live_ns = set(self.pid_to_ns.values())
        self_ns = self._ns_key_for_pid("self")
        if self_ns is not None:
            live_ns.add(self_ns)
        for ns in list(self.ns_maps):
            if ns not in live_ns:
                del self.ns_maps[ns]
        logger.debug(
            "MountsMap: purged stale pids, pid_to_ns=%s ns_maps=%d",
            list(self.pid_to_ns),
            len(self.ns_maps),
        )

    def refresh_map_mountinfo(self, pid="self"):
        """Re-read pid's mountinfo into its ns table. Returns the ns key, or None."""
        by_mnt_id = {}
        by_devt = {}
        key = self._pid_key(pid)
        # Read the ns link fresh, not from pid_to_ns: a reused pid may live in
        # another ns, and its table must not overwrite the old ns entry.
        ns = self._ns_key_for_pid("self") if key == "self" else self._read_ns(key)
        if ns is None:
            return None
        try:
            mounts = open(self.get_mountinfo(key)).readlines()
        except OSError:
            logger.debug("MountsMap: pid %s mountinfo unavailable", pid)
            return None

        for mount in mounts:
            parts = mount.split()
            mnt_id = parts[0]
            devt = parts[2]
            mountpoint = parts[4]
            fstype = parts[parts.index("-") + 1]
            device = parts[parts.index("-") + 2]
            if 'nfs' not in fstype:
                continue
            mi = MountInfo(mountpoint, device)
            by_mnt_id[mnt_id] = mi
            by_devt[devt] = mi

        # Link the pid before publishing the table so a concurrent
        # purge_stale_pids sees the ns as live.
        if key != "self":
            self.pid_to_ns[key] = ns
        self.ns_maps[ns] = {
            "by_mnt_id": by_mnt_id,
            "by_devt": by_devt,
        }
        return ns

    def devt_to_str(self, st_dev):
        MINORBITS = 20
        return "{}:{}".format(st_dev >> MINORBITS, st_dev & 2**MINORBITS-1)

    def _lookup(self, ns, mnt_id, dev, pid):
        if ns is None:
            return None
        maps = self.ns_maps.get(ns)
        if not maps:
            return None
        by_mnt_id = maps["by_mnt_id"]
        by_devt = maps["by_devt"]
        if self.mnt_id_segmentation and mnt_id:
            mi = by_mnt_id.get(str(int(mnt_id)))
            if mi is not None:
                logger.debug(
                    f"mount-resolve pid={pid} mnt_id={mnt_id or 0} sbdev={dev} "
                    f"via=mnt_id ns={ns} -> {mi}"
                )
                return mi
        mi = by_devt.get(dev)
        if mi is not None:
            logger.debug(
                f"mount-resolve pid={pid} mnt_id={mnt_id or 0} sbdev={dev} "
                f"via=sbdev ns={ns} -> {mi}"
            )
            return mi
        return None

    def get_mountpoint(self, mnt_id, sbdev, pid="self"):
        """
        Resolve NFS mount metadata. With mnt_id_segmentation, prefer mountinfo mount id
        (struct mount::mnt_id) then sbdev; otherwise sbdev (major:minor) only.
        """
        dev = self.devt_to_str(sbdev)
        ns = self._ns_key_for_pid(pid)

        if ns is not None:
            res = self._lookup(ns, mnt_id, dev, pid)
            if res is not None:
                return res
            if ns not in self._refreshed_ns:
                # No-op (None) if /proc/<pid> is gone (typical for exited tasks).
                fresh_ns = self.refresh_map_mountinfo(pid)
                if fresh_ns is not None:
                    self._refreshed_ns.add(fresh_ns)
                    res = self._lookup(fresh_ns, mnt_id, dev, pid)
                    if res is not None:
                        return res

        # Dead / unknown pid: fall back to the collector's mount ns.
        unresolved_key = (mnt_id, dev)
        if unresolved_key in self._unresolved:
            return None
        self_ns = self._ns_key_for_pid("self")
        res = self._lookup(self_ns, mnt_id, dev, pid)
        if res is not None:
            return res
        if self_ns not in self._refreshed_ns:
            self._refreshed_ns.add(self_ns)
            self.refresh_map_mountinfo("self")
            res = self._lookup(self_ns, mnt_id, dev, pid)
            if res is not None:
                return res
        self._unresolved.add(unresolved_key)
        logger.warning(
            "No mountpoint found for pid:{} mnt_id:{} devt:{}".format(
                pid, mnt_id or 0, dev
            )
        )
        return None

class PidEnvMap:
    """
    Map interface of pid and the dictionary of the tracked environment
    variables.
    """
    def __init__(self, mounts_map, vaccum_interval=600):
        self.pidmap = {}
        self.mounts_map = mounts_map
        self.vaccum_interval = vaccum_interval
        self.start = datetime.now()

    def vaccum(self):
        for pid in list(self.pidmap):
            if not Path("/proc/%s/environ" % pid).exists():
                del self.pidmap[pid]
        self.start = datetime.now()
        logger.debug("PidEnvMap: vaccumed...")
        logger.debug(self.pidmap)

    def vaccum_if_needed(self):
        if (datetime.now() - self.start).total_seconds() > self.vaccum_interval:
            self.vaccum()

    def insert(self, pid, envs):
        self.pidmap[str(pid)] = envs
        self.mounts_map.note_pid(pid)
        logger.debug("PidEnvMap: insert pid[%d]" % pid)
        logger.debug(self.pidmap)

    def get(self, pid, envs=None):
        try:
            return self.pidmap[str(pid)]
        except:
            logger.debug("pid %d not found" % pid)
            logger.debug(self.pidmap)
            if envs:
                self.pidmap[str(pid)] = get_pid_envs(pid, envs)
                if self.pidmap[str(pid)]:
                    logger.warning("pid %d found late" % pid)
                return self.pidmap[str(pid)]
            return {}


class EnvTracer(MutableEnvsMixin):
    """
    Tracer traps pid execution and collects the existance of the tracked
    environment variables. Polling/vacuum are owned by MaintenanceScheduler.
    """
    def __init__(self, _args, bpf, pid_env_map):
        super().__init__(_args)
        self.b = bpf
        self.pid_env_map = pid_env_map

    def attach(self):
        self.b["events"].open_perf_buffer(self.get_process_envs)
        if self.envs:
            self.b.attach_kprobe(event=self.b.get_syscall_fnname("execve"), fn_name="trace_execve")

    def poll(self, timeout_ms):
        self.b.perf_buffer_poll(timeout=timeout_ms)

    def get_process_envs(self, cpu, data, size):
        data = self.b["events"].event(data)
        envs = get_pid_envs(data.pid, self.envs)
        if envs:
            self.pid_env_map.insert(data.pid, envs)


class MaintenanceScheduler:
    """
    Owns the background thread for optional EnvTracer polling and periodic
    vacuum of PidEnvMap / MountsMap. MountsMap purge always runs; env-map
    vacuum runs only when EnvTracer is enabled.
    """
    # Wake often enough for env events; mounts/env vacuum still gated by interval.
    _POLL_TIMEOUT_MS = 1000
    _SLEEP_TIMEOUT = 10

    def __init__(self, mounts_map, pid_env_map, vaccum_interval=600, env_tracer=None):
        self.mounts_map = mounts_map
        self.pid_env_map = pid_env_map
        self.vaccum_interval = vaccum_interval
        self.env_tracer = env_tracer
        self._mounts_start = datetime.now()
        self._thread = None

    def start(self):
        if self.env_tracer:
            self.env_tracer.attach()
        self._thread = Thread(target=self._run, daemon=True)
        self._thread.start()

    def _purge_mounts_if_needed(self):
        if (datetime.now() - self._mounts_start).total_seconds() > self.vaccum_interval:
            self.mounts_map.purge_stale_pids()
            self._mounts_start = datetime.now()

    def _run(self):
        while True:
            if self.env_tracer:
                self.env_tracer.poll(timeout_ms=self._POLL_TIMEOUT_MS)
                self.pid_env_map.vaccum_if_needed()
            else:
                time.sleep(self._SLEEP_TIMEOUT)
            self._purge_mounts_if_needed()



class StatsCollector(MutableEnvsMixin):
    """
    Tracer traps pid execution and collects the existance of the tracked
    environment variables.
    """
    def __init__(self, _args, bpf, pid_env_map, mounts_map,
                 use_mnt_id_attribution=True, track_lookup_access=True):
        super().__init__(_args)
        self.b = bpf
        self.pid_env_map = pid_env_map
        self.mounts_map = mounts_map
        self.use_mnt_id_attribution = use_mnt_id_attribution
        self.track_lookup_access = track_lookup_access
        self.hostname = os.getenv("HOSTNAME", socket.gethostname())
        self.counts_map_size = getattr(_args, "counts_map_size", None)
        self.group_fields = resolve_group_fields(
            squash_fields=getattr(_args, "squash_fields", None),
        )
        self.key_mask = tuple(f in self.group_fields for f in GROUP_FIELDS)
        # check whether hash table batch ops is supported
        try:
            self.batch_ops = True if BPF.kernel_struct_has_field(b'bpf_map_ops',
                                b'map_lookup_and_delete_batch') == 1 else False
        except:
            self.batch_ops = False

    def attach(self):
        # file attachments
        self.b.attach_kprobe(event="nfs_file_read", fn_name="trace_nfs_file_read")               # updates read count,rbytes
        self.b.attach_kretprobe(event="nfs_file_read", fn_name="trace_nfs_file_read_ret")        # updates read errors,duration
        self.b.attach_kprobe(event="nfs_file_write", fn_name="trace_nfs_file_write")             # updates write count,bytes
        self.b.attach_kretprobe(event="nfs_file_write", fn_name="trace_nfs_file_write_ret")      # updates write errors,duration
        self.b.attach_kprobe(event="nfs_file_open", fn_name="trace_nfs_file_open")               # updates open count
        self.b.attach_kretprobe(event="nfs_file_open", fn_name="trace_nfs_file_open_ret")        # updates open errors,duration
        self.b.attach_kprobe(event="nfs_getattr", fn_name="trace_nfs_getattr")                   # updates getattr count
        self.b.attach_kretprobe(event="nfs_getattr", fn_name="trace_nfs_getattr_ret")            # updates getattr errors,duration
        self.b.attach_kprobe(event="nfs_setattr", fn_name="trace_nfs_setattr")                   # updates setattr count
        self.b.attach_kretprobe(event="nfs_setattr", fn_name="trace_nfs_setattr_ret")            # updates setattr errors,duration
        self.b.attach_kprobe(event="nfs_file_flush", fn_name="trace_nfs_file_flush")             # updates flush count
        self.b.attach_kretprobe(event="nfs_file_flush", fn_name="trace_nfs_file_flush_ret")      # updates flush errors,duration
        self.b.attach_kprobe(event="nfs_file_fsync", fn_name="trace_nfs_file_fsync")             # updates fsync count
        self.b.attach_kretprobe(event="nfs_file_fsync", fn_name="trace_nfs_file_fsync_ret")      # updates fsync errors,duration
        # (XXX: should we track unlocks as well)
        self.b.attach_kprobe(event="nfs_lock", fn_name="trace_nfs_lock")                         # updates lock count
        self.b.attach_kretprobe(event="nfs_lock", fn_name="trace_nfs_lock_ret")                  # updates lock errors,duration
        self.b.attach_kprobe(event="nfs_flock", fn_name="trace_nfs_lock")                        # updates lock count
        self.b.attach_kretprobe(event="nfs_flock", fn_name="trace_nfs_lock_ret")                 # updates lock errors,duration
        # check if kprobe exists (4.18.x)
        if BPF.get_kprobe_functions(b'nfs_file_splice_read'):
            self.b.attach_kprobe(event="nfs_file_splice_read",
                                    fn_name="trace_nfs_file_splice_read")                       # updates reads,rbytes
            self.b.attach_kretprobe(event="nfs_file_splice_read",
                                    fn_name="trace_nfs_file_splice_ret")                        # updates reads errors,duration
        # check mmap kprobe handler (changed in kernel version >= v6.17)
        if BPF.get_kprobe_functions(b'nfs_file_mmap_prepare'):
            self.b.attach_kprobe(event="nfs_file_mmap_prepare",
                                 fn_name="trace_nfs_file_mmap")                                  # updates mmap count
            self.b.attach_kretprobe(event="nfs_file_mmap_prepare",
                                    fn_name="trace_nfs_file_mmap_ret")                           # updates mmap errors,duration
        elif BPF.get_kprobe_functions(b'nfs_file_mmap'):
            self.b.attach_kprobe(event="nfs_file_mmap", fn_name="trace_nfs_file_mmap")           # updates mmap count
            self.b.attach_kretprobe(event="nfs_file_mmap", fn_name="trace_nfs_file_mmap_ret")    # updates mmap errors,duration
        self.b.attach_kprobe(event="nfs_file_release", fn_name="trace_nfs_file_release")         # updates close count
        self.b.attach_kretprobe(event="nfs_file_release", fn_name="trace_nfs_file_release_ret")  # updates close errors,duration
        # directory attachments
        self.b.attach_kprobe(event="nfs_readdir", fn_name="trace_nfs_readdir")                   # updates readdir count
        self.b.attach_kretprobe(event="nfs_readdir", fn_name="trace_nfs_readdir_ret")            # updates readdir errors,duration
        self.b.attach_kprobe(event="nfs_create", fn_name="trace_nfs_create")                     # updates create count
        self.b.attach_kretprobe(event="nfs_create", fn_name="trace_nfs_create_ret")              # updates create errors,duration
        self.b.attach_kprobe(event="nfs_link", fn_name="trace_nfs_link")                         # updates link count
        self.b.attach_kretprobe(event="nfs_link", fn_name="trace_nfs_link_ret")                  # updates link errors,duration
        self.b.attach_kprobe(event="nfs_unlink", fn_name="trace_nfs_unlink")                     # updates unlink count
        self.b.attach_kretprobe(event="nfs_unlink", fn_name="trace_nfs_unlink_ret")              # updates unlink errors,duration
        self.b.attach_kprobe(event="nfs_symlink", fn_name="trace_nfs_symlink")                   # updates symlink count
        self.b.attach_kretprobe(event="nfs_symlink", fn_name="trace_nfs_symlink_ret")            # updates symlink errors,duration
        if self.track_lookup_access:
            self.b.attach_kprobe(event="nfs_lookup_revalidate", fn_name="trace_nfs_lookup")          # updates lookup count
            self.b.attach_kretprobe(event="nfs_lookup_revalidate", fn_name="trace_nfs_lookup_ret")   # updates lookup errors,duration
            self.b.attach_kprobe(event="nfs4_lookup_revalidate", fn_name="trace_nfs_lookup")         # updates lookup count
            self.b.attach_kretprobe(event="nfs4_lookup_revalidate", fn_name="trace_nfs_lookup_ret")  # updates lookup errors,duration
            self.b.attach_kprobe(event="nfs_do_access", fn_name="trace_nfs_do_access")               # updates access
            self.b.attach_kretprobe(event="nfs_do_access", fn_name="trace_nfs_do_access_ret")        # updates access errors,duration
        self.b.attach_kprobe(event="nfs_rename", fn_name="trace_nfs_rename")                     # updates rename count
        self.b.attach_kretprobe(event="nfs_rename", fn_name="trace_nfs_rename_ret")              # updates rename errors,duration
        self.b.attach_kprobe(event="nfs_mkdir", fn_name="trace_nfs_mkdir")                       # updates mkdir count
        self.b.attach_kretprobe(event="nfs_mkdir", fn_name="trace_nfs_mkdir_ret")                # updates mkdir errors,duration
        self.b.attach_kprobe(event="nfs_rmdir", fn_name="trace_nfs_rmdir")                       # updates rmdir count
        self.b.attach_kretprobe(event="nfs_rmdir", fn_name="trace_nfs_rmdir_ret")                # updates rmdir errors,duration
        # nfs4 attachments
        if BPF.get_kprobe_functions(b'nfs4_file_open'):
            self.b.attach_kprobe(event="nfs4_file_open", fn_name="trace_nfs_file_open")         # updates open count
            self.b.attach_kretprobe(event="nfs4_file_open", fn_name="trace_nfs_file_open_ret")  # updates open errors,duration
            self.b.attach_kprobe(event="nfs4_file_flush", fn_name="trace_nfs_file_flush")       # updates flush count
            self.b.attach_kretprobe(event="nfs4_file_flush", fn_name="trace_nfs_file_flush_ret")# updates flush errors,duration
        if BPF.get_kprobe_functions(b'nfs4_listxattr'):
            self.b.attach_kprobe(event="nfs4_listxattr", fn_name="trace_nfs_listxattrs")        # updates listxattr count
            self.b.attach_kretprobe(event="nfs4_listxattr", fn_name="trace_nfs_listxattrs_ret") # updates listxattr errors,duration
        if BPF.get_kprobe_functions(b'nfs3_listxattr'):
            self.b.attach_kprobe(event="nfs3_listxattr", fn_name="trace_nfs_listxattrs")        # updates listxattr count
            self.b.attach_kretprobe(event="nfs3_listxattr", fn_name="trace_nfs_listxattrs_ret") # updates listxattr errors,duration
        if self.use_mnt_id_attribution:
            for sym, fn in (
                    ("security_path_unlink", "trace_sp_unlink"),
                    ("security_path_mkdir", "trace_sp_mkdir"),
                    ("security_path_rmdir", "trace_sp_rmdir"),
                    ("security_path_symlink", "trace_sp_symlink"),
                    ("security_path_mknod", "trace_sp_mknod"),
                    ("security_path_link", "trace_sp_link"),
                    ("security_path_rename", "trace_sp_rename"),
            ):
                if BPF.get_kprobe_functions(sym.encode()):
                    self.b.attach_kprobe(event=sym, fn_name=fn)
                    self.b.attach_kretprobe(event=sym, fn_name="trace_sp_ret_fail_clear")

    def _drain_counts(self, counts):
        """Drain the counts BPF map for one collection interval.

        Prefer batch lookup-and-delete when available. On ENOSPC (map full /
        batch API pressure), fall back to items()+clear() so the collector
        stays up and emits whatever keys still fit; raise --counts-map-size
        if this warning appears.
        """
        if self.batch_ops:
            try:
                return list(counts.items_lookup_and_delete_batch())
            except Exception as e:
                err = str(e)
                if "No space left on device" not in err and "ENOSPC" not in err:
                    raise
                logger.warning(
                    "counts batch drain failed (%s); falling back to items()+clear() "
                    "for this interval. Metrics for keys that could not fit in the "
                    "map may be missing — raise --counts-map-size if this persists.",
                    e,
                )
        items = list(counts.items())
        counts.clear()
        return items

    def _consume_counts_drops(self):
        """Read and clear the BPF counts_drops counter (failed new-key inserts)."""
        try:
            drops_tbl = self.b.get_table("counts_drops")
        except Exception:
            return 0
        drops = 0
        for _, v in drops_tbl.items():
            drops += int(getattr(v, "value", v))
        drops_tbl.clear()
        return drops

    @staticmethod
    def _value_to_stat_dict(v):
        return {
            "OPEN_COUNT": v.open.count,
            "OPEN_ERRORS": v.open.errors,
            "OPEN_DURATION": nstosec(v.open.duration),
            "CLOSE_COUNT": v.close.count,
            "CLOSE_ERRORS": v.close.errors,
            "CLOSE_DURATION": nstosec(v.close.duration),
            "READ_COUNT": v.read.count,
            "READ_ERRORS": v.read.errors,
            "READ_DURATION": nstosec(v.read.duration),
            "READ_BYTES": v.rbytes,
            "WRITE_COUNT": v.write.count,
            "WRITE_ERRORS": v.write.errors,
            "WRITE_DURATION": nstosec(v.write.duration),
            "WRITE_BYTES": v.wbytes,
            "GETATTR_COUNT": v.getattr.count,
            "GETATTR_ERRORS": v.getattr.errors,
            "GETATTR_DURATION": nstosec(v.getattr.duration),
            "SETATTR_COUNT": v.setattr.count,
            "SETATTR_ERRORS": v.setattr.errors,
            "SETATTR_DURATION": nstosec(v.setattr.duration),
            "FLUSH_COUNT": v.flush.count,
            "FLUSH_ERRORS": v.flush.errors,
            "FLUSH_DURATION": nstosec(v.flush.duration),
            "FSYNC_COUNT": v.fsync.count,
            "FSYNC_ERRORS": v.fsync.errors,
            "FSYNC_DURATION": nstosec(v.fsync.duration),
            "LOCK_COUNT": v.lock.count,
            "LOCK_ERRORS": v.lock.errors,
            "LOCK_DURATION": nstosec(v.lock.duration),
            "MMAP_COUNT": v.mmap.count,
            "MMAP_ERRORS": v.mmap.errors,
            "MMAP_DURATION": nstosec(v.mmap.duration),
            "READDIR_COUNT": v.readdir.count,
            "READDIR_ERRORS": v.readdir.errors,
            "READDIR_DURATION": nstosec(v.readdir.duration),
            "CREATE_COUNT": v.create.count,
            "CREATE_ERRORS": v.create.errors,
            "CREATE_DURATION": nstosec(v.create.duration),
            "LINK_COUNT": v.link.count,
            "LINK_ERRORS": v.link.errors,
            "LINK_DURATION": nstosec(v.link.duration),
            "UNLINK_COUNT": v.unlink.count,
            "UNLINK_ERRORS": v.unlink.errors,
            "UNLINK_DURATION": nstosec(v.unlink.duration),
            "SYMLINK_COUNT": v.symlink.count,
            "SYMLINK_ERRORS": v.symlink.errors,
            "SYMLINK_DURATION": nstosec(v.symlink.duration),
            "LOOKUP_COUNT": v.lookup.count,
            "LOOKUP_ERRORS": v.lookup.errors,
            "LOOKUP_DURATION": nstosec(v.lookup.duration),
            "RENAME_COUNT": v.rename.count,
            "RENAME_ERRORS": v.rename.errors,
            "RENAME_DURATION": nstosec(v.rename.duration),
            "ACCESS_COUNT": v.access.count,
            "ACCESS_ERRORS": v.access.errors,
            "ACCESS_DURATION": nstosec(v.access.duration),
            "MKDIR_COUNT": v.mkdir.count,
            "MKDIR_ERRORS": v.mkdir.errors,
            "MKDIR_DURATION": nstosec(v.mkdir.duration),
            "RMDIR_COUNT": v.rmdir.count,
            "RMDIR_ERRORS": v.rmdir.errors,
            "RMDIR_DURATION": nstosec(v.rmdir.duration),
            "LISTXATTR_COUNT": v.listxattr.count,
            "LISTXATTR_ERRORS": v.listxattr.errors,
            "LISTXATTR_DURATION": nstosec(v.listxattr.duration),
        }

    def collect_stats(
        self,
        interval,
        filter_tags=None,
        filter_condition=None,
        anon_fields=None,
        normalize_comm_names=False,
        export_metrics=None,
    ):
        timestamp = pd.Timestamp.utcnow().astimezone(None).floor("s")
        logger.debug(f"######## collect sample ########")

        counts = self.b.get_table("counts")
        drained = self._drain_counts(counts)
        drops = self._consume_counts_drops()
        if drops:
            max_entries = self.counts_map_size or "?"
            logger.warning(
                "counts map full: dropped %d new key insert(s) this interval "
                "(counts-map-size=%s). Raise --counts-map-size if this persists.",
                drops,
                max_entries,
            )

        group_fields = self.group_fields
        key_mask = self.key_mask

        # Sum map entries straight into one row per final group key so memory
        # scales with output rows, not map entries. Non-key columns keep the
        # last-seen value, as group_stats does.
        self.mounts_map.begin_pass()
        keep_metrics = set(export_metrics) if export_metrics is not None else None
        rows = {}
        tgid_tags = {}
        mount_cache = {}
        for k, v in drained:
            tgid = k.tgid
            comm = k.comm.decode("utf-8", "replace")
            if normalize_comm_names:
                comm = normalize_comm(comm)
            tags = tgid_tags.get(tgid)
            if tags is None:
                tags = tgid_tags[tgid] = hashabledict(self.pid_env_map.get(tgid, self.envs))
            mkey = (tgid, k.mnt_id, k.sbdev)
            if mkey in mount_cache:
                mount_info = mount_cache[mkey]
            else:
                mount_info = mount_cache[mkey] = self.mounts_map.get_mountpoint(
                    k.mnt_id, k.sbdev, tgid
                )
            if mount_info:
                mount, remote_path = mount_info.mountpoint, mount_info.remote_path
            else:
                mount = remote_path = ""

            # Same field order as GROUP_FIELDS; key_mask drops squashed fields.
            row_key = tuple(compress((mount, tgid, comm, tags, k.uid, remote_path), key_mask))
            stats = self._value_to_stat_dict(v)
            row = rows.get(row_key)
            if row is None:
                if keep_metrics is not None:
                    stats = {n: val for n, val in stats.items() if n in keep_metrics}
                stats.update(
                    TIMEDELTA=interval,
                    TIMESTAMP=timestamp,
                    HOSTNAME=self.hostname,
                    PID=tgid,
                    UID=k.uid,
                    COMM=comm,
                    TAGS=tags,
                    MOUNT=mount,
                    REMOTE_PATH=remote_path,
                )
                rows[row_key] = stats
                continue
            for name, val in stats.items():
                if keep_metrics is None or name in keep_metrics:
                    row[name] += val
            # Non-key columns (including any squashed identity field) keep the
            # last-seen value, as group_stats does.
            row["PID"] = tgid
            row["UID"] = k.uid
            row["COMM"] = comm
            row["MOUNT"] = mount
            row["TAGS"] = tags
            row["REMOTE_PATH"] = remote_path
        del drained, tgid_tags, mount_cache

        df = pd.DataFrame(list(rows.values()))
        del rows
        if not df.empty:
            if filter_condition:
                df = filter_stats(data=df, filter_tags=filter_tags, filter_condition=filter_condition)
            # Rows are already unique per key; this keeps the historical
            # column order and sorting.
            df = group_stats(df, group_fields)
            if anon_fields:
                df = anonymize_stats(df, anon_fields)
        return df
