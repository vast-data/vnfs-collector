"""collect_stats must produce exactly what the 1.8 per-entry algorithm produced.

`_reference_1_8` is a port of the 1.8 collect_stats loop: one row per BPF map
entry, then filter_stats, group_stats and anonymize_stats. The current
implementation sums entries straight into output rows; these tests pin that it
is an optimisation only.
"""

import argparse
import random
import tracemalloc
from itertools import product
from types import SimpleNamespace
from unittest.mock import MagicMock

import pandas as pd
import pandas.testing as pdt
import pytest

from vnfs_collector.nfsops import (
    STATKEYS,
    MountInfo,
    StatsCollector,
    anonymize_stats,
    filter_stats,
    group_stats,
    hashabledict,
    normalize_comm,
    nstosec,
)

OPS = sorted({k.rsplit("_", 1)[0].lower() for k in STATKEYS if not k.endswith("_BYTES")})
COMMS = [b"ls", b"python3", b"iou-wrk-17", b"iou-wrk-23", b"iou-sqp-17", b"cp"]
MOUNTS = {
    (51, 60): ("/a", "srv:/a"),
    (52, 61): ("/b", "srv:/b"),
    (0, 60): ("/a", "srv:/a"),
}


def _key(tgid, uid, comm, mnt_id, sbdev):
    return SimpleNamespace(tgid=tgid, uid=uid, comm=comm, mnt_id=mnt_id, sbdev=sbdev)


def _value(rnd):
    v = SimpleNamespace(rbytes=rnd.randint(0, 10**6), wbytes=rnd.randint(0, 10**6))
    for op in OPS:
        setattr(v, op, SimpleNamespace(
            count=rnd.randint(0, 5),
            errors=rnd.randint(0, 1),
            duration=rnd.randint(0, 10**7),
        ))
    return v


def _entries(rnd, n, tgids=range(1, 41)):
    tgids = list(tgids)
    return [
        (
            _key(
                rnd.choice(tgids),
                rnd.choice([0, 1000, 1001]),
                rnd.choice(COMMS),
                rnd.choice([0, 51, 52, 99]),
                rnd.choice([60, 61]),
            ),
            _value(rnd),
        )
        for _ in range(n)
    ]


def _tags_for(tgid):
    return {"JOB": str(tgid % 3)} if tgid % 4 else {}


def _mount_for(mnt_id, sbdev):
    found = MOUNTS.get((mnt_id, sbdev))
    return MountInfo(*found) if found else None


def _row_1_8(k, v, interval):
    row = {
        "TIMEDELTA": interval,
        "TIMESTAMP": pd.Timestamp("2026-01-01T00:00:00Z"),
        "HOSTNAME": "host",
        "PID": k.tgid,
        "UID": k.uid,
        "COMM": k.comm.decode("utf-8", "replace"),
    }
    for name in STATKEYS:
        op, field = name.rsplit("_", 1)
        if field == "BYTES":
            row[name] = v.rbytes if op == "READ" else v.wbytes
            continue
        stat = getattr(v, op.lower())
        if field == "DURATION":
            row[name] = nstosec(stat.duration)
        else:
            row[name] = getattr(stat, field.lower())
    row["TAGS"] = hashabledict(_tags_for(k.tgid))
    mi = _mount_for(k.mnt_id, k.sbdev)
    if mi:
        row["MOUNT"] = mi.mountpoint
        row["REMOTE_PATH"] = mi.remote_path
    else:
        row["MOUNT"] = row["REMOTE_PATH"] = ""
    return row


def _reference_1_8(entries, interval, squash_pid, filter_tags, filter_condition,
                   anon_fields, normalize, export):
    rows = []
    for k, v in entries:
        row = _row_1_8(k, v, interval)
        if normalize:
            row["COMM"] = normalize_comm(row["COMM"])
        rows.append(row)
    df = pd.DataFrame(rows)
    if df.empty:
        return df
    if filter_condition:
        df = filter_stats(df, filter_tags=filter_tags, filter_condition=filter_condition)
    df = group_stats(df, ["MOUNT", "COMM", "TAGS"] if squash_pid else ["MOUNT", "PID", "TAGS"])
    if anon_fields:
        df = anonymize_stats(df, anon_fields)
    if export:
        df = df[[c for c in df.columns if c not in STATKEYS or c in export]]
    return df


class _Mounts:
    def __init__(self):
        self.begin_pass_calls = 0
        self.lookups = []

    def begin_pass(self):
        self.begin_pass_calls += 1

    def get_mountpoint(self, mnt_id, sbdev, pid="self"):
        self.lookups.append((pid, mnt_id, sbdev))
        return _mount_for(mnt_id, sbdev)


class _EnvMap:
    def __init__(self):
        self.lookups = []

    def get(self, pid, envs=None):
        self.lookups.append(pid)
        return _tags_for(pid)


def _collector(entries):
    c = StatsCollector.__new__(StatsCollector)
    c._args = argparse.Namespace(envs=["JOB"])
    c.hostname = "host"
    c.counts_map_size = 65536
    c.pid_env_map = _EnvMap()
    c.mounts_map = _Mounts()
    c.b = MagicMock()
    c._drain_counts = MagicMock(return_value=list(entries))
    c._consume_counts_drops = MagicMock(return_value=0)
    return c


def _assert_same(expected, actual):
    assert "TIMESTAMP" in actual.columns or actual.empty
    pdt.assert_frame_equal(
        expected.drop(columns=["TIMESTAMP"], errors="ignore").reset_index(drop=True),
        actual.drop(columns=["TIMESTAMP"], errors="ignore").reset_index(drop=True),
        check_exact=False,
        rtol=1e-12,
    )


@pytest.mark.parametrize(
    "squash_pid, normalize, export, filter_spec, anon_fields",
    list(product(
        [True, False],
        [False, True],
        [None, ["READ_BYTES", "WRITE_COUNT", "OPEN_DURATION"]],
        [(["JOB"], None), (["JOB"], "any"), (["NOPE"], "all")],
        [None, ["UID", "COMM"]],
    )),
)
def test_matches_1_8_algorithm(squash_pid, normalize, export, filter_spec, anon_fields):
    rnd = random.Random(hash((squash_pid, normalize, bool(export), filter_spec[1], bool(anon_fields))))
    entries = _entries(rnd, 600)
    filter_tags, filter_condition = filter_spec
    kwargs = dict(
        squash_pid=squash_pid,
        filter_tags=filter_tags,
        filter_condition=filter_condition,
        anon_fields=anon_fields,
    )

    actual = _collector(entries).collect_stats(
        10, normalize_comm_names=normalize, export_metrics=export, **kwargs
    )
    expected = _reference_1_8(entries, 10, normalize=normalize, export=export, **kwargs)
    _assert_same(expected, actual)


def test_empty_drain_returns_empty_frame():
    assert _collector([]).collect_stats(10).empty


def test_non_key_columns_keep_last_seen_value():
    rnd = random.Random(1)
    entries = [
        (_key(7, 0, b"sh", 51, 60), _value(rnd)),
        (_key(7, 1000, b"python3", 51, 60), _value(rnd)),
    ]
    df = _collector(entries).collect_stats(10, squash_pid=False)
    assert len(df) == 1
    assert df.iloc[0].UID == 1000
    assert df.iloc[0].COMM == "python3"

    entries = [
        (_key(4, 0, b"sh", 51, 60), _value(rnd)),
        (_key(8, 1000, b"sh", 51, 60), _value(rnd)),
    ]
    df = _collector(entries).collect_stats(10, squash_pid=True)
    assert len(df) == 1
    assert df.iloc[0].PID == 8
    assert df.iloc[0].UID == 1000


def test_resolves_tags_once_per_tgid_and_mount_once_per_key():
    rnd = random.Random(2)
    entries = [(_key(tgid, 0, comm, mnt, 60), _value(rnd))
               for tgid in (1, 2) for comm in (b"a", b"b") for mnt in (51, 0)]
    c = _collector(entries)
    c.collect_stats(10)
    assert sorted(c.pid_env_map.lookups) == [1, 2]
    assert sorted(c.mounts_map.lookups) == sorted(
        (tgid, mnt, 60) for tgid in (1, 2) for mnt in (51, 0)
    )


def test_begin_pass_called_once_per_collection():
    c = _collector(_entries(random.Random(3), 50))
    c.collect_stats(10)
    assert c.mounts_map.begin_pass_calls == 1
    c.collect_stats(10)
    assert c.mounts_map.begin_pass_calls == 2


def test_value_to_stat_dict_covers_every_statkey():
    rnd = random.Random(4)
    k, v = _key(1, 0, b"x", 51, 60), _value(rnd)
    stats = StatsCollector._value_to_stat_dict(v)
    assert list(stats) == list(STATKEYS)
    row = _row_1_8(k, v, 10)
    assert stats == {name: row[name] for name in STATKEYS}


def _peak(fn):
    tracemalloc.start()
    try:
        result = fn()
        return result, tracemalloc.get_traced_memory()[1]
    finally:
        tracemalloc.stop()


def test_squash_pass_memory_scales_with_output_rows_not_map_entries():
    """Busy-node shape: every map entry is a different short-lived tgid."""
    rnd = random.Random(5)
    n = 8000
    entries = _entries(rnd, n, tgids=range(100000, 100000 + n))
    kwargs = dict(squash_pid=True, filter_tags=["JOB"], filter_condition=None,
                  anon_fields=None, normalize=False, export=None)

    expected, ref_peak = _peak(lambda: _reference_1_8(entries, 10, **kwargs))
    c = _collector(entries)
    actual, new_peak = _peak(lambda: c.collect_stats(10, squash_pid=True))

    _assert_same(expected, actual)
    assert len(actual) < 100
    assert new_peak * 3 < ref_peak, (new_peak, ref_peak)
