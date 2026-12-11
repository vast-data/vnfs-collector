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


def _reference_1_8(entries, interval, filter_tags, filter_condition,
                   anon_fields, normalize, export,
                   squash_fields=None):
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
    squashed = set(squash_fields or ())
    group_fields = [f for f in ["MOUNT", "PID", "COMM", "TAGS", "UID", "REMOTE_PATH"]
                    if f not in squashed]
    df = group_stats(df, group_fields)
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


def _collector(entries, squash_fields=None):
    from vnfs_collector.nfsops import GROUP_FIELDS, resolve_group_fields

    c = StatsCollector.__new__(StatsCollector)
    c._args = argparse.Namespace(envs=["JOB"])
    c.hostname = "host"
    c.counts_map_size = 65536
    c.group_fields = resolve_group_fields(squash_fields=squash_fields)
    c.key_mask = tuple(f in c.group_fields for f in GROUP_FIELDS)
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
    "squash_fields, normalize, export, filter_spec, anon_fields",
    list(product(
        [["PID"], None],
        [False, True],
        [None, ["READ_BYTES", "WRITE_COUNT", "OPEN_DURATION"]],
        [(["JOB"], None), (["JOB"], "any"), (["NOPE"], "all")],
        [None, ["UID", "COMM"]],
    )),
)
def test_matches_1_8_algorithm(squash_fields, normalize, export, filter_spec, anon_fields):
    rnd = random.Random(hash((tuple(squash_fields or ()), normalize, bool(export), filter_spec[1], bool(anon_fields))))
    entries = _entries(rnd, 600)
    filter_tags, filter_condition = filter_spec
    kwargs = dict(
        squash_fields=squash_fields,
        filter_tags=filter_tags,
        filter_condition=filter_condition,
        anon_fields=anon_fields,
    )

    actual = _collector(entries, squash_fields=squash_fields).collect_stats(
        10,
        filter_tags=filter_tags,
        filter_condition=filter_condition,
        anon_fields=anon_fields,
        normalize_comm_names=normalize,
        export_metrics=export,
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
    df = _collector(entries, squash_fields=["UID", "COMM"]).collect_stats(10)
    assert len(df) == 1
    assert df.iloc[0].UID == 1000
    assert df.iloc[0].COMM == "python3"

    entries = [
        (_key(4, 0, b"sh", 51, 60), _value(rnd)),
        (_key(8, 1000, b"sh", 51, 60), _value(rnd)),
    ]
    df = _collector(entries, squash_fields=["PID", "UID"]).collect_stats(10)
    assert len(df) == 1
    assert df.iloc[0].PID == 8
    assert df.iloc[0].UID == 1000


def test_squash_uid_grouping():
    rnd = random.Random(42)
    v1, v2 = _value(rnd), _value(rnd)
    # Same MOUNT, COMM, TAGS, REMOTE_PATH, different UIDs (4 and 8 have same tags)
    entries = [
        (_key(4, 0, b"sh", 51, 60), v1),
        (_key(8, 1000, b"sh", 51, 60), v2),
    ]
    # Default (only PID squashed): separate rows per UID
    df_default = _collector(entries, squash_fields=["PID"]).collect_stats(10)
    assert len(df_default) == 2
    assert set(df_default["UID"]) == {0, 1000}

    # squash_fields=["PID", "UID"]: squashed into one row with summed stats
    df_squashed = _collector(entries, squash_fields=["PID", "UID"]).collect_stats(10)
    assert len(df_squashed) == 1
    assert df_squashed.iloc[0].READ_BYTES == v1.rbytes + v2.rbytes


def test_squash_remotepath_grouping():
    rnd = random.Random(43)
    v1, v2 = _value(rnd), _value(rnd)
    # Same MOUNT (/mnt), COMM, TAGS, UID, different REMOTE_PATH
    entries = [
        (_key(4, 1000, b"sh", 101, 201), v1),
        (_key(8, 1000, b"sh", 102, 202), v2),
    ]

    class _SameMountDifferentRemote(_Mounts):
        def get_mountpoint(self, mnt_id, sbdev, pid="self"):
            if (mnt_id, sbdev) == (101, 201):
                return MountInfo("/mnt", "srv:/view1")
            return MountInfo("/mnt", "srv:/view2")

    c1 = _collector(entries, squash_fields=["PID"])
    c1.mounts_map = _SameMountDifferentRemote()
    # Default (only PID squashed): separate rows per REMOTE_PATH
    df_default = c1.collect_stats(10)
    assert len(df_default) == 2
    assert set(df_default["REMOTE_PATH"]) == {"/view1", "/view2"}

    c2 = _collector(entries, squash_fields=["PID", "REMOTE_PATH"])
    c2.mounts_map = _SameMountDifferentRemote()
    # squash_fields=["PID", "REMOTE_PATH"]: squashed into one row with summed stats
    df_squashed = c2.collect_stats(10)
    assert len(df_squashed) == 1
    assert df_squashed.iloc[0].READ_BYTES == v1.rbytes + v2.rbytes


@pytest.mark.parametrize(
    "squash_fields",
    [
        None,
        ["PID"],
        ["UID"],
        ["PID", "UID"],
        ["REMOTE_PATH"],
        ["PID", "REMOTE_PATH"],
        ["COMM"],
        ["PID", "COMM"],
        ["MOUNT"],
        ["PID", "MOUNT"],
        ["TAGS"],
        ["PID", "TAGS"],
        ["UID", "REMOTE_PATH"],
        ["PID", "UID", "REMOTE_PATH"],
        ["MOUNT", "COMM", "TAGS", "UID", "REMOTE_PATH"],
        ["MOUNT", "PID", "COMM", "TAGS", "UID", "REMOTE_PATH"],
    ],
)
def test_squash_fields_parity(squash_fields):
    rnd = random.Random(repr(squash_fields))
    entries = _entries(rnd, 300)
    actual = _collector(entries, squash_fields=squash_fields).collect_stats(
        10, filter_tags=["JOB"], filter_condition=None, anon_fields=None
    )
    expected = _reference_1_8(
        entries, 10, filter_tags=["JOB"], filter_condition=None,
        anon_fields=None, normalize=False, export=None, squash_fields=squash_fields,
    )
    _assert_same(expected, actual)


def test_pid_mode_groups_by_comm():
    # Same tgid, two different COMMs (e.g. exec): PID mode keeps them apart.
    rnd = random.Random(8)
    entries = [
        (_key(7, 0, b"sh", 51, 60), _value(rnd)),
        (_key(7, 0, b"python3", 51, 60), _value(rnd)),
    ]
    df = _collector(entries).collect_stats(10)
    assert len(df) == 2
    assert set(df["COMM"]) == {"sh", "python3"}

    df = _collector(entries, squash_fields=["COMM"]).collect_stats(10)
    assert len(df) == 1


def test_squash_all_group_fields_yields_single_row():
    rnd = random.Random(9)
    v1, v2 = _value(rnd), _value(rnd)
    entries = [
        (_key(4, 0, b"sh", 51, 60), v1),
        (_key(8, 1000, b"python3", 52, 61), v2),
    ]
    df = _collector(
        entries,
        squash_fields=["MOUNT", "PID", "COMM", "TAGS", "UID", "REMOTE_PATH"],
    ).collect_stats(10)
    assert len(df) == 1
    assert df.iloc[0].READ_BYTES == v1.rbytes + v2.rbytes


def test_resolve_group_fields():
    from vnfs_collector.nfsops import GROUP_FIELDS, resolve_group_fields

    assert resolve_group_fields(squash_fields=["PID"]) == ["MOUNT", "COMM", "TAGS", "UID", "REMOTE_PATH"]
    assert resolve_group_fields() == list(GROUP_FIELDS)
    assert resolve_group_fields(squash_fields=["PID", "UID"]) == ["MOUNT", "COMM", "TAGS", "REMOTE_PATH"]
    with pytest.raises(ValueError):
        resolve_group_fields(squash_fields=["HOSTNAME"])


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
    kwargs = dict(squash_fields=["PID"], filter_tags=["JOB"], filter_condition=None,
                  anon_fields=None, normalize=False, export=None)

    expected, ref_peak = _peak(lambda: _reference_1_8(entries, 10, **kwargs))
    c = _collector(entries, squash_fields=["PID"])
    actual, new_peak = _peak(lambda: c.collect_stats(10))

    _assert_same(expected, actual)
    # Output is bounded by the group key space, not by the 8000 map entries:
    # (mount, remote_path) 3 x COMM 6 x TAGS 4 x UID 3 = 216 rows with the
    # default key (MOUNT, COMM, TAGS, UID, REMOTE_PATH).
    assert len(actual) <= 3 * 6 * 4 * 3
    assert new_peak * 3 < ref_peak, (new_peak, ref_peak)
