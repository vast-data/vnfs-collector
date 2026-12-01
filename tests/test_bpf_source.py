"""Static checks on nfsops.c for the tgid-only counts key.

Threads of one process now share a counts entry, so concurrent kretprobes on
different CPUs update the same value. Plain ++/+= would lose updates; the
verifier only accepts atomic adds on naturally aligned fields. Loading the
program needs root (see tests/e2e), so these checks guard the source shape.
"""

import ctypes
import re

import pytest

from tests.conftest import ROOT
from vnfs_collector.nfsops import STATKEYS

SRC = (ROOT.parent / "nfsops.c").read_text()


def _struct(name):
    m = re.search(r"struct %s \{(.*?)\}([^;]*);" % name, SRC, re.S)
    assert m, f"struct {name} not found"
    return m.group(1), m.group(2)


def _fields(body):
    body = re.sub(r"//[^\n]*", "", body)
    return re.findall(r"^\s*(struct stat_t|u64|u32|char)\s+(\w+)", body, re.M)


STATS_FIELDS = _fields(_struct("stats_t")[0])
STAT_OPS = [name for kind, name in STATS_FIELDS if kind == "struct stat_t"]


def test_counts_key_is_tgid_only():
    fields = [name for _, name in _fields(_struct("info_t")[0])]
    assert "pid" not in fields
    assert {"tgid", "uid", "comm", "mnt_id", "sbdev"} <= set(fields)
    assert ".pid =" not in SRC.split("struct info_t info = {", 1)[1].split("};", 1)[0]


def test_stat_t_is_not_packed():
    _, attrs = _struct("stat_t")
    assert "packed" not in attrs
    assert "packed" not in _struct("stats_t")[1]


def test_stats_t_layout_matches_statkeys():
    ops = {k.rsplit("_", 1)[0].lower() for k in STATKEYS if not k.endswith("_BYTES")}
    assert set(STAT_OPS) == ops
    assert [n for k, n in STATS_FIELDS if k == "u64"] == ["rbytes", "wbytes"]


def test_stats_t_fields_are_naturally_aligned():
    class Stat(ctypes.Structure):
        _fields_ = [("count", ctypes.c_uint64), ("duration", ctypes.c_uint64),
                    ("errors", ctypes.c_uint32)]

    ctype = {"struct stat_t": Stat, "u64": ctypes.c_uint64}

    class Stats(ctypes.Structure):
        _fields_ = [(name, ctype[kind]) for kind, name in STATS_FIELDS]

    for _, name in STATS_FIELDS:
        assert getattr(Stats, name).offset % 8 == 0, name
    # Over the 512-byte BPF stack limit: the zero init value must come from a map.
    assert ctypes.sizeof(Stats) > 512


def test_counts_init_value_is_not_on_the_bpf_stack():
    get_stats = SRC.split("static struct stats_t *get_stats(", 1)[1].split("\n}\n", 1)[0]
    assert "struct stats_t zero" not in get_stats
    assert "stats_zero.lookup(" in get_stats
    assert "BPF_ARRAY(stats_zero, struct stats_t, 1);" in SRC
    assert "stats_zero.update" not in SRC


def test_counts_values_are_only_updated_atomically():
    accesses = re.findall(r"(.{0,40})statsp->(\w+)", SRC)
    assert accesses
    for prefix, _ in accesses:
        assert prefix.rstrip().endswith(("stat_add(&", "__sync_fetch_and_add(&")), prefix

    stat_add = SRC.split("static __always_inline void stat_add(", 1)[1].split("\n}\n", 1)[0]
    for line in re.findall(r"[^\n]*s->\w+[^\n]*", stat_add):
        assert "__sync_fetch_and_add(&s->" in line, line
    assert re.search(r"\b\w+->\w+(\.\w+)?\s*(\+\+|\+=)", SRC) is None


@pytest.mark.parametrize("op", STAT_OPS)
def test_every_stat_field_is_updated(op):
    assert f"stat_add(&statsp->{op}," in SRC


@pytest.mark.parametrize("field", ["rbytes", "wbytes"])
def test_byte_counters_are_updated(field):
    assert f"__sync_fetch_and_add(&statsp->{field}, count);" in SRC
