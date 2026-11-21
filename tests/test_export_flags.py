"""Unit coverage for normalize-comm, export-metrics, and driver --omit-zero-samples."""

from __future__ import annotations

import argparse
from itertools import product
from unittest.mock import MagicMock, patch

import pandas as pd
import pytest

from vnfs_collector.drivers.prometheus_driver import PrometheusDriver
from vnfs_collector.nfsops import (
    STATKEYS,
    StatsCollector,
    normalize_comm,
    resolve_export_metrics,
)
from vnfs_collector.main import conf_parser, _exec


def _stat_dict(**nonzero):
    d = {k: 0 for k in STATKEYS}
    d.update(nonzero)
    return d


class _Key:
    def __init__(self, tgid, uid, comm, mnt_id=1, sbdev=321):
        self.tgid = tgid
        self.uid = uid
        self.comm = comm.encode() if isinstance(comm, str) else comm
        self.mnt_id = mnt_id
        self.sbdev = sbdev


def _collector_with_drain(entries):
    collector = StatsCollector.__new__(StatsCollector)
    collector.batch_ops = True
    collector.counts_map_size = 64
    collector.hostname = "host"
    collector._args = argparse.Namespace(envs=["JOB"])
    collector.pid_env_map = MagicMock()
    collector.pid_env_map.get.return_value = {"JOB": "1"}
    collector.mounts_map = MagicMock()
    mi = MagicMock()
    mi.mountpoint = "/mnt"
    mi.remote_path = "/"
    collector.mounts_map.get_mountpoint.return_value = mi
    collector.b = MagicMock()
    counts = MagicMock()
    drops = MagicMock()
    drops.items.return_value = []
    collector.b.get_table.side_effect = (
        lambda name: counts if name == "counts" else drops
    )
    collector._drain_counts = MagicMock(return_value=entries)
    collector._consume_counts_drops = MagicMock(return_value=0)
    collector._value_to_stat_dict = MagicMock(
        side_effect=lambda v: dict(v) if isinstance(v, dict) else _stat_dict(READ_COUNT=1)
    )
    return collector


def test_normalize_comm_defaults_and_edges():
    assert normalize_comm("iou-wrk-1") == "iou-wrk"
    assert normalize_comm("iou-sqp-999999") == "iou-sqp"
    assert normalize_comm("bash") == "bash"
    assert normalize_comm("") == ""


def test_resolve_export_metrics_dedup_and_prefix():
    assert resolve_export_metrics(["read_bytes", "vnfs_READ_BYTES", "WRITE_BYTES"]) == [
        "READ_BYTES",
        "WRITE_BYTES",
    ]


def test_cli_defaults():
    args, _ = conf_parser.parse_known_args(["-d", "screen"])
    assert args.normalize_comm is False
    assert args.export_metrics is None
    prom_args, _ = PrometheusDriver.parser.parse_known_args([])
    assert prom_args.omit_zero_samples is True


def test_cli_normalize_comm_true_parses():
    args, _ = conf_parser.parse_known_args(
        ["-d", "screen", "--normalize-comm", "true"]
    )
    assert args.normalize_comm is True


def test_cli_omit_zero_samples_false_parses_on_prometheus():
    args, _ = PrometheusDriver.parser.parse_known_args(
        ["--omit-zero-samples", "false"]
    )
    assert args.omit_zero_samples is False


@pytest.mark.asyncio
async def test_cli_export_metrics_invalid(cli_factory, capfd):
    cli_factory("-d=screen --export-metrics=NOT_REAL")
    with pytest.raises(SystemExit) as e:
        await _exec()
    assert e.value.code == 2
    err = capfd.readouterr()[1]
    assert "Invalid --export-metrics" in err


def test_cli_export_metrics_parses_list():
    args, _ = conf_parser.parse_known_args(
        ["-d", "screen", "--export-metrics", "READ_BYTES,WRITE_BYTES"]
    )
    assert args.export_metrics == ["READ_BYTES", "WRITE_BYTES"]


def test_collect_stats_preserves_raw_comm_by_default():
    entries = [
        (_Key(1, 1000, "iou-wrk-111"), _stat_dict(READ_COUNT=2, READ_BYTES=10)),
        (_Key(2, 1000, "iou-wrk-222"), _stat_dict(READ_COUNT=3, READ_BYTES=20)),
    ]
    collector = _collector_with_drain(entries)
    collector._value_to_stat_dict = MagicMock(side_effect=lambda v: v)

    df = collector.collect_stats(interval=1, squash_pid=True, normalize_comm_names=False)
    assert set(df.COMM) == {"iou-wrk-111", "iou-wrk-222"}


def test_collect_stats_normalize_comm_collapses_iou():
    entries = [
        (_Key(1, 1000, "iou-wrk-111"), _stat_dict(READ_COUNT=2, READ_BYTES=10)),
        (_Key(2, 1000, "iou-wrk-222"), _stat_dict(READ_COUNT=3, READ_BYTES=20)),
        (_Key(3, 1000, "bash"), _stat_dict(READ_COUNT=1, READ_BYTES=1)),
    ]
    collector = _collector_with_drain(entries)
    collector._value_to_stat_dict = MagicMock(side_effect=lambda v: v)

    df = collector.collect_stats(interval=1, squash_pid=True, normalize_comm_names=True)
    assert set(df.COMM) == {"iou-wrk", "bash"}
    iou = df[df.COMM == "iou-wrk"].iloc[0]
    assert iou.READ_COUNT == 5
    assert iou.READ_BYTES == 30


def test_collect_stats_export_metrics_allowlist():
    entries = [
        (_Key(1, 1000, "bash"), _stat_dict(READ_COUNT=2, READ_BYTES=10, WRITE_BYTES=5)),
    ]
    collector = _collector_with_drain(entries)
    collector._value_to_stat_dict = MagicMock(side_effect=lambda v: v)

    df = collector.collect_stats(
        interval=1,
        squash_pid=True,
        export_metrics=["READ_BYTES", "WRITE_BYTES"],
    )
    assert "READ_BYTES" in df.columns
    assert "WRITE_BYTES" in df.columns
    assert "READ_COUNT" not in df.columns
    assert "OPEN_COUNT" not in df.columns


def test_collect_stats_aggregates_same_tgid_mnt_comm():
    entries = [
        (_Key(1, 1000, "bash", mnt_id=1), _stat_dict(READ_COUNT=2)),
        (_Key(1, 1000, "bash", mnt_id=1), _stat_dict(READ_COUNT=3)),
    ]
    collector = _collector_with_drain(entries)
    collector._value_to_stat_dict = MagicMock(side_effect=lambda v: v)

    df = collector.collect_stats(interval=1, squash_pid=False)
    assert len(df) == 1
    assert df.iloc[0].READ_COUNT == 5
    assert collector.mounts_map.get_mountpoint.call_count == 1
    assert collector.pid_env_map.get.call_count == 1


@pytest.mark.parametrize(
    "normalize, omit_zero, export",
    list(
        product(
            [False, True],
            [False, True],
            [None, ["READ_COUNT", "READ_BYTES"]],
        )
    ),
)
@pytest.mark.asyncio
async def test_flag_combinations_collect_and_prometheus(normalize, omit_zero, export, data):
    """All 2×2×2 combinations of the three opt-in flags."""
    entries = [
        (_Key(1, 1000, "iou-wrk-10"), _stat_dict(READ_COUNT=4, READ_BYTES=40)),
        (_Key(2, 1000, "iou-wrk-20"), _stat_dict(READ_COUNT=1, READ_BYTES=0)),
        (_Key(3, 1000, "gcc"), _stat_dict(READ_COUNT=0, READ_BYTES=7)),
    ]
    collector = _collector_with_drain(entries)
    collector._value_to_stat_dict = MagicMock(side_effect=lambda v: v)

    df = collector.collect_stats(
        interval=1,
        squash_pid=True,
        normalize_comm_names=normalize,
        export_metrics=export,
    )
    assert not df.empty
    if normalize:
        assert "iou-wrk-10" not in set(df.COMM)
        assert "iou-wrk" in set(df.COMM)
    else:
        assert "iou-wrk-10" in set(df.COMM)
    if export:
        for col in export:
            assert col in df.columns
        assert "WRITE_BYTES" not in df.columns
    else:
        assert "WRITE_BYTES" in df.columns

    with patch("prometheus_client.start_http_server", MagicMock()), patch(
        "prometheus_client.REGISTRY.unregister", MagicMock()
    ):
        driver = PrometheusDriver(common_args=argparse.Namespace(envs=["JOB"]))
        await driver.setup(
            ["--omit-zero-samples", "true" if omit_zero else "false"]
        )
        await driver.store_samples([df])
        families = list(driver.collect())
        assert families
        sample_count = sum(len(f.samples) for f in families)
        assert sample_count > 0
        if omit_zero:
            for fam in families:
                for s in fam.samples:
                    assert s.value != 0
        if export:
            exported = {f.name.replace("vnfs_", "") for f in families}
            assert exported <= set(export)


@pytest.mark.asyncio
async def test_prometheus_default_omits_zeros(data):
    with patch("prometheus_client.start_http_server", MagicMock()), patch(
        "prometheus_client.REGISTRY.unregister", MagicMock()
    ):
        driver = PrometheusDriver(common_args=argparse.Namespace(envs=["JOB"]))
        await driver.setup()
        assert driver.omit_zero_samples is True
        await driver.store_samples([data])
        families = list(driver.collect())
        zeros = [s for f in families for s in f.samples if s.value == 0]
        assert not zeros, "default must omit zero samples"


@pytest.mark.asyncio
async def test_prometheus_omit_zero_false_emits_zeros(data):
    with patch("prometheus_client.start_http_server", MagicMock()), patch(
        "prometheus_client.REGISTRY.unregister", MagicMock()
    ):
        driver = PrometheusDriver(common_args=argparse.Namespace(envs=["JOB"]))
        await driver.setup(["--omit-zero-samples", "false"])
        assert driver.omit_zero_samples is False
        await driver.store_samples([data])
        families = list(driver.collect())
        zeros = [s for f in families for s in f.samples if s.value == 0]
        assert zeros, "omit-zero-samples=false must export zero samples"
