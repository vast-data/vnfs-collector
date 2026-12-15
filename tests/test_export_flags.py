"""Unit coverage for normalize-comm, export-metrics, and driver --omit-zero-samples."""

from __future__ import annotations

import argparse
from datetime import datetime, timedelta
from itertools import product
from unittest.mock import MagicMock, patch

import pandas as pd
import pyarrow as pa
import pytest

from vnfs_collector.drivers.prometheus_driver import PrometheusDriver
from vnfs_collector.drivers.vdb_driver import VdbDriver
from vnfs_collector.nfsops import (
    STATKEYS,
    StatsCollector,
    hashabledict,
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


def _collector_with_drain(entries, squash_fields=("PID",)):
    from vnfs_collector.nfsops import GROUP_FIELDS, resolve_group_fields

    collector = StatsCollector.__new__(StatsCollector)
    collector.batch_ops = True
    collector.counts_map_size = 64
    collector.hostname = "host"
    collector._args = argparse.Namespace(envs=["JOB"])
    collector.group_fields = resolve_group_fields(squash_fields=squash_fields)
    collector.key_mask = tuple(f in collector.group_fields for f in GROUP_FIELDS)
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

    df = collector.collect_stats(interval=1, normalize_comm_names=False)
    assert set(df.COMM) == {"iou-wrk-111", "iou-wrk-222"}


def test_collect_stats_normalize_comm_collapses_iou():
    entries = [
        (_Key(1, 1000, "iou-wrk-111"), _stat_dict(READ_COUNT=2, READ_BYTES=10)),
        (_Key(2, 1000, "iou-wrk-222"), _stat_dict(READ_COUNT=3, READ_BYTES=20)),
        (_Key(3, 1000, "bash"), _stat_dict(READ_COUNT=1, READ_BYTES=1)),
    ]
    collector = _collector_with_drain(entries)
    collector._value_to_stat_dict = MagicMock(side_effect=lambda v: v)

    df = collector.collect_stats(interval=1, normalize_comm_names=True)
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
    collector = _collector_with_drain(entries, squash_fields=())
    collector._value_to_stat_dict = MagicMock(side_effect=lambda v: v)

    df = collector.collect_stats(interval=1)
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


def _vdb_sample_df(*, normalize=False, export=None, envs=None):
    """Minimal sample frame shaped like collect_stats output for VDB inserts."""
    envs = envs or ["JOB", "CLUSTER"]
    rows = []
    for i, raw_comm in enumerate(["iou-wrk-111", "bash", "iou-wrk-222"]):
        comm = normalize_comm(raw_comm) if normalize else raw_comm
        tags = {name: f"v{i}-{name}" for name in envs}
        stats = {k: (10 + i if k == "READ_BYTES" else 0) for k in STATKEYS}
        if export is not None:
            stats = {k: v for k, v in stats.items() if k in export}
        rows.append(
            {
                "TIMEDELTA": 10,
                "TIMESTAMP": pd.Timestamp("2024-01-01T00:00:00Z"),
                "HOSTNAME": "host",
                "PID": i + 1,
                "UID": 1000,
                "COMM": comm,
                "TAGS": hashabledict(tags),
                "MOUNT": "/mnt",
                "REMOTE_PATH": "/",
                **stats,
            }
        )
    return pd.DataFrame(rows)


def _vdb_driver_for_schema(schema, envs):
    driver = VdbDriver(
        common_args=argparse.Namespace(
            vdb_schema_refresh_interval=10,
            envs=list(envs),
            envs_from_vdb_schema=False,
        )
    )
    driver.db_endpoint = "https://example.test"
    driver.db_access_key = "ak"
    driver.db_secret_key = "sk"
    driver.db_ssl_verify = False
    driver.db_bucket = "b"
    driver.db_schema = "s"
    driver.db_table = "t"
    driver._refresh_vdb_schema = MagicMock()
    driver.arrow_schema = schema
    driver.vdb_schema_refresh_interval = timedelta(seconds=3600)
    driver.read_db_schema_ts = datetime.now()
    driver.envs_from_vdb_schema = False
    return driver


async def _vdb_insert(df, schema, envs):
    driver = _vdb_driver_for_schema(schema, envs)
    insert_mock = MagicMock()
    with patch("vastdb.connect") as connect:
        session = MagicMock()
        tx = MagicMock()
        table = MagicMock()
        connect.return_value = session
        session.transaction.return_value.__enter__.return_value = tx
        tx.bucket.return_value.schema.return_value.table.return_value = table
        table.insert = insert_mock
        await driver.store_samples([df])
    return insert_mock.call_args.kwargs["rows"]


def _schema_with_envs(envs, metrics):
    fields = [
        pa.field("HOSTNAME", pa.string()),
        pa.field("UID", pa.int64()),
        pa.field("COMM", pa.string()),
        pa.field("MOUNT", pa.string()),
        pa.field("REMOTE_PATH", pa.string()),
    ]
    for name in envs:
        fields.append(pa.field(f"ENV_{name}", pa.string()))
    for key in metrics:
        fields.append(
            pa.field(key, pa.float64() if key.endswith("DURATION") else pa.int64())
        )
    return pa.schema(fields)


@pytest.mark.asyncio
async def test_vdb_extra_envs_insert_env_columns():
    envs = ["JOB", "CLUSTER", "SLURM_JOB_ID"]
    df = _vdb_sample_df(envs=envs)
    schema = _schema_with_envs(envs, STATKEYS)
    rows = await _vdb_insert(df, schema, envs)
    assert rows["ENV_JOB"].to_pylist() == ["v0-JOB", "v1-JOB", "v2-JOB"]
    assert rows["ENV_CLUSTER"].to_pylist() == [
        "v0-CLUSTER",
        "v1-CLUSTER",
        "v2-CLUSTER",
    ]
    assert rows["ENV_SLURM_JOB_ID"].to_pylist() == [
        "v0-SLURM_JOB_ID",
        "v1-SLURM_JOB_ID",
        "v2-SLURM_JOB_ID",
    ]


@pytest.mark.asyncio
async def test_vdb_normalize_comm_inserts_collapsed_comm():
    envs = ["JOB", "CLUSTER", "SLURM_JOB_ID"]
    df = _vdb_sample_df(normalize=True, envs=envs)
    schema = _schema_with_envs(envs, STATKEYS)
    rows = await _vdb_insert(df, schema, envs)
    assert rows["COMM"].to_pylist() == ["iou-wrk", "bash", "iou-wrk"]


@pytest.mark.asyncio
async def test_vdb_export_metrics_vs_full_schema_null_pads():
    envs = ["JOB", "CLUSTER"]
    allow = ["READ_BYTES", "WRITE_BYTES"]
    df = _vdb_sample_df(export=allow, envs=envs)
    schema = _schema_with_envs(envs, STATKEYS)
    rows = await _vdb_insert(df, schema, envs)
    assert rows["READ_BYTES"].to_pylist() == [10, 11, 12]
    assert rows["WRITE_BYTES"].to_pylist() == [0, 0, 0]
    # Absent allowlist metrics are null, not fake zeros / KeyError.
    assert rows["OPEN_COUNT"].to_pylist() == [None, None, None]
    assert rows["READ_COUNT"].to_pylist() == [None, None, None]


@pytest.mark.asyncio
async def test_vdb_export_metrics_with_matching_schema_ok():
    envs = ["JOB", "CLUSTER", "SLURM_JOB_ID"]
    allow = ["READ_BYTES", "WRITE_BYTES"]
    df = _vdb_sample_df(export=allow, envs=envs)
    schema = _schema_with_envs(envs, allow)
    rows = await _vdb_insert(df, schema, envs)
    assert rows.column_names == [
        "HOSTNAME",
        "UID",
        "COMM",
        "MOUNT",
        "REMOTE_PATH",
        "ENV_JOB",
        "ENV_CLUSTER",
        "ENV_SLURM_JOB_ID",
        "READ_BYTES",
        "WRITE_BYTES",
    ]
    assert rows["READ_BYTES"].to_pylist() == [10, 11, 12]
    assert rows["ENV_SLURM_JOB_ID"].to_pylist() == [
        "v0-SLURM_JOB_ID",
        "v1-SLURM_JOB_ID",
        "v2-SLURM_JOB_ID",
    ]


@pytest.mark.asyncio
async def test_vdb_schema_env_missing_from_tags_fills_empty():
    """Schema ENV_* with no matching TAG still inserts empty string (not null)."""
    schema_envs = ["JOB", "CLUSTER", "SLURM_JOB_ID"]
    df = _vdb_sample_df(envs=["JOB", "CLUSTER"])  # no SLURM_JOB_ID in tags
    schema = _schema_with_envs(schema_envs, STATKEYS)
    rows = await _vdb_insert(df, schema, schema_envs)
    assert rows["ENV_JOB"].to_pylist() == ["v0-JOB", "v1-JOB", "v2-JOB"]
    assert rows["ENV_SLURM_JOB_ID"].to_pylist() == ["", "", ""]


@pytest.mark.asyncio
async def test_vdb_normalize_and_export_metrics_combined():
    envs = ["JOB", "CLUSTER", "SLURM_JOB_ID"]
    allow = ["READ_BYTES", "WRITE_BYTES"]
    df = _vdb_sample_df(normalize=True, export=allow, envs=envs)
    schema = _schema_with_envs(envs, STATKEYS)
    rows = await _vdb_insert(df, schema, envs)
    assert rows["COMM"].to_pylist() == ["iou-wrk", "bash", "iou-wrk"]
    assert rows["READ_BYTES"].to_pylist() == [10, 11, 12]
    assert rows["OPEN_COUNT"].to_pylist() == [None, None, None]
    assert rows["ENV_SLURM_JOB_ID"].to_pylist() == [
        "v0-SLURM_JOB_ID",
        "v1-SLURM_JOB_ID",
        "v2-SLURM_JOB_ID",
    ]


@pytest.mark.asyncio
async def test_vdb_empty_samples_noop():
    driver = _vdb_driver_for_schema(_schema_with_envs(["JOB"], ["READ_BYTES"]), ["JOB"])
    with patch("vastdb.connect") as connect:
        await driver.store_samples([])
        connect.assert_not_called()


@pytest.mark.asyncio
async def test_vdb_missing_cols_warns_once():
    envs = ["JOB"]
    allow = ["READ_BYTES"]
    df = _vdb_sample_df(export=allow, envs=envs)
    schema = _schema_with_envs(envs, ["READ_BYTES", "OPEN_COUNT", "WRITE_BYTES"])
    driver = _vdb_driver_for_schema(schema, envs)
    driver.logger = MagicMock()
    insert_mock = MagicMock()
    with patch("vastdb.connect") as connect:
        session = MagicMock()
        tx = MagicMock()
        table = MagicMock()
        connect.return_value = session
        session.transaction.return_value.__enter__.return_value = tx
        tx.bucket.return_value.schema.return_value.table.return_value = table
        table.insert = insert_mock
        await driver.store_samples([df])
        await driver.store_samples([df])
    assert driver.logger.warning.call_count == 1
    assert driver._warned_missing_cols is True


@pytest.mark.asyncio
async def test_vdb_batch_mixed_export_shapes_nulls_nan():
    """pd.concat of full + allowlisted frames must not ArrowInvalid on NaN→int64."""
    envs = ["JOB", "CLUSTER"]
    full = _vdb_sample_df(export=None, envs=envs)
    narrow = _vdb_sample_df(export=["READ_BYTES", "WRITE_BYTES"], envs=envs)
    schema = _schema_with_envs(envs, STATKEYS)
    driver = _vdb_driver_for_schema(schema, envs)
    insert_mock = MagicMock()
    with patch("vastdb.connect") as connect:
        session = MagicMock()
        tx = MagicMock()
        table = MagicMock()
        connect.return_value = session
        session.transaction.return_value.__enter__.return_value = tx
        tx.bucket.return_value.schema.return_value.table.return_value = table
        table.insert = insert_mock
        await driver.store_samples([full, narrow])
    rows = insert_mock.call_args.kwargs["rows"]
    assert rows.num_rows == len(full) + len(narrow)
    # Narrow half: OPEN_COUNT became NaN after concat → must be null for Arrow.
    open_counts = rows["OPEN_COUNT"].to_pylist()
    assert open_counts[: len(full)] == full["OPEN_COUNT"].tolist()
    assert open_counts[len(full) :] == [None] * len(narrow)


@pytest.mark.parametrize(
    "normalize, export",
    list(
        product(
            [False, True],
            [None, ["READ_BYTES"], ["READ_BYTES", "WRITE_BYTES"], list(STATKEYS)],
        )
    ),
)
@pytest.mark.asyncio
async def test_vdb_normalize_export_matrix(normalize, export):
    """Full VDB matrix for flags that affect inserts (omit-zero is N/A)."""
    envs = ["JOB", "CLUSTER", "SLURM_JOB_ID"]
    df = _vdb_sample_df(normalize=normalize, export=export, envs=envs)
    schema = _schema_with_envs(envs, STATKEYS)
    rows = await _vdb_insert(df, schema, envs)

    if normalize:
        assert "iou-wrk-111" not in rows["COMM"].to_pylist()
        assert "iou-wrk" in rows["COMM"].to_pylist()
    else:
        assert "iou-wrk-111" in rows["COMM"].to_pylist()

    if export is None or set(export) == set(STATKEYS):
        assert None not in rows["OPEN_COUNT"].to_pylist()
        assert rows["READ_BYTES"].to_pylist() == [10, 11, 12]
    else:
        assert rows["OPEN_COUNT"].to_pylist() == [None, None, None]
        if "READ_BYTES" in export:
            assert rows["READ_BYTES"].to_pylist() == [10, 11, 12]
        if "WRITE_BYTES" not in export:
            assert rows["WRITE_BYTES"].to_pylist() == [None, None, None]

    assert rows["ENV_SLURM_JOB_ID"].to_pylist() == [
        "v0-SLURM_JOB_ID",
        "v1-SLURM_JOB_ID",
        "v2-SLURM_JOB_ID",
    ]


@pytest.mark.parametrize("from_config", [False, True])
@pytest.mark.asyncio
async def test_skip_zero_metrics_is_not_an_alias(cli_factory, config_factory, capfd, from_config):
    """The option is --omit-zero-samples; the name used in early discussion must not silently pass."""
    cmd = "-d=prometheus --skip-zero-metrics=true"
    if from_config:
        cmd = f"-C={config_factory(cmd=cmd)}"
    cli_factory(cmd)
    with pytest.raises(SystemExit) as e:
        await _exec()
    assert e.value.code == 2
    assert "Unknown option" in capfd.readouterr()[1]


def test_cli_omit_zero_samples_false_parses_on_otel():
    from vnfs_collector.drivers.otel_driver import OtelDriver

    args, _ = OtelDriver.parser.parse_known_args(["--omit-zero-samples", "false"])
    assert args.omit_zero_samples is False


@pytest.mark.asyncio
async def test_vdb_columns_without_nulls_skip_per_cell_conversion():
    envs = ["JOB"]
    df = _vdb_sample_df(envs=envs)
    schema = _schema_with_envs(envs, STATKEYS)
    with patch("vnfs_collector.drivers.vdb_driver.pd.isna", wraps=pd.isna) as isna:
        rows = await _vdb_insert(df, schema, envs)
    isna.assert_not_called()
    assert rows["READ_BYTES"].to_pylist() == [10, 11, 12]
    assert rows["UID"].to_pylist() == [1000, 1000, 1000]


@pytest.mark.asyncio
async def test_vdb_only_columns_with_nulls_are_converted():
    envs = ["JOB"]
    full = _vdb_sample_df(envs=envs)
    narrow = _vdb_sample_df(export=["READ_BYTES"], envs=envs)
    schema = _schema_with_envs(envs, STATKEYS)
    with patch("vnfs_collector.drivers.vdb_driver.pd.isna", wraps=pd.isna) as isna:
        driver = _vdb_driver_for_schema(schema, envs)
        insert_mock = MagicMock()
        with patch("vastdb.connect") as connect:
            tx = MagicMock()
            connect.return_value.transaction.return_value.__enter__.return_value = tx
            tx.bucket.return_value.schema.return_value.table.return_value.insert = insert_mock
            await driver.store_samples([full, narrow])
    rows = insert_mock.call_args.kwargs["rows"]
    n_rows = len(full) + len(narrow)
    converted_cols = len(STATKEYS) - 1  # every metric but READ_BYTES has NaN
    assert isna.call_count == converted_cols * n_rows
    assert rows["READ_BYTES"].to_pylist() == [10, 11, 12, 10, 11, 12]
    assert rows["OPEN_COUNT"].to_pylist() == [0, 0, 0, None, None, None]
