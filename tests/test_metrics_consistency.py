"""Per-driver metrics must match pre-upgrade (2cdaadf) snapshots.

The busy-node commits after 2cdaadf add opt-in cardinality controls. With old
behaviour preserved (omit-zero-samples=false, no normalize-comm, no
export-metrics allowlist), every sink must still emit the same STATKEY values
as the 2cdaadf drivers for the same input sample.

Goldens: tests/data/driver_metrics_golden_2cdaadf.json
Input:   tests/data/consistency_samples.json
"""

from __future__ import annotations

import argparse
import json
from datetime import datetime, timedelta
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

import pandas as pd
import pyarrow as pa
import pytest

from vnfs_collector.drivers import (
    FileDriver,
    KafkaDriver,
    OtelDriver,
    PrometheusDriver,
    ScreenDriver,
    VdbDriver,
)
from vnfs_collector.nfsops import STATKEYS, hashabledict

ROOT = Path(__file__).parent.resolve()
ENVS = ["JOB", "CLUSTER"]
IDENTITY_COLS = ("HOSTNAME", "UID", "COMM", "MOUNT", "REMOTE_PATH")
GOLDEN_PATH = ROOT / "data" / "driver_metrics_golden_2cdaadf.json"


@pytest.fixture(scope="session")
def consistency_data():
    with (ROOT / "data" / "consistency_samples.json").open() as f:
        df = pd.DataFrame(json.load(f))
        df["TAGS"] = df["TAGS"].apply(hashabledict)
    return df


@pytest.fixture(scope="session")
def goldens():
    with GOLDEN_PATH.open() as f:
        return json.load(f)


def _identity_from_entry(entry) -> str:
    tags = entry.TAGS if hasattr(entry, "TAGS") else entry["TAGS"]
    if not isinstance(tags, dict):
        tags = dict(tags)
    parts = [
        entry.HOSTNAME if hasattr(entry, "HOSTNAME") else entry["HOSTNAME"],
        str(entry.UID if hasattr(entry, "UID") else entry["UID"]),
        entry.COMM if hasattr(entry, "COMM") else entry["COMM"],
        entry.MOUNT if hasattr(entry, "MOUNT") else entry["MOUNT"],
        entry.REMOTE_PATH if hasattr(entry, "REMOTE_PATH") else entry["REMOTE_PATH"],
        tags.get("JOB", ""),
        tags.get("CLUSTER", ""),
    ]
    return "|".join(parts)


def _identity_from_labels(labels: dict, *, lower: bool = False) -> str:
    def g(*names):
        for n in names:
            if n in labels:
                return labels[n]
        return ""

    if lower:
        return "|".join(
            [
                g("hostname"),
                str(g("uid")),
                g("comm"),
                g("mount"),
                g("remote_path"),
                g("job"),
                g("cluster"),
            ]
        )
    return "|".join(
        [
            g("HOSTNAME"),
            str(g("UID")),
            g("COMM"),
            g("MOUNT"),
            g("REMOTE_PATH"),
            g("JOB"),
            g("CLUSTER"),
        ]
    )


def _force_pre_upgrade_export(driver) -> None:
    """Keep post-upgrade drivers on 2cdaadf export semantics when flags exist."""
    if hasattr(driver, "omit_zero_samples"):
        driver.omit_zero_samples = False


def _assert_metric_maps_equal(actual: dict, expected: dict, *, driver: str) -> None:
    assert set(actual) == set(expected), (
        f"{driver}: series keys differ\n"
        f"  only_actual={sorted(set(actual) - set(expected))}\n"
        f"  only_expected={sorted(set(expected) - set(actual))}"
    )
    for key, exp_metrics in expected.items():
        got = actual[key]
        assert set(got) == set(exp_metrics), (
            f"{driver} {key}: metric names differ "
            f"only_actual={set(got) - set(exp_metrics)} "
            f"only_expected={set(exp_metrics) - set(got)}"
        )
        for name, exp_val in exp_metrics.items():
            assert got[name] == pytest.approx(exp_val), (
                f"{driver} {name} @ {key}: got {got[name]!r} expected {exp_val!r}"
            )


def _assert_row_metrics_equal(actual_rows: list, expected_rows: list, *, driver: str) -> None:
    assert len(actual_rows) == len(expected_rows), (
        f"{driver}: row count {len(actual_rows)} != {len(expected_rows)}"
    )
    for i, (got, exp) in enumerate(zip(actual_rows, expected_rows)):
        assert got["identity"] == exp["identity"], (
            f"{driver} row {i} identity {got['identity']} != {exp['identity']}"
        )
        for name, exp_val in exp["metrics"].items():
            assert got["metrics"][name] == pytest.approx(exp_val), (
                f"{driver} row {i} {name}: got {got['metrics'][name]!r} expected {exp_val!r}"
            )


def _row_export(df: pd.DataFrame) -> list[dict]:
    out = []
    for _, entry in df.iterrows():
        out.append(
            {
                "identity": _identity_from_entry(entry).split("|"),
                "metrics": {k: float(entry[k]) for k in STATKEYS},
            }
        )
    return out


async def _prom_export(df: pd.DataFrame) -> dict[str, dict[str, float]]:
    with patch("prometheus_client.start_http_server", MagicMock()), patch(
        "prometheus_client.REGISTRY.unregister", MagicMock()
    ):
        driver = PrometheusDriver(common_args=argparse.Namespace(envs=ENVS))
        await driver.setup()
        _force_pre_upgrade_export(driver)
        await driver.store_samples([df])
        out: dict[str, dict[str, float]] = {}
        for fam in driver.collect():
            name = fam.name[len("vnfs_") :] if fam.name.startswith("vnfs_") else fam.name
            for sample in fam.samples:
                key = _identity_from_labels(sample.labels)
                out.setdefault(key, {})[name] = float(sample.value)
        return out


async def _otel_export(df: pd.DataFrame) -> dict[str, dict[str, float]]:
    with patch("vnfs_collector.drivers.otel_driver.OTLPMetricExporter"), patch(
        "vnfs_collector.drivers.otel_driver.PeriodicExportingMetricReader"
    ), patch("vnfs_collector.drivers.otel_driver.MeterProvider"), patch(
        "vnfs_collector.drivers.otel_driver.metrics"
    ) as mock_metrics:
        mock_meter = MagicMock()
        mock_metrics.get_meter.return_value = mock_meter

        driver = OtelDriver(
            common_args=argparse.Namespace(envs=ENVS, interval=5, sink_batch_size=1)
        )
        await driver.setup()
        _force_pre_upgrade_export(driver)
        await driver.store_samples([df])

        out: dict[str, dict[str, float]] = {}
        for call in mock_meter.create_observable_gauge.call_args_list:
            stat_key = call.kwargs["name"][len("vnfs_"):].upper()
            for callback in call.kwargs["callbacks"]:
                for obs in callback(None):
                    key = _identity_from_labels(obs.attributes, lower=True)
                    out.setdefault(key, {})[stat_key] = float(obs.value)
        return out


async def _kafka_export(df: pd.DataFrame) -> list[dict]:
    driver = KafkaDriver(common_args=argparse.Namespace(envs=ENVS))
    driver.producer = MagicMock()
    driver.topic = "consistency"
    send = AsyncMock(return_value=AsyncMock())
    driver.producer.send = send
    await driver.store_samples([df])
    rows = []
    for call in send.await_args_list:
        raw = json.loads(call.kwargs["value"])
        rows.append(
            {
                "identity": _identity_from_entry(raw).split("|"),
                "metrics": {k: float(raw[k]) for k in STATKEYS},
            }
        )
    return rows


async def _file_export(df: pd.DataFrame, tmp_path: Path) -> list[dict]:
    path = tmp_path / "samples.jsonl"
    driver = FileDriver(common_args=argparse.Namespace(envs=ENVS))
    await driver.setup(["--samples-path", str(path), "--max-backups", "1"])
    await driver.store_samples([df])
    rows = []
    for line in path.read_text().strip().splitlines():
        raw = json.loads(line)
        rows.append(
            {
                "identity": _identity_from_entry(raw).split("|"),
                "metrics": {k: float(raw[k]) for k in STATKEYS},
            }
        )
    return rows


async def _screen_export(df: pd.DataFrame) -> list[dict]:
    driver = ScreenDriver(common_args=argparse.Namespace(envs=ENVS))
    await driver.setup([])
    logged: list[str] = []

    def _info(msg, *args, **kwargs):
        logged.append(msg if not args else msg % args)

    driver.logger.info = _info
    await driver.store_samples([df])
    blob = "\n".join(logged)
    payload = blob.split(">>>", 1)[1].strip()
    rows = []
    for line in payload.splitlines():
        if not line.strip():
            continue
        raw = json.loads(line)
        rows.append(
            {
                "identity": _identity_from_entry(raw).split("|"),
                "metrics": {k: float(raw[k]) for k in STATKEYS},
            }
        )
    return rows


async def _vdb_export(df: pd.DataFrame) -> list[dict]:
    fields = [
        pa.field("HOSTNAME", pa.string()),
        pa.field("UID", pa.int64()),
        pa.field("COMM", pa.string()),
        pa.field("MOUNT", pa.string()),
        pa.field("REMOTE_PATH", pa.string()),
        pa.field("ENV_JOB", pa.string()),
        pa.field("ENV_CLUSTER", pa.string()),
    ] + [
        pa.field(k, pa.float64() if k.endswith("DURATION") else pa.int64())
        for k in STATKEYS
    ]
    schema = pa.schema(fields)
    driver = VdbDriver(
        common_args=argparse.Namespace(
            vdb_schema_refresh_interval=10, envs=list(ENVS), envs_from_vdb_schema=False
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

    table = insert_mock.call_args.kwargs["rows"]
    cols = {name: table[name].to_pylist() for name in table.column_names}
    rows = []
    for i in range(len(cols["COMM"])):
        identity = [
            cols["HOSTNAME"][i],
            str(cols["UID"][i]),
            cols["COMM"][i],
            cols["MOUNT"][i],
            cols["REMOTE_PATH"][i],
            cols["ENV_JOB"][i],
            cols["ENV_CLUSTER"][i],
        ]
        metrics = {k: float(cols[k][i]) for k in STATKEYS}
        rows.append({"identity": identity, "metrics": metrics})
    return rows


@pytest.mark.asyncio
async def test_prometheus_matches_2cdaadf_golden(consistency_data, goldens):
    actual = await _prom_export(consistency_data)
    _assert_metric_maps_equal(actual, goldens["prometheus"], driver="prometheus")


@pytest.mark.asyncio
async def test_otel_matches_2cdaadf_golden(consistency_data, goldens):
    actual = await _otel_export(consistency_data)
    _assert_metric_maps_equal(actual, goldens["otel"], driver="otel")


@pytest.mark.asyncio
async def test_kafka_matches_2cdaadf_golden(consistency_data, goldens):
    actual = await _kafka_export(consistency_data)
    _assert_row_metrics_equal(actual, goldens["kafka"], driver="kafka")


@pytest.mark.asyncio
async def test_file_matches_2cdaadf_golden(consistency_data, tmp_path, goldens):
    actual = await _file_export(consistency_data, tmp_path)
    _assert_row_metrics_equal(actual, goldens["file"], driver="file")


@pytest.mark.asyncio
async def test_screen_matches_2cdaadf_golden(consistency_data, goldens):
    actual = await _screen_export(consistency_data)
    _assert_row_metrics_equal(actual, goldens["screen"], driver="screen")


@pytest.mark.asyncio
async def test_vdb_matches_2cdaadf_golden(consistency_data, goldens):
    actual = await _vdb_export(consistency_data)
    _assert_row_metrics_equal(actual, goldens["vdb"], driver="vdb")


@pytest.mark.asyncio
async def test_row_sinks_still_agree_with_each_other(consistency_data, tmp_path):
    """Kafka/file/screen/vdb stay in lockstep (same pre-upgrade row semantics)."""
    kafka = await _kafka_export(consistency_data)
    file_rows = await _file_export(consistency_data, tmp_path)
    screen = await _screen_export(consistency_data)
    vdb = await _vdb_export(consistency_data)
    expected = _row_export(consistency_data)
    for name, rows in (
        ("kafka", kafka),
        ("file", file_rows),
        ("screen", screen),
        ("vdb", vdb),
    ):
        _assert_row_metrics_equal(rows, expected, driver=name)


def test_golden_fixture_is_from_2cdaadf(goldens):
    assert goldens["meta"]["baseline_commit"].startswith("2cdaadf")
    assert set(goldens["meta"]["statkeys"]) == set(STATKEYS)
    # Pre-upgrade prometheus exported zeros; golden must include them.
    zeros = sum(
        1 for series in goldens["prometheus"].values() for v in series.values() if v == 0
    )
    assert zeros > 0
