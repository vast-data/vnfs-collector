"""Cross-driver metrics consistency.

Feeds the same sample DataFrame to every sink and checks that STATKEY values
agree (accounting for Prometheus aggregation).  These tests pin metric
correctness before/after busy-node export changes so there is no silent
degradation of what drivers emit.
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path
from datetime import datetime, timedelta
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
from vnfs_collector.nfsops import STATKEYS, group_stats, hashabledict

ROOT = Path(__file__).parent.resolve()
IDENTITY_COLS = ("HOSTNAME", "UID", "COMM", "MOUNT", "REMOTE_PATH")
ENVS = ["JOB", "CLUSTER"]


@pytest.fixture(scope="session")
def consistency_data():
    with (ROOT / "data" / "consistency_samples.json").open() as f:
        df = pd.DataFrame(json.load(f))
        df["TAGS"] = df["TAGS"].apply(hashabledict)
    return df


def _row_identity(entry) -> tuple:
    return tuple(
        str(entry[c]) if c == "UID" else entry[c] for c in IDENTITY_COLS
    )


def _expected_row_metrics(df: pd.DataFrame) -> dict[tuple, dict[str, float]]:
    """Per-row STATKEY map keyed by identity (+ env tags when present)."""
    out: dict[tuple, dict[str, float]] = {}
    for _, entry in df.iterrows():
        key = _row_identity(entry) + tuple(entry.TAGS.get(e, "") for e in ENVS)
        out[key] = {s: float(entry[s]) for s in STATKEYS if s in entry}
    return out


def _expected_prom_metrics(df: pd.DataFrame) -> dict[tuple, dict[str, float]]:
    """Prometheus aggregates by MOUNT/COMM/TAGS before export."""
    grouped = group_stats(df, ["MOUNT", "COMM", "TAGS"])
    return _expected_row_metrics(grouped)


def _prom_exported(
    driver: PrometheusDriver, *, include_zeros: bool = True
) -> dict[tuple, dict[str, float]]:
    """Flatten collect() into identity -> {STATKEY: value}.

    Works for both one-family-per-sample (legacy) and one-family-per-metric.
    """
    by_identity: dict[tuple, dict[str, float]] = {}
    for fam in driver.collect():
        name = fam.name[len("vnfs_") :] if fam.name.startswith("vnfs_") else fam.name
        for sample in fam.samples:
            labels = sample.labels
            key = tuple(labels[c] if c != "UID" else str(labels["UID"]) for c in IDENTITY_COLS)
            key = key + tuple(labels.get(e, "") for e in ENVS)
            if not include_zeros and sample.value == 0:
                continue
            by_identity.setdefault(key, {})[name] = float(sample.value)
    return by_identity


async def _capture_otel_exports(df: pd.DataFrame) -> dict[tuple, dict[str, float]]:
    captured: dict[tuple, dict[str, float]] = {}
    with patch("vnfs_collector.drivers.otel_driver.OTLPMetricExporter"), patch(
        "vnfs_collector.drivers.otel_driver.PeriodicExportingMetricReader"
    ), patch("vnfs_collector.drivers.otel_driver.MeterProvider"), patch(
        "vnfs_collector.drivers.otel_driver.metrics"
    ) as mock_metrics:
        mock_meter = MagicMock()
        gauges: dict[str, MagicMock] = {}

        def _create_gauge(name, description=None, **kwargs):
            g = MagicMock(name=name)
            # name is vnfs_<statkey.lower()>
            stat = name[len("vnfs_") :].upper()
            gauges[stat] = g
            return g

        mock_meter.create_gauge.side_effect = _create_gauge
        mock_metrics.get_meter.return_value = mock_meter

        driver = OtelDriver(
            common_args=argparse.Namespace(envs=ENVS, interval=5, sink_batch_size=1)
        )
        await driver.setup()
        # Prefer full export when omit-zero exists so we can compare all STATKEYS.
        if hasattr(driver, "omit_zero_samples"):
            driver.omit_zero_samples = False
        await driver.store_samples([df])

        for stat_key, gauge in driver.gauges.items():
            for call in gauge.set.call_args_list:
                value = call.args[0]
                attrs = call.args[1]
                key = (
                    attrs["hostname"],
                    str(attrs["uid"]),
                    attrs["comm"],
                    attrs["mount"],
                    attrs["remote_path"],
                ) + tuple(attrs.get(e.lower(), "") for e in ENVS)
                captured.setdefault(key, {})[stat_key] = float(value)
    return captured


async def _capture_kafka_rows(df: pd.DataFrame) -> list[dict]:
    driver = KafkaDriver(common_args=argparse.Namespace(envs=ENVS))
    driver.producer = MagicMock()
    driver.topic = "consistency"
    send = AsyncMock(return_value=AsyncMock())
    driver.producer.send = send
    await driver.store_samples([df])
    rows = []
    for call in send.await_args_list:
        rows.append(json.loads(call.kwargs["value"]))
    return rows


async def _capture_file_rows(df: pd.DataFrame, tmp_path: Path) -> list[dict]:
    path = tmp_path / "samples.jsonl"
    driver = FileDriver(common_args=argparse.Namespace(envs=ENVS))
    await driver.setup(["--samples-path", str(path), "--max-backups", "1"])
    await driver.store_samples([df])
    lines = path.read_text().strip().splitlines()
    return [json.loads(line) for line in lines]


async def _capture_screen_rows(df: pd.DataFrame) -> list[dict]:
    driver = ScreenDriver(common_args=argparse.Namespace(envs=ENVS))
    await driver.setup([])
    logged: list[str] = []

    def _info(msg, *args, **kwargs):
        logged.append(msg if not args else msg % args)

    driver.logger.info = _info
    await driver.store_samples([df])
    # Screen logs ">>>\n{json}\n{json}..."
    blob = "\n".join(logged)
    assert ">>>" in blob
    payload = blob.split(">>>", 1)[1].strip()
    return [json.loads(line) for line in payload.splitlines() if line.strip()]


async def _capture_vdb_rows(df: pd.DataFrame) -> dict[str, list]:
    fields = [
        pa.field("HOSTNAME", pa.string()),
        pa.field("UID", pa.int64()),
        pa.field("COMM", pa.string()),
        pa.field("MOUNT", pa.string()),
        pa.field("REMOTE_PATH", pa.string()),
        pa.field("ENV_JOB", pa.string()),
        pa.field("ENV_CLUSTER", pa.string()),
    ] + [pa.field(k, pa.float64() if k.endswith("DURATION") else pa.int64()) for k in STATKEYS]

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
    # Force should_read_envs False so store_samples does not refresh schema.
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

    rows_table = insert_mock.call_args.kwargs["rows"]
    return {name: rows_table[name].to_pylist() for name in rows_table.column_names}


def _assert_metrics_equal(
    actual: dict[tuple, dict[str, float]],
    expected: dict[tuple, dict[str, float]],
    *,
    driver: str,
    allow_missing_zeros: bool = False,
):
    assert set(actual) == set(expected), (
        f"{driver}: identity keys differ\n"
        f" only_actual={set(actual)-set(expected)}\n"
        f" only_expected={set(expected)-set(actual)}"
    )
    for key, exp_metrics in expected.items():
        got = actual[key]
        if allow_missing_zeros:
            exp_metrics = {k: v for k, v in exp_metrics.items() if v != 0}
            # actual may still contain zeros depending on driver mode
            got = {k: v for k, v in got.items() if v != 0}
        assert set(got) == set(exp_metrics), (
            f"{driver} metrics for {key}: "
            f"only_actual={set(got)-set(exp_metrics)} "
            f"only_expected={set(exp_metrics)-set(got)}"
        )
        for name, exp_val in exp_metrics.items():
            assert got[name] == pytest.approx(exp_val), (
                f"{driver} {name} for {key}: got {got[name]} expected {exp_val}"
            )


@pytest.mark.asyncio
@patch("prometheus_client.start_http_server", MagicMock())
@patch("prometheus_client.REGISTRY.unregister", MagicMock())
async def test_prometheus_matches_grouped_sample(consistency_data):
    driver = PrometheusDriver(common_args=argparse.Namespace(envs=ENVS))
    await driver.setup()
    if hasattr(driver, "omit_zero_samples"):
        driver.omit_zero_samples = False
    await driver.store_samples([consistency_data])

    expected = _expected_prom_metrics(consistency_data)
    actual = _prom_exported(driver, include_zeros=True)
    _assert_metrics_equal(actual, expected, driver="prometheus")


@pytest.mark.asyncio
async def test_otel_matches_per_row_sample(consistency_data):
    expected = _expected_row_metrics(consistency_data)
    actual = await _capture_otel_exports(consistency_data)
    _assert_metrics_equal(actual, expected, driver="otel")


@pytest.mark.asyncio
async def test_kafka_file_screen_preserve_row_stats(consistency_data, tmp_path):
    expected_rows = [r.to_dict() for _, r in consistency_data.iterrows()]

    kafka_rows = await _capture_kafka_rows(consistency_data)
    file_rows = await _capture_file_rows(consistency_data, tmp_path)
    screen_rows = await _capture_screen_rows(consistency_data)

    assert len(kafka_rows) == len(expected_rows)
    assert len(file_rows) == len(expected_rows)
    assert len(screen_rows) == len(expected_rows)

    for sink_name, rows in (
        ("kafka", kafka_rows),
        ("file", file_rows),
        ("screen", screen_rows),
    ):
        for got, exp in zip(rows, expected_rows):
            for stat in STATKEYS:
                assert got[stat] == pytest.approx(exp[stat]), (
                    f"{sink_name} {stat}: {got[stat]} != {exp[stat]}"
                )
            assert got["COMM"] == exp["COMM"]
            assert got["MOUNT"] == exp["MOUNT"]
            assert got["HOSTNAME"] == exp["HOSTNAME"]


@pytest.mark.asyncio
async def test_vdb_preserves_stat_columns(consistency_data):
    cols = await _capture_vdb_rows(consistency_data)
    assert len(cols["COMM"]) == len(consistency_data)
    for i, (_, entry) in enumerate(consistency_data.iterrows()):
        for stat in STATKEYS:
            assert cols[stat][i] == pytest.approx(entry[stat]), (
                f"vdb {stat} row {i}: {cols[stat][i]} != {entry[stat]}"
            )
        assert cols["ENV_JOB"][i] == entry.TAGS.get("JOB", "")
        assert cols["ENV_CLUSTER"][i] == entry.TAGS.get("CLUSTER", "")


@pytest.mark.asyncio
@patch("prometheus_client.start_http_server", MagicMock())
@patch("prometheus_client.REGISTRY.unregister", MagicMock())
async def test_prometheus_equals_sum_of_row_sinks(consistency_data, tmp_path):
    """Prometheus series == sum of kafka/file rows grouped the same way."""
    file_rows = await _capture_file_rows(consistency_data, tmp_path)
    file_df = pd.DataFrame(file_rows)
    file_df["TAGS"] = file_df["TAGS"].apply(
        lambda t: hashabledict(t) if not isinstance(t, hashabledict) else t
    )
    from_file = _expected_prom_metrics(file_df)

    driver = PrometheusDriver(common_args=argparse.Namespace(envs=ENVS))
    await driver.setup()
    if hasattr(driver, "omit_zero_samples"):
        driver.omit_zero_samples = False
    await driver.store_samples([consistency_data])
    from_prom = _prom_exported(driver)

    _assert_metrics_equal(from_prom, from_file, driver="prometheus-vs-file")


@pytest.mark.asyncio
@patch("prometheus_client.start_http_server", MagicMock())
@patch("prometheus_client.REGISTRY.unregister", MagicMock())
async def test_all_drivers_agree_on_nonzero_stats(consistency_data, tmp_path):
    """Non-zero STATKEY values agree across prometheus (aggregated) and row sinks."""
    # Row sinks
    file_rows = await _capture_file_rows(consistency_data, tmp_path)
    kafka_rows = await _capture_kafka_rows(consistency_data)
    for fr, kr in zip(file_rows, kafka_rows):
        for stat in STATKEYS:
            assert fr[stat] == pytest.approx(kr[stat])

    otel = await _capture_otel_exports(consistency_data)
    row_expected = _expected_row_metrics(consistency_data)
    _assert_metrics_equal(otel, row_expected, driver="otel")

    prom_driver = PrometheusDriver(common_args=argparse.Namespace(envs=ENVS))
    await driver_setup_full_export(prom_driver)
    await prom_driver.store_samples([consistency_data])
    prom = _prom_exported(prom_driver)
    _assert_metrics_equal(
        prom, _expected_prom_metrics(consistency_data), driver="prometheus"
    )


async def driver_setup_full_export(driver: PrometheusDriver):
    await driver.setup()
    if hasattr(driver, "omit_zero_samples"):
        driver.omit_zero_samples = False


@pytest.mark.asyncio
async def test_consistency_fixture_covers_zeros_and_nonzero(consistency_data):
    """Fixture sanity: every STATKEY appears, and both zero and non-zero exist."""
    assert len(consistency_data) >= 5
    for stat in STATKEYS:
        assert stat in consistency_data.columns
    nonzero_cells = 0
    zero_cells = 0
    for stat in STATKEYS:
        col = consistency_data[stat]
        nonzero_cells += int((col != 0).sum())
        zero_cells += int((col == 0).sum())
    assert nonzero_cells > 0
    assert zero_cells > nonzero_cells  # mirrors customer ~93% zeros shape
