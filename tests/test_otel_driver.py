import pytest
import argparse
from unittest.mock import patch, MagicMock

import pandas as pd
from opentelemetry.sdk.metrics.export import InMemoryMetricReader

from vnfs_collector.drivers import OtelDriver


@pytest.mark.asyncio
async def test_otel_driver_setup():
    with patch("vnfs_collector.drivers.otel_driver.OTLPMetricExporter") as mock_exporter, \
         patch("vnfs_collector.drivers.otel_driver.PeriodicExportingMetricReader") as mock_reader, \
         patch("vnfs_collector.drivers.otel_driver.MeterProvider") as mock_provider, \
         patch("vnfs_collector.drivers.otel_driver.metrics") as mock_metrics:

        mock_meter = MagicMock()
        mock_metrics.get_meter.return_value = mock_meter

        driver = OtelDriver(common_args=argparse.Namespace(envs=[], interval=5, sink_batch_size=1))
        await driver.setup()

        mock_exporter.assert_called_once_with(endpoint="localhost:4317", insecure=True)
        mock_reader.assert_called_once()
        mock_provider.assert_called_once()

        assert driver.otel_collector_host == "localhost"
        assert driver.otel_collector_port == 4317


@pytest.mark.asyncio
async def test_otel_driver_setup_custom_args():
    with patch("vnfs_collector.drivers.otel_driver.OTLPMetricExporter") as mock_exporter, \
         patch("vnfs_collector.drivers.otel_driver.PeriodicExportingMetricReader") as mock_reader, \
         patch("vnfs_collector.drivers.otel_driver.MeterProvider"), \
         patch("vnfs_collector.drivers.otel_driver.metrics") as mock_metrics:

        mock_meter = MagicMock()
        mock_metrics.get_meter.return_value = mock_meter

        driver = OtelDriver(common_args=argparse.Namespace(envs=[], interval=5, sink_batch_size=2))
        await driver.setup(args=[
            "--otel-collector-host", "otel.example.com",
            "--otel-collector-port", "4318",
        ])

        mock_exporter.assert_called_once_with(endpoint="otel.example.com:4318", insecure=True)
        # interval=5 * sink_batch_size=2 = 10 seconds = 10000 milliseconds
        mock_reader.assert_called_once()
        call_kwargs = mock_reader.call_args[1]
        assert call_kwargs["export_interval_millis"] == 10000

        assert driver.otel_collector_host == "otel.example.com"
        assert driver.otel_collector_port == 4318


@pytest.mark.asyncio
async def test_store_sample_batch(data):
    with patch("vnfs_collector.drivers.otel_driver.OTLPMetricExporter"), \
         patch("vnfs_collector.drivers.otel_driver.PeriodicExportingMetricReader"), \
         patch("vnfs_collector.drivers.otel_driver.MeterProvider"), \
         patch("vnfs_collector.drivers.otel_driver.metrics") as mock_metrics:

        mock_meter = MagicMock()
        mock_metrics.get_meter.return_value = mock_meter

        driver = OtelDriver(common_args=argparse.Namespace(envs=["JOB"], interval=5, sink_batch_size=1))
        await driver.setup()

        # Store a batch of samples
        batch = [data, data]
        await driver.store_samples(batch)

        # Registered gauge callbacks observe the stored rows
        observed = 0
        for call in mock_meter.create_observable_gauge.call_args_list:
            for callback in call.kwargs["callbacks"]:
                observed += len(list(callback(None)))
        assert observed > 0


def _real_sdk_driver(reader, args=()):
    """OtelDriver wired to a real MeterProvider that exports into `reader`."""
    from vnfs_collector.drivers import otel_driver

    holder = {}
    fake_metrics = MagicMock()
    fake_metrics.set_meter_provider.side_effect = lambda p: holder.update(provider=p)
    fake_metrics.get_meter.side_effect = lambda name: holder["provider"].get_meter(name)

    async def make():
        with patch.object(otel_driver, "OTLPMetricExporter"), \
             patch.object(otel_driver, "PeriodicExportingMetricReader", return_value=reader), \
             patch.object(otel_driver, "metrics", fake_metrics):
            driver = OtelDriver(common_args=argparse.Namespace(envs=[], interval=5, sink_batch_size=1))
            await driver.setup(list(args))
        return driver

    return make()


def _frame(read_errors, read_count=3):
    from vnfs_collector.nfsops import STATKEYS, hashabledict

    row = {k: 0 for k in STATKEYS}
    row.update(
        HOSTNAME="h", UID=1000, COMM="app", MOUNT="/mnt", REMOTE_PATH="/",
        TAGS=hashabledict(), READ_ERRORS=read_errors, READ_COUNT=read_count,
    )
    return pd.DataFrame([row])


def _exported(reader, name):
    data = reader.get_metrics_data()
    if data is None:
        return []
    return [
        p.value
        for rm in data.resource_metrics
        for sm in rm.scope_metrics
        for m in sm.metrics if m.name == name
        for p in m.data.data_points
    ]


@pytest.mark.asyncio
async def test_omitted_zero_is_not_reexported_as_stale_value():
    reader = InMemoryMetricReader()
    driver = await _real_sdk_driver(reader)
    try:
        await driver.store_samples([_frame(read_errors=5)])
        assert _exported(reader, "vnfs_read_errors") == [5]

        await driver.store_samples([_frame(read_errors=0)])
        assert _exported(reader, "vnfs_read_errors") == []
        assert _exported(reader, "vnfs_read_count") == [3]
    finally:
        driver.provider.shutdown()


@pytest.mark.asyncio
async def test_omit_zero_false_exports_zero_after_nonzero():
    reader = InMemoryMetricReader()
    driver = await _real_sdk_driver(reader, ["--omit-zero-samples", "false"])
    try:
        await driver.store_samples([_frame(read_errors=5)])
        assert _exported(reader, "vnfs_read_errors") == [5]

        await driver.store_samples([_frame(read_errors=0)])
        assert _exported(reader, "vnfs_read_errors") == [0]
    finally:
        driver.provider.shutdown()


def _frame_rows(*rows):
    from vnfs_collector.nfsops import STATKEYS, hashabledict

    out = []
    for comm, stats in rows:
        row = {k: 0 for k in STATKEYS}
        row.update(HOSTNAME="h", UID=1000, COMM=comm, MOUNT="/mnt", REMOTE_PATH="/",
                   TAGS=hashabledict(), **stats)
        out.append(row)
    return pd.DataFrame(out)


def _exported_by_comm(reader, name):
    data = reader.get_metrics_data()
    if data is None:
        return {}
    return {
        p.attributes["comm"]: p.value
        for rm in data.resource_metrics
        for sm in rm.scope_metrics
        for m in sm.metrics if m.name == name
        for p in m.data.data_points
    }


def test_omit_zero_samples_defaults_to_true():
    args, _ = OtelDriver.parser.parse_known_args([])
    assert args.omit_zero_samples is True


@pytest.mark.asyncio
@pytest.mark.parametrize("omit_zero", ["true", "false"])
async def test_label_set_missing_from_next_batch_is_not_reexported(omit_zero):
    reader = InMemoryMetricReader()
    driver = await _real_sdk_driver(reader, ["--omit-zero-samples", omit_zero])
    try:
        await driver.store_samples([_frame_rows(("job-a", {"READ_COUNT": 4}),
                                                ("job-b", {"READ_COUNT": 7}))])
        assert _exported_by_comm(reader, "vnfs_read_count") == {"job-a": 4, "job-b": 7}

        await driver.store_samples([_frame_rows(("job-b", {"READ_COUNT": 2}))])
        assert _exported_by_comm(reader, "vnfs_read_count") == {"job-b": 2}
    finally:
        driver.provider.shutdown()


@pytest.mark.asyncio
async def test_empty_batch_exports_nothing():
    reader = InMemoryMetricReader()
    driver = await _real_sdk_driver(reader)
    try:
        await driver.store_samples([_frame(read_errors=5)])
        assert _exported(reader, "vnfs_read_errors") == [5]
        await driver.store_samples([])
        assert _exported(reader, "vnfs_read_errors") == []
    finally:
        driver.provider.shutdown()


@pytest.mark.asyncio
async def test_last_row_wins_within_a_batch():
    """Same value the synchronous gauges exported: the last set() per attribute set."""
    reader = InMemoryMetricReader()
    driver = await _real_sdk_driver(reader)
    try:
        await driver.store_samples([
            _frame_rows(("app", {"READ_COUNT": 1})),
            _frame_rows(("app", {"READ_COUNT": 9})),
        ])
        assert _exported_by_comm(reader, "vnfs_read_count") == {"app": 9}
    finally:
        driver.provider.shutdown()


@pytest.mark.asyncio
async def test_snapshot_is_reexported_until_next_batch():
    reader = InMemoryMetricReader()
    driver = await _real_sdk_driver(reader)
    try:
        await driver.store_samples([_frame(read_errors=5)])
        assert _exported(reader, "vnfs_read_errors") == [5]
        assert _exported(reader, "vnfs_read_errors") == [5]
    finally:
        driver.provider.shutdown()


@pytest.mark.asyncio
async def test_metrics_outside_export_allowlist_are_not_exported():
    reader = InMemoryMetricReader()
    driver = await _real_sdk_driver(reader, ["--omit-zero-samples", "false"])
    try:
        df = _frame_rows(("app", {"READ_COUNT": 3, "READ_BYTES": 10}))[
            ["HOSTNAME", "UID", "COMM", "MOUNT", "REMOTE_PATH", "TAGS", "READ_BYTES"]
        ]
        await driver.store_samples([df])
        data = reader.get_metrics_data()
        names = {m.name for rm in data.resource_metrics for sm in rm.scope_metrics
                 for m in sm.metrics if m.data.data_points}
        assert names == {"vnfs_read_bytes"}
    finally:
        driver.provider.shutdown()


@pytest.mark.asyncio
async def test_teardown():
    with patch("vnfs_collector.drivers.otel_driver.OTLPMetricExporter"), \
         patch("vnfs_collector.drivers.otel_driver.PeriodicExportingMetricReader"), \
         patch("vnfs_collector.drivers.otel_driver.MeterProvider") as mock_provider_cls, \
         patch("vnfs_collector.drivers.otel_driver.metrics") as mock_metrics:

        mock_provider = MagicMock()
        mock_provider_cls.return_value = mock_provider
        mock_meter = MagicMock()
        mock_metrics.get_meter.return_value = mock_meter

        driver = OtelDriver(common_args=argparse.Namespace(envs=[], interval=5, sink_batch_size=1))
        await driver.setup()
        await driver.teardown()

        mock_provider.shutdown.assert_called_once()


@pytest.mark.asyncio
async def test_driver_str():
    with patch("vnfs_collector.drivers.otel_driver.OTLPMetricExporter"), \
         patch("vnfs_collector.drivers.otel_driver.PeriodicExportingMetricReader"), \
         patch("vnfs_collector.drivers.otel_driver.MeterProvider"), \
         patch("vnfs_collector.drivers.otel_driver.metrics") as mock_metrics:

        mock_meter = MagicMock()
        mock_metrics.get_meter.return_value = mock_meter

        driver = OtelDriver(common_args=argparse.Namespace(envs=[], interval=5, sink_batch_size=1))
        await driver.setup()

        driver_str = str(driver)
        assert "OtelDriver" in driver_str
        assert "localhost" in driver_str
        assert "4317" in driver_str
