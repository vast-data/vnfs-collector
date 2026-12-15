import pytest
import argparse
from unittest.mock import patch, MagicMock
from vnfs_collector.drivers import PrometheusDriver


@pytest.mark.asyncio
async def test_prometheus_driver_setup():
    # Create a mock for the exporter
    with patch("prometheus_client.start_http_server") as mock_exporter:
        driver = PrometheusDriver(common_args=argparse.Namespace(envs=[]))
        await driver.setup()
        # Check if the exporter was started
        mock_exporter.assert_called_once_with(port=9000, addr="::")

        # Check if the driver was registered and logger info was called
        assert driver.prom_exporter_host == "::"
        assert driver.prom_exporter_port == 9000
        assert driver.latest_sample is None


@pytest.mark.asyncio
@patch("prometheus_client.start_http_server", MagicMock())
@patch("prometheus_client.REGISTRY.unregister", MagicMock())
async def test_store_sample_single(data):
    driver = PrometheusDriver(common_args=argparse.Namespace(envs=["JOB"]))
    await driver.setup()

    await driver.store_samples([data])

    # Check if the sample data is stored (aggregated)
    assert driver.latest_sample is not None


@pytest.mark.asyncio
@patch("prometheus_client.start_http_server", MagicMock())
@patch("prometheus_client.REGISTRY.unregister", MagicMock())
async def test_store_sample_aggregates_batch(data):
    driver = PrometheusDriver(common_args=argparse.Namespace(envs=["JOB"]))
    await driver.setup()

    # Store a batch of identical samples
    batch = [data, data]
    await driver.store_samples(batch)

    # The aggregated result should have summed stats
    assert driver.latest_sample is not None
    # After aggregation, we should have fewer or equal rows than original
    assert len(driver.latest_sample) <= len(data)


@pytest.mark.asyncio
@patch("prometheus_client.start_http_server", MagicMock())
@patch("prometheus_client.REGISTRY.unregister", MagicMock())
async def test_collect_is_readonly(data):
    driver = PrometheusDriver(common_args=argparse.Namespace(envs=["JOB"]))
    await driver.setup()
    await driver.store_samples([data])

    # Collect metrics twice
    metrics1 = list(driver.collect())
    metrics2 = list(driver.collect())

    # Both collections should return the same metrics (collect is readonly)
    assert len(metrics1) == len(metrics2)
    assert len(metrics1) > 0
    # Latest sample should still be there
    assert driver.latest_sample is not None


@pytest.mark.asyncio
@patch("prometheus_client.start_http_server", MagicMock())
@patch("prometheus_client.REGISTRY.unregister", MagicMock())
async def test_collect_metrics(data):
    driver = PrometheusDriver(common_args=argparse.Namespace(envs=["JOB"]))
    await driver.setup()
    await driver.store_samples([data])

    metrics = list(driver.collect())
    assert len(metrics) > 0
    # One GaugeMetricFamily per metric name (not per sample row)
    names = {m.name for m in metrics}
    assert "vnfs_READ_COUNT" in names or any(n.startswith("vnfs_") for n in names)


@pytest.mark.asyncio
@patch("prometheus_client.start_http_server", MagicMock())
@patch("prometheus_client.REGISTRY.unregister", MagicMock())
async def test_collect_omits_zeros_by_default(data):
    driver = PrometheusDriver(common_args=argparse.Namespace(envs=["JOB"]))
    await driver.setup()
    await driver.store_samples([data])

    metrics_omit = list(driver.collect())
    sample_count_omit = sum(len(m.samples) for m in metrics_omit)
    assert sample_count_omit > 0
    assert all(s.value != 0 for m in metrics_omit for s in m.samples)

    driver.omit_zero_samples = False
    metrics_all = list(driver.collect())
    sample_count_all = sum(len(m.samples) for m in metrics_all)

    assert sample_count_omit < sample_count_all


@pytest.mark.asyncio
@patch("prometheus_client.start_http_server", MagicMock())
@patch("prometheus_client.REGISTRY.unregister", MagicMock())
async def test_collect_yields_one_family_per_metric_with_all_rows(data):
    from vnfs_collector.nfsops import STATKEYS

    driver = PrometheusDriver(common_args=argparse.Namespace(envs=["JOB"]))
    await driver.setup(["--omit-zero-samples", "false"])
    await driver.store_samples([data])
    rows = driver.latest_sample

    families = list(driver.collect())
    assert [f.name for f in families] == ["vnfs_" + s for s in STATKEYS]
    for fam in families:
        stat = fam.name[len("vnfs_"):]
        assert len(fam.samples) == len(rows)
        assert [s.value for s in fam.samples] == list(rows[stat])
        for s in fam.samples:
            assert set(s.labels) == {"HOSTNAME", "UID", "COMM", "MOUNT", "REMOTE_PATH", "JOB"}


@pytest.mark.asyncio
@patch("prometheus_client.start_http_server", MagicMock())
@patch("prometheus_client.REGISTRY.unregister", MagicMock())
async def test_exposition_has_one_type_line_per_metric(data):
    import prometheus_client as prom

    driver = PrometheusDriver(common_args=argparse.Namespace(envs=["JOB"]))
    await driver.setup(["--omit-zero-samples", "false"])
    await driver.store_samples([data])
    registry = prom.CollectorRegistry()
    registry.register(driver)
    text = prom.generate_latest(registry).decode()
    type_lines = [line for line in text.splitlines() if line.startswith("# TYPE")]
    assert len(type_lines) == len(set(type_lines))


@pytest.mark.asyncio
@patch("prometheus_client.start_http_server", MagicMock())
@patch("prometheus_client.REGISTRY.unregister", MagicMock())
async def test_store_empty_batch():
    driver = PrometheusDriver(common_args=argparse.Namespace(envs=[]))
    await driver.setup()

    await driver.store_samples([])

    # Empty batch should set latest_sample to None
    assert driver.latest_sample is None


@pytest.mark.asyncio
@patch("prometheus_client.start_http_server", MagicMock())
@patch("prometheus_client.REGISTRY.unregister", MagicMock())
async def test_store_empty_batch_clears_stale_data(data):
    driver = PrometheusDriver(common_args=argparse.Namespace(envs=["JOB"]))
    await driver.setup()

    # First store some data
    await driver.store_samples([data])
    assert driver.latest_sample is not None

    # Then store empty batch (simulates all workloads stopped)
    await driver.store_samples([])

    # Stale data should be cleared
    assert driver.latest_sample is None


@pytest.mark.asyncio
@patch("prometheus_client.start_http_server", MagicMock())
@patch("prometheus_client.REGISTRY.unregister", MagicMock())
async def test_store_samples_squash_fields(data):
    import pandas as pd

    row1 = data.iloc[0].copy()
    row2 = data.iloc[0].copy()
    row2["UID"] = row1["UID"] + 1
    row3 = data.iloc[0].copy()
    row3["REMOTE_PATH"] = "/other_view"
    df = pd.DataFrame([row1, row2, row3])

    # Default (squash_fields=None): all 3 rows kept separate
    driver_default = PrometheusDriver(
        common_args=argparse.Namespace(envs=["JOB"], squash_fields=None)
    )
    await driver_default.setup()
    await driver_default.store_samples([df])
    assert len(driver_default.latest_sample) == 3

    # squash_fields=["UID"]: row1 and row2 merge, row3 stays separate
    driver_uid = PrometheusDriver(
        common_args=argparse.Namespace(envs=["JOB"], squash_fields=["UID"])
    )
    await driver_uid.setup()
    await driver_uid.store_samples([df])
    assert len(driver_uid.latest_sample) == 2

    # squash_fields=["REMOTE_PATH"]: row1 and row3 merge, row2 stays separate
    driver_rp = PrometheusDriver(
        common_args=argparse.Namespace(envs=["JOB"], squash_fields=["REMOTE_PATH"])
    )
    await driver_rp.setup()
    await driver_rp.store_samples([df])
    assert len(driver_rp.latest_sample) == 2

    # Both squashed: all 3 rows merge into 1
    driver_both = PrometheusDriver(
        common_args=argparse.Namespace(envs=["JOB"], squash_fields=["UID", "REMOTE_PATH"])
    )
    await driver_both.setup()
    await driver_both.store_samples([df])
    assert len(driver_both.latest_sample) == 1

