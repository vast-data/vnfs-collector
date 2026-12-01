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
