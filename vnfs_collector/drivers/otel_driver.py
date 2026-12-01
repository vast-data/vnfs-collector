# SPDX-License-Identifier: Apache-2.0
# Copyright (c) 2026 Vast Data Ltd.

import argparse
from functools import partial
from threading import Lock

from opentelemetry import metrics
from opentelemetry.metrics import Observation
from opentelemetry.exporter.otlp.proto.grpc.metric_exporter import OTLPMetricExporter
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import PeriodicExportingMetricReader
from opentelemetry.sdk.resources import Resource

from vnfs_collector.drivers.base import DriverBase
from vnfs_collector.nfsops import STATKEYS
from vnfs_collector.utils import maybe_bool_parse


class OtelDriver(DriverBase):
    parser = argparse.ArgumentParser(add_help=False)
    parser.add_argument(
        "--otel-collector-host", default="localhost",
        help="OpenTelemetry collector host."
    )
    parser.add_argument(
        "--otel-collector-port", default=4317, type=int,
        help="OpenTelemetry collector gRPC port."
    )
    parser.add_argument(
        "--otel-insecure", action="store_true", default=True,
        help="Use insecure connection to the collector."
    )
    parser.add_argument(
        "--omit-zero-samples", type=maybe_bool_parse, default=True,
        help="Omit zero-valued OTEL samples."
    )

    def __str__(self):
        return (
            f"{self.__class__.__name__}"
            f"(otel_collector_host={self.otel_collector_host},"
            f" otel_collector_port={self.otel_collector_port})"
        )

    async def setup(self, args=(), namespace=None):
        args = await super().setup(args, namespace)
        self.otel_collector_host = args.otel_collector_host
        self.otel_collector_port = args.otel_collector_port
        self.otel_insecure = args.otel_insecure
        self.omit_zero_samples = args.omit_zero_samples
        self.lock = Lock()
        # attribute key -> (attributes, {stat_key: value}) from the latest batch
        self.latest_sample = {}

        endpoint = f"{self.otel_collector_host}:{self.otel_collector_port}"
        export_interval_millis = self.common_args.interval * self.common_args.sink_batch_size * 1000

        resource = Resource.create({"service.name": "vnfs-collector"})
        self.exporter = OTLPMetricExporter(endpoint=endpoint, insecure=self.otel_insecure)
        self.reader = PeriodicExportingMetricReader(
            self.exporter,
            export_interval_millis=export_interval_millis
        )
        self.provider = MeterProvider(resource=resource, metric_readers=[self.reader])
        metrics.set_meter_provider(self.provider)

        self.meter = metrics.get_meter("vnfs-collector")
        self._setup_gauges()

        self.logger.info(f"{self} has been initialized.")

    def _setup_gauges(self):
        """Create observable gauges for each stat key.

        Observable (asynchronous) gauges only export what the callback yields
        on each collection. A synchronous gauge would keep re-exporting the
        last value set for an attribute set, so omitted zeros would show up as
        the previous non-zero value.
        """
        self.gauges = {}
        for stat_key, description in STATKEYS.items():
            gauge = self.meter.create_observable_gauge(
                name=f"vnfs_{stat_key.lower()}",
                callbacks=[partial(self._observe, stat_key)],
                description=description,
            )
            self.gauges[stat_key] = gauge

    def _observe(self, stat_key, options=None):
        with self.lock:
            snapshot = self.latest_sample
        observations = []
        for attributes, values in snapshot.values():
            value = values.get(stat_key)
            if value is None:
                continue
            if self.omit_zero_samples and value == 0:
                continue
            observations.append(Observation(value, attributes))
        return observations

    async def teardown(self):
        if hasattr(self, "provider"):
            self.logger.info("Shutting down OTEL exporter.")
            self.provider.shutdown()

    async def store_samples(self, samples: list):
        # Later rows overwrite earlier ones per attribute set, matching the
        # value the synchronous gauges used to export.
        snapshot = {}
        for data in samples:
            for _, entry in data.iterrows():
                attributes = {
                    "hostname": entry.HOSTNAME,
                    "uid": str(entry.UID),
                    "comm": entry.COMM,
                    "mount": entry.MOUNT,
                    "remote_path": entry.REMOTE_PATH,
                }
                if self.common_args.envs:
                    for env in self.common_args.envs:
                        try:
                            attributes[env.lower()] = entry.TAGS[env]
                        except:
                            attributes[env.lower()] = ""

                attr_key = tuple(sorted(attributes.items()))
                if attr_key not in snapshot:
                    snapshot[attr_key] = (attributes, {})
                values = snapshot[attr_key][1]
                for stat_key in self.gauges:
                    if stat_key in entry:
                        values[stat_key] = entry[stat_key]

        with self.lock:
            self.latest_sample = snapshot
