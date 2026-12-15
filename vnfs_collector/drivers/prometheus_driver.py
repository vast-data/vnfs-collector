# SPDX-License-Identifier: Apache-2.0
# Copyright (c) 2025 Vast Data Ltd.

import os
import argparse
from threading import Lock
import pandas as pd

os.environ['PROMETHEUS_DISABLE_CREATED_SERIES'] = "1"

import prometheus_client as prom
try:
    from prometheus_client.registry import Collector
except:
    from prometheus_client.registry import CollectorRegistry as Collector
from prometheus_client.core import GaugeMetricFamily

from vnfs_collector.drivers.base import DriverBase
from vnfs_collector.nfsops import STATKEYS, group_stats, resolve_group_fields
from vnfs_collector.utils import maybe_bool_parse


class PrometheusDriver(DriverBase, Collector):
    parser = argparse.ArgumentParser(add_help=False)
    parser.add_argument(
        "--prom-exporter-host", default="::",
        help="Prometheus exporter host."
    )
    parser.add_argument(
        "--prom-exporter-port", default=9000, type=int,
        help="Prometheus exporter port."
    )
    parser.add_argument(
        "--omit-zero-samples", type=maybe_bool_parse, default=True,
        help="Omit zero-valued Prometheus samples."
    )

    def __str__(self):
        return (
            f"{self.__class__.__name__}"
            f"(prom_exporter_host={self.prom_exporter_host},"
            f" prom_exporter_port={self.prom_exporter_port})"
        )

    async def setup(self, args=(), namespace=None):
        args = await super().setup(args, namespace)
        self.lock = Lock()
        self.prom_exporter_host = args.prom_exporter_host
        self.prom_exporter_port = args.prom_exporter_port
        self.omit_zero_samples = args.omit_zero_samples
        # Prometheus labels carry no PID, so PID is always squashed here.
        prom_squash = set(getattr(self.common_args, "squash_fields", None) or ()) | {"PID"}
        self.group_fields = resolve_group_fields(squash_fields=prom_squash)
        self.latest_sample = None

        prom.REGISTRY.unregister(prom.PROCESS_COLLECTOR)
        prom.REGISTRY.unregister(prom.PLATFORM_COLLECTOR)
        prom.REGISTRY.unregister(prom.GC_COLLECTOR)
        prom.REGISTRY.register(self)
        exporter = prom.start_http_server(port=self.prom_exporter_port, addr=self.prom_exporter_host)
        if exporter:
            self.exporter = exporter[0]
        self.logger.info(f"{self} has been initialized.")

    async def teardown(self):
        if hasattr(self, "exporter"):
            self.logger.info("Shutting down Prometheus exporter.")
            self.exporter.shutdown()

    async def store_samples(self, samples: list):
        with self.lock:
            if not samples:
                self.latest_sample = None
                return

            # Concatenate all samples in the batch
            combined = pd.concat(samples, ignore_index=True)

            self.latest_sample = group_stats(combined, self.group_fields)

    def collect(self):
        with self.lock:
            if self.latest_sample is None:
                return
            data = self.latest_sample

        self.logger.debug(f"Found last sample")
        metric_names = [s for s in STATKEYS.keys() if s in data.columns]
        families = {}
        label_names = None

        for _, entry in data.iterrows():
            labels_kwargs = {
                "HOSTNAME": entry.HOSTNAME,
                "UID": str(entry.UID),
                "COMM": entry.COMM,
                "MOUNT": entry.MOUNT,
                "REMOTE_PATH": entry.REMOTE_PATH,
            }
            if self.common_args.envs:
                for env in self.common_args.envs:
                    try:
                        labels_kwargs.update({env: entry.TAGS[env]})
                    except Exception:
                        labels_kwargs.update({env: ""})
            if label_names is None:
                label_names = list(labels_kwargs.keys())
            label_values = [str(labels_kwargs[k]) for k in label_names]
            for s in metric_names:
                value = entry[s]
                if self.omit_zero_samples and value == 0:
                    continue
                fam = families.get(s)
                if fam is None:
                    fam = GaugeMetricFamily(
                        "vnfs_" + s, "vnfs_" + STATKEYS[s], labels=label_names
                    )
                    families[s] = fam
                fam.add_metric(label_values, value)

        for s in metric_names:
            fam = families.get(s)
            if fam is not None:
                yield fam
