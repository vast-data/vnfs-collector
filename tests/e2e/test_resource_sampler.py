"""Unit checks for the load-test RSS/CPU sampler (no root / NFS)."""

from __future__ import annotations

import os
import time

from tests.e2e._resource_sampler import ProcessResourceSampler, rss_kb, thread_count


def test_rss_kb_self():
    kb = rss_kb(os.getpid())
    assert kb is not None and kb > 0


def test_thread_count_self():
    assert thread_count(os.getpid()) >= 1


def test_sampler_collects_rss_and_cpu():
    lines = []
    sampler = ProcessResourceSampler(
        targets={"self": os.getpid()},
        interval_sec=0.2,
        line_writer=lines.append,
    )
    sampler.start()
    sampler.start_live_reporting(interval_sec=0.3)
    time.sleep(0.9)
    sampler.stop()
    pts = sampler.samples_for("self")
    assert len(pts) >= 2
    assert all(p.rss_kb > 0 for p in pts)
    summary = sampler.report(title="unit")
    assert summary["self"]["peak_mb"] > 0
    assert any("self=" in line for line in lines)
