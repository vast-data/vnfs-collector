"""E2E / load suite config.

Run explicitly::

  sudo VNFS_E2E=1 venv/bin/pytest tests/e2e -m "e2e or load" -v -s
"""

from __future__ import annotations

import pytest


def pytest_configure(config):
    config.addinivalue_line(
        "markers",
        "e2e: privileged end-to-end tests (real BPF + loopback NFS); "
        "skipped unless VNFS_E2E=1",
    )
    config.addinivalue_line(
        "markers",
        "load: privileged multi-mount load / resource baseline tests; "
        "skipped unless VNFS_E2E=1",
    )
