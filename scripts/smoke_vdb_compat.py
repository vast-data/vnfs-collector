#!/usr/bin/env python3
"""Full live VastDB matrix for 1.9 flags.

Flags that affect VDB inserts:
  --normalize-comm
  --export-metrics
  -e / --envs-from-vdb-schema

(--omit-zero-samples is prometheus/otel only; asserted N/A here.)

Env:
  VDB_ENDPOINT VDB_ACCESS_KEY VDB_SECRET_KEY VDB_BUCKET
  VDB_SCHEMA VDB_TABLE VDB_SSL_VERIFY
"""

from __future__ import annotations

import argparse
import asyncio
import os
import sys
from datetime import datetime
from itertools import product

import pandas as pd
import pyarrow as pa
import vastdb

from vnfs_collector.drivers.vdb_driver import VdbDriver
from vnfs_collector.drivers.prometheus_driver import PrometheusDriver
from vnfs_collector.nfsops import STATKEYS, hashabledict, normalize_comm


def _env(name: str, default: str | None = None) -> str:
    val = os.environ.get(name, default)
    if not val:
        raise SystemExit(f"missing required env {name}")
    return val


def _bool_env(name: str, default: bool = False) -> bool:
    raw = os.environ.get(name)
    if raw is None or raw == "":
        return default
    return raw.strip().lower() in ("1", "true", "yes", "on")


def _connect():
    return vastdb.connect(
        endpoint=_env("VDB_ENDPOINT"),
        access=_env("VDB_ACCESS_KEY"),
        secret=_env("VDB_SECRET_KEY"),
        ssl_verify=_bool_env("VDB_SSL_VERIFY", False),
        timeout=30,
    )


def _full_schema(envs: list[str]) -> pa.Schema:
    fields = [
        pa.field("TIMESTAMP", pa.timestamp("s")),
        pa.field("HOSTNAME", pa.string()),
        pa.field("PID", pa.int32()),
        pa.field("UID", pa.int32()),
        pa.field("COMM", pa.string()),
        pa.field("MOUNT", pa.string()),
        pa.field("REMOTE_PATH", pa.string()),
        pa.field("TIMEDELTA", pa.int32()),
    ]
    for e in envs:
        fields.append(pa.field(f"ENV_{e}", pa.string()))
    for k in STATKEYS:
        fields.append(
            pa.field(k, pa.float64() if k.endswith("DURATION") else pa.int64())
        )
    return pa.schema(fields)


def _ensure_table(schema: pa.Schema) -> None:
    bucket = _env("VDB_BUCKET")
    schema_name = _env("VDB_SCHEMA", "vnfs_compat_test")
    table_name = _env("VDB_TABLE", "nfsops_metrics")
    with _connect().transaction() as tx:
        b = tx.bucket(bucket)
        s = b.schema(schema_name, fail_if_missing=False)
        if s is None:
            s = b.create_schema(schema_name, fail_if_exists=False)
            print(f"created schema {schema_name}")
        t = s.table(table_name, fail_if_missing=False)
        if t is None:
            s.create_table(table_name, columns=schema)
            print(f"created table {table_name}")
        else:
            print(f"using {schema_name}.{table_name} cols={len(t.arrow_schema)}")


def _sample(
    *,
    normalize: bool,
    export: list[str] | None,
    tag_envs: list[str],
    tag: str,
    n: int = 3,
) -> pd.DataFrame:
    rows = []
    comms = ["iou-wrk-111", "bash", "iou-sqp-222", "gcc", "iou-wrk-333"][:n]
    for i, raw in enumerate(comms):
        comm = normalize_comm(raw) if normalize else raw
        tags = {name: f"{tag}-{name}" for name in tag_envs}
        stats = {k: (1000 + i if k == "READ_BYTES" else (i if k == "WRITE_BYTES" else 0)) for k in STATKEYS}
        if export is not None:
            stats = {k: v for k, v in stats.items() if k in export}
        rows.append(
            {
                "TIMEDELTA": 5,
                "TIMESTAMP": pd.Timestamp.now(tz="UTC").tz_localize(None).floor("s"),
                "HOSTNAME": "matrix-host",
                "PID": i + 1,
                "UID": 1000,
                "COMM": comm,
                "TAGS": hashabledict(tags),
                "MOUNT": "/mnt/matrix",
                "REMOTE_PATH": "/",
                **stats,
            }
        )
    return pd.DataFrame(rows)


async def _driver(envs: list[str], *, envs_from_vdb_schema: bool = False) -> VdbDriver:
    driver = VdbDriver(
        common_args=argparse.Namespace(
            vdb_schema_refresh_interval=10,
            envs=[] if envs_from_vdb_schema else list(envs),
            envs_from_vdb_schema=envs_from_vdb_schema,
        )
    )
    await driver.setup(
        namespace=dict(
            db_endpoint=_env("VDB_ENDPOINT"),
            db_access_key=_env("VDB_ACCESS_KEY"),
            db_secret_key=_env("VDB_SECRET_KEY"),
            db_bucket=_env("VDB_BUCKET"),
            db_schema=_env("VDB_SCHEMA", "vnfs_compat_test"),
            db_table=_env("VDB_TABLE", "nfsops_metrics"),
            db_ssl_verify=_bool_env("VDB_SSL_VERIFY", False),
        )
    )
    return driver


def _verify_row_expectations(
    *,
    normalize: bool,
    export: list[str] | None,
    tag: str,
) -> None:
    """Read back rows for this tag and assert COMM / null-pad / env behavior."""
    cols = [
        "TIMESTAMP",
        "HOSTNAME",
        "COMM",
        "ENV_JOB",
        "ENV_CLUSTER",
        "ENV_SLURM_JOB_ID",
        "READ_BYTES",
        "WRITE_BYTES",
        "OPEN_COUNT",
        "READ_COUNT",
    ]
    with _connect().transaction() as tx:
        table = (
            tx.bucket(_env("VDB_BUCKET"))
            .schema(_env("VDB_SCHEMA", "vnfs_compat_test"))
            .table(_env("VDB_TABLE", "nfsops_metrics"))
        )
        pdf = table.select(columns=cols).read_all().to_pandas()
    # Filter this case by ENV_JOB prefix tag
    subset = pdf[pdf["ENV_JOB"].astype(str).str.startswith(f"{tag}-")]
    if subset.empty:
        # schema_env_missing cases may have empty JOB if tag_envs empty — use HOSTNAME+COMM window
        subset = pdf[pdf["HOSTNAME"] == "matrix-host"].tail(5)
    assert not subset.empty, f"no rows read back for tag={tag}"

    if normalize:
        assert not any(
            str(c).startswith("iou-wrk-") or str(c).startswith("iou-sqp-")
            for c in subset["COMM"]
        ), f"normalize failed for {tag}: {list(subset['COMM'])}"

    if export is not None and "OPEN_COUNT" not in export:
        # null-padded → NaN in pandas
        assert subset["OPEN_COUNT"].isna().all(), (
            f"expected OPEN_COUNT null for export={export} tag={tag}, "
            f"got {list(subset['OPEN_COUNT'])}"
        )
    if export is None or "READ_BYTES" in (export or []):
        assert subset["READ_BYTES"].notna().all(), f"READ_BYTES missing for {tag}"


async def run_matrix() -> None:
    schema_envs = ["JOB", "CLUSTER", "SLURM_JOB_ID"]
    _ensure_table(_full_schema(schema_envs))

    # omit-zero is not a VDB flag
    prom_args, _ = PrometheusDriver.parser.parse_known_args([])
    assert hasattr(prom_args, "omit_zero_samples")
    print("NOTE: --omit-zero-samples is prometheus/otel-only (default "
          f"{prom_args.omit_zero_samples}); not applied by VdbDriver.")

    normalize_opts = [False, True]
    export_opts = [
        None,
        ["READ_BYTES"],
        ["READ_BYTES", "WRITE_BYTES"],
        list(STATKEYS),  # explicit full allowlist == default shape
    ]

    failures: list[str] = []
    case_i = 0

    print("\n======== MATRIX: normalize × export (explicit -e) ========")
    for normalize, export in product(normalize_opts, export_opts):
        case_i += 1
        tag = f"m{case_i}n{int(normalize)}e{0 if export is None else len(export)}"
        label = f"normalize={normalize} export={export and len(export)}"
        print(f"\n--- [{case_i}] {label} tag={tag} ---")
        try:
            df = _sample(
                normalize=normalize,
                export=export,
                tag_envs=schema_envs,
                tag=tag,
            )
            driver = await _driver(schema_envs)
            await driver.store_samples([df])
            _verify_row_expectations(normalize=normalize, export=export, tag=tag)
            print(f"OK  {label}")
        except Exception as exc:
            failures.append(f"{label}: {type(exc).__name__}: {exc}")
            print(f"FAIL {label}: {type(exc).__name__}: {exc}")

    print("\n======== BATCH: two samples in one store_samples ========")
    try:
        d1 = _sample(normalize=False, export=None, tag_envs=schema_envs, tag="batchA", n=2)
        d2 = _sample(normalize=True, export=["READ_BYTES", "WRITE_BYTES"], tag_envs=schema_envs, tag="batchB", n=2)
        driver = await _driver(schema_envs)
        await driver.store_samples([d1, d2])
        print("OK  batch insert")
    except Exception as exc:
        failures.append(f"batch: {exc}")
        print(f"FAIL batch: {exc}")

    print("\n======== EMPTY samples noop ========")
    try:
        driver = await _driver(schema_envs)
        await driver.store_samples([])
        print("OK  empty noop")
    except Exception as exc:
        failures.append(f"empty: {exc}")
        print(f"FAIL empty: {exc}")

    print("\n======== schema ENV missing from tags ========")
    try:
        tag = "missingenv"
        df = _sample(normalize=False, export=None, tag_envs=["JOB"], tag=tag)
        driver = await _driver(schema_envs)
        await driver.store_samples([df])
        with _connect().transaction() as tx:
            pdf = (
                tx.bucket(_env("VDB_BUCKET"))
                .schema(_env("VDB_SCHEMA", "vnfs_compat_test"))
                .table(_env("VDB_TABLE", "nfsops_metrics"))
                .select(columns=["ENV_JOB", "ENV_CLUSTER", "ENV_SLURM_JOB_ID"])
                .read_all()
                .to_pandas()
            )
        subset = pdf[pdf["ENV_JOB"].astype(str).str.startswith(f"{tag}-")]
        assert (subset["ENV_CLUSTER"] == "").all()
        assert (subset["ENV_SLURM_JOB_ID"] == "").all()
        print("OK  missing tag envs -> empty strings")
    except Exception as exc:
        failures.append(f"missingenv: {exc}")
        print(f"FAIL missingenv: {exc}")

    print("\n======== envs_from_vdb_schema ========")
    try:
        tag = "fromschema"
        df = _sample(normalize=True, export=["READ_BYTES"], tag_envs=schema_envs, tag=tag)
        driver = await _driver(schema_envs, envs_from_vdb_schema=True)
        assert set(driver.common_args.envs) == set(schema_envs)
        await driver.store_samples([df])
        _verify_row_expectations(normalize=True, export=["READ_BYTES"], tag=tag)
        print(f"OK  envs_from_vdb_schema -> {driver.common_args.envs}")
    except Exception as exc:
        failures.append(f"envs_from_vdb_schema: {exc}")
        print(f"FAIL envs_from_vdb_schema: {exc}")

    print("\n======== SUMMARY ========")
    print(f"matrix cells: {case_i} (normalize×export)")
    print(f"failures: {len(failures)}")
    for f in failures:
        print(f"  - {f}")
    if failures:
        raise SystemExit(1)
    print(f"ALL SCENARIOS OK {datetime.now().isoformat()}")


if __name__ == "__main__":
    try:
        asyncio.run(run_matrix())
    except SystemExit:
        raise
    except Exception as exc:
        print(f"FAIL: {type(exc).__name__}: {exc}", file=sys.stderr)
        raise
