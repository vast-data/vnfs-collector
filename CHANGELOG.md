# CHANGELOG

## Version 1.10
* added `--squash-fields` (any of `MOUNT`, `PID`, `COMM`, `TAGS`, `UID`, `REMOTE_PATH`; default `PID`)
  to remove fields from the stats grouping key.
* `--squash-pid` is deprecated and ignored - use `--squash-fields` instead.
* The default stats grouping includes: `["MOUNT", "COMM", "TAGS", "UID", "REMOTE_PATH"]`

**Upgrade note:** Stats are now grouped by `UID` and `REMOTE_PATH` by default.
To restore the previous default aggregation use `--squash-fields PID,UID,REMOTE_PATH`.

## Version 1.9
**Upgrade note:** Prometheus and OTEL sinks now omit zero-valued samples by
default (`--omit-zero-samples`, default true).
* cut busy-node CPU/memory: BPF counts key is tgid-only. MountsMap is keyed by mount
  namespace, re-reads each namespace's mountinfo at most once per collection
  pass and remembers unresolvable mounts for the rest of the pass; tagged execs
  record only the mount namespace link (mountinfo is read once per new
  namespace); collect_stats sums map entries straight into output rows
* added `--normalize-comm` (default false): when enabled, collapses
  `iou-wrk-<pid>` / `iou-sqp-<pid>` COMMs for all sinks (reduces series/row
  cardinality; especially useful for Prometheus labels)
* added `--omit-zero-samples` (default true) on the Prometheus and OTEL
  drivers: zero-value samples are omitted. The OTEL driver now uses observable
  gauges, so each export carries only the latest batch (label sets missing from
  it are no longer re-exported with their last value)
* added `--export-metrics`: optional STATKEYS allowlist so only selected
  metrics are exported (unset = all metrics, upgrade-compatible)
* Prometheus sink builds one gauge family per metric instead of one family
  per sample
* VDB sink no longer prints vastdb's `INFO ... VAST version` line on every
  insert (vastdb INFO logs are shown only with `--debug`)

## Version 1.8
* raised default BPF `counts` map size to 65536 and added `--counts-map-size`
  so busy nodes can avoid ENOSPC.
* on counts batch-drain ENOSPC, fall back to items()+clear() for that interval
  (log a warning) instead of exiting the collector

## Version 1.7
* updated grafana slurm dashboard and recording rules examples

## Version 1.6
* fixed per-mount stats when multiple mounts share the same fsid
* Added offline make target for pkg install without internet access
* few fixes to wrong ebpf kprobes
* add TruffleHog scanning
* fixed wrong perms for nfsops.yaml file
* support python >3.12
* fixed support for tag-filters when envs come from vdb schema

## Version 1.5
* fixed prometheus sink driver to present the latest sample as read-only
  and not clear it, causing misses for additional scrapes
* added otel sink driver
* added support for sink-batch-size to allow different intervals for stats
  collection and sink store
* added support for kernel >= 6.17
* Add example prometheus/grafana dashboard for a slurm environment
* fix infinite loop when bpf attach fails
* fix debian pkg install after remove
* minor code/unittests fixes

## Version 1.4
* deprecate vdb argument `--db-tenant`
* remove vdb argument `--db-bucket` default value - make it mandatory for vdb driver

## Version 1.3
* rename package to vnfs-collector
* github hosting (public repo)
* spdx license statements
* minor logging fixes

## Version 1.2
* Added `--db-tenant` flag to specify the tenant for the vdb driver. Default options for `db-bucket`, `db-schema` and `db-table`
* Support env variables from VDB schema (ORION-199045).
* Added timedelta column to vdb schema and updated schema types
* Require python >= 3.9
* README updates
* Various fixes around versioning, argument parsing and installation

## Version 1.1
* various bug fixes in the collector ebpf
* Fix some naming/documentation related to prometheus exporter
* added k8s daemonset deployment
* fix mount resolution (again)
* args parsing fixes

## Version 1.0
* Initial release
