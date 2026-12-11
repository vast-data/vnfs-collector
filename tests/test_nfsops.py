import datetime

import pandas as pd
import pytest
from unittest.mock import patch, MagicMock
from vnfs_collector.nfsops import (
    group_stats,
    filter_stats,
    anonymize_stats,
    normalize_comm,
    resolve_export_metrics,
    MountInfo,
    MountsMap,
    PidEnvMap,
    MaintenanceScheduler,
    StatsCollector,
)
from tests.conftest import ROOT

import pandas.testing as pdt


@staticmethod
def _ns_by_pid(pid):
    """Deterministic ns key per pid for unit tests (avoids real /proc ns)."""
    return f"ns:{pid}"


def test_group_stats_by_comm(data):
    # pid is squashed. TAGS not included in grouping for testing purposes
    grouped_by_comm = group_stats(data, ["MOUNT", "COMM"])
    total_readdr_duration = data.READDIR_DURATION.sum()

    assert len(grouped_by_comm) == 2
    first_row = grouped_by_comm.iloc[0]
    second_row = grouped_by_comm.iloc[1]

    assert first_row.PID == 2
    assert second_row.PID == 2
    assert first_row.MOUNT == second_row.MOUNT == "/mnt"
    assert first_row.COMM == "bash"
    assert second_row.COMM == "ls"

    assert first_row.OPEN_COUNT == 1
    assert second_row.OPEN_COUNT == 5
    # Only 1 raw is grouped by 'bash' comm.
    assert first_row.READDIR_DURATION == 0.000100742
    # Rest of raws are grouped by 'ls' comm.
    # We can calculate the duration by subtracting the first row duration from total duration.
    assert (
        second_row.READDIR_DURATION
        == total_readdr_duration - first_row.READDIR_DURATION
    )


def test_group_stats_by_pid(data):
    # We have 2 different pids in test data. 2 with value 1 and 2 with value 2.
    # TAGS not included in grouping for testing purposes
    grouped_by_comm = group_stats(data, ["MOUNT", "PID"])
    total_readdr_duration = data.READDIR_DURATION.sum()
    assert len(grouped_by_comm) == 2
    first_row = grouped_by_comm.iloc[0]
    second_row = grouped_by_comm.iloc[1]

    assert first_row.PID == 1
    assert second_row.PID == 2
    assert first_row.MOUNT == second_row.MOUNT == "/mnt"
    assert first_row.COMM == "ls"
    assert second_row.COMM == "ls"

    assert first_row.OPEN_COUNT == 4
    assert second_row.OPEN_COUNT == 2

    assert first_row.READDIR_DURATION == 0.0016027250000000002
    assert second_row.READDIR_DURATION == 0.000201484


def test_filter_stats_any(data):
    """Test at least one of the tags is present in the row"""
    filtered = filter_stats(data, filter_tags=["FOO"], filter_condition="any")
    assert len(filtered) == 4
    pdt.assert_frame_equal(data, filtered)

    filtered = filter_stats(data, filter_tags=["JOB"], filter_condition="any")
    assert len(filtered) == 2

    filtered = filter_stats(data, filter_tags=["TAR"], filter_condition="any")
    assert len(filtered) == 1


def test_filter_stats_all(data):
    """Test all the tags are present in the row"""
    filtered = filter_stats(data, filter_tags=["FOO"], filter_condition="all")
    assert len(filtered) == 4
    pdt.assert_frame_equal(data, filtered)

    filtered = filter_stats(data, filter_tags=["FOO", "JOB"], filter_condition="all")
    assert len(filtered) == 2

    filtered = filter_stats(data, filter_tags=["FOO", "TAR"], filter_condition="all")
    assert len(filtered) == 1

    # No rows with such combination of tags
    filtered = filter_stats(data, filter_tags=["TAR", "JOB"], filter_condition="all")
    assert len(filtered) == 0


@pytest.mark.parametrize("remote_path", ["/", "/mnt", "/mnt/test"])
@pytest.mark.parametrize(
    "addr",
    [
        "::",
        "[::]",
        "172.17.0.2",
        "[2001::1]",
        "mydomain",
        "mydomain.com",
        "mydomain.com:8080",
    ],
)
def test_remote_path(addr, remote_path):
    # Test with a standard device string
    mount_info = MountInfo("/mnt/test", f"{addr}:{remote_path}")
    assert mount_info.remote_path == remote_path


@patch.object(MountsMap, "_read_ns", _ns_by_pid)
@patch.object(MountsMap, "get_mountinfo", MagicMock(return_value=f"{ROOT}/data/mounts_self"))
def test_refresh_map_mountinfo():
    mounts_map = MountsMap()
    mounts_map.refresh_map_mountinfo("self")
    by_mnt_id = mounts_map.pid_maps["self"]["by_mnt_id"]
    by_devt = mounts_map.pid_maps["self"]["by_devt"]
    assert len(by_mnt_id) == 2
    assert len(by_devt) == 2
    assert "2585" in by_mnt_id
    assert "446" in by_mnt_id
    assert "0:321" in by_devt
    assert "0:69" in by_devt
    assert by_mnt_id["2585"].mountpoint == "/mnt/test"
    assert by_mnt_id["446"].mountpoint == "/mnt/test2"
    assert by_devt["0:321"].device == "172.17.0.3:/"
    assert by_devt["0:69"].device == "172.17.0.2:/"


@patch.object(MountsMap, "_read_ns", _ns_by_pid)
@patch.object(MountsMap, "get_mountinfo", MagicMock(return_value=f"{ROOT}/data/mounts_self"))
def test_get_mountpoint_ignores_mnt_id_when_segmentation_disabled():
    mounts_map = MountsMap(mnt_id_segmentation=False)
    assert mounts_map.get_mountpoint(2585, 999, "self") is None
    mount_info = mounts_map.get_mountpoint(2585, 321, "self")
    assert mount_info.mountpoint == "/mnt/test"


@patch.object(MountsMap, "_read_ns", _ns_by_pid)
@patch.object(MountsMap, "get_mountinfo", MagicMock(return_value=f"{ROOT}/data/mounts_self"))
def test_get_mountpoint_sbdev_fallback():
    mounts_map = MountsMap()
    mount_info1 = mounts_map.get_mountpoint(0, 321, "self")
    mount_info2 = mounts_map.get_mountpoint(0, 69, "self")

    assert mount_info1.mountpoint == "/mnt/test"
    assert mount_info1.device == "172.17.0.3:/"
    assert mount_info2.mountpoint == "/mnt/test2"
    assert mount_info2.device == "172.17.0.2:/"


def _mountinfo_side_effect(pid):
    if pid == "self":
        return f"{ROOT}/data/mounts_self"
    elif pid == "162148":
        return f"{ROOT}/data/mounts_162148"
    elif pid == "162149":
        return f"{ROOT}/data/mounts_162149"
    raise NotImplementedError()


@patch.object(MountsMap, "_read_ns", _ns_by_pid)
@patch.object(MountsMap, "get_mountinfo", side_effect=_mountinfo_side_effect)
def test_get_mount_info_from_different_mountinfo_files(*_):
    mounts_map = MountsMap()
    mount_info = mounts_map.get_mountpoint(2585, 321, "self")
    assert mount_info.remote_path == "/"
    assert mount_info.mountpoint == "/mnt/test"
    assert set(mounts_map.pid_maps["self"]["by_mnt_id"]) == {'2585', '446'}
    assert set(mounts_map.pid_maps["self"]["by_devt"]) == {'0:321', '0:69'}

    # Doesn't exist in mounts_self file (sbdev-only lookup misses too)
    mount_info = mounts_map.get_mountpoint(0, 420, "self")
    assert mount_info is None
    assert set(mounts_map.pid_maps["self"]["by_mnt_id"]) == {'2585', '446'}

    mount_info = mounts_map.get_mountpoint(3518, 420, "162148")
    assert mount_info.remote_path == "/remote"
    assert mount_info.mountpoint == "/mnt/mydir"
    assert set(mounts_map.pid_maps["162148"]["by_mnt_id"]) == {'3518'}
    assert "162149" not in mounts_map.pid_maps

    # Same mnt_id/devt, different mount namespace -> separate ns tables
    mount_info = mounts_map.get_mountpoint(3518, 420, "162149")
    assert mount_info.remote_path == "/remote"
    assert mount_info.mountpoint == "/mnt/mydir2"
    assert mounts_map.pid_maps["162148"]["by_mnt_id"]["3518"].mountpoint == "/mnt/mydir"
    assert mounts_map.pid_maps["162149"]["by_mnt_id"]["3518"].mountpoint == "/mnt/mydir2"


@patch.object(MountsMap, "_read_ns", _ns_by_pid)
@patch.object(MountsMap, "get_mountinfo", side_effect=_mountinfo_side_effect)
def test_mounts_map_purge_stale_pids(*_):
    from pathlib import Path

    mounts_map = MountsMap()
    mounts_map.get_mountpoint(3518, 420, "162148")
    assert "162148" in mounts_map.pid_maps
    assert "ns:162148" in mounts_map.ns_maps

    real_exists = Path.exists

    def exists(self):
        if str(self) == "/proc/162148":
            return False
        return real_exists(self)

    with patch.object(Path, "exists", exists):
        mounts_map.purge_stale_pids()

    assert "162148" not in mounts_map.pid_to_ns
    assert "162148" not in mounts_map.pid_maps
    assert "ns:162148" not in mounts_map.ns_maps
    assert "self" in mounts_map.pid_maps


@patch.object(MountsMap, "_read_ns", _ns_by_pid)
@patch.object(MountsMap, "get_mountinfo", MagicMock(return_value=f"{ROOT}/data/mounts_self"))
def test_get_mountpoint_dead_pid_uses_cached_self_without_reread():
    mounts_map = MountsMap()
    # Prime self cache
    assert mounts_map.get_mountpoint(2585, 321, "self") is not None
    refreshes = {"n": 0}
    real_refresh = mounts_map.refresh_map_mountinfo

    def counted(pid="self"):
        refreshes["n"] += 1
        return real_refresh(pid)

    mounts_map.refresh_map_mountinfo = counted

    def ns_dead_or_self(self, pid):
        if str(pid) == "self":
            return "ns:self"
        return None  # dead / unknown

    with patch.object(MountsMap, "_ns_key_for_pid", ns_dead_or_self):
        for _ in range(100):
            mi = mounts_map.get_mountpoint(2585, 321, "999999")
            assert mi is not None
            assert mi.mountpoint == "/mnt/test"

    # Must not re-read self mountinfo on every dead-pid miss
    assert refreshes["n"] == 0


def test_maintenance_scheduler_purges_mounts_without_env_tracer():
    from pathlib import Path

    mounts_map = MountsMap()
    mounts_map.ns_maps["ns:162148"] = {"by_mnt_id": {}, "by_devt": {}}
    mounts_map.pid_to_ns["162148"] = "ns:162148"
    pid_env_map = PidEnvMap(mounts_map=mounts_map, vaccum_interval=60)
    scheduler = MaintenanceScheduler(
        mounts_map=mounts_map,
        pid_env_map=pid_env_map,
        vaccum_interval=60,
        env_tracer=None,
    )

    real_exists = Path.exists

    def exists(self):
        if str(self) == "/proc/162148":
            return False
        return real_exists(self)

    with patch.object(Path, "exists", exists):
        scheduler._purge_mounts_if_needed()
        assert "162148" in mounts_map.pid_to_ns

        scheduler._mounts_start = datetime.datetime.now() - datetime.timedelta(seconds=61)
        scheduler._purge_mounts_if_needed()

    assert "162148" not in mounts_map.pid_to_ns
    assert "ns:162148" not in mounts_map.ns_maps


def test_pid_env_map_insert_reads_mountinfo_once_per_ns():
    mounts_map = MountsMap()
    pid_env_map = PidEnvMap(mounts_map=mounts_map, vaccum_interval=60)
    ns = {"42": "ns:A", "43": "ns:A", "44": "ns:B"}
    with patch.object(MountsMap, "_read_ns", staticmethod(lambda pid: ns.get(str(pid)))), \
         patch.object(mounts_map, "refresh_map_mountinfo") as refresh:
        refresh.side_effect = lambda pid: mounts_map.ns_maps.setdefault(
            ns[str(pid)], {"by_mnt_id": {}, "by_devt": {}}
        )
        pid_env_map.insert(42, {"JOB": "1"})
        pid_env_map.insert(43, {"JOB": "1"})
        pid_env_map.insert(44, {"JOB": "2"})
    assert [c.args[0] for c in refresh.call_args_list] == ["42", "44"]
    assert mounts_map.pid_to_ns == {"42": "ns:A", "43": "ns:A", "44": "ns:B"}
    assert pid_env_map.pidmap["42"] == {"JOB": "1"}


@patch.object(MountsMap, "_read_ns", _ns_by_pid)
@patch.object(MountsMap, "get_mountinfo", side_effect=_mountinfo_side_effect)
def test_dead_tagged_pid_resolves_in_exec_time_ns(*_):
    mounts_map = MountsMap()
    mounts_map.note_pid(162148)  # exec event while the process is alive

    # Process exits: its ns link can no longer be read.
    with patch.object(MountsMap, "_read_ns", staticmethod(
        lambda pid: "ns:self" if pid == "self" else None
    )):
        mount_info = mounts_map.get_mountpoint(3518, 420, 162148)
    assert mount_info.mountpoint == "/mnt/mydir"


@patch.object(MountsMap, "get_mountinfo", side_effect=_mountinfo_side_effect)
def test_reused_pid_does_not_overwrite_other_ns_table(*_):
    ns = {"self": "ns:self", "162148": "ns:A"}
    with patch.object(MountsMap, "_read_ns", staticmethod(lambda pid: ns.get(str(pid)))):
        mounts_map = MountsMap()
        assert mounts_map.get_mountpoint(3518, 420, 162148).mountpoint == "/mnt/mydir"
        table_a = mounts_map.ns_maps["ns:A"]

        # pid 162148 exits and the number is reused in another mount ns.
        ns["162148"] = "ns:B"
        mounts_map.begin_pass()
        mounts_map.refresh_map_mountinfo(162148)

    assert mounts_map.ns_maps["ns:A"] is table_a
    assert "ns:B" in mounts_map.ns_maps
    assert mounts_map.pid_to_ns["162148"] == "ns:B"


@patch.object(MountsMap, "_read_ns", _ns_by_pid)
@patch.object(MountsMap, "get_mountinfo", MagicMock(return_value=f"{ROOT}/data/mounts_self"))
@patch("vnfs_collector.nfsops.logger")
def test_unresolved_dead_pid_rereads_self_once_per_pass(mock_logger):
    mounts_map = MountsMap()
    real_refresh = mounts_map.refresh_map_mountinfo
    calls = []

    def counted(pid="self"):
        calls.append(str(pid))
        return real_refresh(pid)

    mounts_map.refresh_map_mountinfo = counted
    dead = staticmethod(lambda pid: "ns:self" if pid == "self" else None)
    with patch.object(MountsMap, "_read_ns", dead):
        mounts_map.begin_pass()
        for pid in range(1000, 1100):
            assert mounts_map.get_mountpoint(7777, 999, pid) is None
        assert calls == ["self"]
        assert mock_logger.warning.call_count == 1

        mounts_map.begin_pass()
        assert mounts_map.get_mountpoint(7777, 999, 2000) is None
        assert calls == ["self", "self"]


@patch.object(MountsMap, "_read_ns", _ns_by_pid)
@patch.object(MountsMap, "get_mountinfo", side_effect=_mountinfo_side_effect)
def test_live_ns_miss_rereads_mountinfo_once_per_pass(*_):
    mounts_map = MountsMap()
    mounts_map.begin_pass()
    assert mounts_map.get_mountpoint(3518, 420, 162148) is not None
    with patch.object(mounts_map, "refresh_map_mountinfo",
                      wraps=mounts_map.refresh_map_mountinfo) as refresh:
        for _ in range(50):
            mounts_map.get_mountpoint(9999, 999, 162148)
        assert refresh.call_count == 1  # self ns only; ns:162148 already re-read
        mounts_map.begin_pass()
        mounts_map.get_mountpoint(9999, 999, 162148)
        assert refresh.call_count == 3


@patch.object(MountsMap, "_read_ns", _ns_by_pid)
@patch.object(MountsMap, "get_mountinfo", side_effect=_mountinfo_side_effect)
def test_pids_in_one_ns_share_a_single_table(*_):
    ns = {"self": "ns:self", "162148": "ns:A", "162149": "ns:A"}
    with patch.object(MountsMap, "_read_ns", staticmethod(lambda pid: ns.get(str(pid)))):
        mounts_map = MountsMap()
        mounts_map.get_mountpoint(3518, 420, 162148)
        with patch.object(mounts_map, "refresh_map_mountinfo") as refresh:
            assert mounts_map.get_mountpoint(3518, 420, 162149).mountpoint == "/mnt/mydir"
            refresh.assert_not_called()
    assert set(mounts_map.ns_maps) == {"ns:self", "ns:A"}
    assert mounts_map.pid_maps["162148"] is mounts_map.pid_maps["162149"]


def test_note_pid_of_exited_process_is_noop():
    mounts_map = MountsMap()
    before = dict(mounts_map.ns_maps)
    with patch.object(MountsMap, "_read_ns", staticmethod(lambda pid: None)), \
         patch.object(mounts_map, "refresh_map_mountinfo") as refresh:
        mounts_map.note_pid(4242)
    refresh.assert_not_called()
    assert "4242" not in mounts_map.pid_to_ns
    assert mounts_map.ns_maps == before


def test_unreadable_mountinfo_does_not_create_empty_table():
    mounts_map = MountsMap()
    before = dict(mounts_map.ns_maps)
    with patch.object(MountsMap, "_read_ns", staticmethod(lambda pid: "ns:gone")), \
         patch.object(MountsMap, "get_mountinfo", return_value="/nonexistent/mountinfo"):
        assert mounts_map.refresh_map_mountinfo(4242) is None
    assert mounts_map.ns_maps == before
    assert "4242" not in mounts_map.pid_to_ns


def test_reused_live_pid_resolves_in_its_current_ns(tmp_path):
    ns_b_mountinfo = tmp_path / "mounts_reused"
    ns_b_mountinfo.write_text(
        "4000 30 0:421 / /scratch rw,relatime - nfs4 172.17.0.6:/b rw,vers=4.2\n"
    )
    files = {
        "self": f"{ROOT}/data/mounts_self",
        "162148": f"{ROOT}/data/mounts_162148",
    }
    ns = {"self": "ns:self", "162148": "ns:A"}
    with patch.object(MountsMap, "_read_ns", staticmethod(lambda pid: ns.get(str(pid)))), \
         patch.object(MountsMap, "get_mountinfo", lambda self, pid: files[str(pid)]):
        mounts_map = MountsMap()
        mounts_map.begin_pass()
        assert mounts_map.get_mountpoint(3518, 420, 162148).mountpoint == "/mnt/mydir"
        table_a = mounts_map.ns_maps["ns:A"]

        # pid exits; the number is reused by a process in ns B before the vacuum.
        ns["162148"] = "ns:B"
        files["162148"] = str(ns_b_mountinfo)
        mounts_map.begin_pass()
        assert mounts_map.get_mountpoint(4000, 421, 162148).mountpoint == "/scratch"

    assert mounts_map.pid_to_ns["162148"] == "ns:B"
    assert mounts_map.ns_maps["ns:A"] is table_a
    assert table_a["by_mnt_id"]["3518"].mountpoint == "/mnt/mydir"


@patch.object(MountsMap, "get_mountinfo", side_effect=_mountinfo_side_effect)
def test_purge_keeps_shared_ns_table_while_a_member_is_alive(*_):
    from pathlib import Path

    ns = {"self": "ns:self", "162148": "ns:A", "162149": "ns:A"}
    with patch.object(MountsMap, "_read_ns", staticmethod(lambda pid: ns.get(str(pid)))):
        mounts_map = MountsMap()
        mounts_map.note_pid(162148)
        mounts_map.note_pid(162149)

    alive = {"/proc/162149"}
    real_exists = Path.exists

    def exists(self):
        if str(self).startswith("/proc/1621"):
            return str(self) in alive
        return real_exists(self)

    with patch.object(Path, "exists", exists):
        mounts_map.purge_stale_pids()
        assert "ns:A" in mounts_map.ns_maps
        assert set(mounts_map.pid_to_ns) == {"162149"}

        alive.clear()
        mounts_map.purge_stale_pids()
    assert "ns:A" not in mounts_map.ns_maps
    assert "ns:self" in mounts_map.ns_maps


def test_pid_env_map_vaccum_does_not_purge_mounts():
    mounts_map = MountsMap()
    mounts_map.ns_maps["ns:162148"] = {"by_mnt_id": {}, "by_devt": {}}
    mounts_map.pid_to_ns["162148"] = "ns:162148"
    pid_env_map = PidEnvMap(mounts_map=mounts_map, vaccum_interval=60)
    pid_env_map.pidmap["162148"] = {"JOBID": "1"}

    with patch.object(mounts_map, "purge_stale_pids") as purge:
        with patch("vnfs_collector.nfsops.Path") as mock_path:
            mock_path.return_value.exists.return_value = False
            pid_env_map.vaccum()
        purge.assert_not_called()
    assert "162148" not in pid_env_map.pidmap


def test_normalize_comm_iou_workers():
    assert normalize_comm("iou-wrk-12345") == "iou-wrk"
    assert normalize_comm("iou-sqp-99") == "iou-sqp"
    assert normalize_comm("python3") == "python3"
    assert normalize_comm("iou-wrk-foo") == "iou-wrk-foo"


def test_resolve_export_metrics():
    assert resolve_export_metrics(None) is None
    assert resolve_export_metrics(["READ_BYTES", "vnfs_WRITE_BYTES"]) == [
        "READ_BYTES",
        "WRITE_BYTES",
    ]
    with pytest.raises(ValueError):
        resolve_export_metrics(["NOT_A_METRIC"])


@patch("vnfs_collector.nfsops.BPF")
def test_stats_collector_attach_respects_flags(mock_bpf):
    from vnfs_collector.nfsops import StatsCollector

    mock_bpf.get_kprobe_functions.return_value = []
    bpf = mock_bpf.return_value
    collector = StatsCollector(
        MagicMock(),
        bpf,
        MagicMock(),
        MagicMock(),
        use_mnt_id_attribution=False,
        track_lookup_access=False,
    )
    collector.attach()

    attached = [c.kwargs["event"] for c in bpf.attach_kprobe.call_args_list]
    assert "nfs_do_access" not in attached
    assert "nfs_lookup_revalidate" not in attached
    assert "security_path_mkdir" not in attached
    assert "nfs_file_read" in attached


def test_anonymize_valid_fields(data):
    data_copy = data.copy(deep=True)
    anon_fields = ["MOUNT", "COMM", "TAGS"]
    result = anonymize_stats(data_copy, anon_fields)
    pdt.assert_series_equal(
        result.MOUNT, pd.Series(["--", "--", "--", "--"], name="MOUNT")
    )
    pdt.assert_series_equal(
        result.COMM, pd.Series(["--", "--", "--", "--"], name="COMM")
    )
    pdt.assert_series_equal(
        result.TAGS,
        pd.Series(
            [
                {"FOO": "--", "JOB": "--"},
                {"FOO": "--", "TAR": "--"},
                {"FOO": "--"},
                {"FOO": "--", "JOB": "--"},
            ],
            name="TAGS",
        ),
    )


def _make_stats_collector(batch_ops, counts_map_size=None):
    from vnfs_collector.nfsops import GROUP_FIELDS, resolve_group_fields

    collector = StatsCollector.__new__(StatsCollector)
    collector.batch_ops = batch_ops
    collector.counts_map_size = counts_map_size
    collector.group_fields = resolve_group_fields()
    collector.key_mask = tuple(f in collector.group_fields for f in GROUP_FIELDS)
    return collector


def test_drain_counts_batch_ops_success():
    collector = _make_stats_collector(batch_ops=True)
    counts = MagicMock()
    counts.items_lookup_and_delete_batch.return_value = [("k", "v")]
    assert collector._drain_counts(counts) == [("k", "v")]
    counts.items.assert_not_called()
    counts.clear.assert_not_called()


@patch("vnfs_collector.nfsops.logger")
def test_drain_counts_enospc_falls_back(mock_logger):
    collector = _make_stats_collector(batch_ops=True)
    counts = MagicMock()
    counts.items_lookup_and_delete_batch.side_effect = Exception(
        "BPF_MAP_LOOKUP_AND_DELETE_BATCH has failed: No space left on device"
    )
    counts.items.return_value = [("k2", "v2")]
    assert collector._drain_counts(counts) == [("k2", "v2")]
    counts.clear.assert_called_once()
    assert mock_logger.warning.called
    assert "falling back to items()+clear()" in mock_logger.warning.call_args[0][0]


def test_drain_counts_non_enospc_reraises():
    collector = _make_stats_collector(batch_ops=True)
    counts = MagicMock()
    counts.items_lookup_and_delete_batch.side_effect = Exception("other failure")
    with pytest.raises(Exception, match="other failure"):
        collector._drain_counts(counts)


def test_drain_counts_without_batch_ops():
    collector = _make_stats_collector(batch_ops=False)
    counts = MagicMock()
    counts.items.return_value = [("k", "v")]
    assert collector._drain_counts(counts) == [("k", "v")]
    counts.items_lookup_and_delete_batch.assert_not_called()
    counts.clear.assert_called_once()


def test_consume_counts_drops_reads_and_clears():
    collector = _make_stats_collector(batch_ops=True, counts_map_size=32)
    drops_tbl = MagicMock()
    drops_tbl.items.return_value = [(0, 7)]
    collector.b = MagicMock()
    collector.b.get_table.return_value = drops_tbl
    assert collector._consume_counts_drops() == 7
    drops_tbl.clear.assert_called_once()


@patch("vnfs_collector.nfsops.logger")
def test_collect_stats_warns_only_when_drops(mock_logger):
    collector = _make_stats_collector(batch_ops=True, counts_map_size=2)
    collector.b = MagicMock()
    collector.hostname = "host"
    collector.pid_env_map = MagicMock()
    collector.mounts_map = MagicMock()

    counts = MagicMock()
    counts.items_lookup_and_delete_batch.return_value = []
    drops_tbl = MagicMock()
    drops_tbl.items.return_value = [(0, 3)]
    collector.b.get_table.side_effect = (
        lambda name: counts if name == "counts" else drops_tbl
    )

    # Empty drain, but BPF reported 3 failed inserts.
    df = collector.collect_stats(interval=1)
    assert df.empty
    assert mock_logger.warning.called
    assert "dropped %d" in mock_logger.warning.call_args[0][0]
    assert mock_logger.warning.call_args[0][1] == 3
    drops_tbl.clear.assert_called_once()
