"""Unit checks for customer-like COMM naming (no root / NFS)."""

from tests.e2e.test_load import _STABLE_COMMS, _worker_comm


def test_worker_comm_pool_is_mostly_iou_wrk():
    n = 2800
    names = [_worker_comm(i, n) for i in range(n)]
    iou_wrk = sum(1 for c in names if c.startswith("iou-wrk-"))
    iou_sqp = sum(1 for c in names if c.startswith("iou-sqp-"))
    stable = sum(1 for c in names if c in _STABLE_COMMS)
    assert iou_wrk > 0.85 * n
    assert iou_sqp > 0
    assert stable > 0
    # Stable names intentionally collide; iou-* slots stay unique.
    assert len(set(names)) > 0.9 * n


def test_worker_comm_fits_task_comm_len():
    for i in range(0, 100000, 997):
        assert len(_worker_comm(i, 50000).encode()) <= 15
