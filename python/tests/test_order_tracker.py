import sys, pathlib, pytest
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from executor.order_tracker import OrderTracker, OrderRecord, DuplicateOrder


@pytest.fixture()
def tracker(tmp_path):
    return OrderTracker(tmp_path / "t.db")


def test_submit_and_get(tracker):
    rec = tracker.submit("c1", "t1", 100.0, 0.99, "FOK", 1700000000)
    assert rec.status == "SUBMITTED"
    assert tracker.get(rec.order_id).condition_id == "c1"

def test_duplicate_order_rejected(tracker):
    tracker.submit("c1", "t1", 100.0, 0.99, "FOK", 1700000000)
    with pytest.raises(DuplicateOrder):
        tracker.submit("c1", "t2", 50.0, 0.99, "FOK", 1700000001)

def test_status_transition_valid(tracker):
    rec = tracker.submit("c1", "t1", 100.0, 0.99, "FOK", 1700000000)
    rec = tracker.update(rec.order_id, status="FILLED", filled_size=100.0, avg_price=0.99)
    assert rec.status == "FILLED"

def test_status_transition_invalid_raises(tracker):
    rec = tracker.submit("c1", "t1", 100.0, 0.99, "FOK", 1700000000)
    with pytest.raises(ValueError):
        tracker.update(rec.order_id, status="FILLED")
        tracker.update(rec.order_id, status="CANCELLED")  # FILLED → CANCELLED 非法

def test_reconcile_startup(tracker):
    rec = tracker.submit("c1", "t1", 100.0, 0.99, "FOK", 1700000000)
    n = tracker.reconcile_startup(lambda oid: "OPEN" if oid == rec.order_id else "FAILED")
    assert n == 1
    assert tracker.get(rec.order_id).status == "OPEN"

def test_all_open_and_open_for_condition(tracker):
    a = tracker.submit("c1", "t1", 100.0, 0.99, "FOK", 1700000000)
    b = tracker.submit("c2", "t2", 100.0, 0.99, "FOK", 1700000000)
    tracker.update(a.order_id, status="FILLED", filled_size=100.0, avg_price=0.99)
    assert len(tracker.all_open()) == 1
    assert tracker.open_for_condition("c1") is None
    assert tracker.open_for_condition("c2").order_id == b.order_id
