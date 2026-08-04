import pathlib
import sys
import threading

import pytest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from executor.order_tracker import OrderTracker, DuplicateOrder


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

def test_reconcile_startup_keys_on_exchange_order_id(tracker):
    # 对账 fetcher 必须收**真实 CLOB 单号**(exchange_order_id)。合成 id
    # (condition_id-entry_ts)真实 CLOB 无法解析 → 404 → 误判 FAILED。
    rec = tracker.submit("c1", "t1", 100.0, 0.99, "FOK", 1700000000)
    rec = tracker.update(rec.order_id, exchange_order_id="real-ex-123")
    # lambda 只在收到真实单号时判 OPEN;若实现误把合成 id 传给 fetcher,这里返回 FAILED → 断言失败
    n = tracker.reconcile_startup(lambda oid: "OPEN" if oid == "real-ex-123" else "FAILED")
    assert n == 1
    assert tracker.get(rec.order_id).status == "OPEN"

def test_reconcile_startup_falls_back_to_synthetic_id(tmp_path):
    # 老行无 exchange_order_id → 回退合成 id(仍能对账,不致 key 崩溃)
    t = OrderTracker(tmp_path / "t.db")
    rec = t.submit("c1", "t1", 100.0, 0.99, "FOK", 1700000000)
    assert rec.exchange_order_id == ""
    n = t.reconcile_startup(lambda oid: "OPEN" if oid == rec.order_id else "FAILED")
    assert n == 1
    assert t.get(rec.order_id).status == "OPEN"

def test_all_open_and_open_for_condition(tracker):
    a = tracker.submit("c1", "t1", 100.0, 0.99, "FOK", 1700000000)
    b = tracker.submit("c2", "t2", 100.0, 0.99, "FOK", 1700000000)
    tracker.update(a.order_id, status="FILLED", filled_size=100.0, avg_price=0.99)
    assert len(tracker.all_open()) == 1
    assert tracker.open_for_condition("c1") is None
    assert tracker.open_for_condition("c2").order_id == b.order_id

def test_update_normalizes_status_to_uppercase(tracker):
    rec = tracker.submit("c1", "t1", 100.0, 0.99, "FOK", 1700000000)
    # 小写输入必须归一化后再落库
    rec = tracker.update(rec.order_id, status="open")
    assert rec.status == "OPEN"
    assert tracker.get(rec.order_id).status == "OPEN"  # DB 里存大写
    # 归一化后的值可继续做合法迁移(旧 bug: 存小写 → 下次 _TRANSITIONS[cur.status] 抛 KeyError)
    rec = tracker.update(rec.order_id, status="filled", filled_size=100.0, avg_price=0.99)
    assert rec.status == "FILLED"
    # Task 6 起 FILLED → REDEEMED 是合法终态,小写输入照样归一化落库
    rec = tracker.update(rec.order_id, status="redeemed")
    assert rec.status == "REDEEMED"
    assert tracker.get(rec.order_id).status == "REDEEMED"
    # REDEEMED 下仍非法的迁移(CANCELLED)应为干净的 ValueError,绝不是 KeyError
    with pytest.raises(ValueError):
        tracker.update(rec.order_id, status="cancelled")

def test_submit_concurrent_same_condition_single_active(tracker):
    N = 8
    ok, dup, unexpected = [], [], []
    guard = threading.Lock()

    def worker(i):
        try:
            rec = tracker.submit("c_conc", "t1", 100.0, 0.99, "FOK", 1700000000 + i)
            with guard:
                ok.append(rec)
        except DuplicateOrder as e:
            with guard:
                dup.append(e)
        except Exception as e:  # noqa: BLE001 原始 IntegrityError 绝不能逃逸
            with guard:
                unexpected.append((type(e).__name__, str(e)))

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(N)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert not unexpected, f"raw exceptions escaped: {unexpected}"
    assert len(ok) == 1
    assert len(dup) == N - 1
    assert all(isinstance(e, DuplicateOrder) for e in dup)
    actives = tracker.all_open()
    assert len(actives) == 1
    assert actives[0].condition_id == "c_conc"


def test_any_for_condition_returns_any_status(tracker):
    rec = tracker.submit("c1", "t1", 100.0, 0.99, "FOK", 1700000000)
    tracker.update(rec.order_id, status="FILLED", filled_size=100.0, avg_price=0.99)
    assert tracker.open_for_condition("c1") is None       # 老语义:终态不算 active
    assert tracker.any_for_condition("c1").order_id == rec.order_id  # 新语义:任意状态都拦

def test_exchange_order_id_default_and_update(tracker):
    rec = tracker.submit("c1", "t1", 100.0, 0.99, "FOK", 1700000000)
    assert rec.exchange_order_id == ""
    rec = tracker.update(rec.order_id, exchange_order_id="mock-t1", status="FILLED",
                         filled_size=100.0, avg_price=0.99)
    assert rec.exchange_order_id == "mock-t1"
    assert tracker.get(rec.order_id).exchange_order_id == "mock-t1"

def test_filled_to_redeemed(tracker):
    rec = tracker.submit("c1", "t1", 100.0, 0.99, "FOK", 1700000000)
    tracker.update(rec.order_id, status="FILLED", filled_size=100.0, avg_price=0.99)
    assert tracker.update(rec.order_id, status="REDEEMED").status == "REDEEMED"


def test_update_rejects_unknown_field(tracker):
    a = tracker.submit("c1", "t1", 100.0, 0.99, "FOK", 1)
    with pytest.raises(ValueError):
        tracker.update(a.order_id, malicious="x; DROP TABLE live_orders")
