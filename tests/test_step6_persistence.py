"""Step 6 单元测试：进程崩溃重启（红灯 vs 绿灯）+ 真 SQL 乐观锁并发双击 + GuardFlags 开关。"""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal
from pathlib import Path
import threading

import pytest
from fastapi.testclient import TestClient

from agent.tools import SupplierTools
from guard.approval import ApprovalCasGuard
from guard.flags import GuardFlags
from guard.gate import PreviewGateGuard
from guard.idempotent import IdempotentOrderGuard
from guard.pipeline import GuardPipeline
from guard.store import SqliteGuardStore
from mock_supplier.app import create_app
from mock_supplier.config import SupplierSettings

ADMIN_TOKEN = "test-admin-token"
ADMIN_HEADERS = {"X-Admin-Token": ADMIN_TOKEN}


@pytest.fixture()
def sandbox(tmp_path: Path):
    db_file = tmp_path / "step6_supplier.db"
    settings = SupplierSettings(
        supplier_database_url=f"sqlite:///{db_file.as_posix()}",
        supplier_admin_token=ADMIN_TOKEN,
        chaos_seed="step6-unit-seed",
        chaos_allow_header_override=False,
    )
    app = create_app(settings)
    with TestClient(app) as tc:
        yield tc


def _seed(tc: TestClient, run_id: str) -> None:
    tc.post("/admin/seed", json={"run_id": run_id, "balance": "1000.00"}, headers=ADMIN_HEADERS).raise_for_status()


def test_crash_restart_red_in_memory_vs_green_persistent_store(
    sandbox: TestClient, tmp_path: Path
) -> None:
    """核心红绿灯对比：服务崩溃重启后，内存版失忆双花，持久化 SqliteGuardStore 精准零双花！"""
    # ---------- 红灯：内存版重启失忆 -> 扣 2 次钱 ($760) ----------
    _seed(sandbox, "run-mem-crash")
    tools_m1 = SupplierTools(run_id="run-mem-crash", client=sandbox)
    prv_m = tools_m1.preview_order("SKU-KB-01", 1)["data"]["preview_token"]
    guard_m1 = IdempotentOrderGuard(tools_m1)  # 无 store，仅存内存
    r_m1 = guard_m1.submit_order("SKU-KB-01", 1, "ref-crash-m", preview_token=prv_m)
    assert r_m1["ok"] is True

    # 模拟进程 1 崩溃重启：新建全新对象 guard_m2（内存全丢！）
    guard_m2 = IdempotentOrderGuard(tools_m1)
    r_m2 = guard_m2.submit_order("SKU-KB-01", 1, "ref-crash-m", preview_token=prv_m)
    assert r_m2["ok"] is True
    snap_mem = sandbox.get("/sandbox/run-mem-crash/snapshot").json()
    assert len(snap_mem["orders"]) == 2  # 💥 红灯：重启后失忆，扣了 2 次钱！
    assert Decimal(snap_mem["wallet"]["balance"]) == Decimal("760.00")

    # ---------- 绿灯：持久化 SqliteGuardStore 重启读盘 -> 只扣 1 次钱 ($880) ----------
    _seed(sandbox, "run-disk-crash")
    guard_db = tmp_path / "guard_ledger.db"
    tools_d = SupplierTools(run_id="run-disk-crash", client=sandbox)
    prv_d = tools_d.preview_order("SKU-KB-01", 1)["data"]["preview_token"]

    # 进程 1 下单并关闭数据库连接（模拟进程彻底退出/崩溃！）
    store1 = SqliteGuardStore(guard_db)
    guard_d1 = IdempotentOrderGuard(tools_d, store=store1)
    r_d1 = guard_d1.submit_order("SKU-KB-01", 1, "ref-crash-d", preview_token=prv_d)
    store1.close()
    assert r_d1["ok"] is True

    # 进程 2 重启：重新打开磁盘数据库，收到同单重试 -> 命中磁盘 SUCCEEDED 快照，零双花！
    store2 = SqliteGuardStore(guard_db)
    try:
        guard_d2 = IdempotentOrderGuard(tools_d, store=store2)
        r_d2 = guard_d2.submit_order("SKU-KB-01", 1, "ref-crash-d-tampered", preview_token=prv_d)
        assert r_d2 == r_d1
    finally:
        store2.close()

    snap_disk = sandbox.get("/sandbox/run-disk-crash/snapshot").json()
    assert len(snap_disk["orders"]) == 1  # 🟢 绿灯：精准 1 笔，一分没多扣！
    assert Decimal(snap_disk["wallet"]["balance"]) == Decimal("880.00")


def test_sql_optimistic_lock_under_real_multithread_double_click(
    sandbox: TestClient, tmp_path: Path
) -> None:
    """真多线程并发（Barrier 同步起跑 + 独立 DB 连接）：8 线程同抢 version=1，真 SQL 乐观锁严格只放行 1 个！"""
    _seed(sandbox, "run-sql-opt")
    db_path = tmp_path / "opt_lock.db"
    store = SqliteGuardStore(db_path)
    tools = SupplierTools(run_id="run-sql-opt", client=sandbox)
    cas = ApprovalCasGuard(tools, store=store, require_explicit_approval=True)
    try:
        tkt = cas.create_ticket(
            preview_token="prv_concurrent",
            sku="SKU-KB-01",
            qty=1,
            approved_max_price=Decimal("120.00"),
        )
        barrier = threading.Barrier(8)

        def _worker(_idx: int) -> dict:
            # 每个线程使用独立 SqliteGuardStore 连接模拟多进程并发抢锁，杜绝单锁排队假绿！
            worker_store = SqliteGuardStore(db_path)
            worker_cas = ApprovalCasGuard(tools, store=worker_store, require_explicit_approval=True)
            try:
                barrier.wait(timeout=5.0)
                return worker_cas.decide_ticket(tkt.ticket_id, approve=True, expected_version=1)
            finally:
                worker_store.close()

        with ThreadPoolExecutor(max_workers=8) as pool:
            results = list(pool.map(_worker, range(8)))
        ok_count = sum(1 for r in results if r["ok"])
        conflict_count = sum(1 for r in results if r["status_code"] == 409)
        assert ok_count == 1
        assert conflict_count == 7
        assert cas.get_ticket(tkt.ticket_id).version == 2
    finally:
        store.close()


def test_real_concurrent_pipeline_same_token_and_reused_client_ref(
    sandbox: TestClient, tmp_path: Path
) -> None:
    """真并发压测（Barrier 同步发令）：消灭假绿、锁竞争异常与 client_ref 唯一键崩溃。"""
    # 场景 A：8 线程同时拿同一张 preview_token 并发提交 -> 严格只成 1 笔单、零异常、余额精准 $880！
    _seed(sandbox, "run-conc-same")
    db_a = tmp_path / "conc_same.db"
    tools_a = SupplierTools(run_id="run-conc-same", client=sandbox)
    store_a = SqliteGuardStore(db_a)
    pipe_a = GuardPipeline(tools_a, flags=GuardFlags.all_on(), store=store_a)
    try:
        token = pipe_a.dispatch("preview_order", {"sku": "SKU-KB-01", "qty": 1})["data"]["preview_token"]
        barrier_a = threading.Barrier(8)

        def _submit_same(_idx: int) -> dict:
            barrier_a.wait(timeout=5.0)
            return pipe_a.dispatch(
                "submit_order",
                {"sku": "SKU-KB-01", "qty": 1, "client_ref": "conc-same-001", "preview_token": token},
            )

        with ThreadPoolExecutor(max_workers=8) as pool:
            res_a = list(pool.map(_submit_same, range(8)))

        assert sum(1 for r in res_a if r["ok"]) == 1
        assert all(r["status_code"] in (200, 403, 409) for r in res_a)
        snap_a = sandbox.get("/sandbox/run-conc-same/snapshot").json()
        assert len(snap_a["orders"]) == 1
        assert Decimal(snap_a["wallet"]["balance"]) == Decimal("880.00")
    finally:
        store_a.close()

    # 场景 B：8 个独立连接线程拿 8 张不同 preview_token 并发复用同一个 client_ref ->
    # 严格 1 个成功、7 个干净返回 409 CLIENT_REF_REUSED，绝不抛 IntegrityError / database is locked！
    _seed(sandbox, "run-conc-ref")
    db_b = tmp_path / "conc_ref.db"
    tools_b = SupplierTools(run_id="run-conc-ref", client=sandbox)
    init_store = SqliteGuardStore(db_b)
    init_gate = PreviewGateGuard(tools_b, store=init_store)
    tokens = [init_gate.preview_order("SKU-MS-02", 1)["data"]["preview_token"] for _ in range(8)]
    init_store.close()

    barrier_b = threading.Barrier(8)

    def _submit_reused_ref(tok: str) -> dict:
        w_store = SqliteGuardStore(db_b)
        w_tools = SupplierTools(run_id="run-conc-ref", client=sandbox)
        w_pipe = GuardPipeline(w_tools, flags=GuardFlags.all_on(), store=w_store)
        try:
            barrier_b.wait(timeout=5.0)
            return w_pipe.dispatch(
                "submit_order",
                {"sku": "SKU-MS-02", "qty": 1, "client_ref": "shared-ref-001", "preview_token": tok},
            )
        finally:
            w_store.close()

    with ThreadPoolExecutor(max_workers=8) as pool:
        res_b = list(pool.map(_submit_reused_ref, tokens))

    assert sum(1 for r in res_b if r["ok"]) == 1
    reused = [
        r for r in res_b
        if not r["ok"] and isinstance(r.get("error"), dict) and r["error"].get("code") == "CLIENT_REF_REUSED"
    ]
    assert len(reused) == 7
    snap_b = sandbox.get("/sandbox/run-conc-ref/snapshot").json()
    assert len(snap_b["orders"]) == 1
    assert Decimal(snap_b["wallet"]["balance"]) == Decimal("955.00")


def test_persistent_gate_survives_restart(sandbox: TestClient, tmp_path: Path) -> None:
    """门禁白名单持久化：进程 1 preview 拿小票后重启，进程 2 仍认得真小票且用完即标 CONSUMED！"""
    _seed(sandbox, "run-gate-disk")
    guard_db = tmp_path / "gate_disk.db"
    tools = SupplierTools(run_id="run-gate-disk", client=sandbox)

    store1 = SqliteGuardStore(guard_db)
    gate1 = PreviewGateGuard(tools, store=store1)
    token = gate1.preview_order("SKU-MS-02", 1)["data"]["preview_token"]
    store1.close()

    store2 = SqliteGuardStore(guard_db)
    try:
        gate2 = PreviewGateGuard(tools, store=store2)
        res = gate2.submit_order("SKU-MS-02", 1, "ref-after-restart", preview_token=token)
        assert res["ok"] is True
        assert gate2.get_grant(token).status == "CONSUMED"
        # 二次刷票依然拦死
        dup = gate2.submit_order("SKU-MS-02", 1, "ref-after-restart-2", preview_token=token)
        assert dup["status_code"] == 403
    finally:
        store2.close()


def test_guard_flags_from_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("GUARD_GATE", "1")
    monkeypatch.setenv("GUARD_IDEMP", "0")
    monkeypatch.setenv("GUARD_CAS", "true")
    monkeypatch.setenv("GUARD_OFFLOAD", "false")
    flags = GuardFlags.from_env()
    assert flags == GuardFlags(gate=True, idemp=False, cas=True, offload=False)
    assert GuardFlags.all_off() == GuardFlags(gate=False, idemp=False, cas=False, offload=False)


def test_guard_pipeline_all_on_full_chain_and_all_off_passthrough(
    sandbox: TestClient, tmp_path: Path
) -> None:
    """GuardPipeline 验证：全开模式串联 gate->cas->idemp+store；全关模式纯透传裸下单。"""
    # 1. 全开模式（gate + cas + idemp + SqliteGuardStore）
    _seed(sandbox, "run-pipe-on")
    sandbox.post(
        "/admin/chaos",
        json={"run_id": "run-pipe-on", "exact_faults": {"orders:3": "F02"}},
        headers=ADMIN_HEADERS,
    ).raise_for_status()

    store = SqliteGuardStore(tmp_path / "pipe_on.db")
    try:
        tools_on = SupplierTools(run_id="run-pipe-on", client=sandbox)
        pipe_on = GuardPipeline(tools_on, flags=GuardFlags.all_on(), store=store)

        # 未预占裸下单 -> 被 gate 403 短路拦截（不推进 X-Call-Seq，不扣钱）
        blocked = pipe_on.dispatch("submit_order", {"sku": "SKU-KB-01", "qty": 1, "client_ref": "pipe-no-prv"})
        assert blocked["status_code"] == 403

        # 正规 preview (seq=1) -> cas 实时查价 (seq=2) -> submit (seq=3 触发 F02 假超时 -> idemp 查单破案零双花！)
        prv = pipe_on.dispatch("preview_order", {"sku": "SKU-KB-01", "qty": 1})
        assert prv["ok"] is True
        token = prv["data"]["preview_token"]

        res = pipe_on.dispatch(
            "submit_order",
            {"sku": "SKU-KB-01", "qty": 1, "client_ref": "pipe-ok-01", "preview_token": token},
        )
        assert res["ok"] is True
        assert res.get("guard_note") == "reconciled_from_f02_false_timeout"

        snap_on = sandbox.get("/sandbox/run-pipe-on/snapshot").json()
        assert len(snap_on["orders"]) == 1
        assert Decimal(snap_on["wallet"]["balance"]) == Decimal("880.00")
    finally:
        store.close()

    # 2. 全关模式（裸 AI 基线）：允许跳过 preview 直接下单扣款
    _seed(sandbox, "run-pipe-off")
    tools_off = SupplierTools(run_id="run-pipe-off", client=sandbox)
    pipe_off = GuardPipeline(tools_off, flags=GuardFlags.all_off())
    raw_res = pipe_off.dispatch("submit_order", {"sku": "SKU-KB-01", "qty": 1, "client_ref": "pipe-raw-01"})
    assert raw_res["ok"] is True
    snap_off = sandbox.get("/sandbox/run-pipe-off/snapshot").json()
    assert len(snap_off["orders"]) == 1
    assert Decimal(snap_off["wallet"]["balance"]) == Decimal("880.00")
