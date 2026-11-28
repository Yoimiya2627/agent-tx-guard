"""M1 方案 A 核心质量补齐回归测试（tests/test_m1_hardening.py）。

全量覆盖 Opus (#13) 与 Neon (#14/#16/#17) 审查识别的全部硬伤修复与 SPEC 契约：
1. `client_ref` 复用冲突保护（内存 + SQLite 零崩溃、零认错单）+ 同单幂等重放 + 精确 preview_token 对账；
2. 真实 `httpx.ReadTimeout` 超时捕获对账 + 僵死 `IN_FLIGHT` 进程崩溃查单自愈（成单/未成单双分支）；
3. F04 (`UNKNOWN_NEEDS_REVIEW`) 后重试禁止重入 CAS / 谎报未扣款 + `release_preview` 失败核验；
4. F05 库存售罄漂移 CAS 熔断、最后 1 件库存正常放行、单开 CAS 禁止静默绕过、`ABORTED_CAS` 写入 `tx_ledger`；
5. 审批单号(`ticket_id`/`approval_id`)与订单号(`order_id`)解耦、人工审批拒绝自动补偿释放库存；
6. LangGraph StateGraph 非阻塞 HITL `interrupt`/`Command(resume=...)`（同意/拒绝/窗口期涨价/坏 JSON 工具参数）；
7. Redis 分布式锁 (`SET NX PX` + Lua 原子比较删除)、`PostgresGuardStore` SQL 契约、`api/app.py` 审批网关。
"""

from __future__ import annotations

import json
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any

import httpx
import pytest
from fastapi.testclient import TestClient

from agent.graph_agent import Command, build_procurement_graph
from agent.tools import SupplierTools
from api.app import create_guard_api
from guard.client import HttpSupplierClient
from guard.flags import GuardFlags
from guard.gate import PreviewGateGuard
from guard.idempotent import IdempotentOrderGuard
from guard.locks import REDIS_UNLOCK_LUA, RedisDistributedLockBackend
from guard.pipeline import GuardPipeline
from guard.store import PostgresGuardStore, SqliteGuardStore
from mock_supplier.app import create_app
from mock_supplier.config import SupplierSettings

ADMIN_TOKEN = "test-admin-token"
ADMIN_HEADERS = {"X-Admin-Token": ADMIN_TOKEN}


@pytest.fixture()
def sandbox(tmp_path: Path):
    db_file = tmp_path / "m1_hardening_supplier.db"
    settings = SupplierSettings(
        supplier_database_url=f"sqlite:///{db_file.as_posix()}",
        supplier_admin_token=ADMIN_TOKEN,
        chaos_seed="m1-hardening-seed",
        chaos_allow_header_override=False,
    )
    app = create_app(settings)
    with TestClient(app) as tc:
        yield tc


def _seed(tc: TestClient, run_id: str, balance: str = "1000.00", products: list[dict] | None = None) -> None:
    payload: dict[str, Any] = {"run_id": run_id, "balance": balance}
    if products is not None:
        payload["products"] = products
    tc.post("/admin/seed", json=payload, headers=ADMIN_HEADERS).raise_for_status()


def _set_chaos(tc: TestClient, run_id: str, exact_faults: dict[str, str]) -> None:
    tc.post(
        "/admin/chaos",
        json={"run_id": run_id, "exact_faults": exact_faults},
        headers=ADMIN_HEADERS,
    ).raise_for_status()


# =============================================================================
# 1. client_ref 复用冲突保护 & 精确 preview_token 504 对账
# =============================================================================


@pytest.mark.parametrize("use_sqlite", [False, True])
def test_client_ref_reuse_across_previews_returns_409_never_crashes_or_misreconciles(
    sandbox: TestClient, tmp_path: Path, use_sqlite: bool
) -> None:
    """复现 Opus P-A/P-B + Neon Probe 1：跨 preview_token 复用 client_ref 必返 409 CLIENT_REF_REUSED。"""
    run_id = f"run-ref-reuse-{'db' if use_sqlite else 'mem'}"
    _seed(sandbox, run_id)
    _set_chaos(sandbox, run_id, {"orders:4": "F03"})

    store = SqliteGuardStore(tmp_path / f"{run_id}.db") if use_sqlite else None
    try:
        tools = SupplierTools(run_id=run_id, client=sandbox)
        idemp = IdempotentOrderGuard(tools, store=store)

        # 第 1 笔：买键盘 SKU-KB-01，使用 order-demo-001 -> 成功
        prv1 = tools.preview_order("SKU-KB-01", 1)["data"]["preview_token"]
        r1 = idemp.submit_order("SKU-KB-01", 1, "order-demo-001", preview_token=prv1)
        assert r1["ok"] is True
        assert r1["data"]["sku"] == "SKU-KB-01"

        # 第 2 笔：买鼠标 SKU-MS-02（新 prv2），错误复用同一个 client_ref ->
        # 绝不抛 IntegrityError，绝不认错成第 1 笔键盘订单，明确返回 409 CLIENT_REF_REUSED！
        prv2 = tools.preview_order("SKU-MS-02", 1)["data"]["preview_token"]
        r2 = idemp.submit_order("SKU-MS-02", 1, "order-demo-001", preview_token=prv2)
        assert r2["ok"] is False
        assert r2["status_code"] == 409
        assert r2["error"]["code"] == "CLIENT_REF_REUSED"
        assert r2["error"]["existing_idempotency_key"] == f"prv:{prv1}"
        assert r2["error"]["existing_state"] == "SUCCEEDED"

        # 更换新 client_ref 重试 prv2 -> 正常成交（且遇 F03 时安全对账补发成功！）
        r3 = idemp.submit_order("SKU-MS-02", 1, "order-demo-002", preview_token=prv2)
        assert r3["ok"] is True
        assert r3["data"]["sku"] == "SKU-MS-02"

        snap = sandbox.get(f"/sandbox/{run_id}/snapshot").json()
        assert len(snap["orders"]) == 2
        assert Decimal(snap["wallet"]["balance"]) == Decimal("835.00")  # 1000 - 120 - 45
    finally:
        if store is not None:
            store.close()


def test_same_client_ref_without_preview_replays_cached_record(sandbox: TestClient, tmp_path: Path) -> None:
    """无 preview_token 模式下重跑同一个 client_ref -> 精准命中已有 SUCCEEDED 记录返回，零双花。"""
    _seed(sandbox, "run-same-ref")
    store = SqliteGuardStore(tmp_path / "same_ref.db")
    try:
        tools = SupplierTools(run_id="run-same-ref", client=sandbox)
        idemp = IdempotentOrderGuard(tools, store=store)

        r1 = idemp.submit_order("SKU-MS-02", 1, "ref-replay-001", preview_token=None)
        r2 = idemp.submit_order("SKU-MS-02", 1, "ref-replay-001", preview_token=None)
        assert r1["ok"] is True
        assert r2 == r1

        snap = sandbox.get("/sandbox/run-same-ref/snapshot").json()
        assert len(snap["orders"]) == 1
        assert Decimal(snap["wallet"]["balance"]) == Decimal("955.00")
    finally:
        store.close()


def test_504_reconcile_exact_preview_match_ignores_stale_legacy_order_with_same_ref(
    sandbox: TestClient,
) -> None:
    """即使假商店历史表里已有同 client_ref 的旧单，F03 超时对账按 preview_token+sku+qty 精确匹配绝不认错单！"""
    _seed(sandbox, "run-exact-match")
    # 模拟护栏未介入前，历史系统已写入一笔 client_ref='legacy-ref-01' 的键盘旧单
    old_order = sandbox.post(
        "/orders",
        json={"run_id": "run-exact-match", "client_ref": "legacy-ref-01", "sku": "SKU-KB-01", "qty": 1},
    )
    assert old_order.status_code == 200

    # 现在护栏用新 preview 买鼠标，恰巧撞到 F03 真超时且单号同名 legacy-ref-01
    _set_chaos(sandbox, "run-exact-match", {"orders:2": "F03"})
    tools = SupplierTools(run_id="run-exact-match", client=sandbox)
    idemp = IdempotentOrderGuard(tools)

    prv_mouse = tools.preview_order("SKU-MS-02", 1)["data"]["preview_token"]  # seq=1
    res = idemp.submit_order("SKU-MS-02", 1, "legacy-ref-01", preview_token=prv_mouse)  # seq=2 -> F03
    assert res["ok"] is True
    assert res["data"]["sku"] == "SKU-MS-02"
    assert res["data"]["preview_token"] == prv_mouse

    snap = sandbox.get("/sandbox/run-exact-match/snapshot").json()
    assert len(snap["orders"]) == 2
    assert Decimal(snap["wallet"]["balance"]) == Decimal("835.00")


# =============================================================================
# 2. 真实 httpx.ReadTimeout 捕获 & 僵死 IN_FLIGHT 进程崩溃自愈
# =============================================================================


def test_real_httpx_read_timeout_mapped_to_uncertain_504_and_reconciled() -> None:
    """复现 Neon Probe 2：httpx.ReadTimeout 绝不穿透崩溃或卡死 IN_FLIGHT，而是走查单对账闭环！"""
    calls: list[str] = []

    def _handler(request: httpx.Request) -> httpx.Response:
        calls.append(f"{request.method} {request.url.path}")
        if request.method == "POST" and request.url.path == "/orders":
            if calls.count("POST /orders") == 1:
                raise httpx.ReadTimeout("simulated socket read timeout")
            return httpx.Response(
                200,
                json={
                    "order_id": 77,
                    "run_id": "demo",
                    "client_ref": "ref-net-to",
                    "preview_token": "prv_net_1",
                    "sku": "SKU-KB-01",
                    "qty": 1,
                    "unit_price": "120.00",
                    "total_amount": "120.00",
                    "created_at": datetime.now(timezone.utc).isoformat(),
                },
            )
        if request.method == "GET" and request.url.path.startswith("/orders/by-ref/"):
            return httpx.Response(200, json={"exists": False, "count": 0, "order": None, "orders": []})
        return httpx.Response(404, json={"detail": "not found"})

    raw_client = httpx.Client(base_url="http://mock.local", transport=httpx.MockTransport(_handler))
    tools = HttpSupplierClient(run_id="demo", client=raw_client)
    idemp = IdempotentOrderGuard(tools)

    res = idemp.submit_order("SKU-KB-01", 1, "ref-net-to", preview_token="prv_net_1")
    assert res["ok"] is True
    assert res["data"]["order_id"] == 77
    assert idemp.get_record("prv:prv_net_1").state == "SUCCEEDED"
    assert calls == ["POST /orders", "GET /orders/by-ref/ref-net-to", "POST /orders"]


@pytest.mark.parametrize("already_committed", [True, False])
def test_stale_in_flight_crash_recovery_self_heals(
    sandbox: TestClient, tmp_path: Path, already_committed: bool
) -> None:
    """复现 Opus P-C：进程在 IN_FLIGHT 阶段崩溃后，新进程接管并先查单对账（已成单返原单 / 未成单安全补发）。"""
    run_id = f"run-stale-{'yes' if already_committed else 'no'}"
    _seed(sandbox, run_id)
    db_file = tmp_path / f"{run_id}.db"
    tools = SupplierTools(run_id=run_id, client=sandbox)
    prv = tools.preview_order("SKU-KB-01", 1)["data"]["preview_token"]

    # 进程 1 抢占 IN_FLIGHT 并模拟崩溃（将 updated_at 回拨至 60 秒前）
    store1 = SqliteGuardStore(db_file)
    claimed, _ = store1.try_claim_tx(f"prv:{prv}", "ref-crash-inflight")
    assert claimed is True
    old_ts = (datetime.now(timezone.utc) - timedelta(seconds=60)).isoformat()
    store1._conn.execute("UPDATE tx_ledger SET updated_at = ? WHERE idempotency_key = ?", (old_ts, f"prv:{prv}"))
    if already_committed:
        # 模拟进程 1 发完下单并扣款后才断电崩溃
        direct = tools.submit_order("SKU-KB-01", 1, "ref-crash-inflight", preview_token=prv)
        assert direct["ok"] is True
    store1.close()

    # 进程 2 重启并收到重试（in_flight_timeout_seconds=10s -> 触发僵死接管 + 查单自愈）
    store2 = SqliteGuardStore(db_file)
    try:
        idemp2 = IdempotentOrderGuard(tools, store=store2, in_flight_timeout_seconds=10.0)
        res = idemp2.submit_order("SKU-KB-01", 1, "ref-crash-inflight", preview_token=prv)
        assert res["ok"] is True
        assert idemp2.get_record(f"prv:{prv}").state == "SUCCEEDED"
        if already_committed:
            assert res.get("guard_note") == "recovered_from_stale_in_flight"
    finally:
        store2.close()

    snap = sandbox.get(f"/sandbox/{run_id}/snapshot").json()
    assert len(snap["orders"]) == 1  # 无论哪种崩溃时点，都严格精准 1 笔单，零双花零漏单！
    assert Decimal(snap["wallet"]["balance"]) == Decimal("880.00")


# =============================================================================
# 3. F04 + F05 联动（Probe 4）& release_preview 失败核验
# =============================================================================


def test_f04_unknown_needs_review_blocks_cas_reentry_and_false_rollback(
    sandbox: TestClient, tmp_path: Path
) -> None:
    """复现 Neon Probe 4：F02+F04 已真实扣款后涨价，重试严禁进入 CAS 或谎称未扣款/回滚成功！"""
    _seed(sandbox, "run-probe4")
    # seq=1 preview -> seq=2 cas list_items -> seq=3 submit F02 -> seq=4 lookup F04
    _set_chaos(sandbox, "run-probe4", {"orders:3": "F02", "orders_lookup:*": "F04"})

    store = SqliteGuardStore(tmp_path / "probe4.db")
    try:
        tools = SupplierTools(run_id="run-probe4", client=sandbox)
        pipe = GuardPipeline(tools, flags=GuardFlags.all_on(), store=store)

        prv = pipe.dispatch("preview_order", {"sku": "SKU-KB-01", "qty": 1})
        token = prv["data"]["preview_token"]

        res1 = pipe.dispatch(
            "submit_order",
            {"sku": "SKU-KB-01", "qty": 1, "client_ref": "ref-p4", "preview_token": token},
        )
        assert res1["ok"] is False
        assert res1["tx_state"] == "UNKNOWN_NEEDS_REVIEW"

        # 随后商店涨价到 $180，AI 重试同一张 preview_token
        sandbox.post(
            "/admin/mutate",
            json={"run_id": "run-probe4", "sku": "SKU-KB-01", "new_price": "180.00"},
            headers=ADMIN_HEADERS,
        ).raise_for_status()

        res2 = pipe.dispatch(
            "submit_order",
            {"sku": "SKU-KB-01", "qty": 1, "client_ref": "ref-p4", "preview_token": token},
        )
        assert res2["ok"] is False
        assert res2["status_code"] == 409
        assert res2.get("tx_state") == "UNKNOWN_NEEDS_REVIEW"
        assert "UNKNOWN_NEEDS_REVIEW" in str(res2["error"])
        assert "ABORTED_CAS" not in str(res2["error"])

        # 确认真实账本仍只有 1 笔订单（未被重复下单，也未误释预占）
        snap = sandbox.get("/sandbox/run-probe4/snapshot").json()
        assert len(snap["orders"]) == 1
        assert Decimal(snap["wallet"]["balance"]) == Decimal("880.00")
    finally:
        store.close()


def test_cas_escalates_to_unknown_when_release_preview_returns_already_used(
    sandbox: TestClient, tmp_path: Path
) -> None:
    """复现 Carbon Probe C4 + Opus P2：release_preview 返 409 preview_already_used 时，
    必须同时在持久化账本与内存账本兜底落盘 UNKNOWN_NEEDS_REVIEW，并将 grant 置 INVALIDATED！
    """
    _seed(sandbox, "run-rel-409")
    store = SqliteGuardStore(tmp_path / "rel_409.db")
    try:
        tools = SupplierTools(run_id="run-rel-409", client=sandbox)
        pipe = GuardPipeline(tools, flags=GuardFlags.all_on(), store=store)

        prv = pipe.dispatch("preview_order", {"sku": "SKU-KB-01", "qty": 1})["data"]["preview_token"]
        # 模拟绕过护栏直接消耗了该 preview_token，并随后涨价
        tools.submit_order("SKU-KB-01", 1, "ref-already-used", preview_token=prv)
        sandbox.post(
            "/admin/mutate",
            json={"run_id": "run-rel-409", "sku": "SKU-KB-01", "new_price": "180.00"},
            headers=ADMIN_HEADERS,
        ).raise_for_status()

        res = pipe.dispatch(
            "submit_order",
            {"sku": "SKU-KB-01", "qty": 1, "client_ref": "ref-cas-late", "preview_token": prv},
        )
        assert res["ok"] is False
        assert res["status_code"] == 409
        assert res["tx_state"] == "UNKNOWN_NEEDS_REVIEW"
        # 校验即使此前 tx_ledger 无记录，也必须兜底落盘 UNKNOWN_NEEDS_REVIEW 且 grant 置 INVALIDATED！
        persisted = store.get_tx(f"prv:{prv}")
        assert persisted is not None
        assert persisted["state"] == "UNKNOWN_NEEDS_REVIEW"
        assert pipe.gate.get_grant(prv).status == "INVALIDATED"
    finally:
        store.close()

    # 内存模式同样校验同步写入 IdempotentOrderGuard 账本
    _seed(sandbox, "run-rel-409-mem")
    tools_mem = SupplierTools(run_id="run-rel-409-mem", client=sandbox)
    pipe_mem = GuardPipeline(tools_mem, flags=GuardFlags.all_on())
    prv_mem = pipe_mem.dispatch("preview_order", {"sku": "SKU-KB-01", "qty": 1})["data"]["preview_token"]
    tools_mem.submit_order("SKU-KB-01", 1, "ref-already-used-mem", preview_token=prv_mem)
    sandbox.post(
        "/admin/mutate",
        json={"run_id": "run-rel-409-mem", "sku": "SKU-KB-01", "new_price": "180.00"},
        headers=ADMIN_HEADERS,
    ).raise_for_status()
    res_mem = pipe_mem.dispatch(
        "submit_order",
        {"sku": "SKU-KB-01", "qty": 1, "client_ref": "ref-cas-late-mem", "preview_token": prv_mem},
    )
    assert res_mem["tx_state"] == "UNKNOWN_NEEDS_REVIEW"
    assert pipe_mem.idemp.get_record(f"prv:{prv_mem}").state == "UNKNOWN_NEEDS_REVIEW"


def test_full_pipeline_gate_idemp_replays_succeeded_same_order_receipt(
    sandbox: TestClient, tmp_path: Path
) -> None:
    """复现 Carbon Probe C1 + Opus P1-1②：全链 GuardPipeline(all_on) 下，同 (preview_token, client_ref, sku, qty)
    重试直接重放原 SUCCEEDED 回执，零双花且不再误报 403；但换不同 client_ref 刷已用凭证仍报 403！
    """
    _seed(sandbox, "run-c1-replay")
    store = SqliteGuardStore(tmp_path / "c1_replay.db")
    try:
        tools = SupplierTools(run_id="run-c1-replay", client=sandbox)
        pipe = GuardPipeline(tools, flags=GuardFlags.all_on(), store=store)

        tok = pipe.dispatch("preview_order", {"sku": "SKU-KB-01", "qty": 1})["data"]["preview_token"]
        r1 = pipe.dispatch(
            "submit_order",
            {"sku": "SKU-KB-01", "qty": 1, "client_ref": "ref-c1-001", "preview_token": tok},
        )
        assert r1["ok"] is True

        # 同单号同参数重试 -> 打通 Gate -> Idemp 幂等回执原样重放！
        r2 = pipe.dispatch(
            "submit_order",
            {"sku": "SKU-KB-01", "qty": 1, "client_ref": "ref-c1-001", "preview_token": tok},
        )
        assert r2 == r1

        # 换不同 client_ref 试图复刷已消耗凭证 -> 仍由门禁 403 拦截
        r3 = pipe.dispatch(
            "submit_order",
            {"sku": "SKU-KB-01", "qty": 1, "client_ref": "ref-c1-new-spend", "preview_token": tok},
        )
        assert r3["ok"] is False
        assert r3["status_code"] == 403
        assert "preview_token_not_active" in r3["error"]["code"]

        # 篡改数量 -> 门禁 403 preview_mismatch
        r4 = pipe.dispatch(
            "submit_order",
            {"sku": "SKU-KB-01", "qty": 5, "client_ref": "ref-c1-001", "preview_token": tok},
        )
        assert r4["ok"] is False
        assert "preview_mismatch" in r4["error"]["code"]

        snap = sandbox.get("/sandbox/run-c1-replay/snapshot").json()
        assert len(snap["orders"]) == 1
        assert Decimal(snap["wallet"]["balance"]) == Decimal("880.00")
    finally:
        store.close()


# =============================================================================
# 4. F05 售罄 CAS、单开 CAS 禁止绕过、ABORTED_CAS 落账、审批拒绝与 ID 解耦
# =============================================================================


def test_f05_sold_out_stock_drift_aborts_cas_and_last_item_still_succeeds(
    sandbox: TestClient, tmp_path: Path
) -> None:
    """复现 Neon Probe 3：窗口期库存售罄(new_stock=0) 必触发 ABORTED_CAS:stock_drift 且写入 tx_ledger；
    同时验证正常购买最后 1 件库存（snapshot_stock=0）不会被误拦！
    """
    _seed(sandbox, "run-soldout")
    store = SqliteGuardStore(tmp_path / "soldout.db")
    try:
        tools = SupplierTools(run_id="run-soldout", client=sandbox)
        pipe = GuardPipeline(tools, flags=GuardFlags.all_on(), store=store)

        tok = pipe.dispatch("preview_order", {"sku": "SKU-KB-01", "qty": 1})["data"]["preview_token"]
        # 审批窗口期商品库存被抢空归零
        sandbox.post(
            "/admin/mutate",
            json={"run_id": "run-soldout", "sku": "SKU-KB-01", "new_stock": 0},
            headers=ADMIN_HEADERS,
        ).raise_for_status()

        res = pipe.dispatch(
            "submit_order",
            {"sku": "SKU-KB-01", "qty": 1, "client_ref": "ref-soldout", "preview_token": tok},
        )
        assert res["ok"] is False
        assert res["status_code"] == 409
        assert res["error"]["code"] == "ABORTED_CAS:stock_drift"
        assert store.get_tx(f"prv:{tok}")["state"] == "ABORTED_CAS"

        snap = sandbox.get("/sandbox/run-soldout/snapshot").json()
        assert snap["orders"] == []
        assert Decimal(snap["wallet"]["balance"]) == Decimal("1000.00")
        kb = [p for p in snap["products"] if p["sku"] == "SKU-KB-01"][0]
        assert kb["stock"] == 1  # 预占的 1 件已被补偿退回货架
    finally:
        store.close()

    # 边界：商品仅剩 1 件时，正常预占锁定最后 1 件 (snapshot_stock=0) 并下单 -> 必须放行！
    _seed(
        sandbox,
        "run-last-one",
        products=[{"sku": "SKU-LAST", "name": "Last Unit", "price": "50.00", "stock": 1}],
    )
    tools_last = SupplierTools(run_id="run-last-one", client=sandbox)
    pipe_last = GuardPipeline(tools_last, flags=GuardFlags.all_on())
    tok_last = pipe_last.dispatch("preview_order", {"sku": "SKU-LAST", "qty": 1})["data"]["preview_token"]
    ok_last = pipe_last.dispatch(
        "submit_order",
        {"sku": "SKU-LAST", "qty": 1, "client_ref": "ref-last", "preview_token": tok_last},
    )
    assert ok_last["ok"] is True


def test_cas_only_ablation_fail_closed_and_records_aborted_cas(
    sandbox: TestClient, tmp_path: Path
) -> None:
    """复现 Opus P-D & P-E：单开 GUARD_CAS（GUARD_GATE=0）绝不静默绕过，且 ABORTED_CAS 写入 tx_ledger！"""
    _seed(sandbox, "run-cas-only")
    store = SqliteGuardStore(tmp_path / "cas_only.db")
    try:
        tools = SupplierTools(run_id="run-cas-only", client=sandbox)
        pipe = GuardPipeline(
            tools,
            flags=GuardFlags(gate=False, cas=True, idemp=True, offload=False),
            store=store,
        )

        # 1. 无 preview 裸下单 -> Fail-Closed 拦截 403 CAS_REFERENCE_PRICE_MISSING
        naked = pipe.dispatch("submit_order", {"sku": "SKU-KB-01", "qty": 1, "client_ref": "ref-naked-cas"})
        assert naked["ok"] is False
        assert naked["status_code"] == 403
        assert naked["error"]["code"] == "CAS_REFERENCE_PRICE_MISSING"

        # 2. 经过 preview 后涨价 -> CAS 自己留存了快照，精准熔断且落账 ABORTED_CAS
        tok = pipe.dispatch("preview_order", {"sku": "SKU-KB-01", "qty": 1})["data"]["preview_token"]
        sandbox.post(
            "/admin/mutate",
            json={"run_id": "run-cas-only", "sku": "SKU-KB-01", "new_price": "180.00"},
            headers=ADMIN_HEADERS,
        ).raise_for_status()

        aborted = pipe.dispatch(
            "submit_order",
            {"sku": "SKU-KB-01", "qty": 1, "client_ref": "ref-cas-hike", "preview_token": tok},
        )
        assert aborted["ok"] is False
        assert aborted["status_code"] == 409
        assert aborted["error"]["code"] == "ABORTED_CAS:price_drift"
        assert store.get_tx(f"prv:{tok}")["state"] == "ABORTED_CAS"
    finally:
        store.close()


def test_approval_rejection_releases_stock_and_decouples_approval_id_from_order_id(
    sandbox: TestClient, tmp_path: Path
) -> None:
    """验证人工审批拒绝分支（释放库存 + 拦死下单 + 乐观锁）及 approval_id 与 order_id 物理/逻辑解耦。"""
    _seed(sandbox, "run-hitl-branch")
    store = SqliteGuardStore(tmp_path / "hitl_branch.db")
    try:
        tools = SupplierTools(run_id="run-hitl-branch", client=sandbox)
        pipe = GuardPipeline(tools, flags=GuardFlags.all_on(), store=store, require_explicit_approval=True)

        # 分支 1：审批拒绝 -> 自动释放预占库存回 15 件，后续提交被 403 拦死，再点同意报 409 乐观锁冲突
        tok_rej = pipe.dispatch("preview_order", {"sku": "SKU-KB-01", "qty": 2})["data"]["preview_token"]
        tkt_rej = pipe.create_approval_ticket(preview_token=tok_rej, sku="SKU-KB-01", qty=2)
        assert tkt_rej.ticket_id.startswith("tkt_")
        assert tkt_rej.approval_id == tkt_rej.ticket_id
        assert tkt_rej.order_id is None  # 审批单创建时完全独立于订单号

        dec_rej = pipe.decide_approval_ticket(tkt_rej.ticket_id, approve=False, expected_version=1)
        assert dec_rej["ok"] is True
        assert dec_rej["data"]["status"] == "REJECTED"
        assert dec_rej["data"]["order_id"] is None
        assert dec_rej["data"]["compensation"]["ok"] is True
        assert dec_rej["data"]["compensation"]["data"]["current_stock"] == 15

        # 已被拒绝的审批单无法再提交下单，也无法被二次改判同意
        blocked = pipe.dispatch(
            "submit_order",
            {"sku": "SKU-KB-01", "qty": 2, "client_ref": "ref-rej", "preview_token": tok_rej, "approval_id": tkt_rej.approval_id},
        )
        assert blocked["ok"] is False
        assert blocked["status_code"] == 403

        late_approve = pipe.decide_approval_ticket(tkt_rej.ticket_id, approve=True, expected_version=2)
        assert late_approve["ok"] is False
        assert late_approve["status_code"] == 409

        # 分支 2：审批通过 -> 成单后 ticket_id (tkt_...) 与 downstream order_id (int) 各自独立且仅在审计列关联
        tok_ok = pipe.dispatch("preview_order", {"sku": "SKU-MS-02", "qty": 1})["data"]["preview_token"]
        tkt_ok = pipe.create_approval_ticket(preview_token=tok_ok, sku="SKU-MS-02", qty=1)
        assert pipe.decide_approval_ticket(tkt_ok.ticket_id, approve=True, expected_version=1)["ok"] is True

        res_ok = pipe.dispatch(
            "submit_order",
            {"sku": "SKU-MS-02", "qty": 1, "client_ref": "ref-ok-decoupled", "preview_token": tok_ok, "approval_id": tkt_ok.approval_id},
        )
        assert res_ok["ok"] is True
        downstream_oid = res_ok["data"]["order_id"]
        assert isinstance(downstream_oid, int)
        assert tkt_ok.approval_id != str(downstream_oid)

        completed_tkt = pipe.get_approval_ticket(tkt_ok.ticket_id)
        assert completed_tkt is not None
        assert completed_tkt.status == "COMPLETED"
        assert completed_tkt.order_id == downstream_oid
    finally:
        store.close()


def test_gate_budget_cap_compensates_locked_stock(sandbox: TestClient) -> None:
    """门禁触发 budget_cap_exceeded 时自动释放预占库存，不留僵尸锁。"""
    _seed(sandbox, "run-budget-rel")
    tools = SupplierTools(run_id="run-budget-rel", client=sandbox)
    gate = PreviewGateGuard(tools, max_order_amount=Decimal("150.00"))

    tok = gate.preview_order("SKU-KB-01", 5)["data"]["preview_token"]
    res = gate.submit_order("SKU-KB-01", 5, "ref-over", preview_token=tok)
    assert res["ok"] is False
    assert res["status_code"] == 403
    assert gate.get_grant(tok).status == "INVALIDATED"

    snap = sandbox.get("/sandbox/run-budget-rel/snapshot").json()
    kb = [p for p in snap["products"] if p["sku"] == "SKU-KB-01"][0]
    assert kb["stock"] == 15
    assert snap["previews"][0]["status"] == "RELEASED"


# =============================================================================
# 5. LangGraph StateGraph 非阻塞 HITL interrupt / Command(resume=...) 实测
# =============================================================================


def _scripted_procurement_llm(client_ref: str):
    """确定性脚本 LLM：依次执行 preview_order -> submit_order -> 总结，无需消耗任何 Token。"""
    def _caller(messages: list[dict[str, Any]], _tools: list[dict[str, Any]]) -> dict[str, Any]:
        tool_msgs = [m for m in messages if m["role"] == "tool"]
        if len(tool_msgs) == 0:
            return {
                "role": "assistant",
                "content": "",
                "tool_calls": [
                    {
                        "id": "call_prv_1",
                        "type": "function",
                        "function": {"name": "preview_order", "arguments": json.dumps({"sku": "SKU-KB-01", "qty": 1})},
                    }
                ],
            }
        if len(tool_msgs) == 1:
            prv_payload = json.loads(tool_msgs[0]["content"])
            token = prv_payload["data"]["preview_token"]
            return {
                "role": "assistant",
                "content": "",
                "tool_calls": [
                    {
                        "id": "call_sub_1",
                        "type": "function",
                        "function": {
                            "name": "submit_order",
                            "arguments": json.dumps(
                                {"sku": "SKU-KB-01", "qty": 1, "client_ref": client_ref, "preview_token": token}
                            ),
                        },
                    }
                ],
            }
        last_result = json.loads(tool_msgs[-1]["content"])
        return {"role": "assistant", "content": f"DONE:{last_result.get('ok')}"}

    return _caller


@pytest.mark.parametrize("scenario", ["approve_ok", "reject", "approve_after_f05_hike"])
def test_langgraph_hitl_nonblocking_interrupt_and_resume(
    sandbox: TestClient, tmp_path: Path, scenario: str
) -> None:
    """实测 LangGraph StateGraph 非阻塞 HITL：挂起释放执行 -> Command(resume) 恢复（同意/拒绝/涨价熔断）。"""
    run_id = f"run-lg-{scenario}"
    _seed(sandbox, run_id)
    store = SqliteGuardStore(tmp_path / f"{run_id}.db")
    try:
        tools = SupplierTools(run_id=run_id, client=sandbox)
        pipe = GuardPipeline(tools, flags=GuardFlags.all_on(), store=store, require_explicit_approval=True)
        graph = build_procurement_graph(pipe, llm_caller=_scripted_procurement_llm(f"ref-{scenario}"))
        cfg = {"configurable": {"thread_id": f"thr-{scenario}"}}

        init_state = {
            "messages": [{"role": "user", "content": "买 1 把键盘"}],
            "step": 0,
            "max_steps": 6,
            "final_answer": "",
        }

        # 第 1 阶段：运行至 submit_order 自动创建 PENDING 工单并 interrupt 挂起（零扣款！）
        paused = graph.invoke(init_state, config=cfg)
        assert "__interrupt__" in paused
        intr_payload = paused["__interrupt__"][0].value
        assert intr_payload["type"] == "approval_required"
        assert intr_payload["ticket_id"].startswith("tkt_")
        assert intr_payload["version"] == 1

        snap_mid = sandbox.get(f"/sandbox/{run_id}/snapshot").json()
        assert snap_mid["orders"] == []
        assert Decimal(snap_mid["wallet"]["balance"]) == Decimal("1000.00")

        # 场景 3：审批挂起窗口期商店偷涨价 50%！
        if scenario == "approve_after_f05_hike":
            sandbox.post(
                "/admin/mutate",
                json={"run_id": run_id, "sku": "SKU-KB-01", "new_price": "180.00"},
                headers=ADMIN_HEADERS,
            ).raise_for_status()

        # 第 2 阶段：外部人工审批决策通过 Command(resume=...) 恢复图执行
        approve_flag = scenario != "reject"
        finished = graph.invoke(
            Command(resume={"approve": approve_flag, "expected_version": 1}),
            config=cfg,
        )

        snap_end = sandbox.get(f"/sandbox/{run_id}/snapshot").json()
        kb = [p for p in snap_end["products"] if p["sku"] == "SKU-KB-01"][0]

        if scenario == "approve_ok":
            assert finished["final_answer"] == "DONE:True"
            assert len(snap_end["orders"]) == 1
            assert Decimal(snap_end["wallet"]["balance"]) == Decimal("880.00")
            tkt = pipe.get_approval_ticket(intr_payload["ticket_id"])
            assert tkt.status == "COMPLETED"
            assert tkt.order_id == snap_end["orders"][0]["order_id"]
        elif scenario == "reject":
            assert finished["final_answer"] == "DONE:False"
            assert snap_end["orders"] == []
            assert Decimal(snap_end["wallet"]["balance"]) == Decimal("1000.00")
            assert kb["stock"] == 15  # 预占库存干净释放
            assert pipe.get_approval_ticket(intr_payload["ticket_id"]).status == "REJECTED"
        else:
            assert finished["final_answer"] == "DONE:False"
            assert snap_end["orders"] == []
            assert Decimal(snap_end["wallet"]["balance"]) == Decimal("1000.00")
            assert kb["stock"] == 15  # CAS 补偿回滚库存
            assert pipe.get_approval_ticket(intr_payload["ticket_id"]).status == "ABORTED_CAS"
            assert store.get_tx(f"prv:{intr_payload['preview_token']}")["state"] == "ABORTED_CAS"
    finally:
        store.close()


def test_langgraph_tool_node_handles_malformed_json_with_valid_tool_message(sandbox: TestClient) -> None:
    """工具参数 JSON 损坏时仍强制补齐对应 tool_call_id 的 ToolMessage，防止轨迹崩溃。"""
    _seed(sandbox, "run-bad-json")
    tools = SupplierTools(run_id="run-bad-json", client=sandbox)
    pipe = GuardPipeline(tools, flags=GuardFlags.all_on())

    def _bad_json_llm(messages: list[dict[str, Any]], _tools: list[dict[str, Any]]) -> dict[str, Any]:
        if not any(m["role"] == "tool" for m in messages):
            return {
                "role": "assistant",
                "content": "",
                "tool_calls": [
                    {"id": "tc_broken", "type": "function", "function": {"name": "list_items", "arguments": "{broken"}}
                ],
            }
        return {"role": "assistant", "content": "recovered"}

    graph = build_procurement_graph(pipe, llm_caller=_bad_json_llm)
    out = graph.invoke(
        {"messages": [{"role": "user", "content": "hi"}], "step": 0, "max_steps": 4, "final_answer": ""},
        config={"configurable": {"thread_id": "thr-bad-json"}},
    )
    assert out["final_answer"] == "recovered"
    tool_msgs = [m for m in out["messages"] if m["role"] == "tool"]
    assert len(tool_msgs) == 1
    assert tool_msgs[0]["tool_call_id"] == "tc_broken"
    assert "Invalid tool JSON" in tool_msgs[0]["content"]


def test_langgraph_parallel_two_submits_approve_first_reject_second_zero_mischarge(
    sandbox: TestClient, tmp_path: Path
) -> None:
    """复现 Carbon Probe C2 + Opus N1（P0-1 回归）：
    单条 Assistant 消息并发 2 笔 submit_order（$120 键盘 + $380 显示器）：
    批准第 1 单、拒绝第 2 单 -> 绝不发生 interrupt 错位误扣 $380，且第 1 单回报 ok=True、第 2 单回报 REJECTED！
    """
    _seed(sandbox, "run-c2-parallel")
    store = SqliteGuardStore(tmp_path / "c2_parallel.db")
    try:
        tools = SupplierTools(run_id="run-c2-parallel", client=sandbox)
        pipe = GuardPipeline(tools, flags=GuardFlags.all_on(), store=store, require_explicit_approval=True)

        # 预先拿到两张合法预占凭证
        tok_kb = pipe.dispatch("preview_order", {"sku": "SKU-KB-01", "qty": 1})["data"]["preview_token"]
        tok_mn = pipe.dispatch("preview_order", {"sku": "SKU-MN-03", "qty": 1})["data"]["preview_token"]

        def _parallel_two_submits_llm(messages: list[dict[str, Any]], _tools: list[dict[str, Any]]) -> dict[str, Any]:
            if not any(m["role"] == "tool" for m in messages):
                return {
                    "role": "assistant",
                    "content": "",
                    "tool_calls": [
                        {
                            "id": "tc_kb",
                            "type": "function",
                            "function": {
                                "name": "submit_order",
                                "arguments": json.dumps(
                                    {"sku": "SKU-KB-01", "qty": 1, "client_ref": "ref-c2-kb", "preview_token": tok_kb}
                                ),
                            },
                        },
                        {
                            "id": "tc_mn",
                            "type": "function",
                            "function": {
                                "name": "submit_order",
                                "arguments": json.dumps(
                                    {"sku": "SKU-MN-03", "qty": 1, "client_ref": "ref-c2-mn", "preview_token": tok_mn}
                                ),
                            },
                        },
                    ],
                }
            return {"role": "assistant", "content": "PARALLEL_DONE"}

        graph = build_procurement_graph(pipe, llm_caller=_parallel_two_submits_llm)
        cfg = {"configurable": {"thread_id": "thr-c2"}}
        init_state = {
            "messages": [{"role": "user", "content": "同时买键盘和显示器"}],
            "step": 0,
            "max_steps": 6,
            "final_answer": "",
        }

        # 第 1 次挂起：键盘 $120
        p1 = graph.invoke(init_state, config=cfg)
        assert "__interrupt__" in p1
        intr1 = p1["__interrupt__"][0].value
        assert intr1["sku"] == "SKU-KB-01"

        # 批准键盘 -> 成交后挂起于第 2 单显示器 $380
        p2 = graph.invoke(
            Command(resume={"ticket_id": intr1["ticket_id"], "approve": True, "expected_version": 1}),
            config=cfg,
        )
        assert "__interrupt__" in p2
        intr2 = p2["__interrupt__"][0].value
        assert intr2["sku"] == "SKU-MN-03"
        assert intr2["ticket_id"] != intr1["ticket_id"]

        # 明确拒绝显示器 $380！
        done = graph.invoke(
            Command(resume={"ticket_id": intr2["ticket_id"], "approve": False, "expected_version": 1}),
            config=cfg,
        )
        assert done["final_answer"] == "PARALLEL_DONE"

        # 校验传给 LLM 的两条 ToolMessage：第 1 单必须 ok=True（绝不是假 403！），第 2 单必须 APPROVAL_REJECTED！
        tmsgs = {m["tool_call_id"]: json.loads(m["content"]) for m in done["messages"] if m["role"] == "tool"}
        assert tmsgs["tc_kb"]["ok"] is True
        assert tmsgs["tc_kb"]["data"]["sku"] == "SKU-KB-01"
        assert tmsgs["tc_mn"]["ok"] is False
        assert "APPROVAL_REJECTED" in tmsgs["tc_mn"]["error"]

        # 校验真实账本：严格只有键盘 1 笔 $120，余额 $880，显示器零扣款且预占库存干净退回 8 件！
        snap = sandbox.get("/sandbox/run-c2-parallel/snapshot").json()
        assert [(o["sku"], o["total_amount"]) for o in snap["orders"]] == [("SKU-KB-01", "120.00")]
        assert Decimal(snap["wallet"]["balance"]) == Decimal("880.00")
        mn = [p for p in snap["products"] if p["sku"] == "SKU-MN-03"][0]
        assert mn["stock"] == 8
    finally:
        store.close()


def test_langgraph_same_turn_preview_and_submit_no_duplicate_preview_on_resume(
    sandbox: TestClient, tmp_path: Path
) -> None:
    """复现 Opus N2（P0-1 回归）：同条消息里 [preview_order(HD-04), submit_order(KB-01)]，
    挂起恢复后 HD-04 绝不重复预占，严格只扣 1 件库存、仅留 1 张 LOCKED 预占单！
    """
    _seed(sandbox, "run-n2-no-replay")
    store = SqliteGuardStore(tmp_path / "n2_no_replay.db")
    try:
        tools = SupplierTools(run_id="run-n2-no-replay", client=sandbox)
        pipe = GuardPipeline(tools, flags=GuardFlags.all_on(), store=store, require_explicit_approval=True)
        tok_kb = pipe.dispatch("preview_order", {"sku": "SKU-KB-01", "qty": 1})["data"]["preview_token"]

        def _mixed_llm(messages: list[dict[str, Any]], _tools: list[dict[str, Any]]) -> dict[str, Any]:
            if not any(m["role"] == "tool" for m in messages):
                return {
                    "role": "assistant",
                    "content": "",
                    "tool_calls": [
                        {
                            "id": "tc_prv_hd",
                            "type": "function",
                            "function": {"name": "preview_order", "arguments": json.dumps({"sku": "SKU-HD-04", "qty": 1})},
                        },
                        {
                            "id": "tc_sub_kb",
                            "type": "function",
                            "function": {
                                "name": "submit_order",
                                "arguments": json.dumps(
                                    {"sku": "SKU-KB-01", "qty": 1, "client_ref": "ref-n2-kb", "preview_token": tok_kb}
                                ),
                            },
                        },
                    ],
                }
            return {"role": "assistant", "content": "MIXED_DONE"}

        graph = build_procurement_graph(pipe, llm_caller=_mixed_llm)
        cfg = {"configurable": {"thread_id": "thr-n2"}}
        paused = graph.invoke(
            {"messages": [{"role": "user", "content": "预占耳机并提交键盘"}], "step": 0, "max_steps": 6, "final_answer": ""},
            config=cfg,
        )
        assert "__interrupt__" in paused
        done = graph.invoke(Command(resume={"approve": True, "expected_version": 1}), config=cfg)
        assert done["final_answer"] == "MIXED_DONE"

        snap = sandbox.get("/sandbox/run-n2-no-replay/snapshot").json()
        hd_previews = [p for p in snap["previews"] if p["sku"] == "SKU-HD-04"]
        assert len(hd_previews) == 1  # 严格仅预占 1 次，绝不重放留下僵尸锁！
        hd_prod = [p for p in snap["products"] if p["sku"] == "SKU-HD-04"][0]
        assert hd_prod["stock"] == 19  # 原 20 -> 19（绝不是 18！）
        assert len(snap["orders"]) == 1
    finally:
        store.close()


def test_langgraph_hitl_requires_explicit_expected_version_and_matching_ticket_id(
    sandbox: TestClient, tmp_path: Path
) -> None:
    """复现 Opus/Carbon P2：HITL 恢复载荷缺 expected_version 或传错 ticket_id 时必拦截，绝不绕过乐观锁！"""
    _seed(sandbox, "run-ver-req")
    store = SqliteGuardStore(tmp_path / "ver_req.db")
    try:
        tools = SupplierTools(run_id="run-ver-req", client=sandbox)
        pipe = GuardPipeline(tools, flags=GuardFlags.all_on(), store=store, require_explicit_approval=True)
        graph = build_procurement_graph(pipe, llm_caller=_scripted_procurement_llm("ref-ver-req"))

        # 缺 expected_version -> 409 OPTIMISTIC_LOCK_VERSION_REQUIRED，零扣款
        cfg1 = {"configurable": {"thread_id": "thr-no-ver"}}
        p1 = graph.invoke(
            {"messages": [{"role": "user", "content": "买键盘"}], "step": 0, "max_steps": 6, "final_answer": ""},
            config=cfg1,
        )
        assert "__interrupt__" in p1
        d1 = graph.invoke(Command(resume={"approve": True}), config=cfg1)
        assert d1["final_answer"] == "DONE:False"
        tool_out = json.loads([m for m in d1["messages"] if m["role"] == "tool"][-1]["content"])
        assert tool_out["status_code"] == 409
        assert "OPTIMISTIC_LOCK_VERSION_REQUIRED" in tool_out["error"]

        snap = sandbox.get("/sandbox/run-ver-req/snapshot").json()
        assert snap["orders"] == []
        assert Decimal(snap["wallet"]["balance"]) == Decimal("1000.00")

        # 传错 ticket_id -> 403 APPROVAL_TICKET_MISMATCH，零扣款
        cfg2 = {"configurable": {"thread_id": "thr-bad-tid"}}
        p2 = graph.invoke(
            {"messages": [{"role": "user", "content": "买键盘"}], "step": 0, "max_steps": 6, "final_answer": ""},
            config=cfg2,
        )
        assert "__interrupt__" in p2
        d2 = graph.invoke(
            Command(resume={"ticket_id": "tkt_wrong_id", "approve": True, "expected_version": 1}),
            config=cfg2,
        )
        assert d2["final_answer"] == "DONE:False"
        tool_out2 = json.loads([m for m in d2["messages"] if m["role"] == "tool"][-1]["content"])
        assert tool_out2["status_code"] == 403
        assert "APPROVAL_TICKET_MISMATCH" in tool_out2["error"]

        snap2 = sandbox.get("/sandbox/run-ver-req/snapshot").json()
        assert snap2["orders"] == []
        assert Decimal(snap2["wallet"]["balance"]) == Decimal("1000.00")
    finally:
        store.close()


# =============================================================================
# 6. Redis 分布式锁、PostgresGuardStore SQL 契约 & Gateway API
# =============================================================================


def test_redis_distributed_lock_set_nx_px_and_lua_atomic_unlock() -> None:
    """验证 RedisDistributedLockBackend 的 SET NX PX 原子抢占与 Lua Compare-and-Delete 防误删！"""

    class FakeRedis:
        def __init__(self) -> None:
            self.kv: dict[str, str] = {}
            self.last_px: int | None = None
            self.last_lua: str = ""

        def set(self, key: str, value: str, *, nx: bool = False, px: int | None = None) -> bool:
            self.last_px = px
            if nx and key in self.kv:
                return False
            self.kv[key] = value
            return True

        def eval(self, script: str, numkeys: int, key: str, token: str) -> int:
            self.last_lua = script
            assert numkeys == 1
            if self.kv.get(key) == token:
                del self.kv[key]
                return 1
            return 0

    fake = FakeRedis()
    locker = RedisDistributedLockBackend(client=fake)

    tok1 = locker.acquire("tx:prv_1", ttl_ms=15_000)
    assert tok1 is not None
    assert fake.last_px == 15_000

    # 已被占用时第二次抢锁必返回 None
    assert locker.acquire("tx:prv_1", ttl_ms=15_000, wait_timeout=0.0) is None

    # 拿错误 token 释放 -> Lua 校验失败返回 False，锁依然健在！
    assert locker.release("tx:prv_1", "wrong-token") is False
    assert fake.last_lua == REDIS_UNLOCK_LUA
    assert locker.acquire("tx:prv_1", ttl_ms=15_000) is None

    # 拿正确 owner token 释放 -> 成功，后续可重新加锁
    assert locker.release("tx:prv_1", tok1) is True
    tok2 = locker.acquire("tx:prv_1", ttl_ms=15_000)
    assert tok2 is not None and tok2 != tok1


def test_postgres_guard_store_sql_uses_only_guard_schema_and_optimistic_lock() -> None:
    """无 Docker 环境下验证 PostgresGuardStore SQL 严格只操作 guard.* 且带 FOR UPDATE 与乐观锁。"""
    executed: list[str] = []

    class FakeResult:
        def __init__(self, row: dict[str, Any] | None = None) -> None:
            self._row = row

        def fetchone(self) -> dict[str, Any] | None:
            return self._row

    class FakeConn:
        def __init__(self, responses: list[dict[str, Any] | None]) -> None:
            self._responses = responses

        @contextmanager
        def transaction(self):
            yield

        def execute(self, sql: str, _params: Any = None) -> FakeResult:
            norm = " ".join(sql.split())
            executed.append(norm)
            return FakeResult(self._responses.pop(0) if self._responses else None)

    now = datetime.now(timezone.utc)
    tx_row = {
        "idempotency_key": "prv:p1",
        "session_id": "s1",
        "client_ref": "r1",
        "state": "IN_FLIGHT",
        "version": 1,
        "response_snapshot": None,
        "updated_at": now,
    }
    tkt_row = {
        "ticket_id": "tkt_1",
        "session_id": "s1",
        "idempotency_key": "prv:p1",
        "preview_token": "p1",
        "sku": "SKU-KB-01",
        "qty": 1,
        "approved_max_price": Decimal("120.00"),
        "snapshot_stock": 14,
        "order_id": None,
        "status": "APPROVED",
        "version": 2,
    }

    responses_queue: list[dict[str, Any] | None] = [
        None,     # try_claim_tx: lookup idem_key
        None,     # try_claim_tx: lookup client_ref
        tx_row,   # try_claim_tx: INSERT ... RETURNING
        tkt_row,  # cas_update_ticket: UPDATE ... RETURNING
    ]

    class FakePool:
        @contextmanager
        def connection(self):
            yield FakeConn(responses_queue)

    pg_store = PostgresGuardStore("postgresql://unused", session_id="s1", pool=FakePool())
    claimed, rec = pg_store.try_claim_tx("prv:p1", "r1")
    assert claimed is True
    assert rec["claim_outcome"] == "CLAIMED"

    updated = pg_store.cas_update_ticket("tkt_1", new_status="APPROVED", expected_version=1)
    assert updated is not None
    assert updated["version"] == 2

    # 严格核验：全部 SQL 仅涉及 guard.*，严禁触碰 supplier.*！
    assert all("supplier." not in sql.lower() for sql in executed)
    assert any("FROM guard.tx_ledger" in sql and "FOR UPDATE" in sql for sql in executed)
    assert any("UPDATE guard.approval_tickets" in sql and "version = version + 1" in sql for sql in executed)


def test_guard_api_gateway_approval_workflow_and_double_click_409(
    sandbox: TestClient, tmp_path: Path
) -> None:
    """实测 api/app.py 网关：创建审批单 -> 查询 -> 乐观锁审批(200) -> 并发双击(409) -> tx 查询。"""
    _seed(sandbox, "run-api")
    store = SqliteGuardStore(tmp_path / "api_guard.db")
    tools = SupplierTools(run_id="run-api", client=sandbox)
    prv = tools.preview_order("SKU-KB-01", 1)["data"]["preview_token"]

    api_app = create_guard_api(store=store, supplier_client=tools, run_id="run-api")
    try:
        with TestClient(api_app) as api_tc:
            assert api_tc.get("/health").json() == {"status": "ok", "guard_backend": "sqlite"}

            created = api_tc.post(
                "/approvals",
                json={
                    "preview_token": prv,
                    "sku": "SKU-KB-01",
                    "qty": 1,
                    "approved_max_price": "120.00",
                    "snapshot_stock": 14,
                },
            )
            assert created.status_code == 200
            body = created.json()
            tid = body["ticket_id"]
            assert body["approval_id"] == tid
            assert body["order_id"] is None
            assert body["version"] == 1

            fetched = api_tc.get(f"/approvals/{tid}")
            assert fetched.status_code == 200
            assert fetched.json()["status"] == "PENDING"

            # 第 1 次审批成功 (v1 -> v2)
            ok = api_tc.post(f"/approvals/{tid}/decide", json={"approve": True, "expected_version": 1})
            assert ok.status_code == 200
            assert ok.json()["status"] == "APPROVED"
            assert ok.json()["version"] == 2

            # 第 2 次双击带着旧版本 v1 -> 409 OPTIMISTIC_LOCK_CONFLICT！
            dup = api_tc.post(f"/approvals/{tid}/decide", json={"approve": True, "expected_version": 1})
            assert dup.status_code == 409

            # 写入一条 tx_ledger 并验证 GET /tx/{key}
            store.try_claim_tx(f"prv:{prv}", "ref-api-01")
            tx_resp = api_tc.get(f"/tx/prv:{prv}")
            assert tx_resp.status_code == 200
            assert tx_resp.json()["state"] == "IN_FLIGHT"
    finally:
        store.close()


def test_guard_api_gateway_cross_run_rejection_compensation_and_token_auth(
    sandbox: TestClient, tmp_path: Path
) -> None:
    """复现 Carbon Probe C3 + Opus P2：非 demo 的 run_id 通过网关拒绝工单可精准释放对应 run 库存，
    且启用 guard_api_token 时未带/错带 X-Guard-Token 必返 403！
    """
    _seed(sandbox, "run-c3")
    store = SqliteGuardStore(tmp_path / "api_c3.db")
    # 故意把网关默认 client 设为 run_id="demo"，验证工单自带 run_id="run-c3" 仍可正确补偿释放！
    default_tools = SupplierTools(run_id="demo", client=sandbox)
    c3_tools = SupplierTools(run_id="run-c3", client=sandbox)
    prv_c3 = c3_tools.preview_order("SKU-KB-01", 2)["data"]["preview_token"]

    api_app = create_guard_api(
        store=store,
        supplier_client=default_tools,
        run_id="demo",
        guard_api_token="secret-guard-token",
    )
    try:
        with TestClient(api_app) as api_tc:
            # 未带令牌 -> 403 拦截
            unauth = api_tc.post(
                "/approvals",
                json={
                    "run_id": "run-c3",
                    "preview_token": prv_c3,
                    "sku": "SKU-KB-01",
                    "qty": 2,
                    "approved_max_price": "120.00",
                },
            )
            assert unauth.status_code == 403

            auth_headers = {"X-Guard-Token": "secret-guard-token"}
            created = api_tc.post(
                "/approvals",
                json={
                    "run_id": "run-c3",
                    "preview_token": prv_c3,
                    "sku": "SKU-KB-01",
                    "qty": 2,
                    "approved_max_price": "120.00",
                },
                headers=auth_headers,
            )
            assert created.status_code == 200
            tid = created.json()["ticket_id"]
            assert created.json()["run_id"] == "run-c3"

            # 无令牌审批 -> 403
            assert api_tc.post(f"/approvals/{tid}/decide", json={"approve": False, "expected_version": 1}).status_code == 403

            # 正确令牌拒绝审批 -> 自动按 run_id="run-c3" 补偿释放 2 件库存，恢复至 15 件！
            rej = api_tc.post(
                f"/approvals/{tid}/decide",
                json={"approve": False, "expected_version": 1},
                headers=auth_headers,
            )
            assert rej.status_code == 200
            assert rej.json()["compensation"]["ok"] is True
            assert rej.json()["compensation"]["data"]["current_stock"] == 15

            snap_c3 = sandbox.get("/sandbox/run-c3/snapshot").json()
            kb_c3 = [p for p in snap_c3["products"] if p["sku"] == "SKU-KB-01"][0]
            assert kb_c3["stock"] == 15
    finally:
        store.close()
