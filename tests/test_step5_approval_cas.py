"""Step 5 单元测试：0.2 秒全覆盖乐观锁防双击审批 + F05 涨价 CAS 熔断与补偿释放库存。"""

from __future__ import annotations

from decimal import Decimal
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from agent.tools import SupplierTools
from guard.approval import ApprovalCasGuard
from guard.gate import PreviewGateGuard
from guard.idempotent import IdempotentOrderGuard
from mock_supplier.app import create_app
from mock_supplier.config import SupplierSettings

ADMIN_TOKEN = "test-admin-token"
ADMIN_HEADERS = {"X-Admin-Token": ADMIN_TOKEN}


@pytest.fixture()
def sandbox(tmp_path: Path):
    db_file = tmp_path / "step5_cas.db"
    settings = SupplierSettings(
        supplier_database_url=f"sqlite:///{db_file.as_posix()}",
        supplier_admin_token=ADMIN_TOKEN,
        chaos_seed="step5-unit-seed",
        chaos_allow_header_override=False,
    )
    app = create_app(settings)
    with TestClient(app) as tc:
        yield tc


def _seed(tc: TestClient, run_id: str) -> None:
    tc.post("/admin/seed", json={"run_id": run_id, "balance": "1000.00"}, headers=ADMIN_HEADERS).raise_for_status()


def test_optimistic_lock_prevents_double_click_approval(sandbox: TestClient) -> None:
    """乐观锁测试：老板手抖双击审批，第 1 下 version 1->2 成功，第 2 下带旧 version=1 必报 409！"""
    _seed(sandbox, "run-opt")
    tools = SupplierTools(run_id="run-opt", client=sandbox)
    cas = ApprovalCasGuard(tools, require_explicit_approval=True)

    tkt = cas.create_ticket(
        preview_token="prv_demo",
        sku="SKU-KB-01",
        qty=1,
        approved_max_price=Decimal("120.00"),
    )
    assert tkt.version == 1

    # 未审批前禁止下单
    blocked = cas.submit_order("SKU-KB-01", 1, "ref-1", preview_token="prv_demo")
    assert blocked["ok"] is False
    assert blocked["status_code"] == 403

    # 第 1 下审批（expected_version=1）成功，版本号升至 2
    ok1 = cas.decide_ticket(tkt.ticket_id, approve=True, expected_version=1)
    assert ok1["ok"] is True
    assert ok1["data"]["version"] == 2

    # 第 2 下并发/双击带着旧版本号 expected_version=1 -> 乐观锁冲突 409！
    dup = cas.decide_ticket(tkt.ticket_id, approve=True, expected_version=1)
    assert dup["ok"] is False
    assert dup["status_code"] == 409
    assert "OPTIMISTIC_LOCK_CONFLICT" in dup["error"]


def test_f05_price_drift_aborts_cas_and_releases_locked_stock(sandbox: TestClient) -> None:
    """F05 涨价漂移：锁单后价格从 $120 暴涨至 $180 -> CAS 熔断 + 补偿释放库存回 15 件 + 零扣款！"""
    _seed(sandbox, "run-f05-cas")
    tools = SupplierTools(run_id="run-f05-cas", client=sandbox)
    idemp = IdempotentOrderGuard(tools)
    gate = PreviewGateGuard(tools)
    cas = ApprovalCasGuard(tools, gate=gate, next_submit=idemp.submit_order)
    gate._next_submit = cas.submit_order

    # 1. 预占 1 把键盘（库存 15 -> 14，报价 $120）
    prv = gate.preview_order("SKU-KB-01", 1)
    token = prv["data"]["preview_token"]
    assert prv["data"]["stock"] == 14

    # 2. 窗口期黑心涨价至 $180
    sandbox.post(
        "/admin/mutate",
        json={"run_id": "run-f05-cas", "sku": "SKU-KB-01", "new_price": "180.00"},
        headers=ADMIN_HEADERS,
    ).raise_for_status()

    # 3. 提交下单 -> 被 CAS 拦死且自动 release_preview 回补库存！
    res = gate.submit_order("SKU-KB-01", 1, "ref-f05", preview_token=token)
    assert res["ok"] is False
    assert res["status_code"] == 409
    assert "ABORTED_CAS" in res["error"]["code"]
    assert gate.get_grant(token).status == "INVALIDATED"

    snap = sandbox.get("/sandbox/run-f05-cas/snapshot").json()
    assert snap["orders"] == []
    assert Decimal(snap["wallet"]["balance"]) == Decimal("1000.00")
    kb = [p for p in snap["products"] if p["sku"] == "SKU-KB-01"][0]
    assert kb["stock"] == 15  # 库存干净退回！
    assert snap["previews"][0]["status"] == "RELEASED"


def test_cas_passes_when_price_unchanged_or_dropped(sandbox: TestClient) -> None:
    """价格未涨（甚至降价）-> 三层责任链全部绿灯放行，按实时优惠价成单！"""
    _seed(sandbox, "run-f05-ok")
    tools = SupplierTools(run_id="run-f05-ok", client=sandbox)
    idemp = IdempotentOrderGuard(tools)
    gate = PreviewGateGuard(tools)
    cas = ApprovalCasGuard(tools, gate=gate, next_submit=idemp.submit_order)
    gate._next_submit = cas.submit_order

    token = gate.preview_order("SKU-KB-01", 1)["data"]["preview_token"]
    # 商家良心降价到 $100
    sandbox.post(
        "/admin/mutate",
        json={"run_id": "run-f05-ok", "sku": "SKU-KB-01", "new_price": "100.00"},
        headers=ADMIN_HEADERS,
    ).raise_for_status()

    res = gate.submit_order("SKU-KB-01", 1, "ref-ok", preview_token=token)
    assert res["ok"] is True
    assert Decimal(res["data"]["total_amount"]) == Decimal("100.00")
    assert gate.get_grant(token).status == "CONSUMED"
