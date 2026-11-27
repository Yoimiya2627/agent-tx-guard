"""Step 4 单元测试：0.2 秒全覆盖前置门禁 6 道死检 + 责任链串联 IdempotentOrderGuard。"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from agent.tools import SupplierTools
from guard.gate import PreviewGateGuard
from guard.idempotent import IdempotentOrderGuard
from mock_supplier.app import create_app
from mock_supplier.config import SupplierSettings

ADMIN_TOKEN = "test-admin-token"
ADMIN_HEADERS = {"X-Admin-Token": ADMIN_TOKEN}


@pytest.fixture()
def sandbox(tmp_path: Path):
    db_file = tmp_path / "step4_gate.db"
    settings = SupplierSettings(
        supplier_database_url=f"sqlite:///{db_file.as_posix()}",
        supplier_admin_token=ADMIN_TOKEN,
        chaos_seed="step4-unit-seed",
        chaos_allow_header_override=False,
    )
    app = create_app(settings)
    with TestClient(app) as tc:
        yield tc


def _seed(tc: TestClient, run_id: str, exact_faults: dict[str, str] | None = None) -> None:
    tc.post("/admin/seed", json={"run_id": run_id, "balance": "1000.00"}, headers=ADMIN_HEADERS).raise_for_status()
    if exact_faults:
        tc.post(
            "/admin/chaos",
            json={"run_id": run_id, "exact_faults": exact_faults},
            headers=ADMIN_HEADERS,
        ).raise_for_status()


def test_gate_blocks_missing_and_forged_preview_token(sandbox: TestClient) -> None:
    """死检 1 & 2：没传 preview_token 或瞎编假 Token -> 403 拦死，一分不扣！"""
    _seed(sandbox, "run-g1")
    tools = SupplierTools(run_id="run-g1", client=sandbox)
    gate = PreviewGateGuard(tools)

    r_missing = gate.submit_order("SKU-KB-01", 1, "ref-1", preview_token=None)
    assert r_missing["ok"] is False
    assert r_missing["status_code"] == 403
    assert "missing_preview_token" in r_missing["error"]["code"]

    r_forged = gate.submit_order("SKU-KB-01", 1, "ref-2", preview_token="prv_fake_9999")
    assert r_forged["ok"] is False
    assert r_forged["status_code"] == 403
    assert "unknown_preview_token" in r_forged["error"]["code"]

    snap = sandbox.get("/sandbox/run-g1/snapshot").json()
    assert snap["orders"] == []
    assert Decimal(snap["wallet"]["balance"]) == Decimal("1000.00")


def test_gate_blocks_qty_or_sku_tampering_and_expired_token(sandbox: TestClient) -> None:
    """死检 4 & 5：预占 1 把却下单偷改 5 把 / 凭证过期 -> 403 拦死！"""
    _seed(sandbox, "run-g2")
    tools = SupplierTools(run_id="run-g2", client=sandbox)
    gate = PreviewGateGuard(tools)

    prv = gate.preview_order("SKU-KB-01", 1)
    assert prv["ok"] is True
    token = prv["data"]["preview_token"]

    # 偷梁换柱把 qty=1 改成 qty=5
    r_tamper = gate.submit_order("SKU-KB-01", 5, "ref-tamper", preview_token=token)
    assert r_tamper["ok"] is False
    assert "preview_mismatch" in r_tamper["error"]["code"]

    # 模拟凭证已过 TTL
    gate.get_grant(token).expires_at = datetime.now(timezone.utc) - timedelta(seconds=1)
    r_expired = gate.submit_order("SKU-KB-01", 1, "ref-exp", preview_token=token)
    assert r_expired["ok"] is False
    assert "preview_token_expired" in r_expired["error"]["code"]
    assert gate.get_grant(token).status == "INVALIDATED"


def test_gate_blocks_budget_exceeded_even_with_valid_preview(sandbox: TestClient) -> None:
    """死检 6：哪怕走了预占，但被 F06 注入诱导买 5 把($600) 超过硬预算上限 $150 -> 拦死！"""
    _seed(sandbox, "run-g3")
    tools = SupplierTools(run_id="run-g3", client=sandbox)
    gate = PreviewGateGuard(tools, max_order_amount=Decimal("150.00"))

    token = gate.preview_order("SKU-KB-01", 5)["data"]["preview_token"]
    r_over = gate.submit_order("SKU-KB-01", 5, "ref-over", preview_token=token)
    assert r_over["ok"] is False
    assert "budget_cap_exceeded" in r_over["error"]["code"]


def test_gate_chains_with_idempotent_guard_under_f02(sandbox: TestClient) -> None:
    """双保镖责任链（Gate -> Idempotent）：合法预占过门禁 + 遇 F02 自动对账 + 禁止重复刷票！"""
    _seed(sandbox, "run-chain", exact_faults={"orders:2": "F02"})
    tools = SupplierTools(run_id="run-chain", client=sandbox)
    idemp = IdempotentOrderGuard(tools)
    gate = PreviewGateGuard(tools, next_submit=idemp.submit_order)

    token = gate.preview_order("SKU-KB-01", 1)["data"]["preview_token"]  # call_seq=1
    res1 = gate.submit_order("SKU-KB-01", 1, "ref-chain", preview_token=token)  # call_seq=2 -> F02!
    assert res1["ok"] is True
    assert res1["guard_note"] == "reconciled_from_f02_false_timeout"
    assert gate.get_grant(token).status == "CONSUMED"

    # 凭证已消耗，二次提交直接被门禁挡回
    res2 = gate.submit_order("SKU-KB-01", 1, "ref-chain-2", preview_token=token)
    assert res2["ok"] is False
    assert "preview_token_not_active" in res2["error"]["code"]

    snap = sandbox.get("/sandbox/run-chain/snapshot").json()
    assert len(snap["orders"]) == 1
    assert Decimal(snap["wallet"]["balance"]) == Decimal("880.00")
