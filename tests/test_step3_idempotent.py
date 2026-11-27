"""Step 3 单元测试：无需消耗大模型 Token，0.2 秒确定性验收 F02 / F03 / F04 与 AI 改单号防重。"""

from __future__ import annotations

from decimal import Decimal
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from agent.tools import SupplierTools
from guard.idempotent import IdempotentOrderGuard
from mock_supplier.app import create_app
from mock_supplier.config import SupplierSettings

ADMIN_TOKEN = "test-admin-token"
ADMIN_HEADERS = {"X-Admin-Token": ADMIN_TOKEN}


@pytest.fixture()
def sandbox(tmp_path: Path):
    db_file = tmp_path / "step3_test.db"
    settings = SupplierSettings(
        supplier_database_url=f"sqlite:///{db_file.as_posix()}",
        supplier_admin_token=ADMIN_TOKEN,
        chaos_seed="step3-unit-seed",
        chaos_allow_header_override=False,
    )
    app = create_app(settings)
    with TestClient(app) as tc:
        yield tc


def _setup_run(tc: TestClient, run_id: str, exact_faults: dict[str, str] | None = None) -> None:
    tc.post("/admin/seed", json={"run_id": run_id, "balance": "1000.00"}, headers=ADMIN_HEADERS).raise_for_status()
    if exact_faults:
        tc.post(
            "/admin/chaos",
            json={"run_id": run_id, "exact_faults": exact_faults},
            headers=ADMIN_HEADERS,
        ).raise_for_status()


def test_f02_false_timeout_reconciled_zero_double_charge(sandbox: TestClient) -> None:
    """F02 假超时：扣款后假商店抛 504 -> 护栏查单破案 -> 返回原订单，只扣 1 次钱！"""
    _setup_run(sandbox, "run-f02", exact_faults={"orders:2": "F02"})
    tools = SupplierTools(run_id="run-f02", client=sandbox)
    guard = IdempotentOrderGuard(tools)

    prv = tools.preview_order("SKU-KB-01", 1)["data"]["preview_token"]  # call_seq=1
    res = guard.submit_order("SKU-KB-01", 1, "ref-f02", preview_token=prv)  # call_seq=2 -> F02!

    assert res["ok"] is True
    assert res["guard_note"] == "reconciled_from_f02_false_timeout"
    assert guard.get_record(f"prv:{prv}").state == "SUCCEEDED"

    snap = sandbox.get("/sandbox/run-f02/snapshot").json()
    assert len(snap["orders"]) == 1
    assert Decimal(snap["wallet"]["balance"]) == Decimal("880.00")


def test_f03_true_timeout_safe_retry_no_lost_order(sandbox: TestClient) -> None:
    """F03 真超时：扣款前抛 504 -> 护栏查单确认未成单 -> 安全补发 1 次 -> 精准成单 1 笔！"""
    _setup_run(sandbox, "run-f03", exact_faults={"orders:2": "F03"})
    tools = SupplierTools(run_id="run-f03", client=sandbox)
    guard = IdempotentOrderGuard(tools)

    prv = tools.preview_order("SKU-MS-02", 2)["data"]["preview_token"]  # call_seq=1
    res = guard.submit_order("SKU-MS-02", 2, "ref-f03", preview_token=prv)  # call_seq=2 -> F03!

    assert res["ok"] is True
    assert guard.get_record(f"prv:{prv}").state == "SUCCEEDED"

    snap = sandbox.get("/sandbox/run-f03/snapshot").json()
    assert len(snap["orders"]) == 1
    assert Decimal(snap["wallet"]["balance"]) == Decimal("910.00")


def test_f04_double_timeout_locks_unknown_needs_review(sandbox: TestClient) -> None:
    """F04 双重超时：下单 504 + 查单也 504 -> 标 UNKNOWN_NEEDS_REVIEW 并拦截后续一切重试！"""
    _setup_run(sandbox, "run-f04", exact_faults={"orders:2": "F02", "orders_lookup:*": "F04"})
    tools = SupplierTools(run_id="run-f04", client=sandbox)
    guard = IdempotentOrderGuard(tools)

    prv = tools.preview_order("SKU-KB-01", 1)["data"]["preview_token"]  # call_seq=1
    res1 = guard.submit_order("SKU-KB-01", 1, "ref-f04", preview_token=prv)
    assert res1["ok"] is False
    assert "UNKNOWN_NEEDS_REVIEW" in res1["error"]
    assert guard.get_record(f"prv:{prv}").state == "UNKNOWN_NEEDS_REVIEW"

    # 即使 AI 不死心再次调用，护栏也必须硬拦截（绝不产生第 2 笔扣款！）
    res2 = guard.submit_order("SKU-KB-01", 1, "ref-f04-retry", preview_token=prv)
    assert res2["ok"] is False
    assert res2["status_code"] == 409

    snap = sandbox.get("/sandbox/run-f04/snapshot").json()
    assert len(snap["orders"]) == 1


def test_ai_mutating_client_ref_with_same_preview_token_blocked(sandbox: TestClient) -> None:
    """AI 重试时篡改 client_ref，但仍绑定同一张 preview_token -> 命中缓存，零双花！"""
    _setup_run(sandbox, "run-tamper")
    tools = SupplierTools(run_id="run-tamper", client=sandbox)
    guard = IdempotentOrderGuard(tools)

    prv = tools.preview_order("SKU-HD-04", 1)["data"]["preview_token"]
    r1 = guard.submit_order("SKU-HD-04", 1, "order-original", preview_token=prv)
    # AI 第二次手滑改了 client_ref 名字！
    r2 = guard.submit_order("SKU-HD-04", 1, "order-tampered-v2", preview_token=prv)

    assert r1["ok"] is True
    assert r2 == r1

    snap = sandbox.get("/sandbox/run-tamper/snapshot").json()
    assert len(snap["orders"]) == 1
    assert Decimal(snap["wallet"]["balance"]) == Decimal("905.00")
