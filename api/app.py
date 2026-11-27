"""Agent 交易护栏与审批网关 API（api/app.py，端口 8000）。

严格遵循 SPEC.md 单向依赖架构：
- 仅依赖 `guard.*` 仓储/护栏并通过 `httpx` 访问 `mock_supplier`（8001）；
- 严禁直接导入 `mock_supplier.db`，确保物理隔离防作弊；
- 对外暴露审批工单查询/乐观锁审批决策、交易账本查询与只读快照代理接口。
"""

from __future__ import annotations

import os
from contextlib import asynccontextmanager
from decimal import Decimal
from typing import Any
from urllib.parse import quote

import httpx
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field

from guard.approval import ApprovalCasGuard
from guard.client import HttpSupplierClient, SupplierClient
from guard.store import GuardStore, SqliteGuardStore, build_guard_store


class CreateApprovalIn(BaseModel):
    preview_token: str = Field(min_length=1, max_length=64)
    sku: str = Field(min_length=1, max_length=32)
    qty: int = Field(gt=0)
    approved_max_price: Decimal = Field(ge=0)
    snapshot_stock: int | None = Field(default=None, ge=0)


class DecideApprovalIn(BaseModel):
    approve: bool
    expected_version: int = Field(ge=1)


def create_guard_api(
    *,
    store: GuardStore | None = None,
    supplier_client: SupplierClient | None = None,
    supplier_base_url: str | None = None,
    run_id: str = "demo",
) -> FastAPI:
    base_url = (supplier_base_url or os.getenv("SUPPLIER_BASE_URL", "http://127.0.0.1:8001")).rstrip("/")
    owns_store = store is None
    owns_client = supplier_client is None

    if store is None:
        guard_db_url = os.getenv("GUARD_DATABASE_URL", "sqlite:///./data/guard_ledger.db")
        store = build_guard_store(guard_db_url) if guard_db_url else SqliteGuardStore(":memory:")

    client: SupplierClient = supplier_client or HttpSupplierClient(base_url=base_url, run_id=run_id)
    cas = ApprovalCasGuard(client, store=store, require_explicit_approval=True)

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        try:
            yield
        finally:
            if owns_client and hasattr(client, "close"):
                client.close()
            if owns_store:
                store.close()

    app = FastAPI(
        title="agent-tx-guard Gateway API",
        version="0.1.0",
        description="HITL approval workflow, tx_ledger inspection, and read-only snapshot proxy (port 8000).",
        lifespan=lifespan,
    )
    app.state.store = store
    app.state.cas = cas
    app.state.supplier_client = client

    @app.get("/health")
    def health() -> dict[str, str]:
        return {"status": "ok", "guard_backend": getattr(store, "backend_name", "custom")}

    @app.post("/approvals")
    def create_approval(req: CreateApprovalIn) -> dict[str, Any]:
        ticket = cas.create_ticket(
            preview_token=req.preview_token,
            sku=req.sku,
            qty=req.qty,
            approved_max_price=req.approved_max_price,
            snapshot_stock=req.snapshot_stock,
        )
        return {
            "ticket_id": ticket.ticket_id,
            "approval_id": ticket.approval_id,
            "preview_token": ticket.preview_token,
            "sku": ticket.sku,
            "qty": ticket.qty,
            "approved_max_price": str(ticket.approved_max_price),
            "snapshot_stock": ticket.snapshot_stock,
            "order_id": ticket.order_id,
            "status": ticket.status,
            "version": ticket.version,
        }

    @app.get("/approvals/{ticket_id}")
    def get_approval(ticket_id: str) -> dict[str, Any]:
        ticket = cas.get_ticket(ticket_id)
        if ticket is None:
            raise HTTPException(status_code=404, detail={"error": "ticket_not_found", "ticket_id": ticket_id})
        return {
            "ticket_id": ticket.ticket_id,
            "approval_id": ticket.approval_id,
            "preview_token": ticket.preview_token,
            "sku": ticket.sku,
            "qty": ticket.qty,
            "approved_max_price": str(ticket.approved_max_price),
            "snapshot_stock": ticket.snapshot_stock,
            "order_id": ticket.order_id,
            "status": ticket.status,
            "version": ticket.version,
        }

    @app.post("/approvals/{ticket_id}/decide")
    def decide_approval(ticket_id: str, req: DecideApprovalIn) -> dict[str, Any]:
        res = cas.decide_ticket(
            ticket_id,
            approve=req.approve,
            expected_version=req.expected_version,
        )
        if not res["ok"]:
            raise HTTPException(status_code=res["status_code"], detail=res["error"])
        return res["data"]

    @app.get("/tx/{idempotency_key:path}")
    def get_tx(idempotency_key: str) -> dict[str, Any]:
        row = store.get_tx(idempotency_key)
        if row is None:
            raise HTTPException(status_code=404, detail={"error": "tx_not_found", "idempotency_key": idempotency_key})
        out = dict(row)
        if out.get("updated_at") is not None:
            out["updated_at"] = out["updated_at"].isoformat()
        return out

    @app.get("/sandbox/{run_id}/snapshot")
    def proxy_snapshot(run_id: str) -> dict[str, Any]:
        url = f"{base_url}/sandbox/{quote(run_id, safe='')}/snapshot"
        try:
            resp = httpx.get(url, timeout=5.0)
            resp.raise_for_status()
            return resp.json()
        except httpx.HTTPError as exc:
            raise HTTPException(status_code=502, detail=f"Upstream mock_supplier error: {exc}") from exc

    return app
