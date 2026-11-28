"""Agent 交易护栏与审批网关 API（api/app.py，端口 8000）。

严格遵循 SPEC.md 单向依赖架构：
- 仅依赖 `guard.*` 仓储/护栏并通过 `httpx` 访问 `mock_supplier`（8001）；
- 严禁直接导入 `mock_supplier.db`，确保物理隔离防作弊；
- 审批工单持久化绑定 `run_id`，跨会话拒绝补偿精确释放对应 `run_id` 的预占库存；
- 支持可选 `GUARD_API_TOKEN`（`X-Guard-Token` 请求头）鉴权保护审批写接口。
"""

from __future__ import annotations

import hmac
import os
from contextlib import asynccontextmanager
from decimal import Decimal
from typing import Any
from urllib.parse import quote

import httpx
from fastapi import Depends, FastAPI, Header, HTTPException
from pydantic import BaseModel, Field

from guard.approval import ApprovalCasGuard
from guard.client import HttpSupplierClient, SupplierClient
from guard.store import GuardStore, SqliteGuardStore, build_guard_store


class CreateApprovalIn(BaseModel):
    run_id: str = Field(default="demo", min_length=1, max_length=64)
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
    guard_api_token: str | None = None,
) -> FastAPI:
    base_url = (supplier_base_url or os.getenv("SUPPLIER_BASE_URL", "http://127.0.0.1:8001")).rstrip("/")
    expected_token = guard_api_token if guard_api_token is not None else os.getenv("GUARD_API_TOKEN")
    owns_store = store is None
    owns_client = supplier_client is None

    if store is None:
        guard_db_url = os.getenv("GUARD_DATABASE_URL", "sqlite:///./data/guard_ledger.db")
        store = build_guard_store(guard_db_url) if guard_db_url else SqliteGuardStore(":memory:")

    client: SupplierClient = supplier_client or HttpSupplierClient(base_url=base_url, run_id=run_id)
    cas = ApprovalCasGuard(client, store=store, require_explicit_approval=True)

    def require_guard_auth(
        x_guard_token: str | None = Header(default=None, alias="X-Guard-Token"),
    ) -> None:
        if not expected_token:
            return
        if not x_guard_token or not hmac.compare_digest(x_guard_token, expected_token):
            raise HTTPException(
                status_code=403,
                detail={"error": "guard_auth_required", "message": "Invalid or missing X-Guard-Token"},
            )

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

    @app.post("/approvals", dependencies=[Depends(require_guard_auth)])
    def create_approval(req: CreateApprovalIn) -> dict[str, Any]:
        ticket = cas.create_ticket(
            preview_token=req.preview_token,
            sku=req.sku,
            qty=req.qty,
            approved_max_price=req.approved_max_price,
            snapshot_stock=req.snapshot_stock,
            run_id=req.run_id,
        )
        return {
            "ticket_id": ticket.ticket_id,
            "approval_id": ticket.approval_id,
            "run_id": ticket.run_id,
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
            "run_id": ticket.run_id,
            "preview_token": ticket.preview_token,
            "sku": ticket.sku,
            "qty": ticket.qty,
            "approved_max_price": str(ticket.approved_max_price),
            "snapshot_stock": ticket.snapshot_stock,
            "order_id": ticket.order_id,
            "status": ticket.status,
            "version": ticket.version,
        }

    @app.post("/approvals/{ticket_id}/decide", dependencies=[Depends(require_guard_auth)])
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
