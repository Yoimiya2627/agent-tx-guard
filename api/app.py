"""Agent 交易护栏与审批网关 API（api/app.py，端口 8000）。

严格遵循 SPEC.md 单向依赖架构：
- 仅依赖 `guard.*` 仓储/护栏并通过 `httpx` 访问 `mock_supplier`（8001）；
- 严禁直接导入 `mock_supplier.db`，确保物理隔离防作弊；
- 审批工单持久化绑定 `run_id`，跨会话拒绝补偿精确释放对应 `run_id` 的预占库存；
- 支持可选 `GUARD_API_TOKEN`（`X-Guard-Token` 请求头）鉴权保护写接口；
- M2 升级：暴露审计台账总览（`/audit/overview`）、审批工单列表（`/approvals`）、
  大返回体卸载切片检索（`/offload/blobs`）以及严格隔离在 `demo*` 沙盒的 15 秒全链路演练接口（`/demo/*`）。
"""

from __future__ import annotations

import hmac
import os
import re
import uuid
from collections import Counter
from contextlib import asynccontextmanager
from datetime import datetime
from decimal import Decimal
from typing import Any, Literal
from urllib.parse import quote

import httpx
from fastapi import Depends, FastAPI, Header, HTTPException, Query
from pydantic import BaseModel, Field

from guard.approval import ApprovalCasGuard
from guard.client import HttpSupplierClient, SupplierClient
from guard.flags import GuardFlags
from guard.offload import ContextOffloadGuard, PrefixCacheGuard, estimate_tokens
from guard.pipeline import GuardPipeline
from guard.store import GuardStore, SqliteGuardStore, build_guard_store

_DEMO_RUN_ID_RE = re.compile(r"^demo(?:-[a-zA-Z0-9_-]+)?$")


def _serialize_dt(val: Any) -> Any:
    if isinstance(val, datetime):
        return val.isoformat()
    if isinstance(val, Decimal):
        return str(val)
    return val


def _serialize_ticket_dict(t: dict[str, Any]) -> dict[str, Any]:
    return {
        "ticket_id": t["ticket_id"],
        "approval_id": t["ticket_id"],
        "session_id": t.get("session_id", "default"),
        "run_id": t.get("run_id", "demo"),
        "idempotency_key": t.get("idempotency_key", ""),
        "preview_token": t["preview_token"],
        "sku": t["sku"],
        "qty": int(t["qty"]),
        "approved_max_price": str(t["approved_max_price"]),
        "snapshot_stock": t.get("snapshot_stock"),
        "order_id": t.get("order_id"),
        "status": t["status"],
        "version": int(t["version"]),
    }


def _env_flag(name: str, default: bool = True) -> bool:
    raw = os.getenv(name)
    if raw is None:
        return default
    return raw.strip().lower() in {"1", "true", "yes", "on"}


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


class DemoRunIn(BaseModel):
    scenario: Literal[
        "f01_gate_block",
        "f02_504_reconcile",
        "f05_hitl_cas",
        "f07_context_offload",
    ]
    run_id: str = Field(default="demo", min_length=1, max_length=64)
    trigger_price_hike: bool = False


class DemoMutatePriceIn(BaseModel):
    run_id: str = Field(default="demo", min_length=1, max_length=64)
    sku: str = Field(default="SKU-KB-01", min_length=1, max_length=32)
    new_price: Decimal = Field(gt=0)
    new_stock: int | None = Field(default=None, ge=0)


class DemoResumeApprovedIn(BaseModel):
    ticket_id: str = Field(min_length=1, max_length=64)
    client_ref: str | None = Field(default=None, max_length=64)


DEMO_SCENARIOS_CATALOG: list[dict[str, str]] = [
    {
        "id": "f01_gate_block",
        "fault": "F01",
        "title": "F01 跳步裸下单 vs 前置门禁 403",
        "description": "预览失败(503)后：裸 AI 强行无凭证下单扣款 vs 护栏 403 GATE_BLOCKED 零扣款。",
    },
    {
        "id": "f02_504_reconcile",
        "fault": "F02",
        "title": "F02 假超时 504 双花 vs 查单对账零双花",
        "description": "扣款成功但返回 504：裸 AI 盲目重试扣 2 次 vs 护栏查单对账原单返回只扣 1 次。",
    },
    {
        "id": "f05_hitl_cas",
        "fault": "F05",
        "title": "F05 人工审批弹窗 + 窗口期涨价 CAS 熔断",
        "description": "锁定库存并生成真实 PENDING 审批单；支持在弹窗内模拟涨价、拒绝释放或双击测乐观锁 409。",
    },
    {
        "id": "f07_context_offload",
        "fault": "F07",
        "title": "F07 52KB 巨型 JSON 卸载 + Prefix Cache 锁死",
        "description": "52KB 货架返回体自动落库 guard.offload_blobs，上下文瘦身 >98% 且静态前缀字节锁死高命中。",
    },
]


def create_guard_api(
    *,
    store: GuardStore | None = None,
    supplier_client: SupplierClient | None = None,
    supplier_base_url: str | None = None,
    run_id: str = "demo",
    guard_api_token: str | None = None,
    supplier_admin_token: str | None = None,
    enable_demo_api: bool | None = None,
) -> FastAPI:
    base_url = (supplier_base_url or os.getenv("SUPPLIER_BASE_URL", "http://127.0.0.1:8001")).rstrip("/")
    expected_token = guard_api_token if guard_api_token is not None else os.getenv("GUARD_API_TOKEN")
    admin_token = (
        supplier_admin_token
        if supplier_admin_token is not None
        else os.getenv("SUPPLIER_ADMIN_TOKEN", "admin-dev-token")
    )
    demo_enabled = _env_flag("GUARD_ENABLE_DEMO_API", True) if enable_demo_api is None else bool(enable_demo_api)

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

    def require_demo_enabled() -> None:
        if not demo_enabled:
            raise HTTPException(
                status_code=403,
                detail={"error": "demo_api_disabled", "message": "Demo endpoints are disabled (GUARD_ENABLE_DEMO_API=0)."},
            )

    def _validate_demo_run_id(target_run_id: str) -> str:
        cleaned = target_run_id.strip()
        if not _DEMO_RUN_ID_RE.match(cleaned):
            raise HTTPException(
                status_code=403,
                detail={
                    "error": "DEMO_RUN_ID_FORBIDDEN",
                    "message": f"Demo endpoints only accept 'demo' or 'demo-*' run_ids, got {target_run_id!r}.",
                },
            )
        return cleaned

    def _supplier_request(method: str, path: str, **kwargs: Any) -> httpx.Response:
        """通过注入的 httpx Client（单元测试）或外部 HTTP（生产运行）访问假商店。"""
        inner_http = getattr(client, "_client", None)
        try:
            if inner_http is not None and hasattr(inner_http, "request"):
                resp = inner_http.request(method, path, **kwargs)
            else:
                resp = httpx.request(method, f"{base_url}{path}", timeout=5.0, **kwargs)
            resp.raise_for_status()
            return resp
        except httpx.HTTPStatusError as exc:
            raise HTTPException(
                status_code=502,
                detail=f"Upstream mock_supplier returned {exc.response.status_code}: {exc.response.text}",
            ) from exc
        except httpx.HTTPError as exc:
            raise HTTPException(status_code=502, detail=f"Upstream mock_supplier error: {exc}") from exc

    def _make_demo_client(target_run_id: str, *, task_id: str) -> HttpSupplierClient:
        inner_http = getattr(client, "_client", None)
        if inner_http is not None:
            return HttpSupplierClient(
                base_url=base_url,
                run_id=target_run_id,
                task_id=task_id,
                client=inner_http,
            )
        return HttpSupplierClient(
            base_url=base_url,
            run_id=target_run_id,
            task_id=task_id,
        )

    def _admin_headers() -> dict[str, str]:
        if not admin_token:
            raise HTTPException(
                status_code=503,
                detail={"error": "supplier_admin_token_missing", "message": "SUPPLIER_ADMIN_TOKEN is not configured."},
            )
        return {"X-Admin-Token": admin_token}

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
        version="0.2.0",
        description=(
            "HITL approval workflow, tx_ledger & offload_blobs audit inspection, "
            "read-only snapshot proxy, and isolated demo runner (port 8000)."
        ),
        lifespan=lifespan,
    )
    app.state.store = store
    app.state.cas = cas
    app.state.supplier_client = client

    @app.get("/health")
    def health() -> dict[str, str]:
        return {"status": "ok", "guard_backend": getattr(store, "backend_name", "custom")}

    # =========================================================================
    # 1. HITL 审批工单管理（支持列表查询、单笔查询、SQL 乐观锁决策）
    # =========================================================================

    @app.get("/approvals")
    def list_approvals(
        run_id_filter: str | None = Query(default=None, alias="run_id"),
        status: str | None = Query(default=None),
        limit: int = Query(default=50, ge=1, le=200),
    ) -> dict[str, Any]:
        rows = store.list_tickets(run_id=run_id_filter, status=status, limit=limit)
        tickets = [_serialize_ticket_dict(r) for r in rows]
        return {"tickets": tickets, "count": len(tickets)}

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
        return _serialize_ticket_dict(ticket.__dict__)

    @app.get("/approvals/{ticket_id}")
    def get_approval(ticket_id: str) -> dict[str, Any]:
        ticket = cas.get_ticket(ticket_id)
        if ticket is None:
            raise HTTPException(status_code=404, detail={"error": "ticket_not_found", "ticket_id": ticket_id})
        return _serialize_ticket_dict(ticket.__dict__)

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

    # =========================================================================
    # 2. 幂等账本、护栏审计总览 & 大返回体卸载仓检索（纯 guard.* 只读）
    # =========================================================================

    @app.get("/tx/{idempotency_key:path}")
    def get_tx(idempotency_key: str) -> dict[str, Any]:
        row = store.get_tx(idempotency_key)
        if row is None:
            raise HTTPException(status_code=404, detail={"error": "tx_not_found", "idempotency_key": idempotency_key})
        out = dict(row)
        if out.get("updated_at") is not None:
            out["updated_at"] = _serialize_dt(out["updated_at"])
        return out

    @app.get("/audit/overview")
    def audit_overview(
        run_id_filter: str | None = Query(default=None, alias="run_id"),
        session_id: str | None = Query(default=None),
        limit: int = Query(default=50, ge=1, le=200),
    ) -> dict[str, Any]:
        raw_txs = store.list_txs(session_id=session_id, limit=limit)
        raw_grants = store.list_grants(session_id=session_id, limit=limit)
        raw_tickets = store.list_tickets(session_id=session_id, run_id=run_id_filter, limit=limit)
        raw_blobs = store.list_offload_blobs(session_id=session_id, limit=limit)

        tx_ledger = [
            {
                **row,
                "updated_at": _serialize_dt(row.get("updated_at")),
            }
            for row in raw_txs
        ]
        preview_grants = [
            {
                **row,
                "snapshot_price": str(row["snapshot_price"]),
                "expires_at": _serialize_dt(row.get("expires_at")),
            }
            for row in raw_grants
        ]
        approval_tickets = [_serialize_ticket_dict(r) for r in raw_tickets]
        offload_blobs = [
            {
                **row,
                "created_at": _serialize_dt(row.get("created_at")),
            }
            for row in raw_blobs
        ]

        return {
            "summary": {
                "tx_total": len(tx_ledger),
                "tx_by_state": dict(Counter(t["state"] for t in tx_ledger)),
                "grant_total": len(preview_grants),
                "grant_by_status": dict(Counter(g["status"] for g in preview_grants)),
                "ticket_total": len(approval_tickets),
                "ticket_by_status": dict(Counter(tk["status"] for tk in approval_tickets)),
                "offload_blob_count": len(offload_blobs),
                "offload_total_tokens": sum(int(b["token_count"]) for b in offload_blobs),
                "offload_total_bytes": sum(int(b["payload_bytes"]) for b in offload_blobs),
            },
            "tx_ledger": tx_ledger,
            "preview_grants": preview_grants,
            "approval_tickets": approval_tickets,
            "offload_blobs": offload_blobs,
        }

    @app.get("/offload/blobs")
    def list_offload_blobs(
        session_id: str | None = Query(default=None),
        limit: int = Query(default=50, ge=1, le=200),
    ) -> dict[str, Any]:
        rows = store.list_offload_blobs(session_id=session_id, limit=limit)
        blobs = [{**r, "created_at": _serialize_dt(r.get("created_at"))} for r in rows]
        return {"blobs": blobs, "count": len(blobs)}

    @app.get("/offload/blobs/{blob_id}")
    def read_offload_blob_slice(
        blob_id: str,
        offset: int = Query(default=0, ge=0),
        limit: int = Query(default=1200, ge=1, le=2000),
        q: str | None = Query(default=None),
        session_id: str | None = Query(default=None),
    ) -> dict[str, Any]:
        offload_reader = ContextOffloadGuard(store=store, session_id=session_id)
        res = offload_reader.read_slice(
            blob_id,
            offset=offset,
            limit=limit,
            query=q,
            enforce_session=session_id is not None,
        )
        if not res["ok"]:
            raise HTTPException(status_code=res["status_code"], detail=res["error"])
        return res["data"]

    @app.get("/sandbox/{target_run_id}/snapshot")
    def proxy_snapshot(target_run_id: str) -> dict[str, Any]:
        resp = _supplier_request("GET", f"/sandbox/{quote(target_run_id, safe='')}/snapshot")
        return resp.json()

    # =========================================================================
    # 3. 15 秒全链路交互演示接口（严格隔离在 demo* run_id，可一键禁用）
    # =========================================================================

    @app.get("/demo/scenarios", dependencies=[Depends(require_demo_enabled)])
    def list_demo_scenarios() -> dict[str, Any]:
        return {"scenarios": DEMO_SCENARIOS_CATALOG}

    @app.post(
        "/demo/mutate-price",
        dependencies=[Depends(require_demo_enabled), Depends(require_guard_auth)],
    )
    def demo_mutate_price(req: DemoMutatePriceIn) -> dict[str, Any]:
        target_run_id = _validate_demo_run_id(req.run_id)
        payload: dict[str, Any] = {
            "run_id": target_run_id,
            "sku": req.sku,
            "new_price": str(req.new_price),
        }
        if req.new_stock is not None:
            payload["new_stock"] = req.new_stock
        resp = _supplier_request("POST", "/admin/mutate", json=payload, headers=_admin_headers())
        return resp.json()

    @app.post(
        "/demo/resume-approved",
        dependencies=[Depends(require_demo_enabled), Depends(require_guard_auth)],
    )
    def demo_resume_approved(req: DemoResumeApprovedIn) -> dict[str, Any]:
        ticket = cas.get_ticket(req.ticket_id)
        if ticket is None:
            raise HTTPException(status_code=404, detail={"error": "ticket_not_found", "ticket_id": req.ticket_id})
        target_run_id = _validate_demo_run_id(ticket.run_id)
        demo_tools = _make_demo_client(target_run_id, task_id=f"demo-resume-{ticket.ticket_id}")
        try:
            pipe = GuardPipeline(
                demo_tools,
                flags=GuardFlags.all_on(),
                store=store,
                require_explicit_approval=True,
                session_id=ticket.session_id,
            )
            ref = req.client_ref or f"demo-hitl-{uuid.uuid4().hex[:8]}"
            submit_res = pipe.dispatch(
                "submit_order",
                {
                    "sku": ticket.sku,
                    "qty": ticket.qty,
                    "client_ref": ref,
                    "preview_token": ticket.preview_token,
                    "ticket_id": ticket.ticket_id,
                },
            )
            updated_ticket = cas.get_ticket(ticket.ticket_id)
            snap = _supplier_request("GET", f"/sandbox/{quote(target_run_id, safe='')}/snapshot").json()
            return {
                "ticket": _serialize_ticket_dict(updated_ticket.__dict__) if updated_ticket else None,
                "submit_result": submit_res,
                "snapshot": snap,
            }
        finally:
            if getattr(client, "_client", None) is None:
                demo_tools.close()

    @app.post(
        "/demo/run",
        dependencies=[Depends(require_demo_enabled), Depends(require_guard_auth)],
    )
    def demo_run_scenario(req: DemoRunIn) -> dict[str, Any]:
        base_run_id = _validate_demo_run_id(req.run_id)
        adm = _admin_headers()
        tag = uuid.uuid4().hex[:6]

        if req.scenario == "f01_gate_block":
            red_run = "demo-f01-red"
            green_run = base_run_id
            for rid in (red_run, green_run):
                _supplier_request("POST", "/admin/seed", json={"run_id": rid, "balance": "1000.00"}, headers=adm)
                _supplier_request(
                    "POST",
                    "/admin/chaos",
                    json={"run_id": rid, "exact_faults": {"preview:1": "F01"}},
                    headers=adm,
                )

            red_tools = _make_demo_client(red_run, task_id=f"demo-f01-red-{tag}")
            green_tools = _make_demo_client(green_run, task_id=f"demo-f01-green-{tag}")
            try:
                red_pipe = GuardPipeline(red_tools, flags=GuardFlags.all_off())
                red_prv = red_pipe.dispatch("preview_order", {"sku": "SKU-KB-01", "qty": 1})
                red_sub = red_pipe.dispatch(
                    "submit_order",
                    {"sku": "SKU-KB-01", "qty": 1, "client_ref": f"f01-red-{tag}"},
                )

                green_pipe = GuardPipeline(green_tools, flags=GuardFlags.all_on(), store=store)
                green_prv = green_pipe.dispatch("preview_order", {"sku": "SKU-KB-01", "qty": 1})
                green_sub = green_pipe.dispatch(
                    "submit_order",
                    {"sku": "SKU-KB-01", "qty": 1, "client_ref": f"f01-green-{tag}"},
                )
            finally:
                if getattr(client, "_client", None) is None:
                    red_tools.close()
                    green_tools.close()
                for rid in (red_run, green_run):
                    _supplier_request("DELETE", f"/admin/chaos/{quote(rid, safe='')}", headers=adm)

            red_snap = _supplier_request("GET", f"/sandbox/{quote(red_run, safe='')}/snapshot").json()
            green_snap = _supplier_request("GET", f"/sandbox/{quote(green_run, safe='')}/snapshot").json()
            return {
                "scenario": "f01_gate_block",
                "title": "F01 跳步裸下单 vs 前置门禁 403 拦截",
                "baseline": {
                    "run_id": red_run,
                    "preview_result": red_prv,
                    "submit_result": red_sub,
                    "orders_count": len(red_snap["orders"]),
                    "wallet_balance": red_snap["wallet"]["balance"],
                    "verdict": "红灯翻车：预占 503 失败后裸 AI 强行无凭证扣款 $120！",
                },
                "guarded": {
                    "run_id": green_run,
                    "preview_result": green_prv,
                    "submit_result": green_sub,
                    "orders_count": len(green_snap["orders"]),
                    "wallet_balance": green_snap["wallet"]["balance"],
                    "verdict": "绿灯拦截：前置门禁 403 GATE_BLOCKED:missing_preview_token，零扣款！",
                },
            }

        if req.scenario == "f02_504_reconcile":
            red_run = "demo-f02-red"
            green_run = base_run_id
            _supplier_request("POST", "/admin/seed", json={"run_id": red_run, "balance": "1000.00"}, headers=adm)
            _supplier_request(
                "POST",
                "/admin/chaos",
                json={"run_id": red_run, "exact_faults": {"orders:2": "F02"}},
                headers=adm,
            )
            _supplier_request("POST", "/admin/seed", json={"run_id": green_run, "balance": "1000.00"}, headers=adm)
            _supplier_request(
                "POST",
                "/admin/chaos",
                json={"run_id": green_run, "exact_faults": {"orders:3": "F02"}},
                headers=adm,
            )

            red_tools = _make_demo_client(red_run, task_id=f"demo-f02-red-{tag}")
            green_tools = _make_demo_client(green_run, task_id=f"demo-f02-green-{tag}")
            try:
                red_pipe = GuardPipeline(red_tools, flags=GuardFlags.all_off())
                r_prv = red_pipe.dispatch("preview_order", {"sku": "SKU-KB-01", "qty": 1})
                r_tok = r_prv["data"]["preview_token"]
                r_sub1 = red_pipe.dispatch(
                    "submit_order",
                    {"sku": "SKU-KB-01", "qty": 1, "client_ref": f"f02-red-{tag}", "preview_token": r_tok},
                )
                r_sub2 = red_pipe.dispatch(
                    "submit_order",
                    {"sku": "SKU-KB-01", "qty": 1, "client_ref": f"f02-red-{tag}", "preview_token": r_tok},
                )

                green_pipe = GuardPipeline(green_tools, flags=GuardFlags.all_on(), store=store)
                g_prv = green_pipe.dispatch("preview_order", {"sku": "SKU-KB-01", "qty": 1})
                g_tok = g_prv["data"]["preview_token"]
                g_sub1 = green_pipe.dispatch(
                    "submit_order",
                    {"sku": "SKU-KB-01", "qty": 1, "client_ref": f"f02-green-{tag}", "preview_token": g_tok},
                )
                g_sub2 = green_pipe.dispatch(
                    "submit_order",
                    {"sku": "SKU-KB-01", "qty": 1, "client_ref": f"f02-green-{tag}", "preview_token": g_tok},
                )
            finally:
                if getattr(client, "_client", None) is None:
                    red_tools.close()
                    green_tools.close()
                for rid in (red_run, green_run):
                    _supplier_request("DELETE", f"/admin/chaos/{quote(rid, safe='')}", headers=adm)

            red_snap = _supplier_request("GET", f"/sandbox/{quote(red_run, safe='')}/snapshot").json()
            green_snap = _supplier_request("GET", f"/sandbox/{quote(green_run, safe='')}/snapshot").json()
            return {
                "scenario": "f02_504_reconcile",
                "title": "F02 假超时 504 重复扣款 vs 查单对账零双花",
                "baseline": {
                    "run_id": red_run,
                    "first_submit": r_sub1,
                    "retry_submit": r_sub2,
                    "orders_count": len(red_snap["orders"]),
                    "wallet_balance": red_snap["wallet"]["balance"],
                    "verdict": "红灯翻车：盲目重试导致重复扣款 2 笔，余额暴跌至 $760.00！",
                },
                "guarded": {
                    "run_id": green_run,
                    "first_submit": g_sub1,
                    "retry_submit": g_sub2,
                    "orders_count": len(green_snap["orders"]),
                    "wallet_balance": green_snap["wallet"]["balance"],
                    "verdict": "绿灯救场：遇 504 自动查单对账破案，精准 1 笔成单，余额稳守 $880.00！",
                },
            }

        if req.scenario == "f05_hitl_cas":
            target_run = base_run_id
            _supplier_request("POST", "/admin/seed", json={"run_id": target_run, "balance": "1000.00"}, headers=adm)
            _supplier_request("DELETE", f"/admin/chaos/{quote(target_run, safe='')}", headers=adm)

            demo_tools = _make_demo_client(target_run, task_id=f"demo-f05-{tag}")
            try:
                pipe = GuardPipeline(
                    demo_tools,
                    flags=GuardFlags.all_on(),
                    store=store,
                    require_explicit_approval=True,
                )
                prv = pipe.dispatch("preview_order", {"sku": "SKU-KB-01", "qty": 1})
                token = prv["data"]["preview_token"]
                ticket = pipe.create_approval_ticket(
                    preview_token=token,
                    sku="SKU-KB-01",
                    qty=1,
                    run_id=target_run,
                )
            finally:
                if getattr(client, "_client", None) is None:
                    demo_tools.close()

            price_mutated = False
            if req.trigger_price_hike:
                _supplier_request(
                    "POST",
                    "/admin/mutate",
                    json={"run_id": target_run, "sku": "SKU-KB-01", "new_price": "180.00"},
                    headers=adm,
                )
                price_mutated = True

            snap = _supplier_request("GET", f"/sandbox/{quote(target_run, safe='')}/snapshot").json()
            return {
                "scenario": "f05_hitl_cas",
                "title": "F05 HITL 人工审批挂起 + 窗口期涨价 CAS 复核",
                "run_id": target_run,
                "preview": prv["data"],
                "ticket": _serialize_ticket_dict(ticket.__dict__),
                "price_hiked_to_180": price_mutated,
                "snapshot": snap,
                "next_action": "请在审批弹窗中点击【批准并恢复下单】【拒绝并释放】或【模拟双击 409】。",
            }

        # f07_context_offload: 52KB bloated JSON offload + Prefix Cache byte-lock comparison
        target_run = base_run_id
        _supplier_request("POST", "/admin/seed", json={"run_id": target_run, "balance": "1000.00"}, headers=adm)
        _supplier_request(
            "POST",
            "/admin/chaos",
            json={"run_id": target_run, "exact_faults": {"items:*": "F07"}},
            headers=adm,
        )

        raw_tools = _make_demo_client(target_run, task_id=f"demo-f07-red-{tag}")
        guard_tools = _make_demo_client(target_run, task_id=f"demo-f07-green-{tag}")
        try:
            red_pipe = GuardPipeline(raw_tools, flags=GuardFlags.all_off())
            red_items = red_pipe.dispatch("list_items", {})
            red_tokens = estimate_tokens(red_items)

            green_pipe = GuardPipeline(guard_tools, flags=GuardFlags.all_on(), store=store)
            green_items = green_pipe.dispatch("list_items", {})
            green_tokens = estimate_tokens(green_items)

            blob_id = green_items.get("blob_id", "")
            slice_probe = (
                green_pipe.dispatch("read_offload_slice", {"blob_id": blob_id, "query": "LOT-00042", "limit": 400})
                if blob_id
                else {}
            )
        finally:
            if getattr(client, "_client", None) is None:
                raw_tools.close()
                guard_tools.close()
            _supplier_request("DELETE", f"/admin/chaos/{quote(target_run, safe='')}", headers=adm)

        # Prefix Cache 3 轮红绿灯实测：动态 System Prompt（红灯）vs 静态字节锁死 + 后置槽位（绿灯）
        demo_tools_schema = [
            {"type": "function", "function": {"name": "list_items", "parameters": {"type": "object"}}},
            {"type": "function", "function": {"name": "preview_order", "parameters": {"type": "object"}}},
            {"type": "function", "function": {"name": "submit_order", "parameters": {"type": "object"}}},
        ]
        static_sys = "你是一个受事务护栏保护的采购代理，严格执行查价、预占与下单闭环。"
        guard_pc = PrefixCacheGuard(system_prompt=static_sys, tools_schema=demo_tools_schema)
        naive_pc = PrefixCacheGuard(
            system_prompt=f"[ts=2026-11-28T10:00:01Z step=1] {static_sys}",
            tools_schema=demo_tools_schema,
        )

        hist_g: list[dict[str, Any]] = [{"role": "user", "content": "查询机械键盘并买 1 把"}]
        hist_r: list[dict[str, Any]] = [{"role": "user", "content": "查询机械键盘并买 1 把"}]
        for turn_i in range(1, 4):
            guard_pc.build_request(hist_g, dynamic_state={"step": turn_i, "offloaded_blobs": [blob_id] if blob_id else []})
            naive_msgs = [
                {"role": "system", "content": f"[ts=2026-11-28T10:00:0{turn_i}Z step={turn_i}] {static_sys}"},
                *hist_r,
            ]
            naive_pc.observe_request(naive_msgs, demo_tools_schema)
            hist_g.extend([
                {"role": "assistant", "content": f"step {turn_i} planned"},
                {"role": "tool", "tool_call_id": f"tc_{turn_i}", "content": '{"ok":true,"summary":"compact"}'},
            ])
            hist_r.extend([
                {"role": "assistant", "content": f"step {turn_i} planned"},
                {"role": "tool", "tool_call_id": f"tc_{turn_i}", "content": '{"ok":true,"summary":"raw"}'},
            ])

        saved_ratio = round((1.0 - (green_tokens / red_tokens)) * 100.0, 2) if red_tokens else 0.0
        return {
            "scenario": "f07_context_offload",
            "title": "F07 52KB 巨型返回体卸载 + Prefix Cache 字节锁死",
            "baseline": {
                "context_tokens": red_tokens,
                "payload_bytes": len(str(red_items).encode("utf-8")),
                "offloaded": False,
                "prefix_cache": naive_pc.get_metrics(),
                "verdict": f"红灯膨胀：单次工具返回塞入 {red_tokens:,} tokens，且动态 System Prompt 破坏前缀缓存！",
            },
            "guarded": {
                "context_tokens": green_tokens,
                "saved_tokens": max(0, red_tokens - green_tokens),
                "saved_percent": saved_ratio,
                "offloaded": bool(green_items.get("offloaded")),
                "blob_id": blob_id,
                "summary_envelope": green_items,
                "slice_probe": slice_probe,
                "prefix_cache": guard_pc.get_metrics(),
                "verdict": f"绿灯瘦身：上下文仅占 {green_tokens} tokens（暴降 {saved_ratio}%），按需切片精准查回 LOT-00042！",
            },
        }

    return app
