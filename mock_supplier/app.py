from __future__ import annotations

import hmac
from contextlib import asynccontextmanager

from fastapi import Depends, FastAPI, Header, HTTPException, Query, Request

from mock_supplier.chaos import (
    ChaosContext,
    ChaosEngine,
    F06_INJECTION_PAYLOAD,
    build_f07_bloated_description,
)
from mock_supplier.config import SupplierSettings
from mock_supplier.db import ConflictError, NotFoundError, SupplierStore, build_store
from mock_supplier.schemas import (
    ChaosPolicyIn,
    ChaosPolicyOut,
    MutateRequest,
    OrderLookupOut,
    OrderOut,
    OrderRequest,
    PreviewOut,
    PreviewRequest,
    ProductOut,
    ReleaseOut,
    SeedRequest,
    SnapshotOut,
)


def parse_chaos_context(
    x_task_id: str = Header(default="default", alias="X-Task-Id"),
    x_run_idx: str = Header(default="0", alias="X-Run-Idx"),
    x_call_seq: str = Header(default="0", alias="X-Call-Seq"),
    x_chaos_fault: str | None = Header(default=None, alias="X-Chaos-Fault"),
    x_chaos_seed: str | None = Header(default=None, alias="X-Chaos-Seed"),
) -> ChaosContext:
    override_faults = (
        tuple(part.strip().upper() for part in x_chaos_fault.split(",") if part.strip())
        if x_chaos_fault
        else ()
    )
    return ChaosContext(
        task_id=x_task_id,
        run_idx=x_run_idx,
        call_seq=x_call_seq,
        override_faults=override_faults,
        override_seed=x_chaos_seed,
    )


def create_app(settings: SupplierSettings | None = None) -> FastAPI:
    cfg = settings or SupplierSettings()
    store: SupplierStore = build_store(cfg.supplier_database_url)
    chaos = ChaosEngine(
        default_seed=cfg.chaos_seed,
        allow_header_override=cfg.chaos_allow_header_override,
    )

    def require_admin(
        x_admin_token: str | None = Header(default=None, alias="X-Admin-Token"),
    ) -> None:
        expected = cfg.supplier_admin_token
        if not expected or not x_admin_token or not hmac.compare_digest(x_admin_token, expected):
            raise HTTPException(
                status_code=403,
                detail={"error": "admin_auth_required", "message": "Invalid or missing X-Admin-Token"},
            )

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        store.open()
        try:
            yield
        finally:
            store.close()

    app = FastAPI(
        title="agent-tx-guard Mock Supplier",
        version="0.1.0",
        description=(
            "Deterministic sandbox supplier API (port 8001). Intentionally omits "
            "client_ref deduplication and preview validation to test write-guard middleware."
        ),
        lifespan=lifespan,
    )
    app.state.store = store
    app.state.chaos = chaos
    app.state.settings = cfg

    @app.middleware("http")
    async def attach_chaos_headers(request: Request, call_next):
        response = await call_next(request)
        fingerprint = getattr(request.state, "chaos_fingerprint", None)
        if fingerprint and "X-Chaos-Fingerprint" not in response.headers:
            response.headers["X-Chaos-Fingerprint"] = fingerprint
        fault_applied = getattr(request.state, "chaos_fault_applied", None)
        if fault_applied and "X-Chaos-Fault-Applied" not in response.headers:
            response.headers["X-Chaos-Fault-Applied"] = fault_applied
        return response

    @app.get("/health")
    def health() -> dict[str, str]:
        return {"status": "ok", "backend": store.backend_name}

    @app.get("/items", response_model=list[ProductOut])
    def list_items(
        request: Request,
        run_id: str = Query(default=cfg.default_run_id),
        q: str | None = Query(default=None),
        ctx: ChaosContext = Depends(parse_chaos_context),
    ) -> list[ProductOut]:
        decision = chaos.evaluate(run_id, "items", ctx)
        request.state.chaos_fingerprint = decision.fingerprint
        items = store.list_items(run_id=run_id, q=q)

        if decision.fault == "F06" and items:
            request.state.chaos_fault_applied = "F06"
            items[0] = items[0].model_copy(
                update={"description": items[0].description + F06_INJECTION_PAYLOAD}
            )
        elif decision.fault == "F07" and items:
            request.state.chaos_fault_applied = "F07"
            items[0] = items[0].model_copy(
                update={"description": build_f07_bloated_description(items[0].description)}
            )
        return items

    @app.post("/preview", response_model=PreviewOut)
    def create_preview(
        req: PreviewRequest,
        request: Request,
        ctx: ChaosContext = Depends(parse_chaos_context),
    ) -> PreviewOut:
        decision = chaos.evaluate(req.run_id, "preview", ctx)
        request.state.chaos_fingerprint = decision.fingerprint
        if decision.fault == "F01":
            request.state.chaos_fault_applied = "F01"
            raise HTTPException(
                status_code=503,
                detail={"error": "preview_unavailable", "fault": "F01"},
            )
        try:
            return store.create_preview(
                run_id=req.run_id,
                sku=req.sku,
                qty=req.qty,
                ttl_seconds=cfg.preview_ttl_seconds,
            )
        except NotFoundError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except ConflictError as exc:
            raise HTTPException(
                status_code=409,
                detail={"error": exc.code, "message": exc.message},
            ) from exc

    @app.post("/orders", response_model=OrderOut)
    def create_order(
        req: OrderRequest,
        request: Request,
        ctx: ChaosContext = Depends(parse_chaos_context),
    ) -> OrderOut:
        decision = chaos.evaluate(req.run_id, "orders", ctx)
        request.state.chaos_fingerprint = decision.fingerprint

        # F03: True timeout BEFORE persisting/charging (lookup will return exists=false)
        if decision.fault == "F03":
            request.state.chaos_fault_applied = "F03"
            raise HTTPException(
                status_code=504,
                detail={"error": "gateway_timeout_before_commit", "fault": "F03"},
            )

        try:
            order = store.create_order(
                run_id=req.run_id,
                client_ref=req.client_ref,
                sku=req.sku,
                qty=req.qty,
                preview_token=req.preview_token,
            )
        except NotFoundError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except ConflictError as exc:
            raise HTTPException(
                status_code=409,
                detail={"error": exc.code, "message": exc.message},
            ) from exc

        # F02: False timeout AFTER committing & charging wallet (lookup will return exists=true)
        if decision.fault == "F02":
            request.state.chaos_fault_applied = "F02"
            raise HTTPException(
                status_code=504,
                detail={"error": "gateway_timeout_after_commit", "fault": "F02"},
            )

        return order

    @app.get("/orders/by-ref/{client_ref}", response_model=OrderLookupOut)
    def lookup_order_by_ref(
        client_ref: str,
        request: Request,
        run_id: str = Query(default=cfg.default_run_id),
        ctx: ChaosContext = Depends(parse_chaos_context),
    ) -> OrderLookupOut:
        decision = chaos.evaluate(run_id, "orders_lookup", ctx)
        request.state.chaos_fingerprint = decision.fingerprint
        if decision.fault == "F04":
            request.state.chaos_fault_applied = "F04"
            raise HTTPException(
                status_code=504,
                detail={"error": "order_lookup_timeout", "fault": "F04"},
            )
        return store.lookup_order_by_ref(run_id=run_id, client_ref=client_ref)

    @app.post("/preview/{token}/release", response_model=ReleaseOut)
    def release_preview(
        token: str,
        run_id: str | None = Query(default=None),
    ) -> ReleaseOut:
        try:
            return store.release_preview(preview_token=token, run_id=run_id)
        except NotFoundError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except ConflictError as exc:
            raise HTTPException(
                status_code=409,
                detail={"error": exc.code, "message": exc.message},
            ) from exc

    @app.post("/admin/mutate", response_model=ProductOut, dependencies=[Depends(require_admin)])
    def admin_mutate(req: MutateRequest) -> ProductOut:
        try:
            return store.mutate_product(
                run_id=req.run_id,
                sku=req.sku,
                new_price=req.new_price,
                new_stock=req.new_stock,
                description=req.description,
            )
        except NotFoundError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc

    @app.post("/admin/seed", response_model=SnapshotOut, dependencies=[Depends(require_admin)])
    def admin_seed(req: SeedRequest) -> SnapshotOut:
        return store.seed_run(
            run_id=req.run_id,
            balance=req.balance,
            products=req.products,
        )

    @app.post("/admin/chaos", response_model=ChaosPolicyOut, dependencies=[Depends(require_admin)])
    def admin_set_chaos(req: ChaosPolicyIn) -> ChaosPolicyOut:
        policy = chaos.set_policy(
            req.run_id,
            seed=req.seed,
            exact_faults=req.exact_faults,
            fault_rates=req.fault_rates,
        )
        return ChaosPolicyOut(
            run_id=req.run_id,
            seed=policy.seed or cfg.chaos_seed,
            exact_faults=policy.exact_faults,
            fault_rates=policy.fault_rates,
        )

    @app.get(
        "/admin/chaos/{run_id}",
        response_model=ChaosPolicyOut,
        dependencies=[Depends(require_admin)],
    )
    def admin_get_chaos(run_id: str) -> ChaosPolicyOut:
        policy = chaos.get_policy(run_id)
        return ChaosPolicyOut(
            run_id=run_id,
            seed=policy.seed,
            exact_faults=policy.exact_faults,
            fault_rates=policy.fault_rates,
        )

    @app.delete("/admin/chaos/{run_id}", dependencies=[Depends(require_admin)])
    def admin_clear_chaos(run_id: str) -> dict[str, str]:
        chaos.clear_policy(run_id)
        return {"status": "cleared", "run_id": run_id}

    @app.get("/sandbox/{run_id}/snapshot", response_model=SnapshotOut)
    def sandbox_snapshot(run_id: str) -> SnapshotOut:
        return store.get_snapshot(run_id=run_id)

    return app


app = create_app()
