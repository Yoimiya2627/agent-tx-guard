"""护栏责任链组装器（guard/pipeline.py）—— 一键装配 gate -> cas -> idemp -> tools。

设计要点（严格单向依赖 + 门面工厂模式）：
1. 仅依赖 `guard.*` 内部模块与 `SupplierClient` 协议，彻底解除 `guard -> agent` 循环依赖；
2. 接收 `GuardFlags`（4 独立开关）、可选 `store`（PostgreSQL / SQLite / 内存）与可选 `lock_backend`
   （Redis 分布式锁 / 本地线程锁），一键在“裸 AI 基线组”和“全副武装/消融实验组”之间切换；
3. 对外暴露统一 `dispatch(name, args)` 与 HITL 审批工单入口（`create_approval_ticket` / `decide_approval_ticket`）。
"""

from __future__ import annotations

from decimal import Decimal
from typing import Any, Callable

from guard.approval import ApprovalCasGuard, ApprovalTicket
from guard.client import SupplierClient
from guard.flags import GuardFlags
from guard.gate import PreviewGateGuard
from guard.idempotent import IdempotentOrderGuard
from guard.locks import LockBackend
from guard.offload import ContextOffloadGuard


class GuardPipeline:
    """按 GuardFlags 自动串联四层护栏（Gate/CAS/Idemp/Offload），并提供统一工具分发与 HITL 工单入口。"""

    def __init__(
        self,
        tools: SupplierClient,
        *,
        flags: GuardFlags | None = None,
        store: Any | None = None,
        lock_backend: LockBackend | None = None,
        max_order_amount: Decimal | None = None,
        require_explicit_approval: bool = False,
        in_flight_timeout_seconds: float = 60.0,
        offload_token_threshold: int = 800,
        offload_max_slice_chars: int = 2000,
        session_id: str | None = None,
    ) -> None:
        self.tools = tools
        self.flags = flags or GuardFlags.all_on()
        self.store = store
        self.lock_backend = lock_backend
        self.session_id = session_id or getattr(store, "session_id", "default")

        # 0. M2 上下文大返回体卸载护栏（GUARD_OFFLOAD=1 时生效）
        self.offload: ContextOffloadGuard | None = None
        if self.flags.offload:
            self.offload = ContextOffloadGuard(
                store=store,
                token_threshold=offload_token_threshold,
                max_slice_chars=offload_max_slice_chars,
                session_id=self.session_id,
            )

        # 1. 从链尾向链头逆序组装：tools <- idemp <- cas <- gate
        submit_entry: Callable[..., dict[str, Any]] = tools.submit_order

        self.idemp: IdempotentOrderGuard | None = None
        if self.flags.idemp:
            self.idemp = IdempotentOrderGuard(
                tools,
                store=store,
                lock_backend=lock_backend,
                in_flight_timeout_seconds=in_flight_timeout_seconds,
            )
            submit_entry = self.idemp.submit_order

        self.gate: PreviewGateGuard | None = None
        if self.flags.gate:
            self.gate = PreviewGateGuard(
                tools,
                max_order_amount=max_order_amount,
                store=store,
                idemp=self.idemp,
                lock_backend=lock_backend,
            )

        self.cas: ApprovalCasGuard | None = None
        if self.flags.cas:
            self.cas = ApprovalCasGuard(
                tools,
                gate=self.gate,
                idemp=self.idemp,
                next_submit=submit_entry,
                require_explicit_approval=require_explicit_approval,
                store=store,
            )
            submit_entry = self.cas.submit_order

        if self.gate is not None:
            self.gate._next_submit = submit_entry
            submit_entry = self.gate.submit_order

        self._submit_entry = submit_entry

    # =========================================================================
    # HITL 人工审批工单入口（审批单号 ticket_id 与订单号 order_id 严格解耦）
    # =========================================================================

    def create_approval_ticket(
        self,
        *,
        preview_token: str,
        sku: str,
        qty: int,
        approved_max_price: Decimal | None = None,
        snapshot_stock: int | None = None,
        run_id: str | None = None,
    ) -> ApprovalTicket:
        if self.cas is None:
            raise RuntimeError("Cannot create approval ticket when GUARD_CAS is disabled")
        if approved_max_price is None:
            if self.gate is not None:
                grant = self.gate.get_grant(preview_token)
                if grant is not None:
                    approved_max_price = grant.snapshot_price
                    if snapshot_stock is None:
                        snapshot_stock = grant.snapshot_stock
            if approved_max_price is None and preview_token in self.cas._preview_quotes:
                approved_max_price, q_stock = self.cas._preview_quotes[preview_token]
                if snapshot_stock is None:
                    snapshot_stock = q_stock
            if approved_max_price is None:
                raise ValueError(f"Unable to determine approved_max_price for preview_token={preview_token!r}")
        return self.cas.create_ticket(
            preview_token=preview_token,
            sku=sku,
            qty=qty,
            approved_max_price=approved_max_price,
            snapshot_stock=snapshot_stock,
            run_id=run_id or getattr(self.tools, "run_id", "demo"),
        )

    def decide_approval_ticket(
        self,
        ticket_id: str,
        *,
        approve: bool,
        expected_version: int,
    ) -> dict[str, Any]:
        if self.cas is None:
            return {"ok": False, "status_code": 400, "error": "GUARD_CAS is disabled"}
        return self.cas.decide_ticket(
            ticket_id,
            approve=approve,
            expected_version=expected_version,
        )

    def get_approval_ticket(self, ticket_id: str) -> ApprovalTicket | None:
        if self.cas is None:
            return None
        return self.cas.get_ticket(ticket_id)

    def dispatch(self, name: str, args: dict[str, Any]) -> dict[str, Any]:
        """统一工具分发：READ 直放/按需卸载、STAGING 走门禁/CAS登记、COMMIT 走完整责任链。"""
        if name == "read_offload_slice":
            if self.offload is None:
                return {
                    "ok": False,
                    "status_code": 400,
                    "error": "GUARD_OFFLOAD is disabled; offload slice store is not active.",
                }
            return self.offload.read_slice(
                blob_id=str(args.get("blob_id", "")),
                offset=int(args.get("offset", 0)),
                limit=int(args.get("limit", 1200)),
                query=args.get("query"),
            )

        if name == "list_items":
            res = self.tools.list_items(**args)
        elif name == "lookup_order_by_ref":
            res = self.tools.lookup_order_by_ref(**args)
        elif name == "preview_order":
            if self.gate is not None:
                res = self.gate.preview_order(**args)
                if res.get("ok") and self.cas is not None:
                    data = res["data"]
                    self.cas.record_preview_snapshot(
                        data["preview_token"],
                        Decimal(str(data["quoted_price"])),
                        int(data["stock"]),
                    )
            elif self.cas is not None:
                res = self.cas.preview_order(**args)
            else:
                res = self.tools.preview_order(**args)
        elif name == "submit_order":
            call_args = dict(args)
            # 兼容 approval_id 与 ticket_id 参数，且仅在启用 CAS 时透传（绝不泄给下游假商店）
            ticket_id = call_args.pop("ticket_id", None) or call_args.pop("approval_id", None)
            if ticket_id is not None and self.cas is not None:
                call_args["ticket_id"] = ticket_id
            res = self._submit_entry(**call_args)
        else:
            return {"ok": False, "error": f"Unknown tool: {name}"}

        if self.offload is not None:
            return self.offload.maybe_offload(name, res)
        return res
