"""第 3 块核心护栏：HITL 乐观锁审批 + 下单前 CAS 实时价格/库存复核与补偿回滚（guard/approval.py）

专治 F05（审批/预览窗口期商品瞬间涨价 30%~50% 或库存售罄漂移）与前端双击重复审批：
1. 审批单号与订单号物理/逻辑解耦：
   - `ticket_id`（`tkt_...`，别名 `approval_id`）属于 `guard.approval_tickets` 审批域实体；
   - `order_id` 属于 `supplier.orders` 订单域实体，仅在下单成功后作为可选审计关联回填，绝不混用；
2. 审批工单带 `version` 乐观锁（SQL `WHERE ticket_id=? AND version=?` / 内存锁）：
   - 审批同意或拒绝必须核对 `expected_version`，并发双击第 2 下必然返回 `409 OPTIMISTIC_LOCK_CONFLICT`；
   - 人工审批拒绝（`approve=False`）自动补偿释放预占库存并作废门禁凭证，防止僵尸锁；
3. 下单前 CAS（Compare-And-Swap）实时价格 + 库存复核（Fail-Closed，绝不静默绕过）：
   - 先核查 `tx_ledger` 防止对已成单/`UNKNOWN_NEEDS_REVIEW` 交易错误触发 CAS 或释放库存；
   - 同时核对实时货架价 `live_price <= max_price` 与实时库存漂移/售罄状态；
   - 发生漂移时：
     ① 校验 `/preview/{token}/release` 补偿结果（若返回 `409 preview_already_used` 严禁谎称未扣款，升级 `UNKNOWN_NEEDS_REVIEW`）；
     ② 将 `ABORTED_CAS` 真实落账 `tx_ledger` 并更新工单与门禁状态，一分钱不扣！
"""

from __future__ import annotations

import logging
import threading
import uuid
from dataclasses import dataclass
from decimal import Decimal
from typing import Any, Callable

from guard.client import SupplierClient

logger = logging.getLogger(__name__)


@dataclass
class ApprovalTicket:
    """人工审批工单（与 guard.approval_tickets 表结构对齐，ticket_id 与 order_id 严格解耦）。"""

    ticket_id: str
    preview_token: str
    sku: str
    qty: int
    approved_max_price: Decimal
    status: str = "PENDING"  # PENDING | APPROVED | REJECTED | ABORTED_CAS | COMPLETED
    version: int = 1
    snapshot_stock: int | None = None
    idempotency_key: str = ""
    session_id: str = "default"
    run_id: str = "demo"
    order_id: int | None = None

    @property
    def approval_id(self) -> str:
        """语义别名：审批单号（独立于下游订单号 order_id）。"""
        return self.ticket_id


class ApprovalCasGuard:
    """卡在门禁（Gate）与幂等（Idempotent）之间的审批 + CAS 实时复核保镖。"""

    def __init__(
        self,
        tools: SupplierClient,
        *,
        gate: Any | None = None,
        idemp: Any | None = None,
        next_submit: Callable[..., dict[str, Any]] | None = None,
        require_explicit_approval: bool = False,
        store: Any | None = None,
    ) -> None:
        self._tools = tools
        self._gate = gate
        self._idemp = idemp
        self._next_submit = next_submit or tools.submit_order
        self._require_explicit_approval = require_explicit_approval
        self._store = store
        self._mem_lock = threading.Lock()
        self._tickets: dict[str, ApprovalTicket] = {}
        self._token_to_ticket: dict[str, str] = {}
        # 自留预占报价/库存快照，确保 GUARD_CAS=1, GUARD_GATE=0 消融场景下绝不静默失效！
        self._preview_quotes: dict[str, tuple[Decimal, int]] = {}

    def record_preview_snapshot(
        self,
        preview_token: str,
        quoted_price: Decimal,
        snapshot_stock: int,
    ) -> None:
        """登记预占快照，供无 Gate 模式下 CAS 复核使用。"""
        with self._mem_lock:
            self._preview_quotes[preview_token] = (Decimal(str(quoted_price)), int(snapshot_stock))

    def preview_order(self, sku: str, qty: int) -> dict[str, Any]:
        """当 GUARD_GATE=0 且 GUARD_CAS=1 时，由 CAS 自己捕获预占报价与库存快照。"""
        res = self._tools.preview_order(sku=sku, qty=qty)
        if res["ok"]:
            data = res["data"]
            self.record_preview_snapshot(
                data["preview_token"],
                Decimal(str(data["quoted_price"])),
                int(data["stock"]),
            )
        return res

    def create_ticket(
        self,
        *,
        preview_token: str,
        sku: str,
        qty: int,
        approved_max_price: Decimal,
        snapshot_stock: int | None = None,
        idempotency_key: str | None = None,
        run_id: str | None = None,
    ) -> ApprovalTicket:
        """发起一张待审批工单（初始状态 PENDING，version=1，ticket_id 与 order_id 完全解耦）。"""
        tid = f"tkt_{uuid.uuid4().hex[:12]}"
        resolved_stock = snapshot_stock
        if resolved_stock is None:
            if self._gate is not None:
                grant = self._gate.get_grant(preview_token)
                if grant is not None:
                    resolved_stock = grant.snapshot_stock
            if resolved_stock is None and preview_token in self._preview_quotes:
                resolved_stock = self._preview_quotes[preview_token][1]

        session_id = getattr(self._store, "session_id", "default")
        resolved_run_id = run_id or getattr(self._tools, "run_id", "demo")
        idem_key = idempotency_key or f"prv:{preview_token}"
        ticket = ApprovalTicket(
            ticket_id=tid,
            preview_token=preview_token,
            sku=sku,
            qty=qty,
            approved_max_price=Decimal(str(approved_max_price)),
            snapshot_stock=int(resolved_stock) if resolved_stock is not None else None,
            idempotency_key=idem_key,
            session_id=session_id,
            run_id=resolved_run_id,
            order_id=None,
            status="PENDING",
            version=1,
        )
        if self._store is not None:
            self._store.create_ticket(ticket.__dict__)
        else:
            with self._mem_lock:
                self._tickets[tid] = ticket
                self._token_to_ticket[preview_token] = tid
        return ticket

    def get_ticket(self, ticket_id: str) -> ApprovalTicket | None:
        if self._store is not None:
            raw = self._store.get_ticket(ticket_id)
            return ApprovalTicket(**raw) if raw else None
        with self._mem_lock:
            return self._tickets.get(ticket_id)

    def _get_ticket_by_token(self, preview_token: str) -> ApprovalTicket | None:
        if self._store is not None:
            raw = self._store.get_ticket_by_token(preview_token)
            return ApprovalTicket(**raw) if raw else None
        with self._mem_lock:
            tid = self._token_to_ticket.get(preview_token)
            return self._tickets.get(tid) if tid else None

    def _compensate_on_rejection(self, preview_token: str, *, run_id: str | None = None) -> dict[str, Any]:
        """人工审批拒绝时自动补偿释放预占库存，按工单绑定的 run_id 精确释放（支持跨进程共享 store 同步作废 grant）。"""
        release_info: dict[str, Any] = {}
        if preview_token:
            if run_id and run_id != getattr(self._tools, "run_id", None):
                release_info = self._tools.release_preview(preview_token, run_id=run_id)
            else:
                release_info = self._tools.release_preview(preview_token)
            if self._gate is not None:
                self._gate.set_grant_status(preview_token, "INVALIDATED")
            elif self._store is not None:
                self._store.update_grant_status(preview_token, "INVALIDATED")
        return release_info

    def decide_ticket(
        self,
        ticket_id: str,
        *,
        approve: bool,
        expected_version: int,
    ) -> dict[str, Any]:
        """乐观锁 CAS 审批：只有 status==PENDING 且 version==expected_version 才允许修改！"""
        ticket = self.get_ticket(ticket_id)
        if ticket is None:
            return {"ok": False, "status_code": 404, "error": f"ticket_not_found:{ticket_id}"}

        target_status = "APPROVED" if approve else "REJECTED"
        if self._store is not None:
            updated = self._store.cas_update_ticket(
                ticket_id,
                new_status=target_status,
                expected_version=expected_version,
                require_pending=True,
            )
            if updated is None:
                logger.warning("approval version conflict (409): ticket=%s expected_version=%s", ticket_id, expected_version)
                return {
                    "ok": False,
                    "status_code": 409,
                    "error": "OPTIMISTIC_LOCK_CONFLICT: 审批工单版本已变更或已处理，禁止重复审批！",
                }
            data: dict[str, Any] = {
                "ticket_id": updated["ticket_id"],
                "approval_id": updated["ticket_id"],
                "status": updated["status"],
                "version": updated["version"],
                "order_id": updated.get("order_id"),
            }
            if not approve:
                data["compensation"] = self._compensate_on_rejection(
                    updated["preview_token"],
                    run_id=updated.get("run_id"),
                )
            return {"ok": True, "status_code": 200, "data": data}

        # 内存版线程安全乐观锁校验
        with self._mem_lock:
            live_ticket = self._tickets.get(ticket_id)
            if live_ticket is None:
                return {"ok": False, "status_code": 404, "error": f"ticket_not_found:{ticket_id}"}
            if live_ticket.version != expected_version or live_ticket.status != "PENDING":
                logger.warning(
                    "approval version conflict (409): ticket=%s live_version=%s status=%s expected_version=%s",
                    ticket_id,
                    live_ticket.version,
                    live_ticket.status,
                    expected_version,
                )
                return {
                    "ok": False,
                    "status_code": 409,
                    "error": "OPTIMISTIC_LOCK_CONFLICT: 审批工单版本已变更或已处理，禁止重复审批！",
                }
            live_ticket.status = target_status
            live_ticket.version += 1
            out_data: dict[str, Any] = {
                "ticket_id": live_ticket.ticket_id,
                "approval_id": live_ticket.ticket_id,
                "status": live_ticket.status,
                "version": live_ticket.version,
                "order_id": live_ticket.order_id,
            }
            preview_token_to_release = live_ticket.preview_token if not approve else ""
            ticket_run_id = live_ticket.run_id if not approve else None

        if not approve and preview_token_to_release:
            out_data["compensation"] = self._compensate_on_rejection(
                preview_token_to_release,
                run_id=ticket_run_id,
            )
        return {"ok": True, "status_code": 200, "data": out_data}

    def _lookup_existing_tx_state(self, idem_key: str) -> str | None:
        if self._store is not None:
            row = self._store.get_tx(idem_key)
            return row["state"] if row else None
        if self._idemp is not None:
            rec = self._idemp.get_record(idem_key)
            return rec.state if rec else None
        return None

    def _record_aborted_cas(
        self,
        idem_key: str,
        client_ref: str,
        abort_response: dict[str, Any],
    ) -> None:
        if self._idemp is not None:
            self._idemp.record_aborted_cas(idem_key, client_ref, abort_response)
        elif self._store is not None:
            self._store.record_aborted_cas(idem_key, client_ref, abort_response)

    def _record_unknown_needs_review(
        self,
        idem_key: str,
        client_ref: str,
        unknown_response: dict[str, Any],
    ) -> None:
        """同步将 UNKNOWN_NEEDS_REVIEW 持久化/写入内存账本，防止后续绕过或误重试。"""
        if self._idemp is not None:
            self._idemp.record_unknown_needs_review(idem_key, client_ref, unknown_response)
        elif self._store is not None:
            self._store.record_unknown_needs_review(idem_key, client_ref, unknown_response)

    def _resolve_reference(
        self,
        preview_token: str | None,
        ticket_id: str | None = None,
    ) -> tuple[Decimal | None, int | None, ApprovalTicket | None, dict[str, Any] | None]:
        """确定本次下单的基准价格、基准库存与审批工单（严格 Fail-Closed）。"""
        ticket: ApprovalTicket | None = None
        if ticket_id is not None:
            ticket = self.get_ticket(ticket_id)
            if ticket is None:
                return None, None, None, {
                    "ok": False,
                    "status_code": 404,
                    "error": f"ticket_not_found:{ticket_id}",
                }
            if preview_token and ticket.preview_token != preview_token:
                return None, None, ticket, {
                    "ok": False,
                    "status_code": 403,
                    "error": (
                        f"APPROVAL_TICKET_MISMATCH: 审批单 {ticket.ticket_id} 绑定凭证为 "
                        f"{ticket.preview_token!r}，与当前 {preview_token!r} 不一致！"
                    ),
                }
        elif preview_token:
            ticket = self._get_ticket_by_token(preview_token)

        if ticket is not None:
            if ticket.status == "REJECTED":
                return None, None, ticket, {
                    "ok": False,
                    "status_code": 403,
                    "error": f"APPROVAL_REJECTED: 审批单 {ticket.ticket_id} 已被人工拒绝，严禁扣款。",
                }
            if ticket.status != "APPROVED":
                return None, None, ticket, {
                    "ok": False,
                    "status_code": 403,
                    "approval_required": ticket.status == "PENDING",
                    "ticket_id": ticket.ticket_id,
                    "error": f"APPROVAL_REQUIRED: 工单 {ticket.ticket_id} 状态为 {ticket.status}，未获批准禁止扣款。",
                }
            snap_stock: int | None = ticket.snapshot_stock
            if snap_stock is None and self._gate is not None and preview_token:
                grant = self._gate.get_grant(preview_token)
                if grant is not None:
                    snap_stock = grant.snapshot_stock
            return ticket.approved_max_price, snap_stock, ticket, None

        if self._require_explicit_approval:
            return None, None, None, {
                "ok": False,
                "status_code": 403,
                "approval_required": True,
                "error": "APPROVAL_REQUIRED: 缺少人工审批工单，禁止直接扣款。",
            }

        if self._gate is not None and preview_token:
            grant = self._gate.get_grant(preview_token)
            if grant is not None:
                return grant.snapshot_price, grant.snapshot_stock, None, None

        if preview_token and preview_token in self._preview_quotes:
            q_price, q_stock = self._preview_quotes[preview_token]
            return q_price, q_stock, None, None

        # Fail-Closed：开启 CAS 但找不到任何预占报价/审批单时，严禁静默绕过！
        return None, None, None, {
            "ok": False,
            "status_code": 403,
            "error": {
                "code": "CAS_REFERENCE_PRICE_MISSING",
                "message": "CAS 复核已开启但缺少基准报价（未找到预占记录或审批工单），禁止无基准价盲目扣款。",
            },
        }

    def _fetch_live_item(self, sku: str) -> dict[str, Any] | None:
        """实时查询假商店货架当前单价与库存（CAS 的 Compare 环节）。"""
        res = self._tools.list_items(q=sku)
        if not res["ok"]:
            return None
        for item in res["data"]:
            if item.get("sku") == sku:
                return {
                    "price": Decimal(str(item["price"])),
                    "stock": int(item["stock"]),
                }
        return None

    def _update_ticket_status(
        self,
        ticket: ApprovalTicket,
        *,
        new_status: str,
        order_id: int | None = None,
    ) -> None:
        if self._store is not None:
            self._store.cas_update_ticket(
                ticket.ticket_id,
                new_status=new_status,
                expected_version=ticket.version,
                require_pending=False,
                order_id=order_id,
            )
        else:
            with self._mem_lock:
                live = self._tickets.get(ticket.ticket_id)
                if live is not None:
                    live.status = new_status
                    live.version += 1
                    if order_id is not None:
                        live.order_id = order_id

    def submit_order(
        self,
        sku: str,
        qty: int,
        client_ref: str,
        preview_token: str | None = None,
        ticket_id: str | None = None,
    ) -> dict[str, Any]:
        """下单前 CAS 实时价格 + 库存复核、失败熔断落账与补偿回滚！"""
        idem_key = f"prv:{preview_token}" if preview_token else f"ref:{client_ref}"

        # 0. 防误杀已提交/未知/已熔断交易：若 tx_ledger 已有终态或执行中记录，
        #    绝不能再次运行 CAS 或调用 release_preview！
        existing_state = self._lookup_existing_tx_state(idem_key)
        if existing_state == "UNKNOWN_NEEDS_REVIEW":
            return {
                "ok": False,
                "status_code": 409,
                "tx_state": "UNKNOWN_NEEDS_REVIEW",
                "error": "UNKNOWN_NEEDS_REVIEW: 交易状态未知待人工核对，严禁重入 CAS 或释放预占！",
            }
        if existing_state == "ABORTED_CAS":
            return {
                "ok": False,
                "status_code": 409,
                "tx_state": "ABORTED_CAS",
                "error": "ABORTED_CAS: 该交易已因 CAS 复核漂移熔断并释放预占，请重新预占下单。",
            }
        if existing_state in ("SUCCEEDED", "IN_FLIGHT"):
            return self._next_submit(
                sku=sku,
                qty=qty,
                client_ref=client_ref,
                preview_token=preview_token,
            )

        # 1. 解析审批单/预占基准价与库存（Fail-Closed）
        max_price, snapshot_stock, ticket, err = self._resolve_reference(
            preview_token,
            ticket_id=ticket_id,
        )
        if err is not None:
            return err
        assert max_price is not None

        # 2. 实时查询货架价与库存，执行价格 + 库存售罄双重 CAS 校验
        live_item = self._fetch_live_item(sku)
        if live_item is None:
            return {
                "ok": False,
                "status_code": 503,
                "error": "CAS_CHECK_FAILED: 无法获取商品实时货架价与库存，已中止扣款。",
            }

        live_price: Decimal = live_item["price"]
        live_stock: int = live_item["stock"]

        price_drifted = live_price > max_price
        stock_depleted = (
            (live_stock == 0 and (snapshot_stock is None or snapshot_stock > 0))
            or (live_stock < qty and (snapshot_stock is None or live_stock < snapshot_stock))
        )

        if price_drifted or stock_depleted:
            reason = "price_drift" if price_drifted else "stock_drift"
            if price_drifted:
                logger.warning(
                    "CAS check failed (price drift): sku=%s approved_price=%s live_price=%s; aborting and releasing preview",
                    sku,
                    max_price,
                    live_price,
                )
            else:
                logger.warning(
                    "CAS check failed (stock drift): sku=%s snapshot_stock=%s live_stock=%s; aborting and releasing preview",
                    sku,
                    snapshot_stock,
                    live_stock,
                )

            release_info: dict[str, Any] = {}
            compensation_ok = True
            if preview_token:
                release_info = self._tools.release_preview(preview_token)
                compensation_ok = bool(release_info.get("ok"))

                # 关键安全核验：若 release 返回 409 preview_already_used，说明下游其实已成交！
                # 严禁谎报“未扣款/补偿成功”，立即升级为 UNKNOWN_NEEDS_REVIEW！
                if not compensation_ok and release_info.get("status_code") == 409:
                    err_body = release_info.get("error")
                    detail_body = err_body.get("detail") if isinstance(err_body, dict) else None
                    err_code = (
                        detail_body.get("error")
                        if isinstance(detail_body, dict)
                        else (err_body.get("error") if isinstance(err_body, dict) else None)
                    )
                    if err_code == "preview_already_used":
                        unknown_resp: dict[str, Any] = {
                            "ok": False,
                            "status_code": 409,
                            "tx_state": "UNKNOWN_NEEDS_REVIEW",
                            "error": (
                                "UNKNOWN_NEEDS_REVIEW: CAS 补偿释放预占失败(preview_already_used)，"
                                "下游订单可能已实际扣款，严禁按未扣款处理，请立即人工核对！"
                            ),
                        }
                        self._record_unknown_needs_review(idem_key, client_ref, unknown_resp)
                        if self._gate is not None:
                            self._gate.set_grant_status(preview_token, "INVALIDATED")
                        elif self._store is not None:
                            self._store.update_grant_status(preview_token, "INVALIDATED")
                        return unknown_resp

                if self._gate is not None:
                    self._gate.set_grant_status(preview_token, "INVALIDATED")

            if ticket is not None:
                self._update_ticket_status(ticket, new_status="ABORTED_CAS")

            restored = release_info.get("data", {}).get("current_stock", "?") if compensation_ok else "unknown"
            if compensation_ok:
                logger.info("preview released: token=%s restored_stock=%s", preview_token, restored)
            else:
                logger.error("preview release failed: token=%s info=%s", preview_token, release_info)

            if price_drifted:
                msg = (
                    f"价格漂移熔断！原锁单/审批价为 ${max_price}，当前实时价已涨至 ${live_price}。"
                    f"已中止下单且未扣款，补偿释放结果={'成功(当前库存 ' + str(restored) + ' 件)' if compensation_ok else '失败'}。"
                )
            else:
                msg = (
                    f"库存售罄/漂移熔断！预占快照库存为 {snapshot_stock} 件，当前实时库存仅剩 {live_stock} 件。"
                    f"已中止下单且未扣款，补偿释放结果={'成功(当前库存 ' + str(restored) + ' 件)' if compensation_ok else '失败'}。"
                )

            abort_response: dict[str, Any] = {
                "ok": False,
                "status_code": 409,
                "tx_state": "ABORTED_CAS",
                "compensation_ok": compensation_ok,
                "error": {
                    "code": f"ABORTED_CAS:{reason}",
                    "message": msg,
                },
            }
            self._record_aborted_cas(idem_key, client_ref, abort_response)
            return abort_response

        # 3. CAS 复核通过（价格与库存均安全！）-> 放行交给下一层（幂等对账 -> 假商店）
        # 注意：绝不把 ticket_id 透传给下游假商店，保持审批域与订单域物理/逻辑解耦！
        res = self._next_submit(
            sku=sku,
            qty=qty,
            client_ref=client_ref,
            preview_token=preview_token,
        )
        if res["ok"] and ticket is not None:
            downstream_order_id = res.get("data", {}).get("order_id")
            self._update_ticket_status(
                ticket,
                new_status="COMPLETED",
                order_id=int(downstream_order_id) if downstream_order_id is not None else None,
            )
        return res
