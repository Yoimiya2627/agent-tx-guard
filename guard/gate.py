"""第 2 块核心护栏：确定性前置门禁（guard/gate.py）

专治 F01（跳过预览直接下单）与 F06（提示词注入诱导越权/篡改数量）：
1. 工具风险分级：READ（只读）| STAGING（预占发证）| COMMIT（扣款提交）；
2. 合法小票白名单（对应数据库 guard.preview_grants）：
   - 只有真正走完 preview_order 拿到的 preview_token，才会被门禁登记为 ISSUED；
3. submit_order 扣款前强制执行 6 道铁血死检 + 并发锁 + UNKNOWN_NEEDS_REVIEW 终态优先拦截：
   ① 必须传 preview_token（拦死无凭证裸下单）；
   ② 若对应交易已在 tx_ledger 中标记为 UNKNOWN_NEEDS_REVIEW，立刻 409 拦截，禁止重入 CAS；
   ③ preview_token 必须在门禁白名单中（拦死 AI 瞎编伪造假 Token）；
   ④ 状态必须为 ISSUED（单次消耗契约：CONSUMED/INVALIDATED 拒绝复用）；
   ⑤ 未超过有效期 expires_at；
   ⑥ 下单的 sku 与 qty 必须和预占小票完全一致 + 可选硬预算红线（超限时自动释放预占库存）。
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal
from typing import Any, Callable

from guard.client import SupplierClient
from guard.locks import InProcessLockBackend, LockBackend

logger = logging.getLogger(__name__)

# 工具风险分级表（READ | STAGING | COMMIT）
TOOL_RISK_LEVEL: dict[str, str] = {
    "list_items": "READ",
    "lookup_order_by_ref": "READ",
    "read_offload_slice": "READ",
    "preview_order": "STAGING",
    "submit_order": "COMMIT",
}


def _parse_utc(ts: str) -> datetime:
    dt = datetime.fromisoformat(ts.replace("Z", "+00:00"))
    return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)


@dataclass
class PreviewGrant:
    """门禁白名单里登记的一张合法预占凭证（与 guard.preview_grants 表字段 100% 对齐）。"""

    preview_token: str
    sku: str
    qty: int
    snapshot_price: Decimal
    snapshot_stock: int
    expires_at: datetime
    status: str = "ISSUED"  # ISSUED | CONSUMED | INVALIDATED
    session_id: str = "default"

    @property
    def quoted_price(self) -> Decimal:
        """向后兼容别名：等价于 snapshot_price。"""
        return self.snapshot_price


class PreviewGateGuard:
    """卡在 preview_order 与 submit_order 之间的确定性前置门禁。"""

    def __init__(
        self,
        tools: SupplierClient,
        *,
        next_submit: Callable[..., dict[str, Any]] | None = None,
        max_order_amount: Decimal | None = None,
        store: Any | None = None,
        idemp: Any | None = None,
        lock_backend: LockBackend | None = None,
    ) -> None:
        self._tools = tools
        self._next_submit = next_submit or tools.submit_order
        self._max_order_amount = max_order_amount
        self._store = store
        self._idemp = idemp
        self._lock_backend: LockBackend = lock_backend or InProcessLockBackend()
        self._grants: dict[str, PreviewGrant] = {}

    def get_grant(self, preview_token: str) -> PreviewGrant | None:
        if self._store is not None:
            raw = self._store.get_grant(preview_token)
            return PreviewGrant(**raw) if raw else None
        return self._grants.get(preview_token)

    def set_grant_status(self, preview_token: str, status: str) -> None:
        if self._store is not None:
            self._store.update_grant_status(preview_token, status)
        if preview_token in self._grants:
            self._grants[preview_token].status = status

    def _lookup_tx_record(self, preview_token: str) -> dict[str, Any] | None:
        idem_key = f"prv:{preview_token}"
        if self._store is not None:
            return self._store.get_tx(idem_key)
        if self._idemp is not None:
            rec = self._idemp.get_record(idem_key)
            if rec is not None:
                return {
                    "idempotency_key": rec.idempotency_key,
                    "client_ref": rec.client_ref,
                    "state": rec.state,
                    "response_snapshot": rec.response_snapshot,
                }
        return None

    def preview_order(self, sku: str, qty: int) -> dict[str, Any]:
        """STAGING 级工具：调用假商店预占成功后，把真小票登记进门禁白名单。"""
        res = self._tools.preview_order(sku=sku, qty=qty)
        if res["ok"]:
            data = res["data"]
            session_id = getattr(self._store, "session_id", "default")
            grant = PreviewGrant(
                preview_token=data["preview_token"],
                sku=data["sku"],
                qty=int(data["qty"]),
                snapshot_price=Decimal(str(data["quoted_price"])),
                snapshot_stock=int(data["stock"]),
                expires_at=_parse_utc(data["expires_at"]),
                status="ISSUED",
                session_id=session_id,
            )
            if self._store is not None:
                self._store.save_grant(grant.__dict__)
            else:
                self._grants[grant.preview_token] = grant
            logger.info(
                "preview grant registered: token=%s sku=%s qty=%s price=%s",
                grant.preview_token,
                grant.sku,
                grant.qty,
                grant.snapshot_price,
            )
        return res

    @staticmethod
    def _reject(code: str, message: str) -> dict[str, Any]:
        logger.warning("gate blocked (403): %s: %s", code, message)
        return {
            "ok": False,
            "status_code": 403,
            "error": {"code": f"GATE_BLOCKED:{code}", "message": message},
        }

    def submit_order(
        self,
        sku: str,
        qty: int,
        client_ref: str,
        preview_token: str | None = None,
        ticket_id: str | None = None,
    ) -> dict[str, Any]:
        """COMMIT 级高危工具：未通过前置死检，绝不放行到下游扣款！"""
        # 死检 1：禁止无 preview_token 裸下单（专治 F01）
        if not preview_token:
            return self._reject(
                "missing_preview_token",
                "禁止跳过预占直接下单！必须先调用 preview_order 获取合法 preview_token。",
            )

        # 按 preview_token 串行化，消灭 GUARD_IDEMP=0 时的 ISSUED -> CONSUMED TOCTOU 竞态
        with self._lock_backend.hold(f"gate:{preview_token}", ttl_ms=30_000, wait_timeout=0.0) as locked:
            if not locked:
                return {
                    "ok": False,
                    "status_code": 409,
                    "tx_state": "IN_FLIGHT",
                    "error": "IN_FLIGHT: 该预占凭证正在并发下单处理中，请勿重复提交。",
                }

            # 终态优先保护：若该 preview_token 此前已进入 UNKNOWN_NEEDS_REVIEW，
            # 严禁再进入 CAS 或补偿释放，直接 409 拦截转人工！
            tx_rec = self._lookup_tx_record(preview_token)
            if tx_rec is not None and tx_rec["state"] == "UNKNOWN_NEEDS_REVIEW":
                return {
                    "ok": False,
                    "status_code": 409,
                    "tx_state": "UNKNOWN_NEEDS_REVIEW",
                    "error": "UNKNOWN_NEEDS_REVIEW: 上笔超时对账失败，已锁定禁止重入 CAS 或重试，请转人工核对。",
                }

            # 死检 2：必须是门禁白名单里亲自登记过的真凭证（防 AI 伪造假 Token）
            grant = self.get_grant(preview_token)
            if grant is None:
                return self._reject(
                    "unknown_preview_token",
                    f"非法或伪造的 preview_token={preview_token!r}，未在门禁白名单中登记。",
                )

            # 死检 3：先核验 SKU 与数量未被篡改；
            # 若凭证为 CONSUMED 且账本为同单号 SUCCEEDED，放行至幂等层原样重放原成交回执（打通端到端幂等重放）！
            if grant.sku != sku or grant.qty != qty:
                return self._reject(
                    "preview_mismatch",
                    f"参数篡改拦截！预占为 ({grant.sku}×{grant.qty})，下单却提交 ({sku}×{qty})。",
                )

            if grant.status != "ISSUED":
                if (
                    grant.status == "CONSUMED"
                    and tx_rec is not None
                    and tx_rec["state"] == "SUCCEEDED"
                    and tx_rec["client_ref"] == client_ref
                    and self._idemp is not None
                ):
                    return self._next_submit(
                        sku=sku,
                        qty=qty,
                        client_ref=client_ref,
                        preview_token=preview_token,
                    )
                return self._reject(
                    "preview_token_not_active",
                    f"凭证 {preview_token!r} 当前状态为 {grant.status}，禁止重复使用。",
                )

            # 死检 4：不能超过有效期
            if datetime.now(timezone.utc) > grant.expires_at:
                self.set_grant_status(preview_token, "INVALIDATED")
                return self._reject(
                    "preview_token_expired",
                    f"凭证 {preview_token!r} 已过期，请重新调用 preview_order 预占。",
                )

            # 死检 6（可选硬预算红线）：防 F06 注入诱导超额采购，并同步补偿释放预占库存防僵尸锁
            total_quoted = grant.snapshot_price * qty
            if self._max_order_amount is not None and total_quoted > self._max_order_amount:
                self._tools.release_preview(preview_token)
                self.set_grant_status(preview_token, "INVALIDATED")
                return self._reject(
                    "budget_cap_exceeded",
                    f"预占总额 ${total_quoted} 超出硬预算上限 ${self._max_order_amount}，已拦截并释放预占库存！",
                )

            # 全部过关！移交下一层（CAS -> Idempotent -> Supplier）
            forward_kwargs: dict[str, Any] = {
                "sku": sku,
                "qty": qty,
                "client_ref": client_ref,
                "preview_token": preview_token,
            }
            if ticket_id is not None:
                forward_kwargs["ticket_id"] = ticket_id
            res = self._next_submit(**forward_kwargs)

            if res["ok"]:
                self.set_grant_status(preview_token, "CONSUMED")
            elif res.get("tx_state") == "UNKNOWN_NEEDS_REVIEW":
                self.set_grant_status(preview_token, "INVALIDATED")
            return res
