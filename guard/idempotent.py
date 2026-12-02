"""第 1 块核心护栏：端到端幂等 + 504/网络超时查单对账 + 僵死 IN_FLIGHT 自愈（guard/idempotent.py）

核心机制：
1. 幂等键强绑定 `preview_token`（`prv:{preview_token}`；无预占时退回 `ref:{client_ref}`）；
2. 跨交易复用 `client_ref` 冲突保护：
   - 同一交易重试（同 `idempotency_key`）精准命中 `SUCCEEDED` 快照返回，零双花；
   - 不同 `preview_token` 复用已占用 `client_ref` 时，绝不抛未捕获 `IntegrityError` 也不认错前单，
     而是确定性返回 `409 CLIENT_REF_REUSED`；
3. 504 与真实网络超时对账协议：
   - 下单遇 504 或 `uncertain=True`（如真实 `httpx.ReadTimeout` / 连接中断）严禁盲目重试，
     必先调用 `GET /orders/by-ref/{client_ref}` 并在返回 `orders` 中按 `preview_token + sku + qty` 精确匹配；
   - 匹配到已成单（F02）-> 标 `SUCCEEDED`，原单直出；
   - 确认未成单（F03）-> 用原 `client_ref` 安全补发 1 次；
   - 查单也超时（F04）-> 标 `UNKNOWN_NEEDS_REVIEW` 挂起转人工，锁死后续重试；
4. 僵死 `IN_FLIGHT` 崩溃自愈 + 分布式锁（Redis `SET NX PX` + Lua / 本地线程锁降级）：
   - 进程在 `IN_FLIGHT` 阶段崩溃超过 `in_flight_timeout_seconds` 后，新进程通过版本 CAS 接管，
     并强制先走查单对账再决定返还或补发，彻底消除永久死锁。
"""

from __future__ import annotations

import logging
import threading
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

from guard.client import SupplierClient
from guard.locks import InProcessLockBackend, LockBackend

logger = logging.getLogger(__name__)


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


@dataclass
class LedgerRecord:
    """护栏账本里的一条交易记录（对应数据库 guard.tx_ledger 表结构）。"""

    idempotency_key: str
    client_ref: str
    state: str  # IN_FLIGHT | SUCCEEDED | FAILED_RETRYABLE | UNKNOWN_NEEDS_REVIEW | ABORTED_CAS
    response_snapshot: dict[str, Any] | None = None
    session_id: str = "default"
    version: int = 1
    updated_at: datetime | None = None


class IdempotentOrderGuard:
    """包在 SupplierClient.submit_order 外面的确定性幂等与超时对账保镖。"""

    def __init__(
        self,
        tools: SupplierClient,
        *,
        store: Any | None = None,
        lock_backend: LockBackend | None = None,
        in_flight_timeout_seconds: float = 60.0,
    ) -> None:
        self._tools = tools
        self._store = store
        self._lock_backend: LockBackend = lock_backend or InProcessLockBackend()
        self._in_flight_timeout = in_flight_timeout_seconds
        self._mem_lock = threading.Lock()
        self._ledger: dict[str, LedgerRecord] = {}
        self._ref_to_key: dict[str, str] = {}

    @staticmethod
    def build_key(client_ref: str, preview_token: str | None) -> str:
        """幂等键强绑定 preview_token：一张预占报价单最多只能成交一次！"""
        if preview_token:
            return f"prv:{preview_token}"
        return f"ref:{client_ref}"

    @staticmethod
    def _dict_to_record(raw: dict[str, Any]) -> LedgerRecord:
        return LedgerRecord(
            idempotency_key=raw["idempotency_key"],
            client_ref=raw["client_ref"],
            state=raw["state"],
            response_snapshot=raw.get("response_snapshot"),
            session_id=raw.get("session_id", "default"),
            version=int(raw.get("version", 1)),
            updated_at=raw.get("updated_at"),
        )

    def get_record(self, idem_key: str) -> LedgerRecord | None:
        if self._store is not None:
            row = self._store.get_tx(idem_key)
            return self._dict_to_record(row) if row else None
        with self._mem_lock:
            return self._ledger.get(idem_key)

    def get_record_by_client_ref(self, client_ref: str) -> LedgerRecord | None:
        if self._store is not None:
            row = self._store.get_tx_by_client_ref(client_ref)
            return self._dict_to_record(row) if row else None
        with self._mem_lock:
            key = self._ref_to_key.get(client_ref)
            return self._ledger.get(key) if key else None

    def record_aborted_cas(
        self,
        idem_key: str,
        client_ref: str,
        response_snapshot: dict[str, Any],
    ) -> None:
        """将 CAS 熔断结果落账为 ABORTED_CAS（支持持久化与内存双模式）。"""
        if self._store is not None:
            self._store.record_aborted_cas(idem_key, client_ref, response_snapshot)
            return
        with self._mem_lock:
            existing = self._ledger.get(idem_key)
            if existing is not None:
                if existing.state not in ("SUCCEEDED", "UNKNOWN_NEEDS_REVIEW"):
                    existing.state = "ABORTED_CAS"
                    existing.version += 1
                    existing.response_snapshot = response_snapshot
                    existing.updated_at = _utc_now()
                return
            safe_ref = f"cas:{idem_key}" if client_ref in self._ref_to_key else client_ref
            rec = LedgerRecord(
                idempotency_key=idem_key,
                client_ref=safe_ref,
                state="ABORTED_CAS",
                response_snapshot=response_snapshot,
                updated_at=_utc_now(),
            )
            self._ledger[idem_key] = rec
            self._ref_to_key[safe_ref] = idem_key

    def record_unknown_needs_review(
        self,
        idem_key: str,
        client_ref: str,
        response_snapshot: dict[str, Any],
    ) -> None:
        """兜底落账 UNKNOWN_NEEDS_REVIEW（支持持久化与内存双模式，防止后续重试或误判未扣款）。"""
        if self._store is not None:
            self._store.record_unknown_needs_review(idem_key, client_ref, response_snapshot)
            return
        with self._mem_lock:
            existing = self._ledger.get(idem_key)
            if existing is not None:
                if existing.state != "SUCCEEDED":
                    existing.state = "UNKNOWN_NEEDS_REVIEW"
                    existing.version += 1
                    existing.response_snapshot = response_snapshot
                    existing.updated_at = _utc_now()
                return
            safe_ref = f"unk:{idem_key}" if client_ref in self._ref_to_key else client_ref
            rec = LedgerRecord(
                idempotency_key=idem_key,
                client_ref=safe_ref,
                state="UNKNOWN_NEEDS_REVIEW",
                response_snapshot=response_snapshot,
                updated_at=_utc_now(),
            )
            self._ledger[idem_key] = rec
            self._ref_to_key[safe_ref] = idem_key

    def _touch_in_flight(self, rec: LedgerRecord) -> None:
        rec.updated_at = _utc_now()
        if self._store is not None and hasattr(self._store, "touch_tx"):
            self._store.touch_tx(rec.idempotency_key)

    def _save_state(
        self,
        rec: LedgerRecord,
        state: str,
        response_snapshot: dict[str, Any] | None = None,
    ) -> None:
        rec.state = state
        rec.updated_at = _utc_now()
        if response_snapshot is not None:
            rec.response_snapshot = response_snapshot
        if self._store is not None:
            self._store.update_tx(
                rec.idempotency_key,
                state=state,
                response_snapshot=rec.response_snapshot,
            )

    def _claim_in_memory(self, idem_key: str, client_ref: str) -> tuple[bool, str, LedgerRecord]:
        now = _utc_now()
        with self._mem_lock:
            rec = self._ledger.get(idem_key)
            if rec is not None:
                if rec.state == "FAILED_RETRYABLE":
                    rec.state = "IN_FLIGHT"
                    rec.version += 1
                    rec.updated_at = now
                    return True, "CLAIMED", rec
                if rec.state == "IN_FLIGHT" and rec.updated_at is not None:
                    if (now - rec.updated_at).total_seconds() >= self._in_flight_timeout:
                        rec.version += 1
                        rec.updated_at = now
                        return True, "RECOVERED_IN_FLIGHT", rec
                return False, "EXISTING_IDEM_KEY", rec

            owner_key = self._ref_to_key.get(client_ref)
            if owner_key is not None:
                return False, "CLIENT_REF_REUSED", self._ledger[owner_key]

            rec = LedgerRecord(
                idempotency_key=idem_key,
                client_ref=client_ref,
                state="IN_FLIGHT",
                version=1,
                updated_at=now,
            )
            self._ledger[idem_key] = rec
            self._ref_to_key[client_ref] = idem_key
            return True, "CLAIMED", rec

    def submit_order(
        self,
        sku: str,
        qty: int,
        client_ref: str,
        preview_token: str | None = None,
    ) -> dict[str, Any]:
        idem_key = self.build_key(client_ref, preview_token)
        lock_ttl_ms = max(5_000, int(self._in_flight_timeout * 1000))

        with self._lock_backend.hold(f"tx:{idem_key}", ttl_ms=lock_ttl_ms, wait_timeout=0.0) as locked:
            if not locked:
                existing = self.get_record(idem_key)
                if existing is not None:
                    return self._handle_existing(existing)
                return {
                    "ok": False,
                    "status_code": 409,
                    "tx_state": "IN_FLIGHT",
                    "error": "IN_FLIGHT: 该笔订单正在并发处理中，请勿重复提交。",
                }

            # ---------- 第 1 关：账本原子抢占 / client_ref 复用校验 / 僵死 IN_FLIGHT 接管 ----------
            if self._store is not None:
                claimed, raw = self._store.try_claim_tx(
                    idem_key,
                    client_ref,
                    in_flight_timeout_seconds=self._in_flight_timeout,
                )
                outcome = raw.get("claim_outcome", "CLAIMED" if claimed else "EXISTING_IDEM_KEY")
                rec = self._dict_to_record(raw)
            else:
                claimed, outcome, rec = self._claim_in_memory(idem_key, client_ref)

            if not claimed:
                if outcome == "CLIENT_REF_REUSED":
                    return self._reject_client_ref_reused(client_ref, rec)
                return self._handle_existing(rec)

            # 若接管了崩溃遗留的僵死 IN_FLIGHT，严禁直接重下单，必须先查单对账！
            if outcome == "RECOVERED_IN_FLIGHT":
                return self._reconcile_after_timeout(
                    rec,
                    sku=sku,
                    qty=qty,
                    preview_token=preview_token,
                    reason="recovered_from_stale_in_flight",
                )

            # ---------- 第 2 关：真正向假商店发下单请求（兜底捕获网络/未知异常） ----------
            try:
                res = self._tools.submit_order(
                    sku=sku,
                    qty=qty,
                    client_ref=rec.client_ref,
                    preview_token=preview_token,
                )
            except Exception as exc:
                res = {
                    "ok": False,
                    "status_code": 504,
                    "uncertain": True,
                    "error": f"504 Unhandled Client Exception: {exc}",
                }

            if res["ok"]:
                self._save_state(rec, "SUCCEEDED", res)
                return res

            # 仅当明确是非超时的 4xx/确定性失败才标为可重试；504 或 uncertain 网络异常必须查单对账！
            if res.get("status_code") != 504 and not res.get("uncertain"):
                self._save_state(rec, "FAILED_RETRYABLE")
                return res

            # ---------- 第 3 关：遇 504 / 网络超时，严禁盲目重试，立即查单对账！ ----------
            return self._reconcile_after_timeout(
                rec,
                sku=sku,
                qty=qty,
                preview_token=preview_token,
                reason="reconciled_from_f02_false_timeout",
            )

    @staticmethod
    def _reject_client_ref_reused(client_ref: str, owner: LedgerRecord) -> dict[str, Any]:
        logger.warning(
            "client_ref reuse blocked (409): client_ref=%r owner=%r state=%s",
            client_ref,
            owner.idempotency_key,
            owner.state,
        )
        return {
            "ok": False,
            "status_code": 409,
            "error": {
                "code": "CLIENT_REF_REUSED",
                "message": (
                    f"client_ref {client_ref!r} 已被已有交易 {owner.idempotency_key!r} "
                    f"(状态={owner.state}) 使用，禁止跨预占凭证复用；请更换新的 client_ref 重试。"
                ),
                "existing_idempotency_key": owner.idempotency_key,
                "existing_state": owner.state,
                "existing_response": owner.response_snapshot,
            },
        }

    def _handle_existing(self, rec: LedgerRecord) -> dict[str, Any]:
        if rec.state == "SUCCEEDED" and rec.response_snapshot is not None:
            logger.info("idempotency hit: %s already succeeded, returning stored receipt", rec.idempotency_key)
            return rec.response_snapshot
        if rec.state == "UNKNOWN_NEEDS_REVIEW":
            logger.warning("idempotency key %s is UNKNOWN_NEEDS_REVIEW, refusing retry", rec.idempotency_key)
            return {
                "ok": False,
                "status_code": 409,
                "tx_state": "UNKNOWN_NEEDS_REVIEW",
                "error": "UNKNOWN_NEEDS_REVIEW: 上笔超时对账失败，请停止重试并转人工核对账单。",
            }
        if rec.state == "ABORTED_CAS":
            if rec.response_snapshot is not None:
                return rec.response_snapshot
            return {
                "ok": False,
                "status_code": 409,
                "tx_state": "ABORTED_CAS",
                "error": "ABORTED_CAS: 该交易已因 CAS 复核漂移熔断中止，请重新预占下单。",
            }
        return {
            "ok": False,
            "status_code": 409,
            "tx_state": "IN_FLIGHT",
            "error": "IN_FLIGHT: 该笔订单正在处理中，请勿并发重复提交。",
        }

    @staticmethod
    def _find_matching_order(
        data: dict[str, Any],
        *,
        preview_token: str | None,
        sku: str,
        qty: int,
    ) -> dict[str, Any] | None:
        """在查单结果中按 preview_token + sku + qty 精确匹配本次交易，绝不认错前单！"""
        raw_orders = data.get("orders")
        if not raw_orders and data.get("order"):
            raw_orders = [data["order"]]
        if not raw_orders:
            return None

        for order in raw_orders:
            if order.get("sku") != sku or int(order.get("qty", -1)) != qty:
                continue
            if preview_token is not None:
                if order.get("preview_token") == preview_token:
                    return order
            else:
                if order.get("preview_token") is None:
                    return order
        return None

    def _reconcile_after_timeout(
        self,
        rec: LedgerRecord,
        *,
        sku: str,
        qty: int,
        preview_token: str | None,
        reason: str = "reconciled_from_f02_false_timeout",
    ) -> dict[str, Any]:
        logger.warning("submit timed out, reconciling via lookup: client_ref=%r", rec.client_ref)
        try:
            lookup = self._tools.lookup_order_by_ref(rec.client_ref)
        except Exception as exc:
            lookup = {"ok": False, "status_code": 504, "error": f"504 Lookup Exception: {exc}"}

        # 情况 C（F04 双重超时）：连查单也失败了 -> 绝对不猜，挂起转人工！
        if not lookup["ok"]:
            self._save_state(rec, "UNKNOWN_NEEDS_REVIEW")
            logger.error("submit and lookup both timed out, marking UNKNOWN_NEEDS_REVIEW")
            return {
                "ok": False,
                "status_code": 504,
                "tx_state": "UNKNOWN_NEEDS_REVIEW",
                "error": "UNKNOWN_NEEDS_REVIEW: 下单超时且查单对账也超时，已挂起转人工核对，严禁重试。",
            }

        data = lookup["data"]
        matched_order = self._find_matching_order(
            data,
            preview_token=preview_token,
            sku=sku,
            qty=qty,
        )

        # 情况 A（F02 假超时 / 崩溃前已成单）：精确匹配到本次交易已扣款成单！
        if matched_order is not None:
            reconciled = {
                "ok": True,
                "status_code": 200,
                "data": matched_order,
                "guard_note": reason,
            }
            self._save_state(rec, "SUCCEEDED", reconciled)
            logger.info("reconciled: order already exists (order_id=%s), returning original receipt", matched_order["order_id"])
            return reconciled

        # 情况 B（F03 真超时 / 崩溃前未扣款）：精确确认本次交易未成单 -> 刷新心跳并用原 client_ref 安全补发 1 次！
        logger.info("lookup found no order, resubmitting once with original client_ref")
        self._touch_in_flight(rec)
        try:
            retry_res = self._tools.submit_order(
                sku=sku,
                qty=qty,
                client_ref=rec.client_ref,
                preview_token=preview_token,
            )
        except Exception as exc:
            retry_res = {
                "ok": False,
                "status_code": 504,
                "uncertain": True,
                "error": f"504 Retry Exception: {exc}",
            }

        if retry_res["ok"]:
            self._save_state(rec, "SUCCEEDED", retry_res)
            return retry_res

        if retry_res.get("status_code") == 504 or retry_res.get("uncertain"):
            self._save_state(rec, "UNKNOWN_NEEDS_REVIEW")
            return {
                "ok": False,
                "status_code": 504,
                "tx_state": "UNKNOWN_NEEDS_REVIEW",
                "error": "UNKNOWN_NEEDS_REVIEW: 补发下单再次超时，已挂起转人工核对。",
            }

        self._save_state(rec, "FAILED_RETRYABLE")
        return retry_res
