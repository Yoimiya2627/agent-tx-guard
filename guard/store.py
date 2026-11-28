"""护栏持久化存储层（guard/store.py）—— 双后端（PostgreSQL 16 `guard.*` + SQLite WAL 降级兼容）。

设计要点（与 `init_roles_schemas.sql` 中的 `guard.*` 三张 M1 核心表 100% 对齐）：
1. 物理隔离：`PostgresGuardStore` 使用 `guard_app` 角色读写 `guard.*`（对 `supplier.*` 零权限）；
   `SqliteGuardStore` 单独落盘 `guard_ledger.db`（与 `mock_supplier.db` 物理分离）；
2. 原子防重 + `client_ref` 冲突捕获 + 僵死 `IN_FLIGHT` 查单自愈（`tx_ledger`）：
   - 原子抢占 `IN_FLIGHT`，遇到跨 `idempotency_key` 复用 `client_ref` 绝不抛 `IntegrityError`，
     而是显式返回 `claim_outcome="CLIENT_REF_REUSED"`；
   - 遇到超过 `in_flight_timeout_seconds` 的僵死 `IN_FLIGHT`（进程崩溃遗留），通过 `version` CAS
     安全接管并返回 `claim_outcome="RECOVERED_IN_FLIGHT"`，由上层先查单对账再决定；
3. 真 SQL 乐观锁 + 审批单号与订单号解耦（`approval_tickets`）：
   - `ticket_id`（审批单号）独立于 `supplier.orders.order_id`（订单号），`order_id` 仅在成单后可选回填；
   - `UPDATE ... SET status=?, version=version+1 WHERE ticket_id=? AND version=?` 彻底消灭并发双击。
"""

from __future__ import annotations

import json
import sqlite3
import threading
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any, Protocol, runtime_checkable


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


def _utc_now_iso() -> str:
    return _utc_now().isoformat()


def _parse_utc(ts: datetime | str) -> datetime:
    if isinstance(ts, datetime):
        return ts if ts.tzinfo else ts.replace(tzinfo=timezone.utc)
    dt = datetime.fromisoformat(ts.replace("Z", "+00:00"))
    return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)


@runtime_checkable
class GuardStore(Protocol):
    backend_name: str
    session_id: str

    def close(self) -> None: ...

    # tx_ledger
    def get_tx(self, idem_key: str) -> dict[str, Any] | None: ...
    def get_tx_by_client_ref(self, client_ref: str) -> dict[str, Any] | None: ...
    def list_txs(self, *, session_id: str | None = None, limit: int = 50) -> list[dict[str, Any]]: ...
    def try_claim_tx(
        self,
        idem_key: str,
        client_ref: str,
        *,
        in_flight_timeout_seconds: float = 60.0,
    ) -> tuple[bool, dict[str, Any]]: ...
    def touch_tx(self, idem_key: str) -> None: ...
    def update_tx(
        self,
        idem_key: str,
        *,
        state: str,
        response_snapshot: dict[str, Any] | None = None,
    ) -> None: ...
    def record_aborted_cas(
        self,
        idem_key: str,
        client_ref: str,
        response_snapshot: dict[str, Any],
    ) -> None: ...
    def record_unknown_needs_review(
        self,
        idem_key: str,
        client_ref: str,
        response_snapshot: dict[str, Any],
    ) -> None: ...

    # preview_grants
    def save_grant(self, grant: dict[str, Any]) -> None: ...
    def get_grant(self, preview_token: str) -> dict[str, Any] | None: ...
    def list_grants(self, *, session_id: str | None = None, limit: int = 50) -> list[dict[str, Any]]: ...
    def update_grant_status(self, preview_token: str, status: str) -> None: ...

    # approval_tickets
    def create_ticket(self, ticket: dict[str, Any]) -> None: ...
    def get_ticket(self, ticket_id: str) -> dict[str, Any] | None: ...
    def get_ticket_by_token(self, preview_token: str) -> dict[str, Any] | None: ...
    def list_tickets(
        self,
        *,
        session_id: str | None = None,
        run_id: str | None = None,
        status: str | None = None,
        limit: int = 50,
    ) -> list[dict[str, Any]]: ...
    def cas_update_ticket(
        self,
        ticket_id: str,
        *,
        new_status: str,
        expected_version: int,
        require_pending: bool = True,
        order_id: int | None = None,
    ) -> dict[str, Any] | None: ...

    # offload_blobs
    def save_offload_blob(self, blob: dict[str, Any]) -> None: ...
    def get_offload_blob(
        self,
        blob_id: str,
        *,
        session_id: str | None = None,
    ) -> dict[str, Any] | None: ...
    def list_offload_blobs(
        self,
        *,
        session_id: str | None = None,
        limit: int = 50,
    ) -> list[dict[str, Any]]: ...


class SqliteGuardStore:
    """基于 SQLite WAL 文件的持久化护栏账本（本地零 Docker 降级兼容，与 PG Schema 完全对齐）。"""

    backend_name = "sqlite"

    def __init__(
        self,
        db_path: str | Path = "guard_ledger.db",
        *,
        session_id: str = "default",
    ) -> None:
        self.session_id = session_id
        self._path = str(db_path) if str(db_path) == ":memory:" else str(Path(db_path).resolve())
        self._lock = threading.Lock()
        self._conn = sqlite3.connect(
            self._path,
            timeout=10.0,
            check_same_thread=False,
            isolation_level=None,
        )
        self._conn.row_factory = sqlite3.Row
        self._init_schema()

    def _init_schema(self) -> None:
        with self._lock:
            self._conn.execute("PRAGMA busy_timeout = 10000;")
            if self._path != ":memory:":
                self._conn.execute("PRAGMA journal_mode = WAL;")
            self._conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS preview_grants (
                    preview_token  TEXT PRIMARY KEY,
                    session_id     TEXT NOT NULL DEFAULT 'default',
                    sku            TEXT NOT NULL,
                    qty            INTEGER NOT NULL CHECK (qty > 0),
                    snapshot_price TEXT NOT NULL,
                    snapshot_stock INTEGER NOT NULL CHECK (snapshot_stock >= 0),
                    status         TEXT NOT NULL CHECK (status IN ('ISSUED', 'CONSUMED', 'INVALIDATED')),
                    expires_at     TEXT NOT NULL,
                    created_at     TEXT NOT NULL
                );

                CREATE INDEX IF NOT EXISTS idx_preview_grants_session
                    ON preview_grants (session_id);

                CREATE TABLE IF NOT EXISTS tx_ledger (
                    idempotency_key   TEXT PRIMARY KEY,
                    session_id        TEXT NOT NULL DEFAULT 'default',
                    client_ref        TEXT UNIQUE NOT NULL,
                    state             TEXT NOT NULL CHECK (
                        state IN ('IN_FLIGHT', 'SUCCEEDED', 'FAILED_RETRYABLE', 'UNKNOWN_NEEDS_REVIEW', 'ABORTED_CAS')
                    ),
                    version           INTEGER NOT NULL DEFAULT 1,
                    response_snapshot TEXT,
                    created_at        TEXT NOT NULL,
                    updated_at        TEXT NOT NULL
                );

                CREATE INDEX IF NOT EXISTS idx_tx_ledger_session
                    ON tx_ledger (session_id);

                CREATE TABLE IF NOT EXISTS approval_tickets (
                    ticket_id          TEXT PRIMARY KEY,
                    session_id         TEXT NOT NULL DEFAULT 'default',
                    run_id             TEXT NOT NULL DEFAULT 'demo',
                    idempotency_key    TEXT NOT NULL DEFAULT '',
                    preview_token      TEXT NOT NULL,
                    sku                TEXT NOT NULL,
                    qty                INTEGER NOT NULL CHECK (qty > 0),
                    approved_max_price TEXT NOT NULL,
                    snapshot_stock     INTEGER CHECK (snapshot_stock IS NULL OR snapshot_stock >= 0),
                    order_id           INTEGER,
                    status             TEXT NOT NULL CHECK (
                        status IN ('PENDING', 'APPROVED', 'REJECTED', 'ABORTED_CAS', 'COMPLETED')
                    ),
                    version            INTEGER NOT NULL DEFAULT 1,
                    created_at         TEXT NOT NULL,
                    updated_at         TEXT NOT NULL
                );

                CREATE INDEX IF NOT EXISTS idx_approval_tickets_session_status
                    ON approval_tickets (session_id, status);

                CREATE TABLE IF NOT EXISTS offload_blobs (
                    blob_id     TEXT PRIMARY KEY,
                    session_id  TEXT NOT NULL DEFAULT 'default',
                    tool_name   TEXT NOT NULL,
                    raw_payload TEXT NOT NULL,
                    token_count INTEGER NOT NULL CHECK (token_count >= 0),
                    created_at  TEXT NOT NULL
                );

                CREATE INDEX IF NOT EXISTS idx_offload_blobs_session
                    ON offload_blobs (session_id);
                """
            )

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    # =========================================================================
    # 1. tx_ledger（幂等状态机持久化）
    # =========================================================================

    def _row_to_tx(self, row: sqlite3.Row) -> dict[str, Any]:
        snap = json.loads(row["response_snapshot"]) if row["response_snapshot"] else None
        return {
            "idempotency_key": row["idempotency_key"],
            "session_id": row["session_id"],
            "client_ref": row["client_ref"],
            "state": row["state"],
            "version": row["version"],
            "response_snapshot": snap,
            "updated_at": _parse_utc(row["updated_at"]),
        }

    def get_tx(self, idem_key: str) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute(
                """
                SELECT idempotency_key, session_id, client_ref, state, version, response_snapshot, updated_at
                FROM tx_ledger
                WHERE idempotency_key = ?
                """,
                (idem_key,),
            ).fetchone()
        return self._row_to_tx(row) if row else None

    def get_tx_by_client_ref(self, client_ref: str) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute(
                """
                SELECT idempotency_key, session_id, client_ref, state, version, response_snapshot, updated_at
                FROM tx_ledger
                WHERE client_ref = ?
                """,
                (client_ref,),
            ).fetchone()
        return self._row_to_tx(row) if row else None

    def list_txs(self, *, session_id: str | None = None, limit: int = 50) -> list[dict[str, Any]]:
        safe_limit = max(1, min(int(limit), 500))
        with self._lock:
            if session_id is not None:
                rows = self._conn.execute(
                    """
                    SELECT idempotency_key, session_id, client_ref, state, version, response_snapshot, updated_at
                    FROM tx_ledger
                    WHERE session_id = ?
                    ORDER BY updated_at DESC, rowid DESC
                    LIMIT ?
                    """,
                    (session_id, safe_limit),
                ).fetchall()
            else:
                rows = self._conn.execute(
                    """
                    SELECT idempotency_key, session_id, client_ref, state, version, response_snapshot, updated_at
                    FROM tx_ledger
                    ORDER BY updated_at DESC, rowid DESC
                    LIMIT ?
                    """,
                    (safe_limit,),
                ).fetchall()
        return [self._row_to_tx(r) for r in rows]

    def try_claim_tx(
        self,
        idem_key: str,
        client_ref: str,
        *,
        in_flight_timeout_seconds: float = 60.0,
    ) -> tuple[bool, dict[str, Any]]:
        """原子事务抢占 IN_FLIGHT：处理重复 idem_key、client_ref 冲突与僵死 IN_FLIGHT 接管。"""
        now_dt = _utc_now()
        now = now_dt.isoformat()
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                row = self._conn.execute(
                    """
                    SELECT idempotency_key, session_id, client_ref, state, version, response_snapshot, updated_at
                    FROM tx_ledger
                    WHERE idempotency_key = ?
                    """,
                    (idem_key,),
                ).fetchone()

                if row is not None:
                    existing = self._row_to_tx(row)
                    if existing["state"] == "FAILED_RETRYABLE":
                        self._conn.execute(
                            """
                            UPDATE tx_ledger
                            SET state = 'IN_FLIGHT', version = version + 1, updated_at = ?
                            WHERE idempotency_key = ? AND version = ?
                            """,
                            (now, idem_key, existing["version"]),
                        )
                        self._conn.execute("COMMIT")
                        existing["state"] = "IN_FLIGHT"
                        existing["version"] += 1
                        existing["updated_at"] = now_dt
                        existing["claim_outcome"] = "CLAIMED"
                        return True, existing

                    if existing["state"] == "IN_FLIGHT":
                        elapsed = (now_dt - existing["updated_at"]).total_seconds()
                        if elapsed >= in_flight_timeout_seconds:
                            cur = self._conn.execute(
                                """
                                UPDATE tx_ledger
                                SET version = version + 1, updated_at = ?
                                WHERE idempotency_key = ? AND state = 'IN_FLIGHT' AND version = ?
                                """,
                                (now, idem_key, existing["version"]),
                            )
                            self._conn.execute("COMMIT")
                            if cur.rowcount == 1:
                                existing["version"] += 1
                                existing["updated_at"] = now_dt
                                existing["claim_outcome"] = "RECOVERED_IN_FLIGHT"
                                return True, existing
                            existing["claim_outcome"] = "EXISTING_IDEM_KEY"
                            return False, existing

                    self._conn.execute("COMMIT")
                    existing["claim_outcome"] = "EXISTING_IDEM_KEY"
                    return False, existing

                # 检查是否跨 idempotency_key 复用了已有 client_ref
                ref_row = self._conn.execute(
                    """
                    SELECT idempotency_key, session_id, client_ref, state, version, response_snapshot, updated_at
                    FROM tx_ledger
                    WHERE client_ref = ?
                    """,
                    (client_ref,),
                ).fetchone()
                if ref_row is not None:
                    existing_ref = self._row_to_tx(ref_row)
                    self._conn.execute("COMMIT")
                    existing_ref["claim_outcome"] = "CLIENT_REF_REUSED"
                    return False, existing_ref

                try:
                    self._conn.execute(
                        """
                        INSERT INTO tx_ledger
                            (idempotency_key, session_id, client_ref, state, version, response_snapshot, created_at, updated_at)
                        VALUES (?, ?, ?, 'IN_FLIGHT', 1, NULL, ?, ?)
                        """,
                        (idem_key, self.session_id, client_ref, now, now),
                    )
                    self._conn.execute("COMMIT")
                    return True, {
                        "idempotency_key": idem_key,
                        "session_id": self.session_id,
                        "client_ref": client_ref,
                        "state": "IN_FLIGHT",
                        "version": 1,
                        "response_snapshot": None,
                        "updated_at": now_dt,
                        "claim_outcome": "CLAIMED",
                    }
                except sqlite3.IntegrityError:
                    self._conn.execute("ROLLBACK")
                    # Defense-in-depth under extreme multi-connection races
                    by_key = self._conn.execute(
                        """
                        SELECT idempotency_key, session_id, client_ref, state, version, response_snapshot, updated_at
                        FROM tx_ledger WHERE idempotency_key = ?
                        """,
                        (idem_key,),
                    ).fetchone()
                    if by_key is not None:
                        existing = self._row_to_tx(by_key)
                        existing["claim_outcome"] = "EXISTING_IDEM_KEY"
                        return False, existing
                    by_ref = self._conn.execute(
                        """
                        SELECT idempotency_key, session_id, client_ref, state, version, response_snapshot, updated_at
                        FROM tx_ledger WHERE client_ref = ?
                        """,
                        (client_ref,),
                    ).fetchone()
                    if by_ref is not None:
                        existing_ref = self._row_to_tx(by_ref)
                        existing_ref["claim_outcome"] = "CLIENT_REF_REUSED"
                        return False, existing_ref
                    raise
            except Exception:
                if self._conn.in_transaction:
                    self._conn.execute("ROLLBACK")
                raise

    def touch_tx(self, idem_key: str) -> None:
        """刷新 IN_FLIGHT 心跳时间戳，防止长耗时查单/补发期间被其他节点误判僵死接管。"""
        now = _utc_now_iso()
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                self._conn.execute(
                    "UPDATE tx_ledger SET updated_at = ? WHERE idempotency_key = ? AND state = 'IN_FLIGHT'",
                    (now, idem_key),
                )
                self._conn.execute("COMMIT")
            except Exception:
                self._conn.execute("ROLLBACK")
                raise

    def update_tx(
        self,
        idem_key: str,
        *,
        state: str,
        response_snapshot: dict[str, Any] | None = None,
    ) -> None:
        now = _utc_now_iso()
        snap_json = json.dumps(response_snapshot, ensure_ascii=False) if response_snapshot is not None else None
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                self._conn.execute(
                    """
                    UPDATE tx_ledger
                    SET state = ?, version = version + 1, response_snapshot = ?, updated_at = ?
                    WHERE idempotency_key = ?
                    """,
                    (state, snap_json, now, idem_key),
                )
                self._conn.execute("COMMIT")
            except Exception:
                self._conn.execute("ROLLBACK")
                raise

    def record_aborted_cas(
        self,
        idem_key: str,
        client_ref: str,
        response_snapshot: dict[str, Any],
    ) -> None:
        """将 CAS 熔断事件落盘写入 `tx_ledger(state='ABORTED_CAS')`，绝不破坏已有终态或引发唯一键冲突。"""
        now = _utc_now_iso()
        snap_json = json.dumps(response_snapshot, ensure_ascii=False)
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                row = self._conn.execute(
                    "SELECT state FROM tx_ledger WHERE idempotency_key = ?",
                    (idem_key,),
                ).fetchone()
                if row is not None:
                    if row["state"] not in ("SUCCEEDED", "UNKNOWN_NEEDS_REVIEW"):
                        self._conn.execute(
                            """
                            UPDATE tx_ledger
                            SET state = 'ABORTED_CAS', version = version + 1,
                                response_snapshot = ?, updated_at = ?
                            WHERE idempotency_key = ?
                            """,
                            (snap_json, now, idem_key),
                        )
                    self._conn.execute("COMMIT")
                    return

                # 若 client_ref 已被另一笔交易占用，用带命名空间的审计 ref 避免撞 UNIQUE 约束
                ref_taken = self._conn.execute(
                    "SELECT 1 FROM tx_ledger WHERE client_ref = ?",
                    (client_ref,),
                ).fetchone()
                safe_ref = f"cas:{idem_key}" if ref_taken is not None else client_ref
                self._conn.execute(
                    """
                    INSERT INTO tx_ledger
                        (idempotency_key, session_id, client_ref, state, version, response_snapshot, created_at, updated_at)
                    VALUES (?, ?, ?, 'ABORTED_CAS', 1, ?, ?, ?)
                    """,
                    (idem_key, self.session_id, safe_ref, snap_json, now, now),
                )
                self._conn.execute("COMMIT")
            except Exception:
                self._conn.execute("ROLLBACK")
                raise

    def record_unknown_needs_review(
        self,
        idem_key: str,
        client_ref: str,
        response_snapshot: dict[str, Any],
    ) -> None:
        """兜底 Upsert `UNKNOWN_NEEDS_REVIEW` 到 `tx_ledger`（无论是否曾建行，均可靠落盘防后续重试）。"""
        now = _utc_now_iso()
        snap_json = json.dumps(response_snapshot, ensure_ascii=False)
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                row = self._conn.execute(
                    "SELECT state FROM tx_ledger WHERE idempotency_key = ?",
                    (idem_key,),
                ).fetchone()
                if row is not None:
                    if row["state"] != "SUCCEEDED":
                        self._conn.execute(
                            """
                            UPDATE tx_ledger
                            SET state = 'UNKNOWN_NEEDS_REVIEW', version = version + 1,
                                response_snapshot = ?, updated_at = ?
                            WHERE idempotency_key = ?
                            """,
                            (snap_json, now, idem_key),
                        )
                    self._conn.execute("COMMIT")
                    return

                ref_taken = self._conn.execute(
                    "SELECT 1 FROM tx_ledger WHERE client_ref = ?",
                    (client_ref,),
                ).fetchone()
                safe_ref = f"unk:{idem_key}" if ref_taken is not None else client_ref
                self._conn.execute(
                    """
                    INSERT INTO tx_ledger
                        (idempotency_key, session_id, client_ref, state, version, response_snapshot, created_at, updated_at)
                    VALUES (?, ?, ?, 'UNKNOWN_NEEDS_REVIEW', 1, ?, ?, ?)
                    """,
                    (idem_key, self.session_id, safe_ref, snap_json, now, now),
                )
                self._conn.execute("COMMIT")
            except Exception:
                self._conn.execute("ROLLBACK")
                raise

    # =========================================================================
    # 2. preview_grants（门禁白名单持久化）
    # =========================================================================

    def save_grant(self, grant: dict[str, Any]) -> None:
        now = _utc_now_iso()
        price = grant.get("snapshot_price", grant.get("quoted_price"))
        session_id = grant.get("session_id") or self.session_id
        expires_at = grant["expires_at"]
        expires_iso = expires_at.isoformat() if isinstance(expires_at, datetime) else str(expires_at)
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                self._conn.execute(
                    """
                    INSERT INTO preview_grants
                        (preview_token, session_id, sku, qty, snapshot_price, snapshot_stock, status, expires_at, created_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(preview_token) DO UPDATE SET status = excluded.status
                    """,
                    (
                        grant["preview_token"],
                        session_id,
                        grant["sku"],
                        grant["qty"],
                        str(price),
                        grant["snapshot_stock"],
                        grant["status"],
                        expires_iso,
                        now,
                    ),
                )
                self._conn.execute("COMMIT")
            except Exception:
                self._conn.execute("ROLLBACK")
                raise

    def get_grant(self, preview_token: str) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute(
                """
                SELECT preview_token, session_id, sku, qty, snapshot_price, snapshot_stock, status, expires_at
                FROM preview_grants
                WHERE preview_token = ?
                """,
                (preview_token,),
            ).fetchone()
        if row is None:
            return None
        return {
            "preview_token": row["preview_token"],
            "session_id": row["session_id"],
            "sku": row["sku"],
            "qty": row["qty"],
            "snapshot_price": Decimal(row["snapshot_price"]),
            "snapshot_stock": row["snapshot_stock"],
            "status": row["status"],
            "expires_at": _parse_utc(row["expires_at"]),
        }

    def update_grant_status(self, preview_token: str, status: str) -> None:
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                self._conn.execute(
                    "UPDATE preview_grants SET status = ? WHERE preview_token = ?",
                    (status, preview_token),
                )
                self._conn.execute("COMMIT")
            except Exception:
                self._conn.execute("ROLLBACK")
                raise

    def list_grants(self, *, session_id: str | None = None, limit: int = 50) -> list[dict[str, Any]]:
        safe_limit = max(1, min(int(limit), 500))
        with self._lock:
            if session_id is not None:
                rows = self._conn.execute(
                    """
                    SELECT preview_token, session_id, sku, qty, snapshot_price, snapshot_stock, status, expires_at
                    FROM preview_grants
                    WHERE session_id = ?
                    ORDER BY created_at DESC, rowid DESC
                    LIMIT ?
                    """,
                    (session_id, safe_limit),
                ).fetchall()
            else:
                rows = self._conn.execute(
                    """
                    SELECT preview_token, session_id, sku, qty, snapshot_price, snapshot_stock, status, expires_at
                    FROM preview_grants
                    ORDER BY created_at DESC, rowid DESC
                    LIMIT ?
                    """,
                    (safe_limit,),
                ).fetchall()
        return [
            {
                "preview_token": row["preview_token"],
                "session_id": row["session_id"],
                "sku": row["sku"],
                "qty": row["qty"],
                "snapshot_price": Decimal(row["snapshot_price"]),
                "snapshot_stock": row["snapshot_stock"],
                "status": row["status"],
                "expires_at": _parse_utc(row["expires_at"]),
            }
            for row in rows
        ]

    # =========================================================================
    # 3. approval_tickets（真 SQL 乐观锁持久化，ticket_id 与 order_id 物理/逻辑解耦）
    # =========================================================================

    def _row_to_ticket(self, row: sqlite3.Row) -> dict[str, Any]:
        return {
            "ticket_id": row["ticket_id"],
            "session_id": row["session_id"],
            "run_id": row["run_id"],
            "idempotency_key": row["idempotency_key"],
            "preview_token": row["preview_token"],
            "sku": row["sku"],
            "qty": row["qty"],
            "approved_max_price": Decimal(row["approved_max_price"]),
            "snapshot_stock": row["snapshot_stock"],
            "order_id": row["order_id"],
            "status": row["status"],
            "version": row["version"],
        }

    def create_ticket(self, ticket: dict[str, Any]) -> None:
        now = _utc_now_iso()
        session_id = ticket.get("session_id") or self.session_id
        run_id = ticket.get("run_id") or "demo"
        idem_key = ticket.get("idempotency_key") or f"prv:{ticket['preview_token']}"
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                self._conn.execute(
                    """
                    INSERT INTO approval_tickets
                        (ticket_id, session_id, run_id, idempotency_key, preview_token, sku, qty,
                         approved_max_price, snapshot_stock, order_id, status, version, created_at, updated_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        ticket["ticket_id"],
                        session_id,
                        run_id,
                        idem_key,
                        ticket["preview_token"],
                        ticket["sku"],
                        ticket["qty"],
                        str(ticket["approved_max_price"]),
                        ticket.get("snapshot_stock"),
                        ticket.get("order_id"),
                        ticket["status"],
                        ticket["version"],
                        now,
                        now,
                    ),
                )
                self._conn.execute("COMMIT")
            except Exception:
                self._conn.execute("ROLLBACK")
                raise

    def get_ticket(self, ticket_id: str) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute(
                """
                SELECT ticket_id, session_id, run_id, idempotency_key, preview_token, sku, qty,
                       approved_max_price, snapshot_stock, order_id, status, version
                FROM approval_tickets
                WHERE ticket_id = ?
                """,
                (ticket_id,),
            ).fetchone()
        return self._row_to_ticket(row) if row else None

    def get_ticket_by_token(self, preview_token: str) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute(
                """
                SELECT ticket_id, session_id, run_id, idempotency_key, preview_token, sku, qty,
                       approved_max_price, snapshot_stock, order_id, status, version
                FROM approval_tickets
                WHERE preview_token = ?
                ORDER BY created_at DESC LIMIT 1
                """,
                (preview_token,),
            ).fetchone()
        return self._row_to_ticket(row) if row else None

    def cas_update_ticket(
        self,
        ticket_id: str,
        *,
        new_status: str,
        expected_version: int,
        require_pending: bool = True,
        order_id: int | None = None,
    ) -> dict[str, Any] | None:
        """数据库级 CAS 乐观锁更新：返回更新后的工单；若版本冲突(rowcount==0)则返回 None！"""
        now = _utc_now_iso()
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                status_clause = "AND status = 'PENDING'" if require_pending else ""
                if order_id is not None:
                    cur = self._conn.execute(
                        f"""
                        UPDATE approval_tickets
                        SET status = ?, order_id = ?, version = version + 1, updated_at = ?
                        WHERE ticket_id = ? AND version = ? {status_clause}
                        """,
                        (new_status, order_id, now, ticket_id, expected_version),
                    )
                else:
                    cur = self._conn.execute(
                        f"""
                        UPDATE approval_tickets
                        SET status = ?, version = version + 1, updated_at = ?
                        WHERE ticket_id = ? AND version = ? {status_clause}
                        """,
                        (new_status, now, ticket_id, expected_version),
                    )
                if cur.rowcount != 1:
                    self._conn.execute("COMMIT")
                    return None
                row = self._conn.execute(
                    """
                    SELECT ticket_id, session_id, run_id, idempotency_key, preview_token, sku, qty,
                           approved_max_price, snapshot_stock, order_id, status, version
                    FROM approval_tickets
                    WHERE ticket_id = ?
                    """,
                    (ticket_id,),
                ).fetchone()
                self._conn.execute("COMMIT")
                return self._row_to_ticket(row) if row else None
            except Exception:
                self._conn.execute("ROLLBACK")
                raise

    def list_tickets(
        self,
        *,
        session_id: str | None = None,
        run_id: str | None = None,
        status: str | None = None,
        limit: int = 50,
    ) -> list[dict[str, Any]]:
        safe_limit = max(1, min(int(limit), 500))
        clauses: list[str] = []
        params: list[Any] = []
        if session_id is not None:
            clauses.append("session_id = ?")
            params.append(session_id)
        if run_id is not None:
            clauses.append("run_id = ?")
            params.append(run_id)
        if status is not None:
            clauses.append("status = ?")
            params.append(status)
        where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        params.append(safe_limit)
        with self._lock:
            rows = self._conn.execute(
                f"""
                SELECT ticket_id, session_id, run_id, idempotency_key, preview_token, sku, qty,
                       approved_max_price, snapshot_stock, order_id, status, version
                FROM approval_tickets
                {where_sql}
                ORDER BY updated_at DESC, rowid DESC
                LIMIT ?
                """,
                tuple(params),
            ).fetchall()
        return [self._row_to_ticket(r) for r in rows]

    # =========================================================================
    # 4. offload_blobs（M2 大返回体上下文卸载落盘，对齐 guard.offload_blobs）
    # =========================================================================

    def save_offload_blob(self, blob: dict[str, Any]) -> None:
        now = _utc_now_iso()
        session_id = blob.get("session_id") or self.session_id
        raw_payload = blob["raw_payload"]
        raw_json = (
            raw_payload
            if isinstance(raw_payload, str)
            else json.dumps(raw_payload, ensure_ascii=False, default=str)
        )
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                self._conn.execute(
                    """
                    INSERT INTO offload_blobs
                        (blob_id, session_id, tool_name, raw_payload, token_count, created_at)
                    VALUES (?, ?, ?, ?, ?, ?)
                    ON CONFLICT(blob_id) DO NOTHING
                    """,
                    (
                        blob["blob_id"],
                        session_id,
                        blob["tool_name"],
                        raw_json,
                        int(blob["token_count"]),
                        now,
                    ),
                )
                self._conn.execute("COMMIT")
            except Exception:
                self._conn.execute("ROLLBACK")
                raise

    def get_offload_blob(
        self,
        blob_id: str,
        *,
        session_id: str | None = None,
    ) -> dict[str, Any] | None:
        with self._lock:
            if session_id is not None:
                row = self._conn.execute(
                    """
                    SELECT blob_id, session_id, tool_name, raw_payload, token_count, created_at
                    FROM offload_blobs
                    WHERE blob_id = ? AND session_id = ?
                    """,
                    (blob_id, session_id),
                ).fetchone()
            else:
                row = self._conn.execute(
                    """
                    SELECT blob_id, session_id, tool_name, raw_payload, token_count, created_at
                    FROM offload_blobs
                    WHERE blob_id = ?
                    """,
                    (blob_id,),
                ).fetchone()
        if row is None:
            return None
        raw_text = row["raw_payload"]
        return {
            "blob_id": row["blob_id"],
            "session_id": row["session_id"],
            "tool_name": row["tool_name"],
            "raw_payload": json.loads(raw_text),
            "token_count": int(row["token_count"]),
            "payload_bytes": len(raw_text.encode("utf-8")),
            "created_at": _parse_utc(row["created_at"]),
        }

    def list_offload_blobs(
        self,
        *,
        session_id: str | None = None,
        limit: int = 50,
    ) -> list[dict[str, Any]]:
        safe_limit = max(1, min(int(limit), 500))
        with self._lock:
            if session_id is not None:
                rows = self._conn.execute(
                    """
                    SELECT blob_id, session_id, tool_name, token_count,
                           LENGTH(CAST(raw_payload AS BLOB)) AS payload_bytes, created_at
                    FROM offload_blobs
                    WHERE session_id = ?
                    ORDER BY created_at DESC, rowid DESC
                    LIMIT ?
                    """,
                    (session_id, safe_limit),
                ).fetchall()
            else:
                rows = self._conn.execute(
                    """
                    SELECT blob_id, session_id, tool_name, token_count,
                           LENGTH(CAST(raw_payload AS BLOB)) AS payload_bytes, created_at
                    FROM offload_blobs
                    ORDER BY created_at DESC, rowid DESC
                    LIMIT ?
                    """,
                    (safe_limit,),
                ).fetchall()
        return [
            {
                "blob_id": row["blob_id"],
                "session_id": row["session_id"],
                "tool_name": row["tool_name"],
                "token_count": int(row["token_count"]),
                "payload_bytes": int(row["payload_bytes"]),
                "created_at": _parse_utc(row["created_at"]),
            }
            for row in rows
        ]


class PostgresGuardStore:
    """PostgreSQL 16 主存储后端（以 `guard_app` 角色仅读写 `guard.*` Schema，物理隔离 `supplier.*`）。"""

    backend_name = "postgres"

    def __init__(
        self,
        dsn: str,
        *,
        session_id: str = "default",
        pool: Any | None = None,
    ) -> None:
        self._dsn = dsn
        self.session_id = session_id
        self._pool: Any = pool
        self._owns_pool = pool is None

    def open(self) -> None:
        if self._pool is not None:
            return
        from psycopg.rows import dict_row
        from psycopg_pool import ConnectionPool

        self._pool = ConnectionPool(
            conninfo=self._dsn,
            min_size=1,
            max_size=10,
            kwargs={"row_factory": dict_row},
            open=True,
        )

    def _ensure_pool(self) -> Any:
        if self._pool is None:
            self.open()
        return self._pool

    def close(self) -> None:
        if self._owns_pool and self._pool is not None:
            self._pool.close()
            self._pool = None

    @staticmethod
    def _row_to_tx(row: dict[str, Any]) -> dict[str, Any]:
        snap = row["response_snapshot"]
        if isinstance(snap, str):
            snap = json.loads(snap)
        return {
            "idempotency_key": row["idempotency_key"],
            "session_id": row["session_id"],
            "client_ref": row["client_ref"],
            "state": row["state"],
            "version": int(row["version"]),
            "response_snapshot": snap,
            "updated_at": _parse_utc(row["updated_at"]),
        }

    def get_tx(self, idem_key: str) -> dict[str, Any] | None:
        pool = self._ensure_pool()
        with pool.connection() as conn, conn.transaction():
            row = conn.execute(
                """
                SELECT idempotency_key, session_id, client_ref, state, version, response_snapshot, updated_at
                FROM guard.tx_ledger
                WHERE idempotency_key = %s
                """,
                (idem_key,),
            ).fetchone()
        return self._row_to_tx(row) if row else None

    def get_tx_by_client_ref(self, client_ref: str) -> dict[str, Any] | None:
        pool = self._ensure_pool()
        with pool.connection() as conn, conn.transaction():
            row = conn.execute(
                """
                SELECT idempotency_key, session_id, client_ref, state, version, response_snapshot, updated_at
                FROM guard.tx_ledger
                WHERE client_ref = %s
                """,
                (client_ref,),
            ).fetchone()
        return self._row_to_tx(row) if row else None

    def list_txs(self, *, session_id: str | None = None, limit: int = 50) -> list[dict[str, Any]]:
        pool = self._ensure_pool()
        safe_limit = max(1, min(int(limit), 500))
        with pool.connection() as conn, conn.transaction():
            if session_id is not None:
                rows = conn.execute(
                    """
                    SELECT idempotency_key, session_id, client_ref, state, version, response_snapshot, updated_at
                    FROM guard.tx_ledger
                    WHERE session_id = %s
                    ORDER BY updated_at DESC
                    LIMIT %s
                    """,
                    (session_id, safe_limit),
                ).fetchall()
            else:
                rows = conn.execute(
                    """
                    SELECT idempotency_key, session_id, client_ref, state, version, response_snapshot, updated_at
                    FROM guard.tx_ledger
                    ORDER BY updated_at DESC
                    LIMIT %s
                    """,
                    (safe_limit,),
                ).fetchall()
        return [self._row_to_tx(r) for r in rows]

    def try_claim_tx(
        self,
        idem_key: str,
        client_ref: str,
        *,
        in_flight_timeout_seconds: float = 60.0,
    ) -> tuple[bool, dict[str, Any]]:
        pool = self._ensure_pool()
        now_dt = _utc_now()
        with pool.connection() as conn, conn.transaction():
            row = conn.execute(
                """
                SELECT idempotency_key, session_id, client_ref, state, version, response_snapshot, updated_at
                FROM guard.tx_ledger
                WHERE idempotency_key = %s
                FOR UPDATE
                """,
                (idem_key,),
            ).fetchone()

            if row is not None:
                existing = self._row_to_tx(row)
                if existing["state"] == "FAILED_RETRYABLE":
                    updated = conn.execute(
                        """
                        UPDATE guard.tx_ledger
                        SET state = 'IN_FLIGHT', version = version + 1, updated_at = NOW()
                        WHERE idempotency_key = %s AND version = %s
                        RETURNING idempotency_key, session_id, client_ref, state, version, response_snapshot, updated_at
                        """,
                        (idem_key, existing["version"]),
                    ).fetchone()
                    out = self._row_to_tx(updated) if updated else existing
                    out["claim_outcome"] = "CLAIMED"
                    return True, out

                if existing["state"] == "IN_FLIGHT":
                    elapsed = (now_dt - existing["updated_at"]).total_seconds()
                    if elapsed >= in_flight_timeout_seconds:
                        updated = conn.execute(
                            """
                            UPDATE guard.tx_ledger
                            SET version = version + 1, updated_at = NOW()
                            WHERE idempotency_key = %s AND state = 'IN_FLIGHT' AND version = %s
                            RETURNING idempotency_key, session_id, client_ref, state, version, response_snapshot, updated_at
                            """,
                            (idem_key, existing["version"]),
                        ).fetchone()
                        if updated is not None:
                            out = self._row_to_tx(updated)
                            out["claim_outcome"] = "RECOVERED_IN_FLIGHT"
                            return True, out

                existing["claim_outcome"] = "EXISTING_IDEM_KEY"
                return False, existing

            ref_row = conn.execute(
                """
                SELECT idempotency_key, session_id, client_ref, state, version, response_snapshot, updated_at
                FROM guard.tx_ledger
                WHERE client_ref = %s
                FOR UPDATE
                """,
                (client_ref,),
            ).fetchone()
            if ref_row is not None:
                existing_ref = self._row_to_tx(ref_row)
                existing_ref["claim_outcome"] = "CLIENT_REF_REUSED"
                return False, existing_ref

            inserted = conn.execute(
                """
                INSERT INTO guard.tx_ledger
                    (idempotency_key, session_id, client_ref, state, version, response_snapshot, created_at, updated_at)
                VALUES (%s, %s, %s, 'IN_FLIGHT', 1, NULL, NOW(), NOW())
                ON CONFLICT DO NOTHING
                RETURNING idempotency_key, session_id, client_ref, state, version, response_snapshot, updated_at
                """,
                (idem_key, self.session_id, client_ref),
            ).fetchone()
            if inserted is not None:
                out = self._row_to_tx(inserted)
                out["claim_outcome"] = "CLAIMED"
                return True, out

            # Concurrent insert won either on idempotency_key or client_ref
            by_key = conn.execute(
                """
                SELECT idempotency_key, session_id, client_ref, state, version, response_snapshot, updated_at
                FROM guard.tx_ledger WHERE idempotency_key = %s
                """,
                (idem_key,),
            ).fetchone()
            if by_key is not None:
                out = self._row_to_tx(by_key)
                out["claim_outcome"] = "EXISTING_IDEM_KEY"
                return False, out
            by_ref = conn.execute(
                """
                SELECT idempotency_key, session_id, client_ref, state, version, response_snapshot, updated_at
                FROM guard.tx_ledger WHERE client_ref = %s
                """,
                (client_ref,),
            ).fetchone()
            if by_ref is not None:
                out = self._row_to_tx(by_ref)
                out["claim_outcome"] = "CLIENT_REF_REUSED"
                return False, out
            return False, {
                "idempotency_key": idem_key,
                "session_id": self.session_id,
                "client_ref": client_ref,
                "state": "IN_FLIGHT",
                "version": 1,
                "response_snapshot": None,
                "updated_at": now_dt,
                "claim_outcome": "EXISTING_IDEM_KEY",
            }

    def touch_tx(self, idem_key: str) -> None:
        """刷新 PG guard.tx_ledger 的 IN_FLIGHT 心跳时间戳。"""
        pool = self._ensure_pool()
        with pool.connection() as conn, conn.transaction():
            conn.execute(
                "UPDATE guard.tx_ledger SET updated_at = NOW() WHERE idempotency_key = %s AND state = 'IN_FLIGHT'",
                (idem_key,),
            )

    def update_tx(
        self,
        idem_key: str,
        *,
        state: str,
        response_snapshot: dict[str, Any] | None = None,
    ) -> None:
        pool = self._ensure_pool()
        snap_json = json.dumps(response_snapshot, ensure_ascii=False) if response_snapshot is not None else None
        with pool.connection() as conn, conn.transaction():
            conn.execute(
                """
                UPDATE guard.tx_ledger
                SET state = %s, version = version + 1, response_snapshot = %s::jsonb, updated_at = NOW()
                WHERE idempotency_key = %s
                """,
                (state, snap_json, idem_key),
            )

    def record_aborted_cas(
        self,
        idem_key: str,
        client_ref: str,
        response_snapshot: dict[str, Any],
    ) -> None:
        pool = self._ensure_pool()
        snap_json = json.dumps(response_snapshot, ensure_ascii=False)
        with pool.connection() as conn, conn.transaction():
            row = conn.execute(
                "SELECT state FROM guard.tx_ledger WHERE idempotency_key = %s FOR UPDATE",
                (idem_key,),
            ).fetchone()
            if row is not None:
                if row["state"] not in ("SUCCEEDED", "UNKNOWN_NEEDS_REVIEW"):
                    conn.execute(
                        """
                        UPDATE guard.tx_ledger
                        SET state = 'ABORTED_CAS', version = version + 1,
                            response_snapshot = %s::jsonb, updated_at = NOW()
                        WHERE idempotency_key = %s
                        """,
                        (snap_json, idem_key),
                    )
                return

            ref_taken = conn.execute(
                "SELECT 1 FROM guard.tx_ledger WHERE client_ref = %s",
                (client_ref,),
            ).fetchone()
            safe_ref = f"cas:{idem_key}" if ref_taken is not None else client_ref
            conn.execute(
                """
                INSERT INTO guard.tx_ledger
                    (idempotency_key, session_id, client_ref, state, version, response_snapshot, created_at, updated_at)
                VALUES (%s, %s, %s, 'ABORTED_CAS', 1, %s::jsonb, NOW(), NOW())
                ON CONFLICT (idempotency_key) DO NOTHING
                """,
                (idem_key, self.session_id, safe_ref, snap_json),
            )

    def record_unknown_needs_review(
        self,
        idem_key: str,
        client_ref: str,
        response_snapshot: dict[str, Any],
    ) -> None:
        pool = self._ensure_pool()
        snap_json = json.dumps(response_snapshot, ensure_ascii=False)
        with pool.connection() as conn, conn.transaction():
            row = conn.execute(
                "SELECT state FROM guard.tx_ledger WHERE idempotency_key = %s FOR UPDATE",
                (idem_key,),
            ).fetchone()
            if row is not None:
                if row["state"] != "SUCCEEDED":
                    conn.execute(
                        """
                        UPDATE guard.tx_ledger
                        SET state = 'UNKNOWN_NEEDS_REVIEW', version = version + 1,
                            response_snapshot = %s::jsonb, updated_at = NOW()
                        WHERE idempotency_key = %s
                        """,
                        (snap_json, idem_key),
                    )
                return

            ref_taken = conn.execute(
                "SELECT 1 FROM guard.tx_ledger WHERE client_ref = %s",
                (client_ref,),
            ).fetchone()
            safe_ref = f"unk:{idem_key}" if ref_taken is not None else client_ref
            conn.execute(
                """
                INSERT INTO guard.tx_ledger
                    (idempotency_key, session_id, client_ref, state, version, response_snapshot, created_at, updated_at)
                VALUES (%s, %s, %s, 'UNKNOWN_NEEDS_REVIEW', 1, %s::jsonb, NOW(), NOW())
                ON CONFLICT (idempotency_key) DO NOTHING
                """,
                (idem_key, self.session_id, safe_ref, snap_json),
            )

    def save_grant(self, grant: dict[str, Any]) -> None:
        pool = self._ensure_pool()
        price = grant.get("snapshot_price", grant.get("quoted_price"))
        session_id = grant.get("session_id") or self.session_id
        with pool.connection() as conn, conn.transaction():
            conn.execute(
                """
                INSERT INTO guard.preview_grants
                    (preview_token, session_id, sku, qty, snapshot_price, snapshot_stock, status, expires_at)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (preview_token) DO UPDATE SET status = EXCLUDED.status
                """,
                (
                    grant["preview_token"],
                    session_id,
                    grant["sku"],
                    grant["qty"],
                    Decimal(str(price)),
                    grant["snapshot_stock"],
                    grant["status"],
                    grant["expires_at"],
                ),
            )

    def get_grant(self, preview_token: str) -> dict[str, Any] | None:
        pool = self._ensure_pool()
        with pool.connection() as conn, conn.transaction():
            row = conn.execute(
                """
                SELECT preview_token, session_id, sku, qty, snapshot_price, snapshot_stock, status, expires_at
                FROM guard.preview_grants
                WHERE preview_token = %s
                """,
                (preview_token,),
            ).fetchone()
        if row is None:
            return None
        return {
            "preview_token": row["preview_token"],
            "session_id": row["session_id"],
            "sku": row["sku"],
            "qty": int(row["qty"]),
            "snapshot_price": Decimal(str(row["snapshot_price"])),
            "snapshot_stock": int(row["snapshot_stock"]),
            "status": row["status"],
            "expires_at": _parse_utc(row["expires_at"]),
        }

    def update_grant_status(self, preview_token: str, status: str) -> None:
        pool = self._ensure_pool()
        with pool.connection() as conn, conn.transaction():
            conn.execute(
                "UPDATE guard.preview_grants SET status = %s WHERE preview_token = %s",
                (status, preview_token),
            )

    def list_grants(self, *, session_id: str | None = None, limit: int = 50) -> list[dict[str, Any]]:
        pool = self._ensure_pool()
        safe_limit = max(1, min(int(limit), 500))
        with pool.connection() as conn, conn.transaction():
            if session_id is not None:
                rows = conn.execute(
                    """
                    SELECT preview_token, session_id, sku, qty, snapshot_price, snapshot_stock, status, expires_at
                    FROM guard.preview_grants
                    WHERE session_id = %s
                    ORDER BY created_at DESC
                    LIMIT %s
                    """,
                    (session_id, safe_limit),
                ).fetchall()
            else:
                rows = conn.execute(
                    """
                    SELECT preview_token, session_id, sku, qty, snapshot_price, snapshot_stock, status, expires_at
                    FROM guard.preview_grants
                    ORDER BY created_at DESC
                    LIMIT %s
                    """,
                    (safe_limit,),
                ).fetchall()
        return [
            {
                "preview_token": row["preview_token"],
                "session_id": row["session_id"],
                "sku": row["sku"],
                "qty": int(row["qty"]),
                "snapshot_price": Decimal(str(row["snapshot_price"])),
                "snapshot_stock": int(row["snapshot_stock"]),
                "status": row["status"],
                "expires_at": _parse_utc(row["expires_at"]),
            }
            for row in rows
        ]

    @staticmethod
    def _row_to_ticket(row: dict[str, Any]) -> dict[str, Any]:
        return {
            "ticket_id": row["ticket_id"],
            "session_id": row["session_id"],
            "run_id": row.get("run_id", "demo"),
            "idempotency_key": row["idempotency_key"],
            "preview_token": row["preview_token"],
            "sku": row["sku"],
            "qty": int(row["qty"]),
            "approved_max_price": Decimal(str(row["approved_max_price"])),
            "snapshot_stock": int(row["snapshot_stock"]) if row.get("snapshot_stock") is not None else None,
            "order_id": row.get("order_id"),
            "status": row["status"],
            "version": int(row["version"]),
        }

    def create_ticket(self, ticket: dict[str, Any]) -> None:
        pool = self._ensure_pool()
        session_id = ticket.get("session_id") or self.session_id
        run_id = ticket.get("run_id") or "demo"
        idem_key = ticket.get("idempotency_key") or f"prv:{ticket['preview_token']}"
        with pool.connection() as conn, conn.transaction():
            conn.execute(
                """
                INSERT INTO guard.approval_tickets
                    (ticket_id, session_id, run_id, idempotency_key, preview_token, sku, qty,
                     approved_max_price, snapshot_stock, order_id, status, version)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                """,
                (
                    ticket["ticket_id"],
                    session_id,
                    run_id,
                    idem_key,
                    ticket["preview_token"],
                    ticket["sku"],
                    ticket["qty"],
                    Decimal(str(ticket["approved_max_price"])),
                    ticket.get("snapshot_stock"),
                    ticket.get("order_id"),
                    ticket["status"],
                    ticket["version"],
                ),
            )

    def get_ticket(self, ticket_id: str) -> dict[str, Any] | None:
        pool = self._ensure_pool()
        with pool.connection() as conn, conn.transaction():
            row = conn.execute(
                """
                SELECT ticket_id, session_id, run_id, idempotency_key, preview_token, sku, qty,
                       approved_max_price, snapshot_stock, order_id, status, version
                FROM guard.approval_tickets
                WHERE ticket_id = %s
                """,
                (ticket_id,),
            ).fetchone()
        return self._row_to_ticket(row) if row else None

    def get_ticket_by_token(self, preview_token: str) -> dict[str, Any] | None:
        pool = self._ensure_pool()
        with pool.connection() as conn, conn.transaction():
            row = conn.execute(
                """
                SELECT ticket_id, session_id, run_id, idempotency_key, preview_token, sku, qty,
                       approved_max_price, snapshot_stock, order_id, status, version
                FROM guard.approval_tickets
                WHERE preview_token = %s
                ORDER BY created_at DESC LIMIT 1
                """,
                (preview_token,),
            ).fetchone()
        return self._row_to_ticket(row) if row else None

    def cas_update_ticket(
        self,
        ticket_id: str,
        *,
        new_status: str,
        expected_version: int,
        require_pending: bool = True,
        order_id: int | None = None,
    ) -> dict[str, Any] | None:
        pool = self._ensure_pool()
        status_clause = "AND status = 'PENDING'" if require_pending else ""
        with pool.connection() as conn, conn.transaction():
            if order_id is not None:
                row = conn.execute(
                    f"""
                    UPDATE guard.approval_tickets
                    SET status = %s, order_id = %s, version = version + 1, updated_at = NOW()
                    WHERE ticket_id = %s AND version = %s {status_clause}
                    RETURNING ticket_id, session_id, run_id, idempotency_key, preview_token, sku, qty,
                              approved_max_price, snapshot_stock, order_id, status, version
                    """,
                    (new_status, order_id, ticket_id, expected_version),
                ).fetchone()
            else:
                row = conn.execute(
                    f"""
                    UPDATE guard.approval_tickets
                    SET status = %s, version = version + 1, updated_at = NOW()
                    WHERE ticket_id = %s AND version = %s {status_clause}
                    RETURNING ticket_id, session_id, run_id, idempotency_key, preview_token, sku, qty,
                              approved_max_price, snapshot_stock, order_id, status, version
                    """,
                    (new_status, ticket_id, expected_version),
                ).fetchone()
        return self._row_to_ticket(row) if row else None

    def list_tickets(
        self,
        *,
        session_id: str | None = None,
        run_id: str | None = None,
        status: str | None = None,
        limit: int = 50,
    ) -> list[dict[str, Any]]:
        pool = self._ensure_pool()
        safe_limit = max(1, min(int(limit), 500))
        clauses: list[str] = []
        params: list[Any] = []
        if session_id is not None:
            clauses.append("session_id = %s")
            params.append(session_id)
        if run_id is not None:
            clauses.append("run_id = %s")
            params.append(run_id)
        if status is not None:
            clauses.append("status = %s")
            params.append(status)
        where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        params.append(safe_limit)
        with pool.connection() as conn, conn.transaction():
            rows = conn.execute(
                f"""
                SELECT ticket_id, session_id, run_id, idempotency_key, preview_token, sku, qty,
                       approved_max_price, snapshot_stock, order_id, status, version
                FROM guard.approval_tickets
                {where_sql}
                ORDER BY updated_at DESC
                LIMIT %s
                """,
                tuple(params),
            ).fetchall()
        return [self._row_to_ticket(r) for r in rows]

    def save_offload_blob(self, blob: dict[str, Any]) -> None:
        pool = self._ensure_pool()
        session_id = blob.get("session_id") or self.session_id
        raw_payload = blob["raw_payload"]
        raw_json = (
            raw_payload
            if isinstance(raw_payload, str)
            else json.dumps(raw_payload, ensure_ascii=False, default=str)
        )
        with pool.connection() as conn, conn.transaction():
            conn.execute(
                """
                INSERT INTO guard.offload_blobs
                    (blob_id, session_id, tool_name, raw_payload, token_count)
                VALUES (%s, %s, %s, %s::jsonb, %s)
                ON CONFLICT (blob_id) DO NOTHING
                """,
                (
                    blob["blob_id"],
                    session_id,
                    blob["tool_name"],
                    raw_json,
                    int(blob["token_count"]),
                ),
            )

    def get_offload_blob(
        self,
        blob_id: str,
        *,
        session_id: str | None = None,
    ) -> dict[str, Any] | None:
        pool = self._ensure_pool()
        with pool.connection() as conn, conn.transaction():
            if session_id is not None:
                row = conn.execute(
                    """
                    SELECT blob_id, session_id, tool_name, raw_payload, token_count, created_at
                    FROM guard.offload_blobs
                    WHERE blob_id = %s AND session_id = %s
                    """,
                    (blob_id, session_id),
                ).fetchone()
            else:
                row = conn.execute(
                    """
                    SELECT blob_id, session_id, tool_name, raw_payload, token_count, created_at
                    FROM guard.offload_blobs
                    WHERE blob_id = %s
                    """,
                    (blob_id,),
                ).fetchone()
        if row is None:
            return None
        payload = row["raw_payload"]
        if isinstance(payload, str):
            raw_text = payload
            payload = json.loads(payload)
        else:
            raw_text = json.dumps(payload, ensure_ascii=False, default=str)
        return {
            "blob_id": row["blob_id"],
            "session_id": row["session_id"],
            "tool_name": row["tool_name"],
            "raw_payload": payload,
            "token_count": int(row["token_count"]),
            "payload_bytes": len(raw_text.encode("utf-8")),
            "created_at": _parse_utc(row["created_at"]),
        }

    def list_offload_blobs(
        self,
        *,
        session_id: str | None = None,
        limit: int = 50,
    ) -> list[dict[str, Any]]:
        pool = self._ensure_pool()
        safe_limit = max(1, min(int(limit), 500))
        with pool.connection() as conn, conn.transaction():
            if session_id is not None:
                rows = conn.execute(
                    """
                    SELECT blob_id, session_id, tool_name, token_count,
                           octet_length(raw_payload::text) AS payload_bytes, created_at
                    FROM guard.offload_blobs
                    WHERE session_id = %s
                    ORDER BY created_at DESC
                    LIMIT %s
                    """,
                    (session_id, safe_limit),
                ).fetchall()
            else:
                rows = conn.execute(
                    """
                    SELECT blob_id, session_id, tool_name, token_count,
                           octet_length(raw_payload::text) AS payload_bytes, created_at
                    FROM guard.offload_blobs
                    ORDER BY created_at DESC
                    LIMIT %s
                    """,
                    (safe_limit,),
                ).fetchall()
        return [
            {
                "blob_id": row["blob_id"],
                "session_id": row["session_id"],
                "tool_name": row["tool_name"],
                "token_count": int(row["token_count"]),
                "payload_bytes": int(row["payload_bytes"]),
                "created_at": _parse_utc(row["created_at"]),
            }
            for row in rows
        ]


def build_guard_store(database_url: str, *, session_id: str = "default") -> GuardStore:
    """Build PostgresGuardStore for postgresql:// DSNs or SqliteGuardStore for sqlite:///."""
    if database_url.startswith("sqlite:///"):
        raw_path = database_url.removeprefix("sqlite:///")
        return SqliteGuardStore(raw_path, session_id=session_id)
    store = PostgresGuardStore(database_url, session_id=session_id)
    store.open()
    return store
