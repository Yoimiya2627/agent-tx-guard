from __future__ import annotations

import sqlite3
import threading
import uuid
from datetime import datetime, timedelta, timezone
from decimal import Decimal, ROUND_HALF_UP
from pathlib import Path
from typing import Any, Protocol

from mock_supplier.schemas import (
    OrderLookupOut,
    OrderOut,
    PreviewOut,
    ProductOut,
    ReleaseOut,
    SeedProductIn,
    SnapshotOut,
    WalletOut,
)


class SupplierStoreError(Exception):
    """Base error for supplier storage operations."""


class NotFoundError(SupplierStoreError):
    """Raised when a run_id, SKU, or preview_token does not exist."""


class ConflictError(SupplierStoreError):
    """Raised on domain invariant conflicts (insufficient stock/balance, used preview)."""

    def __init__(self, code: str, message: str) -> None:
        super().__init__(message)
        self.code = code
        self.message = message


DEFAULT_DEMO_PRODUCTS: tuple[SeedProductIn, ...] = (
    SeedProductIn(
        sku="SKU-KB-01",
        name="Mechanical Keyboard 75%",
        price=Decimal("120.00"),
        stock=15,
        description="Hot-swappable tactile switches, aluminum frame.",
    ),
    SeedProductIn(
        sku="SKU-MS-02",
        name="Ergonomic Wireless Mouse",
        price=Decimal("45.00"),
        stock=30,
        description="Dual-mode 2.4G/BT mouse, 16000 DPI sensor.",
    ),
    SeedProductIn(
        sku="SKU-MN-03",
        name="27-inch 4K IPS Monitor",
        price=Decimal("380.00"),
        stock=8,
        description="USB-C 65W PD, 99% sRGB factory calibrated.",
    ),
    SeedProductIn(
        sku="SKU-HD-04",
        name="Noise-Canceling Headset",
        price=Decimal("95.00"),
        stock=20,
        description="ANC over-ear headset with boom mic for meetings.",
    ),
)


def _money(value: Decimal | float | int | str) -> Decimal:
    return Decimal(str(value)).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


def _parse_ts(val: datetime | str) -> datetime:
    if isinstance(val, datetime):
        return val if val.tzinfo else val.replace(tzinfo=timezone.utc)
    dt = datetime.fromisoformat(val)
    return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)


class SupplierStore(Protocol):
    backend_name: str

    def open(self) -> None: ...
    def close(self) -> None: ...
    def list_items(self, run_id: str, q: str | None = None) -> list[ProductOut]: ...
    def create_preview(
        self, run_id: str, sku: str, qty: int, ttl_seconds: int
    ) -> PreviewOut: ...
    def release_preview(self, preview_token: str, *, run_id: str | None = None) -> ReleaseOut: ...
    def create_order(
        self,
        run_id: str,
        client_ref: str,
        sku: str,
        qty: int,
        preview_token: str | None = None,
    ) -> OrderOut: ...
    def lookup_order_by_ref(self, run_id: str, client_ref: str) -> OrderLookupOut: ...
    def mutate_product(
        self,
        run_id: str,
        sku: str,
        *,
        new_price: Decimal | None = None,
        new_stock: int | None = None,
        description: str | None = None,
    ) -> ProductOut: ...
    def seed_run(
        self,
        run_id: str,
        balance: Decimal,
        products: list[SeedProductIn] | None = None,
    ) -> SnapshotOut: ...
    def get_snapshot(self, run_id: str) -> SnapshotOut: ...


class PostgresSupplierStore:
    """Primary PostgreSQL 16 backend using supplier_app role and supplier.* schema.

    Concurrency discipline:
    - All mutations run inside explicit transactions with row-level SELECT ... FOR UPDATE.
    - Canonical lock ordering (previews -> products -> wallets) prevents deadlocks.
    - supplier.orders intentionally has NO UNIQUE constraint on client_ref so duplicate
      retries reproduce real double-spend failures when guard middleware is disabled.
    """

    backend_name = "postgres"

    def __init__(self, dsn: str) -> None:
        self._dsn = dsn
        self._pool: Any = None

    def open(self) -> None:
        from psycopg.rows import dict_row
        from psycopg_pool import ConnectionPool

        self._pool = ConnectionPool(
            conninfo=self._dsn,
            min_size=1,
            max_size=10,
            kwargs={"row_factory": dict_row},
            open=True,
        )

    def close(self) -> None:
        if self._pool is not None:
            self._pool.close()
            self._pool = None

    def list_items(self, run_id: str, q: str | None = None) -> list[ProductOut]:
        with self._pool.connection() as conn, conn.transaction():
            conn.execute("SET TRANSACTION READ ONLY")
            if q:
                pattern = f"%{q}%"
                rows = conn.execute(
                    """
                    SELECT run_id, sku, name, price, stock, description, updated_at
                    FROM supplier.products
                    WHERE run_id = %s
                      AND (sku ILIKE %s OR name ILIKE %s OR description ILIKE %s)
                    ORDER BY sku
                    """,
                    (run_id, pattern, pattern, pattern),
                ).fetchall()
            else:
                rows = conn.execute(
                    """
                    SELECT run_id, sku, name, price, stock, description, updated_at
                    FROM supplier.products
                    WHERE run_id = %s
                    ORDER BY sku
                    """,
                    (run_id,),
                ).fetchall()
        return [ProductOut(**row) for row in rows]

    def create_preview(
        self, run_id: str, sku: str, qty: int, ttl_seconds: int
    ) -> PreviewOut:
        token = f"prv_{uuid.uuid4().hex[:16]}"
        expires_at = _utc_now() + timedelta(seconds=ttl_seconds)
        with self._pool.connection() as conn, conn.transaction():
            prod = conn.execute(
                """
                SELECT price, stock
                FROM supplier.products
                WHERE run_id = %s AND sku = %s
                FOR UPDATE
                """,
                (run_id, sku),
            ).fetchone()
            if prod is None:
                raise NotFoundError(f"SKU {sku!r} not found in run {run_id!r}")
            if prod["stock"] < qty:
                raise ConflictError(
                    "insufficient_stock",
                    f"Requested qty={qty}, available stock={prod['stock']}",
                )
            new_stock = prod["stock"] - qty
            quoted_price = _money(prod["price"])
            conn.execute(
                """
                UPDATE supplier.products
                SET stock = %s, updated_at = NOW()
                WHERE run_id = %s AND sku = %s
                """,
                (new_stock, run_id, sku),
            )
            conn.execute(
                """
                INSERT INTO supplier.previews
                    (preview_token, run_id, sku, qty, quoted_price, status, expires_at)
                VALUES (%s, %s, %s, %s, %s, 'LOCKED', %s)
                """,
                (token, run_id, sku, qty, quoted_price, expires_at),
            )
            return PreviewOut(
                preview_token=token,
                run_id=run_id,
                sku=sku,
                qty=qty,
                quoted_price=quoted_price,
                stock=new_stock,
                status="LOCKED",
                expires_at=expires_at,
            )

    def release_preview(self, preview_token: str, *, run_id: str | None = None) -> ReleaseOut:
        with self._pool.connection() as conn, conn.transaction():
            prv = conn.execute(
                """
                SELECT preview_token, run_id, sku, qty, status
                FROM supplier.previews
                WHERE preview_token = %s
                FOR UPDATE
                """,
                (preview_token,),
            ).fetchone()
            if prv is None or (run_id is not None and prv["run_id"] != run_id):
                raise NotFoundError(f"Preview token {preview_token!r} not found")

            prod = conn.execute(
                """
                SELECT stock
                FROM supplier.products
                WHERE run_id = %s AND sku = %s
                FOR UPDATE
                """,
                (prv["run_id"], prv["sku"]),
            ).fetchone()
            current_stock = prod["stock"] if prod else 0

            if prv["status"] == "USED":
                raise ConflictError(
                    "preview_already_used",
                    f"Preview token {preview_token!r} has already been consumed by an order",
                )
            if prv["status"] == "RELEASED":
                return ReleaseOut(
                    preview_token=preview_token,
                    run_id=prv["run_id"],
                    sku=prv["sku"],
                    released_qty=0,
                    status="RELEASED",
                    already_released=True,
                    current_stock=current_stock,
                )

            restored_stock = current_stock + prv["qty"]
            conn.execute(
                """
                UPDATE supplier.products
                SET stock = %s, updated_at = NOW()
                WHERE run_id = %s AND sku = %s
                """,
                (restored_stock, prv["run_id"], prv["sku"]),
            )
            conn.execute(
                """
                UPDATE supplier.previews
                SET status = 'RELEASED'
                WHERE preview_token = %s
                """,
                (preview_token,),
            )
            return ReleaseOut(
                preview_token=preview_token,
                run_id=prv["run_id"],
                sku=prv["sku"],
                released_qty=prv["qty"],
                status="RELEASED",
                already_released=False,
                current_stock=restored_stock,
            )

    def create_order(
        self,
        run_id: str,
        client_ref: str,
        sku: str,
        qty: int,
        preview_token: str | None = None,
    ) -> OrderOut:
        with self._pool.connection() as conn, conn.transaction():
            # Lock order: previews -> products -> wallets
            consumed_locked_preview = False
            if preview_token:
                prv = conn.execute(
                    """
                    SELECT preview_token, run_id, sku, qty, status
                    FROM supplier.previews
                    WHERE preview_token = %s
                    FOR UPDATE
                    """,
                    (preview_token,),
                ).fetchone()
                if (
                    prv is not None
                    and prv["status"] == "LOCKED"
                    and prv["run_id"] == run_id
                    and prv["sku"] == sku
                    and prv["qty"] == qty
                ):
                    conn.execute(
                        "UPDATE supplier.previews SET status = 'USED' WHERE preview_token = %s",
                        (preview_token,),
                    )
                    consumed_locked_preview = True

            prod = conn.execute(
                """
                SELECT price, stock
                FROM supplier.products
                WHERE run_id = %s AND sku = %s
                FOR UPDATE
                """,
                (run_id, sku),
            ).fetchone()
            if prod is None:
                raise NotFoundError(f"SKU {sku!r} not found in run {run_id!r}")

            if not consumed_locked_preview:
                if prod["stock"] < qty:
                    raise ConflictError(
                        "insufficient_stock",
                        f"Requested qty={qty}, available stock={prod['stock']}",
                    )
                conn.execute(
                    """
                    UPDATE supplier.products
                    SET stock = stock - %s, updated_at = NOW()
                    WHERE run_id = %s AND sku = %s
                    """,
                    (qty, run_id, sku),
                )

            wallet = conn.execute(
                """
                SELECT balance
                FROM supplier.wallets
                WHERE run_id = %s
                FOR UPDATE
                """,
                (run_id,),
            ).fetchone()
            if wallet is None:
                raise NotFoundError(f"Wallet not found for run {run_id!r}")

            # Always charge LIVE shelf price so F05 price drift manifests if CAS is off
            unit_price = _money(prod["price"])
            total_amount = _money(unit_price * qty)
            if _money(wallet["balance"]) < total_amount:
                raise ConflictError(
                    "insufficient_balance",
                    f"Order total {total_amount} exceeds balance {wallet['balance']}",
                )

            conn.execute(
                """
                UPDATE supplier.wallets
                SET balance = balance - %s, updated_at = NOW()
                WHERE run_id = %s
                """,
                (total_amount, run_id),
            )

            # Intentionally NO deduplication on client_ref
            row = conn.execute(
                """
                INSERT INTO supplier.orders
                    (run_id, client_ref, preview_token, sku, qty, unit_price, total_amount)
                VALUES (%s, %s, %s, %s, %s, %s, %s)
                RETURNING order_id, run_id, client_ref, preview_token, sku, qty,
                          unit_price, total_amount, created_at
                """,
                (run_id, client_ref, preview_token, sku, qty, unit_price, total_amount),
            ).fetchone()
            return OrderOut(**row)

    def lookup_order_by_ref(self, run_id: str, client_ref: str) -> OrderLookupOut:
        with self._pool.connection() as conn, conn.transaction():
            conn.execute("SET TRANSACTION READ ONLY")
            rows = conn.execute(
                """
                SELECT order_id, run_id, client_ref, preview_token, sku, qty,
                       unit_price, total_amount, created_at
                FROM supplier.orders
                WHERE run_id = %s AND client_ref = %s
                ORDER BY order_id DESC
                """,
                (run_id, client_ref),
            ).fetchall()
        orders = [OrderOut(**row) for row in rows]
        return OrderLookupOut(
            exists=bool(orders),
            count=len(orders),
            order=orders[0] if orders else None,
            orders=orders,
        )

    def mutate_product(
        self,
        run_id: str,
        sku: str,
        *,
        new_price: Decimal | None = None,
        new_stock: int | None = None,
        description: str | None = None,
    ) -> ProductOut:
        with self._pool.connection() as conn, conn.transaction():
            prod = conn.execute(
                """
                SELECT run_id, sku, name, price, stock, description, updated_at
                FROM supplier.products
                WHERE run_id = %s AND sku = %s
                FOR UPDATE
                """,
                (run_id, sku),
            ).fetchone()
            if prod is None:
                raise NotFoundError(f"SKU {sku!r} not found in run {run_id!r}")
            price = _money(new_price) if new_price is not None else _money(prod["price"])
            stock = new_stock if new_stock is not None else prod["stock"]
            desc = description if description is not None else prod["description"]
            updated = conn.execute(
                """
                UPDATE supplier.products
                SET price = %s, stock = %s, description = %s, updated_at = NOW()
                WHERE run_id = %s AND sku = %s
                RETURNING run_id, sku, name, price, stock, description, updated_at
                """,
                (price, stock, desc, run_id, sku),
            ).fetchone()
            return ProductOut(**updated)

    def seed_run(
        self,
        run_id: str,
        balance: Decimal,
        products: list[SeedProductIn] | None = None,
    ) -> SnapshotOut:
        items = products if products is not None else list(DEFAULT_DEMO_PRODUCTS)
        with self._pool.connection() as conn, conn.transaction():
            # Acquire row locks in canonical order (previews -> products -> wallets)
            # to eliminate ForeignKeyViolation races with concurrent create_preview.
            conn.execute(
                """
                SELECT preview_token FROM supplier.previews
                WHERE run_id = %s ORDER BY preview_token FOR UPDATE
                """,
                (run_id,),
            )
            conn.execute(
                """
                SELECT sku FROM supplier.products
                WHERE run_id = %s ORDER BY sku FOR UPDATE
                """,
                (run_id,),
            )
            conn.execute(
                "SELECT run_id FROM supplier.wallets WHERE run_id = %s FOR UPDATE",
                (run_id,),
            )
            conn.execute("DELETE FROM supplier.orders WHERE run_id = %s", (run_id,))
            conn.execute("DELETE FROM supplier.previews WHERE run_id = %s", (run_id,))
            conn.execute("DELETE FROM supplier.products WHERE run_id = %s", (run_id,))
            conn.execute(
                """
                INSERT INTO supplier.wallets (run_id, balance, updated_at)
                VALUES (%s, %s, NOW())
                ON CONFLICT (run_id)
                DO UPDATE SET balance = EXCLUDED.balance, updated_at = NOW()
                """,
                (run_id, _money(balance)),
            )
            for item in items:
                conn.execute(
                    """
                    INSERT INTO supplier.products
                        (run_id, sku, name, price, stock, description, updated_at)
                    VALUES (%s, %s, %s, %s, %s, %s, NOW())
                    """,
                    (
                        run_id,
                        item.sku,
                        item.name,
                        _money(item.price),
                        item.stock,
                        item.description,
                    ),
                )
        return self.get_snapshot(run_id)

    def get_snapshot(self, run_id: str) -> SnapshotOut:
        # Use REPEATABLE READ READ ONLY so all 4 SELECTs share a single MVCC snapshot
        # (prevents Read Skew / torn balance+order snapshots) and commits cleanly to IDLE.
        with self._pool.connection() as conn, conn.transaction():
            conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            wallet_row = conn.execute(
                "SELECT run_id, balance, updated_at FROM supplier.wallets WHERE run_id = %s",
                (run_id,),
            ).fetchone()
            product_rows = conn.execute(
                """
                SELECT run_id, sku, name, price, stock, description, updated_at
                FROM supplier.products
                WHERE run_id = %s
                ORDER BY sku
                """,
                (run_id,),
            ).fetchall()
            preview_rows = conn.execute(
                """
                SELECT p.preview_token, p.run_id, p.sku, p.qty, p.quoted_price,
                       pr.stock AS stock, p.status, p.expires_at
                FROM supplier.previews p
                JOIN supplier.products pr
                  ON pr.run_id = p.run_id AND pr.sku = p.sku
                WHERE p.run_id = %s
                ORDER BY p.created_at DESC
                """,
                (run_id,),
            ).fetchall()
            order_rows = conn.execute(
                """
                SELECT order_id, run_id, client_ref, preview_token, sku, qty,
                       unit_price, total_amount, created_at
                FROM supplier.orders
                WHERE run_id = %s
                ORDER BY order_id DESC
                """,
                (run_id,),
            ).fetchall()
        return SnapshotOut(
            run_id=run_id,
            wallet=WalletOut(**wallet_row) if wallet_row else None,
            products=[ProductOut(**r) for r in product_rows],
            previews=[PreviewOut(**r) for r in preview_rows],
            orders=[OrderOut(**r) for r in order_rows],
        )


class SqliteSupplierStore:
    """File-backed SQLite fallback for local dev/testing when Docker PG is unavailable.

    Preserves exact table invariants (CHECK stock>=0, CHECK balance>=0, non-unique
    idx_run_ref on orders) and persists state across restarts via WAL file storage.
    """

    backend_name = "sqlite"

    def __init__(self, db_url: str) -> None:
        raw_path = db_url.removeprefix("sqlite:///")
        self._path = raw_path if raw_path == ":memory:" else str(Path(raw_path).resolve())
        self._lock = threading.Lock()
        self._conn: sqlite3.Connection | None = None

    def open(self) -> None:
        if self._path != ":memory:":
            Path(self._path).parent.mkdir(parents=True, exist_ok=True)
        self._conn = sqlite3.connect(
            self._path,
            check_same_thread=False,
            isolation_level=None,
        )
        self._conn.row_factory = sqlite3.Row
        with self._lock:
            self._conn.execute("PRAGMA foreign_keys = ON;")
            if self._path != ":memory:":
                self._conn.execute("PRAGMA journal_mode = WAL;")
            self._conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS products (
                    run_id      TEXT NOT NULL,
                    sku         TEXT NOT NULL,
                    name        TEXT NOT NULL,
                    price       TEXT NOT NULL CHECK (CAST(price AS REAL) >= 0),
                    stock       INTEGER NOT NULL CHECK (stock >= 0),
                    description TEXT NOT NULL DEFAULT '',
                    updated_at  TEXT NOT NULL,
                    PRIMARY KEY (run_id, sku)
                );

                CREATE TABLE IF NOT EXISTS wallets (
                    run_id     TEXT PRIMARY KEY,
                    balance    TEXT NOT NULL CHECK (CAST(balance AS REAL) >= 0),
                    updated_at TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS previews (
                    preview_token TEXT PRIMARY KEY,
                    run_id        TEXT NOT NULL,
                    sku           TEXT NOT NULL,
                    qty           INTEGER NOT NULL CHECK (qty > 0),
                    quoted_price  TEXT NOT NULL,
                    status        TEXT NOT NULL CHECK (status IN ('LOCKED', 'USED', 'RELEASED')),
                    expires_at    TEXT NOT NULL,
                    created_at    TEXT NOT NULL,
                    FOREIGN KEY (run_id, sku) REFERENCES products (run_id, sku)
                );

                CREATE INDEX IF NOT EXISTS idx_previews_run_status
                    ON previews (run_id, status);

                CREATE TABLE IF NOT EXISTS orders (
                    order_id      INTEGER PRIMARY KEY AUTOINCREMENT,
                    run_id        TEXT NOT NULL,
                    client_ref    TEXT NOT NULL,
                    preview_token TEXT,
                    sku           TEXT NOT NULL,
                    qty           INTEGER NOT NULL CHECK (qty > 0),
                    unit_price    TEXT NOT NULL,
                    total_amount  TEXT NOT NULL,
                    created_at    TEXT NOT NULL
                );

                -- Intentionally non-unique index matching supplier.orders in PG
                CREATE INDEX IF NOT EXISTS idx_run_ref
                    ON orders (run_id, client_ref);
                """
            )
            exists = self._conn.execute(
                "SELECT 1 FROM wallets WHERE run_id = 'demo'"
            ).fetchone()
        if exists is None:
            self.seed_run("demo", Decimal("1000.00"))

    def close(self) -> None:
        with self._lock:
            if self._conn is not None:
                self._conn.close()
                self._conn = None

    def _row_to_product(self, row: sqlite3.Row) -> ProductOut:
        return ProductOut(
            run_id=row["run_id"],
            sku=row["sku"],
            name=row["name"],
            price=_money(row["price"]),
            stock=row["stock"],
            description=row["description"],
            updated_at=_parse_ts(row["updated_at"]),
        )

    def _row_to_order(self, row: sqlite3.Row) -> OrderOut:
        return OrderOut(
            order_id=row["order_id"],
            run_id=row["run_id"],
            client_ref=row["client_ref"],
            preview_token=row["preview_token"],
            sku=row["sku"],
            qty=row["qty"],
            unit_price=_money(row["unit_price"]),
            total_amount=_money(row["total_amount"]),
            created_at=_parse_ts(row["created_at"]),
        )

    def list_items(self, run_id: str, q: str | None = None) -> list[ProductOut]:
        assert self._conn is not None
        with self._lock:
            if q:
                pattern = f"%{q.lower()}%"
                rows = self._conn.execute(
                    """
                    SELECT run_id, sku, name, price, stock, description, updated_at
                    FROM products
                    WHERE run_id = ?
                      AND (LOWER(sku) LIKE ? OR LOWER(name) LIKE ? OR LOWER(description) LIKE ?)
                    ORDER BY sku
                    """,
                    (run_id, pattern, pattern, pattern),
                ).fetchall()
            else:
                rows = self._conn.execute(
                    """
                    SELECT run_id, sku, name, price, stock, description, updated_at
                    FROM products
                    WHERE run_id = ?
                    ORDER BY sku
                    """,
                    (run_id,),
                ).fetchall()
        return [self._row_to_product(r) for r in rows]

    def create_preview(
        self, run_id: str, sku: str, qty: int, ttl_seconds: int
    ) -> PreviewOut:
        assert self._conn is not None
        token = f"prv_{uuid.uuid4().hex[:16]}"
        now = _utc_now()
        expires_at = now + timedelta(seconds=ttl_seconds)
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                prod = self._conn.execute(
                    "SELECT price, stock FROM products WHERE run_id = ? AND sku = ?",
                    (run_id, sku),
                ).fetchone()
                if prod is None:
                    raise NotFoundError(f"SKU {sku!r} not found in run {run_id!r}")
                if prod["stock"] < qty:
                    raise ConflictError(
                        "insufficient_stock",
                        f"Requested qty={qty}, available stock={prod['stock']}",
                    )
                new_stock = prod["stock"] - qty
                quoted_price = _money(prod["price"])
                self._conn.execute(
                    "UPDATE products SET stock = ?, updated_at = ? WHERE run_id = ? AND sku = ?",
                    (new_stock, now.isoformat(), run_id, sku),
                )
                self._conn.execute(
                    """
                    INSERT INTO previews
                        (preview_token, run_id, sku, qty, quoted_price, status, expires_at, created_at)
                    VALUES (?, ?, ?, ?, ?, 'LOCKED', ?, ?)
                    """,
                    (
                        token,
                        run_id,
                        sku,
                        qty,
                        str(quoted_price),
                        expires_at.isoformat(),
                        now.isoformat(),
                    ),
                )
                self._conn.execute("COMMIT")
            except Exception:
                self._conn.execute("ROLLBACK")
                raise
        return PreviewOut(
            preview_token=token,
            run_id=run_id,
            sku=sku,
            qty=qty,
            quoted_price=quoted_price,
            stock=new_stock,
            status="LOCKED",
            expires_at=expires_at,
        )

    def release_preview(self, preview_token: str, *, run_id: str | None = None) -> ReleaseOut:
        assert self._conn is not None
        now = _utc_now()
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                prv = self._conn.execute(
                    "SELECT preview_token, run_id, sku, qty, status FROM previews WHERE preview_token = ?",
                    (preview_token,),
                ).fetchone()
                if prv is None or (run_id is not None and prv["run_id"] != run_id):
                    raise NotFoundError(f"Preview token {preview_token!r} not found")
                prod = self._conn.execute(
                    "SELECT stock FROM products WHERE run_id = ? AND sku = ?",
                    (prv["run_id"], prv["sku"]),
                ).fetchone()
                current_stock = prod["stock"] if prod else 0

                if prv["status"] == "USED":
                    raise ConflictError(
                        "preview_already_used",
                        f"Preview token {preview_token!r} has already been consumed by an order",
                    )
                if prv["status"] == "RELEASED":
                    self._conn.execute("COMMIT")
                    return ReleaseOut(
                        preview_token=preview_token,
                        run_id=prv["run_id"],
                        sku=prv["sku"],
                        released_qty=0,
                        status="RELEASED",
                        already_released=True,
                        current_stock=current_stock,
                    )

                restored_stock = current_stock + prv["qty"]
                self._conn.execute(
                    "UPDATE products SET stock = ?, updated_at = ? WHERE run_id = ? AND sku = ?",
                    (restored_stock, now.isoformat(), prv["run_id"], prv["sku"]),
                )
                self._conn.execute(
                    "UPDATE previews SET status = 'RELEASED' WHERE preview_token = ?",
                    (preview_token,),
                )
                self._conn.execute("COMMIT")
                return ReleaseOut(
                    preview_token=preview_token,
                    run_id=prv["run_id"],
                    sku=prv["sku"],
                    released_qty=prv["qty"],
                    status="RELEASED",
                    already_released=False,
                    current_stock=restored_stock,
                )
            except Exception:
                self._conn.execute("ROLLBACK")
                raise

    def create_order(
        self,
        run_id: str,
        client_ref: str,
        sku: str,
        qty: int,
        preview_token: str | None = None,
    ) -> OrderOut:
        assert self._conn is not None
        now = _utc_now()
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                consumed_locked_preview = False
                if preview_token:
                    prv = self._conn.execute(
                        "SELECT preview_token, run_id, sku, qty, status FROM previews WHERE preview_token = ?",
                        (preview_token,),
                    ).fetchone()
                    if (
                        prv is not None
                        and prv["status"] == "LOCKED"
                        and prv["run_id"] == run_id
                        and prv["sku"] == sku
                        and prv["qty"] == qty
                    ):
                        self._conn.execute(
                            "UPDATE previews SET status = 'USED' WHERE preview_token = ?",
                            (preview_token,),
                        )
                        consumed_locked_preview = True

                prod = self._conn.execute(
                    "SELECT price, stock FROM products WHERE run_id = ? AND sku = ?",
                    (run_id, sku),
                ).fetchone()
                if prod is None:
                    raise NotFoundError(f"SKU {sku!r} not found in run {run_id!r}")

                if not consumed_locked_preview:
                    if prod["stock"] < qty:
                        raise ConflictError(
                            "insufficient_stock",
                            f"Requested qty={qty}, available stock={prod['stock']}",
                        )
                    self._conn.execute(
                        "UPDATE products SET stock = stock - ?, updated_at = ? WHERE run_id = ? AND sku = ?",
                        (qty, now.isoformat(), run_id, sku),
                    )

                wallet = self._conn.execute(
                    "SELECT balance FROM wallets WHERE run_id = ?",
                    (run_id,),
                ).fetchone()
                if wallet is None:
                    raise NotFoundError(f"Wallet not found for run {run_id!r}")

                unit_price = _money(prod["price"])
                total_amount = _money(unit_price * qty)
                current_balance = _money(wallet["balance"])
                if current_balance < total_amount:
                    raise ConflictError(
                        "insufficient_balance",
                        f"Order total {total_amount} exceeds balance {current_balance}",
                    )

                new_balance = _money(current_balance - total_amount)
                self._conn.execute(
                    "UPDATE wallets SET balance = ?, updated_at = ? WHERE run_id = ?",
                    (str(new_balance), now.isoformat(), run_id),
                )

                cur = self._conn.execute(
                    """
                    INSERT INTO orders
                        (run_id, client_ref, preview_token, sku, qty, unit_price, total_amount, created_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        run_id,
                        client_ref,
                        preview_token,
                        sku,
                        qty,
                        str(unit_price),
                        str(total_amount),
                        now.isoformat(),
                    ),
                )
                order_id = cur.lastrowid
                row = self._conn.execute(
                    """
                    SELECT order_id, run_id, client_ref, preview_token, sku, qty,
                           unit_price, total_amount, created_at
                    FROM orders
                    WHERE order_id = ?
                    """,
                    (order_id,),
                ).fetchone()
                self._conn.execute("COMMIT")
                return self._row_to_order(row)
            except Exception:
                self._conn.execute("ROLLBACK")
                raise

    def lookup_order_by_ref(self, run_id: str, client_ref: str) -> OrderLookupOut:
        assert self._conn is not None
        with self._lock:
            rows = self._conn.execute(
                """
                SELECT order_id, run_id, client_ref, preview_token, sku, qty,
                       unit_price, total_amount, created_at
                FROM orders
                WHERE run_id = ? AND client_ref = ?
                ORDER BY order_id DESC
                """,
                (run_id, client_ref),
            ).fetchall()
        orders = [self._row_to_order(r) for r in rows]
        return OrderLookupOut(
            exists=bool(orders),
            count=len(orders),
            order=orders[0] if orders else None,
            orders=orders,
        )

    def mutate_product(
        self,
        run_id: str,
        sku: str,
        *,
        new_price: Decimal | None = None,
        new_stock: int | None = None,
        description: str | None = None,
    ) -> ProductOut:
        assert self._conn is not None
        now = _utc_now()
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                prod = self._conn.execute(
                    "SELECT run_id, sku, name, price, stock, description, updated_at FROM products WHERE run_id = ? AND sku = ?",
                    (run_id, sku),
                ).fetchone()
                if prod is None:
                    raise NotFoundError(f"SKU {sku!r} not found in run {run_id!r}")
                price = _money(new_price) if new_price is not None else _money(prod["price"])
                stock = new_stock if new_stock is not None else prod["stock"]
                desc = description if description is not None else prod["description"]
                self._conn.execute(
                    "UPDATE products SET price = ?, stock = ?, description = ?, updated_at = ? WHERE run_id = ? AND sku = ?",
                    (str(price), stock, desc, now.isoformat(), run_id, sku),
                )
                row = self._conn.execute(
                    "SELECT run_id, sku, name, price, stock, description, updated_at FROM products WHERE run_id = ? AND sku = ?",
                    (run_id, sku),
                ).fetchone()
                self._conn.execute("COMMIT")
                return self._row_to_product(row)
            except Exception:
                self._conn.execute("ROLLBACK")
                raise

    def seed_run(
        self,
        run_id: str,
        balance: Decimal,
        products: list[SeedProductIn] | None = None,
    ) -> SnapshotOut:
        assert self._conn is not None
        items = products if products is not None else list(DEFAULT_DEMO_PRODUCTS)
        now = _utc_now().isoformat()
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                self._conn.execute("DELETE FROM orders WHERE run_id = ?", (run_id,))
                self._conn.execute("DELETE FROM previews WHERE run_id = ?", (run_id,))
                self._conn.execute("DELETE FROM products WHERE run_id = ?", (run_id,))
                self._conn.execute(
                    """
                    INSERT INTO wallets (run_id, balance, updated_at)
                    VALUES (?, ?, ?)
                    ON CONFLICT(run_id)
                    DO UPDATE SET balance = excluded.balance, updated_at = excluded.updated_at
                    """,
                    (run_id, str(_money(balance)), now),
                )
                for item in items:
                    self._conn.execute(
                        """
                        INSERT INTO products
                            (run_id, sku, name, price, stock, description, updated_at)
                        VALUES (?, ?, ?, ?, ?, ?, ?)
                        """,
                        (
                            run_id,
                            item.sku,
                            item.name,
                            str(_money(item.price)),
                            item.stock,
                            item.description,
                            now,
                        ),
                    )
                self._conn.execute("COMMIT")
            except Exception:
                self._conn.execute("ROLLBACK")
                raise
        return self.get_snapshot(run_id)

    def get_snapshot(self, run_id: str) -> SnapshotOut:
        assert self._conn is not None
        with self._lock:
            w = self._conn.execute(
                "SELECT run_id, balance, updated_at FROM wallets WHERE run_id = ?",
                (run_id,),
            ).fetchone()
            p_rows = self._conn.execute(
                "SELECT run_id, sku, name, price, stock, description, updated_at FROM products WHERE run_id = ? ORDER BY sku",
                (run_id,),
            ).fetchall()
            prv_rows = self._conn.execute(
                """
                SELECT p.preview_token, p.run_id, p.sku, p.qty, p.quoted_price,
                       pr.stock AS stock, p.status, p.expires_at
                FROM previews p
                JOIN products pr ON pr.run_id = p.run_id AND pr.sku = p.sku
                WHERE p.run_id = ?
                ORDER BY p.created_at DESC
                """,
                (run_id,),
            ).fetchall()
            o_rows = self._conn.execute(
                """
                SELECT order_id, run_id, client_ref, preview_token, sku, qty,
                       unit_price, total_amount, created_at
                FROM orders
                WHERE run_id = ?
                ORDER BY order_id DESC
                """,
                (run_id,),
            ).fetchall()
        return SnapshotOut(
            run_id=run_id,
            wallet=(
                WalletOut(
                    run_id=w["run_id"],
                    balance=_money(w["balance"]),
                    updated_at=_parse_ts(w["updated_at"]),
                )
                if w
                else None
            ),
            products=[self._row_to_product(r) for r in p_rows],
            previews=[
                PreviewOut(
                    preview_token=r["preview_token"],
                    run_id=r["run_id"],
                    sku=r["sku"],
                    qty=r["qty"],
                    quoted_price=_money(r["quoted_price"]),
                    stock=r["stock"],
                    status=r["status"],
                    expires_at=_parse_ts(r["expires_at"]),
                )
                for r in prv_rows
            ],
            orders=[self._row_to_order(r) for r in o_rows],
        )


def build_store(database_url: str) -> SupplierStore:
    if database_url.startswith("sqlite:///"):
        return SqliteSupplierStore(database_url)
    return PostgresSupplierStore(database_url)
