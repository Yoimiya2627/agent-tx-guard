"""Live PostgreSQL 16 role-isolation & PostgresSupplierStore integration tests.

Runs against the real PG 16 instance initialized by docker-compose.yml +
init_roles_schemas.sql. Gracefully skips when psycopg is not installed or
local PostgreSQL 16 is unreachable.
"""

from __future__ import annotations

import os
import uuid
from decimal import Decimal

import pytest

from guard.store import PostgresGuardStore
from mock_supplier.db import PostgresSupplierStore

SUPPLIER_DSN = os.getenv(
    "SUPPLIER_DATABASE_URL",
    "postgresql://supplier_app:supplier_app_dev@127.0.0.1:5432/agent_tx_guard",
)
GUARD_DSN = os.getenv(
    "GUARD_DATABASE_URL",
    "postgresql://guard_app:guard_app_dev@127.0.0.1:5432/agent_tx_guard",
)
JUDGE_DSN = os.getenv(
    "EVAL_JUDGE_DATABASE_URL",
    "postgresql://eval_judge:eval_judge_dev@127.0.0.1:5432/agent_tx_guard",
)


def _require_live_pg():
    psycopg = pytest.importorskip(
        "psycopg",
        reason="psycopg not installed — install with `pip install -e .[dev]` to run PG16 tests",
    )
    if not SUPPLIER_DSN.startswith("postgresql://"):
        pytest.skip("SUPPLIER_DATABASE_URL does not point to PostgreSQL")
    try:
        with psycopg.connect(SUPPLIER_DSN, connect_timeout=2) as conn:
            conn.execute("SELECT 1")
    except Exception as exc:
        pytest.skip(f"PostgreSQL 16 not reachable ({exc}) — run `docker compose up -d` first")
    return psycopg


@pytest.mark.pg_integration
def test_pg_guard_app_cannot_access_supplier_schema() -> None:
    psycopg = _require_live_pg()
    with psycopg.connect(GUARD_DSN, autocommit=True) as conn:
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            conn.execute("SELECT * FROM supplier.orders LIMIT 1")


@pytest.mark.pg_integration
def test_pg_supplier_app_cannot_access_guard_schema() -> None:
    psycopg = _require_live_pg()
    with psycopg.connect(SUPPLIER_DSN, autocommit=True) as conn:
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            conn.execute("SELECT * FROM guard.tx_ledger LIMIT 1")


@pytest.mark.pg_integration
def test_pg_eval_judge_is_strictly_readonly() -> None:
    psycopg = _require_live_pg()
    with psycopg.connect(JUDGE_DSN, autocommit=True) as conn:
        # Read both schemas succeeds
        conn.execute("SELECT count(*) FROM supplier.orders").fetchone()
        conn.execute("SELECT count(*) FROM guard.tx_ledger").fetchone()

        # Write to either schema fails with InsufficientPrivilege
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            conn.execute("INSERT INTO supplier.wallets (run_id, balance) VALUES ('hack', 9999.00)")
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            conn.execute(
                "INSERT INTO guard.tx_ledger (idempotency_key, session_id, client_ref, state) "
                "VALUES ('k', 's', 'r', 'IN_FLIGHT')"
            )


@pytest.mark.pg_integration
def test_pg_guard_app_dynamic_checkpoint_table_readable_by_eval_judge() -> None:
    """Proves guard_app search_path=guard & ALTER DEFAULT PRIVILEGES FOR ROLE guard_app."""
    psycopg = _require_live_pg()
    tmp_table = f"ckpt_probe_{uuid.uuid4().hex[:8]}"

    with psycopg.connect(GUARD_DSN, autocommit=True) as g_conn:
        schema_name = g_conn.execute("SELECT current_schema()").fetchone()[0]
        assert schema_name == "guard"
        g_conn.execute(f"CREATE TABLE {tmp_table} (id INT PRIMARY KEY)")
        g_conn.execute(f"INSERT INTO {tmp_table} (id) VALUES (42)")

    try:
        with psycopg.connect(JUDGE_DSN, autocommit=True) as j_conn:
            val = j_conn.execute(f"SELECT id FROM guard.{tmp_table}").fetchone()[0]
            assert val == 42
    finally:
        with psycopg.connect(GUARD_DSN, autocommit=True) as g_conn:
            g_conn.execute(f"DROP TABLE IF EXISTS guard.{tmp_table}")


@pytest.mark.pg_integration
def test_pg_supplier_store_e2e_and_repeatable_read_snapshot() -> None:
    psycopg = _require_live_pg()
    run_id = f"pg-e2e-{uuid.uuid4().hex[:8]}"
    store = PostgresSupplierStore(SUPPLIER_DSN)
    store.open()
    try:
        snap0 = store.seed_run(run_id, Decimal("1000.00"))
        assert snap0.wallet is not None
        assert snap0.wallet.balance == Decimal("1000.00")

        prv = store.create_preview(run_id, "SKU-KB-01", 1, ttl_seconds=60)
        assert prv.stock == 14

        # Deliberate duplicate client_ref allowed on supplier.orders
        o1 = store.create_order(run_id, "dup-ref", "SKU-KB-01", 1, prv.preview_token)
        o2 = store.create_order(run_id, "dup-ref", "SKU-KB-01", 1, prv.preview_token)
        assert o1.order_id != o2.order_id

        lookup = store.lookup_order_by_ref(run_id, "dup-ref")
        assert lookup.exists is True
        assert lookup.count == 2

        snap1 = store.get_snapshot(run_id)
        assert snap1.wallet is not None
        assert snap1.wallet.balance == Decimal("760.00")
        assert len(snap1.orders) == 2

        # Verify pool connections return in clean IDLE status (no INTRANS rollback needed)
        with store._pool.connection() as conn:
            assert conn.info.transaction_status == psycopg.pq.TransactionStatus.IDLE
    finally:
        store.close()


@pytest.mark.pg_integration
def test_pg_guard_store_e2e_under_guard_app_role() -> None:
    """Verify PostgresGuardStore works end-to-end under guard_app role on guard.* tables."""
    _require_live_pg()
    tag = uuid.uuid4().hex[:8]
    store = PostgresGuardStore(GUARD_DSN, session_id=f"pg-sess-{tag}")
    store.open()
    try:
        claimed1, rec1 = store.try_claim_tx(f"prv:{tag}", f"ref-{tag}")
        assert claimed1 is True
        assert rec1["claim_outcome"] == "CLAIMED"

        # Reusing same client_ref with a different idempotency_key returns CLIENT_REF_REUSED cleanly
        claimed2, rec2 = store.try_claim_tx(f"prv:{tag}-other", f"ref-{tag}")
        assert claimed2 is False
        assert rec2["claim_outcome"] == "CLIENT_REF_REUSED"

        store.create_ticket(
            {
                "ticket_id": f"tkt_{tag}",
                "preview_token": f"prv_{tag}",
                "sku": "SKU-KB-01",
                "qty": 1,
                "approved_max_price": Decimal("120.00"),
                "snapshot_stock": 14,
                "status": "PENDING",
                "version": 1,
            }
        )
        ok = store.cas_update_ticket(f"tkt_{tag}", new_status="APPROVED", expected_version=1)
        assert ok is not None and ok["version"] == 2
        dup = store.cas_update_ticket(f"tkt_{tag}", new_status="APPROVED", expected_version=1)
        assert dup is None
    finally:
        store.close()
