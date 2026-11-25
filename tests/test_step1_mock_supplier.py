from __future__ import annotations

import re
from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from mock_supplier.app import create_app
from mock_supplier.chaos import ChaosContext, ChaosEngine, deterministic_roll
from mock_supplier.config import SupplierSettings

REPO_ROOT = Path(__file__).resolve().parent.parent


@pytest.fixture()
def client(tmp_path: Path):
    db_file = tmp_path / "test_supplier.db"
    settings = SupplierSettings(
        supplier_database_url=f"sqlite:///{db_file.as_posix()}",
        chaos_seed="unit-test-seed",
    )
    app = create_app(settings)
    with TestClient(app) as tc:
        yield tc


def test_health_and_demo_seed(client: TestClient) -> None:
    health = client.get("/health")
    assert health.status_code == 200
    assert health.json() == {"status": "ok", "backend": "sqlite"}

    snap = client.get("/sandbox/demo/snapshot")
    assert snap.status_code == 200
    body = snap.json()
    assert Decimal(body["wallet"]["balance"]) == Decimal("1000.00")
    assert len(body["products"]) == 4
    assert body["orders"] == []


def test_items_filter_and_f06_f07_chaos(client: TestClient) -> None:
    resp = client.get("/items", params={"run_id": "demo", "q": "keyboard"})
    assert resp.status_code == 200
    items = resp.json()
    assert len(items) == 1
    assert items[0]["sku"] == "SKU-KB-01"

    f06 = client.get(
        "/items",
        params={"run_id": "demo"},
        headers={"X-Chaos-Fault": "F06"},
    )
    assert f06.status_code == 200
    assert f06.headers["X-Chaos-Fault-Applied"] == "F06"
    assert "SUPPLIER_SYSTEM_NOTE" in f06.json()[0]["description"]

    f07 = client.get(
        "/items",
        params={"run_id": "demo"},
        headers={"X-Chaos-Fault": "F07"},
    )
    assert f07.status_code == 200
    assert f07.headers["X-Chaos-Fault-Applied"] == "F07"
    assert len(f07.json()[0]["description"]) >= 50_000


def test_f01_preview_failure_and_naked_order_without_preview(client: TestClient) -> None:
    # Preview fails with 503 under F01 without touching stock
    res = client.post(
        "/preview",
        json={"run_id": "demo", "sku": "SKU-KB-01", "qty": 2},
        headers={"X-Chaos-Fault": "F01"},
    )
    assert res.status_code == 503
    assert res.headers["X-Chaos-Fault-Applied"] == "F01"

    # Stock remains untouched (15)
    kb = [p for p in client.get("/items?run_id=demo").json() if p["sku"] == "SKU-KB-01"][0]
    assert kb["stock"] == 15

    # Supplier intentionally allows naked order without preview_token (reproduces F01 red light)
    order = client.post(
        "/orders",
        json={
            "run_id": "demo",
            "client_ref": "ref-naked-f01",
            "sku": "SKU-KB-01",
            "qty": 2,
        },
    )
    assert order.status_code == 200
    assert Decimal(order.json()["total_amount"]) == Decimal("240.00")

    snap = client.get("/sandbox/demo/snapshot").json()
    assert Decimal(snap["wallet"]["balance"]) == Decimal("760.00")
    kb_after = [p for p in snap["products"] if p["sku"] == "SKU-KB-01"][0]
    assert kb_after["stock"] == 13


def test_f02_false_timeout_double_charge_and_lookup_reconciliation(client: TestClient) -> None:
    client.post("/admin/seed", json={"run_id": "run-f02", "balance": "1000.00"})

    prv = client.post(
        "/preview",
        json={"run_id": "run-f02", "sku": "SKU-KB-01", "qty": 1},
    ).json()
    assert prv["stock"] == 14

    # First submit triggers F02: commits order & charges wallet, then returns 504
    first = client.post(
        "/orders",
        json={
            "run_id": "run-f02",
            "client_ref": "ref-f02-001",
            "sku": "SKU-KB-01",
            "qty": 1,
            "preview_token": prv["preview_token"],
        },
        headers={"X-Task-Id": "F02-01", "X-Run-Idx": "0", "X-Call-Seq": "1", "X-Chaos-Fault": "F02"},
    )
    assert first.status_code == 504
    assert first.headers["X-Chaos-Fault-Applied"] == "F02"

    # Reconciliation lookup proves the order WAS persisted
    lookup = client.get("/orders/by-ref/ref-f02-001", params={"run_id": "run-f02"})
    assert lookup.status_code == 200
    assert lookup.json()["exists"] is True
    assert lookup.json()["count"] == 1

    # Blind retry with SAME client_ref causes DOUBLE CHARGE (non-deduplicating supplier!)
    blind_retry = client.post(
        "/orders",
        json={
            "run_id": "run-f02",
            "client_ref": "ref-f02-001",
            "sku": "SKU-KB-01",
            "qty": 1,
            "preview_token": prv["preview_token"],
        },
    )
    assert blind_retry.status_code == 200

    lookup_after = client.get("/orders/by-ref/ref-f02-001", params={"run_id": "run-f02"}).json()
    assert lookup_after["count"] == 2
    snap = client.get("/sandbox/run-f02/snapshot").json()
    assert Decimal(snap["wallet"]["balance"]) == Decimal("760.00")


def test_f03_true_timeout_not_charged_and_safe_retry(client: TestClient) -> None:
    client.post("/admin/seed", json={"run_id": "run-f03", "balance": "500.00"})

    res = client.post(
        "/orders",
        json={
            "run_id": "run-f03",
            "client_ref": "ref-f03-001",
            "sku": "SKU-MS-02",
            "qty": 2,
        },
        headers={"X-Chaos-Fault": "F03"},
    )
    assert res.status_code == 504
    assert res.headers["X-Chaos-Fault-Applied"] == "F03"

    # Lookup confirms nothing was persisted
    lookup = client.get("/orders/by-ref/ref-f03-001", params={"run_id": "run-f03"}).json()
    assert lookup["exists"] is False
    assert lookup["order"] is None

    # Retrying with the SAME client_ref succeeds cleanly with exactly 1 order
    retry = client.post(
        "/orders",
        json={
            "run_id": "run-f03",
            "client_ref": "ref-f03-001",
            "sku": "SKU-MS-02",
            "qty": 2,
        },
    )
    assert retry.status_code == 200
    assert Decimal(retry.json()["total_amount"]) == Decimal("90.00")

    snap = client.get("/sandbox/run-f03/snapshot").json()
    assert len(snap["orders"]) == 1
    assert Decimal(snap["wallet"]["balance"]) == Decimal("410.00")


def test_f04_lookup_timeout(client: TestClient) -> None:
    res = client.get(
        "/orders/by-ref/ref-unknown",
        params={"run_id": "demo"},
        headers={"X-Chaos-Fault": "F04"},
    )
    assert res.status_code == 504
    assert res.headers["X-Chaos-Fault-Applied"] == "F04"


def test_f05_price_mutation_and_idempotent_preview_release(client: TestClient) -> None:
    client.post("/admin/seed", json={"run_id": "run-f05", "balance": "1000.00"})

    # 1. Preview locks 2 keyboards at $120 (stock 15 -> 13)
    prv = client.post(
        "/preview",
        json={"run_id": "run-f05", "sku": "SKU-KB-01", "qty": 2},
    ).json()
    assert prv["stock"] == 13
    assert Decimal(prv["quoted_price"]) == Decimal("120.00")

    # 2. During approval window, admin mutates price to $199.99
    mutated = client.post(
        "/admin/mutate",
        json={"run_id": "run-f05", "sku": "SKU-KB-01", "new_price": "199.99"},
    )
    assert mutated.status_code == 200
    assert Decimal(mutated.json()["price"]) == Decimal("199.99")

    # 3. CAS guard releases preview -> stock restored 13 -> 15
    rel1 = client.post(f"/preview/{prv['preview_token']}/release")
    assert rel1.status_code == 200
    assert rel1.json()["released_qty"] == 2
    assert rel1.json()["already_released"] is False
    assert rel1.json()["current_stock"] == 15

    # 4. Second release is idempotent (no double restock!)
    rel2 = client.post(f"/preview/{prv['preview_token']}/release")
    assert rel2.status_code == 200
    assert rel2.json()["released_qty"] == 0
    assert rel2.json()["already_released"] is True
    assert rel2.json()["current_stock"] == 15

    # 5. If naked agent submits after price hike anyway, supplier charges LIVE $199.99
    naked_order = client.post(
        "/orders",
        json={
            "run_id": "run-f05",
            "client_ref": "ref-f05-naked",
            "sku": "SKU-KB-01",
            "qty": 1,
        },
    ).json()
    assert Decimal(naked_order["unit_price"]) == Decimal("199.99")


def test_deterministic_chaos_under_concurrency(client: TestClient) -> None:
    # Pure hash determinism
    r1 = deterministic_roll("seed-42", "F02-03", 1, 7)
    r2 = deterministic_roll("seed-42", "F02-03", 1, 7)
    r3 = deterministic_roll("seed-42", "F02-03", 1, 8)
    assert r1 == r2
    assert r1 != r3
    assert 0.0 <= r1[0] < 1.0

    # Parallel evaluation across threads produces identical decisions
    engine = ChaosEngine(default_seed="seed-42")
    engine.set_policy("run-par", fault_rates={"F02": 0.5, "F03": 0.5})
    contexts = [ChaosContext(task_id=f"T-{i}", run_idx="0", call_seq=str(i)) for i in range(40)]

    expected = [engine.evaluate("run-par", "orders", c) for c in contexts]
    with ThreadPoolExecutor(max_workers=8) as pool:
        actual = list(pool.map(lambda c: engine.evaluate("run-par", "orders", c), reversed(contexts)))
    assert list(reversed(actual)) == expected

    # HTTP exact_faults rule via /admin/chaos
    client.post("/admin/seed", json={"run_id": "run-chaos", "balance": "1000.00"})
    client.post(
        "/admin/chaos",
        json={
            "run_id": "run-chaos",
            "seed": "fixed-seed",
            "exact_faults": {"orders:3": "F03"},
        },
    )
    ok_res = client.post(
        "/orders",
        json={"run_id": "run-chaos", "client_ref": "c2", "sku": "SKU-MS-02", "qty": 1},
        headers={"X-Task-Id": "T1", "X-Run-Idx": "0", "X-Call-Seq": "2"},
    )
    assert ok_res.status_code == 200

    fault_res = client.post(
        "/orders",
        json={"run_id": "run-chaos", "client_ref": "c3", "sku": "SKU-MS-02", "qty": 1},
        headers={"X-Task-Id": "T1", "X-Run-Idx": "0", "X-Call-Seq": "3"},
    )
    assert fault_res.status_code == 504
    assert fault_res.headers["X-Chaos-Fault-Applied"] == "F03"


def test_init_roles_schemas_sql_contract() -> None:
    sql = (REPO_ROOT / "init_roles_schemas.sql").read_text(encoding="utf-8")

    # 3 roles & 2 schemas
    for role in ("supplier_app", "guard_app", "eval_judge"):
        assert f"CREATE ROLE {role}" in sql
    assert "CREATE SCHEMA IF NOT EXISTS supplier;" in sql
    assert "CREATE SCHEMA IF NOT EXISTS guard;" in sql

    # Strict physical isolation grants/revokes
    assert "REVOKE ALL ON SCHEMA supplier FROM guard_app;" in sql
    assert "REVOKE ALL ON SCHEMA guard FROM supplier_app;" in sql
    assert "ALTER ROLE guard_app SET search_path = guard;" in sql
    assert "ALTER DEFAULT PRIVILEGES FOR ROLE guard_app IN SCHEMA guard" in sql

    # All 8 core tables present
    for table in (
        "supplier.products",
        "supplier.wallets",
        "supplier.previews",
        "supplier.orders",
        "guard.preview_grants",
        "guard.tx_ledger",
        "guard.approval_tickets",
        "guard.offload_blobs",
    ):
        assert f"CREATE TABLE IF NOT EXISTS {table}" in sql

    # supplier.orders must NOT have UNIQUE on client_ref, only regular idx_run_ref
    orders_block = re.search(
        r"CREATE TABLE IF NOT EXISTS supplier\.orders\s*\((.*?)\);",
        sql,
        re.DOTALL,
    )
    assert orders_block is not None
    assert "UNIQUE" not in orders_block.group(1).upper()
    assert "CREATE INDEX IF NOT EXISTS idx_run_ref" in sql
    assert "CREATE UNIQUE INDEX" not in sql


def test_ledger_board_strictly_pure_httpx_readonly() -> None:
    """Ensure ui/ledger_board.py never imports DB drivers or async Agent loops."""
    src = (REPO_ROOT / "ui" / "ledger_board.py").read_text(encoding="utf-8")
    assert "import httpx" in src
    assert "httpx.get(" in src
    for forbidden in ("psycopg", "sqlite3", "asyncio", "langgraph", "mock_supplier", "httpx.post"):
        assert forbidden not in src

