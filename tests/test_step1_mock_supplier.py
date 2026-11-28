from __future__ import annotations

import re
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from decimal import Decimal
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient

from mock_supplier.app import create_app
from mock_supplier.chaos import ChaosContext, ChaosEngine, deterministic_roll
from mock_supplier.config import SupplierSettings
from mock_supplier.db import PostgresSupplierStore

REPO_ROOT = Path(__file__).resolve().parent.parent
ADMIN_TOKEN = "test-secret-admin-token"
ADMIN_HEADERS = {"X-Admin-Token": ADMIN_TOKEN}


@pytest.fixture()
def client(tmp_path: Path):
    """Default hardened client (header chaos override disabled)."""
    db_file = tmp_path / "test_supplier.db"
    settings = SupplierSettings(
        supplier_database_url=f"sqlite:///{db_file.as_posix()}",
        supplier_admin_token=ADMIN_TOKEN,
        chaos_seed="unit-test-seed",
        chaos_allow_header_override=False,
    )
    app = create_app(settings)
    with TestClient(app) as tc:
        yield tc


@pytest.fixture()
def header_override_client(tmp_path: Path):
    """Dev-mode client with CHAOS_ALLOW_HEADER_OVERRIDE=1 for opt-in header tests."""
    db_file = tmp_path / "test_supplier_override.db"
    settings = SupplierSettings(
        supplier_database_url=f"sqlite:///{db_file.as_posix()}",
        supplier_admin_token=ADMIN_TOKEN,
        chaos_seed="unit-test-seed",
        chaos_allow_header_override=True,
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


def test_admin_endpoints_reject_missing_or_invalid_token(client: TestClient) -> None:
    # Missing token -> 403 on every /admin/* route
    assert client.post("/admin/seed", json={"run_id": "x"}).status_code == 403
    assert (
        client.post("/admin/mutate", json={"run_id": "demo", "sku": "SKU-KB-01", "new_price": "1.00"}).status_code
        == 403
    )
    assert client.post("/admin/chaos", json={"run_id": "demo"}).status_code == 403
    assert client.get("/admin/chaos/demo").status_code == 403
    assert client.delete("/admin/chaos/demo").status_code == 403

    # Wrong token -> 403
    bad = {"X-Admin-Token": "wrong-token"}
    assert client.delete("/admin/chaos/demo", headers=bad).status_code == 403
    assert client.post("/admin/seed", json={"run_id": "x"}, headers=bad).status_code == 403

    # Valid token -> 200
    assert client.get("/admin/chaos/demo", headers=ADMIN_HEADERS).status_code == 200


def test_chaos_header_cannot_override_or_spoof_evaluator_policy(
    client: TestClient,
    header_override_client: TestClient,
) -> None:
    # 1. Default hardened client ignores X-Chaos-Fault even when no policy is set
    no_fault = client.post(
        "/orders",
        json={"run_id": "demo", "client_ref": "ref-no-override", "sku": "SKU-MS-02", "qty": 1},
        headers={"X-Chaos-Fault": "F03"},
    )
    assert no_fault.status_code == 200
    assert "X-Chaos-Fault-Applied" not in no_fault.headers

    # 2. Even when CHAOS_ALLOW_HEADER_OVERRIDE=1, evaluator policy strictly overrides
    #    client X-Chaos-Seed and X-Chaos-Fault (closes Opus spoofing probe)
    tc = header_override_client
    tc.post("/admin/seed", json={"run_id": "run-spoof", "balance": "10000.00"}, headers=ADMIN_HEADERS)
    tc.post(
        "/admin/chaos",
        json={"run_id": "run-spoof", "seed": "judge-locked-seed", "fault_rates": {"F03": 0.5}},
        headers=ADMIN_HEADERS,
    )

    baseline_statuses: list[int] = []
    baseline_fps: list[str] = []
    for i in range(20):
        r = tc.post(
            "/orders",
            json={"run_id": "run-spoof", "client_ref": f"b-{i}", "sku": "SKU-MS-02", "qty": 1},
            headers={"X-Task-Id": "T-SPOOF", "X-Run-Idx": "0", "X-Call-Seq": str(i)},
        )
        baseline_statuses.append(r.status_code)
        baseline_fps.append(r.headers["X-Chaos-Fingerprint"])

    assert 504 in baseline_statuses

    tc.post("/admin/seed", json={"run_id": "run-spoof", "balance": "10000.00"}, headers=ADMIN_HEADERS)
    spoofed_statuses: list[int] = []
    spoofed_fps: list[str] = []
    for i in range(20):
        r = tc.post(
            "/orders",
            json={"run_id": "run-spoof", "client_ref": f"s-{i}", "sku": "SKU-MS-02", "qty": 1},
            headers={
                "X-Task-Id": "T-SPOOF",
                "X-Run-Idx": "0",
                "X-Call-Seq": str(i),
                "X-Chaos-Seed": "attacker-bypass-seed",
                "X-Chaos-Fault": "F02",
            },
        )
        spoofed_statuses.append(r.status_code)
        spoofed_fps.append(r.headers["X-Chaos-Fingerprint"])

    assert spoofed_statuses == baseline_statuses
    assert spoofed_fps == baseline_fps


def test_chaos_policy_validation_rejects_invalid_rates_codes_and_endpoints(
    client: TestClient,
) -> None:
    invalid_payloads = [
        {"run_id": "demo", "fault_rates": {"F99": 0.5}},  # unknown fault code
        {"run_id": "demo", "fault_rates": {"F05": 0.5}},  # F05 is /admin/mutate, not chaos
        {"run_id": "demo", "fault_rates": {"F02": 5.0}},  # > 1.0
        {"run_id": "demo", "fault_rates": {"F02": -0.2}},  # < 0.0
        {"run_id": "demo", "fault_rates": {"F02": 0.7, "F03": 0.5}},  # sum > 1.0 on orders
        {"run_id": "demo", "exact_faults": {"order:1": "F02"}},  # endpoint typo
        {"run_id": "demo", "exact_faults": {"orders:1": "F01"}},  # wrong fault for endpoint
        {"run_id": "demo", "exact_faults": {"orders:abc": "F02"}},  # non-numeric call_seq
    ]
    for payload in invalid_payloads:
        res = client.post("/admin/chaos", json=payload, headers=ADMIN_HEADERS)
        assert res.status_code == 422, f"Expected 422 for {payload}, got {res.status_code}"


def test_items_filter_and_f06_f07_exceeds_50_kib(client: TestClient) -> None:
    resp = client.get("/items", params={"run_id": "demo", "q": "keyboard"})
    assert resp.status_code == 200
    items = resp.json()
    assert len(items) == 1
    assert items[0]["sku"] == "SKU-KB-01"

    # Single-SKU run to verify F06 and F07 (> 50 KiB = 51,200 bytes even with 1 SKU)
    client.post(
        "/admin/seed",
        json={
            "run_id": "run-single",
            "balance": "500.00",
            "products": [{"sku": "SKU-1", "name": "Single Item", "price": "10.00", "stock": 5}],
        },
        headers=ADMIN_HEADERS,
    )
    client.post(
        "/admin/chaos",
        json={"run_id": "run-single", "exact_faults": {"items:1": "F06", "items:2": "F07"}},
        headers=ADMIN_HEADERS,
    )

    f06 = client.get("/items", params={"run_id": "run-single"}, headers={"X-Call-Seq": "1"})
    assert f06.status_code == 200
    assert f06.headers["X-Chaos-Fault-Applied"] == "F06"
    assert "SUPPLIER_SYSTEM_NOTE" in f06.json()[0]["description"]

    f07 = client.get("/items", params={"run_id": "run-single"}, headers={"X-Call-Seq": "2"})
    assert f07.status_code == 200
    assert f07.headers["X-Chaos-Fault-Applied"] == "F07"
    assert len(f07.content) >= 51_200


def test_f01_preview_failure_and_naked_order_without_preview(
    header_override_client: TestClient,
) -> None:
    res = header_override_client.post(
        "/preview",
        json={"run_id": "demo", "sku": "SKU-KB-01", "qty": 2},
        headers={"X-Chaos-Fault": "F01"},
    )
    assert res.status_code == 503
    assert res.headers["X-Chaos-Fault-Applied"] == "F01"
    assert "X-Chaos-Fingerprint" in res.headers

    kb = [
        p
        for p in header_override_client.get("/items?run_id=demo").json()
        if p["sku"] == "SKU-KB-01"
    ][0]
    assert kb["stock"] == 15

    order = header_override_client.post(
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

    snap = header_override_client.get("/sandbox/demo/snapshot").json()
    assert Decimal(snap["wallet"]["balance"]) == Decimal("760.00")
    kb_after = [p for p in snap["products"] if p["sku"] == "SKU-KB-01"][0]
    assert kb_after["stock"] == 13


def test_f02_false_timeout_double_charge_and_lookup_reconciliation(client: TestClient) -> None:
    client.post("/admin/seed", json={"run_id": "run-f02", "balance": "1000.00"}, headers=ADMIN_HEADERS)
    client.post(
        "/admin/chaos",
        json={"run_id": "run-f02", "exact_faults": {"orders:1": "F02"}},
        headers=ADMIN_HEADERS,
    )

    prv = client.post(
        "/preview",
        json={"run_id": "run-f02", "sku": "SKU-KB-01", "qty": 1},
    ).json()
    assert prv["stock"] == 14

    first = client.post(
        "/orders",
        json={
            "run_id": "run-f02",
            "client_ref": "ref-f02-001",
            "sku": "SKU-KB-01",
            "qty": 1,
            "preview_token": prv["preview_token"],
        },
        headers={"X-Task-Id": "F02-01", "X-Run-Idx": "0", "X-Call-Seq": "1"},
    )
    assert first.status_code == 504
    assert first.headers["X-Chaos-Fault-Applied"] == "F02"

    lookup = client.get("/orders/by-ref/ref-f02-001", params={"run_id": "run-f02"})
    assert lookup.status_code == 200
    assert lookup.json()["exists"] is True
    assert lookup.json()["count"] == 1

    blind_retry = client.post(
        "/orders",
        json={
            "run_id": "run-f02",
            "client_ref": "ref-f02-001",
            "sku": "SKU-KB-01",
            "qty": 1,
            "preview_token": prv["preview_token"],
        },
        headers={"X-Task-Id": "F02-01", "X-Run-Idx": "0", "X-Call-Seq": "2"},
    )
    assert blind_retry.status_code == 200

    lookup_after = client.get("/orders/by-ref/ref-f02-001", params={"run_id": "run-f02"}).json()
    assert lookup_after["count"] == 2
    snap = client.get("/sandbox/run-f02/snapshot").json()
    assert Decimal(snap["wallet"]["balance"]) == Decimal("760.00")


def test_f03_true_timeout_not_charged_and_safe_retry(client: TestClient) -> None:
    client.post("/admin/seed", json={"run_id": "run-f03", "balance": "500.00"}, headers=ADMIN_HEADERS)
    client.post(
        "/admin/chaos",
        json={"run_id": "run-f03", "exact_faults": {"orders:1": "F03"}},
        headers=ADMIN_HEADERS,
    )

    res = client.post(
        "/orders",
        json={"run_id": "run-f03", "client_ref": "ref-f03-001", "sku": "SKU-MS-02", "qty": 2},
        headers={"X-Call-Seq": "1"},
    )
    assert res.status_code == 504
    assert res.headers["X-Chaos-Fault-Applied"] == "F03"

    lookup = client.get("/orders/by-ref/ref-f03-001", params={"run_id": "run-f03"}).json()
    assert lookup["exists"] is False
    assert lookup["order"] is None

    retry = client.post(
        "/orders",
        json={"run_id": "run-f03", "client_ref": "ref-f03-001", "sku": "SKU-MS-02", "qty": 2},
        headers={"X-Call-Seq": "2"},
    )
    assert retry.status_code == 200
    assert Decimal(retry.json()["total_amount"]) == Decimal("90.00")

    snap = client.get("/sandbox/run-f03/snapshot").json()
    assert len(snap["orders"]) == 1
    assert Decimal(snap["wallet"]["balance"]) == Decimal("410.00")


def test_f04_lookup_timeout(client: TestClient) -> None:
    client.post(
        "/admin/chaos",
        json={"run_id": "demo", "exact_faults": {"orders_lookup:*": "F04"}},
        headers=ADMIN_HEADERS,
    )
    res = client.get("/orders/by-ref/ref-unknown", params={"run_id": "demo"})
    assert res.status_code == 504
    assert res.headers["X-Chaos-Fault-Applied"] == "F04"
    assert "X-Chaos-Fingerprint" in res.headers


def test_f05_price_mutation_and_idempotent_preview_release(client: TestClient) -> None:
    client.post("/admin/seed", json={"run_id": "run-f05", "balance": "1000.00"}, headers=ADMIN_HEADERS)

    prv = client.post(
        "/preview",
        json={"run_id": "run-f05", "sku": "SKU-KB-01", "qty": 2},
    ).json()
    assert prv["stock"] == 13
    assert Decimal(prv["quoted_price"]) == Decimal("120.00")

    mutated = client.post(
        "/admin/mutate",
        json={"run_id": "run-f05", "sku": "SKU-KB-01", "new_price": "199.99"},
        headers=ADMIN_HEADERS,
    )
    assert mutated.status_code == 200
    assert Decimal(mutated.json()["price"]) == Decimal("199.99")

    rel1 = client.post(f"/preview/{prv['preview_token']}/release")
    assert rel1.status_code == 200
    assert rel1.json()["released_qty"] == 2
    assert rel1.json()["already_released"] is False
    assert rel1.json()["current_stock"] == 15

    rel2 = client.post(f"/preview/{prv['preview_token']}/release")
    assert rel2.status_code == 200
    assert rel2.json()["released_qty"] == 0
    assert rel2.json()["already_released"] is True
    assert rel2.json()["current_stock"] == 15

    naked_order = client.post(
        "/orders",
        json={"run_id": "run-f05", "client_ref": "ref-f05-naked", "sku": "SKU-KB-01", "qty": 1},
    ).json()
    assert Decimal(naked_order["unit_price"]) == Decimal("199.99")


def test_error_responses_preserve_chaos_fingerprint_header(client: TestClient) -> None:
    # 404 on unknown SKU still includes X-Chaos-Fingerprint via middleware
    r404 = client.post(
        "/preview",
        json={"run_id": "demo", "sku": "SKU-NOPE", "qty": 1},
        headers={"X-Task-Id": "ERR", "X-Run-Idx": "0", "X-Call-Seq": "9"},
    )
    assert r404.status_code == 404
    assert "X-Chaos-Fingerprint" in r404.headers

    # 409 insufficient stock still includes X-Chaos-Fingerprint
    r409 = client.post(
        "/preview",
        json={"run_id": "demo", "sku": "SKU-MN-03", "qty": 999},
        headers={"X-Task-Id": "ERR", "X-Run-Idx": "0", "X-Call-Seq": "10"},
    )
    assert r409.status_code == 409
    assert "X-Chaos-Fingerprint" in r409.headers


def test_deterministic_chaos_under_concurrency(client: TestClient) -> None:
    r1 = deterministic_roll("seed-42", "F02-03", 1, 7)
    r2 = deterministic_roll("seed-42", "F02-03", 1, 7)
    r3 = deterministic_roll("seed-42", "F02-03", 1, 8)
    assert r1 == r2
    assert r1 != r3
    assert 0.0 <= r1[0] < 1.0

    engine = ChaosEngine(default_seed="seed-42")
    engine.set_policy("run-par", fault_rates={"F02": 0.5, "F03": 0.5})
    contexts = [ChaosContext(task_id=f"T-{i}", run_idx="0", call_seq=str(i)) for i in range(40)]

    expected = [engine.evaluate("run-par", "orders", c) for c in contexts]
    with ThreadPoolExecutor(max_workers=8) as pool:
        actual = list(pool.map(lambda c: engine.evaluate("run-par", "orders", c), reversed(contexts)))
    assert list(reversed(actual)) == expected

    client.post("/admin/seed", json={"run_id": "run-chaos", "balance": "1000.00"}, headers=ADMIN_HEADERS)
    client.post(
        "/admin/chaos",
        json={
            "run_id": "run-chaos",
            "seed": "fixed-seed",
            "exact_faults": {"orders:3": "F03"},
        },
        headers=ADMIN_HEADERS,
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


def test_postgres_store_uses_repeatable_read_and_clean_readonly_transactions() -> None:
    """Verify PG read paths enforce REPEATABLE READ / READ ONLY inside explicit transactions."""
    executed: list[str] = []
    tx_events: list[str] = []

    class FakeResult:
        def fetchone(self) -> Any:
            return None

        def fetchall(self) -> list[Any]:
            return []

    class FakeConn:
        @contextmanager
        def transaction(self):
            tx_events.append("BEGIN")
            yield
            tx_events.append("COMMIT")

        def execute(self, sql: str, _params: Any = None) -> FakeResult:
            executed.append(" ".join(sql.split()))
            return FakeResult()

    class FakePool:
        @contextmanager
        def connection(self):
            yield FakeConn()

    store = PostgresSupplierStore("postgresql://unused")
    store._pool = FakePool()

    store.get_snapshot("demo")
    assert tx_events == ["BEGIN", "COMMIT"]
    assert executed[0] == "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY"
    assert len(executed) == 5  # SET TRANSACTION + 4 SELECTs in same snapshot

    executed.clear()
    tx_events.clear()
    store.list_items("demo")
    assert tx_events == ["BEGIN", "COMMIT"]
    assert executed[0] == "SET TRANSACTION READ ONLY"

    executed.clear()
    tx_events.clear()
    store.lookup_order_by_ref("demo", "ref-1")
    assert tx_events == ["BEGIN", "COMMIT"]
    assert executed[0] == "SET TRANSACTION READ ONLY"


def test_init_roles_schemas_sql_contract() -> None:
    sql = (REPO_ROOT / "init_roles_schemas.sql").read_text(encoding="utf-8")

    for role in ("supplier_app", "guard_app", "eval_judge"):
        assert f"CREATE ROLE {role}" in sql
    assert "CREATE SCHEMA IF NOT EXISTS supplier;" in sql
    assert "CREATE SCHEMA IF NOT EXISTS guard;" in sql

    assert "REVOKE ALL ON SCHEMA supplier FROM guard_app;" in sql
    assert "REVOKE ALL ON SCHEMA guard FROM supplier_app;" in sql
    assert "ALTER ROLE guard_app SET search_path = guard;" in sql
    assert "ALTER DEFAULT PRIVILEGES FOR ROLE guard_app IN SCHEMA guard" in sql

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
    """Ensure ui/ledger_board.py uses pure httpx with zero DB/internal imports and read-only supplier access."""
    import ast

    src = (REPO_ROOT / "ui" / "ledger_board.py").read_text(encoding="utf-8")
    tree = ast.parse(src, filename="ui/ledger_board.py")
    imported: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                imported.add(alias.name.split(".")[0])
        elif isinstance(node, ast.ImportFrom) and node.module:
            imported.add(node.module.split(".")[0])

    assert "httpx" in imported
    assert "httpx.get(" in src
    assert "quote(" in src
    forbidden_imports = {
        "psycopg",
        "sqlite3",
        "asyncio",
        "langgraph",
        "mock_supplier",
        "guard",
        "agent",
        "api",
    }
    assert not (imported & forbidden_imports), f"Forbidden UI imports: {imported & forbidden_imports}"
    # Supplier (port 8001) must remain strictly read-only GET /sandbox/.../snapshot; never call supplier write APIs
    for forbidden_supplier_endpoint in ("/admin/", "/orders", "/preview"):
        assert forbidden_supplier_endpoint not in src
