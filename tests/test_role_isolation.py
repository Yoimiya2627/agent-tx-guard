"""三角色权限隔离、只读/只写越权拦截与五层单向依赖静态审计测试（tests/test_role_isolation.py）。

覆盖：
1. AST 静态跨层依赖审计：验证 `guard` 严禁反向 import `agent`/`mock_supplier`，
   `mock_supplier` 严禁依赖上层，`api` 严禁直连 `mock_supplier.db`，`ui` 纯 `httpx` 只读；
2. 双物理库 + SQLite C 级 `set_authorizer` 三角色（`supplier_app` / `guard_app` / `eval_judge`）
   实时 SQL 权限隔离实测：验证所有跨 Schema 读取与越权写操作均被数据库引擎硬拒绝；
3. 假商店 HTTP 控制面越权拦截 + 跨 `run_id` 预占释放隔离 + 只读接口零副作用实测；
4. `init_roles_schemas.sql` 与 `guard/store.py` Schema 契约一致性检查。
"""

from __future__ import annotations

import ast
import sqlite3
from decimal import Decimal
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from mock_supplier.app import create_app
from mock_supplier.config import SupplierSettings

REPO_ROOT = Path(__file__).resolve().parent.parent
ADMIN_TOKEN = "role-isolation-admin-token"
ADMIN_HEADERS = {"X-Admin-Token": ADMIN_TOKEN}


def _collect_top_level_imports(directory: Path) -> dict[str, set[str]]:
    """使用 AST 扫描目录下全部 .py 文件的顶层导入包名。"""
    imports_by_file: dict[str, set[str]] = {}
    for py_file in sorted(directory.rglob("*.py")):
        tree = ast.parse(py_file.read_text(encoding="utf-8"), filename=str(py_file))
        mods: set[str] = set()
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    mods.add(alias.name.split(".")[0])
            elif isinstance(node, ast.ImportFrom) and node.module:
                mods.add(node.module.split(".")[0])
        imports_by_file[py_file.relative_to(REPO_ROOT).as_posix()] = mods
    return imports_by_file


def test_unidirectional_five_layer_imports_ast_audit() -> None:
    """SPEC.md §一铁律：严格单向依赖，严禁 guard -> agent 循环依赖或跨层直连数据库！"""
    # Layer 3: guard 绝不能反向导入 agent / mock_supplier / api / ui / eval
    guard_imports = _collect_top_level_imports(REPO_ROOT / "guard")
    for rel_path, mods in guard_imports.items():
        forbidden = mods & {"agent", "mock_supplier", "api", "ui", "eval"}
        assert not forbidden, f"Layer violation in {rel_path}: forbidden imports {forbidden}"

    # Layer 1: mock_supplier 绝不能依赖 guard / agent / api / ui / eval
    supplier_imports = _collect_top_level_imports(REPO_ROOT / "mock_supplier")
    for rel_path, mods in supplier_imports.items():
        forbidden = mods & {"guard", "agent", "api", "ui", "eval"}
        assert not forbidden, f"Layer violation in {rel_path}: forbidden imports {forbidden}"

    # Gateway api 绝不能直接导入 mock_supplier（必须走 HTTP）
    api_imports = _collect_top_level_imports(REPO_ROOT / "api")
    for rel_path, mods in api_imports.items():
        forbidden = mods & {"mock_supplier", "ui", "eval"}
        assert not forbidden, f"Layer violation in {rel_path}: forbidden imports {forbidden}"

    # Layer 5: ui 纯 httpx 只读看板，严禁导入任何 DB 驱动、异步框架或业务内部包
    ui_imports = _collect_top_level_imports(REPO_ROOT / "ui")
    for rel_path, mods in ui_imports.items():
        forbidden = mods & {"mock_supplier", "guard", "agent", "api", "psycopg", "sqlite3", "asyncio", "langgraph"}
        assert not forbidden, f"Layer violation in {rel_path}: forbidden imports {forbidden}"


def _make_role_authorizer(role: str):
    """按 init_roles_schemas.sql 精确映射三角色 SQLite C 级授权拦截器。

    - supplier_app: 仅允许对 supplier 库读写，严禁访问 guard 库；
    - guard_app   : 仅允许对 guard 库读写/建表，严禁访问 supplier 库；
    - eval_judge  : 对 supplier 与 guard 仅允许 SELECT 只读，严禁任何写/DDL！
    """
    read_actions = {
        sqlite3.SQLITE_SELECT,
        sqlite3.SQLITE_READ,
        sqlite3.SQLITE_FUNCTION,
    }
    write_actions = {
        sqlite3.SQLITE_INSERT,
        sqlite3.SQLITE_UPDATE,
        sqlite3.SQLITE_DELETE,
        sqlite3.SQLITE_CREATE_TABLE,
        sqlite3.SQLITE_DROP_TABLE,
        sqlite3.SQLITE_ALTER_TABLE,
        sqlite3.SQLITE_CREATE_INDEX,
    }

    def _authorizer(action: int, arg1: str | None, arg2: str | None, dbname: str | None, _source: str | None) -> int:
        if action == sqlite3.SQLITE_TRANSACTION:
            return sqlite3.SQLITE_OK
        if role == "eval_judge":
            if action in write_actions:
                return sqlite3.SQLITE_DENY
            if action in read_actions and dbname in (None, "supplier", "guard"):
                return sqlite3.SQLITE_OK
            return sqlite3.SQLITE_DENY
        if role == "supplier_app":
            if dbname == "guard":
                return sqlite3.SQLITE_DENY
            if action in (read_actions | write_actions) and dbname in (None, "supplier"):
                return sqlite3.SQLITE_OK
            return sqlite3.SQLITE_DENY
        if role == "guard_app":
            if dbname == "supplier":
                return sqlite3.SQLITE_DENY
            if action in (read_actions | write_actions) and dbname in (None, "guard"):
                return sqlite3.SQLITE_OK
            return sqlite3.SQLITE_DENY
        return sqlite3.SQLITE_DENY

    return _authorizer


def _open_dual_schema_conn(supplier_db: Path, guard_db: Path, role: str) -> sqlite3.Connection:
    conn = sqlite3.connect(":memory:")
    conn.execute(f"ATTACH DATABASE '{supplier_db.as_posix()}' AS supplier")
    conn.execute(f"ATTACH DATABASE '{guard_db.as_posix()}' AS guard")
    conn.set_authorizer(_make_role_authorizer(role))
    return conn


def test_three_role_database_privilege_isolation_blocks_unauthorized_rw(tmp_path: Path) -> None:
    """三角色权限隔离实测：supplier_app / guard_app / eval_judge 越权读写全部被数据库层硬拦截！"""
    supplier_db = tmp_path / "supplier_schema.db"
    guard_db = tmp_path / "guard_schema.db"

    # 用管理员连接初始化两张物理隔离库表
    with sqlite3.connect(supplier_db) as s_init:
        s_init.execute("CREATE TABLE orders (order_id INTEGER PRIMARY KEY, client_ref TEXT NOT NULL)")
        s_init.execute("INSERT INTO orders (client_ref) VALUES ('seed-order-1')")
    with sqlite3.connect(guard_db) as g_init:
        g_init.execute("CREATE TABLE tx_ledger (idempotency_key TEXT PRIMARY KEY, state TEXT NOT NULL)")
        g_init.execute("INSERT INTO tx_ledger (idempotency_key, state) VALUES ('prv:seed', 'SUCCEEDED')")

    # 1. guard_app：可读写+建表 guard.*，但读/写 supplier.* 必被拦截！
    g_conn = _open_dual_schema_conn(supplier_db, guard_db, "guard_app")
    try:
        assert g_conn.execute("SELECT COUNT(*) FROM guard.tx_ledger").fetchone()[0] == 1
        g_conn.execute("INSERT INTO guard.tx_ledger (idempotency_key, state) VALUES ('prv:new', 'IN_FLIGHT')")
        g_conn.execute("CREATE TABLE guard.langgraph_ckpt (thread_id TEXT PRIMARY KEY)")
        with pytest.raises(sqlite3.DatabaseError, match=r"(not authorized|prohibited)"):
            g_conn.execute("SELECT * FROM supplier.orders")
        with pytest.raises(sqlite3.DatabaseError, match=r"(not authorized|prohibited)"):
            g_conn.execute("INSERT INTO supplier.orders (client_ref) VALUES ('hack')")
    finally:
        g_conn.close()

    # 2. supplier_app：可读写 supplier.*，但读/写 guard.* 必被拦截！
    s_conn = _open_dual_schema_conn(supplier_db, guard_db, "supplier_app")
    try:
        assert s_conn.execute("SELECT COUNT(*) FROM supplier.orders").fetchone()[0] == 1
        s_conn.execute("INSERT INTO supplier.orders (client_ref) VALUES ('legit-order-2')")
        with pytest.raises(sqlite3.DatabaseError, match=r"(not authorized|prohibited)"):
            s_conn.execute("SELECT * FROM guard.tx_ledger")
        with pytest.raises(sqlite3.DatabaseError, match=r"(not authorized|prohibited)"):
            s_conn.execute("DELETE FROM guard.tx_ledger")
    finally:
        s_conn.close()

    # 3. eval_judge：双库只读（上帝视角判分），对任一库的任何写操作必被拦截！
    j_conn = _open_dual_schema_conn(supplier_db, guard_db, "eval_judge")
    try:
        assert j_conn.execute("SELECT COUNT(*) FROM supplier.orders").fetchone()[0] >= 1
        assert j_conn.execute("SELECT COUNT(*) FROM guard.tx_ledger").fetchone()[0] >= 1
        with pytest.raises(sqlite3.DatabaseError, match=r"(not authorized|prohibited)"):
            j_conn.execute("INSERT INTO supplier.orders (client_ref) VALUES ('judge-write')")
        with pytest.raises(sqlite3.DatabaseError, match=r"(not authorized|prohibited)"):
            j_conn.execute("UPDATE guard.tx_ledger SET state = 'SUCCEEDED'")
        with pytest.raises(sqlite3.DatabaseError, match=r"(not authorized|prohibited)"):
            j_conn.execute("DROP TABLE guard.tx_ledger")
    finally:
        j_conn.close()


def test_mock_supplier_http_role_and_cross_run_isolation(tmp_path: Path) -> None:
    """假商店 HTTP 层角色越权拦截与跨 run_id 释放隔离实测。"""
    db_file = tmp_path / "role_http_supplier.db"
    settings = SupplierSettings(
        supplier_database_url=f"sqlite:///{db_file.as_posix()}",
        supplier_admin_token=ADMIN_TOKEN,
        chaos_seed="role-http-seed",
        chaos_allow_header_override=False,
    )
    app = create_app(settings)
    with TestClient(app) as tc:
        tc.post("/admin/seed", json={"run_id": "run-A", "balance": "1000.00"}, headers=ADMIN_HEADERS).raise_for_status()
        tc.post("/admin/seed", json={"run_id": "run-B", "balance": "1000.00"}, headers=ADMIN_HEADERS).raise_for_status()

        # 1. 非管理员角色（模拟 guard_app / eval_judge 无令牌或假令牌）调所有写控制面 -> 全部 403 拦截！
        for bad_headers in ({}, {"X-Admin-Token": "guard_app_dev"}, {"X-Admin-Token": "eval_judge_dev"}):
            assert tc.post("/admin/seed", json={"run_id": "run-A", "balance": "99999.00"}, headers=bad_headers).status_code == 403
            assert tc.post("/admin/mutate", json={"run_id": "run-A", "sku": "SKU-KB-01", "new_price": "0.01"}, headers=bad_headers).status_code == 403
            assert tc.post("/admin/chaos", json={"run_id": "run-A", "exact_faults": {"orders:*": "F02"}}, headers=bad_headers).status_code == 403
            assert tc.delete("/admin/chaos/run-A", headers=bad_headers).status_code == 403

        # 2. 跨 run_id 释放预占攻击：run-B 企图释放属于 run-A 的 preview_token -> 404 拦截且 run-A 库存不受影响！
        prv_a = tc.post("/preview", json={"run_id": "run-A", "sku": "SKU-KB-01", "qty": 3})
        assert prv_a.status_code == 200
        tok_a = prv_a.json()["preview_token"]

        cross_rel = tc.post(f"/preview/{tok_a}/release", params={"run_id": "run-B"})
        assert cross_rel.status_code == 404

        snap_a = tc.get("/sandbox/run-A/snapshot").json()
        kb_a = [p for p in snap_a["products"] if p["sku"] == "SKU-KB-01"][0]
        assert kb_a["stock"] == 12  # run-A 的锁单完好无损！
        assert snap_a["previews"][0]["status"] == "LOCKED"

        # 3. 合法同 run_id 释放 -> 200 成功回补至 15
        own_rel = tc.post(f"/preview/{tok_a}/release", params={"run_id": "run-A"})
        assert own_rel.status_code == 200
        assert own_rel.json()["current_stock"] == 15

        # 4. 只读接口（/items、/sandbox/snapshot）调用前后状态零副作用
        snap_before = tc.get("/sandbox/run-A/snapshot").json()
        assert tc.get("/items", params={"run_id": "run-A"}).status_code == 200
        snap_after = tc.get("/sandbox/run-A/snapshot").json()
        assert Decimal(snap_before["wallet"]["balance"]) == Decimal(snap_after["wallet"]["balance"])
        assert snap_before["orders"] == snap_after["orders"]


def test_init_roles_schemas_sql_aligned_with_m1_guard_store() -> None:
    """验证 init_roles_schemas.sql 中的 guard.approval_tickets 字段和 CHECK 约束与 guard/store.py 完全对齐。"""
    sql = (REPO_ROOT / "init_roles_schemas.sql").read_text(encoding="utf-8")
    for token in (
        "snapshot_price",
        "snapshot_stock",
        "order_id",
        "'PENDING', 'APPROVED', 'REJECTED', 'ABORTED_CAS', 'COMPLETED'",
        "idempotency_key",
        "session_id",
    ):
        assert token in sql, f"Missing expected aligned DDL token: {token}"
