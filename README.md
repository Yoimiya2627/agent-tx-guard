# agent-tx-guard

**LLM Agent write-operation reliability middleware and deterministic fault evaluation benchmark.**

> Positioned strictly as a production-informed middleware layer between an Agent framework (LangGraph) and external business APIs — enforcing pre-commit gating, idempotency with 504 three-state reconciliation, optimistic-locked HITL approval with live CAS re-verification, and context offloading.

## Current Milestone: Save Point 1 · Step 1

- **Physical Dual-Schema / Three-Role Isolation (`init_roles_schemas.sql` + `docker-compose.yml`)**
  - `supplier_app`: read/write only on `supplier.*` (`products`, `wallets`, `previews`, `orders`).
  - `guard_app`: read/write + `CREATE` only on `guard.*` (`preview_grants`, `tx_ledger`, `approval_tickets`, `offload_blobs` + LangGraph checkpoints). **Zero privileges on `supplier.*`** — all downstream interactions must go over HTTP.
  - `eval_judge`: read-only across both `supplier.*` and `guard.*` for deterministic ledger assertions.
  - `supplier.orders` intentionally uses a **non-unique** index `idx_run_ref(run_id, client_ref)` to simulate legacy non-deduplicating supplier APIs.
- **Deterministic Mock Supplier (`mock_supplier/`, port 8001)**
  - `GET /items?run_id=&q=` (supports `F06` prompt injection, `F07` 50k-char payload)
  - `POST /preview` (locks stock, supports `F01` preview outage)
  - `POST /orders` (non-deduplicating, charges live price, supports `F02` commit-then-504 & `F03` pre-commit-504)
  - `GET /orders/by-ref/{client_ref}?run_id=` (supports `F04` lookup-504)
  - `POST /preview/{token}/release` (idempotent stock release compensation)
  - `POST /admin/mutate`, `POST /admin/seed`, `POST /admin/chaos`, `GET /sandbox/{run_id}/snapshot`
  - Deterministic chaos via `SHA256(seed:task_id:run_idx:call_seq)` (`X-Task-Id`, `X-Run-Idx`, `X-Call-Seq`).
- **Read-Only Ledger Board (`ui/ledger_board.py`)**
  - Pure `httpx` Streamlit dashboard visualizing shelf inventory, wallet balance, active previews, and duplicate `client_ref` alerts.

## Quickstart

### 1. Start PostgreSQL 16 + Redis 7 (Recommended)

```bash
cp .env.example .env
docker compose up -d
```

### 2. Run Mock Supplier (Port 8001)

With PostgreSQL (default from `.env`):

```bash
uvicorn mock_supplier.app:app --host 127.0.0.1 --port 8001 --reload
```

Or zero-Docker local SQLite fallback (file-backed WAL mode):

```powershell
$env:SUPPLIER_DATABASE_URL="sqlite:///./data/supplier_dev.db"
uvicorn mock_supplier.app:app --host 127.0.0.1 --port 8001
```

### 3. Launch Read-Only Ledger Board (Streamlit)

```bash
streamlit run ui/ledger_board.py
```

### 4. Run Tests

```bash
pytest -v
```
