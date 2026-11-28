# agent-tx-guard

**LLM Agent write-operation reliability middleware and deterministic fault evaluation benchmark.**

> Positioned strictly as a production-informed middleware layer between an Agent framework (LangGraph) and external business APIs — enforcing pre-commit gating, idempotency with 504 three-state reconciliation, optimistic-locked HITL approval with live CAS re-verification, and context offloading.

## Current Milestone: M2 Complete (Core Transaction Middleware + Context Governance + 15s Demo Board)

### 1. Physical Dual-Schema / Three-Role Isolation (`init_roles_schemas.sql` + `docker-compose.yml`)
- `supplier_app`: read/write only on `supplier.*` (`products`, `wallets`, `previews`, `orders`).
- `guard_app`: read/write + `CREATE` only on `guard.*` (`preview_grants`, `tx_ledger`, `approval_tickets`, `offload_blobs` + LangGraph checkpoints). **Zero privileges on `supplier.*`** — all downstream interactions strictly traverse HTTP (`guard/client.py`).
- `eval_judge`: read-only across both `supplier.*` and `guard.*` for deterministic ledger assertions.
- `supplier.orders` intentionally uses a **non-unique** index `idx_run_ref(run_id, client_ref)` to simulate legacy non-deduplicating supplier APIs.
- *Note: Default passwords in `init_roles_schemas.sql` and `.env.example` are for local development sandboxes only; `.env` is loaded relative to the working directory.*

### 2. Deterministic Mock Supplier (`mock_supplier/`, port 8001)
- `GET /items?run_id=&q=` (supports `F06` prompt injection, `F07` >50 KiB payload)
- `POST /preview` (locks stock, supports `F01` preview outage)
- `POST /orders` (non-deduplicating, charges live price, supports `F02` commit-then-504 & `F03` pre-commit-504)
- `GET /orders/by-ref/{client_ref}?run_id=` (supports `F04` lookup-504)
- `POST /preview/{token}/release?run_id=` (idempotent stock release compensation with `run_id` isolation)
- Admin control plane (`X-Admin-Token` required via `SUPPLIER_ADMIN_TOKEN`): `POST /admin/mutate`, `POST /admin/seed`, `POST/GET/DELETE /admin/chaos`
- Read-only snapshot (`REPEATABLE READ READ ONLY` on PG): `GET /sandbox/{run_id}/snapshot`
- Deterministic chaos via `SHA256(seed:task_id:run_idx:call_seq)` (`X-Task-Id`, `X-Run-Idx`, `X-Call-Seq`); evaluator `/admin/chaos` policies strictly override client headers (`CHAOS_ALLOW_HEADER_OVERRIDE=0` by default).

### 3. Deterministic Write-Operation Middleware (`guard/`)
Strictly unidirectional (`guard` never imports `agent` or `mock_supplier`):
- `guard/client.py`: `SupplierClient` protocol + thread-safe `HttpSupplierClient` mapping `httpx.TimeoutException`/`RequestError` into structured uncertain-timeout responses.
- `guard/flags.py`: 4 independent switches (`GUARD_GATE`, `GUARD_IDEMP`, `GUARD_CAS`, `GUARD_OFFLOAD`) for A/B & ablation experiments.
- `guard/gate.py`: `READ | STAGING | COMMIT` classification, `preview_grants` whitelist, 6 pre-commit checks, `UNKNOWN_NEEDS_REVIEW` priority blocking, and budget-cap stock release compensation.
- `guard/idempotent.py`: `prv:{preview_token}` idempotency binding, exact `preview_token + sku + qty` 504 reconciliation (F02/F03/F04), `409 CLIENT_REF_REUSED` cross-token collision guard, and stale `IN_FLIGHT` crash self-healing.
- `guard/approval.py`: decoupled `ticket_id` (`approval_id`) vs downstream `order_id`, SQL `version` optimistic locking against double-click approval, human rejection Saga stock release, fail-closed live price + stock/sold-out CAS re-verification, `release_preview` result verification, and `ABORTED_CAS` persistence into `tx_ledger`.
- `guard/store.py`: unified `GuardStore` protocol with `PostgresGuardStore` (`guard.*`) + zero-Docker `SqliteGuardStore` WAL fallback, 100% schema-aligned with `init_roles_schemas.sql`.
- `guard/locks.py`: `RedisDistributedLockBackend` (`SET NX PX` + atomic Lua compare-and-delete) + `InProcessLockBackend` fallback.
- `guard/offload.py`: M2 context governance middleware — `ContextOffloadGuard` (>800 tokens auto-offload to `guard.offload_blobs` with compact structured summary & session-isolated `read_offload_slice`), `PrefixCacheGuard` (byte-locked static System Prompt & canonicalized Tools Schema with postfixed `[DYNAMIC_STATE_SLOT]` + LCP hit-ratio telemetry), `ensure_tool_messages_complete` (F08 parallel partial-failure repair), and `ToolLoopBreaker` (F08 same-arg dead-loop breaker).
- `guard/pipeline.py`: `GuardPipeline` assembling `offload <-> gate -> cas -> idemp -> tools` with unified tool dispatch (`list_items`, `preview_order`, `submit_order`, `lookup_order_by_ref`, `read_offload_slice`) and HITL ticket APIs.

### 4. LangGraph Orchestration, Gateway API & 15-Second Demo Board (`agent/`, `api/`, `ui/`)
- `agent/graph_agent.py`: `LangGraph StateGraph` with Checkpointer, `GuardFlags.from_env()`, thread-scoped `PrefixCacheGuard` & `ToolLoopBreaker`, guaranteed `ToolMessage` completion on parallel tool errors, and non-blocking HITL `interrupt` / `Command(resume=...)`.
- `api/app.py`: FastAPI guard & approval gateway (port 8000) exposing `/approvals`, `/approvals/{ticket_id}/decide`, `/tx/{idempotency_key}`, `/audit/overview`, `/offload/blobs`, `/offload/blobs/{blob_id}`, read-only `/sandbox/{run_id}/snapshot` proxy, and `demo*`-isolated `/demo/*` 15-second walkthrough endpoints (disable via `GUARD_ENABLE_DEMO_API=0` in eval).
- `ui/ledger_board.py`: pure `httpx` Streamlit dashboard (zero DB/internal imports) featuring 4 tabs — 15-second red/green walkthrough (F01/F02/F05/F07), live mock-supplier ledger, interactive HITL `@st.dialog` approval modal (with live F05 price-hike simulation & optimistic-lock 409 double-click test), and `guard.*` audit ledger + `offload_blobs` slice explorer.
- `agent/demo_f07_offload.py`: zero-API-key CLI benchmark demonstrating F07 52KB offloading (>98% token reduction), Prefix Cache byte-lock hit ratio, and F08 dead-loop breaking.

## Quickstart

### 1. Install Package & Start PostgreSQL 16 + Redis 7 (Recommended)

```bash
cp .env.example .env
pip install -e ".[dev]"
docker compose up -d
```

### 2. Run Mock Supplier (Port 8001) & Guard API (Port 8000)

With PostgreSQL (default from `.env`):

```bash
uvicorn mock_supplier.app:app --host 127.0.0.1 --port 8001 --reload
uvicorn api.app:create_guard_api --factory --host 127.0.0.1 --port 8000 --reload
```

Or zero-Docker local SQLite fallback (file-backed WAL mode):

```powershell
$env:SUPPLIER_DATABASE_URL="sqlite:///./data/supplier_dev.db"
$env:GUARD_DATABASE_URL="sqlite:///./data/guard_ledger.db"
uvicorn mock_supplier.app:app --host 127.0.0.1 --port 8001
```

### 3. Launch Read-Only Ledger Board (Streamlit)

```bash
streamlit run ui/ledger_board.py
```

### 4. Run Tests & Lint

```bash
pytest -v
ruff check mock_supplier guard agent api ui tests
# Real PG 16 role-isolation integration tests (auto-skips if local PG 16 is not running):
pytest -v -m pg_integration
```

> **Verification Scope Note**: Local unit/integration tests fully verify the SQLite WAL backend, FastAPI endpoints, LangGraph replay-safe HITL `interrupt`/`Command` flow, AST unidirectional layer boundaries, and C-level SQLite `set_authorizer` 3-role simulation. `PostgresGuardStore` and `RedisDistributedLockBackend` are verified via contract/mock tests in zero-Docker environments; run `docker compose up -d && pip install -e ".[dev]" && pytest -v -m pg_integration` in a Docker-enabled host to exercise live PostgreSQL 16 `GRANT/REVOKE` isolation and Redis 7 locking before final M3 release.
