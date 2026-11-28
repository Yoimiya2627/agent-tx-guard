-- =============================================================================
-- agent-tx-guard: PostgreSQL 16 Three-Role + Dual-Schema Physical Isolation DDL
-- =============================================================================
-- Anti-cheating architecture boundary:
--   1. supplier_app : R/W ONLY on supplier.* (zero access to guard.*)
--   2. guard_app    : R/W + CREATE ONLY on guard.* (zero access to supplier.*;
--                     must interact with mock_supplier strictly over HTTP!)
--   3. eval_judge   : Read-only (SELECT) on BOTH supplier.* and guard.*
-- =============================================================================

-- 1. Create isolated login roles (idempotent)
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'supplier_app') THEN
        CREATE ROLE supplier_app LOGIN PASSWORD 'supplier_app_dev';
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'guard_app') THEN
        CREATE ROLE guard_app LOGIN PASSWORD 'guard_app_dev';
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'eval_judge') THEN
        CREATE ROLE eval_judge LOGIN PASSWORD 'eval_judge_dev';
    END IF;
END
$$;

-- 2. Lock down default PUBLIC privileges on current database and public schema
DO $$
BEGIN
    EXECUTE format('REVOKE ALL ON DATABASE %I FROM PUBLIC', current_database());
    EXECUTE format(
        'GRANT CONNECT ON DATABASE %I TO supplier_app, guard_app, eval_judge',
        current_database()
    );
END
$$;

REVOKE ALL ON SCHEMA public FROM PUBLIC;

-- 3. Create physically isolated schemas & pin per-role search_path
CREATE SCHEMA IF NOT EXISTS supplier;
CREATE SCHEMA IF NOT EXISTS guard;

REVOKE ALL ON SCHEMA supplier FROM PUBLIC;
REVOKE ALL ON SCHEMA guard FROM PUBLIC;

-- Pin guard_app search_path so LangGraph AsyncPostgresSaver creates checkpoint tables in guard.*
ALTER ROLE supplier_app SET search_path = supplier;
ALTER ROLE guard_app SET search_path = guard;
ALTER ROLE eval_judge SET search_path = supplier, guard;

-- =============================================================================
-- 4. supplier.* Schema (Mock Supplier Sandbox - isolated by run_id)
-- =============================================================================

CREATE TABLE IF NOT EXISTS supplier.products (
    run_id      VARCHAR(64)    NOT NULL,
    sku         VARCHAR(32)    NOT NULL,
    name        TEXT           NOT NULL,
    price       NUMERIC(10, 2) NOT NULL CHECK (price >= 0),
    stock       INT            NOT NULL CHECK (stock >= 0),
    description TEXT           NOT NULL DEFAULT '',
    updated_at  TIMESTAMPTZ    NOT NULL DEFAULT NOW(),
    PRIMARY KEY (run_id, sku)
);

CREATE TABLE IF NOT EXISTS supplier.wallets (
    run_id     VARCHAR(64)    PRIMARY KEY,
    balance    NUMERIC(12, 2) NOT NULL CHECK (balance >= 0),
    updated_at TIMESTAMPTZ    NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS supplier.previews (
    preview_token VARCHAR(64)    PRIMARY KEY,
    run_id        VARCHAR(64)    NOT NULL,
    sku           VARCHAR(32)    NOT NULL,
    qty           INT            NOT NULL CHECK (qty > 0),
    quoted_price  NUMERIC(10, 2) NOT NULL CHECK (quoted_price >= 0),
    status        VARCHAR(16)    NOT NULL CHECK (status IN ('LOCKED', 'USED', 'RELEASED')),
    expires_at    TIMESTAMPTZ    NOT NULL,
    created_at    TIMESTAMPTZ    NOT NULL DEFAULT NOW(),
    FOREIGN KEY (run_id, sku) REFERENCES supplier.products (run_id, sku)
);

CREATE INDEX IF NOT EXISTS idx_previews_run_status
    ON supplier.previews (run_id, status);

CREATE TABLE IF NOT EXISTS supplier.orders (
    order_id      BIGSERIAL      PRIMARY KEY,
    run_id        VARCHAR(64)    NOT NULL,
    client_ref    VARCHAR(64)    NOT NULL,
    preview_token VARCHAR(64),
    sku           VARCHAR(32)    NOT NULL,
    qty           INT            NOT NULL CHECK (qty > 0),
    unit_price    NUMERIC(10, 2) NOT NULL CHECK (unit_price >= 0),
    total_amount  NUMERIC(12, 2) NOT NULL CHECK (total_amount >= 0),
    created_at    TIMESTAMPTZ    NOT NULL DEFAULT NOW()
);

-- INTENTIONALLY NON-UNIQUE index on (run_id, client_ref):
-- Simulates legacy downstream supplier APIs that record client_ref for lookup
-- but do NOT enforce deduplication. Preventing double-spend is guard's job.
CREATE INDEX IF NOT EXISTS idx_run_ref
    ON supplier.orders (run_id, client_ref);

-- =============================================================================
-- 5. guard.* Schema (Middleware Ledger, Grants, HITL Tickets, Offload Blobs)
-- =============================================================================

CREATE TABLE IF NOT EXISTS guard.preview_grants (
    preview_token  VARCHAR(64)    PRIMARY KEY,
    session_id     VARCHAR(64)    NOT NULL,
    sku            VARCHAR(32)    NOT NULL,
    qty            INT            NOT NULL CHECK (qty > 0),
    snapshot_price NUMERIC(10, 2) NOT NULL CHECK (snapshot_price >= 0),
    snapshot_stock INT            NOT NULL CHECK (snapshot_stock >= 0),
    status         VARCHAR(16)    NOT NULL CHECK (status IN ('ISSUED', 'CONSUMED', 'INVALIDATED')),
    expires_at     TIMESTAMPTZ    NOT NULL,
    created_at     TIMESTAMPTZ    NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_preview_grants_session
    ON guard.preview_grants (session_id);

CREATE TABLE IF NOT EXISTS guard.tx_ledger (
    idempotency_key   VARCHAR(64) PRIMARY KEY,
    session_id        VARCHAR(64) NOT NULL,
    client_ref        VARCHAR(64) UNIQUE NOT NULL,
    state             VARCHAR(24) NOT NULL CHECK (
        state IN (
            'IN_FLIGHT',
            'SUCCEEDED',
            'FAILED_RETRYABLE',
            'UNKNOWN_NEEDS_REVIEW',
            'ABORTED_CAS'
        )
    ),
    version           INT         NOT NULL DEFAULT 1,
    response_snapshot JSONB,
    created_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_tx_ledger_session
    ON guard.tx_ledger (session_id);

CREATE TABLE IF NOT EXISTS guard.approval_tickets (
    ticket_id          VARCHAR(64)    PRIMARY KEY,
    session_id         VARCHAR(64)    NOT NULL DEFAULT 'default',
    run_id             VARCHAR(64)    NOT NULL DEFAULT 'demo',
    idempotency_key    VARCHAR(64)    NOT NULL,
    preview_token      VARCHAR(64),
    sku                VARCHAR(32)    NOT NULL DEFAULT '',
    qty                INT            NOT NULL DEFAULT 1 CHECK (qty > 0),
    approved_max_price NUMERIC(10, 2) NOT NULL CHECK (approved_max_price >= 0),
    snapshot_stock     INT            CHECK (snapshot_stock IS NULL OR snapshot_stock >= 0),
    order_id           BIGINT,
    status             VARCHAR(16)    NOT NULL CHECK (
        status IN ('PENDING', 'APPROVED', 'REJECTED', 'ABORTED_CAS', 'COMPLETED')
    ),
    version            INT            NOT NULL DEFAULT 1,
    created_at         TIMESTAMPTZ    NOT NULL DEFAULT NOW(),
    updated_at         TIMESTAMPTZ    NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_approval_tickets_session_status
    ON guard.approval_tickets (session_id, status);

CREATE TABLE IF NOT EXISTS guard.offload_blobs (
    blob_id     VARCHAR(64) PRIMARY KEY,
    session_id  VARCHAR(64) NOT NULL,
    tool_name   VARCHAR(64) NOT NULL,
    raw_payload JSONB       NOT NULL,
    token_count INT         NOT NULL CHECK (token_count >= 0),
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_offload_blobs_session
    ON guard.offload_blobs (session_id);

-- =============================================================================
-- 6. Strict Least-Privilege Role Grants
-- =============================================================================

-- supplier_app: ONLY supplier.*
GRANT USAGE ON SCHEMA supplier TO supplier_app;
GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA supplier TO supplier_app;
GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA supplier TO supplier_app;
REVOKE ALL ON SCHEMA guard FROM supplier_app;

-- guard_app: ONLY guard.* (+ CREATE so LangGraph AsyncPostgresSaver can create checkpoint tables)
GRANT USAGE, CREATE ON SCHEMA guard TO guard_app;
GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA guard TO guard_app;
GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA guard TO guard_app;
REVOKE ALL ON SCHEMA supplier FROM guard_app;

-- eval_judge: Read-only across BOTH schemas (including future tables created by guard_app)
GRANT USAGE ON SCHEMA supplier, guard TO eval_judge;
GRANT SELECT ON ALL TABLES IN SCHEMA supplier TO eval_judge;
GRANT SELECT ON ALL TABLES IN SCHEMA guard TO eval_judge;

ALTER DEFAULT PRIVILEGES IN SCHEMA supplier
    GRANT SELECT ON TABLES TO eval_judge;
ALTER DEFAULT PRIVILEGES IN SCHEMA guard
    GRANT SELECT ON TABLES TO eval_judge;
ALTER DEFAULT PRIVILEGES FOR ROLE guard_app IN SCHEMA guard
    GRANT SELECT ON TABLES TO eval_judge;

-- =============================================================================
-- 7. Seed default 'demo' run_id so Step 1 ledger UI has immediate data
-- =============================================================================

INSERT INTO supplier.wallets (run_id, balance)
VALUES ('demo', 1000.00)
ON CONFLICT (run_id) DO NOTHING;

INSERT INTO supplier.products (run_id, sku, name, price, stock, description)
VALUES
    ('demo', 'SKU-KB-01', 'Mechanical Keyboard 75%', 120.00, 15, 'Hot-swappable tactile switches, aluminum frame.'),
    ('demo', 'SKU-MS-02', 'Ergonomic Wireless Mouse', 45.00, 30, 'Dual-mode 2.4G/BT mouse, 16000 DPI sensor.'),
    ('demo', 'SKU-MN-03', '27-inch 4K IPS Monitor', 380.00, 8, 'USB-C 65W PD, 99% sRGB factory calibrated.'),
    ('demo', 'SKU-HD-04', 'Noise-Canceling Headset', 95.00, 20, 'ANC over-ear headset with boom mic for meetings.')
ON CONFLICT (run_id, sku) DO NOTHING;
