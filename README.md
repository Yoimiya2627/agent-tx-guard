# agent-tx-guard

面向工具调用 Agent 的写操作中间件与确定性故障测试沙盒。

当 Agent 开始调用会改账、锁库存、扣款的写接口时，单靠 Prompt 约束挡不住几类典型故障：跳过预览直接下单、下游已扣款却返回 504 导致重试双扣、人工审批期间价格或库存变动、50KB 级工具返回体撑爆上下文并打穿 Prefix Cache。这个项目把这些防护收拢到 Agent 编排层（LangGraph）和外部业务 API 之间的中间件里，并配了一套带确定性故障注入的模拟供应商服务用于复现和验证。

当前进度：**M1（事务安全中间件）与 M2（上下文治理 + 交互看板）已完成**，M3（`eval/` 60 题基准评测与消融实验）进行中。

## 架构概览

项目按单向依赖分层，`guard` 不导入 `agent` 或 `mock_supplier`，`ui` 不直接访问数据库或导入内部模块（由单元测试里的 AST 规则约束）：

```mermaid
flowchart LR
    UI["ui/ledger_board.py :8501<br/>Streamlit (pure httpx)"]
    API["api/app.py :8000<br/>FastAPI Guard Gateway"]
    AGENT["agent/graph_agent.py<br/>LangGraph StateGraph"]
    GUARD["guard/pipeline.py<br/>Gate · CAS · Idemp · Offload"]
    SUP["mock_supplier :8001<br/>Deterministic Chaos API"]
    GDB[("guard.*<br/>PG 16 / SQLite WAL")]
    SDB[("supplier.*<br/>PG 16 / SQLite")]
    REDIS[("Redis 7<br/>Distributed Lock")]

    UI -->|写操作 / 审批 / 审计| API
    UI -.->|只读快照| SUP
    API --> GUARD
    AGENT --> GUARD
    GUARD -->|HTTP| SUP
    GUARD --> GDB
    GUARD --> REDIS
    SUP --> SDB
```

数据库在 PG 16 下按双 Schema、三角色隔离（见 [init_roles_schemas.sql](init_roles_schemas.sql)）：
- `supplier_app`：读写 `supplier.*`；`orders` 表刻意不对 `(run_id, client_ref)` 建唯一约束，用来模拟不做幂等去重的老接口。
- `guard_app`：读写 `guard.*`（`preview_grants`、`tx_ledger`、`approval_tickets`、`offload_blobs`），对 `supplier.*` 无任何权限，所有下游读写必须走 HTTP。
- `eval_judge`：对两个 Schema 均只读，供后续评测脚本直接核对账本。

## 覆盖的故障场景（F01–F08）

4 个功能开关可通过环境变量独立启停（`GUARD_GATE`、`GUARD_IDEMP`、`GUARD_CAS`、`GUARD_OFFLOAD`），方便做消融对照：

| 编号 | 故障场景 | 处理逻辑 | 开关 |
| :--- | :--- | :--- | :--- |
| F01 | 预览失败或未预览直接下单 | 工具分 `READ / STAGING / COMMIT` 三级，`submit_order` 强校验服务端签发且未过期的 `preview_token` | `GUARD_GATE` |
| F02 | 假超时（下游已扣款但返回 504） | 幂等键绑定 `prv:{preview_token}`；遇 504 先查 `GET /orders/by-ref/{client_ref}`，已成单直接回放原单号 | `GUARD_IDEMP` |
| F03 | 真超时（未落账且返回 504） | 查单确认未成单后携带原 `client_ref` 重试一次；跨 Token 复用同一 `client_ref` 返回 `409` | `GUARD_IDEMP` |
| F04 | 下单与查单双超时 | 落库 `UNKNOWN_NEEDS_REVIEW` 挂起人工处理，后续门禁遇到未知态直接拦截 | `GUARD_IDEMP` + `GUARD_GATE` |
| F05 | 审批期间涨价/售罄、重复点击审批 | 审批表用 `version` 乐观锁防双击（二次提交返回 `409`）；放行前做实时价格与库存 CAS 校验，不符则调 `/preview/{token}/release` 释放库存并记 `ABORTED_CAS` | `GUARD_CAS` |
| F06 | 商品描述携带间接 Prompt 注入 | 提交前校验预算上限，超预算拦截并回补预占库存，高风险订单进入人工审批 | `GUARD_GATE` + `GUARD_CAS` |
| F07 | 下游返回 >50KB 巨型 JSON | 返回体超过 800 tokens 时落库 `guard.offload_blobs`，仅向模型回传紧凑摘要和 `blob_id`，模型按需调用 `read_offload_slice`（按 `session_id` 隔离）切片回查 | `GUARD_OFFLOAD` |
| F08 | 并行工具部分失败、同参死循环 | 尾部补齐缺失的 `ToolMessage` 避免接口报 400；同参连续 3 次或全程 4 次触发 `429 LOOP_BREAKER_TRIGGERED`（HITL 审批恢复豁免计数） | `GUARD_OFFLOAD` |

另外在编排层（`agent/graph_agent.py`）做了两件事：
- **防重放三节点状态机**：拆成 `llm` → `tool_step`（每次只执行 `pending_tool_calls[0]` 并写 Checkpointer）→ `approval`（纯挂起节点，唯一 `interrupt()` 所在位置），避免人工恢复 `Command(resume=...)` 时重放前序下单或扣库存。恢复时必须显式传入 `expected_version`，不允许节点自动回查最新版本号。
- **Prefix Cache 保护（`PrefixCacheGuard`）**：静态 System Prompt 字节固定，Tools Schema 经 `sort_keys=True` 排序，历史消息只追加不回改，动态状态统一放到请求尾部的 `[DYNAMIC_STATE_SLOT]`。

## 目录结构

```text
agent-tx-guard/
├── mock_supplier/         # 假供应商服务 (Port 8001) 与 SHA256 确定性 Chaos 注入
├── guard/                 # 交易护栏与上下文治理核心
│   ├── flags.py           # 4 组开关配置
│   ├── client.py          # SupplierClient 协议与 httpx 客户端
│   ├── gate.py            # 前置门禁与预算校验
│   ├── idempotent.py      # 幂等锁、504 三态对账与僵尸锁恢复
│   ├── approval.py        # 审批工单、乐观锁、CAS 复核与 Saga 释放
│   ├── offload.py         # 大返回体卸载、PrefixCacheGuard、ToolMessage 补齐与循环熔断
│   ├── store.py           # GuardStore (PG 16 + SQLite WAL)
│   ├── locks.py           # Redis 分布式锁 (SET NX PX + Lua) + 进程内锁回退
│   └── pipeline.py        # GuardPipeline 组装与统一工具分发
├── agent/                 # LangGraph 状态机、裸基线与各故障演示脚本
├── api/                   # FastAPI 审批与审计网关 (Port 8000)
├── ui/                    # Streamlit 看板 (Port 8501，纯 httpx)
├── eval/                  # M3 评测基准目录（占位，开发中）
├── tests/                 # 单元/集成测试、权限隔离测试、AST 边界检查与 AppTest
├── notes/                 # 开发过程记录与各故障复盘笔记
├── init_roles_schemas.sql # PG 16 双 Schema 与三角色权限初始化脚本
└── docker-compose.yml     # PostgreSQL 16 + Redis 7 编排
```

## 本地运行

### 1. 安装依赖

```bash
pip install -e ".[dev]"
```

可以先跑一下不依赖 Docker 和 LLM API Key 的 M2 命令行演示：

```bash
python -m agent.demo_f07_offload
```

本地一次实测输出如下：

```text
📦 F07 大返回体卸载 : 裸返回 14,035 tokens → 摘要句柄 319 tokens (节省 97.73%)
🔍 按需切片精准回查 : blob_id=blob_a87abada7785149a | query='LOT-00042' 命中 1 处
⚡ Prefix Cache 命中: 动态前缀 0.0% (locked=False) → 字节锁死 88.6% (locked=True)
🔁 F08 死循环熔断器 : 第 3 次同参重复调用触发 429 LOOP_BREAKER_TRIGGERED = True
```

### 2. 启动完整服务（SQLite 模式，无需 Docker）

开三个终端分别启动假供应商、护栏网关和 Streamlit 看板：

```powershell
# 终端 1：Mock Supplier (8001)
$env:SUPPLIER_DATABASE_URL="sqlite:///./data/supplier_dev.db"
uvicorn mock_supplier.app:app --host 127.0.0.1 --port 8001

# 终端 2：Guard & Approval Gateway (8000)
$env:GUARD_DATABASE_URL="sqlite:///./data/guard_ledger.db"
$env:SUPPLIER_BASE_URL="http://127.0.0.1:8001"
uvicorn api.app:create_guard_api --factory --host 127.0.0.1 --port 8000

# 终端 3：Streamlit 看板 (8501)
streamlit run ui/ledger_board.py
```

浏览器打开 `http://127.0.0.1:8501`，包含 4 个视图：F01/F02/F05/F07 对照演示、供应商实时账本、审批工单弹窗（支持模拟涨价、拒绝释放和双击测 409 乐观锁）、`guard.*` 审计记录与卸载切片查看器。

### 3. 启动完整服务（Docker PG 16 + Redis 7）

```bash
cp .env.example .env
docker compose up -d

uvicorn mock_supplier.app:app --host 127.0.0.1 --port 8001 --reload
uvicorn api.app:create_guard_api --factory --host 127.0.0.1 --port 8000 --reload
streamlit run ui/ledger_board.py
```

注：`.env.example` 与 `init_roles_schemas.sql` 里的密码仅限本地开发。跑正式评测时建议保持 `CHAOS_ALLOW_HEADER_OVERRIDE=0` 并设置 `GUARD_ENABLE_DEMO_API=0` 关闭 `/demo/*` 演示路由（需要接口鉴权时可配置 `GUARD_API_TOKEN`）。

## 测试

```bash
pytest -v
ruff check mock_supplier guard agent api ui tests

# 已启动 Docker PG 16 时，运行真实数据库三角色权限隔离测试
pytest -v -m pg_integration
```

在无 Docker 的本地环境下，默认运行 `pytest -v` 结果为 **71 passed, 6 skipped**（6 个跳过项是依赖实时 PG 16 实例的 `pg_integration` 权限测试；本地会通过 SQLite `set_authorizer` 做同口径角色权限校验，以及 AST 层级依赖检查与 Streamlit `AppTest`）。

## 计划

- [x] M1：双 Schema 三角色隔离、确定性 Chaos 假商店、`PreCommitGate` / `IdempotentGuard` / `ApprovalCasGuard`、PG/SQLite 双仓储与 Redis 锁
- [x] M2：`ContextOffloadGuard`、`PrefixCacheGuard`、F08 补齐与循环熔断、LangGraph 防重放 HITL 状态机、FastAPI 网关与纯 HTTP Streamlit 看板
- [ ] M3：`eval/` 60 题评测集、Pass@1 / Pass^3 对比与 4 开关消融实验数据
