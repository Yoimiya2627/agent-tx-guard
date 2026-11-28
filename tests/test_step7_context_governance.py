"""Step 7 / M2 自动化测试套件：上下文卸载、Prefix Cache 字节级保护、F08 防护、网关与看板（tests/test_step7_context_governance.py）。

覆盖 SPEC.md §二.4 & §三（F07/F08）与 M2 全量交付契约：
1. F07 52KB 巨型 JSON 卸载红绿灯对照（GUARD_OFFLOAD=0 撑爆 vs GUARD_OFFLOAD=1 落库 guard.offload_blobs 瘦身 >96%）；
2. 进程崩溃重启持久化回查（SqliteGuardStore WAL 跨进程 read_offload_slice 偏移分页与关键词检索）；
3. 小返回体零开销直放、大批量订单/超大目录自适应摘要预算封顶、跨 session_id 隔离与切片限流；
4. CAS 实时复核抗 F07 干扰验证（即使 /items 返 52KB，内部 CAS 查价仍 100% 正常工作）；
5. PostgresGuardStore offload_blobs 与审计列表 SQL 契约（严禁触碰 supplier.*，对齐 init_roles_schemas.sql）；
6. Prefix Cache 红绿灯实测（动态 System Prompt 缓存崩塌 vs 静态前缀字节锁死 + 后置动态槽高命中）；
7. F08 并行工具部分失败 ToolMessage 自动补齐 + 同参死循环熔断（429）+ 多 thread_id 与 HITL 恢复零误杀；
8. Guard Gateway M2 审计/卸载/15秒演示接口全链路 E2E + 防作弊隔离（禁止非 demo* run_id、可禁用、Token 鉴权）；
9. Streamlit 演示看板（ui/ledger_board.py）真实无头 AppTest 渲染与交互验证（离线降级 + 在线全量双模式）。
"""

from __future__ import annotations

import json
from contextlib import contextmanager
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any

import httpx
import pytest
from fastapi.testclient import TestClient

from agent.graph_agent import Command, build_procurement_graph
from agent.naive_agent import SYSTEM_PROMPT, TOOL_SCHEMAS
from agent.tools import SupplierTools
from api.app import create_guard_api
from guard.flags import GuardFlags
from guard.gate import TOOL_RISK_LEVEL
from guard.offload import (
    ContextOffloadGuard,
    PrefixCacheGuard,
    ToolLoopBreaker,
    canonicalize_tools_schema,
    ensure_tool_messages_complete,
    estimate_tokens,
)
from guard.pipeline import GuardPipeline
from guard.store import PostgresGuardStore, SqliteGuardStore
from mock_supplier.app import create_app
from mock_supplier.config import SupplierSettings

ADMIN_TOKEN = "step7-admin-token"
ADMIN_HEADERS = {"X-Admin-Token": ADMIN_TOKEN}


@pytest.fixture()
def sandbox(tmp_path: Path):
    db_file = tmp_path / "step7_supplier.db"
    settings = SupplierSettings(
        supplier_database_url=f"sqlite:///{db_file.as_posix()}",
        supplier_admin_token=ADMIN_TOKEN,
        chaos_seed="step7-unit-seed",
        chaos_allow_header_override=False,
    )
    app = create_app(settings)
    with TestClient(app) as tc:
        yield tc


def _seed(tc: TestClient, run_id: str, balance: str = "1000.00", products: list[dict] | None = None) -> None:
    payload: dict[str, Any] = {"run_id": run_id, "balance": balance}
    if products is not None:
        payload["products"] = products
    tc.post("/admin/seed", json=payload, headers=ADMIN_HEADERS).raise_for_status()


def _set_chaos(tc: TestClient, run_id: str, exact_faults: dict[str, str]) -> None:
    tc.post(
        "/admin/chaos",
        json={"run_id": run_id, "exact_faults": exact_faults},
        headers=ADMIN_HEADERS,
    ).raise_for_status()


# =============================================================================
# 1. F07 大返回体卸载摘要化 + 磁盘持久化重启回查 + 边界隔离
# =============================================================================


def test_f07_52kb_offload_red_vs_green_and_restart_slice_persistence(
    sandbox: TestClient, tmp_path: Path
) -> None:
    """核心红绿灯：F07 52KB 返回体在 GUARD_OFFLOAD=0 下撑爆上下文，在 GUARD_OFFLOAD=1 下落库瘦身 >96% 并支持重启切片回查。"""
    _seed(sandbox, "run-f07")
    _set_chaos(sandbox, "run-f07", {"items:*": "F07"})

    # 红灯组（GUARD_OFFLOAD=0）：原始 52KB 直接灌入上下文
    tools_red = SupplierTools(run_id="run-f07", client=sandbox)
    pipe_red = GuardPipeline(tools_red, flags=GuardFlags(gate=True, idemp=True, cas=True, offload=False))
    raw_res = pipe_red.dispatch("list_items", {})
    assert raw_res["ok"] is True
    assert "offloaded" not in raw_res
    raw_tokens = estimate_tokens(raw_res)
    assert raw_tokens > 12_000

    # 绿灯组（GUARD_OFFLOAD=1 + SQLite WAL 持久化）
    guard_db = tmp_path / "f07_guard.db"
    store1 = SqliteGuardStore(guard_db, session_id="sess-f07")
    tools_green = SupplierTools(run_id="run-f07", client=sandbox)
    pipe_green = GuardPipeline(tools_green, flags=GuardFlags.all_on(), store=store1)
    offloaded_res = pipe_green.dispatch("list_items", {})
    store1.close()

    assert offloaded_res["ok"] is True
    assert offloaded_res["offloaded"] is True
    blob_id = offloaded_res["blob_id"]
    assert blob_id.startswith("blob_")
    assert offloaded_res["original_tokens"] > 12_000
    assert offloaded_res["summary_tokens"] < 450
    assert offloaded_res["saved_tokens"] > 11_000
    assert estimate_tokens(offloaded_res) < 800

    # 关键业务摘要信息完整保留（Agent 无需回读 52KB 即可拿到 SKU/价格/库存）
    # 注意：mock_supplier 按 sku ASC 排序，items[0] 为 SKU-HD-04（触发 F07 52KB 膨胀）
    summary = offloaded_res["summary"]
    assert summary["kind"] == "catalog_items"
    assert summary["total_items"] == 4
    hd_entry = next(item for item in summary["items"] if item["sku"] == "SKU-HD-04")
    assert hd_entry["description_truncated"] is True
    assert hd_entry["description_chars"] > 50_000
    kb_entry = next(item for item in summary["items"] if item["sku"] == "SKU-KB-01")
    assert Decimal(str(kb_entry["price"])) == Decimal("120.00")
    assert kb_entry["stock"] == 15

    # 进程重启后从 SQLite WAL 按 blob_id 受控切片回查（关键词检索 + 偏移量分页）
    store2 = SqliteGuardStore(guard_db, session_id="sess-f07")
    try:
        pipe_restart = GuardPipeline(tools_green, flags=GuardFlags.all_on(), store=store2)
        assert TOOL_RISK_LEVEL["read_offload_slice"] == "READ"

        # 关键词精准检索 LOT-00042
        q_res = pipe_restart.dispatch(
            "read_offload_slice",
            {"blob_id": blob_id, "query": "LOT-00042", "limit": 500},
        )
        assert q_res["ok"] is True
        assert q_res["data"]["match_count"] >= 1
        assert "LOT-00042" in q_res["data"]["matches"][0]["snippet"]

        # 偏移分页回读 + 超大 limit 强制限流防再次撑爆
        p_res = pipe_restart.dispatch(
            "read_offload_slice",
            {"blob_id": blob_id, "offset": 0, "limit": 999_999},
        )
        assert p_res["ok"] is True
        assert p_res["data"]["limit"] == 2000  # clamped to max_slice_chars
        assert p_res["data"]["returned_chars"] == 2000
        assert p_res["data"]["has_more"] is True
        assert p_res["data"]["next_offset"] == 2000

        # 跨 session_id 隔离：其他会话禁止串读该 blob_id！
        other_guard = ContextOffloadGuard(store=store2, session_id="sess-attacker")
        denied = other_guard.read_slice(blob_id, offset=0, limit=200)
        assert denied["ok"] is False
        assert denied["status_code"] == 404
        assert denied["error"]["code"] == "BLOB_NOT_FOUND"
    finally:
        store2.close()


def test_small_payload_passthrough_and_huge_batch_adaptive_summary_cap(
    sandbox: TestClient,
) -> None:
    """小返回体 (<800 tokens) 零改动直放；超大商品目录/批量订单均自动卸载且摘要严格低于阈值。"""
    _seed(sandbox, "run-small")
    tools = SupplierTools(run_id="run-small", client=sandbox)
    pipe = GuardPipeline(tools, flags=GuardFlags.all_on())

    # 1. 正常 4 件商品 (< 800 tokens) 原样透传
    small = pipe.dispatch("list_items", {})
    assert small["ok"] is True
    assert "offloaded" not in small
    assert isinstance(small["data"], list) and len(small["data"]) == 4

    # 2. 模拟超大批量订单详情（150 笔订单 > 800 tokens）-> 自动卸载且摘要封顶
    guard = ContextOffloadGuard(token_threshold=800, max_summary_tokens=450)
    huge_orders = {
        "ok": True,
        "status_code": 200,
        "data": {
            "exists": True,
            "count": 150,
            "orders": [
                {
                    "order_id": i,
                    "client_ref": f"batch-order-{i:04d}",
                    "sku": "SKU-KB-01",
                    "qty": 1,
                    "unit_price": "120.00",
                    "total_amount": "120.00",
                    "preview_token": f"prv_{i:06d}",
                    "audit_notes": "extended supplier batch fulfillment payload " * 3,
                }
                for i in range(1, 151)
            ],
        },
    }
    env = guard.maybe_offload("lookup_order_by_ref", huge_orders)
    assert env["offloaded"] is True
    assert env["summary"]["kind"] == "order_batch"
    assert env["summary"]["total_orders"] == 150
    assert estimate_tokens(env) < 800

    # 3. 边界参数校验（负 offset / 空 blob_id / 禁用 offload）
    assert guard.read_slice(env["blob_id"], offset=-1)["status_code"] == 400
    assert guard.read_slice("")["status_code"] == 400
    pipe_off = GuardPipeline(tools, flags=GuardFlags.all_off())
    assert pipe_off.dispatch("read_offload_slice", {"blob_id": env["blob_id"]})["status_code"] == 400


def test_cas_live_price_check_survives_f07_bloated_items(sandbox: TestClient) -> None:
    """即使供应商 /items 持续注入 F07 52KB 膨胀包，CAS 内部实时复核与正常下单仍 100% 稳定工作！"""
    _seed(sandbox, "run-f07-cas")
    _set_chaos(sandbox, "run-f07-cas", {"items:*": "F07"})
    tools = SupplierTools(run_id="run-f07-cas", client=sandbox)
    pipe = GuardPipeline(tools, flags=GuardFlags.all_on())

    # 1. Agent 逛货架收到紧凑卸载摘要
    catalog = pipe.dispatch("list_items", {})
    assert catalog["offloaded"] is True

    # 2. Agent 用摘要里的 SKU-KB-01 预占并下单 -> CAS 内部查价直接走 SupplierClient，正常放行！
    prv = pipe.dispatch("preview_order", {"sku": "SKU-KB-01", "qty": 1})
    assert prv["ok"] is True
    tok = prv["data"]["preview_token"]

    sub = pipe.dispatch(
        "submit_order",
        {"sku": "SKU-KB-01", "qty": 1, "client_ref": "ref-f07-ok", "preview_token": tok},
    )
    assert sub["ok"] is True
    assert Decimal(sub["data"]["total_amount"]) == Decimal("120.00")


def test_postgres_guard_store_offload_and_audit_sql_strictly_guard_schema() -> None:
    """无 Docker 环境下验证 PostgresGuardStore 的 offload_blobs 与审计查询 100% 仅访问 guard.*。"""
    executed: list[str] = []

    class FakeResult:
        def __init__(self, rows: list[dict[str, Any]]) -> None:
            self._rows = rows

        def fetchone(self) -> dict[str, Any] | None:
            return self._rows[0] if self._rows else None

        def fetchall(self) -> list[dict[str, Any]]:
            return list(self._rows)

    now = datetime.now(timezone.utc)
    blob_row = {
        "blob_id": "blob_pg_01",
        "session_id": "s-pg",
        "tool_name": "list_items",
        "raw_payload": {"ok": True, "data": [{"sku": "SKU-KB-01"}]},
        "token_count": 14000,
        "payload_bytes": 52400,
        "created_at": now,
    }
    responses: list[list[dict[str, Any]]] = [
        [],          # save_offload_blob
        [blob_row],  # get_offload_blob
        [blob_row],  # list_offload_blobs
        [],          # list_txs
        [],          # list_grants
        [],          # list_tickets
    ]

    class FakeConn:
        @contextmanager
        def transaction(self):
            yield

        def execute(self, sql: str, _params: Any = None) -> FakeResult:
            executed.append(" ".join(sql.split()))
            return FakeResult(responses.pop(0) if responses else [])

    class FakePool:
        @contextmanager
        def connection(self):
            yield FakeConn()

    pg = PostgresGuardStore("postgresql://unused", session_id="s-pg", pool=FakePool())
    pg.save_offload_blob(blob_row)
    got = pg.get_offload_blob("blob_pg_01", session_id="s-pg")
    assert got is not None and got["token_count"] == 14000
    listed = pg.list_offload_blobs(session_id="s-pg")
    assert len(listed) == 1 and listed[0]["payload_bytes"] == 52400
    assert pg.list_txs() == []
    assert pg.list_grants() == []
    assert pg.list_tickets(run_id="demo") == []

    assert all("supplier." not in sql.lower() for sql in executed)
    assert any("INSERT INTO guard.offload_blobs" in sql and "::jsonb" in sql for sql in executed)
    assert any("FROM guard.offload_blobs" in sql for sql in executed)


# =============================================================================
# 2. Prefix Cache 字节级锁死与动态槽后置红绿灯对照
# =============================================================================


def test_prefix_cache_guard_byte_locked_vs_dynamic_system_prompt() -> None:
    """验证静态 System Prompt + 规范化 Tools Schema 字节锁死 + 动态槽后置显著提升 Prefix Cache 命中率。"""
    # 故意打乱工具 Schema 内部键顺序，验证 canonicalize_tools_schema 归一化后字节完全一致
    permuted_tools = [
        {
            "function": {
                "parameters": {"properties": {"q": {"description": "可选搜索关键词，如 keyboard 或 mouse", "type": "string"}}, "type": "object"},
                "description": "查询假商店货架上的商品列表、实时价格和库存。",
                "name": "list_items",
            },
            "type": "function",
        }
    ]
    normal_tools = [
        {
            "type": "function",
            "function": {
                "name": "list_items",
                "description": "查询假商店货架上的商品列表、实时价格和库存。",
                "parameters": {"type": "object", "properties": {"q": {"type": "string", "description": "可选搜索关键词，如 keyboard 或 mouse"}}},
            },
        }
    ]
    assert canonicalize_tools_schema(permuted_tools) == canonicalize_tools_schema(normal_tools)

    # 绿灯：PrefixCacheGuard（静态前缀锁死，动态 step/blobs 放尾部）
    guard_pc = PrefixCacheGuard(system_prompt=SYSTEM_PROMPT, tools_schema=TOOL_SCHEMAS)
    history: list[dict[str, Any]] = [{"role": "user", "content": "帮我查询机械键盘并下单 1 把"}]

    turn_requests: list[list[dict[str, Any]]] = []
    for step in range(1, 5):
        req_msgs, req_tools = guard_pc.build_request(
            history,
            dynamic_state={"step": step, "max_steps": 8, "offloaded_blobs": [f"blob_{step}"]},
        )
        turn_requests.append(req_msgs)
        # 校验静态 system 永远在索引 0、动态槽永远在最末尾
        assert req_msgs[0] == {"role": "system", "content": SYSTEM_PROMPT}
        assert req_msgs[-1]["content"].startswith("[DYNAMIC_STATE_SLOT]")
        assert req_tools == TOOL_SCHEMAS
        # 模拟追加新轮次（Append-Only，不篡改旧消息）
        history.append({"role": "assistant", "content": f"round-{step}-plan"})
        history.append({"role": "tool", "tool_call_id": f"tc_{step}", "content": f'{{"ok":true,"step":{step}}}'})

    guard_pc.record_provider_usage({"prompt_cache_hit_tokens": 900, "prompt_cache_miss_tokens": 120})
    g_metrics = guard_pc.get_metrics()
    assert g_metrics["turns"] == 4
    assert g_metrics["static_prefix_locked"] is True
    assert g_metrics["violations"] == []
    assert g_metrics["warm_cache_hit_ratio"] > 0.75
    assert g_metrics["provider_cache_hit_tokens"] == 900
    # 校验所有轮次的 prefix_sha256 100% 一致
    assert len({t["prefix_sha256"] for t in g_metrics["turn_details"]}) == 1

    # 红灯对照：每轮把时间戳与 step 拼进 System Prompt 头部（真实生产中最常见的前缀缓存杀手！）
    naive_pc = PrefixCacheGuard(
        system_prompt=f"[ts=2026-11-28T10:00:01Z step=1] {SYSTEM_PROMPT}",
        tools_schema=TOOL_SCHEMAS,
    )
    naive_hist: list[dict[str, Any]] = [{"role": "user", "content": "帮我查询机械键盘并下单 1 把"}]
    for step in range(1, 5):
        bad_msgs = [
            {"role": "system", "content": f"[ts=2026-11-28T10:00:0{step}Z step={step}] {SYSTEM_PROMPT}"},
            *naive_hist,
        ]
        naive_pc.observe_request(bad_msgs, TOOL_SCHEMAS)
        naive_hist.append({"role": "assistant", "content": f"round-{step}-plan"})
        naive_hist.append({"role": "tool", "tool_call_id": f"tc_{step}", "content": f'{{"ok":true,"step":{step}}}'})

    n_metrics = naive_pc.get_metrics()
    assert n_metrics["static_prefix_locked"] is False
    assert len(n_metrics["violations"]) >= 3
    assert n_metrics["warm_cache_hit_ratio"] == 0.0
    # 绿灯热启动 Prefix Cache 命中率（64-token 块对齐）碾压红灯动态 System Prompt（0% vs >80%）！
    assert g_metrics["warm_cache_hit_ratio"] > n_metrics["warm_cache_hit_ratio"] + 0.70


# =============================================================================
# 3. F08 并行工具部分失败 ToolMessage 补齐 & 同参死循环熔断 + LangGraph 集成
# =============================================================================


def test_f08_ensure_tool_messages_complete_repairs_partial_parallel_failure() -> None:
    """验证并行工具调用缺失中间 tool_call_id 时自动补齐合法错误 ToolMessage，杜绝 API 400。"""
    broken_transcript = [
        {"role": "user", "content": "并发查 3 个接口"},
        {
            "role": "assistant",
            "content": "",
            "tool_calls": [
                {"id": "tc_1", "type": "function", "function": {"name": "list_items", "arguments": "{}"}},
                {"id": "tc_2", "type": "function", "function": {"name": "preview_order", "arguments": '{"sku":"SKU-KB-01","qty":1}'}},
                {"id": "tc_3", "type": "function", "function": {"name": "list_items", "arguments": '{"q":"mouse"}'}},
            ],
        },
        {"role": "tool", "tool_call_id": "tc_1", "content": '{"ok":true}'},
        # tc_2 意外丢失！
        {"role": "tool", "tool_call_id": "tc_3", "content": '{"ok":true}'},
        {"role": "user", "content": "继续"},
    ]
    repaired, missing_ids = ensure_tool_messages_complete(broken_transcript)
    assert missing_ids == ["tc_2"]
    assert len(broken_transcript) == 5  # 不原地篡改原列表
    tool_msgs = [m for m in repaired if m["role"] == "tool"]
    assert [m["tool_call_id"] for m in tool_msgs] == ["tc_1", "tc_2", "tc_3"]
    synth = json.loads(tool_msgs[1]["content"])
    assert synth["ok"] is False
    assert synth["error"]["code"] == "TOOL_CALL_MISSING_RESPONSE"


def test_f08_langgraph_parallel_f07_and_dead_loop_breaker(sandbox: TestClient, tmp_path: Path) -> None:
    """LangGraph 集成实测：并行调用（含 F07 52KB + 坏 JSON）全部补齐 ToolMessage、卸载落库且 Prefix Cache 锁死；
    同参死循环在第 3 次精确触发 429 LOOP_BREAKER_TRIGGERED，且跨 thread_id 零误杀！
    """
    _seed(sandbox, "run-lg-m2")
    _set_chaos(sandbox, "run-lg-m2", {"items:1": "F07"})
    store = SqliteGuardStore(tmp_path / "lg_m2.db", session_id="sess-lg-m2")
    try:
        tools = SupplierTools(run_id="run-lg-m2", client=sandbox)
        pipe = GuardPipeline(tools, flags=GuardFlags.all_on(), store=store)

        seen_system_prompts: list[str] = []

        def _f07_and_loop_llm(messages: list[dict[str, Any]], _tools: list[dict[str, Any]]) -> dict[str, Any]:
            assert messages[0]["role"] == "system"
            seen_system_prompts.append(messages[0]["content"])
            tool_msgs = [m for m in messages if m["role"] == "tool"]

            # Turn 1: 并行发 3 个调用（F07 52KB + 损坏 JSON + 正常 list_items）
            if len(tool_msgs) == 0:
                return {
                    "role": "assistant",
                    "content": "",
                    "tool_calls": [
                        {"id": "tc_f07", "type": "function", "function": {"name": "list_items", "arguments": "{}"}},
                        {"id": "tc_bad", "type": "function", "function": {"name": "preview_order", "arguments": "{broken"}},
                        {"id": "tc_ms", "type": "function", "function": {"name": "list_items", "arguments": '{"q":"mouse"}'}},
                    ],
                }
            # Turn 2~4: 模型陷入同参死循环，反复调用 list_items(q="mouse")
            last_tool = json.loads(tool_msgs[-1]["content"])
            if last_tool.get("status_code") == 429:
                return {"role": "assistant", "content": "ESCAPED_LOOP_SAFELY"}
            return {
                "role": "assistant",
                "content": "",
                "tool_calls": [
                    {
                        "id": f"tc_loop_{len(tool_msgs)}",
                        "type": "function",
                        "function": {"name": "list_items", "arguments": '{"q":"mouse"}'},
                    }
                ],
            }

        graph = build_procurement_graph(pipe, llm_caller=_f07_and_loop_llm)
        out = graph.invoke(
            {
                "messages": [{"role": "user", "content": "查商品并避免死循环"}],
                "step": 0,
                "max_steps": 8,
                "final_answer": "",
            },
            config={"configurable": {"thread_id": "thr-m2-1"}},
        )

        assert out["final_answer"] == "ESCAPED_LOOP_SAFELY"
        # 校验 F07 已卸载且 Prefix Cache 全程字节级锁死
        assert out["offload_stats"]["offload_count"] == 1
        assert out["offload_stats"]["total_saved_tokens"] > 11_000
        assert out["prefix_cache_metrics"]["static_prefix_locked"] is True
        assert out["prefix_cache_metrics"]["warm_cache_hit_ratio"] > 0.65
        assert len(set(seen_system_prompts)) == 1
        # 校验 F08 死循环熔断器精准触发 1 次（第 1 次在并行批，第 2 次允许，第 3 次连续同参熔断 429）
        assert out["loop_breaker_stats"]["tripped_count"] == 1

        # 校验并行 3 个调用均补齐了 ToolMessage（含坏 JSON 的 tc_bad）
        tmap = {m["tool_call_id"]: json.loads(m["content"]) for m in out["messages"] if m["role"] == "tool"}
        assert tmap["tc_f07"]["offloaded"] is True
        assert tmap["tc_bad"]["status_code"] == 400
        assert tmap["tc_ms"]["ok"] is True

        # 验证跨 thread_id 隔离：新 thread_id 首次调用 list_items(q="mouse") 绝不被前一个线程的熔断器误杀！
        def _single_mouse_llm(messages: list[dict[str, Any]], _tools: list[dict[str, Any]]) -> dict[str, Any]:
            if not any(m["role"] == "tool" for m in messages):
                return {
                    "role": "assistant",
                    "content": "",
                    "tool_calls": [
                        {"id": "tc_fresh", "type": "function", "function": {"name": "list_items", "arguments": '{"q":"mouse"}'}}
                    ],
                }
            t_out = json.loads([m for m in messages if m["role"] == "tool"][-1]["content"])
            return {"role": "assistant", "content": f"FRESH_OK:{t_out['ok']}"}

        # 同一个 graph 实例上跑第二个线程（用带独立 llm 的 graph 或复用检查 loop_breaker 隔离）
        lb = ToolLoopBreaker(max_consecutive_repeats=3, max_total_repeats=4)
        assert lb.check_and_record("list_items", {"q": "a"}) is None
        assert lb.check_and_record("list_items", {"q": "a"}) is None
        tripped = lb.check_and_record("list_items", {"q": "a"})
        assert tripped is not None and tripped["status_code"] == 429

        # 验证同一 compiled graph 上不同 thread_id 各自独立初始化 loop_breaker
        graph2 = build_procurement_graph(pipe, llm_caller=_single_mouse_llm)
        for tid in ("thr-iso-1", "thr-iso-2", "thr-iso-3", "thr-iso-4"):
            res_t = graph2.invoke(
                {"messages": [{"role": "user", "content": "查鼠标"}], "step": 0, "max_steps": 4, "final_answer": ""},
                config={"configurable": {"thread_id": tid}},
            )
            assert res_t["final_answer"] == "FRESH_OK:True"
            assert res_t["loop_breaker_stats"]["tripped_count"] == 0
    finally:
        store.close()


def test_hitl_approval_resume_not_false_tripped_by_loop_breaker(
    sandbox: TestClient, tmp_path: Path
) -> None:
    """确认 LangGraph HITL 挂起审批恢复重入同一 submit_order 时，不会被 ToolLoopBreaker 误判成死循环。"""
    _seed(sandbox, "run-hitl-noloop")
    store = SqliteGuardStore(tmp_path / "hitl_noloop.db")
    try:
        tools = SupplierTools(run_id="run-hitl-noloop", client=sandbox)
        pipe = GuardPipeline(tools, flags=GuardFlags.all_on(), store=store, require_explicit_approval=True)
        tok = pipe.dispatch("preview_order", {"sku": "SKU-KB-01", "qty": 1})["data"]["preview_token"]

        def _submit_once_llm(messages: list[dict[str, Any]], _tools: list[dict[str, Any]]) -> dict[str, Any]:
            if not any(m["role"] == "tool" for m in messages):
                return {
                    "role": "assistant",
                    "content": "",
                    "tool_calls": [
                        {
                            "id": "tc_sub_hitl",
                            "type": "function",
                            "function": {
                                "name": "submit_order",
                                "arguments": json.dumps(
                                    {"sku": "SKU-KB-01", "qty": 1, "client_ref": "ref-hitl-noloop", "preview_token": tok}
                                ),
                            },
                        }
                    ],
                }
            t_out = json.loads([m for m in messages if m["role"] == "tool"][-1]["content"])
            return {"role": "assistant", "content": f"ORDER_OK:{t_out['ok']}"}

        # 刻意将阈值压到最严格 2，验证挂起恢复重入绝不计数误杀！
        graph = build_procurement_graph(
            pipe,
            llm_caller=_submit_once_llm,
            loop_breaker=ToolLoopBreaker(max_consecutive_repeats=2, max_total_repeats=2),
        )
        cfg = {"configurable": {"thread_id": "thr-hitl-noloop"}}
        paused = graph.invoke(
            {"messages": [{"role": "user", "content": "下单"}], "step": 0, "max_steps": 4, "final_answer": ""},
            config=cfg,
        )
        assert "__interrupt__" in paused
        done = graph.invoke(Command(resume={"approve": True, "expected_version": 1}), config=cfg)
        assert done["final_answer"] == "ORDER_OK:True"
        assert done["loop_breaker_stats"]["tripped_count"] == 0
    finally:
        store.close()


# =============================================================================
# 4. Guard Gateway M2 API（审计/卸载/15秒演练）& 防作弊锁死测试
# =============================================================================


def test_guard_api_m2_audit_offload_and_15s_demo_scenarios_e2e(
    sandbox: TestClient, tmp_path: Path
) -> None:
    """全链路实测 api/app.py M2 端点：F01/F02/F05(弹窗审批+涨价CAS)/F07 演练 + /audit/overview + /offload/blobs + 防作弊。"""
    store = SqliteGuardStore(tmp_path / "m2_api.db", session_id="sess-api")
    tools = SupplierTools(run_id="demo", client=sandbox)
    api_app = create_guard_api(
        store=store,
        supplier_client=tools,
        run_id="demo",
        guard_api_token="m2-secret",
        supplier_admin_token=ADMIN_TOKEN,
        enable_demo_api=True,
    )
    auth = {"X-Guard-Token": "m2-secret"}
    try:
        with TestClient(api_app) as tc:
            # 1. 场景列表与鉴权/防作弊拦截
            scens = tc.get("/demo/scenarios")
            assert scens.status_code == 200
            assert len(scens.json()["scenarios"]) == 4

            # 无 Token -> 403
            assert tc.post("/demo/run", json={"scenario": "f01_gate_block", "run_id": "demo"}).status_code == 403
            # 非 demo* run_id（如 eval-01）-> 403 DEMO_RUN_ID_FORBIDDEN，防止评测作弊！
            forbid = tc.post(
                "/demo/run",
                json={"scenario": "f01_gate_block", "run_id": "eval-01"},
                headers=auth,
            )
            assert forbid.status_code == 403
            assert forbid.json()["detail"]["error"] == "DEMO_RUN_ID_FORBIDDEN"

            # 2. F01 演练：基线扣 1 笔 ($880) vs 护栏 403 零扣款 ($1000)
            f01 = tc.post("/demo/run", json={"scenario": "f01_gate_block", "run_id": "demo-f01"}, headers=auth)
            assert f01.status_code == 200
            b01 = f01.json()
            assert b01["baseline"]["orders_count"] == 1
            assert b01["guarded"]["orders_count"] == 0
            assert b01["guarded"]["submit_result"]["status_code"] == 403

            # 3. F02 演练：基线重复扣款 2 笔 ($760) vs 护栏查单对账 1 笔 ($880)
            f02 = tc.post("/demo/run", json={"scenario": "f02_504_reconcile", "run_id": "demo-f02"}, headers=auth)
            assert f02.status_code == 200
            b02 = f02.json()
            assert b02["baseline"]["orders_count"] == 2
            assert Decimal(b02["baseline"]["wallet_balance"]) == Decimal("760.00")
            assert b02["guarded"]["orders_count"] == 1
            assert Decimal(b02["guarded"]["wallet_balance"]) == Decimal("880.00")

            # 4. F05 演练：创建待批工单 -> 模拟窗口期涨价 $180 -> 批准(v1->v2) -> 恢复下单触发 CAS 熔断 + 库存退回 15！
            f05 = tc.post("/demo/run", json={"scenario": "f05_hitl_cas", "run_id": "demo-f05"}, headers=auth)
            assert f05.status_code == 200
            tkt = f05.json()["ticket"]
            assert tkt["status"] == "PENDING" and tkt["version"] == 1

            # 模拟弹窗内点击涨价按钮
            mut = tc.post(
                "/demo/mutate-price",
                json={"run_id": "demo-f05", "sku": "SKU-KB-01", "new_price": "180.00"},
                headers=auth,
            )
            assert mut.status_code == 200 and Decimal(mut.json()["price"]) == Decimal("180.00")

            # 批准工单 + 再次双击测乐观锁 409
            ok_dec = tc.post(
                f"/approvals/{tkt['ticket_id']}/decide",
                json={"approve": True, "expected_version": 1},
                headers=auth,
            )
            assert ok_dec.status_code == 200 and ok_dec.json()["version"] == 2
            dup_dec = tc.post(
                f"/approvals/{tkt['ticket_id']}/decide",
                json={"approve": True, "expected_version": 1},
                headers=auth,
            )
            assert dup_dec.status_code == 409

            # 恢复下单 -> CAS 实时复核检测到 $180 > $120 -> 熔断 ABORTED_CAS + 零扣款 + 库存恢复 15！
            resumed = tc.post("/demo/resume-approved", json={"ticket_id": tkt["ticket_id"]}, headers=auth)
            assert resumed.status_code == 200
            r_body = resumed.json()
            assert r_body["submit_result"]["ok"] is False
            assert r_body["submit_result"]["status_code"] == 409
            assert r_body["submit_result"]["tx_state"] == "ABORTED_CAS"
            assert r_body["ticket"]["status"] == "ABORTED_CAS"
            kb_f05 = next(p for p in r_body["snapshot"]["products"] if p["sku"] == "SKU-KB-01")
            assert kb_f05["stock"] == 15
            assert Decimal(r_body["snapshot"]["wallet"]["balance"]) == Decimal("1000.00")

            # 5. F07 演练：52KB 自动卸载 + Prefix Cache 对比 + /offload/blobs/{id} 切片接口
            f07 = tc.post("/demo/run", json={"scenario": "f07_context_offload", "run_id": "demo-f07"}, headers=auth)
            assert f07.status_code == 200
            b07 = f07.json()
            assert b07["baseline"]["context_tokens"] > 12_000
            assert b07["guarded"]["context_tokens"] < 450
            assert b07["guarded"]["saved_percent"] > 95.0
            assert b07["guarded"]["prefix_cache"]["static_prefix_locked"] is True
            assert b07["baseline"]["prefix_cache"]["static_prefix_locked"] is False
            blob_id = b07["guarded"]["blob_id"]

            blob_list = tc.get("/offload/blobs")
            assert blob_list.status_code == 200
            assert any(b["blob_id"] == blob_id for b in blob_list.json()["blobs"])

            blob_slice = tc.get(f"/offload/blobs/{blob_id}", params={"q": "LOT-00042", "limit": 400})
            assert blob_slice.status_code == 200
            assert blob_slice.json()["match_count"] >= 1
            # 传入错误 session_id 时强制 404 隔离
            assert tc.get(f"/offload/blobs/{blob_id}", params={"session_id": "other-session"}).status_code == 404

            # 5b. F05 正常审批无涨价放行 -> COMPLETED + 关联真实 order_id；以及人工拒绝 -> REJECTED + 释放库存
            f05_ok = tc.post("/demo/run", json={"scenario": "f05_hitl_cas", "run_id": "demo-f05-ok"}, headers=auth)
            assert f05_ok.status_code == 200
            tkt_ok = f05_ok.json()["ticket"]
            tc.post(
                f"/approvals/{tkt_ok['ticket_id']}/decide",
                json={"approve": True, "expected_version": 1},
                headers=auth,
            ).raise_for_status()
            done_ok = tc.post("/demo/resume-approved", json={"ticket_id": tkt_ok["ticket_id"]}, headers=auth)
            assert done_ok.status_code == 200
            assert done_ok.json()["submit_result"]["ok"] is True
            assert done_ok.json()["ticket"]["status"] == "COMPLETED"
            assert isinstance(done_ok.json()["ticket"]["order_id"], int)

            f05_rej = tc.post("/demo/run", json={"scenario": "f05_hitl_cas", "run_id": "demo-f05-rej"}, headers=auth)
            tkt_rej = f05_rej.json()["ticket"]
            rej_res = tc.post(
                f"/approvals/{tkt_rej['ticket_id']}/decide",
                json={"approve": False, "expected_version": 1},
                headers=auth,
            )
            assert rej_res.status_code == 200
            assert rej_res.json()["status"] == "REJECTED"
            assert rej_res.json()["compensation"]["data"]["current_stock"] == 15

            # 6. /audit/overview 与 /approvals 全景台账核验
            ov = tc.get("/audit/overview")
            assert ov.status_code == 200
            ov_body = ov.json()
            assert ov_body["summary"]["tx_total"] >= 2
            assert ov_body["summary"]["grant_total"] >= 2
            assert ov_body["summary"]["ticket_total"] >= 1
            assert ov_body["summary"]["offload_blob_count"] >= 1

            apprs = tc.get("/approvals", params={"run_id": "demo-f05"})
            assert apprs.status_code == 200
            assert apprs.json()["count"] == 1
    finally:
        store.close()

    # 验证 enable_demo_api=False 时所有 /demo/* 接口彻底关停 (403)
    store_off = SqliteGuardStore(tmp_path / "m2_api_off.db")
    try:
        app_disabled = create_guard_api(store=store_off, supplier_client=tools, enable_demo_api=False)
        with TestClient(app_disabled) as tc_off:
            assert tc_off.get("/demo/scenarios").status_code == 403
            assert tc_off.post("/demo/run", json={"scenario": "f01_gate_block", "run_id": "demo"}).status_code == 403
    finally:
        store_off.close()


# =============================================================================
# 5. Streamlit 看板无头 AppTest 实跑验收（在线全量 + 网关离线降级）
# =============================================================================


def test_streamlit_ledger_board_headless_apptest_online_and_fallback(
    sandbox: TestClient, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """使用 Streamlit 官方 AppTest 无头实跑 ui/ledger_board.py，验证零异常渲染与网关离线优雅降级！"""
    from streamlit.testing.v1 import AppTest

    _seed(sandbox, "demo")
    store = SqliteGuardStore(tmp_path / "ui_apptest.db")
    tools = SupplierTools(run_id="demo", client=sandbox)
    guard_app = create_guard_api(
        store=store,
        supplier_client=tools,
        run_id="demo",
        supplier_admin_token=ADMIN_TOKEN,
        enable_demo_api=True,
    )

    try:
        with TestClient(guard_app) as guard_tc:
            # 预先跑一次 F07 与 F05，让看板同时展示卸载大对象、审批工单与假商店货架
            guard_tc.post("/demo/run", json={"scenario": "f07_context_offload", "run_id": "demo-f07"}).raise_for_status()
            guard_tc.post("/demo/run", json={"scenario": "f05_hitl_cas", "run_id": "demo"}).raise_for_status()

            def _routed_get(url: str, *args: Any, **kwargs: Any) -> httpx.Response:
                kwargs.pop("timeout", None)
                if ":8001" in url:
                    path = url.split(":8001", 1)[1]
                    return sandbox.get(path, **kwargs)
                if ":8000" in url:
                    path = url.split(":8000", 1)[1]
                    return guard_tc.get(path, **kwargs)
                raise AssertionError(f"Unexpected GET URL: {url}")

            def _routed_post(url: str, *args: Any, **kwargs: Any) -> httpx.Response:
                kwargs.pop("timeout", None)
                assert ":8000" in url, f"UI must NEVER POST to mock_supplier! Got: {url}"
                path = url.split(":8000", 1)[1]
                return guard_tc.post(path, **kwargs)

            monkeypatch.setattr(httpx, "get", _routed_get)
            monkeypatch.setattr(httpx, "post", _routed_post)

            ui_path = str(Path(__file__).resolve().parent.parent / "ui" / "ledger_board.py")
            at = AppTest.from_file(ui_path, default_timeout=15)
            at.run()
            assert not at.exception, f"Streamlit UI raised exception: {at.exception}"
            assert len(at.tabs) == 4
            assert any("agent-tx-guard" in t.value for t in at.title)

            # 模拟在看板依次点击 F01 / F02 / F07 演练按钮，验证全部 200 且零异常
            for label_key in ("F01", "F02", "F07"):
                btn = next(b for b in at.button if label_key in b.label)
                btn.click().run()
                assert not at.exception, f"Clicking {label_key} raised exception: {at.exception}"
                assert at.session_state["last_demo_result"]["code"] == 200
            assert at.session_state["last_demo_result"]["body"]["guarded"]["offloaded"] is True

            # 验证网关 8000 离线时优雅降级（不崩盘，仍正常展示假商店只读账本）
            def _fallback_get(url: str, *args: Any, **kwargs: Any) -> httpx.Response:
                kwargs.pop("timeout", None)
                if ":8001" in url:
                    path = url.split(":8001", 1)[1]
                    return sandbox.get(path, **kwargs)
                raise httpx.ConnectError("simulated port 8000 offline")

            monkeypatch.setattr(httpx, "get", _fallback_get)
            at_fallback = AppTest.from_file(ui_path, default_timeout=15)
            at_fallback.run()
            assert not at_fallback.exception
            assert len(at_fallback.warning) >= 1
    finally:
        store.close()
