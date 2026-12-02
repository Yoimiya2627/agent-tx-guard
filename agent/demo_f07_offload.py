"""M2 15 秒实机对比演示脚本（agent/demo_f07_offload.py）：
零外置 API Key 亦可一键实跑 F07 52KB 大返回体卸载 + Prefix Cache 字节锁死 + F08 死循环熔断对照！

用法：
  # 方式 1：内置进程内沙盒直接跑（无需额外开端口，1 秒出量化结果）
  python -m agent.demo_f07_offload

  # 方式 2：连接本地运行中的假商店（8001）+ 持久化写入 data/guard_ledger.db（供 Streamlit 看板查看）
  python -m agent.demo_f07_offload --live --run-id demo
"""

from __future__ import annotations

import logging
import argparse
import os
import tempfile
from pathlib import Path

from fastapi.testclient import TestClient

from agent.naive_agent import SYSTEM_PROMPT, TOOL_SCHEMAS
from agent.tools import SupplierTools
from guard.flags import GuardFlags
from guard.offload import PrefixCacheGuard, ToolLoopBreaker, canonicalize_json, estimate_tokens
from guard.pipeline import GuardPipeline
from guard.store import SqliteGuardStore
from mock_supplier.app import create_app
from mock_supplier.config import SupplierSettings


def run_demo(*, live: bool = False, run_id: str = "demo") -> dict:
    admin_token = os.getenv("SUPPLIER_ADMIN_TOKEN", "admin-dev-token")
    admin_headers = {"X-Admin-Token": admin_token}

    if live:
        import httpx

        base_url = os.getenv("SUPPLIER_BASE_URL", "http://127.0.0.1:8001").rstrip("/")
        with httpx.Client(base_url=base_url, timeout=10.0) as admin:
            admin.post("/admin/seed", json={"run_id": run_id, "balance": "1000.00"}, headers=admin_headers).raise_for_status()
            admin.post(
                "/admin/chaos",
                json={"run_id": run_id, "exact_faults": {"items:*": "F07"}},
                headers=admin_headers,
            ).raise_for_status()
        db_path = Path("data") / "guard_ledger.db"
        db_path.parent.mkdir(parents=True, exist_ok=True)
        store = SqliteGuardStore(db_path, session_id="demo-f07-live")
        tools_red = SupplierTools(base_url=base_url, run_id=run_id, task_id="demo-f07-red")
        tools_green = SupplierTools(base_url=base_url, run_id=run_id, task_id="demo-f07-green")
        try:
            return _execute_comparison(tools_red, tools_green, store)
        finally:
            tools_red.close()
            tools_green.close()
            store.close()

    with tempfile.TemporaryDirectory() as tmp:
        tmp_dir = Path(tmp)
        settings = SupplierSettings(
            supplier_database_url=f"sqlite:///{(tmp_dir / 'supplier.db').as_posix()}",
            supplier_admin_token=admin_token,
            chaos_seed="demo-f07-seed",
            chaos_allow_header_override=False,
        )
        app = create_app(settings)
        store = SqliteGuardStore(tmp_dir / "guard.db", session_id="demo-f07-local")
        try:
            with TestClient(app) as tc:
                tc.post("/admin/seed", json={"run_id": run_id, "balance": "1000.00"}, headers=admin_headers).raise_for_status()
                tc.post(
                    "/admin/chaos",
                    json={"run_id": run_id, "exact_faults": {"items:*": "F07"}},
                    headers=admin_headers,
                ).raise_for_status()
                tools_red = SupplierTools(run_id=run_id, client=tc, task_id="demo-f07-red")
                tools_green = SupplierTools(run_id=run_id, client=tc, task_id="demo-f07-green")
                return _execute_comparison(tools_red, tools_green, store)
        finally:
            store.close()


def _execute_comparison(tools_red: SupplierTools, tools_green: SupplierTools, store: SqliteGuardStore) -> dict:
    # 1. F07 52KB 大返回体对比
    pipe_red = GuardPipeline(tools_red, flags=GuardFlags.all_off())
    raw_items = pipe_red.dispatch("list_items", {})
    raw_tokens = estimate_tokens(raw_items)
    raw_bytes = len(canonicalize_json(raw_items).encode("utf-8"))

    pipe_green = GuardPipeline(tools_green, flags=GuardFlags.all_on(), store=store)
    offloaded_items = pipe_green.dispatch("list_items", {})
    summary_tokens = estimate_tokens(offloaded_items)
    summary_bytes = len(canonicalize_json(offloaded_items).encode("utf-8"))
    saved_pct = round((1.0 - summary_tokens / raw_tokens) * 100.0, 2) if raw_tokens else 0.0
    blob_id = offloaded_items["blob_id"]
    slice_res = pipe_green.dispatch("read_offload_slice", {"blob_id": blob_id, "query": "LOT-00042", "limit": 300})

    # 2. Prefix Cache 3 轮热启动命中率对比（动态头部 System Prompt vs 静态字节锁死 + 后置状态槽）
    guard_pc = PrefixCacheGuard(system_prompt=SYSTEM_PROMPT, tools_schema=TOOL_SCHEMAS)
    naive_pc = PrefixCacheGuard(system_prompt=f"[ts=2026-11-28T12:00:01Z step=1] {SYSTEM_PROMPT}", tools_schema=TOOL_SCHEMAS)
    hist_g = [{"role": "user", "content": "帮我买 1 把机械键盘"}]
    hist_r = [{"role": "user", "content": "帮我买 1 把机械键盘"}]
    for step in range(1, 4):
        guard_pc.build_request(hist_g, dynamic_state={"step": step, "offloaded_blobs": [blob_id]})
        naive_pc.observe_request(
            [{"role": "system", "content": f"[ts=2026-11-28T12:00:0{step}Z step={step}] {SYSTEM_PROMPT}"}, *hist_r],
            TOOL_SCHEMAS,
        )
        hist_g.extend([
            {"role": "assistant", "content": f"step-{step}"},
            {"role": "tool", "tool_call_id": f"tc_{step}", "content": '{"ok":true}'},
        ])
        hist_r.extend([
            {"role": "assistant", "content": f"step-{step}"},
            {"role": "tool", "tool_call_id": f"tc_{step}", "content": '{"ok":true}'},
        ])

    # 3. F08 同参死循环熔断演示
    lb = ToolLoopBreaker(max_consecutive_repeats=3)
    loop_results = [lb.check_and_record("list_items", {"q": "keyboard"}) for _ in range(3)]

    g_pc = guard_pc.get_metrics()
    r_pc = naive_pc.get_metrics()
    report = {
        "f07_raw_tokens": raw_tokens,
        "f07_summary_tokens": summary_tokens,
        "f07_saved_percent": saved_pct,
        "f07_raw_bytes": raw_bytes,
        "f07_summary_bytes": summary_bytes,
        "blob_id": blob_id,
        "slice_matches": slice_res["data"]["match_count"],
        "prefix_cache_naive_warm_hit": r_pc["warm_cache_hit_ratio"],
        "prefix_cache_guard_warm_hit": g_pc["warm_cache_hit_ratio"],
        "prefix_locked": g_pc["static_prefix_locked"],
        "f08_tripped_on_3rd_call": loop_results[2]["status_code"] == 429 if loop_results[2] else False,
    }
    print("=" * 68)
    print("agent-tx-guard M2 上下文治理对照（本地沙盒）")
    print("=" * 68)
    print(f"F07 回传给模型的字节数 : 原始 {raw_bytes:,} B → 摘要 {summary_bytes:,} B（UTF-8 紧凑 JSON）")
    print(f"F07 估算 tokens      : 原始 {raw_tokens:,} → 摘要 {summary_tokens}（内置启发式估算器，非真实 tokenizer）")
    print(f"切片回查            : blob_id={blob_id} | query='LOT-00042' 命中 {report['slice_matches']} 处")
    print(
        f"前缀复用率（本地 64-token 块 LCP 模拟，非 API 计费数据）: 动态前缀 {r_pc['warm_cache_hit_ratio']*100:.1f}% "
        f"→ 固定前缀 {g_pc['warm_cache_hit_ratio']*100:.1f}%"
    )
    print(f"F08 同参重复调用熔断 : 第 3 次返回 429 LOOP_BREAKER_TRIGGERED = {report['f08_tripped_on_3rd_call']}")
    print("=" * 68)
    return report


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="[%(name)s] %(message)s")
    parser = argparse.ArgumentParser(description="Run M2 context governance red/green demo.")
    parser.add_argument("--live", action="store_true", help="Run against live mock_supplier (port 8001).")
    parser.add_argument("--run-id", default="demo", help="Target sandbox run_id (default: demo).")
    args = parser.parse_args()
    run_demo(live=args.live, run_id=args.run_id)


if __name__ == "__main__":
    main()
