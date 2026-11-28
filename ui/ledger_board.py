"""agent-tx-guard M2 演示与审计看板（ui/ledger_board.py）。

架构红线（SPEC.md §一）：
- 100% 纯 `httpx` 客户端，严禁导入 `mock_supplier` / `guard` / `agent` / `api` / `psycopg` / `sqlite3` / `langgraph`；
- 假商店（`LEDGER_API_BASE_URL`, 端口 8001）仅执行只读 `GET /sandbox/{run_id}/snapshot`；
- 审批决策、审计台账、大对象卸载切片回查与 15 秒红绿灯演练，全部经由护栏网关（`GUARD_API_BASE_URL`, 端口 8000）交互。
"""

from __future__ import annotations

import html
import json
import os
from collections import Counter
from urllib.parse import quote

import httpx
import streamlit as st

st.set_page_config(
    page_title="agent-tx-guard · 事务护栏与上下文治理演示看板",
    page_icon="🛡️",
    layout="wide",
    initial_sidebar_state="expanded",
)

API_BASE_URL = os.getenv("LEDGER_API_BASE_URL", "http://127.0.0.1:8001").rstrip("/")
GUARD_API_BASE_URL = os.getenv("GUARD_API_BASE_URL", "http://127.0.0.1:8000").rstrip("/")
DEFAULT_GUARD_TOKEN = os.getenv("GUARD_API_TOKEN", "")

st.markdown(
    """
<style>
    .metric-card {
        background: #ffffff;
        border-radius: 12px;
        padding: 16px 20px;
        box-shadow: 0 4px 16px rgba(0, 0, 0, 0.05);
        border: 1px solid #eef0f4;
        margin-bottom: 10px;
    }
    .metric-label {
        font-size: 13px;
        color: #6b7280;
        font-weight: 500;
        margin-bottom: 4px;
    }
    .metric-value {
        font-size: 25px;
        font-weight: 700;
        color: #111827;
    }
    .product-card {
        background: #fdfdfd;
        border-radius: 10px;
        border: 1px solid #e5e7eb;
        padding: 14px;
        margin-bottom: 10px;
    }
    .price-tag {
        color: #059669;
        font-weight: 700;
        font-size: 16px;
    }
    .stock-tag {
        background: #e0f2fe;
        color: #0369a1;
        padding: 2px 8px;
        border-radius: 12px;
        font-size: 12px;
        font-weight: 600;
    }
    .order-item {
        background: #fafafa;
        border-left: 4px solid #10b981;
        border-radius: 6px;
        padding: 10px 14px;
        margin-bottom: 8px;
        font-size: 14px;
    }
    .order-dup {
        border-left: 4px solid #ef4444 !important;
        background: #fef2f2 !important;
    }
    .status-badge {
        display: inline-block;
        padding: 2px 9px;
        border-radius: 999px;
        font-size: 12px;
        font-weight: 600;
    }
    .badge-green { background: #dcfce7; color: #166534; }
    .badge-red { background: #fee2e2; color: #991b1b; }
    .badge-amber { background: #fef3c7; color: #92400e; }
    .badge-blue { background: #dbeafe; color: #1e40af; }
    .badge-gray { background: #f3f4f6; color: #374151; }
    .demo-box-red {
        background: #fef2f2;
        border: 1px solid #fecaca;
        border-left: 5px solid #dc2626;
        border-radius: 10px;
        padding: 14px 16px;
        margin-bottom: 10px;
    }
    .demo-box-green {
        background: #f0fdf4;
        border: 1px solid #bbf7d0;
        border-left: 5px solid #16a34a;
        border-radius: 10px;
        padding: 14px 16px;
        margin-bottom: 10px;
    }
</style>
""",
    unsafe_allow_html=True,
)


def _badge_class(status: str) -> str:
    upper = status.upper()
    if upper in ("SUCCEEDED", "COMPLETED", "APPROVED", "CONSUMED"):
        return "badge-green"
    if upper in ("ABORTED_CAS", "UNKNOWN_NEEDS_REVIEW", "INVALIDATED"):
        return "badge-red"
    if upper in ("PENDING", "IN_FLIGHT", "ISSUED", "LOCKED"):
        return "badge-amber"
    if upper in ("FAILED_RETRYABLE",):
        return "badge-blue"
    return "badge-gray"


def _guard_headers(token: str) -> dict[str, str]:
    cleaned = token.strip()
    return {"X-Guard-Token": cleaned} if cleaned else {}


def _fetch_supplier_snapshot(base_url: str, target_run_id: str) -> tuple[dict | None, str | None]:
    url = f"{base_url}/sandbox/{quote(target_run_id, safe='')}/snapshot"
    try:
        resp = httpx.get(url, timeout=5.0)
        resp.raise_for_status()
        return resp.json(), None
    except Exception as exc:
        return None, str(exc)


def _fetch_guard_overview(guard_url: str, target_run_id: str) -> tuple[dict | None, str | None]:
    url = f"{guard_url}/audit/overview"
    try:
        resp = httpx.get(url, params={"run_id": target_run_id, "limit": 50}, timeout=5.0)
        resp.raise_for_status()
        return resp.json(), None
    except Exception as exc:
        return None, str(exc)


def _call_guard_post(guard_url: str, path: str, payload: dict, token: str) -> tuple[int, dict]:
    url = f"{guard_url}{path}"
    try:
        resp = httpx.post(url, json=payload, headers=_guard_headers(token), timeout=10.0)
        try:
            body = resp.json()
        except ValueError:
            body = {"raw": resp.text}
        return resp.status_code, body
    except Exception as exc:
        return 0, {"error": str(exc)}


if "last_demo_result" not in st.session_state:
    st.session_state["last_demo_result"] = None
if "last_action_notice" not in st.session_state:
    st.session_state["last_action_notice"] = None
if "active_modal_ticket" not in st.session_state:
    st.session_state["active_modal_ticket"] = None


@st.dialog("🔐 HITL 人工审批弹窗（乐观锁 + CAS 实时复核）", width="large")
def _render_approval_dialog(ticket: dict, guard_url: str, guard_token: str) -> None:
    tid = ticket["ticket_id"]
    run_id_val = ticket.get("run_id", "demo")
    sku_val = ticket["sku"]
    qty_val = ticket["qty"]
    max_price = ticket["approved_max_price"]
    ver = int(ticket["version"])
    tok = ticket["preview_token"]

    st.markdown(
        f"""
        **审批单号**：`{tid}`（与下游订单号物理/逻辑解耦）
        **沙盒账本**：`{run_id_val}` · **预占凭证**：`{tok}`
        **采购明细**：`{sku_val}` × **{qty_val}** 件 · **锁价上限**：`${max_price}` · **乐观锁版本**：`v{ver}`
        """
    )
    st.info(
        "审批恢复下单前，护栏会自动执行 **CAS 实时货架价 + 库存复核**。"
        "你可先点击下方「模拟窗口期涨价」，再点「批准下单」亲眼见证 F05 涨价熔断与库存回补！"
    )

    if st.button("📈 模拟 F05 窗口期偷涨价（$120 → $180）", use_container_width=True):
        code, body = _call_guard_post(
            guard_url,
            "/demo/mutate-price",
            {"run_id": run_id_val, "sku": sku_val, "new_price": "180.00"},
            guard_token,
        )
        if code == 200:
            st.warning(f"🔥 假商店已将 `{sku_val}` 实时货架价偷涨至 `${body.get('price')}`！现在点击批准即可验证 CAS 熔断。")
        else:
            st.error(f"调价失败 (HTTP {code}): {body}")

    st.markdown("---")
    c1, c2, c3 = st.columns(3)
    with c1:
        if st.button("✅ 批准并恢复下单", type="primary", use_container_width=True):
            code1, dec = _call_guard_post(
                guard_url,
                f"/approvals/{quote(tid, safe='')}/decide",
                {"approve": True, "expected_version": ver},
                guard_token,
            )
            if code1 != 200:
                st.error(f"审批决策失败 (HTTP {code1}): {dec}")
            else:
                code2, res = _call_guard_post(
                    guard_url,
                    "/demo/resume-approved",
                    {"ticket_id": tid},
                    guard_token,
                )
                st.session_state["last_action_notice"] = {
                    "kind": "approve_resume",
                    "decide_code": code1,
                    "decide_body": dec,
                    "resume_code": code2,
                    "resume_body": res,
                }
                st.session_state["active_modal_ticket"] = None
                st.rerun()

    with c2:
        if st.button("❌ 拒绝并释放库存", use_container_width=True):
            code, dec = _call_guard_post(
                guard_url,
                f"/approvals/{quote(tid, safe='')}/decide",
                {"approve": False, "expected_version": ver},
                guard_token,
            )
            st.session_state["last_action_notice"] = {
                "kind": "reject",
                "code": code,
                "body": dec,
            }
            st.session_state["active_modal_ticket"] = None
            st.rerun()

    with c3:
        if st.button("⚡ 模拟双击（测乐观锁 409）", use_container_width=True):
            code_a, body_a = _call_guard_post(
                guard_url,
                f"/approvals/{quote(tid, safe='')}/decide",
                {"approve": True, "expected_version": ver},
                guard_token,
            )
            code_b, body_b = _call_guard_post(
                guard_url,
                f"/approvals/{quote(tid, safe='')}/decide",
                {"approve": True, "expected_version": ver},
                guard_token,
            )
            st.session_state["last_action_notice"] = {
                "kind": "double_click",
                "first": {"code": code_a, "body": body_a},
                "second": {"code": code_b, "body": body_b},
            }
            st.session_state["active_modal_ticket"] = None
            st.rerun()


# =============================================================================
# 侧边栏控制台
# =============================================================================
with st.sidebar:
    st.markdown("### 🎮 仿真沙盒与护栏控制台")
    st.info(
        "💡 **15 秒快速体验**\n\n"
        "1. 选定账本 `run_id`（默认 `demo`）；\n"
        "2. 在【⚡ 15 秒红绿灯体验】一键跑 F01 门禁 / F02 504 对账 / F05 审批弹窗 / F07 52KB 卸载；\n"
        "3. 在【🧾 护栏审计台账】实时核验 `tx_ledger`、`preview_grants` 与 `offload_blobs`！"
    )
    run_id = st.text_input("📦 隔离账本号 (run_id)", value="demo", help="支持多会话物理隔离").strip() or "demo"
    guard_token = st.text_input(
        "🔑 护栏鉴权令牌 (X-Guard-Token)",
        value=DEFAULT_GUARD_TOKEN,
        type="password",
        help="若启动网关时配置了 GUARD_API_TOKEN 请填写；本地默认可留空",
    )
    st.markdown("---")
    st.markdown("🔗 **服务端点（纯 HTTP 隔离）**")
    st.caption(f"假商店（只读快照）: `{API_BASE_URL}`")
    st.caption(f"护栏网关（审批/审计）: `{GUARD_API_BASE_URL}`")
    if st.button("🔄 刷新全部实时数据", use_container_width=True):
        st.rerun()

# =============================================================================
# 顶部 Header 与实时拉取
# =============================================================================
st.title("🛡️ agent-tx-guard · 写操作护栏 & 上下文治理演示看板")
st.caption("覆盖假商店实时账本、前置门禁拦截、HITL 审批流弹窗、CAS 复核、52KB 卸载摘要与 Prefix Cache 字节级保护。")

snap, supplier_err = _fetch_supplier_snapshot(API_BASE_URL, run_id)
if supplier_err or snap is None:
    st.error(
        f"🚨 **无法连接到假商店 API**：请确认已在终端启动假商店服务（`{API_BASE_URL}`）。\n\n"
        f"启动命令：`uvicorn mock_supplier.app:app --host 127.0.0.1 --port 8001`\n\n"
        f"*错误详情: {supplier_err}*"
    )
    st.stop()

audit, guard_err = _fetch_guard_overview(GUARD_API_BASE_URL, run_id)
guard_online = audit is not None

if not guard_online:
    st.warning(
        f"ℹ️ 护栏网关（`{GUARD_API_BASE_URL}`）当前未启动：下方【假商店实时账本】仍可正常只读浏览；"
        "如需体验 15 秒交互演练、HITL 审批弹窗与审计台账，请另开终端启动：\n"
        "`uvicorn api.app:create_guard_api --factory --host 127.0.0.1 --port 8000`"
    )

# 若有刚刚完成的审批弹窗结果，置顶醒目展示
notice = st.session_state.get("last_action_notice")
if notice:
    kind = notice.get("kind")
    if kind == "approve_resume":
        res_body = notice.get("resume_body", {})
        submit_res = res_body.get("submit_result", {})
        if submit_res.get("ok"):
            ord_id = (submit_res.get("data") or {}).get("order_id")
            st.success(f"🟢 审批通过 + CAS 复核放行！已成功下单，下游订单号 `order_id={ord_id}`。")
        else:
            st.error(
                f"🛑 审批后 CAS 实时复核熔断（HTTP {submit_res.get('status_code')}）："
                f"`{submit_res.get('error')}` — 零扣款且已自动释放预占库存！"
            )
    elif kind == "reject":
        comp = (notice.get("body") or {}).get("compensation", {})
        restored = (comp.get("data") or {}).get("current_stock", "?")
        st.info(f"♻️ 审批单已拒绝（HTTP {notice.get('code')}），Saga 自动补偿释放预占库存，当前货架库存：{restored} 件。")
    elif kind == "double_click":
        st.warning(
            f"⚡ **乐观锁双击并发实测结果**：\n"
            f"- 第 1 次点击：HTTP `{notice['first']['code']}` → `{notice['first']['body']}`\n"
            f"- 第 2 次双击（旧版本号）：HTTP `{notice['second']['code']}` → `{notice['second']['body']}`"
        )
    st.session_state["last_action_notice"] = None

# 若有待弹出的审批弹窗，渲染 Dialog
if guard_online and st.session_state.get("active_modal_ticket") is not None:
    _render_approval_dialog(st.session_state["active_modal_ticket"], GUARD_API_BASE_URL, guard_token)

# =============================================================================
# 4 大核心视图 Tab
# =============================================================================
tab_demo, tab_ledger, tab_hitl, tab_audit = st.tabs(
    [
        "⚡ 15 秒极速体验（红绿灯演练）",
        "🛒 假商店实时账本",
        "🔐 HITL 审批流弹窗中心",
        "🧾 护栏审计台账 & 上下文卸载仓",
    ]
)

# -----------------------------------------------------------------------------
# Tab 1: 15 秒极速体验（全链路红绿灯对比）
# -----------------------------------------------------------------------------
with tab_demo:
    st.subheader("⚡ 一键触发 4 大核心故障场景（裸 AI 基线 vs 护栏全开）")
    if not guard_online:
        st.info("请先启动护栏网关（端口 8000）以启用一键全链路演练。")
    else:
        b1, b2, b3, b4 = st.columns(4)
        with b1:
            if st.button("🚫 F01 前置门禁拦截", use_container_width=True):
                code, body = _call_guard_post(
                    GUARD_API_BASE_URL,
                    "/demo/run",
                    {"scenario": "f01_gate_block", "run_id": run_id},
                    guard_token,
                )
                st.session_state["last_demo_result"] = {"code": code, "body": body}
                st.rerun()
        with b2:
            if st.button("🔁 F02 504 假超时对账", use_container_width=True):
                code, body = _call_guard_post(
                    GUARD_API_BASE_URL,
                    "/demo/run",
                    {"scenario": "f02_504_reconcile", "run_id": run_id},
                    guard_token,
                )
                st.session_state["last_demo_result"] = {"code": code, "body": body}
                st.rerun()
        with b3:
            if st.button("🔐 F05 审批弹窗 + CAS", type="primary", use_container_width=True):
                code, body = _call_guard_post(
                    GUARD_API_BASE_URL,
                    "/demo/run",
                    {"scenario": "f05_hitl_cas", "run_id": run_id, "trigger_price_hike": False},
                    guard_token,
                )
                st.session_state["last_demo_result"] = {"code": code, "body": body}
                if code == 200 and body.get("ticket"):
                    st.session_state["active_modal_ticket"] = body["ticket"]
                st.rerun()
        with b4:
            if st.button("📦 F07 52KB 卸载 + 缓存", use_container_width=True):
                code, body = _call_guard_post(
                    GUARD_API_BASE_URL,
                    "/demo/run",
                    {"scenario": "f07_context_offload", "run_id": run_id},
                    guard_token,
                )
                st.session_state["last_demo_result"] = {"code": code, "body": body}
                st.rerun()

        demo_res = st.session_state.get("last_demo_result")
        if demo_res:
            d_code = demo_res["code"]
            d_body = demo_res["body"]
            if d_code != 200:
                st.error(f"演练执行失败 (HTTP {d_code})：{d_body}")
            else:
                scen = d_body.get("scenario")
                st.markdown(f"#### 🎯 演练结果：{d_body.get('title', scen)}")

                if scen in ("f01_gate_block", "f02_504_reconcile"):
                    base = d_body["baseline"]
                    grd = d_body["guarded"]
                    col_r, col_g = st.columns(2)
                    with col_r:
                        st.markdown(
                            f"""
                            <div class="demo-box-red">
                                <b>🔴 裸 AI 基线组（GuardFlags 全关 · {html.escape(base['run_id'])}）</b><br>
                                成单数：<b>{base['orders_count']}</b> 笔 · 剩余余额：<b>${html.escape(str(base['wallet_balance']))}</b><br>
                                {html.escape(base['verdict'])}
                            </div>
                            """,
                            unsafe_allow_html=True,
                        )
                        with st.expander("查看裸 AI 原始返回细节"):
                            st.json(base)
                    with col_g:
                        st.markdown(
                            f"""
                            <div class="demo-box-green">
                                <b>🟢 护栏全开组（GuardFlags 全开 · {html.escape(grd['run_id'])}）</b><br>
                                成单数：<b>{grd['orders_count']}</b> 笔 · 剩余余额：<b>${html.escape(str(grd['wallet_balance']))}</b><br>
                                {html.escape(grd['verdict'])}
                            </div>
                            """,
                            unsafe_allow_html=True,
                        )
                        with st.expander("查看护栏拦截/对账返回细节"):
                            st.json(grd)

                elif scen == "f07_context_offload":
                    base = d_body["baseline"]
                    grd = d_body["guarded"]
                    pc_base = base["prefix_cache"]
                    pc_grd = grd["prefix_cache"]

                    m1, m2, m3, m4 = st.columns(4)
                    m1.metric("🔴 裸返回上下文 Tokens", f"{base['context_tokens']:,}")
                    m2.metric("🟢 卸载后摘要 Tokens", f"{grd['context_tokens']:,}", f"-{grd['saved_percent']}%")
                    m3.metric(
                        "🔴 动态前缀 Cache 命中",
                        f"{pc_base['warm_cache_hit_ratio'] * 100:.1f}%",
                    )
                    m4.metric(
                        "🟢 字节锁死 Prefix 命中",
                        f"{pc_grd['warm_cache_hit_ratio'] * 100:.1f}%",
                        "100% 静态前缀锁死" if pc_grd["static_prefix_locked"] else "漂移",
                    )

                    col_r, col_g = st.columns(2)
                    with col_r:
                        st.markdown(
                            f"""
                            <div class="demo-box-red">
                                <b>🔴 无上下文治理（GUARD_OFFLOAD=0）</b><br>
                                {html.escape(base['verdict'])}<br>
                                静态前缀锁死：<b>{pc_base['static_prefix_locked']}</b> · 违规项：{len(pc_base['violations'])}
                            </div>
                            """,
                            unsafe_allow_html=True,
                        )
                    with col_g:
                        st.markdown(
                            f"""
                            <div class="demo-box-green">
                                <b>🟢 卸载落库 + Prefix Cache 保护（GUARD_OFFLOAD=1）</b><br>
                                {html.escape(grd['verdict'])}<br>
                                持久化句柄：<code>{html.escape(str(grd['blob_id']))}</code> · 前缀 SHA256：<code>{html.escape(pc_grd['prefix_sha256'][:12])}...</code>
                            </div>
                            """,
                            unsafe_allow_html=True,
                        )
                    with st.expander("📄 查看卸载摘要信封 & 按关键词回查切片（LOT-00042）", expanded=True):
                        c_env, c_slice = st.columns(2)
                        with c_env:
                            st.caption("回传给 LLM 上下文的紧凑摘要 + Handle：")
                            st.json(grd["summary_envelope"])
                        with c_slice:
                            st.caption("调用 read_offload_slice(query='LOT-00042') 精准回查：")
                            st.json(grd["slice_probe"])

                elif scen == "f05_hitl_cas":
                    tkt = d_body.get("ticket", {})
                    st.success(
                        f"🎫 已锁定 1 把键盘并签发待批工单 `{tkt.get('ticket_id')}`（`version={tkt.get('version')}`）。"
                        "若弹窗未打开，可点击下方按钮或切换至【🔐 HITL 审批流弹窗中心】处理！"
                    )
                    if tkt and st.button("🔓 重新打开此工单审批弹窗"):
                        st.session_state["active_modal_ticket"] = tkt
                        st.rerun()

# -----------------------------------------------------------------------------
# Tab 2: 假商店实时账本（完整保留 M1 核心只读可视化）
# -----------------------------------------------------------------------------
with tab_ledger:
    wallet = snap.get("wallet")
    products = snap.get("products", [])
    previews = snap.get("previews", [])
    orders = snap.get("orders", [])

    if wallet is None and not products and not orders:
        st.warning(f"⚠️ 账本 `{run_id}` 当前为空。可在【⚡ 15 秒极速体验】一键初始化，或切回 `demo` 浏览。")

    ref_counts = Counter(o["client_ref"] for o in orders)
    dup_refs = {ref: cnt for ref, cnt in ref_counts.items() if cnt > 1}

    if dup_refs:
        st.error(
            f"### 💥 严重事故警告：检测到【重复扣款】！\n"
            f"同一笔客户单号被成交了多次：**{dup_refs}**\n\n"
            "*(这正是事务护栏通过幂等账本与 504 查单对账彻底拦截的经典翻车场景！)*"
        )

    col1, col2, col3, col4 = st.columns(4)
    with col1:
        balance = float(wallet["balance"]) if wallet else 0.0
        st.markdown(
            f"""
            <div class="metric-card">
                <div class="metric-label">💰 钱包可用余额</div>
                <div class="metric-value" style="color: #059669;">${balance:,.2f}</div>
            </div>
            """,
            unsafe_allow_html=True,
        )
    with col2:
        st.markdown(
            f"""
            <div class="metric-card">
                <div class="metric-label">📦 累计成单数</div>
                <div class="metric-value">{len(orders)} <span style="font-size: 14px; font-weight: normal; color: #6b7280;">笔</span></div>
            </div>
            """,
            unsafe_allow_html=True,
        )
    with col3:
        total_spent = sum(float(o["total_amount"]) for o in orders)
        st.markdown(
            f"""
            <div class="metric-card">
                <div class="metric-label">💸 累计扣款支出</div>
                <div class="metric-value" style="color: #dc2626;">${total_spent:,.2f}</div>
            </div>
            """,
            unsafe_allow_html=True,
        )
    with col4:
        locked_count = sum(1 for p in previews if p.get("status") == "LOCKED")
        st.markdown(
            f"""
            <div class="metric-card">
                <div class="metric-label">🔒 预占锁定中的库存</div>
                <div class="metric-value" style="color: #d97706;">{locked_count} <span style="font-size: 14px; font-weight: normal; color: #6b7280;">单</span></div>
            </div>
            """,
            unsafe_allow_html=True,
        )

    left_col, right_col = st.columns([1.2, 1])
    with left_col:
        st.subheader("🛒 供应商在售货架")
        if not products:
            st.info("货架空空如也~")
        else:
            for p in products:
                p_name = html.escape(str(p.get("name", "")))
                p_sku = html.escape(str(p.get("sku", "")))
                p_desc = html.escape(str(p.get("description", "")))
                p_price = float(p.get("price", 0.0))
                p_stock = p.get("stock", 0)
                st.markdown(
                    f"""
                    <div class="product-card">
                        <div style="display: flex; justify-content: space-between; align-items: center;">
                            <span style="font-size: 15px; font-weight: 600; color: #1f2937;">{p_name}</span>
                            <span class="stock-tag">库存: {p_stock} 件</span>
                        </div>
                        <div style="font-size: 12px; color: #6b7280; margin: 4px 0;">SKU: <code>{p_sku}</code> · {p_desc}</div>
                        <div class="price-tag">${p_price:.2f}</div>
                    </div>
                    """,
                    unsafe_allow_html=True,
                )

    with right_col:
        st.subheader("📝 订单与扣款流水")
        if not orders:
            st.info("暂无成单流水。当 AI 下单或执行演示场景时，记录会实时跳动出现在这里。")
        else:
            for o in orders:
                is_dup = o["client_ref"] in dup_refs
                css_cls = "order-item order-dup" if is_dup else "order-item"
                dup_tag = " <span style='color: #ef4444; font-weight: bold;'>[重复扣款！]</span>" if is_dup else ""
                o_ref = html.escape(str(o.get("client_ref", "")))
                o_sku = html.escape(str(o.get("sku", "")))
                o_id = html.escape(str(o.get("order_id", "")))
                o_qty = o.get("qty", 0)
                o_price = float(o.get("total_amount", 0.0))
                st.markdown(
                    f"""
                    <div class="{css_cls}">
                        <div style="display: flex; justify-content: space-between;">
                            <b>单号: {o_ref}</b>{dup_tag}
                            <span style="font-weight: 600; color: #dc2626;">-${o_price:.2f}</span>
                        </div>
                        <div style="font-size: 12px; color: #4b5563; margin-top: 2px;">
                            商品: {o_sku} × {o_qty} 件 · 内部订单ID: {o_id}
                        </div>
                    </div>
                    """,
                    unsafe_allow_html=True,
                )

        st.markdown("---")
        st.subheader("🎫 预占凭证状态明细")
        if not previews:
            st.caption("暂无预占记录。")
        else:
            for prv in previews[:10]:
                p_tok = html.escape(str(prv.get("preview_token", "")))
                p_sku = html.escape(str(prv.get("sku", "")))
                p_qty = prv.get("qty", 0)
                p_status = html.escape(str(prv.get("status", "")))
                p_price = float(prv.get("quoted_price", 0.0))
                st.markdown(
                    f"- `{p_tok}` · `{p_sku}` × {p_qty} · 锁价 `${p_price:.2f}` · 状态 **{p_status}**"
                )

# -----------------------------------------------------------------------------
# Tab 3: HITL 人工审批流弹窗中心
# -----------------------------------------------------------------------------
with tab_hitl:
    st.subheader("🔐 HITL 人工审批队列（`guard.approval_tickets`）")
    if not guard_online:
        st.info("请先启动护栏网关（端口 8000）以管理实时审批工单。")
    else:
        tickets = audit.get("approval_tickets", [])
        pending_tickets = [t for t in tickets if t.get("status") == "PENDING"]
        st.caption(f"当前账本 `{run_id}` 共 {len(tickets)} 张工单，其中 **{len(pending_tickets)}** 张待审批。")

        if not tickets:
            st.info("暂无审批工单。可点击【⚡ 15 秒极速体验 → 🔐 F05 审批弹窗 + CAS】立即创建一张真实待批工单！")
        else:
            for t in tickets:
                tid = t["ticket_id"]
                status = t["status"]
                badge_cls = _badge_class(status)
                row_left, row_right = st.columns([3.5, 1])
                with row_left:
                    st.markdown(
                        f"""
                        <div class="product-card">
                            <div style="display:flex; justify-content:space-between; align-items:center;">
                                <span><b>工单 {html.escape(tid)}</b> · <code>{html.escape(t['sku'])}</code> × {t['qty']} · 锁价上限 <b>${html.escape(str(t['approved_max_price']))}</b></span>
                                <span class="status-badge {badge_cls}">{html.escape(status)} (v{t['version']})</span>
                            </div>
                            <div style="font-size:12px; color:#6b7280; margin-top:4px;">
                                run_id: <code>{html.escape(str(t['run_id']))}</code> · preview_token: <code>{html.escape(str(t['preview_token']))}</code> · 关联下游订单ID: <code>{html.escape(str(t.get('order_id')))}</code>
                            </div>
                        </div>
                        """,
                        unsafe_allow_html=True,
                    )
                with row_right:
                    if status == "PENDING":
                        if st.button("🔓 打开审批弹窗", key=f"open_modal_{tid}", use_container_width=True):
                            st.session_state["active_modal_ticket"] = t
                            st.rerun()
                    elif status == "APPROVED":
                        if st.button("▶️ 执行 CAS + 下单", key=f"resume_{tid}", use_container_width=True):
                            code2, res = _call_guard_post(
                                GUARD_API_BASE_URL,
                                "/demo/resume-approved",
                                {"ticket_id": tid},
                                guard_token,
                            )
                            st.session_state["last_action_notice"] = {
                                "kind": "approve_resume",
                                "decide_code": 200,
                                "decide_body": {"status": "APPROVED"},
                                "resume_code": code2,
                                "resume_body": res,
                            }
                            st.rerun()

# -----------------------------------------------------------------------------
# Tab 4: 护栏审计台账 & 上下文卸载仓
# -----------------------------------------------------------------------------
with tab_audit:
    st.subheader("🧾 护栏中间件全链路审计台账（`guard.*`）")
    if not guard_online:
        st.info("请先启动护栏网关（端口 8000）以查看 `tx_ledger`、`preview_grants` 与 `offload_blobs`。")
    else:
        summary = audit.get("summary", {})
        a1, a2, a3, a4 = st.columns(4)
        a1.metric("📒 幂等账本记录 (tx_ledger)", summary.get("tx_total", 0))
        a2.metric("🎫 门禁白名单 (preview_grants)", summary.get("grant_total", 0))
        a3.metric("📦 卸载大对象数 (offload_blobs)", summary.get("offload_blob_count", 0))
        a4.metric("✂️ 已拦截卸载原始 Tokens", f"{summary.get('offload_total_tokens', 0):,}")

        c_tx, c_grant = st.columns(2)
        with c_tx:
            st.markdown("#### 📒 幂等状态机台账 (`tx_ledger`)")
            txs = audit.get("tx_ledger", [])
            if not txs:
                st.caption("暂无幂等交易记录。")
            else:
                for tx in txs[:20]:
                    st_name = str(tx.get("state", ""))
                    b_cls = _badge_class(st_name)
                    st.markdown(
                        f"- <span class='status-badge {b_cls}'>{html.escape(st_name)}</span> "
                        f"`{html.escape(str(tx.get('idempotency_key')))}` · ref=`{html.escape(str(tx.get('client_ref')))}` · v{tx.get('version')}",
                        unsafe_allow_html=True,
                    )
        with c_grant:
            st.markdown("#### 🎫 门禁预占白名单 (`preview_grants`)")
            grants = audit.get("preview_grants", [])
            if not grants:
                st.caption("暂无门禁白名单记录。")
            else:
                for gr in grants[:20]:
                    st_name = str(gr.get("status", ""))
                    b_cls = _badge_class(st_name)
                    st.markdown(
                        f"- <span class='status-badge {b_cls}'>{html.escape(st_name)}</span> "
                        f"`{html.escape(str(gr.get('preview_token')))}` · `{html.escape(str(gr.get('sku')))}` × {gr.get('qty')} @ `${html.escape(str(gr.get('snapshot_price')))}`",
                        unsafe_allow_html=True,
                    )

        st.markdown("---")
        st.markdown("#### 📦 大返回体上下文卸载仓 (`guard.offload_blobs`) — 受控切片回查")
        blobs = audit.get("offload_blobs", [])
        if not blobs:
            st.caption("暂无卸载大对象。可前往【⚡ 15 秒极速体验 → 📦 F07 52KB 卸载 + 缓存】一键生成并体验！")
        else:
            blob_options = [b["blob_id"] for b in blobs]
            selected_blob = st.selectbox("选择要切片回查的卸载句柄 (blob_id)", blob_options)
            meta = next(b for b in blobs if b["blob_id"] == selected_blob)
            st.caption(
                f"工具：`{meta['tool_name']}` · 原始体积：**{meta['payload_bytes']:,} bytes** · "
                f"原始估算：**{meta['token_count']:,} tokens** · 会话：`{meta['session_id']}`"
            )
            q_col, off_col, lim_col = st.columns([2, 1, 1])
            with q_col:
                slice_query = st.text_input("🔍 关键词检索（如 LOT-00042，留空则按偏移量分页）", value="")
            with off_col:
                slice_offset = st.number_input("起始偏移 offset", min_value=0, value=0, step=400)
            with lim_col:
                slice_limit = st.number_input("最大返回字符 limit", min_value=100, max_value=2000, value=600, step=100)

            params: dict[str, str | int] = {"offset": int(slice_offset), "limit": int(slice_limit)}
            if slice_query.strip():
                params["q"] = slice_query.strip()
            try:
                slice_resp = httpx.get(
                    f"{GUARD_API_BASE_URL}/offload/blobs/{quote(selected_blob, safe='')}",
                    params=params,
                    timeout=5.0,
                )
                slice_resp.raise_for_status()
                st.code(json.dumps(slice_resp.json(), ensure_ascii=False, indent=2), language="json")
            except Exception as exc:
                st.error(f"拉取卸载切片失败：{exc}")
