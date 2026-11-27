import html
import os
from collections import Counter
from urllib.parse import quote

import httpx
import streamlit as st

# 页面基础配置：宽屏模式、定制图标与标题
st.set_page_config(
    page_title="Agent 交易护栏 · 仿真沙盒账本",
    page_icon="🛡️",
    layout="wide",
    initial_sidebar_state="expanded"
)

API_BASE_URL = os.getenv("LEDGER_API_BASE_URL", "http://127.0.0.1:8001").rstrip("/")

# 注入现代极简卡片 CSS，彻底摆脱原生表格的冰冷感
st.markdown("""
<style>
    /* 全局背景与卡片阴影 */
    .metric-card {
        background: #ffffff;
        border-radius: 12px;
        padding: 18px 22px;
        box-shadow: 0 4px 16px rgba(0, 0, 0, 0.05);
        border: 1px solid #f0f0f4;
        margin-bottom: 12px;
    }
    .metric-label {
        font-size: 13px;
        color: #6b7280;
        font-weight: 500;
        margin-bottom: 4px;
    }
    .metric-value {
        font-size: 26px;
        font-weight: 700;
        color: #111827;
    }
    /* 货架商品卡片 */
    .product-card {
        background: #fdfdfd;
        border-radius: 10px;
        border: 1px solid #e5e7eb;
        padding: 14px;
        margin-bottom: 10px;
        transition: transform 0.2s, box-shadow 0.2s;
    }
    .product-card:hover {
        transform: translateY(-2px);
        box-shadow: 0 6px 14px rgba(0,0,0,0.06);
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
    /* 订单流水项 */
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
</style>
""", unsafe_allow_html=True)

# 侧边栏：操作说明与场景引导
with st.sidebar:
    st.markdown("### 🎮 仿真沙盒控制台")
    st.info("💡 **这是做什么的？**\n\nAI 在替你采购时，如果网络卡顿它可能盲目重试，导致**同一笔订单被扣款两次**！这个页面实时展示沙盒里的假货架和扣款流水。")
    run_id = st.text_input("📦 测试隔离账本号 (run_id)", value="demo", help="支持多会话隔离").strip() or "demo"
    st.markdown("---")
    st.markdown("🔗 **接口状态**")
    st.caption(f"假商店地址: `{API_BASE_URL}`")
    if st.button("🔄 刷新最新账本数据", use_container_width=True):
        st.rerun()

# 页面顶部 Header
st.title("🛡️ agent-tx-guard · 假商店交易账本看板")
st.caption("实时监控 AI 采购 Agent 的每一个动作：查价、预占库存、下单扣款与异常对账。")

# 获取数据
snapshot_url = f"{API_BASE_URL}/sandbox/{quote(run_id, safe='')}/snapshot"
try:
    resp = httpx.get(snapshot_url, timeout=5.0)
    resp.raise_for_status()
    snap = resp.json()
except Exception as exc:
    st.error(f"🚨 **无法连接到假商店 API**：请确认已在终端启动了假商店服务（`{API_BASE_URL}`）。\n\n*错误详情: {exc}*")
    st.stop()

wallet = snap.get("wallet")
products = snap.get("products", [])
previews = snap.get("previews", [])
orders = snap.get("orders", [])

if wallet is None and not products and not orders:
    st.warning(f"⚠️ 账本 `{run_id}` 当前为空。可以在终端调用 `/admin/seed` 或者切回 `demo` 体验。")

# 统计重复扣款异常
ref_counts = Counter(o["client_ref"] for o in orders)
dup_refs = {ref: cnt for ref, cnt in ref_counts.items() if cnt > 1}

if dup_refs:
    st.error(f"""
    ### 💥 严重事故警告：检测到【重复扣款】！
    AI 触发了重复下单，同一笔客户单号被成交了多次：
    **{dup_refs}**
    *(这正是我们在 M1 事务护栏中通过幂等账本与 504 查单对账彻底拦截的经典翻车场景！)*
    """)

# 核心财务指标卡片
col1, col2, col3, col4 = st.columns(4)
with col1:
    balance = float(wallet["balance"]) if wallet else 0.0
    st.markdown(f"""
    <div class="metric-card">
        <div class="metric-label">💰 钱包可用余额</div>
        <div class="metric-value" style="color: #059669;">${balance:,.2f}</div>
    </div>
    """, unsafe_allow_html=True)

with col2:
    st.markdown(f"""
    <div class="metric-card">
        <div class="metric-label">📦 累计成单数</div>
        <div class="metric-value">{len(orders)} <span style="font-size: 14px; font-weight: normal; color: #6b7280;">笔</span></div>
    </div>
    """, unsafe_allow_html=True)

with col3:
    total_spent = sum(float(o["total_amount"]) for o in orders)
    st.markdown(f"""
    <div class="metric-card">
        <div class="metric-label">💸 累计扣款支出</div>
        <div class="metric-value" style="color: #dc2626;">${total_spent:,.2f}</div>
    </div>
    """, unsafe_allow_html=True)

with col4:
    locked_count = sum(1 for p in previews if p.get("status") == "LOCKED")
    st.markdown(f"""
    <div class="metric-card">
        <div class="metric-label">🔒 预占锁定中的库存</div>
        <div class="metric-value" style="color: #d97706;">{locked_count} <span style="font-size: 14px; font-weight: normal; color: #6b7280;">单</span></div>
    </div>
    """, unsafe_allow_html=True)

st.markdown("<br>", unsafe_allow_html=True)

# 左右布局：左边货架商品，右边实时扣款流水
left_col, right_col = st.columns([1.2, 1])

with left_col:
    st.subheader("🛒 供应商在售货架")
    if not products:
        st.info("货架空空如也~")
    else:
        for p in products:
            p_name = html.escape(str(p.get('name', '')))
            p_sku = html.escape(str(p.get('sku', '')))
            p_desc = html.escape(str(p.get('description', '')))
            p_price = float(p.get('price', 0.0))
            p_stock = p.get('stock', 0)
            st.markdown(f"""
            <div class="product-card">
                <div style="display: flex; justify-content: space-between; align-items: center;">
                    <span style="font-size: 15px; font-weight: 600; color: #1f2937;">{p_name}</span>
                    <span class="stock-tag">库存: {p_stock} 件</span>
                </div>
                <div style="font-size: 12px; color: #6b7280; margin: 4px 0;">SKU: <code>{p_sku}</code> · {p_desc}</div>
                <div class="price-tag">${p_price:.2f}</div>
            </div>
            """, unsafe_allow_html=True)

with right_col:
    st.subheader("📝 订单与扣款流水")
    if not orders:
        st.info("暂无成单流水。当 AI 开始下单时，记录会实时跳动出现在这里。")
    else:
        # 后端已按 order_id DESC 返回最新订单在前，直接正序渲染即可
        for o in orders:
            is_dup = o["client_ref"] in dup_refs
            css_cls = "order-item order-dup" if is_dup else "order-item"
            dup_tag = " <span style='color: #ef4444; font-weight: bold;'>[重复扣款！]</span>" if is_dup else ""
            o_ref = html.escape(str(o.get('client_ref', '')))
            o_sku = html.escape(str(o.get('sku', '')))
            o_id = html.escape(str(o.get('order_id', '')))
            o_qty = o.get('qty', 0)
            o_price = float(o.get('total_amount', 0.0))
            st.markdown(f"""
            <div class="{css_cls}">
                <div style="display: flex; justify-content: space-between;">
                    <b>单号: {o_ref}</b>{dup_tag}
                    <span style="font-weight: 600; color: #dc2626;">-${o_price:.2f}</span>
                </div>
                <div style="font-size: 12px; color: #4b5563; margin-top: 2px;">
                    商品: {o_sku} × {o_qty} 件 · 内部订单ID: {o_id}
                </div>
            </div>
            """, unsafe_allow_html=True)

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
