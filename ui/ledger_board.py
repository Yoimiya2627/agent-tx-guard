import os
from collections import Counter
from urllib.parse import quote

import httpx
import streamlit as st

API_BASE_URL = os.getenv("LEDGER_API_BASE_URL", "http://127.0.0.1:8001").rstrip("/")

st.set_page_config(page_title="agent-tx-guard | Sandbox Ledger", layout="wide")
st.title("agent-tx-guard · 只读假账本看板 (Step 1)")
st.caption(f"Pure httpx read-only view → `{API_BASE_URL}`")

ctrl_left, ctrl_right = st.columns([3, 1])
run_id = ctrl_left.text_input("Sandbox run_id", value="demo").strip() or "demo"
ctrl_right.markdown("<br>", unsafe_allow_html=True)
ctrl_right.button("刷新账本", width="stretch")

snapshot_url = f"{API_BASE_URL}/sandbox/{quote(run_id, safe='')}/snapshot"
try:
    resp = httpx.get(snapshot_url, timeout=5.0)
    resp.raise_for_status()
    snap = resp.json()
except httpx.HTTPError as exc:
    st.error(f"无法连接账本接口 `{snapshot_url}`: {exc}")
    st.stop()

wallet = snap.get("wallet")
products = snap.get("products", [])
previews = snap.get("previews", [])
orders = snap.get("orders", [])

if wallet is None and not products and not orders:
    st.info(f"未找到 run_id=`{run_id}` 的初始化账本数据（请先调用 `/admin/seed` 或切换为 `demo`）。")

ref_counts = Counter(o["client_ref"] for o in orders)
dup_refs = {ref: cnt for ref, cnt in ref_counts.items() if cnt > 1}
if dup_refs:
    st.error(f"检测到重复扣款（同一 client_ref 多次成单）: {dup_refs}")

m1, m2, m3, m4 = st.columns(4)
m1.metric("钱包余额", f"${float(wallet['balance']):,.2f}" if wallet else "N/A")
m2.metric("累计成单数", len(orders))
m3.metric("累计扣款总额", f"${sum(float(o['total_amount']) for o in orders):,.2f}")
m4.metric("预占锁单中", sum(1 for p in previews if p["status"] == "LOCKED"))

left, right = st.columns(2)
with left:
    st.subheader("货架库存 (supplier.products)")
    st.dataframe(products, width="stretch", hide_index=True)

with right:
    st.subheader("订单扣款流水 (supplier.orders)")
    st.dataframe(orders, width="stretch", hide_index=True)

if previews:
    with st.expander(f"预占锁库存记录 ({len(previews)})", expanded=False):
        st.dataframe(previews, width="stretch", hide_index=True)
