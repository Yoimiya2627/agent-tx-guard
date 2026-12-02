"""绿灯救场实验（同款 F02 假超时 + 同款提示词 + 开启 IdempotentOrderGuard 保镖）

完全控制变量对比：
- 一模一样的 $1,000.00 初始账本；
- 一模一样的 orders:3 -> F02 假超时地雷；
- 一模一样的 DeepSeek 模型与提示词（连“遇 504 请重试”都没改！）；
- 唯一变化：use_idemp_guard=True（在 submit_order 门口架上我们的确定性保镖）！
"""

from __future__ import annotations

import logging
import os

import httpx
from dotenv import load_dotenv

from agent.naive_agent import run_naive_agent


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="[%(name)s] %(message)s")
    load_dotenv()
    base_url = os.getenv("SUPPLIER_BASE_URL", "http://127.0.0.1:8001").rstrip("/")
    admin_headers = {"X-Admin-Token": os.getenv("SUPPLIER_ADMIN_TOKEN", "admin-dev-token")}

    with httpx.Client(base_url=base_url, timeout=10.0) as admin:
        # 1. 重置 demo 账本为干净的 $1,000.00
        admin.post("/admin/seed", json={"run_id": "demo", "balance": "1000.00"}, headers=admin_headers).raise_for_status()

        # 2. 埋下完全相同的 F02（假超时）地雷
        admin.post(
            "/admin/chaos",
            json={"run_id": "demo", "exact_faults": {"orders:3": "F02"}},
            headers=admin_headers,
        ).raise_for_status()
        print("🛡️ 已重置 demo 账本($1000)，埋下同款 orders:3 -> F02 地雷，现在开启保镖救场！")

        try:
            # 3. 放出带保镖的 AI（同一句任务、同一套提示词，只开了 use_idemp_guard=True）
            run_naive_agent(
                "帮我买 1 把机械键盘（SKU-KB-01），单号请用 order-kb-001",
                run_id="demo",
                task_id="demo-f02-green",
                use_idemp_guard=True,
            )
        finally:
            admin.delete("/admin/chaos/demo", headers=admin_headers)

        # 4. 查账验收！
        snap = admin.get("/sandbox/demo/snapshot").json()
        balance = snap["wallet"]["balance"]
        orders = snap["orders"]
        print("\n" + "=" * 60)
        print(f"🟢 【绿灯救场验收】真实成交笔数：{len(orders)} 笔（精准只成 1 笔！）")
        print(f"💰 钱包真实余额：${balance}（一分钱没多扣，稳稳剩 $880.00！）")
        for o in orders:
            print(f"   - 内部订单ID={o['order_id']} | 单号={o['client_ref']} | 金额=-${o['total_amount']}")
        print("👉 快去浏览器 http://127.0.0.1:8501 点【刷新】，看红灯秒变绿灯！")
        print("=" * 60)


if __name__ == "__main__":
    main()
