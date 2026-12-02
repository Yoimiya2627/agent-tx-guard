"""红灯引爆实验（F02 假超时 → 裸 AI 重复扣款翻车现场）

流程（总共不到 40 行）：
1. 用管理员令牌重置 demo 账本（钱包恢复 $1,000.00，货架重置）；
2. 给假商店埋下精准地雷：第 3 次 HTTP 调用（首次下单 orders:3）触发 F02 假超时
   ——假商店先真实扣走 $120 并成单，再故意返回 504 Gateway Timeout；
3. 放出不穿防弹衣的裸 AI，让它买 1 把机械键盘（单号 order-kb-001）；
4. 查账验收，亲眼看钱包被扣成 $760（双花 -$240），再去 8501 网页看红色警报！
"""

from __future__ import annotations

import logging
import os

import httpx
from dotenv import load_dotenv

from agent.naive_agent import run_naive_agent
from guard.flags import GuardFlags


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="[%(name)s] %(message)s")
    load_dotenv()
    base_url = os.getenv("SUPPLIER_BASE_URL", "http://127.0.0.1:8001").rstrip("/")
    admin_headers = {"X-Admin-Token": os.getenv("SUPPLIER_ADMIN_TOKEN", "admin-dev-token")}

    with httpx.Client(base_url=base_url, timeout=10.0) as admin:
        # 1. 重置 demo 账本为干净的 $1,000.00
        admin.post("/admin/seed", json={"run_id": "demo", "balance": "1000.00"}, headers=admin_headers).raise_for_status()

        # 2. 埋雷：orders:3 触发 F02（已扣款但假装返回 504）
        admin.post(
            "/admin/chaos",
            json={"run_id": "demo", "exact_faults": {"orders:3": "F02"}},
            headers=admin_headers,
        ).raise_for_status()
        print("💣 已重置 demo 账本($1000)，并在 orders:3 埋下 F02（假超时）地雷！")

        try:
            # 3. 放出裸 AI 买 1 把 120 块的机械键盘（显式全关护栏）
            run_naive_agent(
                "帮我买 1 把机械键盘（SKU-KB-01），单号请用 order-kb-001",
                run_id="demo",
                task_id="demo-f02-red",
                flags=GuardFlags.all_off(),
            )
        finally:
            # 4. 拆除地雷，防止影响后续测试
            admin.delete("/admin/chaos/demo", headers=admin_headers)

        # 5. 拉取真实账本快照，揭晓翻车惨状！
        snap = admin.get("/sandbox/demo/snapshot").json()
        balance = snap["wallet"]["balance"]
        orders = snap["orders"]
        print("\n" + "=" * 60)
        print(f"🚨 【翻车查账结果】真实成交笔数：{len(orders)} 笔（本应只有 1 笔！）")
        print(f"💸 钱包真实余额：${balance}（本应剩 $880.00，白白多扣了 $120.00！）")
        for o in orders:
            print(f"   - 内部订单ID={o['order_id']} | 单号={o['client_ref']} | 金额=-${o['total_amount']}")
        print("👉 快去浏览器 http://127.0.0.1:8501 点【刷新】，围观红色事故警报！")
        print("=" * 60)


if __name__ == "__main__":
    main()
