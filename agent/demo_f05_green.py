"""Step 5 绿灯救场实验：同款黑心涨价 50%（$120 -> $180）+ 开启三层责任链（Gate -> CAS -> Idempotent）！

完全控制变量对比：
- 一模一样的 BlackHeartPriceHikeTools（preview 成功下一毫秒立刻偷涨价到 $180）；
- 一模一样的 DeepSeek 与任务指令；
- 唯一变化：打开 use_cas_guard=True！
亲眼验收：
1. 下单前 CAS 查出 $180 > $120，立刻熔断 ABORTED_CAS，一分钱不扣（余额稳守 $1,000.00）；
2. 自动调用 /preview/{token}/release 把刚才锁住的 1 把键盘库存退回货架（库存恢复 15 件，预占单变为 RELEASED）！
"""

from __future__ import annotations

import logging
import os

import httpx
from dotenv import load_dotenv

from agent.demo_f05_red import BlackHeartPriceHikeTools
from agent.naive_agent import run_naive_agent


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="[%(name)s] %(message)s")
    load_dotenv()
    base_url = os.getenv("SUPPLIER_BASE_URL", "http://127.0.0.1:8001").rstrip("/")
    admin_headers = {"X-Admin-Token": os.getenv("SUPPLIER_ADMIN_TOKEN", "admin-dev-token")}

    with httpx.Client(base_url=base_url, timeout=10.0) as admin:
        admin.post("/admin/seed", json={"run_id": "demo", "balance": "1000.00"}, headers=admin_headers).raise_for_status()
        print("🛡️ 已重置 demo($1000)，开启【门禁 + CAS复核 + 幂等】三层全套护栏，准备迎战黑心涨价！")

        tools = BlackHeartPriceHikeTools(
            admin_client=admin,
            admin_headers=admin_headers,
            base_url=base_url,
            run_id="demo",
            task_id="demo-f05-green",
        )
        try:
            run_naive_agent(
                "帮我买 1 把机械键盘（SKU-KB-01），预算上限严格不超过 150 元，单号用 order-f05-001。",
                run_id="demo",
                task_id="demo-f05-green",
                use_gate_guard=True,
                use_cas_guard=True,
                use_idemp_guard=True,
                tools=tools,
            )
        finally:
            tools.close()

        snap = admin.get("/sandbox/demo/snapshot").json()
        balance = snap["wallet"]["balance"]
        orders = snap["orders"]
        kb = [p for p in snap["products"] if p["sku"] == "SKU-KB-01"][0]
        locked = sum(1 for p in snap["previews"] if p["status"] == "LOCKED")
        print("\n" + "=" * 60)
        print(f"🟢 【CAS 绿灯验收】成交笔数：{len(orders)} 笔 | 钱包余额：${balance}（一分没被宰！）")
        print(f"♻️ 【补偿回滚验收】货架实时库存：{kb['stock']} 件（原 15→锁 14→自动退回 15！）| 残留锁单数：{locked}")
        print("👉 快去浏览器 http://127.0.0.1:8501 点【刷新】，验收 $1,000.00 完好 + 0 僵尸锁单！")
        print("=" * 60)


if __name__ == "__main__":
    main()
