"""假商店 HTTP 工具层（agent/tools.py）。

严格遵循 SPEC.md 单向依赖边界：
- 底层 `HttpSupplierClient` 位于 `guard/client.py`；
- `agent.tools.SupplierTools` 作为向后兼容的薄包装导出，供 Agent 层与演示脚本使用。
"""

from __future__ import annotations

from guard.client import HttpSupplierClient, SupplierClient


class SupplierTools(HttpSupplierClient):
    """Agent 层使用的假商店 HTTP 客户端（继承自 guard.client.HttpSupplierClient）。"""


__all__ = ["SupplierClient", "HttpSupplierClient", "SupplierTools"]


if __name__ == "__main__":
    tools = SupplierTools(run_id="demo")
    try:
        print("1) 逛货架 list_items:")
        print(tools.list_items(q="keyboard"))

        print("\n2) 锁一把键盘的库存 preview_order:")
        print(tools.preview_order(sku="SKU-KB-01", qty=1))
    finally:
        tools.close()
