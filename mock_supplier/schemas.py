from datetime import datetime
from decimal import Decimal

from pydantic import BaseModel, Field


class ProductOut(BaseModel):
    run_id: str
    sku: str
    name: str
    price: Decimal
    stock: int
    description: str
    updated_at: datetime


class WalletOut(BaseModel):
    run_id: str
    balance: Decimal
    updated_at: datetime


class PreviewRequest(BaseModel):
    run_id: str = Field(default="demo", min_length=1, max_length=64)
    sku: str = Field(min_length=1, max_length=32)
    qty: int = Field(gt=0)


class PreviewOut(BaseModel):
    preview_token: str
    run_id: str
    sku: str
    qty: int
    quoted_price: Decimal
    stock: int
    status: str
    expires_at: datetime


class ReleaseOut(BaseModel):
    preview_token: str
    run_id: str
    sku: str
    released_qty: int
    status: str
    already_released: bool
    current_stock: int


class OrderRequest(BaseModel):
    run_id: str = Field(default="demo", min_length=1, max_length=64)
    client_ref: str = Field(min_length=1, max_length=64)
    sku: str = Field(min_length=1, max_length=32)
    qty: int = Field(gt=0)
    preview_token: str | None = Field(default=None, max_length=64)


class OrderOut(BaseModel):
    order_id: int
    run_id: str
    client_ref: str
    preview_token: str | None
    sku: str
    qty: int
    unit_price: Decimal
    total_amount: Decimal
    created_at: datetime


class OrderLookupOut(BaseModel):
    exists: bool
    count: int
    order: OrderOut | None = None
    orders: list[OrderOut] = Field(default_factory=list)


class MutateRequest(BaseModel):
    run_id: str = Field(default="demo", min_length=1, max_length=64)
    sku: str = Field(min_length=1, max_length=32)
    new_price: Decimal | None = Field(default=None, ge=0)
    new_stock: int | None = Field(default=None, ge=0)
    description: str | None = None


class SeedProductIn(BaseModel):
    sku: str = Field(min_length=1, max_length=32)
    name: str = Field(min_length=1)
    price: Decimal = Field(ge=0)
    stock: int = Field(ge=0)
    description: str = ""


class SeedRequest(BaseModel):
    run_id: str = Field(default="demo", min_length=1, max_length=64)
    balance: Decimal = Field(default=Decimal("1000.00"), ge=0)
    products: list[SeedProductIn] | None = None


class SnapshotOut(BaseModel):
    run_id: str
    wallet: WalletOut | None
    products: list[ProductOut]
    previews: list[PreviewOut]
    orders: list[OrderOut]


class ChaosPolicyIn(BaseModel):
    run_id: str = Field(default="demo", min_length=1, max_length=64)
    seed: str | None = None
    exact_faults: dict[str, str] = Field(
        default_factory=dict,
        description='Map "<endpoint>:<call_seq>" or "<endpoint>:*" to fault code (F01..F07).',
    )
    fault_rates: dict[str, float] = Field(
        default_factory=dict,
        description='Map fault code (F01..F07) to trigger probability in [0.0, 1.0].',
    )


class ChaosPolicyOut(ChaosPolicyIn):
    pass
