from datetime import datetime
from decimal import Decimal
import math

from pydantic import BaseModel, Field, model_validator

from mock_supplier.chaos import ALL_CHAOS_FAULTS, ENDPOINT_FAULTS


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
        description='Map "<endpoint>:<call_seq>" or "<endpoint>:*" to valid fault code.',
    )
    fault_rates: dict[str, float] = Field(
        default_factory=dict,
        description="Map valid fault code (F01..F04, F06..F07) to rate in [0.0, 1.0].",
    )

    @model_validator(mode="after")
    def validate_chaos_rules(self) -> "ChaosPolicyIn":
        # 1. Validate exact_faults keys & endpoint-compatible fault codes
        normalized_exact: dict[str, str] = {}
        for raw_key, raw_code in self.exact_faults.items():
            if ":" not in raw_key:
                raise ValueError(
                    f"Invalid exact_faults key {raw_key!r}: expected '<endpoint>:<call_seq|*>'."
                )
            endpoint, seq = raw_key.split(":", 1)
            if endpoint not in ENDPOINT_FAULTS:
                raise ValueError(
                    f"Unknown endpoint {endpoint!r} in exact_faults; "
                    f"allowed: {sorted(ENDPOINT_FAULTS)}."
                )
            if seq != "*" and not seq.isdigit():
                raise ValueError(
                    f"Invalid call_seq {seq!r} in exact_faults key {raw_key!r}: "
                    "must be '*' or a non-negative integer."
                )
            code = raw_code.strip().upper()
            if code not in ENDPOINT_FAULTS[endpoint]:
                raise ValueError(
                    f"Fault {code!r} is not valid for endpoint {endpoint!r}; "
                    f"allowed: {list(ENDPOINT_FAULTS[endpoint])}."
                )
            normalized_exact[f"{endpoint}:{seq}"] = code
        self.exact_faults = normalized_exact

        # 2. Validate fault_rates codes, bounds, and per-endpoint probability sum <= 1.0
        normalized_rates: dict[str, float] = {}
        for raw_code, rate in self.fault_rates.items():
            code = raw_code.strip().upper()
            if code not in ALL_CHAOS_FAULTS:
                raise ValueError(
                    f"Unknown or non-chaos fault code {code!r}; "
                    f"allowed: {sorted(ALL_CHAOS_FAULTS)} (F05 is injected via /admin/mutate)."
                )
            if not math.isfinite(rate) or rate < 0.0 or rate > 1.0:
                raise ValueError(
                    f"Invalid rate {rate!r} for fault {code!r}: must be within [0.0, 1.0]."
                )
            normalized_rates[code] = float(rate)

        for endpoint, codes in ENDPOINT_FAULTS.items():
            total = sum(normalized_rates.get(c, 0.0) for c in codes)
            if total > 1.0 + 1e-9:
                raise ValueError(
                    f"Cumulative fault_rates for endpoint {endpoint!r} ({list(codes)}) "
                    f"equals {total:.4f}, which exceeds 1.0."
                )
        self.fault_rates = normalized_rates
        return self


class ChaosPolicyOut(ChaosPolicyIn):
    pass
