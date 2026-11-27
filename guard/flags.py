"""4 独立环境变量开关（对应 SPEC.md 的 GuardFlags 规范）。

通过环境变量一键开关任意一层护栏，专门用来做 A/B 对照实验和消融实验：
- GUARD_GATE=1|0    : 前置门禁（防 F01 跳步 / 伪造凭证 / 改数量）
- GUARD_CAS=1|0     : 审批乐观锁 + 下单前 CAS 实时复核（防 F05 涨价漂移）
- GUARD_IDEMP=1|0   : 端到端幂等账本 + 504 查单对账（防 F02 双花 / F03 漏单 / F04 盲猜）
- GUARD_OFFLOAD=1|0 : 大返回体卸载与上下文保护（M2 阶段接入，防 F07）
"""

from __future__ import annotations

import os
from dataclasses import dataclass


def _env_bool(name: str, default: bool = True) -> bool:
    raw = os.getenv(name)
    if raw is None:
        return default
    return raw.strip().lower() in {"1", "true", "yes", "on"}


@dataclass(frozen=True)
class GuardFlags:
    gate: bool = True
    idemp: bool = True
    cas: bool = True
    offload: bool = True

    @classmethod
    def from_env(cls) -> "GuardFlags":
        return cls(
            gate=_env_bool("GUARD_GATE", True),
            idemp=_env_bool("GUARD_IDEMP", True),
            cas=_env_bool("GUARD_CAS", True),
            offload=_env_bool("GUARD_OFFLOAD", True),
        )

    @classmethod
    def all_off(cls) -> "GuardFlags":
        """裸 AI 基线组：4 个护栏全关。"""
        return cls(gate=False, idemp=False, cas=False, offload=False)

    @classmethod
    def all_on(cls) -> "GuardFlags":
        """全副武装实验组：4 个护栏全开。"""
        return cls(gate=True, idemp=True, cas=True, offload=True)
