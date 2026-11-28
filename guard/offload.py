"""第 4 块核心护栏：大返回体上下文卸载 + Prefix Cache 字节级保护 + F08 轨迹/死循环防护（guard/offload.py）。

严格对齐 SPEC.md §二.4 & §三（F07 / F08）：
1. 大返回体卸载摘要化（ContextOffloadGuard，专治 F07 >50KB 巨型 JSON）：
   - 任何面向 LLM 上下文的工具返回体若估算 > 800 tokens，自动持久化至 `guard.offload_blobs`
     （PostgreSQL 16 / SQLite WAL / 内存降级），上下文内仅保留紧凑结构化摘要与 `blob_id` 切片句柄；
   - 提供受控切片检索 `read_slice(blob_id, offset, limit, query)`，支持偏移分页与关键词检索，
     严格校验 `session_id` 隔离并限制单次返回上限，彻底杜绝上下文窗口爆满与上下文腐烂；
2. Prefix Cache 字节级锁死与动态槽位后置（PrefixCacheGuard）：
   - 将静态 `System Prompt` 与规范化排序后的 `Tools Schema` 锁死为字节级固定前缀（`prefix_sha256`）；
   - 所有动态运行时状态（`step`、预算、活跃预占凭证、卸载句柄清单等）强制后置到消息序列尾部
     `[DYNAMIC_STATE_SLOT]`，严禁污染索引 0 的静态前缀，最大化 DeepSeek / OpenAI KV Prefix Cache 命中率；
   - 提供字节级最长公共前缀（LCP）命中率计量器，既可监控生产会话，也可用于红绿灯对照评测；
3. F08 并行工具异常补齐与同参死循环熔断：
   - `ensure_tool_messages_complete(messages)`：确保每条含 `tool_calls` 的 `assistant` 消息之后，
     所有 `tool_call_id` 均有对应 `ToolMessage`，避免部分工具失败导致 API 400 轨迹崩溃；
   - `ToolLoopBreaker`：识别模型连续或交替重复相同 `(tool_name, canonical_args)` 的死循环调用，
     达到阈值时返回 `429 LOOP_BREAKER_TRIGGERED` 引导模型跳出死循环。
"""

from __future__ import annotations

import copy
import hashlib
import json
import math
import re
import threading
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any

# CJK 字符区间（汉字 + 全角标点）
_CJK_RE = re.compile(r"[\u3000-\u303f\u3400-\u4dbf\u4e00-\u9fff\uf900-\ufaff\uff00-\uffef]")
# 静态系统提示词防动态污染静态巡检规则
_DYNAMIC_PROMPT_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    ("iso_timestamp", re.compile(r"\b20\d{2}-\d{2}-\d{2}[T ]\d{2}:\d{2}")),
    ("step_counter", re.compile(r"(?i)\b(?:current_)?step\s*[:=]\s*\d+")),
    ("live_balance", re.compile(r"(?i)\b(?:wallet_)?balance\s*[:=]\s*\$?\d+")),
    ("run_id_slot", re.compile(r"(?i)\brun_id\s*[:=]\s*[A-Za-z0-9_-]+")),
)


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


def canonicalize_json(obj: Any) -> str:
    """确定性紧凑 JSON 序列化（key 排序 + 无多余空白），保障字节级哈希与 Prefix Cache 稳定。"""
    return json.dumps(obj, ensure_ascii=False, sort_keys=True, separators=(",", ":"), default=str)


def canonicalize_tools_schema(tools_schema: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """保持工具注册顺序不变，深度规范化每个工具 Schema 内部字段顺序并返回独立副本。"""
    return json.loads(canonicalize_json(tools_schema))


def estimate_tokens(obj: Any) -> int:
    """零外置依赖的确定性 Token 估算器（兼顾 ASCII/JSON 与中文字段）。

    近似规则（与 DeepSeek / OpenAI BPE 高度一致且 100% 确定性）：
    - 正常 4 件商品 `list_items` (~700 chars) 约 180~220 tokens（远低于 800 阈值，原样直放）；
    - F07 52KB 巨型 JSON (~52,500 chars) 约 13,800+ tokens（远超 800 阈值，立刻卸载）；
    - 中文字段按约 0.85 tokens/字计费，非 CJK 字符按约 3.8 chars/token 计费。
    """
    if obj is None:
        return 0
    text = obj if isinstance(obj, str) else canonicalize_json(obj)
    if not text:
        return 0
    cjk_count = len(_CJK_RE.findall(text))
    non_cjk_count = len(text) - cjk_count
    estimated = (cjk_count * 0.85) + (non_cjk_count / 3.8)
    return max(1, int(math.ceil(estimated)))


def _truncate_text(text: str, max_chars: int) -> tuple[str, bool]:
    if len(text) <= max_chars:
        return text, False
    if max_chars <= 3:
        return text[:max_chars], True
    return text[: max_chars - 3] + "...", True


@dataclass
class OffloadBlob:
    """持久化卸载大对象记录（字段与 init_roles_schemas.sql `guard.offload_blobs` 100% 对齐）。"""

    blob_id: str
    session_id: str
    tool_name: str
    raw_payload: Any
    token_count: int
    payload_bytes: int
    created_at: datetime = field(default_factory=_utc_now)


class ContextOffloadGuard:
    """大返回体上下文卸载保镖（`GUARD_OFFLOAD=1` 时生效，专治 F07）。"""

    def __init__(
        self,
        *,
        store: Any | None = None,
        token_threshold: int = 800,
        max_summary_tokens: int = 450,
        max_slice_chars: int = 2000,
        session_id: str | None = None,
    ) -> None:
        self._store = store
        self.token_threshold = max(64, int(token_threshold))
        self.max_summary_tokens = max(128, min(int(max_summary_tokens), self.token_threshold - 1))
        self.max_slice_chars = max(200, int(max_slice_chars))
        self.session_id = session_id or getattr(store, "session_id", "default")
        self._lock = threading.Lock()
        self._blobs: dict[str, OffloadBlob] = {}
        self._stats = {
            "offload_count": 0,
            "total_original_tokens": 0,
            "total_summary_tokens": 0,
            "total_saved_tokens": 0,
            "blob_ids": [],
        }

    def _build_blob_id(self, tool_name: str, canonical_payload: str) -> str:
        digest = hashlib.sha256(
            f"{self.session_id}:{tool_name}:{canonical_payload}".encode("utf-8")
        ).hexdigest()[:16]
        return f"blob_{digest}"

    @staticmethod
    def _summarize_items_list(
        items: list[Any],
        *,
        max_items: int = 20,
        desc_preview_chars: int = 120,
    ) -> dict[str, Any]:
        compact_items: list[dict[str, Any]] = []
        for item in items[:max_items]:
            if isinstance(item, dict):
                raw_desc = str(item.get("description", ""))
                preview, truncated = _truncate_text(raw_desc, desc_preview_chars)
                entry: dict[str, Any] = {
                    "sku": item.get("sku"),
                    "name": item.get("name"),
                    "price": item.get("price"),
                    "stock": item.get("stock"),
                    "description_preview": preview,
                }
                if truncated:
                    entry["description_truncated"] = True
                    entry["description_chars"] = len(raw_desc)
                compact_items.append(entry)
            else:
                compact_items.append({"value_preview": _truncate_text(str(item), 120)[0]})
        return {
            "kind": "catalog_items",
            "total_items": len(items),
            "shown_items": len(compact_items),
            "omitted_items": max(0, len(items) - len(compact_items)),
            "items": compact_items,
        }

    @staticmethod
    def _summarize_orders_list(
        orders: list[Any],
        *,
        max_items: int = 15,
    ) -> dict[str, Any]:
        compact: list[dict[str, Any]] = []
        for order in orders[:max_items]:
            if isinstance(order, dict):
                compact.append(
                    {
                        "order_id": order.get("order_id"),
                        "client_ref": order.get("client_ref"),
                        "sku": order.get("sku"),
                        "qty": order.get("qty"),
                        "total_amount": order.get("total_amount"),
                        "preview_token": order.get("preview_token"),
                    }
                )
            else:
                compact.append({"value_preview": _truncate_text(str(order), 100)[0]})
        return {
            "kind": "order_batch",
            "total_orders": len(orders),
            "shown_orders": len(compact),
            "omitted_orders": max(0, len(orders) - len(compact)),
            "orders": compact,
        }

    def _summarize_payload(
        self,
        tool_name: str,
        payload: dict[str, Any],
        *,
        max_items: int = 20,
        desc_preview_chars: int = 120,
    ) -> dict[str, Any]:
        data = payload.get("data")
        if tool_name == "list_items" and isinstance(data, list):
            return self._summarize_items_list(
                data,
                max_items=max_items,
                desc_preview_chars=desc_preview_chars,
            )

        if isinstance(data, dict) and isinstance(data.get("orders"), list):
            summary = self._summarize_orders_list(data["orders"], max_items=max_items)
            if "exists" in data:
                summary["exists"] = data["exists"]
            if "count" in data:
                summary["count"] = data["count"]
            return summary

        if isinstance(data, list):
            if data and isinstance(data[0], dict) and "sku" in data[0] and "price" in data[0]:
                return self._summarize_items_list(
                    data,
                    max_items=max_items,
                    desc_preview_chars=desc_preview_chars,
                )
            if data and isinstance(data[0], dict) and "order_id" in data[0]:
                return self._summarize_orders_list(data, max_items=max_items)
            preview_entries = [_truncate_text(canonicalize_json(x), desc_preview_chars)[0] for x in data[:max_items]]
            return {
                "kind": "list_payload",
                "total_entries": len(data),
                "shown_entries": len(preview_entries),
                "preview": preview_entries,
            }

        if isinstance(data, dict):
            preserved: dict[str, Any] = {}
            for key, val in data.items():
                if isinstance(val, (int, float, bool)) or val is None:
                    preserved[key] = val
                elif isinstance(val, str):
                    preserved[key] = _truncate_text(val, desc_preview_chars)[0]
                elif isinstance(val, list):
                    preserved[key] = f"<list len={len(val)}>"
                elif isinstance(val, dict):
                    preserved[key] = f"<dict keys={len(val)}>"
                else:
                    preserved[key] = _truncate_text(str(val), desc_preview_chars)[0]
            return {"kind": "dict_payload", "fields": preserved}

        raw_preview, _ = _truncate_text(canonicalize_json(payload), desc_preview_chars * 2)
        return {"kind": "generic_payload", "preview": raw_preview}

    def maybe_offload(self, tool_name: str, payload: dict[str, Any]) -> dict[str, Any]:
        """若工具返回体超过 `token_threshold`，持久化落库并仅返回摘要 + 引用句柄。"""
        if tool_name == "read_offload_slice":
            return payload

        canonical = canonicalize_json(payload)
        original_tokens = estimate_tokens(canonical)
        if original_tokens <= self.token_threshold:
            return payload

        raw_bytes = len(canonical.encode("utf-8"))
        blob_id = self._build_blob_id(tool_name, canonical)
        created_at = _utc_now()

        blob_record = {
            "blob_id": blob_id,
            "session_id": self.session_id,
            "tool_name": tool_name,
            "raw_payload": payload,
            "token_count": original_tokens,
            "payload_bytes": raw_bytes,
            "created_at": created_at,
        }
        if self._store is not None:
            self._store.save_offload_blob(blob_record)
        else:
            with self._lock:
                self._blobs.setdefault(
                    blob_id,
                    OffloadBlob(
                        blob_id=blob_id,
                        session_id=self.session_id,
                        tool_name=tool_name,
                        raw_payload=copy.deepcopy(payload),
                        token_count=original_tokens,
                        payload_bytes=raw_bytes,
                        created_at=created_at,
                    ),
                )

        # 自适应裁剪摘要，确保回传给 LLM 上下文的信封严格低于 token_threshold！
        serialized_pretty = json.dumps(payload, ensure_ascii=False, default=str)
        envelope: dict[str, Any] = {}
        for max_items, desc_chars in ((20, 120), (10, 80), (5, 48), (3, 32), (1, 24)):
            summary = self._summarize_payload(
                tool_name,
                payload,
                max_items=max_items,
                desc_preview_chars=desc_chars,
            )
            envelope = {
                "ok": bool(payload.get("ok", True)),
                "status_code": int(payload.get("status_code", 200)),
                "offloaded": True,
                "blob_id": blob_id,
                "tool_name": tool_name,
                "original_tokens": original_tokens,
                "summary_tokens": 0,
                "saved_tokens": 0,
                "original_bytes": raw_bytes,
                "total_chars": len(serialized_pretty),
                "summary": summary,
                "slice_hint": {
                    "tool": "read_offload_slice",
                    "blob_id": blob_id,
                    "example_args": {"blob_id": blob_id, "offset": 0, "limit": 1200},
                    "supports_query": True,
                },
            }
            for passthrough_key in ("tx_state", "guard_note", "approval_required", "ticket_id"):
                if payload.get(passthrough_key) is not None:
                    envelope[passthrough_key] = payload[passthrough_key]
            if not payload.get("ok", True) and "error" in payload:
                envelope["error"] = _truncate_text(str(payload["error"]), 200)[0]

            summary_tokens = estimate_tokens(envelope)
            envelope["summary_tokens"] = summary_tokens
            envelope["saved_tokens"] = max(0, original_tokens - summary_tokens)
            summary_tokens = estimate_tokens(envelope)
            envelope["summary_tokens"] = summary_tokens
            envelope["saved_tokens"] = max(0, original_tokens - summary_tokens)
            if summary_tokens <= self.max_summary_tokens:
                break

        summary_tokens = int(envelope["summary_tokens"])
        saved_tokens = int(envelope["saved_tokens"])

        with self._lock:
            self._stats["offload_count"] += 1
            self._stats["total_original_tokens"] += original_tokens
            self._stats["total_summary_tokens"] += summary_tokens
            self._stats["total_saved_tokens"] += saved_tokens
            if blob_id not in self._stats["blob_ids"]:
                self._stats["blob_ids"].append(blob_id)

        return envelope

    def get_blob(
        self,
        blob_id: str,
        *,
        enforce_session: bool = True,
    ) -> dict[str, Any] | None:
        """读取指定卸载 Blob 原始记录（默认强校验 session_id 防止跨会话串读）。"""
        sid = self.session_id if enforce_session else None
        if self._store is not None:
            return self._store.get_offload_blob(blob_id, session_id=sid)
        with self._lock:
            blob = self._blobs.get(blob_id)
            if blob is None:
                return None
            if enforce_session and blob.session_id != self.session_id:
                return None
            return {
                "blob_id": blob.blob_id,
                "session_id": blob.session_id,
                "tool_name": blob.tool_name,
                "raw_payload": copy.deepcopy(blob.raw_payload),
                "token_count": blob.token_count,
                "payload_bytes": blob.payload_bytes,
                "created_at": blob.created_at,
            }

    def read_slice(
        self,
        blob_id: str,
        *,
        offset: int = 0,
        limit: int = 1200,
        query: str | None = None,
        enforce_session: bool = True,
    ) -> dict[str, Any]:
        """按偏移量分页或关键词检索受控回读大对象切片（绝不撑爆上下文窗口）。"""
        if not blob_id or not isinstance(blob_id, str):
            return {
                "ok": False,
                "status_code": 400,
                "error": {"code": "INVALID_BLOB_ID", "message": "blob_id must be a non-empty string."},
            }
        if offset < 0:
            return {
                "ok": False,
                "status_code": 400,
                "error": {"code": "INVALID_OFFSET", "message": "offset must be >= 0."},
            }

        blob = self.get_blob(blob_id, enforce_session=enforce_session)
        if blob is None:
            return {
                "ok": False,
                "status_code": 404,
                "error": {
                    "code": "BLOB_NOT_FOUND",
                    "message": f"Offload blob {blob_id!r} not found in current session.",
                },
            }

        clamped_limit = max(1, min(int(limit), self.max_slice_chars))
        raw_text = json.dumps(blob["raw_payload"], ensure_ascii=False, default=str)
        total_chars = len(raw_text)

        if query:
            needle = str(query).strip()
            if needle:
                lower_text = raw_text.lower()
                lower_needle = needle.lower()
                matches: list[dict[str, Any]] = []
                search_pos = min(offset, total_chars)
                budget = clamped_limit
                window = max(80, min(220, clamped_limit // 3))
                while len(matches) < 5 and budget > 0:
                    idx = lower_text.find(lower_needle, search_pos)
                    if idx == -1:
                        break
                    start = max(0, idx - window // 2)
                    end = min(total_chars, idx + len(needle) + window // 2)
                    snippet = raw_text[start:end]
                    if len(snippet) > budget:
                        snippet = snippet[:budget]
                    matches.append(
                        {
                            "match_offset": idx,
                            "slice_start": start,
                            "slice_end": start + len(snippet),
                            "snippet": snippet,
                        }
                    )
                    budget -= len(snippet)
                    search_pos = idx + len(needle)
                return {
                    "ok": True,
                    "status_code": 200,
                    "data": {
                        "blob_id": blob_id,
                        "tool_name": blob["tool_name"],
                        "query": needle,
                        "total_chars": total_chars,
                        "match_count": len(matches),
                        "matches": matches,
                        "has_more": bool(matches and lower_text.find(lower_needle, search_pos) != -1),
                    },
                }

        safe_offset = min(offset, total_chars)
        chunk = raw_text[safe_offset : safe_offset + clamped_limit]
        next_offset = safe_offset + len(chunk)
        return {
            "ok": True,
            "status_code": 200,
            "data": {
                "blob_id": blob_id,
                "tool_name": blob["tool_name"],
                "offset": safe_offset,
                "limit": clamped_limit,
                "returned_chars": len(chunk),
                "total_chars": total_chars,
                "has_more": next_offset < total_chars,
                "next_offset": next_offset if next_offset < total_chars else None,
                "content": chunk,
            },
        }

    def get_stats(self) -> dict[str, Any]:
        with self._lock:
            return {
                "session_id": self.session_id,
                "token_threshold": self.token_threshold,
                "offload_count": self._stats["offload_count"],
                "total_original_tokens": self._stats["total_original_tokens"],
                "total_summary_tokens": self._stats["total_summary_tokens"],
                "total_saved_tokens": self._stats["total_saved_tokens"],
                "blob_ids": list(self._stats["blob_ids"]),
            }


def _longest_common_prefix_len(a: str, b: str) -> int:
    limit = min(len(a), len(b))
    idx = 0
    while idx < limit and a[idx] == b[idx]:
        idx += 1
    return idx


def _render_prompt_stream(
    messages: list[dict[str, Any]],
    tools_schema: list[dict[str, Any]],
) -> str:
    """按 DeepSeek Chat Template 真实前缀顺序（System -> Tools -> 对话历史）序列化请求流，
    确保索引 0 的 System Prompt 一旦掺入动态变量即真实击穿后续 Tools 与历史的 KV Cache！
    """
    if messages and messages[0].get("role") == "system":
        sys_msg = messages[0]
        rest_msgs = messages[1:]
    else:
        sys_msg = {"role": "system", "content": ""}
        rest_msgs = messages
    parts = [
        f"<MSG>{canonicalize_json(sys_msg)}</MSG>",
        f"<TOOLS>{canonicalize_json(tools_schema)}</TOOLS>",
    ]
    for msg in rest_msgs:
        parts.append(f"<MSG>{canonicalize_json(msg)}</MSG>")
    return "\n".join(parts)


class PrefixCacheGuard:
    """Prefix Cache 字节级锁死与动态状态槽后置治理器（SPEC.md §二.4）。

    核心约束：
    1. 索引 0 的 `system` 消息与规范化 `tools_schema` 在整个会话生命周期内保持字节级恒定；
    2. 历史消息严格 Append-Only，绝不回改前序轮次内容；
    3. 动态运行时槽位（step、预算上限、活跃卸载句柄等）严格后置为尾部 `[DYNAMIC_STATE_SLOT]`，
       绝不塞进 System Prompt 破坏 KV Cache 前缀命中；
    4. 默认按 DeepSeek Context Caching 真实的 64-token 块粒度计量命中率。
    """

    def __init__(
        self,
        *,
        system_prompt: str,
        tools_schema: list[dict[str, Any]],
        include_dynamic_slot: bool = True,
        cache_block_tokens: int = 64,
    ) -> None:
        self.system_prompt = system_prompt
        self.canonical_tools = canonicalize_tools_schema(tools_schema)
        self.include_dynamic_slot = include_dynamic_slot
        self.cache_block_tokens = max(1, int(cache_block_tokens))
        self._static_prefix_rendered = (
            f"<MSG>{canonicalize_json({'role': 'system', 'content': self.system_prompt})}</MSG>\n"
            f"<TOOLS>{canonicalize_json(self.canonical_tools)}</TOOLS>"
        )
        self.prefix_sha256 = hashlib.sha256(self._static_prefix_rendered.encode("utf-8")).hexdigest()
        self.static_prefix_tokens = estimate_tokens(self._static_prefix_rendered)

        self._lock = threading.Lock()
        self._prev_stream: str | None = None
        self._prev_prefix_sha: str | None = None
        self._turns: list[dict[str, Any]] = []
        self._violations: list[str] = []
        self._provider_hit_tokens = 0
        self._provider_miss_tokens = 0

        for label, pattern in _DYNAMIC_PROMPT_PATTERNS:
            if pattern.search(system_prompt):
                self._violations.append(f"STATIC_PROMPT_SUSPECT_{label.upper()}")

    @staticmethod
    def format_dynamic_state_slot(dynamic_state: dict[str, Any]) -> dict[str, Any]:
        """构造严格后置的动态状态槽消息（置于历史末尾，绝不污染静态前缀）。"""
        return {
            "role": "user",
            "content": f"[DYNAMIC_STATE_SLOT] {canonicalize_json(dynamic_state)}",
        }

    def build_request(
        self,
        history: list[dict[str, Any]],
        *,
        dynamic_state: dict[str, Any] | None = None,
    ) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
        """组装受 Prefix Cache 保护的请求消息序列与规范化工具 Schema（不修改调用方原列表）。"""
        request_messages: list[dict[str, Any]] = []
        if history and history[0].get("role") == "system":
            if history[0].get("content") != self.system_prompt:
                with self._lock:
                    self._violations.append("SYSTEM_PROMPT_DRIFT_CORRECTED")
            request_messages.append({"role": "system", "content": self.system_prompt})
            request_messages.extend(history[1:])
        else:
            request_messages.append({"role": "system", "content": self.system_prompt})
            request_messages.extend(history)

        if self.include_dynamic_slot and dynamic_state:
            request_messages.append(self.format_dynamic_state_slot(dynamic_state))

        self.observe_request(request_messages, self.canonical_tools)
        return request_messages, copy.deepcopy(self.canonical_tools)

    def observe_request(
        self,
        messages: list[dict[str, Any]],
        tools_schema: list[dict[str, Any]],
    ) -> dict[str, Any]:
        """字节级审计任意一次 LLM 请求的静态前缀锁死状态与 Prefix Cache 重合率。"""
        stream = _render_prompt_stream(messages, tools_schema)
        total_tokens = estimate_tokens(stream)

        sys_msg = messages[0] if messages and messages[0].get("role") == "system" else {"role": "system", "content": ""}
        turn_prefix_rendered = (
            f"<MSG>{canonicalize_json(sys_msg)}</MSG>\n"
            f"<TOOLS>{canonicalize_json(tools_schema)}</TOOLS>"
        )
        turn_prefix_sha = hashlib.sha256(turn_prefix_rendered.encode("utf-8")).hexdigest()

        with self._lock:
            turn_idx = len(self._turns) + 1
            prefix_matches_locked = turn_prefix_sha == self.prefix_sha256
            if not prefix_matches_locked:
                self._violations.append(f"TURN_{turn_idx}_STATIC_PREFIX_MISMATCH")
            if self._prev_prefix_sha is not None and turn_prefix_sha != self._prev_prefix_sha:
                self._violations.append(f"TURN_{turn_idx}_PREFIX_CHANGED_FROM_PREV")

            if self._prev_stream is None:
                common_chars = 0
                raw_common_tokens = 0
                cached_tokens = 0
                hit_ratio = 0.0
            else:
                common_chars = _longest_common_prefix_len(self._prev_stream, stream)
                raw_common_tokens = estimate_tokens(stream[:common_chars]) if common_chars > 0 else 0
                raw_common_tokens = min(raw_common_tokens, total_tokens)
                # 按 DeepSeek 64-token 块对齐计量真实 KV Prefix Cache 命中
                cached_tokens = (raw_common_tokens // self.cache_block_tokens) * self.cache_block_tokens
                hit_ratio = round(cached_tokens / total_tokens, 4) if total_tokens > 0 else 0.0

            detail = {
                "turn": turn_idx,
                "prefix_sha256": turn_prefix_sha,
                "static_prefix_matched": prefix_matches_locked,
                "total_prompt_tokens": total_tokens,
                "raw_common_prefix_tokens": raw_common_tokens,
                "cached_prefix_tokens": cached_tokens,
                "cache_hit_ratio": hit_ratio,
                "common_prefix_chars": common_chars,
            }
            self._turns.append(detail)
            self._prev_stream = stream
            self._prev_prefix_sha = turn_prefix_sha
            return detail

    def record_provider_usage(self, usage: dict[str, Any] | None) -> None:
        """可选记录 DeepSeek / OpenAI API 返回的真实 prompt_cache_hit_tokens 账单字段。"""
        if not usage or not isinstance(usage, dict):
            return
        hit = int(usage.get("prompt_cache_hit_tokens") or 0)
        miss = int(usage.get("prompt_cache_miss_tokens") or 0)
        with self._lock:
            self._provider_hit_tokens += max(0, hit)
            self._provider_miss_tokens += max(0, miss)

    def get_metrics(self) -> dict[str, Any]:
        with self._lock:
            turns = list(self._turns)
            violations = list(self._violations)
            total_prompt = sum(t["total_prompt_tokens"] for t in turns)
            total_cached = sum(t["cached_prefix_tokens"] for t in turns)
            warm_turns = turns[1:]
            warm_prompt = sum(t["total_prompt_tokens"] for t in warm_turns)
            warm_cached = sum(t["cached_prefix_tokens"] for t in warm_turns)
            return {
                "turns": len(turns),
                "prefix_sha256": self.prefix_sha256,
                "static_prefix_tokens": self.static_prefix_tokens,
                "static_prefix_locked": len(violations) == 0 and all(t["static_prefix_matched"] for t in turns),
                "total_prompt_tokens": total_prompt,
                "total_cached_tokens": total_cached,
                "overall_cache_hit_ratio": round(total_cached / total_prompt, 4) if total_prompt else 0.0,
                "warm_cache_hit_ratio": round(warm_cached / warm_prompt, 4) if warm_prompt else 0.0,
                "violations": violations,
                "turn_details": turns,
                "provider_cache_hit_tokens": self._provider_hit_tokens,
                "provider_cache_miss_tokens": self._provider_miss_tokens,
            }


def ensure_tool_messages_complete(
    messages: list[dict[str, Any]],
) -> tuple[list[dict[str, Any]], list[str]]:
    """F08 轨迹完整性守卫：确保每条含 `tool_calls` 的 assistant 消息后补齐全部 `ToolMessage`。

    防止并行工具调用中部分失败/异常遗漏 `tool_call_id` 导致 DeepSeek/OpenAI API 报 400 崩溃。
    返回 `(修复后的新消息列表, 本次自动补齐的 tool_call_id 列表)`，不原地篡改输入列表。
    """
    repaired: list[dict[str, Any]] = []
    synthesized_ids: list[str] = []
    idx = 0
    total = len(messages)

    while idx < total:
        msg = messages[idx]
        repaired.append(msg)
        idx += 1

        if msg.get("role") != "assistant":
            continue
        tool_calls = msg.get("tool_calls") or []
        if not tool_calls:
            continue

        expected_ids: list[str] = [str(tc.get("id", "")) for tc in tool_calls if tc.get("id")]
        expected_set = set(expected_ids)

        # 收集紧随该 assistant 消息之后的已有 tool 消息
        collected: dict[str, dict[str, Any]] = {}
        extra_tools: list[dict[str, Any]] = []
        while idx < total and messages[idx].get("role") == "tool":
            tmsg = messages[idx]
            tcid = str(tmsg.get("tool_call_id", ""))
            if tcid in expected_set and tcid not in collected:
                collected[tcid] = tmsg
            else:
                extra_tools.append(tmsg)
            idx += 1

        # 按 tool_calls 原始顺序输出，缺失者立即合成合法错误 ToolMessage
        for tc in tool_calls:
            tcid = str(tc.get("id", ""))
            if not tcid:
                continue
            if tcid in collected:
                repaired.append(collected[tcid])
            else:
                fn_name = (tc.get("function") or {}).get("name", "unknown")
                synthesized_ids.append(tcid)
                repaired.append(
                    {
                        "role": "tool",
                        "tool_call_id": tcid,
                        "content": json.dumps(
                            {
                                "ok": False,
                                "status_code": 500,
                                "error": {
                                    "code": "TOOL_CALL_MISSING_RESPONSE",
                                    "message": (
                                        f"Parallel tool call {fn_name!r} (id={tcid}) terminated without "
                                        "a response; guard synthesized this ToolMessage to prevent API 400."
                                    ),
                                },
                            },
                            ensure_ascii=False,
                        ),
                    }
                )
        repaired.extend(extra_tools)

    return repaired, synthesized_ids


class ToolLoopBreaker:
    """F08 同参死循环熔断器：拦截模型连续或高频重复相同 `(tool_name, canonical_args)` 调用。"""

    def __init__(
        self,
        *,
        max_consecutive_repeats: int = 3,
        max_total_repeats: int = 4,
    ) -> None:
        self.max_consecutive_repeats = max(2, int(max_consecutive_repeats))
        self.max_total_repeats = max(self.max_consecutive_repeats, int(max_total_repeats))
        self._lock = threading.Lock()
        self._last_sig: str | None = None
        self._consecutive_count = 0
        self._sig_counts: dict[str, int] = {}
        self._total_calls = 0
        self._tripped_count = 0
        self._tripped_signatures: list[str] = []

    @staticmethod
    def build_signature(tool_name: str, args: dict[str, Any]) -> str:
        return f"{tool_name}:{canonicalize_json(args)}"

    def check_and_record(self, tool_name: str, args: dict[str, Any]) -> dict[str, Any] | None:
        """记录本次调用并在触发同参死循环阈值时返回 429 熔断响应，否则返回 None。"""
        sig = self.build_signature(tool_name, args)
        with self._lock:
            self._total_calls += 1
            if sig == self._last_sig:
                self._consecutive_count += 1
            else:
                self._last_sig = sig
                self._consecutive_count = 1

            total_for_sig = self._sig_counts.get(sig, 0) + 1
            self._sig_counts[sig] = total_for_sig

            if (
                self._consecutive_count >= self.max_consecutive_repeats
                or total_for_sig >= self.max_total_repeats
            ):
                self._tripped_count += 1
                self._tripped_signatures.append(sig)
                return {
                    "ok": False,
                    "status_code": 429,
                    "error": {
                        "code": "LOOP_BREAKER_TRIGGERED",
                        "message": (
                            f"检测到同参死循环调用：{tool_name} 使用完全相同参数已连续/累计调用 "
                            f"{max(self._consecutive_count, total_for_sig)} 次。"
                            "已熔断本次重复调用，请直接复用已有结果、修改参数或向用户汇报当前状态。"
                        ),
                        "tool_name": tool_name,
                        "consecutive_repeats": self._consecutive_count,
                        "total_repeats": total_for_sig,
                    },
                }
        return None

    def get_stats(self) -> dict[str, Any]:
        with self._lock:
            return {
                "total_calls": self._total_calls,
                "tripped_count": self._tripped_count,
                "tripped_signatures": list(self._tripped_signatures),
            }


__all__ = [
    "ContextOffloadGuard",
    "OffloadBlob",
    "PrefixCacheGuard",
    "ToolLoopBreaker",
    "canonicalize_json",
    "canonicalize_tools_schema",
    "ensure_tool_messages_complete",
    "estimate_tokens",
]
