"""LangGraph 状态机编排与非阻塞 HITL 挂起/恢复（agent/graph_agent.py）

严格对齐 SPEC.md §一 & §二，并采用「逐工具 Checkpoint + 独立审批节点」防重放设计：
1. 基于 `langgraph.graph.StateGraph` + Checkpointer（默认 `MemorySaver`，可注入 PG Checkpointer）；
2. 默认通过 `GuardFlags.from_env()` 读取四独立护栏开关；
3. 彻底消除多工具调用下 `interrupt()` 恢复重跑副作用与序号错移隐患：
   - `tool_step` 每次超步仅消费队首 1 个 `tool_call`，完成后立刻落盘至 `tool_results` 并推进队列；
   - 若某笔 `submit_order` 需要人工审批，先将待批工单写入 `pending_approval` 并结束当前节点 Checkpoint，
     再路由至零副作用前置的独立 `approval_node` 调用唯一的 `interrupt(...)`；
   - 恢复 `Command(resume=...)` 时 LangGraph 只重入 `approval_node`，绝不重跑前面已完成的
     `preview_order` 或其他 `submit_order`，且强制要求传入 `expected_version`（防跳过乐观锁）；
4. 任何工具参数 JSON 解析失败或执行异常，都会强制补齐对应 `tool_call_id` 的 `ToolMessage`，
   防止模型 API 报 400 导致轨迹崩溃。
"""

from __future__ import annotations

import json
import os
from decimal import Decimal
from typing import Any, Callable, TypedDict

from dotenv import load_dotenv
from langgraph.checkpoint.memory import MemorySaver
from langgraph.config import get_config
from langgraph.graph import END, START, StateGraph
from langgraph.types import Command, interrupt

from agent.naive_agent import SYSTEM_PROMPT, TOOL_SCHEMAS, _to_assistant_msg
from agent.tools import SupplierTools
from guard.client import SupplierClient
from guard.flags import GuardFlags
from guard.locks import LockBackend
from guard.offload import (
    PrefixCacheGuard,
    ToolLoopBreaker,
    ensure_tool_messages_complete,
)
from guard.pipeline import GuardPipeline


class AgentState(TypedDict, total=False):
    messages: list[dict[str, Any]]
    step: int
    max_steps: int
    final_answer: str
    pending_tool_calls: list[dict[str, Any]]
    tool_results: list[dict[str, Any]]
    pending_approval: dict[str, Any] | None
    approved_ticket_ids: dict[str, str]
    prefix_cache_metrics: dict[str, Any]
    offload_stats: dict[str, Any]
    loop_breaker_stats: dict[str, Any]
    repaired_tool_call_ids: list[str]


LLMCaller = Callable[[list[dict[str, Any]], list[dict[str, Any]]], dict[str, Any]]


def _default_deepseek_caller() -> LLMCaller:
    from openai import OpenAI

    load_dotenv()
    client = OpenAI(
        api_key=os.environ["DEEPSEEK_API_KEY"],
        base_url=os.getenv("DEEPSEEK_BASE_URL", "https://api.deepseek.com"),
    )
    model = os.getenv("DEEPSEEK_MODEL", "deepseek-chat")

    def _call(messages: list[dict[str, Any]], tools_schema: list[dict[str, Any]]) -> dict[str, Any]:
        resp = client.chat.completions.create(
            model=model,
            messages=messages,
            tools=tools_schema,
            temperature=0,
        )
        return _to_assistant_msg(resp.choices[0].message)

    return _call


def _make_tool_msg(tool_call_id: str, payload: dict[str, Any]) -> dict[str, Any]:
    return {
        "role": "tool",
        "tool_call_id": tool_call_id,
        "content": json.dumps(payload, ensure_ascii=False),
    }


def build_procurement_graph(
    pipeline: GuardPipeline,
    *,
    llm_caller: LLMCaller | None = None,
    checkpointer: Any | None = None,
    system_prompt: str = SYSTEM_PROMPT,
    prefix_guard: PrefixCacheGuard | None = None,
    loop_breaker: ToolLoopBreaker | None = None,
    include_dynamic_state_slot: bool | None = None,
):
    """构建带防重放逐工具 Checkpoint、独立非阻塞 HITL 与 M2 上下文治理的 LangGraph StateGraph。"""
    call_llm = llm_caller or _default_deepseek_caller()
    use_dynamic_slot = (
        pipeline.flags.offload if include_dynamic_state_slot is None else bool(include_dynamic_state_slot)
    )
    prefix_guards_by_thread: dict[str, PrefixCacheGuard] = {}
    loop_breakers_by_thread: dict[str, ToolLoopBreaker] = {}

    def _resolve_thread_id() -> str:
        try:
            cfg = get_config()
        except RuntimeError:
            return "__default__"
        if isinstance(cfg, dict):
            return str((cfg.get("configurable") or {}).get("thread_id", "__default__"))
        return "__default__"

    def _get_prefix_guard(thread_id: str, messages: list[dict[str, Any]], *, reset: bool = False) -> PrefixCacheGuard:
        if prefix_guard is not None:
            return prefix_guard
        if reset or thread_id not in prefix_guards_by_thread:
            initial_sys = (
                str(messages[0].get("content", ""))
                if messages and messages[0].get("role") == "system"
                else system_prompt
            )
            prefix_guards_by_thread[thread_id] = PrefixCacheGuard(
                system_prompt=initial_sys,
                tools_schema=TOOL_SCHEMAS,
                include_dynamic_slot=use_dynamic_slot,
            )
        return prefix_guards_by_thread[thread_id]

    def _get_loop_breaker(thread_id: str, *, reset: bool = False) -> ToolLoopBreaker | None:
        if loop_breaker is not None:
            return loop_breaker
        if not pipeline.flags.offload:
            return None
        if reset or thread_id not in loop_breakers_by_thread:
            loop_breakers_by_thread[thread_id] = ToolLoopBreaker()
        return loop_breakers_by_thread[thread_id]

    def llm_node(state: AgentState) -> dict[str, Any]:
        thread_id = _resolve_thread_id()
        is_first_step = int(state.get("step", 0)) == 0
        # 1. F08 轨迹完整性守卫：发送给 LLM 前确保任何历史 assistant.tool_calls 均已补齐 ToolMessage
        safe_history, repaired_ids = ensure_tool_messages_complete(list(state["messages"]))
        pguard = _get_prefix_guard(thread_id, safe_history, reset=is_first_step)
        lbreaker = _get_loop_breaker(thread_id, reset=is_first_step)

        # 2. Prefix Cache 保护：静态 System Prompt + 规范化 Tools Schema 字节锁死，动态状态槽严格后置
        dyn_state: dict[str, Any] | None = None
        if use_dynamic_slot:
            offload_blobs = pipeline.offload.get_stats()["blob_ids"] if pipeline.offload is not None else []
            dyn_state = {
                "step": state["step"] + 1,
                "max_steps": state["max_steps"],
                "offloaded_blobs": offload_blobs,
            }

        req_messages, req_tools = pguard.build_request(safe_history, dynamic_state=dyn_state)
        assistant_msg = call_llm(req_messages, req_tools)
        new_messages = [*safe_history, assistant_msg]
        tool_calls = list(assistant_msg.get("tool_calls") or [])
        final = state.get("final_answer", "")
        if not tool_calls:
            final = assistant_msg.get("content") or ""

        prev_repaired = list(state.get("repaired_tool_call_ids") or [])
        return {
            "messages": new_messages,
            "step": state["step"] + 1,
            "final_answer": final,
            "pending_tool_calls": tool_calls,
            "tool_results": [],
            "pending_approval": None,
            "approved_ticket_ids": {},
            "prefix_cache_metrics": pguard.get_metrics(),
            "offload_stats": pipeline.offload.get_stats() if pipeline.offload is not None else {},
            "loop_breaker_stats": lbreaker.get_stats() if lbreaker is not None else {},
            "repaired_tool_call_ids": [*prev_repaired, *repaired_ids],
        }

    def tool_step_node(state: AgentState) -> dict[str, Any]:
        """每次超步仅执行队首 1 个工具并落盘结果，确保挂起恢复绝不重放已执行的副作用调用。"""
        pending = list(state.get("pending_tool_calls") or [])
        results = list(state.get("tool_results") or [])
        approved_map = dict(state.get("approved_ticket_ids") or {})

        if not pending:
            return {
                "messages": [*state["messages"], *results],
                "pending_tool_calls": [],
                "tool_results": [],
                "pending_approval": None,
                "approved_ticket_ids": {},
            }

        tc = pending[0]
        rest = pending[1:]
        tc_id = tc["id"]
        fn = tc.get("function") or {}
        name = fn.get("name", "")
        raw_args = fn.get("arguments", "{}")

        try:
            args = json.loads(raw_args or "{}")
            if not isinstance(args, dict):
                raise ValueError("Tool arguments must be a JSON object")
        except (json.JSONDecodeError, ValueError) as exc:
            err_payload = {"ok": False, "status_code": 400, "error": f"Invalid tool JSON arguments: {exc}"}
            new_results = [*results, _make_tool_msg(tc_id, err_payload)]
            if not rest:
                return {
                    "messages": [*state["messages"], *new_results],
                    "pending_tool_calls": [],
                    "tool_results": [],
                    "pending_approval": None,
                    "approved_ticket_ids": approved_map,
                }
            return {"pending_tool_calls": rest, "tool_results": new_results}

        dispatch_args = dict(args)
        is_approved_resume = name == "submit_order" and tc_id in approved_map
        if is_approved_resume:
            dispatch_args["ticket_id"] = approved_map[tc_id]

        # F08 同参死循环检测：仅对模型新发起的调用计数，审批恢复重入绝不误杀！
        lbreaker = _get_loop_breaker(_resolve_thread_id())
        loop_err: dict[str, Any] | None = None
        if lbreaker is not None and not is_approved_resume:
            loop_err = lbreaker.check_and_record(name, args)

        if loop_err is not None:
            result = loop_err
        else:
            try:
                result = pipeline.dispatch(name, dispatch_args)
            except Exception as exc:
                result = {"ok": False, "status_code": 500, "error": f"Tool execution error: {exc}"}

        # 若 submit_order 需人工审批：仅在此处幂等签发 PENDING 工单并 Checkpoint，
        # 绝不在本节点调用 interrupt()，而是路由至独立的 approval_node！
        if (
            name == "submit_order"
            and result.get("approval_required")
            and pipeline.cas is not None
            and args.get("preview_token")
        ):
            preview_token = args["preview_token"]
            ticket_id = result.get("ticket_id")
            ticket = pipeline.get_approval_ticket(ticket_id) if ticket_id else None
            if ticket is None:
                ticket = pipeline.cas._get_ticket_by_token(preview_token)
            if ticket is None:
                ticket = pipeline.create_approval_ticket(
                    preview_token=preview_token,
                    sku=args["sku"],
                    qty=int(args["qty"]),
                )
            return {
                "pending_approval": {
                    "type": "approval_required",
                    "tool_call_id": tc_id,
                    "ticket_id": ticket.ticket_id,
                    "approval_id": ticket.approval_id,
                    "preview_token": ticket.preview_token,
                    "sku": ticket.sku,
                    "qty": ticket.qty,
                    "approved_max_price": str(ticket.approved_max_price),
                    "version": ticket.version,
                    "client_ref": args.get("client_ref"),
                }
            }

        new_results = [*results, _make_tool_msg(tc_id, result)]
        if not rest:
            return {
                "messages": [*state["messages"], *new_results],
                "pending_tool_calls": [],
                "tool_results": [],
                "pending_approval": None,
                "approved_ticket_ids": {},
            }
        return {
            "pending_tool_calls": rest,
            "tool_results": new_results,
            "pending_approval": None,
        }

    def approval_node(state: AgentState) -> dict[str, Any]:
        """独立纯审批节点：前置零副作用，单节点严格仅含 1 次 interrupt()，绝不发生序号错移！"""
        pending_appr = state.get("pending_approval")
        pending = list(state.get("pending_tool_calls") or [])
        results = list(state.get("tool_results") or [])
        approved_map = dict(state.get("approved_ticket_ids") or {})

        if not pending_appr or not pending:
            return {"pending_approval": None}

        ticket_id = pending_appr["ticket_id"]
        tc_id = pending_appr["tool_call_id"]
        rest = pending[1:]

        # 唯一挂起点：释放连接等待外部人工审批通过 Command(resume=...) 恢复
        human_decision = interrupt(pending_appr)

        def _finish_rejected(payload: dict[str, Any]) -> dict[str, Any]:
            new_results = [*results, _make_tool_msg(tc_id, payload)]
            if not rest:
                return {
                    "messages": [*state["messages"], *new_results],
                    "pending_tool_calls": [],
                    "tool_results": [],
                    "pending_approval": None,
                    "approved_ticket_ids": {},
                }
            return {
                "pending_tool_calls": rest,
                "tool_results": new_results,
                "pending_approval": None,
            }

        if not isinstance(human_decision, dict):
            return _finish_rejected(
                {
                    "ok": False,
                    "status_code": 403,
                    "error": "APPROVAL_REJECTED: 无效的审批恢复载荷，已拒绝扣款。",
                }
            )

        # 若恢复载荷显式指定了 ticket_id / approval_id，严格校验必须与当前待批工单一致！
        target_tid = human_decision.get("ticket_id") or human_decision.get("approval_id")
        if target_tid is not None and target_tid != ticket_id:
            return _finish_rejected(
                {
                    "ok": False,
                    "status_code": 403,
                    "ticket_id": ticket_id,
                    "error": (
                        f"APPROVAL_TICKET_MISMATCH: 恢复载荷目标审批单为 {target_tid!r}，"
                        f"与当前挂起审批单 {ticket_id!r} 不匹配！"
                    ),
                }
            )

        if not human_decision.get("already_decided"):
            # 强制要求显式传入 expected_version，杜绝默认取当前版本跳过乐观锁！
            if "expected_version" not in human_decision or human_decision["expected_version"] is None:
                return _finish_rejected(
                    {
                        "ok": False,
                        "status_code": 409,
                        "ticket_id": ticket_id,
                        "error": (
                            "OPTIMISTIC_LOCK_VERSION_REQUIRED: 审批恢复载荷必须显式提供 "
                            "expected_version，禁止绕过乐观锁校验！"
                        ),
                    }
                )
            approve_flag = bool(human_decision.get("approve", False))
            expected_ver = int(human_decision["expected_version"])
            dec = pipeline.decide_approval_ticket(
                ticket_id,
                approve=approve_flag,
                expected_version=expected_ver,
            )
            if not dec["ok"]:
                return _finish_rejected(dec)
            if not approve_flag:
                return _finish_rejected(
                    {
                        "ok": False,
                        "status_code": 403,
                        "ticket_id": ticket_id,
                        "approval_id": ticket_id,
                        "compensation": dec["data"].get("compensation"),
                        "error": f"APPROVAL_REJECTED: 审批单 {ticket_id} 已被人工拒绝，已释放预占库存。",
                    }
                )

        # 获批（或已由外部网关审批）-> 记录该 tool_call_id 绑定的 ticket_id，返回 tool_step 执行 CAS + 下单
        approved_map[tc_id] = ticket_id
        return {
            "pending_approval": None,
            "approved_ticket_ids": approved_map,
        }

    def route_after_llm(state: AgentState) -> str:
        if state.get("pending_tool_calls") and state["step"] < state["max_steps"]:
            return "tool_step"
        return END

    def route_after_tool_step(state: AgentState) -> str:
        if state.get("pending_approval") is not None:
            return "approval"
        if state.get("pending_tool_calls"):
            return "tool_step"
        return "llm"

    def route_after_approval(state: AgentState) -> str:
        if state.get("pending_tool_calls"):
            return "tool_step"
        return "llm"

    builder = StateGraph(AgentState)
    builder.add_node("llm", llm_node)
    builder.add_node("tool_step", tool_step_node)
    builder.add_node("approval", approval_node)

    builder.add_edge(START, "llm")
    builder.add_conditional_edges("llm", route_after_llm, {"tool_step": "tool_step", END: END})
    builder.add_conditional_edges(
        "tool_step",
        route_after_tool_step,
        {"approval": "approval", "tool_step": "tool_step", "llm": "llm"},
    )
    builder.add_conditional_edges(
        "approval",
        route_after_approval,
        {"tool_step": "tool_step", "llm": "llm"},
    )

    return builder.compile(checkpointer=checkpointer or MemorySaver())


def run_langgraph_agent(
    user_task: str,
    *,
    run_id: str = "demo",
    task_id: str = "langgraph-demo",
    thread_id: str = "thread-default",
    max_steps: int = 8,
    flags: GuardFlags | None = None,
    store: Any | None = None,
    lock_backend: LockBackend | None = None,
    max_order_amount: Decimal | None = None,
    require_explicit_approval: bool = False,
    system_prompt: str = SYSTEM_PROMPT,
    tools: SupplierClient | None = None,
    llm_caller: LLMCaller | None = None,
    checkpointer: Any | None = None,
) -> dict[str, Any]:
    """运行基于 LangGraph StateGraph 的护栏采购 Agent（默认从环境变量加载 GuardFlags）。"""
    owns_tools = tools is None
    if tools is None:
        tools = SupplierTools(
            base_url=os.getenv("SUPPLIER_BASE_URL", "http://127.0.0.1:8001"),
            run_id=run_id,
            task_id=task_id,
        )

    effective_flags = flags if flags is not None else GuardFlags.from_env()
    pipeline = GuardPipeline(
        tools,
        flags=effective_flags,
        store=store,
        lock_backend=lock_backend,
        max_order_amount=max_order_amount,
        require_explicit_approval=require_explicit_approval,
    )
    graph = build_procurement_graph(
        pipeline,
        llm_caller=llm_caller,
        checkpointer=checkpointer or MemorySaver(),
        system_prompt=system_prompt,
    )
    config = {"configurable": {"thread_id": thread_id}}
    init_state: AgentState = {
        "messages": [
            {"role": "system", "content": system_prompt},
            {"role": "user", "content": user_task},
        ],
        "step": 0,
        "max_steps": max_steps,
        "final_answer": "",
    }
    try:
        return graph.invoke(init_state, config=config)
    finally:
        if owns_tools and hasattr(tools, "close"):
            tools.close()


__all__ = ["AgentState", "Command", "build_procurement_graph", "run_langgraph_agent"]
