"""LangGraph 状态机编排与非阻塞 HITL 挂起/恢复（agent/graph_agent.py）

严格对齐 SPEC.md §一 & §二：
1. 基于 `langgraph.graph.StateGraph` + Checkpointer（默认 `MemorySaver`，可注入 PG Checkpointer）；
2. 默认通过 `GuardFlags.from_env()` 读取四独立护栏开关；
3. 支持非阻塞 HITL 审批流：
   - 当 `require_explicit_approval=True` 且 `submit_order` 尚无已批工单时，自动签发独立的
     `ApprovalTicket`（`ticket_id` 与 `order_id` 解耦），调用 `langgraph.types.interrupt(...)`
     挂起当前图执行并释放线程/连接；
   - 外部通过 `Command(resume={"approve": True/False, "expected_version": 1})` 恢复后，
     走乐观锁审批 -> CAS 实时价/库存复核 -> 幂等对账 -> 假商店下单（或审批拒绝自动补偿释放库存）；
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
from langgraph.graph import END, START, StateGraph
from langgraph.types import Command, interrupt

from agent.naive_agent import SYSTEM_PROMPT, TOOL_SCHEMAS, _to_assistant_msg
from agent.tools import SupplierTools
from guard.client import SupplierClient
from guard.flags import GuardFlags
from guard.locks import LockBackend
from guard.pipeline import GuardPipeline


class AgentState(TypedDict):
    messages: list[dict[str, Any]]
    step: int
    max_steps: int
    final_answer: str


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


def build_procurement_graph(
    pipeline: GuardPipeline,
    *,
    llm_caller: LLMCaller | None = None,
    checkpointer: Any | None = None,
):
    """构建带非阻塞 HITL `interrupt` 能力与确定性护栏的 LangGraph StateGraph。"""
    call_llm = llm_caller or _default_deepseek_caller()

    def llm_node(state: AgentState) -> dict[str, Any]:
        assistant_msg = call_llm(state["messages"], TOOL_SCHEMAS)
        new_messages = [*state["messages"], assistant_msg]
        final = state.get("final_answer", "")
        if not assistant_msg.get("tool_calls"):
            final = assistant_msg.get("content") or ""
        return {
            "messages": new_messages,
            "step": state["step"] + 1,
            "final_answer": final,
        }

    def _execute_single_tool(name: str, raw_args: str) -> dict[str, Any]:
        try:
            args = json.loads(raw_args or "{}")
            if not isinstance(args, dict):
                return {"ok": False, "status_code": 400, "error": "Tool arguments must be a JSON object"}
        except json.JSONDecodeError as exc:
            return {"ok": False, "status_code": 400, "error": f"Invalid tool JSON arguments: {exc}"}

        try:
            result = pipeline.dispatch(name, args)
        except Exception as exc:
            return {"ok": False, "status_code": 500, "error": f"Tool execution error: {exc}"}

        # 非阻塞 HITL 挂起：当 submit_order 需要人工审批且尚未获批时，签发工单并 interrupt 挂起！
        if name == "submit_order" and result.get("approval_required") and pipeline.cas is not None:
            preview_token = args.get("preview_token")
            if preview_token:
                ticket_id = result.get("ticket_id")
                ticket = pipeline.get_approval_ticket(ticket_id) if ticket_id else None
                if ticket is None:
                    ticket = pipeline.create_approval_ticket(
                        preview_token=preview_token,
                        sku=args["sku"],
                        qty=int(args["qty"]),
                    )
                # 挂起释放连接，等待外部人工审批决策通过 Command(resume=...) 恢复
                human_decision = interrupt(
                    {
                        "type": "approval_required",
                        "ticket_id": ticket.ticket_id,
                        "approval_id": ticket.approval_id,
                        "preview_token": ticket.preview_token,
                        "sku": ticket.sku,
                        "qty": ticket.qty,
                        "approved_max_price": str(ticket.approved_max_price),
                        "version": ticket.version,
                        "client_ref": args.get("client_ref"),
                    }
                )
                if not isinstance(human_decision, dict):
                    return {
                        "ok": False,
                        "status_code": 403,
                        "error": "APPROVAL_REJECTED: 无效的审批恢复载荷，已拒绝扣款。",
                    }

                # 若外部尚未通过 API 审批，则在恢复节点执行带乐观锁版本号的 decide_approval_ticket
                if not human_decision.get("already_decided"):
                    approve_flag = bool(human_decision.get("approve", False))
                    expected_ver = int(human_decision.get("expected_version", ticket.version))
                    dec = pipeline.decide_approval_ticket(
                        ticket.ticket_id,
                        approve=approve_flag,
                        expected_version=expected_ver,
                    )
                    if not dec["ok"]:
                        return dec
                    if not approve_flag:
                        return {
                            "ok": False,
                            "status_code": 403,
                            "ticket_id": ticket.ticket_id,
                            "approval_id": ticket.approval_id,
                            "compensation": dec["data"].get("compensation"),
                            "error": f"APPROVAL_REJECTED: 审批单 {ticket.ticket_id} 已被人工拒绝，已释放预占库存。",
                        }

                # 获批后重新进入 GuardPipeline（执行最新 CAS 价格/库存复核 + 幂等对账下单！）
                retry_args = dict(args)
                retry_args["ticket_id"] = ticket.ticket_id
                try:
                    return pipeline.dispatch("submit_order", retry_args)
                except Exception as exc:
                    return {"ok": False, "status_code": 500, "error": f"Post-approval dispatch error: {exc}"}

        return result

    def tool_node(state: AgentState) -> dict[str, Any]:
        last_msg = state["messages"][-1]
        tool_calls = last_msg.get("tool_calls") or []
        tool_messages: list[dict[str, Any]] = []
        for tc in tool_calls:
            fn = tc.get("function") or {}
            name = fn.get("name", "")
            raw_args = fn.get("arguments", "{}")
            result = _execute_single_tool(name, raw_args)
            tool_messages.append(
                {
                    "role": "tool",
                    "tool_call_id": tc["id"],
                    "content": json.dumps(result, ensure_ascii=False),
                }
            )
        return {"messages": [*state["messages"], *tool_messages]}

    def should_continue(state: AgentState) -> str:
        last_msg = state["messages"][-1]
        if last_msg.get("tool_calls") and state["step"] < state["max_steps"]:
            return "tools"
        return END

    builder = StateGraph(AgentState)
    builder.add_node("llm", llm_node)
    builder.add_node("tools", tool_node)
    builder.add_edge(START, "llm")
    builder.add_conditional_edges("llm", should_continue, {"tools": "tools", END: END})
    builder.add_edge("tools", "llm")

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
