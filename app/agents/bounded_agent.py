"""Enforce the investigation limits at the LlamaIndex execution boundary."""
from typing import Any, Sequence

from pydantic import PrivateAttr
from llama_index.core.agent.workflow import FunctionAgent
from llama_index.core.agent.workflow.agent_context import AgentContext
from llama_index.core.agent.workflow.workflow_events import AgentOutput, ToolCall, ToolCallResult
from llama_index.core.llms import ChatMessage
from llama_index.core.memory import BaseMemory
from llama_index.core.tools import AsyncBaseTool
from llama_index.core.workflow import Context
from llama_index.core.workflow.decorators import step


class BoundedFunctionAgent(FunctionAgent):
    _session: Any = PrivateAttr()

    def bind_session(self, session):
        self._session = session
        return self

    async def get_tools(self, input_str: str | None = None) -> Sequence[AsyncBaseTool]:
        tools = await super().get_tools(input_str)
        if self._session.executing_tool or (
            not self._session.final_request_next() and not self._session.last_request_was_final
        ):
            return tools
        return [tool for tool in tools if tool.metadata.name == "record_assessment"]

    @step
    async def call_tool(self, ctx: Context, ev: ToolCall) -> ToolCallResult:
        self._session.executing_tool = True
        try:
            return await super().call_tool(ctx, ev)
        finally:
            self._session.executing_tool = False

    async def take_step(
        self,
        ctx: AgentContext,
        llm_input: list[ChatMessage],
        tools: Sequence[AsyncBaseTool],
        memory: BaseMemory,
    ) -> AgentOutput:
        output = await super().take_step(ctx, llm_input, tools, memory)
        if self._session.multiple_tool_calls:
            raise ValueError("One tool call is allowed in each provider response")
        if len(output.tool_calls) > 1:
            self._session.reject_multiple_tool_calls([])
            raise ValueError("One tool call is allowed in each provider response")
        return output
