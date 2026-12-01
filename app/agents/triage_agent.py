"""Create the LlamaIndex triage agent."""
from pathlib import Path

from app.agents.bounded_agent import BoundedFunctionAgent


def build_triage_agent(llm, tools, session, timeout=120):
    prompt = Path(__file__).with_name("prompts").joinpath("triage.md").read_text()
    return BoundedFunctionAgent(
        name="triage",
        llm=llm,
        tools=tools,
        system_prompt=prompt,
        streaming=False,
        timeout=timeout,
        allow_parallel_tool_calls=False,
        early_stopping_method="force",
    ).bind_session(session)
