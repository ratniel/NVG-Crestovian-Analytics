from pathlib import Path

from llama_index.core.agent.workflow import FunctionAgent


def build_resolve_agent(llm, tools, timeout=120):
    prompt = Path(__file__).with_name('prompts').joinpath('resolve.md').read_text()
    return FunctionAgent(name='resolve', llm=llm, tools=tools, system_prompt=prompt, streaming=False, timeout=timeout, allow_parallel_tool_calls=False)
