from pathlib import Path

from llama_index.core.agent.workflow import FunctionAgent


def build_triage_agent(llm, tools, timeout=120):
    prompt = Path(__file__).with_name('prompts').joinpath('triage.md').read_text()
    return FunctionAgent(name='triage', llm=llm, tools=tools, system_prompt=prompt, streaming=False, timeout=timeout, allow_parallel_tool_calls=False)
