"""Load the triage agent instructions for the shared bounded runtime."""
from pathlib import Path


def triage_prompt() -> str:
    """Return the packaged triage prompt."""
    return Path(__file__).with_name('prompts').joinpath('triage.md').read_text()
