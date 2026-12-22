"""A model that follows a script, so the examples run without an API key. Not part of the package."""

import json

from strands.models.model import Model


class ScriptedModel(Model):
    """Each script item is final text, or a list of (tool name, input) calls for one turn."""

    def __init__(self, *script):
        self.script = script

    def update_config(self, **kwargs):
        pass

    def get_config(self):
        return {"model_id": "scripted"}

    async def structured_output(self, *args, **kwargs):
        yield {}

    async def stream(self, messages, *args, **kwargs):
        item = self.script[sum(m["role"] == "assistant" for m in messages)]
        yield {"messageStart": {"role": "assistant"}}
        if isinstance(item, str):
            yield {"contentBlockStart": {"start": {}}}
            yield {"contentBlockDelta": {"delta": {"text": item}}}
            yield {"contentBlockStop": {}}
        else:
            for i, (name, tool_input) in enumerate(item):
                yield {"contentBlockStart": {"start": {"toolUse": {"name": name, "toolUseId": f"call-{i}"}}}}
                yield {"contentBlockDelta": {"delta": {"toolUse": {"input": json.dumps(tool_input)}}}}
                yield {"contentBlockStop": {}}
        yield {"messageStop": {"stopReason": "end_turn" if isinstance(item, str) else "tool_use"}}
        yield {
            "metadata": {"usage": {"inputTokens": 0, "outputTokens": 0, "totalTokens": 0}, "metrics": {"latencyMs": 0}}
        }
