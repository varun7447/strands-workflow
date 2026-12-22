"""The Strands plugin that makes an agent durable.

The class is DurablePlugin, in runtime.py. WorkflowPlugin is the same class under the template's {Name}Plugin name.
Create one per agent with run.durable(name) rather than directly.
"""

from strands_workflow.runtime import DurablePlugin

WorkflowPlugin = DurablePlugin

__all__ = ["DurablePlugin", "WorkflowPlugin"]
