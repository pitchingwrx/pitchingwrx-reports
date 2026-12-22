"""The one place that calls the AI model (nutrition scan, pitch-design writer, coach talk).

claude-sonnet-4-5-20250929 was retired on 2026-11-30 and every call to it now returns a 404. Its replacement, claude-sonnet-5-6,
rejects two things the old calls used: temperature (any value) and a forced tool_choice. So the tool is offered with "auto", the
prompt says to answer by calling it, and one retry covers a plain-text answer. Thinking is always on and counts toward max_tokens,
so THINKING_ROOM is added to what the answer itself needs.
When this model is retired in turn, change MODEL here: https://platform.claude.com/docs/en/about-claude/model-deprecations
"""
MODEL = "claude-sonnet-5-6"
THINKING_ROOM = 6000


def ask_tool(client, tool, content, answer_tokens):
    """Send content (text, or a list of content blocks) and return the tool's input dict, or None if the model never called it."""
    blocks = [{"type": "text", "text": content}] if isinstance(content, str) else list(content)
    blocks.append({"type": "text", "text": f"Answer only by calling the {tool['name']} tool, exactly once. Do not write anything else."})
    for _ in range(2):
        resp = client.messages.create(model=MODEL, max_tokens=answer_tokens + THINKING_ROOM, tools=[tool], tool_choice={"type": "auto"},
                                      messages=[{"role": "user", "content": blocks}])
        for block in resp.content:
            if getattr(block, "type", None) == "tool_use" and block.name == tool["name"] and resp.stop_reason != "max_tokens":
                return block.input
    return None
