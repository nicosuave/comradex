---
name: delegate
description: Hand work to an agent in another harness (Codex/GPT, Claude, or Antigravity/Gemini) with the comradex agents tools. Use when the user asks for a Codex, GPT, Gemini or Antigravity agent, a second opinion from another model, or a review by another harness.
---

Use the `agents` MCP tools from this plugin directly. Do not wrap them in a Claude subagent or shell out to another CLI.

1. Call `list_capabilities` for the available models, unless you already know the exact ID.
2. Call `spawn_agent` with a short unique `name`, `harness`, `model` and a self-contained `message`. The agent cannot see this conversation, so include the goal, relevant paths, constraints and what to report back.
3. The work runs as a background task. Continue with other work or end your turn; the report arrives when the task finishes. Do not poll.

While an agent runs:

- `read_agent` shows its messages, commands and edits so far.
- `send_message` steers it without interrupting.
- Stopping the task, or `interrupt_agent`, stops the work and keeps the agent.

After it finishes, `followup_task` gives the same agent more work with its context intact. Prefer that over a new agent for related work.

Several agents that edit the same repository should each use `isolation: "worktree"`.

If a report says requests were declined, tell the user what was declined. They can change the access or approval setting for this plugin in `/config`.
