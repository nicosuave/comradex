---
name: comradex-delegate
description: Delegate work to an agent in another harness (Codex/GPT, Claude, or configured ACP providers) via a remote Comradex MCP server. Use when the user asks to run a remote Codex, GPT, or Claude agent, get a cross-harness review or second opinion via Comradex, or check on remote Comradex agents.
---

# Comradex Remote Agents

Use the `comradex-remote` MCP tools from this plugin directly. Do not wrap them in a local subagent or shell out to another CLI.

1. Call `list_capabilities` to see available harnesses and models unless you already know the exact IDs.
2. Every tool other than `list_capabilities` accepts a `project` argument naming one of the configured projects on the remote Comradex server (its schema enumerates the allowed project names; it may be omitted only when a single project is configured).
3. Call `spawn_agent` with `project`, a short unique `name`, `harness`, `model`, and a self-contained `message`. The remote agent cannot see this conversation, so include the goal, relevant paths, constraints, and what to report back.

While an agent runs:

- `list_agents` lists agents for a project.
- `wait_agent` waits up to 60 seconds for an agent and returns its state when starting work did not already return a report.
- `read_agent` inspects its messages, commands, and edits so far.
- `send_message` steers it without interrupting.
- `interrupt_agent` stops the current work while keeping the agent.

After an agent finishes, use `followup_task` to give the same agent additional work with its context intact rather than spawning a fresh agent.

When spawning multiple agents that edit the same repository, pass `isolation: "worktree"` on each.

If a report notes that an action or approval request was declined, tell the user what was declined so they can adjust `max_sandbox` or `approvals` under `[proxy.remote_agents]` in `comradex.toml` if needed.
