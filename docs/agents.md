# Agents in Claude Code and Antigravity

[Back to Comradex](../README.md)

Claude Code and Antigravity can start agents that run in Codex, Claude or a
configured ACP provider such as Antigravity. The agents run in the Comradex
service with your existing sign-ins, and appear as ordinary chats in the Codex
Desktop model picker setup.

## Set up

The agents use the same service as the Codex Desktop model picker, so
[set that up](installation.md) first:

```sh
comradex enable-model-picker
```

### Claude Code

In Claude Code, run:

```text
/plugin install comradex-agents --marketplace nicosuave/comradex
```

Two settings appear under `/config`:

| Setting | Choices | Default |
| --- | --- | --- |
| Most access agents may have | `read-only`, `workspace-write`, `danger-full-access` | `workspace-write` |
| Who approves work outside that access | `ask`, `auto`, `never` | `ask` |

### Antigravity

From a checkout of this repository, run:

```sh
agy plugin install plugins/antigravity
```

To change access or approvals, add `--max-sandbox` or `--approvals` to `args` in
the plugin's `mcp_config.json`.

## Use

Ask for the agent you want:

> Have Codex review the pending changes while you update the docs.

Each agent has a name and keeps its context after it finishes, so you can ask
for more work from the same one. While it runs, the parent can read what it has
done, steer it, or stop it.

In Claude Code, each piece of work is a background task: it shows in `/tasks`,
and Claude picks up the report when it finishes, even if it was idle. Work
continues if you close the session. Resume the session to get the report. If an
agent has a question by then, it waits 30 minutes for you to come back before
Comradex declines it. Resume in the terminal to answer it; the desktop app cannot
show it, so Comradex declines it there.

In Antigravity, the call runs in the background and returns the report.

## Access and approvals

An agent never gets more access than the plugin setting, whatever the model asks
for. ACP agents run tools in their own process, so they need
`danger-full-access`. Read-only agents are available in Codex only.

When an agent needs to go beyond its access:

- **`ask`** shows you the command, files or tool call and waits. Claude Code can
  show this in the terminal only. In its desktop app and in scripts, Comradex declines the
  request, the agent continues, and the report lists what was declined.
- **`auto`** uses the agent's own automatic reviewer.
- **`never`** declines everything outside the access setting.

The model cannot answer these questions itself.

## Limits

- A session sees only its own agents.
- At most 10 agents run at once in one session.
- Restarting the Comradex service stops running agents. Their chats and edits
  remain, and a follow-up continues them.
