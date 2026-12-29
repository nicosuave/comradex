# Agents in Claude Code and Antigravity

[Back to Comradex](../README.md)

Claude Code and Antigravity can start agents that run in Codex, Claude or a
configured ACP provider such as Antigravity. The agents run in the Comradex
service with your existing sign-ins, settings and skills. Their chats are kept
[apart from yours](#where-their-chats-are), so they do not fill your chat lists.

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

To connect Antigravity to a remote Comradex MCP server instead of the local
service, install `plugins/antigravity-remote` and set `COMRADEX_MCP_URL` to its
endpoint (such as `https://agents.example.com/mcp`) on the plugin page before
enabling it.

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

### Provider-hosted tasks

[Enabling cloud delegation](cloud-history.md#external-mcp) for Desktop also
lets local and remote MCP clients run Codex or Claude tasks on the provider’s
servers. Ask explicitly for cloud execution. Local execution remains the default.

### Optional Claude Code events

Claude Code already delivers task reports. To also hear when **any** agent in
the session finishes, including a nested agent, enable
[Claude Code MCP events](https://code.claude.com/docs/en/mcp#subscribe-to-events)
in a supported local terminal session with Code Mode off.

```sh
CLAUDE_CODE_EXPERIMENTAL_MCP_EVENTS=1 claude
```

Ask Claude to subscribe to `agent.finished` from Comradex and approve the
subscription. In `/tasks`, select the subscription and press `x` to stop it.
The event contains an agent ID and status. Use `list_agents` for reports.
Subscribing can wake Claude in addition to its ordinary task notifications.

Comradex supports [MCP Events](https://modelcontextprotocol.org/extensions/events/overview)
push and poll on the local stdio connection. The relay resumes active streams
when the daemon restarts. A reconnecting client can replay up to the last 128
completions from the past week using its cursor. If the cursor expires,
`truncated` signals a gap and `list_agents` shows current results. Starting
a subscription without a cursor only delivers future events.

### Where their chats are

Agents keep their chats in `~/.comradex/subagents`, in `codex`, `claude` and
`agy`. Set `agents_home` under `[proxy.codex_app_server]` in `comradex.toml` to
use another folder. A tool that searches your chat history needs these folders
added to find agents' work.

To continue an agent's work yourself, ask for an agent that you can open in the
Codex app. That one is an ordinary chat in your Codex sidebar. Codex lets one app
use a chat at a time, so open it after the agent finishes.

Agents started before this version keep their chats where they are.

### Where isolated worktrees go

Set `worktree_root` under `[proxy]` in `comradex.toml` to an absolute directory
for new isolated worktrees. Restart the service to apply the change.
Comradex creates the directory if needed. If you omit this setting, each agent
registry uses its own `worktrees` directory. Existing worktrees, conversations
and other agent state stay where they are.

## Use from cloud chats

Comradex can also serve agents to chats that do not run on this computer, such
as Claude cloud sessions, claude.ai and ChatGPT. The chat calls a remote MCP server in
the Comradex service, through a tunnel or HTTPS proxy that you run.

This puts something that can run commands on your computer on the internet, behind
a login. It is off unless you add this to `comradex.toml`:

```toml
[proxy.remote_agents]
address = "127.0.0.1:8790"
public_url = "https://agents.example.com"
max_sandbox = "workspace-write"
approvals = "ask"

[proxy.remote_agents.projects]
website = "/Users/me/Code/website"
```

`projects` names the folders that agents may be started in. `max_sandbox` and
`approvals` work as in the plugin and default to the values above.

When a chat uses remote MCP to start a local agent in a Git repository, Comradex
creates a detached worktree for that agent on your computer.
For a project containing several checkouts, pass the checkout name as
`repository` to `spawn_agent`. For example, if `code` points to a directory
containing `website/.git`, select project `code` and repository `website`.
Comradex uses the same managed worktree directory as other isolated agents.
The worktree starts at the current default branch from `origin`, or local HEAD when there
is no origin. `list_agents` shows the path. Follow-ups reuse it, including
after a restart. Start a new agent for work previously done in a shared root.

- `workspace-write` limits what agents change, not what they read. A connected
  chat can have an agent read any file that you can.
- With `approvals = "ask"`, the chat answers when an agent needs to go beyond its
  access. Anyone who got hold of a chat's login could then approve their own
  requests. Use `never` to decline them all instead.
- `max_sandbox = "danger-full-access"` lets a connected chat run anything on this
  computer, including changing who may connect. Codex agents then never ask, even
  with `approvals = "ask"`, because nothing is outside their access.
- ACP agents, such as Antigravity, cannot be limited to a folder. To use them while
  other agents keep to `max_sandbox`, add `acp_full_access = true`. It needs
  `approvals` to be `ask` or `auto`, which then decide what the ACP agent may run.
  What it asks about is up to the provider's own permission settings. Agents that
  it starts keep to `max_sandbox`. On macOS, Comradex limits the remote ACP
  process and its local subprocesses to writes in their own worktree and the
  repository's shared Git metadata within the project. This restriction does
  not cover external services or paths outside the project.
- `approvals = "auto"` with `max_sandbox = "workspace-write"` gives Codex agents
  Codex's auto-review: they work freely in the project, and Codex's own reviewer
  decides on network access and anything else beyond it. You are asked only about
  what the reviewer turns down. If you allow it, the agent tries exactly that
  action again; until you answer, its task stays open.

1. Run `comradex service restart`. Then run
   `comradex remote-agents --new-key` in your own terminal, not through an agent,
   and keep the owner key it prints in a password manager. Comradex stores only a
   hash of it.
2. Forward your public address to `http://127.0.0.1:8790`, at the root and
   not only for `/mcp`. To share a host with another service, see
   [below](#share-a-host).
3. In Claude, add a custom connector with the URL
   `https://agents.example.com/mcp` and no client ID. In ChatGPT, add a custom
   MCP server with the same URL and OAuth authentication. In Antigravity,
   install `plugins/antigravity-remote` and set `COMRADEX_MCP_URL` to that URL.
4. The connector opens an approval page. Enter the owner key.
   Approve only a connection you just started.

Each piece of work is an MCP task there too. With `ask`, the chat shows an
agent's question as a form. The agent waits until you answer, so if you closed the
form or see none, ask Claude to show the question again. Cowork and scheduled runs
cannot show one. There Comradex declines the request, or the app stops the task;
use `auto` or `never` for those.

All connected chats share each project's agents. Your local sessions have their
own. `comradex remote-agents` lists the connected apps.

If a login or the owner key may have leaked, run
`comradex remote-agents --revoke-all`. It disconnects every app, stops the agents
they started locally and replaces the owner key. Check provider-hosted sessions
separately and stop any remaining work at the provider. If you changed `projects` since the
service started, run `comradex service restart` too.

Restart the service for a change to these settings to take effect. Agents then
carry on only in projects that are still listed, and only if their access still
fits `max_sandbox` and `approvals`.

Any app can ask to connect, but none gets access without your owner key. The
approval page shows the app's name, which the app chooses, and the address the
access goes to.

### Share a host

One address can serve Comradex next to something else. Give `public_url` a path:

```toml
public_url = "https://mac.example.ts.net/comradex"
```

The connector URL is then `https://mac.example.ts.net/comradex/mcp`, and the
login stays separate from the other service's. Forward `/comradex` and its two
login metadata paths, which the OAuth standards place outside it. Keep the paths
in the forwarded requests. `comradex remote-agents` lists them. With Tailscale
Funnel:

```sh
for path in /comradex /.well-known/oauth-protected-resource/comradex /.well-known/oauth-authorization-server/comradex; do
  tailscale funnel --bg --set-path "$path" "http://127.0.0.1:8790$path"
done
```

Funnel keeps these after a restart. Claude connects only on port 443, so another
Funnel port does not work.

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

- A session sees only its own agents. Cloud chats share theirs.
- By default, up to 25 agents can start or run at once in a session or cloud
  project. The same limit applies to each harness across the service. Set
  `max_running_agents` under `[proxy]` in `comradex.toml` to a positive integer
  to change both limits. Lowering the limit leaves running agents alone.
  Open connections, inference traffic and provider errors do not reduce the limit.
- The result of finished work is kept for a week.
- Restarting or updating Comradex cuts off what running agents are doing. When the
  service is back, each agent carries on with its task by itself, and the task
  reports its result as usual. A command that was running then may run again. An
  agent whose work cannot be carried on, or that was cut off more than a day ago,
  reports why. Its chat and edits remain, and a follow-up continues it. Agents
  that you start from a chat in the Codex app do not carry on by themselves.
