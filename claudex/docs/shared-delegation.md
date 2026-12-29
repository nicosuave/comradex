# Shared delegation

The local desktop router exposes one `comradex_agents` catalog to Codex, Claude,
and configured ACP harnesses. Codex uses a thread-scoped stdio MCP server
through the existing `mcp-bridge` helper; the router also supplies model-facing
dynamic declarations for desktop clients. Claude receives the catalog through
its native SDK MCP server as `comradex_agents__<tool>` tools. ACP harnesses
receive the same catalog through their `codex_desktop` stdio MCP bridge. All
transports call the same router dispatcher. Native same-harness delegation
remains available; for ACP harnesses whose internal subagents do not map onto
Codex child threads, `comradex_agents` creates visible child sessions across
Codex, Claude, and ACP models.

## Tools

| Tool | Arguments | Behavior |
| --- | --- | --- |
| `list_capabilities` | Optional `harness`, `query` | Lists available harnesses, advertised models, reasoning efforts, supported narrowing modes, caller ceiling, and available agent slots. |
| `spawn_agent` | `harness`, `model`, `message`; optional `execution`, `repo`, `name`, `effort`, `sandbox`, `approval_policy`, `isolation`, `idempotency_key` | Starts a local or configured hosted child session and returns its `agent_id` (plus `worktree_path` when isolated). Deduplicates retries when `idempotency_key` matches an existing or in-flight spawn for the same parent. |
| `list_agents` | None | Returns this task tree's delegated agents, statuses, pending approval/input requests, worktree paths, and final reports. |
| `read_agent` | `agent_id`; optional `after`, `limit` | Returns what the child has done so far, also while it runs: messages, commands with output, file changes and tool calls. Defaults to the latest 20 entries; `after: 0` pages from the start and `next_after` continues. |
| `send_message` | `agent_id`, `message` | Steers an active turn; queues input for an idle child's next follow-up. |
| `followup_task` | `agent_id`, `message` | Continues the same native child session; steers it if already active. |
| `interrupt_agent` | `agent_id` | Interrupts the child and its running descendants through native turn controls. Does not delete its thread or edits. |

For example, a Codex parent can call:

```json
{
  "harness": "claude",
  "model": "opus",
  "name": "Review parser behavior",
  "message": "Review the parser changes without editing files. Return actionable findings with source references."
}
```

A Claude parent uses `harness: "codex"` and a model from Codex's catalog.
For long-running tasks, use `effort: "persistent"` with a model such as
`gpt-6.3-astra` when its `supportedReasoningEfforts` includes that setting.
Cross-harness children receive a fresh task briefing without the parent transcript.
For a configured ACP provider, use `harness: "acp"` and the exact model ID from
the desktop picker, such as `gemini-4-neon`. The router checks both the configured
model list and the provider's catalog before creating the child. Existing chats
whose saved tool schema only accepts the two native harnesses can use
`harness: "codex"` for an ACP model. Native Codex catalog matches take precedence.

## Threads started from iOS

When iOS connects to a Mac running Codex through Comradex, it can start a
thread directly in the native app-server. The launcher registers
`comradex_agents` for that app-server process so these threads can use the
same Codex, Claude and configured ACP targets as Desktop. This leaves the
user's Codex configuration and native model picker unchanged. After upgrading
Comradex, relaunch Desktop so the new app-server receives the registration.

For example, in a full-access chat with Antigravity configured, ask

> Use comradex_agents to spawn gemini-4-neon with harness acp. Ask it to
> review the pending changes and wait for its report.

The router checks that `_meta.threadId` matches the thread in
`_meta["x-codex-turn-metadata"]`. On the first call of each remote turn it
subscribes to the native thread to confirm its effective settings and match
the reported turn ID against the active turn. This requires a resumable
top-level thread. Desktop starts retain their own scoped endpoints.

## Permissions and scope

The caller's thread is bound by its transport. Tool arguments cannot select a
parent thread, arbitrary `cwd`, or approval reviewer, and can never escalate
permissions above the parent. Optional `sandbox` (`read-only`,
`workspace-write`, `danger-full-access`) and `approval_policy` (`on-request`,
`never`) may explicitly **narrow** a child below the parent's effective
permissions (`child <= parent`); any broader request is rejected. Optional `isolation: "worktree"` creates a detached git worktree at `HEAD`
(preserving any repo-relative subdirectory) under Comradex's private worktrees
directory so parallel coding children do not collide on the parent checkout.
Worktree operations run asynchronously off the router loop; deleting a child
thread removes its worktree only when it is clean, still at `HEAD`, and not
referenced by descendant agents (dirty or advanced-HEAD worktrees are preserved).
Spawn uses the effective settings reported by the native server and checks the
child's effective settings before submitting its task. Working directory (or
recorded worktree path), writable roots, network policy, temporary-directory
restrictions, approval policy and reviewer are all verified fail-closed.
Disabled plugin selections and project placement are inherited too.

## Event-driven wakeups, control lane, and concurrency

Desktop always sends notifications. When the only remaining work depends on a
child, end the parent turn. The child keeps working. Use `list_agents` after a
notification to collect the reports.

- Older chats may still show `wait_agent` and `notify_parent`. The router rejects
  waits on running agents and ignores attempts to disable notifications.
- While a child runs, repeated `list_agents` calls in the same parent turn require
  a change in the agent roster, status, turn or pending requests. A new parent
  turn can always request a fresh snapshot.
- If the parent ends its turn while children are still running, the router
  automatically wakes the parent with a compact pointer turn when a child
  completes, errors, or blocks on an approval/input request.
- Completion reports arriving while the parent is active coalesce into one
  wake turn when the parent becomes idle. A blocking question or approval
  goes immediately to the active turn. If that turn has ended or cannot
  accept input, the router queues the notification for the next idle turn.
  The user still decides the original request.
- Uncollected reports from persistent children survive a restart. Resuming
  the parent restores those notifications, even if the previous window is
  still closing. Acknowledged notifications stay delivered. If the connection
  breaks before acknowledgment, a notification may repeat. The router never
  repeats the child's task to deliver its report. Requests from a closed
  connection expire, and ephemeral chats keep notifications in memory only.
- If a blocked approval/input request is resolved by the user before the queued
  wake fires, the router cancels the stale wake.
- If the parent already collected a child's report, no duplicate completion
  wake is sent.
- Interrupting a parent (`turn/interrupt`) runs on the router's control lane
  (bypassing queued turns and global catalog blocks), stops running descendants,
  and drops queued wakes for that parent.

Comradex allows up to 25 starting or running agents per task tree and per
harness across the service by default. Set `max_running_agents` under `[proxy]`
to change both limits. New tasks and follow-ups use the same slots.
`list_capabilities` reports how many launches fit within both limits.
Account health, inference traffic and past errors do not change the slot count.

Codex MCP calls must carry the native `_meta.threadId` matching their bound
endpoint. Native same-harness children that inherit a parent's endpoint are
rejected on that endpoint; they cannot delegate with the parent's permissions.
Explicit shared-tool children receive their own scoped endpoint. Codex clients
that omit this native metadata cannot use the stdio delegation tools.

Native MCP approval prompts retain their existing behavior. The router forwards
them to the desktop without approving them or changing reviewer mode. Claude
children retain the facade's native permission modes, OS sandbox, scoped file
hooks and fail-closed callbacks. Codex children retain genuine Codex enforcement.

Execution defaults to local. [Cloud delegation](../../docs/cloud-history.md#delegating-hosted-work)
is available to configured Desktop and Remote Control parents through
`execution: "cloud"` for Codex or Claude. By default, Desktop uses the parent
project’s GitHub origin. Pass an absolute checkout path as `repo` to select a
different project, or a GitHub name for Codex. Fixed targets in the cloud
configuration take precedence. [External MCP clients](../../docs/cloud-history.md#external-mcp)
use the same cloud settings as Desktop and work in the selected project.
Cloud workers use the provider's
checkout and permissions. They cannot inherit a local worktree or narrower
sandbox. For local delegation, custom permission profiles,
external sandboxes and permission settings that the target cannot reproduce are
rejected. In particular, Claude currently cannot reproduce read-only profiles,
granular approval policies or temporary-directory exclusions. Unknown effective
permissions cause an error rather than a fallback to broader access.

ACP agents run tools in the provider's process and require a confirmed full-access
parent. The child inherits the approval policy and reviewer. An ACP child can
receive direct input, follow-ups and interruption through its facade, and an ACP
chat can delegate to Codex, Claude, or ACP children through `comradex_agents`.

The router retains authoritative start/resume/settings snapshots. For Desktop
dynamic tools it avoids rejoining an active Codex parent because that can
invalidate pending tool callbacks. If permission settings change without a fresh
native settings report, Codex delegation fails until its settings are refreshed
between turns. Requests alone are not treated as effective settings.

Codex reports settings only when they change, while the desktop restates every
turn's settings. Requests are therefore compared with the snapshot after the
same normalization as the child check: canonical roots, cwd as an implicit
writable root, and `guardian_subagent` as `auto_review`. A restatement keeps the
snapshot confirmed; any other difference, or a different permissions profile
id, waits for the native report.

Child turns are started on behalf of the calling turn, so they carry its id as
`parentTurnId` and its causal root as `rootTurnId`. Claude turns record that
root, and are otherwise their own root, as in Codex.

Agent control is scoped to the caller's task tree. Unrelated chats cannot message,
wait for or interrupt each other's agents through these tools. Maximum depth is 8.

## Desktop and lifecycle

Children use real native thread identities. The router adds parent/source/name
metadata, emits clickable `spawnAgent` collaboration activity, and preserves the
link when history is read or resumed. Parent and ancestor queries span both
backends; combined child lists have their own cursors. Ordinary top-level lists
hide delegated children, matching native subagent presentation. The native
sessions can accept direct input; embedded Claude `Agent` transcripts retain
their existing read-only behavior.

Opening a delegated Claude chat hydrates and subscribes to its native thread,
even while its turn is running. Desktop resume defaults do not replace the
child's inherited permissions, instructions, model or tools. Explicit
`thread/settings/update` and turn requests remain available for changing settings
and sending direct input.

Persistent child metadata and final reports are atomically written in a private
directory beside the facade socket (`<socket stem>.agents`). Native backends own
the transcripts. Ephemeral child metadata is kept in memory only. The router
does not automatically retry a submitted task after a timeout or disconnect.

Parent interruption stops its running descendants. Router shutdown interrupts
its owned children and waits for their native completion. After a crash, a new
router reconciles unfinished children whose previous owner process is gone,
preserves completed reports and interrupts still-active orphaned turns.
Another live router's children are not stopped during recovery.

These tools are provided by the local router, not by a standalone remote facade
connection. Claude Code and Antigravity sessions reach them through
[`comradex agents-mcp`](../../docs/agents.md). New Desktop chats receive the model-facing declarations at creation;
previously enabled chats retain their saved declarations. Older Claude and ACP
chats receive the merged catalog on idle resume without losing their existing
tools.

## Sessions outside Codex Desktop

`comradex agents-mcp` relays an MCP client's stdio to the daemon, which serves
the same tools to every such session over one router connection. The relay's
command-line options set the permission ceiling and who approves requests;
nothing the model sends can change them. The connection stops after five
minutes without sessions or running agents.

These parents have no native thread, so their agents differ in a few ways:

- Agents are addressed by name or ID, and a name is required and unique within
  the session.
- They run in homes of their own, because there is no parent chat to show them
  under and they would fill the person's chat lists. `show_in_codex` starts one
  in the person's own home instead.
- `spawn_agent` and `followup_task` return an MCP task to clients that support
  the tasks extension. With `--blocking` the call stays open until the agent
  finishes. Otherwise the client uses `wait_agent`.
- Approval requests and questions become MCP elicitations, including those from
  nested agents. A request that cannot be shown is declined and named in the
  agent's report.

`src/agent_home.rs` prepares those homes. They link to the person's settings,
skills and plugins. The person's own Codex home keeps the sign-in: agents get its
current access token in memory and ask for a new one when Codex needs it. Claude
uses its usual credential storage. The host has one router connection for these
agents and another for those in the person's home, each with its own records.

Codex locks a chat while any app-server has it loaded. The router unsubscribes
from an outside agent's chat soon after its work ends, and resumes it for a
follow-up.

When the daemon or Codex stops under an outside agent, the router keeps the
work instead of recording an interruption: `stopped_at` is set, and the turn
moves to `earlier_turns`. The next router leaves such agents to the host, which
has each one carry on in a new turn of the same chat (`comradex/carryOn`). The
turn is held to the access the session last gave, saved with the agent, or for
chats over the network to what the configuration allows now. The host retries
for about two minutes, then ends the work with the reason. Task IDs of all turns
of the same work lead to the same result. An agent that was asked to stop is not
carried on. If a Claude or ACP agent was cut off before its
session held the task, the facade sends the task again together with the next
message.

Cancelling a task interrupts the work and keeps the agent. Task IDs contain the
agent's ID and its turn, so a client can still collect a result after the daemon
restarts. Each finished turn's result is kept beside the agent records for seven
days, even when the agent has done other work since. An agent that fails
completes its task with an error result; a task fails only when Comradex cannot
learn the outcome.

`src/remote_agents.rs` serves the same host to chats over the network. It adds
an OAuth login and Streamable HTTP, and opens one relay connection per request.
The project that a tool call names selects the folder and the session; the task
ID ends with `@project` so that later requests find it again.

## Verification

`wire-tests/agents.rs` covers sessions outside Codex Desktop through the real
daemon. `wire-tests/router.rs` exercises both transports and directions, native approval
round trips, tree isolation, nested delegation, steering, queued input,
follow-up, interruption, pagination, reload and disconnect/crash recovery.
Deterministic native peers validate routing and settings; they do not enforce
an OS sandbox.

The opt-in `native_shared_delegation` test uses installed genuine Codex and Claude
executables with their normal authentication. It makes model calls in an isolated
test service, approves only the requested delegation MCP calls through the native
approval protocol without persisting approvals, verifies both child results and
parent links, then archives its generated test threads. It does not install or
restart the user's service.

Set `CLAUDEX_NATIVE_FACADE_SOCKET` to an installed service's control socket to
exercise that service instead. Only generated verification chats are archived.
The `native_side_chat_preserves_parent_snapshot_and_followup_recall` test uses
the same native executable/socket settings to verify temporary side-chat forks,
instruction overrides, boundary injection and follow-up recall.

```sh
CLAUDEX_NATIVE_CODEX=/absolute/path/to/codex \
CLAUDEX_NATIVE_CLAUDE=/absolute/path/to/claude \
mbx test --locked --features desktop-test-backends --test desktop-router native_shared_delegation -- --ignored --nocapture
```
