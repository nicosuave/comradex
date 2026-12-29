# Cloud sessions

On macOS and Linux, `comradex cloud` starts hosted coding sessions, sends
follow-ups and reads conversations as JSON. Comradex reads prompts from stdin.
Claude Code uses a private terminal for launch and full transcript imports. No
command falls back to a local agent. Desktop parents can also delegate work to
a hosted Codex or Claude child. Comradex leaves the native cloud sidebar
and model picker unchanged.

## Launch a session

Build with `mbx build --locked --bin comradex` and use
`target/debug/comradex` for the commands below. Each start can consume
provider quota and run tools under the selected cloud environment's permissions.

### Codex

For one turn with your existing Codex sign-in, configure `codex_cli` below
and use a CLI that supports `exec --cloud --json`. Run from the checkout
you want to work on or select a saved environment. Output is JSON Lines
until the turn finishes. Resuming keeps the original model and environment.

```sh
printf '%s' 'Review this repository' | comradex cloud exec codex
printf '%s' 'Investigate this failure' | comradex cloud exec codex --environment "$ENV_ID"
printf '%s' 'Explain the changes' | comradex cloud exec codex --resume "$CODEX_ID"
```

For history, live controls and delegation, build the Codex helper below and
set `COMRADEX_CLOUD_HISTORY` in your shell. Choose the default managed environment, a GitHub repository the
cloud account can access, or an existing saved environment.

```sh
printf '%s' 'Review the open issues' | comradex cloud start codex
printf '%s' 'Run the tests' | comradex cloud start codex --repo nicosuave/comradex
comradex cloud environments
printf '%s' 'Investigate the failing build' | comradex cloud start codex --environment "$ENV_ID"
```

The helper prepares the thread and submits the first message. A repo
selector sends a GitHub slug only. Local changes are never uploaded.
Follow-ups activate the named thread and request `StartIfIdle`, preserving
the existing settings. Wait for the current turn to finish before sending.

### Claude Code

Start a normal [Claude Code on the web](https://code.claude.com/docs/en/claude-code-on-the-web)
session with your claude.ai subscription. Configure `claude_cli` below and
use a clean, pushed GitHub checkout. No routine or runner is required.

```sh
printf '%s' 'Review the latest commit' | comradex cloud start claude --repo "$PWD"
```

Comradex runs `claude --cloud` with the signed-in Claude CLI. It checks
that the branch matches GitHub and disables automatic bundle uploads.
The receipt includes the session URL, native ID, branch and checked
commit. The branch can advance before Claude checks it out.

The CLI requires a terminal to create a session. Comradex allocates a
private PTY for that command, reads the creation receipt and closes
the launcher. It never answers terminal prompts. Complete any required
sign-in or checkout trust decision yourself in Claude Code. A missing
receipt is ambiguous. Check claude.ai/code before retrying.

Claude receives the description as a command argument, which may be
visible in a local process listing. Keep secrets out of it. Your plan
and organization determine cloud access and usage limits. Use an account
configured for Anthropic-hosted sessions. Comradex does not select a
runner. Follow-ups use the same session ID with headless `claude -p`.

For an optional preconfigured launch, create a
[Claude Code routine](https://claude.ai/code/routines) with the
desired repositories, permissions and a saved prompt telling Claude how
to use the supplied task. Add an API trigger and use its routine ID.
Supply its per-routine token as `COMRADEX_CLAUDE_ROUTINE_TOKEN` to the
start process only via a secret manager. Keep it out of the daemon and
the TOML file. This command works without any history configuration.

```sh
printf '%s' 'Review the latest commit' | comradex cloud start claude --routine "$ROUTINE_ID"
```

Each call to the [experimental fire API](https://platform.claude.com/docs/en/api/claude-code/routines-fire)
creates a new hosted session. The supplied text accompanies the saved
prompt. Repository selection comes from the routine. Its token only
permits starting that routine. To send a follow-up, configure `claude_cli`
below with a signed-in
[Claude Code CLI supporting headless cloud sends](https://code.claude.com/docs/en/claude-code-on-the-web).
History requires the separate reader below.

## Continue and read

Use the native `sessionId` from the receipt or Claude session link for subsequent calls.
For Codex this is the Cloud thread UUID. `desktopThreadId` identifies
the stable local ID used for a delegated child. A receipt acknowledges submission only.
On a timeout or ambiguous result, check the session before resubmitting.
Comradex never automatically repeats a submission.

```sh
comradex cloud list codex
comradex cloud list claude
printf '%s' 'Run the regression test too' | comradex cloud send codex "$CODEX_ID"
printf '%s' 'Summarize the changes' | comradex cloud send claude "$CLAUDE_ID"
comradex cloud read codex "$CODEX_ID"
comradex cloud read claude "$CLAUDE_ID"
```

Prompts must contain 1 to 65,536 characters including any trailing newline.
Read by native ID to fetch a fresh transcript even when it is missing from
the catalog. The configured account must have access. Treat output as
private and untrusted.

## Watch and control a session

```sh
comradex cloud watch codex "$CODEX_ID"
comradex cloud watch claude "$CLAUDE_ID"
printf '%s' 'Focus on the failing test' | comradex cloud steer codex "$CODEX_ID" "$TURN_ID"
printf '%s' 'Run another check afterward' | comradex cloud queue codex "$CODEX_ID"
comradex cloud interrupt codex "$CODEX_ID" "$TURN_ID"
```

Codex watch streams live changes as JSON Lines. Stopping the watcher detaches
without cancelling the turn. For a pending input or approval, open the
provider session. Comradex never answers these requests on your behalf.
Steering checks the active turn before submission and checks the receipt.
The upstream API targets the active turn, so a change between those checks
can still redirect input. Check the thread if the outcome is uncertain.

The built-in Claude watcher checks every three seconds at first. Each
unchanged response doubles the interval up to 24 seconds, even during long
turns. New activity restores the three-second interval. Each check reads
the full paginated log through the signed-in CLI. It consumes no model turn.
A disconnected Codex stream exits with an error. Delegated agents also
check history to recover missed completions.
`send` and `queue` both enqueue messages. Claude does not expose a confirmed
turn-specific steer or interrupt through this adapter.

## Configure the readers

Use either reader or both. History readers use JSON over pipes. Automatic
Claude imports also open a private terminal.
Keep the config and executables in a trusted location outside project
checkouts. The reader account determines which history you can see.

### Codex Cloud

From the Comradex checkout, run `bash scripts/build_cloud_history.sh` with
a recent stable Rust toolchain, curl and tar. The script verifies pinned
sources, runs the helper tests, and prints the executable path. Copy the
executable to a persistent location before cleaning the build directory.

The helper uses your current Codex ChatGPT sign-in through the pinned
[Codex login library](https://github.com/openai/codex/tree/f8cc658d4616a071489aa0d2d67a04b57cb20412/codex-rs/login).
Run it as the same user with the same `CODEX_HOME` as Codex. Check
`codex login status` to confirm the account uses ChatGPT. If the session
expires, reopen Codex to reconnect. The helper does not refresh the login,
use API keys or draw from the relay account pool.

Point `codex` directly at `comradex-cloud-history`. Run the helper with
`list` to check discovery or `read <thread-uuid>` to fetch a conversation.
Both commands print private data. Your account needs Cloud access.

Rebuild the helper when upgrading. Delegated agents use its
local `identity` command to bind history, controls and recovery to the
selected ChatGPT user and workspace. Reconnect Desktop after switching
accounts. Restore the original account to continue an existing agent.
The helper uses the base configuration from `CODEX_HOME`. It does not
select a command-specific `--profile`.

Existing launchers can still supply both `CODEX_CLOUD_ACCESS_TOKEN` and
`CODEX_CLOUD_ACCOUNT_ID` to the helper as an explicit override. A partial
or empty override fails. Keep credentials out of router configuration,
shell arguments and the daemon environment.

### Claude Code Cloud

Set `claude_cli` to your signed-in Claude Code executable. By default Comradex
reads known session IDs through `claude mcp serve` and
[`RemoteTrigger.get_run_log`](https://code.claude.com/docs/en/agent-sdk/typescript#remotetrigger).
The CLI handles authentication. Reading and watching need no additional
model turn. A watcher reuses one server and follows log pages on each refresh.

Claude Code documents this tool for scheduled tasks. Version 2.1.356 also
accepts ordinary cloud session IDs on Max. Access depends on the account
and organization settings. The live log supplies prompts, assistant replies and turn results.
It flattens whitespace and omits tool traces in this view. On CLI 2.1.356,
long prompts show the first 1,000 characters and long replies the first 2,000.
Comradex matches submitted prompts in that form.

A reply that still uses the condensed log carries `formatting: "flattened"`,
including short answers. Check this before copying indented code. Shortened
prompts and replies also carry `truncated` and `omittedChars`.

When a Claude checkout is available, Comradex prefers the original reply from
a matching local Claude Code import. It first checks live access and matches the session
URL, reply order and condensed text. Only assistant messages marked as remote
are eligible. Local continuations stay private. Without a match, the live log
remains available. A recognized omission carries `truncated: true` and
`omittedChars` in the message. Paging cannot recover text missing at the source.

### Automatic import of shortened Claude replies

With `claude_cli`, automatic import is on by default for delegated projects
and for a trusted `claude_repo`. Set `claude_auto_import = false` to disable it.
An explicit external reader overrides the native reader. Without a checkout,
Comradex can still read the condensed log.

When a completed turn contains a shortened reply, Comradex first
looks for a matching native transcript. On a miss it runs
`claude --safe-mode --teleport <session-id>` in an empty directory with
isolated Git metadata. The selected checkout supplies its GitHub origin.
Git transports are disabled during import. No worktree is added, no source
files are checked out and the active branch stays unchanged.

Once Claude shows an empty editor, Comradex sends the local `/export`
command to persist the transcript without a model turn. It removes the
temporary Git metadata and plain-text export. Later reads reuse Claude's
structured local history, which preserves the original formatting. Claude
retains that transcript locally. A private lock file in the Git common
directory records a digest for five minutes after a failed attempt so
repeated reads can use the available log without relaunching the terminal.
A new shortened reply can trigger a new attempt immediately. Ambiguous or
reordered matches stay condensed.

The interactive prompt and transcript format can change across CLI versions.
If a trust or sign-in prompt appears, the session belongs to another
repository, or the matching text is unavailable, check for `truncated` before
using the reply. Compaction may omit older messages. To import manually,
run `claude --teleport <session-id>` in a clean checkout at `claude_repo`
and use `/export <filename>` in Claude Code. Teleport may switch branches.
Reopen the cloud chat or run `comradex cloud read claude <session-id>` to refresh.

The default list uses IDs saved alongside this configuration at launch,
with local binding times. To read a session created
elsewhere, pass its native ID to `comradex cloud read claude`.

For raw events and broader discovery, set `claude` to an independently
authorized [cloud-sessions](https://github.com/ramene/cloud-sessions)
reader (CLI interface reviewed at 0.2.5). This overrides the default reader.
Comradex calls `list --json` and
`events <session-id> --raw`. This integration relies on unofficial interfaces.
The list can be limited to tracked sessions depending on reader configuration.
The raw view preserves multiline tool output. The adapter rejects responses
that signal additional pages or truncation. A provider may still omit older
messages without reporting it. Discovery includes the recent routine runs returned by the reader
(up to three per routine with 0.2.5).

## Configure the CLI and delegation

Create a TOML file with absolute paths and omit the key for any unused
reader. The directory in `cwd` must already exist. It does not need a checkout.

```toml
cwd = "/Users/me/Cloud history"
codex = "/Users/me/.local/bin/comradex-cloud-history"
# claude = "/Users/me/.local/bin/cloud-sessions" # optional raw reader override
codex_cli = "/opt/homebrew/bin/codex"
claude_cli = "/Users/me/.local/bin/claude"
# claude_auto_import = false # disable automatic recovery of shortened replies

# Optional fixed targets. Omit these to use the parent project.
# claude_repo = "/Users/me/Code/comradex"
# repo = "nicosuave/comradex"
# environment = "asenvcfg_..."

# All four default to false.
writable = false
delegation = false
remote_control = false
external_mcp = false
```

Set `COMRADEX_CLOUD_HISTORY` to the absolute TOML path in the shell
running the CLI. For delegation, also set it on the Comradex process hosting
the Desktop router. Connect a new client after starting the configured host.

## Delegating hosted work

Set `writable = true` and `delegation = true`. Configure `codex` for Codex
Cloud and `claude_cli` for Claude Code on the web. Leave `repo`, `environment`
and `claude_repo` unset to use the current project. To allow Remote Control
clients to view and delegate cloud work, also set `remote_control = true`
on the host.
For local stdio and remote HTTP clients, see [External MCP](#external-mcp).

Open a cloud child under its parent to read its history. Send follow-ups
through the parent using `followup_task`. Standalone sessions stay in the
provider’s own interface and are also accessible through the CLI.

A persistent parent through Desktop or enabled Remote Control with full
access, approval policy `never` and no disabled plugins can use the following `spawn_agent` arguments.

```json
{
  "harness": "codex",
  "execution": "cloud",
  "model": "gpt-6.3-astra",
  "message": "Review the latest pushed changes and report findings.",
  "idempotency_key": "review-pushed-changes"
}
```

Desktop finds the Git checkout containing the parent’s working directory,
including subdirectories and linked worktrees. The checkout needs one GitHub
`origin` over HTTPS or SSH. If Comradex cannot identify the project, the launch
stops before it sends the prompt. The cloud configuration’s `cwd` is only for
display.

- **Codex** receives the GitHub repository name. The hosted environment chooses
  the checkout. It does not receive your local branch or uncommitted changes.
  To select a different repo, pass `"repo": "owner/name"` to `spawn_agent`.
- **Claude** starts from the checkout’s clean, named branch. Push or synchronize
  the branch first. A GitHub name alone can only confirm the current
  checkout’s origin.
- Both providers accept an absolute checkout path as `repo`. Follow-ups and
  recovery stay with the original cloud session if the parent changes projects.

To pin a destination across projects, set `repo` or `environment` for Codex,
or `claude_repo` for Claude. Omit the tool’s `repo` argument for pinned targets.
A matching Codex repository name is also accepted. A task cannot override a pin.

Comradex passes model and effort flags to the CLI, but the launch receipt
does not confirm the effective model.
Codex uses the hosted checkout for the selected repository or environment.
Comradex never pushes a commit. Confirm the revision in the result when an
exact checkout matters.

Use `read_agent` to inspect work and `list_agents` for the report.
For Codex, a declared final answer takes precedence over progress messages.
`report_metadata` identifies the source messages and any formatting or
truncation flags. While a reply can still change, its preview appears in
`writing` and does not advance the history cursor.
Replies over 4,000 characters span numbered entries. Start with `after=0`,
then pass `next_after` as `after` while `has_more` is true. For each
`message_seq`, concatenate the `text` fields in `part` order without a
separator. The last part equals `parts`. Consecutive pages of a completed
task can reuse one snapshot for up to 60 seconds between pages on the
same connection. Up to four agents can be paged concurrently. Start at
zero to fetch fresh history. If you imported the session after
completion, restart at zero to read the updated text. The previously delivered
report is a snapshot.

An idle `send_message` queues text for the next `followup_task`. The
65,536-character limit includes separators and any delegation instructions.
If an older queue exceeds this limit, use `drain_queue: true` on a follow-up
to send one fitting prefix with your message. An oversized entry can be
split. Check `queued_remaining` before sending more.

Active steering and interruption require Codex. Stop Claude in the provider session. Closing the
window leaves hosted work running. Reconnection resumes observation of the
same session. An `observation_error` means the task may still be running.
Restore the original login and reader, then use `read_agent` or reconnect
to resume monitoring. If a launch receipt is lost, a supplied
`idempotency_key` stays reserved across restarts. Check the provider before
using a different key. Cancellation during submission can leave remote work
running, especially on Claude. Verify it in the provider session.
Review patches in the cloud history before applying any changes locally.
Hosted Antigravity sessions have no supported ACP transport in agy 1.6.1.

## External MCP

To let connected MCP clients start hosted work, set `writable = true`,
`delegation = true` and `external_mcp = true` in the cloud TOML file used by
the daemon. Restart the service and reconnect clients to refresh their tools.
This applies to local stdio and to authenticated HTTP clients for configured
projects, including clients already authorized. Read-only sessions cannot
launch hosted work. Remote Control has its own setting.

This grants access to the configured provider accounts and consumes their
quota. Cloud tasks run with the provider’s permissions. Local sandbox and
approval settings govern local execution. Review provider access before
enabling this option.

Use `spawn_agent` with `execution` set to `cloud`. For example, a remote client
can send this request for a repository inside a project named `code`.

```json
{
  "name": "review",
  "project": "code",
  "repository": "website",
  "execution": "cloud",
  "harness": "claude",
  "model": "opus",
  "message": "Review the latest pushed commit without making changes."
}
```

Use `"harness": "codex"` and a Codex model for Codex Cloud. Local clients
omit `project` and use their workspace. Omit `repository` when the workspace
or project is already a Git checkout. For a collection, supply a direct
checkout name. MCP clients cannot pass Desktop’s `repo` override, a local
path, `show_in_codex: true`, `isolation`, `sandbox` or `approval_policy`.
A configured repository pin must match the checkout. Saved Codex environments
are unavailable over external MCP.

Use the same task and agent names for results, reads and follow-ups.
On restart, Comradex resumes observing the hosted session. Provider approval
requests must be answered there. Stop active Claude work in Claude Code on
the web. Disconnecting an MCP client does not cancel provider work.

## History behavior and limits

- Delegated children inherit their parent’s folder. Opening a child fetches
  its history using the session ID saved with the delegation.
- The most recently opened snapshot is reused for page requests for up to
  60 seconds. The router supports turn, item and metadata pagination, item
  lookup and deferred inline image reads. Claude’s native import retains
  local history as described above. Provider file references can appear as
  placeholders. Codex reports unavailable items in `unsupportedItemCount`.
- The reader has 90 seconds and a 64 MiB stdout limit per history fetch.
  App-server replies have a 32 MiB limit. For large conversations resume
  with `excludeTurns: true` and fetch smaller item or turn pages.
- Codex loads every page of turns and items separately. If a new turn
  appears between reads, reopen the chat to retry. No read activates or
  interrupts a remote worker.
