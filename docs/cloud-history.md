# Cloud sessions

On macOS and Linux, `comradex cloud` starts hosted coding sessions, sends
follow-ups and reads conversations as JSON. Comradex reads prompts from stdin.
Claude Code uses a private terminal for launch and full transcript imports. No
command falls back to a local agent. Desktop opens
conversations from other devices. You can separately enable
writes and allow agents to delegate work to a configured cloud target.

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

For history, live controls and Desktop, build the Codex helper below and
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
the corresponding Desktop row. A receipt acknowledges submission only.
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
A disconnected Codex stream exits with an error. Desktop and delegated
observers also reconcile with history to recover missed completions.
`send` and `queue` both enqueue messages. Claude does not expose a confirmed
turn-specific steer or interrupt through this adapter.

## Configure the readers

Use either reader or both. History readers use JSON over pipes. Automatic
Claude imports also open a private terminal.
Keep the config and executables in a trusted location outside project
checkouts. The reader account determines which history Desktop can see.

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

Rebuild the helper when upgrading. Desktop and delegated agents use its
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

With `claude_repo` set, Comradex prefers the original reply from a matching
local Claude Code import. It first checks live access and matches the session
URL, reply order and condensed text. Only assistant messages marked as remote
are eligible. Local continuations stay private. Without a match, the live log
remains available. A recognized omission carries `truncated: true` and
`omittedChars` in the message. Paging cannot recover text missing at the source.

### Automatic import of shortened Claude replies

With `claude_cli` and a trusted `claude_repo`, automatic import is on by
default. Set `claude_auto_import = false` to disable it. An explicit external
reader overrides the native reader. Without a configured repository,
Comradex can still read the condensed log.

When a completed turn contains a shortened reply, Comradex first
looks for a matching native transcript. On a miss it runs
`claude --safe-mode --teleport <session-id>` in an empty directory with
isolated Git metadata. The configured repository supplies its GitHub origin.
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

## Configure the CLI and Desktop

Create a TOML file with absolute paths and omit the key for any unused
reader. The display directory must already exist. It groups all conversations
from the configured readers and does not have to contain a checkout.

```toml
cwd = "/Users/me/Cloud history"
codex = "/Users/me/.local/bin/comradex-cloud-history"
# claude = "/Users/me/.local/bin/cloud-sessions" # optional raw reader override
codex_cli = "/opt/homebrew/bin/codex"
claude_cli = "/Users/me/.local/bin/claude"
claude_repo = "/Users/me/Code/comradex" # trusted checkout for Desktop and agent launches
# claude_auto_import = false # disable automatic recovery of shortened replies

# Optional Desktop launch targets. Choose repo or environment for Codex.
repo = "nicosuave/comradex"
# environment = "asenvcfg_..."

# All three default to false.
writable = false
delegation = false
remote_control = false
```

Set `COMRADEX_CLOUD_HISTORY` to the absolute TOML path in the shell
running the CLI. For optional Desktop discovery, also set it on the
**Comradex process hosting the Desktop router**. A running daemon
does not inherit new environment variables from a shell. Connect a new
Desktop client after starting the configured host. To disable, unset the
variable on the host and restart it. To make cloud sessions available
on your phone, also set `remote_control = true` on the host. This grants
connected Remote Control clients access to the same cloud history and any
enabled write or delegation privileges. External MCP sessions are excluded.

## Using Desktop

Set `writable = true` to continue existing cloud conversations or select
**Codex Cloud** or **Claude Code Cloud** when starting a new chat.
For Claude creation, configure `claude_cli` and `claude_repo`.
A draft starts no worker until the first text prompt. Local threads keep
their original execution location. Hosted permissions come from the provider.
Use plain text with the default cloud settings. Comradex rejects unsupported
context, permission and environment changes. You can add a queued message.
Inspect or edit the hosted queue in the provider's own session.

The router saves Desktop-to-provider ID mappings in a private
`<config>.sessions` directory beside the TOML file. Keep it with your config.
Resuming fetches fresh history and reconnects to a running turn. If updates
disconnect, reopen the conversation before deciding whether to send again.

## Delegating hosted work

Also set `delegation = true` and configure a specific target with a reader.
A persistent parent through Desktop or enabled Remote Control with full
access, approval policy `never` and no disabled plugins can use the following `spawn_agent` arguments.

```json
{
  "harness": "codex",
  "execution": "cloud",
  "repo": "nicosuave/comradex",
  "model": "gpt-6.3-astra",
  "message": "Review the latest pushed changes and report findings.",
  "idempotency_key": "review-pushed-changes"
}
```

`repo` checks the configured Codex slug. It cannot change the destination.
Omit it for saved environments and for `harness: "claude"`. Claude uses
the pushed branch of `claude_repo`. Comradex passes model and effort flags
to the CLI, but the launch receipt does not confirm the effective model.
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

## History behavior and limits

- `thread/list` merges cloud rows into the normal paginated list. The router
  refreshes the catalog on demand after 60 seconds. A reader failure or
  10-second discovery timeout leaves other providers available. Archived,
  relation, section, project-specific and current-account-only views exclude
  top-level cloud rows. Delegated children appear under their parent and
  inherit its folder for relation listings. Search matches titles and previews.
- Desktop uses stable, provider-specific UUIDs. A cold read or resume resolves
  the ID against the reader's catalog. `thread/read` with `includeTurns`
  and `thread/resume` fetch fresh history. Read-only configurations never launch workers.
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
