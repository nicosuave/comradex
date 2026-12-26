# Cloud sessions

On macOS and Linux, `comradex cloud` starts hosted coding sessions, sends
follow-ups and reads conversations as JSON. Prompts go over stdin. No
command allocates a PTY or falls back to a local agent. Desktop can also
open snapshots of conversations created here or on another device.

## Launch a session

Build the branch with `cargo build --locked --bin comradex` and use
`target/debug/comradex` for the commands below. Each start can consume
provider quota and run tools under the selected cloud environment's permissions.

### Codex

Build the Codex helper below and set `COMRADEX_CLOUD_HISTORY` in your
shell. Choose the default managed environment, a GitHub repository the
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

Create a [Claude Code routine](https://claude.ai/code/routines) with the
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

Use the native `sessionId` from the JSON receipt for subsequent calls.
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

## Configure the readers

Use either reader or both. For reads, Comradex launches the configured executables
directly with stdin closed and reads JSON on stdout. It never opens a PTY.
Keep the config and executables in a trusted location outside project
checkouts. The reader account determines which history Desktop can see.

### Codex Cloud

From the Comradex checkout, run `bash scripts/build_cloud_history.sh` with
a recent stable Rust toolchain, curl and tar. The script verifies pinned
sources, runs the helper tests, and prints the executable path. Copy the
executable to a persistent location before cleaning the build directory.

The Codex helper uses the unpublished [upstream Rust client](https://github.com/openai/codex/tree/f8cc658d4616a071489aa0d2d67a04b57cb20412/codex-rs/cloud-client).
It expects the upstream client's `CODEX_CLOUD_ACCESS_TOKEN` and
`CODEX_CLOUD_ACCOUNT_ID` in its own process environment. Use a trusted
launcher that supplies your authorized Cloud credentials only to the helper
and forwards its arguments unchanged. Keep credentials out of the router
configuration, shell arguments and daemon environment. The helper does not
manage sign-in, refresh grants or access the relay's account pool.

Run the configured launcher with `list` to check discovery and with
`read <thread-uuid>` to fetch a conversation. Both commands print private
data. Account access to the native Cloud service is required.

### Claude Code Cloud

Configure an independently authorized [cloud-sessions](https://github.com/ramene/cloud-sessions)
reader (CLI interface reviewed at 0.2.5). Comradex calls `list --json` and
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
codex = "/Users/me/.local/bin/my-codex-cloud-reader"
claude = "/Users/me/.local/bin/cloud-sessions"
claude_cli = "/Users/me/.local/bin/claude" # only for follow-ups
```

Set `COMRADEX_CLOUD_HISTORY` to the absolute TOML path in the shell
running the CLI. For optional Desktop discovery, also set it on the
**Comradex process hosting the Desktop router**. A running daemon
does not inherit new environment variables from a shell. Connect a new
Desktop client after starting the configured host. To disable, unset the
variable on the host and restart it. Remote Control clients and external
agent connections do not load the configuration.

## Desktop behavior and limits

- `thread/list` merges cloud rows into the normal paginated list. The router
  refreshes the catalog on demand after 60 seconds. A reader failure or
  10-second discovery timeout leaves other providers available. Archived,
  relation, section, project-specific and current-account-only views exclude
  cloud rows. Search terms on the list match titles and previews.
- Desktop uses stable, provider-specific UUIDs. A cold read or resume resolves
  the ID against the reader's catalog. `thread/read` with `includeTurns`
  and `thread/resume` fetch fresh history. Resume returns history only.
  Desktop writes and execution requests fail locally. Use the CLI to send.
- The most recently opened snapshot is reused for page requests for up to
  60 seconds. The router supports turn, item and metadata pagination, item
  lookup and deferred inline image reads. No transcript is saved in the
  local harness stores. Provider file references and unsupported item types
  can appear as placeholders. Cloud conversations have no live subscription.
- The reader has 90 seconds and a 64 MiB stdout limit per history fetch.
  App-server replies have a 32 MiB limit. For large conversations resume
  with `excludeTurns: true` and fetch smaller item or turn pages.
- Codex loads every page of turns and items separately. If a new turn
  appears between reads, reopen the chat to retry. No read activates or
  interrupts a remote worker.
