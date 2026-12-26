# Open cloud conversations in Codex Desktop

The optional Desktop router can show existing Codex Cloud and Claude Code
cloud conversations, including chats created on another device. Each reader
uses one account. Cloud rows appear under a display folder you choose and
carry a provider label. Opening a row fetches a read-only snapshot. Continue
the conversation in its original app and reopen it to see new messages.

## Configure the readers

Use either reader or both. Comradex launches the configured executables
directly with stdin closed and reads JSON on stdout. It never opens a PTY.
Keep the config and executables in a trusted location outside project
checkouts. The reader account determines which history Desktop can see.

### Codex Cloud

From the Comradex checkout, run `bash scripts/build_cloud_history.sh` with
a recent stable Rust toolchain, curl and tar. The script verifies pinned
sources, runs the reader tests, and prints the executable path. Copy the
executable to a persistent location before cleaning the build directory.

The reader uses the unpublished [upstream Rust client](https://github.com/openai/codex/tree/f8cc658d4616a071489aa0d2d67a04b57cb20412/codex-rs/cloud-client).
It expects the upstream client's `CODEX_CLOUD_ACCESS_TOKEN` and
`CODEX_CLOUD_ACCOUNT_ID` in its own process environment. Use a trusted
launcher that supplies your authorized Cloud credentials only to the reader
and forwards its arguments unchanged. Keep credentials out of the router
configuration, shell arguments and daemon environment. The reader does not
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
messages without reporting it. Routine runs outside the reader's session
list are unavailable.

## Enable in the router

Create a TOML file with absolute paths and omit the key for any unused
reader. The display directory must already exist. It groups all conversations
from the configured readers and does not have to contain a checkout.

```toml
cwd = "/Users/me/Cloud history"
codex = "/Users/me/.local/bin/my-codex-cloud-reader"
claude = "/Users/me/.local/bin/cloud-sessions"
```

Set `COMRADEX_CLOUD_HISTORY` to the absolute TOML path in the environment
of the **Comradex process hosting the Desktop router**. A running daemon
does not inherit new environment variables from a shell. Connect a new
Desktop client after starting the configured host. To disable, unset the
variable on the host and restart it. Remote Control clients and external
agent connections do not load the configuration.

## Behavior and limits

- `thread/list` merges cloud rows into the normal paginated list. The router
  refreshes the catalog on demand after 60 seconds. A reader failure or
  10-second discovery timeout leaves other providers available. Archived,
  relation, section, project-specific and current-account-only views exclude
  cloud rows. Search terms on the list match titles and previews.
- Desktop uses stable, provider-specific UUIDs. A cold read or resume resolves
  the ID against the reader's catalog. `thread/read` with `includeTurns`
  and `thread/resume` fetch fresh history. Resume returns history only.
  Writes and execution requests fail locally.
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
