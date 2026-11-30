# Connect Codex and Claude Code

[Back to Comradex](../README.md)

## Connecting Codex

```sh
comradex install
```

This edits `$CODEX_HOME/config.toml` (falling back to `~/.codex/config.toml`; override with `--codex-config`) and changes only the root `openai_base_url`. It preserves a symlinked `config.toml`, including dotfiles-managed configurations, and never sets `model_provider` or reads or writes `sessions/` or `rollouts/`.

The line it writes looks like this:

```toml
openai_base_url = "http://127.0.0.1:10100/<installation_secret>/v1"
```

The address belongs to the selected listener; `--listener` chooses the listener and therefore the account pool that serves the traffic. `<installation_secret>` is the random per-installation token written to `comradex.toml` by `init`.

Use the `/v1` URL for older Codex clients, and this URL for Codex 0.153+ with
`[features.context_management] experimental_mode = true`:

```toml
openai_base_url = "http://127.0.0.1:10100/<installation_secret>/backend-api/codex"
```

The client only offers its `new_context` tool when its configured base URL has the
Codex-backend shape, so a `/v1` URL silently suppresses context management before any
request reaches Comradex. `comradex install` chooses for you: it rewrites the value in
place, writing the backend shape when your Codex `config.toml` already enables
`experimental_mode` and `/v1` otherwise, and it prints both URLs on every run. There is
no install flag for this. Switch shapes later by toggling the feature and reinstalling,
or by editing `openai_base_url` by hand. Both shapes stay served behind the same secret,
so old and new clients can share one daemon during the cutover.

Codex treats the value as an ordinary base URL, so every request arrives with the secret as a path prefix. Comradex rejects requests without `/<installation_secret>/v1` or `/<installation_secret>/backend-api/codex`, strips the accepted prefix from accepted requests (a redundantly doubled `backend-api/codex` segment collapses to one), selects an account from the listener's pool, substitutes that account's credentials, and forwards the path, query, and logical request body to `proxy.upstream`. HTTP zstd bodies are decoded before routing inspection and forwarded without compression; unencoded bodies retain their bytes. Routing affinity is keyed to the conversation (thread, response, and file identifiers), not to the URL shape, so a conversation keeps its account across the cutover; conflicting continuity keys still fail closed instead of crossing accounts. To keep bearer tokens and ChatGPT account metadata pinned to their intended destination, loaded configurations require this upstream to be exactly `https://chatgpt.com/backend-api/codex`; custom hosts, cleartext HTTP, and URL variants are rejected. The listener binds to loopback, but the secret also prevents other local software from discovering an open relay to your accounts.

Reinstalling updates the Comradex URL without losing the original pre-Comradex value. That value is kept in `state/install.json`; `comradex uninstall` restores it, but refuses if somebody changed the Codex configuration after installation.

### Restarting Codex

Changing the file on disk does not update long-lived `codex app-server` processes that already loaded the old `openai_base_url`. `install` and `uninstall` warn when such processes are running. Pass `--restart-codex` to either command, or restart them separately:

```sh
comradex restart-codex
```

This sends SIGTERM only to matching processes owned by the current user: a Codex binary running the `app-server` subcommand or a `codex-code-mode-host` entrypoint. It never uses a broad `*codex*` match or SIGKILL. Active turns may be interrupted; the desktop app respawns its app-server automatically.

## Claude Code

### Pool Claude subscriptions

Install [Comradex](installation.md#prebuilt-binaries) and Claude Code. Run
`comradex init` if you need to create `comradex.toml`. Then add each subscription
through Claude Code's sign-in flow. On macOS, start the Comradex service and
point Claude Code at the `claude` listener.

```sh
comradex account add grace --claude
comradex account add ada --claude
comradex service install
comradex install --listener claude
```

On Linux, [run the relay in the foreground](installation.md#run-in-the-foreground)
in place of `comradex service install`. This setup also applies to Claude Code
sessions launched from the Codex Desktop model picker. For Claude Desktop's
third-party inference settings, see the [Claude Desktop gateway](claude-desktop.md).

`--claude` uses the `claude` pool unless `--pool` names another. The first add creates the pool and its listener at `127.0.0.1:10101`; change the address in `comradex.toml` if needed. A running macOS service reloads after accounts are added; restart a manually launched daemon yourself. Restart Claude Code after installation.

Installation sets only `env.ANTHROPIC_BASE_URL` in Claude Code's `settings.json`, using the listener's secret URL. Use `--claude-settings <path>` for another settings file. Keep Claude Code's ordinary subscription login; do not configure a placeholder API key or auth token. `comradex uninstall` restores both Claude and Codex gateway settings without touching unrelated settings, and refuses to overwrite a gateway URL changed after installation.

Each managed Claude account signs in through an isolated native login profile. Comradex imports the OAuth grant and the account's real account and device identity into a private credential file, then owns every later refresh, including background renewal before expiry. Do not run Claude Code in the `accounts/<name>/native-login` directories; that would create a second refresh owner. Reauthenticate with **Sign In…** in the menubar or `comradex account login <name>`. Set `CLAUDE_EXECUTABLE` to an absolute path if Claude Code is installed somewhere unusual. `account connect` applies only to existing Codex logins.

On several computers, sign each account in separately on each machine. Do not copy `claude-auth.json` between running daemons: independent refreshes of the same rotating grant invalidate each other.

New sessions follow the same prefer/preserve roles as Codex pools. Without a preferred account, they go first to quota that would otherwise expire unused; see [Claude Code requests](routing.md#claude-code-requests).

```sh
comradex account prefer grace --pool claude
comradex account preserve ada --pool claude
```

To warm Claude's 5-hour and 7-day windows after they reset, opt in separately from Codex's weekly warming:

```toml
[proxy]
auto_activate_claude_usage = true
```

The usage worker checks every five minutes; the menubar's Refresh requests an earlier check. An elapsed or newly full window is warmed by running the installed Claude Code once with a tiny Haiku prompt, no tools, and a temporary profile holding that account's access token but not its refresh grant. Warming stays on the selected account and skips active limits, concurrent traffic on the account, and windows already started by normal use. Attempts survive daemon restarts, and uncertain attempts wait an hour before retrying. Warming consumes a small amount of subscription quota.

See [Claude Code requests](routing.md#claude-code-requests) for what the relay pools, what it forwards unchanged, and its limits.
