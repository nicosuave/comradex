# Accounts and sessions

[Back to Comradex](../README.md)

## Accounts

Setup creates an `app` account connected to the existing ChatGPT login in `$CODEX_HOME/auth.json`, or `~/.codex/auth.json` by default. It uses that file directly, without copying tokens, so the menubar can show usage. If no supported file-based login is available (including keychain-only or API-key logins), setup keeps `app` in `inbound` mode: it forwards the requesting client's `Authorization` and `ChatGPT-Account-Id` headers.

For an existing inbound account, choose **Connect existing Codex login…** in the menubar, or run:

```sh
comradex account connect app
# For a custom Codex home:
comradex account connect app --codex-home /absolute/path/to/codex-home
```

Connecting preserves the account name, pool membership, and preferred account. The menubar reloads Comradex after confirmation; active requests are interrupted. The CLI restarts a running macOS service; restart a manually launched daemon yourself. The menubar discovers the login from the daemon's `CODEX_HOME` or `~/.codex`; use the CLI option for another home. If the login is unavailable, the action reports an error and leaves the configuration unchanged.

Add a managed account in one step:

```sh
comradex account add personal_2
```

This appends a `codex_home` account (home directory `accounts/personal_2` next to the config), adds it to the pool (`--pool` chooses another), validates the edited configuration through the full loader before persisting it, restarts the daemon if the service is installed, and runs interactive device login. Pass `--no-login` to defer authentication.

### Account browser profiles

Give each account its own browser cookies so signing into one does not sign another out:

```sh
comradex account add grace --browser
comradex account add ada --claude --browser
# Opt an existing managed account into browser profiles:
comradex account login grace --browser
# Reopen its provider website, for example to manage the subscription:
comradex account browser grace
```

Once an account has a profile, later `account login <name>` commands reuse it automatically.
Use `account login <name> --no-browser` for the ordinary login flow, including on a headless
host. The menubar's sign-in flow is unchanged. Codex still uses the official device flow:
enter the code printed in the terminal into the page Comradex opens. Claude's official CLI
opens its authorization URL in the account's browser through a temporary `BROWSER` launcher.
Browser cookies and CLI OAuth grants remain separate; Comradex does not read cookies or
automate passwords, security keys, email verification, or purchases. Providers can still
require those checks when a browser session expires.

Claude ends each sign-in about four weeks after it was made, however often the account is
used. `account list`, `status`, and the menubar ask for a new sign-in from five days before
that date, and the menubar icon shows `!` while any account is signed out or about to be,
or has a subscription that Claude refuses.
Renew early with **Sign In…** in the menubar. Other accounts keep serving, and conversations
already on that account get a retryable error until you finish.

To create a new provider account and then connect it to Comradex:

```sh
comradex account new
# Or supply the name and provider up front:
comradex account new anna --claude
comradex account new grace_2 --codex --pool default
```

The wizard asks for a name and provider, opens that account's browser, and waits while you
create the provider account and choose any subscription you need. Press Enter when ready;
Comradex adds it to the pool and starts the official CLI login using the same browser cookies.
The config is validated before opening the browser and re-read after signup to preserve edits
made while you were there. If you stop before pressing Enter, run `account new` with the same
name to resume with those cookies. If login fails after the account was added, resume with
`account login <name>`. Account creation requires a terminal and an existing Comradex config.

Comradex uses an installed Chrome/Chromium version 115 or newer. On macOS it checks system
and user Applications directories for Google Chrome; on Linux it checks `PATH`. Set
`COMRADEX_BROWSER` to an absolute Chrome/Chromium executable path for a custom installation.
It launches ordinary browser windows with a separate
[`--user-data-dir`](https://chromium.googlesource.com/chromium/src/+/main/docs/user_data_dir.md)
for each account, without changing your default browser, sharing its profile, opening a
debugging port, or disabling Chrome's sandbox.

If no supported browser is installed, Comradex downloads Google's stable
[Chrome for Testing](https://github.com/GoogleChromeLabs/chrome-for-testing) using `curl`
and `unzip`. Automatic downloads support Apple Silicon and Intel macOS, and x86-64 Linux;
Linux also needs Chrome's system libraries and a graphical session. On other architectures,
including Linux ARM64, install Chromium and set `COMRADEX_BROWSER`. Downloaded builds are
cached by version under `browsers/chrome/` next to the config; the stable release is checked
on each use of the downloaded browser, and older cached versions are retained. An unavailable
release service or failed download reports an error; it does not use your default browser.

Cookies are stored in private `browsers/profiles/<account-name-hash>/` directories next to
the config. Commands print the selected profile path. The hash keeps names distinct even on
case-insensitive filesystems. `account remove` retains browser cookies as well as credentials;
`account remove --purge` deletes both. Close the account's browser before purging it. A profile
with a Chrome singleton lock/socket, or a linked profile directory, is refused before changing
the config. Reusing a removed account's name reuses its retained cookies.

### Inspecting and removing accounts

Use these commands to inspect or remove accounts:

```sh
comradex account list
comradex account login personal_2
comradex account prefer personal_2
comradex account prefer --clear
comradex account preserve personal
comradex account preserve --clear
comradex account remove personal_2
```

`account list` shows each account's login state. `account remove` removes it from the configuration and every pool but keeps its credential directory. `--purge` can delete only the isolated home created for that account; it refuses external or linked Codex homes.

`account prefer <name>` immediately makes that account the first choice for new, unbound work in the default pool. Use `--pool <name>` for another pool and `--clear` to restore automatic selection. The daemon applies the change through an authenticated, user-only Unix socket and persists it in `comradex.toml`; it does not restart, interrupt active turns, or move sticky conversations. An unavailable, quota-limited, or over-threshold preferred account is skipped by the normal quota-aware fallback. If the daemon is not running, the preference is saved and takes effect on its next start.

`account preserve <name>` reserves that account for its owner's direct use. New, unbound work can use only its surplus: the part of each long quota window above an even pace through that window, which would otherwise expire unused. Shorter windows, such as the 5-hour window, only cap that surplus. Unused with a day left in its week, a preserved account offers six sevenths of the week to new work; at the start of the week, almost nothing. Its surplus competes like any other account's quota, and its banked resets never count toward placement. Without surplus, or while its usage or reset time is unknown, it is used last: new, unbound work uses other eligible accounts first, even when their usage is above the rotation threshold. The preserved account remains available when all others are unavailable, excluded from a retry, or reported at 100% usage. Accounts with exhausted included quota are excluded even when no other account is available. Existing conversations keep their account bindings while eligible. Use `--pool <name>` to select a pool or `--clear` to remove preservation. Changes apply live without restarting the daemon and persist as `preserved` in the pool's configuration. A pool can prefer one account and preserve another; it cannot prefer and preserve the same account.

To pin a model or the model listing API to an account, edit the pool in `comradex.toml` and restart the daemon:

```toml
[pools.default]
members = ["personal", "work"]
models_account = "work"
model_accounts = { "gpt-5.5" = "personal", "gpt-5.6-sol" = "work" }
```

`model_accounts` matches the exact requested model ID. `models_account` selects the account for `GET /models` and `HEAD /models`, including query parameters, independently of model-specific pins. Both settings are optional; pinned accounts must exist and belong to the pool. Model-specific pins are strict: an unavailable pinned account returns an error instead of falling back to another account. Model listings fall back to the pool when their pinned account is quota-blocked or rate-limited; authentication failures remain errors. A conflicting account-owned continuation or file also returns an error. Unpinned requests keep the normal routing behavior. Removing an account clears its pins.

When an unpinned HTTP request or fresh WebSocket connection finds every pool account temporarily blocked, Comradex returns `429` with `Retry-After` for the earliest known recovery within ten minutes. Unknown or longer recovery times remain visible errors without a retry delay. Account-owned continuations keep their required account.

For Daybreak, newer Codex clients send a base model with `access_programs.cyber` set to `"daybreak_blue"` or `"daybreak_red"`. These requests prefer the `gpt-daybreak-blue-latest` or `gpt-daybreak-red-latest` pin respectively, falling back to the base model's pin when the Daybreak pin is unset. Existing Daybreak pins therefore cover both request formats; standard requests keep their model-specific or normal pool routing. The request body is forwarded unchanged.

Model-specific pins require `responses_websocket_mode = "direct"` (the default) or `"http_bridge"`. Configuration with model-specific pins and `"raw"` mode is rejected because raw WebSocket traffic cannot be inspected for model IDs. A model listing pin alone is compatible with every WebSocket mode.

The equivalent manual configuration is:

```toml
[accounts.personal_2]
kind = "codex_home"
path = "/absolute/path/to/comradex/accounts/personal-2"

[pools.default]
members = ["app", "personal_2"]
```

Then authenticate through the official client:

```sh
comradex account login personal_2
```

This executes `codex -c 'cli_auth_credentials_store="file"' login --device-auth` with `CODEX_HOME` set to the isolated directory. Both CLI and menubar logins require a readable ChatGPT `auth.json` before reporting success. Absolute account paths are used unchanged; relative paths are resolved against the canonical directory containing `comradex.toml`, just like a relative `proxy.state_dir`.

Keep managed account homes separate from a desktop Codex home that uses `auto` or `keyring` credential storage. Codex removes `auth.json` in that home when it saves credentials to Keychain, including after a later login or refresh. To use the same ChatGPT account in both applications, sign it into an isolated Comradex account home; the two logins then have independent storage and refresh tokens while sharing the account's quota.

For each request, the daemon reads the account's `auth.json`, derives a missing account ID from the ID-token claims, and uses Codex's current OAuth refresh contract when the access token is near expiry or receives a 401. A bounded background sweep checks managed accounts once per minute and refreshes only tokens within five minutes of expiry, so rarely selected accounts do not depend on request-time refresh. Refreshes are single-flight per normalized, non-overlapping account home and atomically rotate `auth.json`; permanent refresh rejection marks only that account as requiring device login. This includes an existing Codex login explicitly connected as a `codex_home` account. Credentials forwarded by an `inbound` account remain unmanaged.

On macOS, `comradex account login` temporarily unloads an installed, running Comradex LaunchAgent while the official Codex client writes the selected account home, then restores the service and waits for its listeners. This prevents login and daemon refresh from racing over rotating credentials.

### Inspecting and moving sessions

```sh
comradex session show SESSION_ID
comradex session move SESSION_ID --account work
comradex session reset SESSION_ID
comradex session show SESSION_ID --pool claude --json
```

These commands work with both Claude and Codex sessions and require the running daemon. Each accepts `--pool` and `--json`. The pool is inferred from observed sessions and existing affinity bindings; unknown or ambiguous IDs require an explicit `--pool`. Supplying a pool also allows assigning an unseen session before its first request. `show` reports the provider, pool, account routed since the last edit, strict assigned account (if any), whether an override is active, and the last routing activity or edit time.

`move` durably assigns subsequent requests to exactly `--account`. An unavailable target or conflicting account-owned state produces an error instead of silently falling back. `reset` durably returns the session to automatic selection and ignores its old soft cache, session, and thread placement. Automatic selection can choose the same account again. A reset remains an active override so stale soft placement cannot restore the old assignment. Neither command interrupts an active answer or requires a daemon restart.

Account-owned provider state and configured model pins remain enforced and are never rewritten by these commands. Claude signed thinking and compaction history can move, with the existing cross-account thinking and cache caveats; files, containers, server-side thread continuations, and other nonportable state still block a conflicting move. Codex hard continuity can require the client to send a fresh request before a new account can be used. Encrypted Codex history without an explicit response, turn-state, or file owner follows the manual assignment on its initial dispatch; prior soft placement does not establish ciphertext ownership. Upstream may reject incompatible history, and Comradex does not automatically retry that nonportable request on another account. Direct and HTTP bridge WebSockets apply changes per `response.create`. Raw WebSockets cannot inspect continuations, so migrating an existing raw session requires switching to `direct` or `http_bridge`; active raw sockets retain their account until disconnected. Native control chains that require their original socket remain bound to that socket.
