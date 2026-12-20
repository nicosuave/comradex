# Combined model picker in Codex Desktop

Comradex hosts the model picker, the Codex app-server router, and the account
relay in one login-session service. Claude Code and ACP agents keep their native
authentication and conversation state.

## Install

You need macOS, Codex Desktop, and an authenticated Claude Code CLI supporting
`--system-prompt-snapshot`. Sign in with `claude auth login` if needed. Run:

```sh
brew install nicosuave/tap/comradex
comradex enable-model-picker
```

The command reuses the installed service's config or creates a default config
on a fresh setup. Pass `--config` to choose a file explicitly.

The command adopts an existing Claudex installation's standard state and
launcher paths. Quit and reopen Codex Desktop after connecting the picker.
Dedicated ACP installations also join the picker. Comradex opens their existing
chat stores and sockets, then retires their separate jobs. Their chat IDs,
native sessions, and already configured SSH connections carry over.
For an optional dedicated local SSH connection, enable Remote Login and use
`comradex enable-model-picker --ssh`.

Source builds must reside at a durable path before you install the picker.

The installer resolves `claude` and genuine `codex` from PATH, with a fallback to
`/Applications/Codex.app/Contents/Resources/codex` for Codex. Use `--claude-executable
/absolute/path/to/claude` when needed. `CLAUDE_CODEX_PLUGIN_EXECUTABLE` selects a
particular genuine Codex binary; `CLAUDE_CODEX_PLUGIN_HOME` selects its existing
home, normally `~/.codex`. These paths are recorded in the Comradex configuration.
The facade does not copy credentials or replace either CLI.

### Optional dedicated SSH connection

After enabling with `--ssh`, open **Codex Settings > Connections** and add or
select **claude-codex-local**. Refresh
the picker if it was already open. Choose identity-file authentication and select
`~/Library/Application Support/claude-codex/id_ed25519` (the installer prints the
expanded path). Port is **22**; the display name can be **Claude**. Select this
connection for your project/chat and choose a Claude model, such as `opus`.
Do not substitute plain `localhost`, which can select your ordinary SSH identity.

### One local window without SSH

Use the ordinary local Codex Desktop connection. The installer sets
`CODEX_CLI_PATH` to the managed launcher at
`~/Library/Application Support/claude-codex/router/codex`. A launcher job
restores this variable at each login. Quit and reopen an already-running
desktop app once so it picks up the setting. `comradex disable-model-picker`
removes the managed environment and SSH connection.

The stand-in runs the Codex CLI bundled with the desktop app,
unchanged, for every command except the desktop's own app-server launch. That
launch connects to the router in the Comradex service:

- sends everything to genuine Codex, with your normal `~/.codex` home and login,
  except Claude models and Claude chats, which go to the Claude service;
- appends Claude models to Codex's model list (Codex keeps the default);
- merges chat lists from both, ordered by the requested sort key;
- moves a new, still-empty chat to Claude when its first message uses a Claude
  model (the desktop starts chats before you pick a model).

On macOS, the launcher hands the desktop connection to the running Comradex
daemon over a private socket and replaces itself with genuine Codex. Codex remains the desktop's direct child,
so native browser and app-tool services can validate its signed process ancestry.
The desktop, Codex executable, and browser authorization checks remain unchanged.

A chat stays on the backend it started with. Choosing a GPT model in a Claude
chat, or a Claude model in a Codex chat that already has messages, is refused
with a message asking you to start a new chat. If a backend disconnects, the router reports a temporary error and retains
the chat's owner. Restarting the Comradex daemon disconnects the router and
its facades. Set `CLAUDE_CODEX_ROUTER_CODEX` to use a different
genuine Codex executable. See [the desktop router contract](docs/router-desktop-flow.md)
for creation, metadata, model-selection and reconnection behavior.

Prompt-bar predictions run through the local router and native Claude prediction
forks. See [prompt predictions](docs/prompt-predictions.md) for the compatibility
contract and verification. No desktop app patch is needed.

### ACP models in the local picker

With the combined picker installed, sign in to the agent in its
own CLI and run:

```sh
comradex set-agent agy --agent-arg=acp \
  --name Antigravity --model gemini-4-neon \
  --include-model 'gemini-*'
```

Run `comradex service restart` to load the new ACP agent in the same daemon.
The ACP provider has its own saved threads.

Reopen Codex Desktop, start a new local chat, and select a Gemini model.
Choose **Full access** for the ACP chat. ACP agents execute their own tools
outside Codex's workspace sandbox. Codex stays the default in
the combined picker, and existing chats keep their backend. The picker exposes
the models selected through `--model` and repeated `--include-model` arguments
when the agent advertises them in its ACP catalog. Both flags accept exact ACP
model identifiers or glob patterns with a concrete non-Claude/non-Codex prefix
(such as `gemini-*`, where `*` matches any sequence and `?` matches a single
character) so newly added models appear automatically without duplicating
Claude or Codex models. Use `--model default` to expose every model advertised
by the agent under `acp:<provider>/<model>` identifiers.

To change the selection, rerun `comradex set-agent` with the desired models. To
disable local ACP, remove the installer's `local-acp.json` from
`~/Library/Application Support/claude-codex`, restart the idle service, and reopen
Codex Desktop. The ACP chat store remains under `state/local-acp`.

### Self-hosted models in the local picker

With the combined picker installed and MLX-Serve running:

```sh
comradex set-provider --mlx
# A different MLX-Serve endpoint:
comradex set-provider --mlx --url http://127.0.0.1:11234/v1
# A generic Responses-compatible server (context is a fallback when not advertised):
comradex set-provider --url http://server:8080/v1 --name vLLM \
  --model local/qwen --context-window 32768
```

Reopen the desktop app, start a new local chat, and select a model marked
**(MLX-Serve)** or your provider's name. GPT, Claude and configured ACP models
remain in the same picker. Self-hosted inference uses genuine Codex's tools,
permissions and conversation storage; Codex connects directly to the server's
Responses API. These commands configure one self-hosted endpoint and do not
change Codex's global provider or `openai_base_url`, replace the ACP provider,
or restart the Claude service.

By default self-hosted chats expose ordinary Codex function tools and configured
MCP servers. Cloud app connectors and hosted web search are disabled for those
chats: ordinary Responses servers, including current MLX-Serve, need not
implement Codex's specialized deferred-tool/code-mode wire types. Eagerly
sending the full connector catalog makes local prefill impractical. Other models
retain their connector configuration. For a server that implements those custom
tools and client-side tool search, `--codex-tools` opts into native code mode and
retains the user's app settings. `--reasoning` enables reasoning-effort controls
when the server supports that parameter (the MLX-Serve preset enables it).

Discovery uses the standard `/models` list, advertised capabilities when
available, each model's working context window, and text/image modalities.
Servers without context metadata require `--context-window`; missing modality
metadata defaults to text. `--model` restricts discovery to that model, and
`--env-key VARIABLE_NAME` uses an explicitly configured API-key environment
variable without storing its value. The router refreshes metadata when listing
models. If the server is unavailable, the saved model list remains available and
the other providers continue working; local requests never fall back to GPT.

The configuration and generated catalog live in `local-provider.json` and
`local-provider-models.json` under `~/Library/Application Support/claude-codex`.
Routing identities for empty desktop chats moved to a self-hosted model live in
`local-provider-threads.json`;
retain this file to reopen those chats. Native Codex owns their actual history.
An empty chat can change providers before its first message. Once it has
messages, start a new chat to switch between self-hosted and another provider.

### Connect from another computer

On the remote Mac, run `comradex enable-model-picker --ssh`, then reconnect that Mac's
existing SSH connection in the client desktop. This enables the combined
Codex/Claude model picker over ordinary desktop SSH, using your existing SSH
authentication and normal Codex home. Local desktop routing alone does not
configure incoming SSH connections.

The installer adds a managed block to the remote user's zsh environment or bash
login profile. It selects the router only when the desktop launches its SSH
login-shell payload, preserves an existing `CODEX_INSTALL_DIR` override, and
skips the ordinary Codex daemon bootstrap. `codex app-server proxy` then opens
a stdio router connection to genuine Codex and the running Claude service.
Ordinary SSH shells and CLI commands keep their existing behavior.
`comradex disable-model-picker` removes the managed shell block.
Remote installation currently supports zsh and bash login shells.

Use **Workspace write** and **Approve for me** for native Claude auto review.
Bash uses Claude's OS sandbox; native file tools use scoped permissions. Explicit
sandbox escapes use the selected automatic or manual reviewer. MCP integrations
and hooks remain trusted services outside that sandbox. Full access and manual approval modes are also
available. General read-only agent profiles are unsupported; desktop background
helpers can use single-turn ephemeral read-only sessions with all execution
tools and customizations disabled. See [compatibility](COMPATIBILITY.md).

### Development sandbox settings

To allow routine network access and writes to build caches, create
`~/Library/Application Support/claude-codex/state/workspace-defaults.json`:

```json
{
  "network_access": true,
  "writable_roots": ["/absolute/path/to/cache"]
}
```

For a custom `--state-dir`, place the file there instead. Roots must be existing
absolute directories; `~` is not expanded. The service reads this file at startup
and reports its grants through `config/read`. Restart the idle service and refresh
the desktop connection after editing it. New chats and explicit selections of the
Workspace preset use these defaults. Existing chats retain their saved policy
until you reselect the preset; explicit `sandboxPolicy` requests always win,
including `networkAccess: false`. Without this file, the restrictive defaults stay
unchanged. Do not put this host configuration in a repository's Claude settings.

In your user Claude settings (`~/.claude/settings.json`), these native options can
remove common development friction:

```json
{
  "sandbox": {
    "allowUnsandboxedCommands": true,
    "enableWeakerNetworkIsolation": true,
    "network": { "allowLocalBinding": true }
  }
}
```

Unsandboxed retries use native automatic review under **Approve for me** and
desktop approval under **Ask for approval**; an existing `false` prohibits them.
Explicit native ask/deny rules remain authoritative. On macOS,
`enableWeakerNetworkIsolation` permits access to the system TLS
trust service for Go tools such as `gh`; it does not disable certificate checking.
This opens access to that service beyond the network proxy boundary. Local binding
is honored only when the selected workspace policy grants network access. Unix
sockets and command exclusions remain restricted. Existing native deny rules are
preserved. Each new turn reloads native settings; changing them does not require
a service restart.

Native skills and nested instructions load normally in workspace sessions. Direct
file tools can edit authorized workspace files automatically, but outside and
protected destinations are blocked. For those changes, Claude must request an
explicit Bash escape, which goes to the selected reviewer, or is denied outright
in **Never ask** mode. Claude's auto-memory for the current project stays
writable and is reviewed the same way. Callback handling failures stop the native
process instead of allowing the write. Workspace sessions require Claude Code
2.1.294 or newer. See [native loading and permissions](docs/native-skill-settings-boundary.md).

On macOS, the facade repairs Claude's Git-over-SSH proxy authentication through a
native session environment hook. Git SSH traffic stays inside the sandbox and
uses its authenticated proxy; network-disabled policies still block it. SSH keys
and host-key checks remain native. Plain `ssh` can still need a reviewed
unsandboxed retry. Codex can permit native TCP directly when
network access is enabled without a managed proxy. The two runtimes do not have
identical network enforcement or classifier decisions.

If native auto review denies an action, explicit subsequent authorization in chat
(such as "I allow that" in response to the denial) tells Claude to retry that same
action once through native review. It does not automatically allow execution or
change reviewer mode. If the reviewer still denies it, **Ask for approval** in
that chat provides the native manual review path. A terminal classifier denial
does not itself create an approval callback. Do not add a global allow rule to
recover one action; explicit deny rules and managed restrictions still apply.

### Other agents

Sign in through an ACP agent's own CLI, then use
[`comradex set-agent`](#acp-models-in-the-local-picker) to include it in the same
model picker. Automatic permission review uses the installed Claude Code CLI.

## Manage the service

```sh
comradex status
comradex service status
comradex service logs
comradex service restart
```

The service label is `com.nicosuave.comradex`. The relay, router, and facades use
the same service logs. Restarting the service disconnects active clients.

`comradex disable-model-picker` disconnects the model picker and keeps its
conversations and SSH identity files. The relay continues to use the same
service and configuration file.

## Installation boundary

Picker state stays under `~/Library/Application Support/claude-codex`.
The Comradex daemon uses its normal configuration and LaunchAgent. Managed SSH entries remain in
`~/.ssh/config` and `~/.ssh/authorized_keys`. The alias is prepended as a literal
Host block so desktop discovery can find it. It restricts identity selection to
the dedicated key and pins the localhost SSH host key. The authorized key accepts
only loopback connections, disables forwarding and PTYs, and uses a forced
launcher. It can still execute commands as your user; it is not a separate OS
security principal.

| Environment variable | Dedicated value |
| --- | --- |
| `CODEX_INSTALL_DIR` | Instance `bin` directory |
| `CODEX_HOME` | Instance `codex-home` directory |
| `CLAUDE_CODEX_HOME` | Instance `state` directory |
| `CLAUDE_CODEX_SOCKET_DIR` | Instance `sockets` directory |
| `CLAUDE_CODE_EXECUTABLE` | Resolved Claude CLI path |
| `CLAUDE_CODEX_PLUGIN_EXECUTABLE` | Resolved genuine Codex CLI path |
| `CLAUDE_CODEX_PLUGIN_HOME` | Existing Codex home |

Genuine Codex supplies plugin services from its existing registry and auth;
facade conversations use separate storage. The ordinary Codex connection and
shell profiles remain unchanged. `CODEX_SSH_SKIP_APP_SERVER_BOOT=true` makes SSH
use the already-running login-session service via `app-server proxy`. These
variables configure the service only; Claude sessions do not inherit them.

Picker setup records the login shell's PATH for native agent tools. Rerun
`comradex enable-model-picker` to refresh it. The daemon keeps the existing
authentication session choice when it adopts a previous installation.

## Verification and limitations

The protocol is pinned to Codex CLI 0.177.3. It is a supported subset, not complete
feature parity. See [COMPATIBILITY.md](COMPATIBILITY.md) and the
[desktop integration audit](docs/desktop-integration-audit.md). Native desktop
pixels/menu interaction have not been automatically verified. Transport/RPC
checks and opt-in live model probes cover separate parts of the integration.

These optional probes make real Claude model requests and archive their test chats:

```sh
mbx build --locked -p claude-codex-server --example desktop_smoke --example reconnect_smoke
./target/debug/examples/desktop_smoke claude-codex-local opus
./target/debug/examples/reconnect_smoke claude-codex-local opus
```

The first checks model/folder discovery, desktop-tool exchange, saved-path resume,
timeline, host commands and queued native recall. The second reconnects during a
pending desktop tool, checks stable request identity and returns a fresh token.
For startup problems, inspect `doctor` and the instance log. Refresh the desktop
connection after an upgrade to clear cached host capability information.
