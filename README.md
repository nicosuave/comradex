# Comradex

Comradex is an alternate Codex app-server implementation and a local
account-pooling relay in one Rust binary. It routes Codex Desktop sessions to
native Codex, Claude Code, or an ACP harness such as Antigravity (`agy`).
The relay pools ChatGPT subscriptions for Codex and Claude subscriptions for
Claude Code. Claude Desktop runs its own harness and can call eligible OpenAI
models through Comradex using an authorized ChatGPT plan.

## Pool accounts for Codex and Claude Code

Codex and Claude Code connect to separate loopback listeners. Each listener
routes eligible inference requests through its configured account pool.

```mermaid
flowchart LR
    subgraph relay["Comradex"]
        codexPool["Codex listener"]
        claudePool["Claude Code listener"]
    end
    codex["Codex"] --> codexPool --> chatgpt["ChatGPT account pool"]
    claude["Claude Code"] --> claudePool --> anthropic["Claude account pool"]
```

Comradex uses remaining quota and reset times to select accounts for new
sessions. It keeps a session on the same account when possible and can retry
eligible requests on another account after a quota rejection. See the
[routing rules](docs/routing.md) and [account preferences](docs/accounts.md#inspecting-and-removing-accounts).

### Quick start for account pooling

On macOS, install Comradex and initialize its config.

```sh
brew install nicosuave/tap/comradex
comradex init
```

**Codex.** `init` connects the existing file-based Codex login when available.
`account add` signs in another ChatGPT account through Codex device auth.

```sh
comradex account add work
comradex service install
comradex install
```

`service install` starts the relay and registers it with launchd.
`comradex install` sets `openai_base_url` in the Codex config. Restart Codex
to load it. Repeat `account add` with a different name for each account.

**Claude Code pooling.** Install Claude Code before running these commands.
`account add --claude` signs in each Claude subscription through Claude Code.

```sh
comradex account add personal --claude
comradex account add work-claude --claude
comradex service install
comradex install --listener claude
```

`install --listener claude` sets `ANTHROPIC_BASE_URL` in Claude Code's settings.
Restart Claude Code and keep its usual subscription sign-in. One Comradex
service can run both listeners. See [Claude subscription pooling](docs/clients.md#pool-claude-subscriptions)
for configuration and account management.

Run `comradex status` to check the service and your accounts. Run
`comradex uninstall` to restore the previous client settings.

On Linux, get a binary from [GitHub Releases](https://github.com/nicosuave/comradex/releases)
and [run the relay in a terminal](docs/installation.md#run-in-the-foreground).
On macOS, you can use the same foreground setup in place of the login service.

## Desktop Apps, Harnesses, and Inference Providers

```mermaid
flowchart LR
    codex["Codex Desktop"] --> server["Comradex app-server"]
    server --> native["Native Codex app-server"]
    native -->|Local Responses API| mlx["Local MLX-Serve"]
    server --> harness["Claude Code harness"] --> anthropic["Claude subscription"]
    server -->|ACP| agy["Antigravity (agy)"]
    claude["Claude Desktop harness"] --> gateway["Comradex Messages gateway"]
    gateway -->|Responses API| openai["OpenAI via ChatGPT plan"]
    gateway -->|Messages API| mlx
```

### Claude Code in Codex Desktop

Codex Desktop speaks the Codex app-server protocol to Comradex. Comradex routes
GPT chats to the native Codex app-server and Claude chats to the installed
Claude Code harness. Each harness owns its chat history and tool execution.
Claude Code authenticates with its subscription login. Configure
[Claude account pooling](docs/clients.md#pool-claude-subscriptions) to route
its inference through the pool.

On macOS, install Claude Code and sign in with `claude auth login`. Run
`comradex enable-model-picker`, then quit and reopen Codex Desktop. To build
Comradex from this checkout, run `cargo build --locked --bin comradex` and use
`./target/debug/comradex`.

The [Codex Desktop routing guide](claudex/README.md) covers migration and SSH.
Other clients can run [`comradex app-server --stdio`](claudex/README.md#standalone-app-server)
to use Claude Code or an ACP harness over the same protocol.

### Antigravity in Codex Desktop

Comradex routes Antigravity sessions to `agy acp`. With the model picker
enabled, sign in through `agy` and configure a model advertised by the agent.

```sh
comradex set-agent agy --agent-arg=acp --name Antigravity --model gemini-4-argon
comradex service restart
```

Reopen Codex Desktop, select the configured Antigravity model in a new chat,
and choose **Full access** so the harness can run its tools. See
[ACP model picker setup](claudex/DESKTOP.md#acp-models-in-the-local-picker) for
exposing multiple models and [other ACP harnesses](claudex/README.md#other-agents-over-acp)
such as OpenCode and Gemini CLI.

### MLX-Serve in Codex Desktop

With the model picker enabled and MLX-Serve running, run
`comradex set-provider --mlx`. Reopen Codex Desktop and select an MLX-Serve
model. The native Codex harness calls MLX-Serve directly at
`POST /v1/responses`. See [local provider setup](claudex/DESKTOP.md#self-hosted-models-in-the-local-picker)
for custom endpoints and other Responses-compatible providers.

### OpenAI and MLX-Serve in Claude Desktop

Claude Desktop owns the chat history and tool loop. It sends Anthropic Messages
requests to Comradex. Comradex calls the OpenAI Responses API using a separately
authorized ChatGPT plan or forwards the Messages request to MLX-Serve's native
`/v1/messages` endpoint.
See [Claude Desktop gateway setup](docs/claude-desktop.md).

## Quota reporting

The macOS menu app and widget show remaining quota per Codex and Claude account.
The menu also shows reset times. Install the app on macOS 14 or later with
the relay running.

```sh
brew install --cask nicosuave/tap/comradex-menu
open -a ComradexMenu
```

<p>
  <img src="docs/screenshots/menu-bar.png" alt="Comradex menu showing Codex and Claude account usage and reset times" height="320">
  <img src="docs/screenshots/account-usage-widget.png" alt="Comradex desktop widget showing remaining quota for Codex and Claude accounts" height="320">
</p>

Add the widget [on your Mac](macos/ComradexMenu/README.md#desktop-widget) or
[on your iPhone over Tailscale](macos/ComradexMenu/README.md#iphone-widget).
Apps that support the CLIProxyAPI usage endpoint can also
[read quota directly](docs/usage.md#usage-endpoint).

## Reference

| Guide | Covers |
| --- | --- |
| [Installation and service](docs/installation.md) | Prebuilt binaries, source builds, configuration, foreground setup, and macOS service commands |
| [Accounts and sessions](docs/accounts.md) | Sign-in, browser profiles, account preferences, model pins, and moving sessions |
| [Connect Codex and Claude Code](docs/clients.md) | Client configuration, selecting a listener, restarting, and uninstalling |
| [Account routing](docs/routing.md) | Session affinity, quota limits, retries, and experimental Codex history |
| [Codex transports](docs/transports.md) | WebSocket modes, Desktop backend compatibility, and Live Voice |
| [Usage and reset credits](docs/usage.md) | Status, manual and automatic reset credits, and the usage endpoint |
| [Codex Desktop routing](claudex/README.md) | Model picker, local and remote agents, and migration |
| [Claude Desktop gateway](docs/claude-desktop.md) | Available backends and third-party inference setup |
| [Build verification and releases](docs/releasing.md) | Docker verification, macOS signing, and Homebrew publishing |
