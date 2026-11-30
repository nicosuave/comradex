# Comradex

Comradex runs on your computer and helps you use the coding agents and
subscriptions you already have. It lets Codex share work across your ChatGPT
subscriptions and Claude Code share work across your Claude subscriptions.
It can also give Codex Desktop and Claude Desktop more agents and models to
choose from, including models running on your own machine.

## Pool accounts for Codex and Claude Code

Keep using Codex or Claude Code as usual. Once you connect the client to
Comradex, it sends requests through the accounts you've signed in. Codex uses
your ChatGPT accounts, and Claude Code uses your Claude accounts.

```mermaid
flowchart LR
    subgraph relay["Comradex"]
        codexPool["ChatGPT account pool"]
        claudePool["Claude account pool"]
    end
    codex["Codex"] --> codexPool --> chatgpt["Your ChatGPT accounts"]
    claude["Claude Code"] --> claudePool --> anthropic["Your Claude accounts"]
```

For example, add a second ChatGPT subscription and Comradex can start new Codex
chats on whichever account has quota available. It tries to keep a chat on the
same account. If an account hits a limit, Comradex can use another when the
request can safely move. You can also [prefer one account or save one for later](docs/accounts.md#inspecting-and-removing-accounts).

### Quick start for account pooling

On macOS, install Comradex and create its configuration:

```sh
brew install nicosuave/tap/comradex
comradex init
```

**For Codex**, `init` picks up your existing ChatGPT sign-in when it is available
to the CLI. Give the next account a name, such as `work`, and follow the
sign-in prompt. Then start Comradex at login and connect Codex to it.

```sh
comradex account add work
comradex service install
comradex install
```

Quit and reopen Codex to load the new settings. Repeat `comradex account add`
with a different name for each extra account.

**For Claude Code**, add each Claude subscription through Claude Code's sign-in
flow. Install Claude Code first if you don't already have it. Run these
commands after `comradex init`.

```sh
comradex account add personal --claude
comradex account add work-claude --claude
comradex service install
comradex install --listener claude
```

Restart Claude Code and keep your usual Claude Code sign-in. You can use both
setups with the same running Comradex service.

Run `comradex status` to check the service and your accounts. Run
`comradex uninstall` to restore the previous client settings.

On Linux, get a binary from [GitHub Releases](https://github.com/nicosuave/comradex/releases)
and [run the relay in a terminal](docs/installation.md#run-in-the-foreground).
On macOS, you can use the same foreground setup in place of the login service.

## Use more agents in your desktop app

Both integrations are optional. The Comradex service can host the Codex Desktop
model picker and the Claude Desktop gateway.

```mermaid
flowchart LR
    codex["Codex Desktop"] --> picker["Comradex model picker"]
    picker --> native["Codex, Claude Code, ACP agents, or local models"]
    claude["Claude Desktop"] --> gateway["Comradex gateway"]
    gateway --> backends["MLX-Serve and other configured backends"]
```

See [Codex Desktop routing](claudex/README.md) for setup and migration.
The [Claude Desktop gateway](docs/claude-desktop.md) exposes local MLX-Serve
models and OpenAI models through an explicitly authorized ChatGPT plan.

Use a release that includes `comradex enable-model-picker`, or build this
checkout with `cargo build --locked --bin comradex` and use
`./target/debug/comradex`.

### Codex Desktop

Start a GPT chat, a Claude Code chat, or a chat with another agent from the same
model picker. Existing chats keep their original history and runtime. A Claude
Code chat runs through your installed Claude Code. To pool Claude accounts,
connect Claude Code to Comradex using the quick start above.

To use Claude models, first install Claude Code and sign in with
`claude auth login`. Then run `comradex enable-model-picker` on macOS, quit
and reopen Codex Desktop, and choose a model in a new chat.

The routing guide also covers agents that support the Agent Client Protocol
(ACP), local models, and connections to another Mac.

### Claude Desktop

Claude Desktop keeps the chat history and uses Comradex to reach the model
you choose. Follow the [Claude Desktop setup guide](docs/claude-desktop.md)
to set up MLX-Serve and see the other backends your build supports.

## See how much usage you have left

The macOS menu app and desktop widget show remaining Codex and Claude quota.
The menu also shows when each limit resets. With Comradex running on macOS 14 or
later, install the menu app:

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
