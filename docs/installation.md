# Installation and service

[Back to Comradex](../README.md)

## Installation

### Prebuilt binaries

Homebrew is the shortest path:

```sh
brew install nicosuave/tap/comradex
```

Or install a prebuilt release from GitHub with `cargo-binstall`:

```sh
cargo binstall --git https://github.com/nicosuave/comradex comradex
```

### macOS menu bar app

Install the menu bar app and desktop widget on macOS 14 (Sonoma) or later:

```sh
brew install --cask nicosuave/tap/comradex-menu
open -a ComradexMenu
```

The app requires the Comradex CLI and a running relay; the cask does not install or start the daemon. Follow the [quick start](../README.md#quick-start-for-account-pooling) to set those up. To add the **Account Usage** widget, right-click the desktop and choose **Edit Widgets…**.

### From source

```sh
git clone git@github.com:nicosuave/comradex.git
cd comradex
cargo run -- init
cargo run -- check
cargo run -- serve
```

## Configuration

Every command reads `~/.config/comradex/comradex.toml` by default; `init` creates it there. Pass `--config <path>` to use a different location.

The daemon reads the configuration once at startup. Restart it after adding an account or changing pools or listeners. With a manually started daemon, stop and rerun `comradex serve`. With the macOS service, run `comradex service restart`.

Comradex ignores the retired `[proxy.claude_desktop]` table. You can remove
it when upgrading. For Claude Code subscription pooling, use
[`comradex install --listener claude`](clients.md#pool-claude-subscriptions).

## Run in the foreground

On macOS or Linux, you can run the relay in a terminal. Create the configuration
with `comradex init` if you have not done so. Run the `comradex account add`
commands from the [quick start](../README.md#quick-start-for-account-pooling)
for any additional accounts you want to use. Then check the configuration and
start the relay.

```sh
comradex check
comradex serve
```

In a second terminal, run `comradex install` for Codex or
`comradex install --listener claude` for Claude Code. You can connect both
clients to the same running relay. Restart the client after connecting it.

After adding accounts or changing the configuration, stop the foreground relay
with Ctrl+C and run `comradex serve` again.

## Running as a macOS service

An installed Comradex binary can manage its own LaunchAgent:

```sh
comradex service install
comradex service start
comradex service status
comradex service logs
comradex service restart
comradex service uninstall
```

`service start` is idempotent: it loads an installed but unloaded LaunchAgent, revives a stopped job, and leaves an already-running or starting job uninterrupted while waiting for its listeners. `service restart` validates the edited configuration before stopping anything, then restarts the LaunchAgent and waits for every listener to answer a health probe. A broken edit fails validation and leaves the running daemon untouched. Both commands use the configuration path recorded in the installed plist regardless of `--config`.

The installer records the exact executable and configuration paths, validates the generated plist, starts the daemon at login, and writes logs beneath Comradex's state directory. Repeating `service install` with the same service definition starts or waits for the existing job without replacing it. WebSocket TLS uses bundled Mozilla roots, avoiding macOS trust-store enumeration during startup. Installation waits for launchd to report a running PID and verifies every configured listener with a Comradex-specific HTTP probe. If the readiness wait expires while the job is still starting, it remains loaded so macOS can finish launching it; the timeout does not kill and replace it. A failed replacement restores the previous Comradex plist and loaded job when possible.

When the service definition changes, installation waits up to 30 seconds for launchd to remove the old job before replacing the plist. If the old job does not disappear in that time, installation reports its last launchd state and keeps the previous plist. Rollback also waits for job removal before restoring the previous service.

The service manages only `com.nicosuave.comradex`; it does not inspect, stop, or remove OpenCodex or any other relay. Stop OpenCodex first if it owns the same listener port. Codex configuration installation and service installation are separate reversible operations.

`service status` distinguishes a ready daemon, a running process whose listeners are not ready, a starting job, a stopped job, and an unloaded service. It includes the last exit result when available and directs you to `service logs`, which shows up to 40 lines from the final 64 KiB of each stdout and stderr log, their paths, and human-readable modification times. These logs are historical: an old stderr line is not evidence of the current startup failure. Launchctl permission and communication failures are reported as errors instead of being mistaken for an unloaded job.

On SIGTERM, Comradex stops the listeners, aborts and joins tracked HTTP/WebSocket connection tasks, clears in-flight counters, and only then writes final affinity, file-owner, and statistics snapshots. Active requests are terminated rather than gracefully completed during shutdown.
