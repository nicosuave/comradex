# Comradex Menu

A native macOS 14+ menu-bar companion for viewing Comradex daemon, routing, account, and pool status; changing each account's routing settings; and completing account login when authentication is required.

## Install with Homebrew

Install the CLI and menu bar app from the tap:

```sh
brew install nicosuave/tap/comradex
brew install --cask nicosuave/tap/comradex-menu
```

Follow the [quick start](../../README.md#quick-start-for-account-pooling) to configure and start the relay, then open the app:

```sh
open -a ComradexMenu
```

The cask includes the desktop widget described below. It requires macOS 14 (Sonoma) or later and connects to the running Comradex daemon; installing the cask does not install or start the daemon.

## Menu and accounts

Each account occupies one line with its usage and reset countdown, including connected `app` accounts: `app · 5h 17% left · 12h 15m`. The percentage always names the limit it belongs to (`5h`, `7d`, and so on). Codex accounts show their primary quota window. Claude accounts show the limit chosen under **Claude Usage**: **5-Hour Limit** (the default) or **Weekly Limit**. The choice persists, applies to the desktop widget too, and does not affect routing. The menu offers it only when some Claude account has a 5-hour limit; plans without one, such as Ultra, show the weekly limit. Zero-duration windows are omitted. Quota-exhausted accounts show the exhausted limit, such as `7d 0% left`, and its reset countdown (falling back to the retry deadline). Other authentication or availability errors replace stale usage details.

Each signed-in account's submenu starts with **Usage Limits**, listing every limit as its own line: the 5-hour session, the weekly limit across all models, and any limit scoped to one model or surface, such as `Fable weekly · 40% left · resets in 5d 3h`. Scoped limits never count toward the account's row, availability, or routing. The daemon supplies these as the typed `usage_limits` list in `ui_status`.

When the Antigravity CLI (`agy`) is installed, the menu adds an **Antigravity** section fetched via `agy usage --json` (set `AGY_EXECUTABLE` to override executable discovery). Each model group appears on one line with its tightest or exhausted limit and reset countdown, and its submenu lists all quota buckets and member models. Antigravity usage refreshes on launch, on **Refresh**, periodically in the background without blocking daemon polling, and when opening the menu if stale. When `agy` is not installed, the section is omitted.

Top-level account rows have no checkmarks, routing labels, or hover tooltips. The submenu identifies the account most recently used for an upstream request (`wired`). A single pool has no section header. Multiple pools get section headers named for their provider, Codex before Claude; when a provider has more than one pool, the header adds the pool name, such as `Codex · work`.

Each account opens a submenu with three choices: Automatic — quota-aware selection, Preferred — use first, and Preserved — use last. Exactly one is checked. Preserved saves that account's quota for use outside Comradex: new work takes only its quota above an even pace through each window, which would otherwise expire unused, and otherwise uses other available accounts first. Selecting a choice applies immediately, without a confirmation window. Choosing Preferred stops preserving that account; choosing Preserved removes its preference; Automatic clears either setting for that account. Each pool supports one preferred and one preserved account. Existing conversations keep their bindings. Changes persist and apply live without restarting. Failed changes retain the previous displayed state and show an account-change error.

A signed-in Codex account's submenu has a **Credits** section with the balance the provider reports, such as `12,500 credits remaining`, and **Use credits when out of usage**. It is off by default. Turning it on opens a confirmation, with Cancel as the default, and then lets that account keep working past its included usage by drawing on its balance; accounts with included usage left are still used first. Turning it off applies immediately. An account drawing on its balance shows `using credits` in its row. Comradex never buys credits. See [Credit balance](../../docs/usage.md#credit-balance).

When the backend reports reset credits, the account submenu includes **N resets available**. Expanding it lists available credits with their full expiration timestamps (including seconds, fractional seconds, and timezone offset supplied by the server). Clicking a credit directly opens a confirmation naming the account and selected credit, with Cancel as the default. Expired or unavailable credits are omitted; unsupported credits are disabled. Ordinary refreshes never consume credits. After a reset, the app shows the backend outcome and refreshed status; ambiguous failures retain the request ID for a retry against the same credit.

An uncertain attempt stays in that list as **Retry…**, even if a refresh removes the consumed credit. Clicking it confirms a retry of the original request. Once confirmed, the retry item is removed. Retries never happen automatically.

The app starts directly as an AppKit menu-bar application without creating a Settings window.

Sign In… appears within the submenu when authentication or renewal is needed; it does not change routing. During this app's login flow, Continue Sign In… reopens the same login window. The window distinguishes requesting a code from waiting for authorization, shows the selectable code, and provides Copy Code and browser controls. Starting another attempt clears the previous code. Inbound accounts offer Connect existing Codex login… in the submenu.

The app talks directly to the daemon's newline-delimited JSON protocol at `~/.config/comradex/state/control.sock`. It does not invoke the Comradex CLI, read configuration files, expose subprocess output, or handle credentials. Device login polling uses the daemon-issued random session ID and displays only the verification URI, user code, coarse state, and safe error text. Set `COMRADEX_CONTROL_SOCKET` before launching to use another socket path.

Status refreshes automatically every five seconds and when the menu opens. Only one status request runs at a time. While the menu is open, structural updates wait until it closes to avoid moving actions under the pointer. Failed reads preserve the last snapshot and show “Reconnecting”; the header tooltip includes the last successful refresh time and failure detail. Recovery clears the connection warning automatically. Account-change errors remain separate and clear on the next successful account change. Connection failures and recovery are recorded in macOS unified logging, with error details private.

## Desktop widget

The app embeds a WidgetKit extension, **Account Usage**, for the desktop and Notification Center. Add it from the widget gallery (right-click the desktop and choose **Edit Widgets…**). Each ring shows the remaining quota of the same window as the account's menu row, colored green, then orange below 25%, and red below 10% or while the account is rate-limited:

- **Small** shows up to four account gauges; a single account gets one large gauge.
- **Medium** shows up to four account gauges with names and plain reset countdowns, without reset icons.
- **Large** lists accounts under Codex and Claude headings with a meter and remaining percentage for every quota window.
- **Extra large** combines a ring overview of up to eight accounts with two columns of window details.

Inbound accounts are omitted because Comradex has no usage for them. Accounts that need sign-in or are unavailable show their state instead of usage. Clicking the widget opens the status menu.

Claude accounts with a model-scoped limit, such as Fable, add a concentric inner ring for it. The center stacks the summary limit above the scoped limit, each percentage labeled with its limit (for example `5h` and `Fable`), in the standard text color and red only at zero. Single rings label their percentage too. Detail lists in the larger sizes give each scoped limit its own labeled meter. The medium widget shows the selected quota's time remaining below each account name; other sizes omit reset countdowns. Widgets do not show reset icons.

The widget is sandboxed and cannot reach the daemon's control socket. After each status poll, the menu app writes a compact usage snapshot to the shared app group container `<team-id>.com.nicosuave.comradex`, then asks WidgetKit to reload. State changes reload within 30 seconds; percentage changes reload at most every five minutes to stay within WidgetKit's reload budget. Stale-data age labels advance every minute between reloads. Unchanged usage is rewritten every five minutes, so if the menu app stops running, the widget labels data older than 30 minutes with its age.

App groups require the signing team, so the packaging script derives the team ID from the signing certificate (override with `TEAM_ID`). Ad-hoc builds still embed the widget, but without a shared container it shows its empty state.

## iPhone widget

The same widget runs on iPhone through the companion app in [`ios/ComradexPhone`](../../ios/ComradexPhone). The phone fetches usage from this menu app over your Tailscale tailnet:

1. Choose **Share Usage with iPhone** in the menu. The app then serves the widget's usage snapshot as `GET /usage` on port 4363. It answers only this Mac and Tailscale addresses (`100.64.0.0/10` and `fd7a:115c:a1e0::/48`) and closes every other connection, so the Mac must be on your tailnet. Tailscale's tunnel encrypts the traffic, so the phone uses plain HTTP and no `tailscale serve` is needed. The item then reads **Stop Sharing Usage with iPhone**, and its subtitle shows the port or that it is unavailable. Change the port with `defaults write com.nicosuave.comradex.menu UsageSharePort -int <port>`, then stop and restart sharing. With the macOS firewall on, allow the app's incoming connections when asked.
2. With the phone unlocked nearby, run `ios/ComradexPhone/Scripts/install.sh` on the Mac. It bakes in the Mac's tailnet URL (`http://<mac>.<tailnet>.ts.net:4363`, from `tailscale status`; override with `COMRADEX_USAGE_SERVER`) and signs with automatic provisioning, authenticating as the account signed in to Xcode or, with `ASC_KEY_ID` and `ASC_ISSUER_ID` set, an App Store Connect API key. The phone must already be registered to the team if the key's role cannot register devices. Then add the **Account Usage** widget from the home screen's widget gallery.

The snapshot holds account names, quota percentages, and reset times, and anyone who can reach that port on your tailnet can read it. Use Tailscale ACLs to restrict it further. The snapshot's date is the menu app's last successful daemon read, so the phone labels data older than 30 minutes with its age. The phone widget fetches about every 15 minutes, as iOS's widget budget allows, and keeps the last good snapshot when the Mac is unreachable. Opening the app fetches immediately and reloads the widget.

## Build and test

```sh
cd macos/ComradexMenu
Scripts/swiftpm.sh build
Scripts/swiftpm.sh test
```

`swiftpm.sh` passes its options to SwiftPM and keeps build output out of the checkout, in a directory per checkout under `~/Library/Caches/mdnb/swiftpm-scratch` when that shared Swift build cache exists, otherwise under `~/Library/Caches/comradex-build`. Set `COMRADEX_BUILD_CACHE_ROOT` to an absolute path to move it. The packaged app stays at `ComradexMenu.app`.

## Package and run

```sh
cd macos/ComradexMenu
Scripts/package_app.sh
Scripts/compile_and_run.sh
```

The package script always emits an `LSUIElement` menu-bar app (`MENU_BAR_APP=1`) with the widget extension at `Contents/PlugIns/ComradexWidgets.appex`, and uses ad-hoc signing unless `APP_IDENTITY` is set. Set `ARCHES="arm64 x86_64"` for a universal build. To try the widget locally, sign with a team identity and use a separate bundle ID so the development build does not replace the installed app's widget:

```sh
BUNDLE_ID=com.nicosuave.comradex.menu.dev URL_SCHEME=comradex-menu-dev \
  APP_IDENTITY="Developer ID Application: <name> (<team-id>)" Scripts/compile_and_run.sh
```

macOS caches widget descriptions per bundle version and keeps widget processes running, so `compile_and_run.sh` stamps each build with a new build number and stops this checkout's old widget process. Remove and re-add a placed widget if its kind changed.

The running daemon must implement `ui_status`, `ui_refresh_usage`, `ui_use_reset_credit`, `ui_set_account_role`, `ui_start_login`, and `ui_login_status` on its existing user-only control socket.

## CLI coexistence

The menu app is a client of the same daemon and state directory used by the Comradex CLI. It does not install another daemon, replace a Homebrew binary, edit a LaunchAgent, or take ownership of the service. An existing current CLI/Homebrew installation therefore remains the daemon authority, and CLI status and account commands continue to work normally alongside the app.

If the socket belongs to an older daemon that predates the UI protocol, the app reports that the daemon must be updated and restarted. It never starts a competing daemon against the same listeners or state directory.

A future self-contained distribution can place a universal `comradex` helper in `ComradexMenu.app/Contents/Helpers`. Its startup policy should remain compatible with CLI installs:

1. Attach to a compatible daemon already listening on the configured control socket.
2. If an existing service is incompatible, ask the user to update it rather than replacing it.
3. Register the bundled per-user LaunchAgent only when no Comradex service exists.
4. Keep the standard config and state paths so the app and CLI remain interchangeable clients.

## CI and releases

The existing `ci` workflow tests the Rust daemon integration on macOS and Linux. The `macOS app` workflow tests the Swift package, creates an ad-hoc-signed universal app, verifies its architectures and signature, and uploads a zipped build artifact for each pull request and main-branch push.

Tagged releases follow the repository's existing local-signing policy. After the Linux workflow creates the GitHub release, `scripts/release_macos_local.sh` builds the universal app, signs it with the maintainer's Developer ID identity, submits it to Apple notarization, staples the ticket, verifies it with Gatekeeper, and uploads the zip plus SHA-256 checksum. Signing and notarization credentials remain on the maintainer's Mac.
