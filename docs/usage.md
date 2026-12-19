# Usage and reset credits

[Back to Comradex](../README.md)

## Status and statistics

```sh
comradex status
comradex status --json
```

`status` summarizes the configuration, LaunchAgent, Codex wiring, accounts, per-pool preferred and active accounts, and live traffic. While the daemon is running, routing status comes directly from its authenticated local control socket; the bounded `stats.json` snapshot is the fallback and is also updated periodically. `--json` prints that snapshot with the latest live routing state. When running from source, use `cargo run -- status`. There is deliberately no credentialed admin HTTP endpoint.

### Reset credits

Reset credits are tracked separately from quota-window resets. `comradex status` includes available reset counts and each credit's exact RFC3339 expiration timestamp; JSON exposes the server timestamps unchanged under `routing.account_states.<account>.reset_credits`. Credits refresh with the usage sweep and the menu's Refresh action. Expired credits are excluded from the displayed available count. A failed detail lookup is shown as unavailable, not as a zero balance.

```sh
comradex account reset-credits personal
comradex account reset-credits personal --json
# Explicitly consumes the selected credit:
comradex account use-reset personal --credit-id CREDIT_ID --confirm
```

The read command fetches fresh data from the running daemon. The menu's account submenu contains **N resets available**; expanding it lists available credits with precise expiry. Clicking a credit directly opens a confirmation with Cancel selected by default. Manual redemption always names a specific account and credit, then refreshes usage. The CLI prints a request ID before submitting; if the outcome is unknown, refresh the credits and reuse that ID with `--request-id` when retrying. The menu retains the same request ID for retries during that app session. Inbound accounts must first be connected to a Codex login.

The running daemon retains the most recent reset attempt per account. Explicit retries with the original identity, credit, and request ID can reconcile a consumed credit even if it disappears from the credit list; confirmed results are returned without another consumption request. Late confirmations never clear a newer quota rejection. This retry state lasts for the daemon's lifetime.

Automatic redemption is **opt-in**. Set `auto_redeem_resets = true` under `[proxy]` to let each Codex usage sweep redeem an account's soonest-expiring banked reset when its long window is at least 95% used, or when that reset expires within 24 hours. A reset restarts the window, forfeiting the part of it already elapsed, so Comradex redeems only when usage exceeds that elapsed share. It also keeps a reset that would outlive the current window when that window resets on its own within `auto_redeem_reset_buffer_hours` (default `24`); a reset that expires first is still redeemed. If the provider answers `nothing_to_reset`, it keeps the credit, and Comradex retries the account only after its usage rises, at most hourly below 100%. Automatic attempts share the manual attempts' lock and retry state; an uncertain attempt is retried with its original credit and request ID at most every 15 minutes, and its request ID is logged so a manual retry can settle it. A provider client error other than a timeout or conflict releases the attempt. On October 8, 2026, the provider declined a manual redemption at 20% weekly usage with `nothing_to_reset` and kept the credit, so partial redemption may require usage near the limit. The setting also lets banked resets affect placement; see [Quotas, retries, and streaming](routing.md#quotas-retries-and-streaming). It defaults to `false`.

### Credit balance

A Codex account can hold credits, purchased or granted, that the provider draws on after the plan's included usage is spent. By default Comradex stops using an account at 100% and leaves that balance untouched. Using it is **opt-in per account**:

```sh
comradex account credits personal on
comradex account credits personal off
```

The menu's account submenu has the same switch under **Credits**, next to the reported balance. Either one saves the account under `[proxy]` and applies immediately, without a restart or interrupting active turns:

```toml
[proxy]
use_credits = ["personal"]
```

Only accounts Comradex signs in itself (`codex_home`) report a balance, so only they can be listed. While a listed account reports credits, it keeps taking work past 100%, after every pool member that still has included quota; see [Quotas, retries, and streaming](routing.md#quotas-retries-and-streaming). It stops again when the provider reports no credits, omits the balance, or rejects a request for quota. The balance comes from the usage sweep and from each response's headers.

Comradex never buys credits and cannot tell granted credits from purchased ones: the provider reports one balance. Whether that balance is topped up automatically is a setting in the ChatGPT account, not in Comradex.

`comradex status` adds `using credits (balance N)` to an account drawing on its balance and `credits not enabled (balance N)` to an account stopped at 100% with credits it may not use. JSON exposes `credit_balance`, `use_credits`, and `using_credits` under `routing.account_states.<account>`.

### macOS menu and widget

The menu app communicates directly with the daemon through a local socket accessible only to your macOS user. It reads status, changes account settings, and starts the official Codex device-login flow. The app displays the login URL, authorization code, and progress without handling account credentials.

The menu app also includes a desktop widget that shows each account's remaining quota. Add **Account Usage** from the macOS widget gallery in small, medium, large, or extra-large sizes; see the [menu app README](../macos/ComradexMenu/README.md#desktop-widget).

## Usage endpoint

Comradex's loopback Codex and Claude listeners expose a usage endpoint that
reports quota windows and reset credits for all managed accounts. It implements
a subset of the CLIProxyAPI management API, so clients that read usage from
CLIProxyAPI can read it from Comradex.

To connect a client, give it:

- a listener's origin, such as `http://127.0.0.1:10101`, as the server URL.
- `proxy.installation_secret` from `comradex.toml` as the management key.

Use the listener origin without the secret path or `/v1` suffix. The Desktop
backend listener does not expose this API. Accounts use their Comradex names;
accounts that forward the requesting client's login are excluded. Account
emails are included when available, so clients can deduplicate subscriptions
they also read from other sources. Codex plan metadata is included when available.

All management endpoints require `Authorization: Bearer <installation_secret>`:

- `GET /v0/management/auth-files` lists account IDs, providers, and selectors.
- `POST /v0/management/api-call` accepts the operations below.
- `POST /v0/management/reset-quota` accepts `{"auth_index":"<account>"}`. It
  refreshes Codex usage and acknowledges the cooldown cleared by redemption.
  It cannot independently clear a quota block.

The API-call body uses `auth_index`, `method`, `url`, and, for redemption, a
JSON-encoded `data` string. Responses contain `status_code`, `header`, and a
JSON-encoded `body` string. Caller-supplied headers are not forwarded; Comradex
uses the selected account's own credentials. No request can fall back to another
account, and arbitrary provider URLs are rejected.

| Provider | Method | URL |
| --- | --- | --- |
| Codex | GET | `https://chatgpt.com/backend-api/wham/usage` |
| Codex | GET | `https://chatgpt.com/backend-api/wham/rate-limit-reset-credits` |
| Codex | POST | `https://chatgpt.com/backend-api/wham/rate-limit-reset-credits/consume` |
| Claude | GET | `https://api.anthropic.com/api/oauth/usage` |
| Claude | GET | `https://api.anthropic.com/api/oauth/usage?cedar_ember=1&skip_spend=1` |

Quota windows use Comradex's latest observations. The response's
`header.X-Comradex-Usage-Updated-At`, when available, records their observation
time as Unix seconds. Accounts awaiting usage or sign-in return an unavailable
result. Token credentials are never returned.

Claude responses also retain provider quota entries in `limits`, including
Fable's `weekly_scoped` entry, from the latest successful background poll.
The literal `seven_day_fable` format is also retained when reported. These
model-specific windows are reporting data only; they do not affect shared-quota
routing, failover, or reset warming. Missing, null, or malformed quota entries
are omitted without discarding valid shared usage. Unknown reset times remain
unknown. Cached reporting data stays tied to the managed account identity.

For display, `ui_status` also reports each account's `usage_limits`: one typed,
labeled entry per limit (`id`, `label`, `short_label`, `scope`, `window_seconds`,
`used_percent`, `resets_at_unix`, `affects_routing`). Shared windows have
`account` scope and `affects_routing: true`; model- or surface-scoped limits such as
Fable's weekly limit have `affects_routing: false`. Clients read this list instead
of parsing provider reporting formats.

Codex reset-credit reads fetch the selected account's current provider data.
To redeem a reset, a client POSTs to the consume URL with `credit_id` and a UUID
`redeem_request_id` in `data`. Keep the same request ID when retrying an
uncertain result. Comradex does not retry redemption automatically. Management,
CLI, and menu redemption share the same account lock and retry state. Confirmed
results are returned without another consumption request. A confirmed reset or
reconciliation of the original uncertain attempt clears its quota cooldown and
old usage; newer rejections and account changes are preserved. Other provider
outcomes and errors leave the cooldown intact.

Claude's normal background usage poll requests reset-credit metadata and
preserves the provider's `cedar_ember` block in both supported usage responses.
The existing polling cadence and throttling backoff still apply. Reading the
cached Claude response makes no extra provider request. The data remains tied
to the credential's account identity and is replaced on the next successful poll.
Clients that understand this block can show Claude reset credits. Claude
redemption is not implemented.

Reading usage or reset-credit availability never consumes a reset. Other
CLIProxyAPI management operations are unsupported. Configure inference routing
separately as described above.
