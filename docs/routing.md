# Account routing

[Back to Comradex](../README.md)

## Experimental Codex history and notes

Codex 0.153.4's native context management is opt-in. If your Codex configuration already contains
`[features.context_management]` with `experimental_mode = true`, `comradex install` uses
`/<installation_secret>/backend-api/codex` instead of `/v1`. Comradex does not enable the feature.
See [Connecting Codex](clients.md#connecting-codex) for the URL-shape choice and how to switch later.
Both authenticated URL forms remain supported. Start a new task after enabling it so Comradex can
track its history from the first inference request.

The first context operation or qualifying inference dispatch establishes a durable notes owner for
the root session. New context sessions consult the pool's current preference, including changes
made without restarting Comradex. After inference switches from account A to B, notes reads and
writes still use A's credentials, and their results are delivered to inference on B. No notes are
copied between accounts.
Inference quota exhaustion does not prevent accessing notes, but missing credentials, an account
being logged into, removal from the pool, or a different user signing into the same account alias
make that owner's context unavailable. Notes writes never fail over to another account.

History remains on every account that participated in inference. Comradex queries those accounts
with at most four concurrent requests and a 30-second overall deadline. Every participant must
succeed; one failure fails the history query rather than returning an incomplete record. History
results stay encrypted and are supplied as separate partitions for the model to combine. Global
ordering, deduplication, and pagination are not guaranteed by the proxy. A failed context query
does not change inference quota state or globally stop inference.

The relay preserves native encrypted arguments and protocol headers. It authenticates and encrypts
the combined tool result, then restores the native results before the next inference request. Only
verified context outputs receive portable routing treatment on this path. Native reasoning, encrypted
content, and source-owned Responses input item IDs prevent cross-account replay. Tool `call_id`
values and IDs nested in application data are not Responses item ownership. HTTP, the HTTP WebSocket
bridge, and direct Responses WebSockets support this path. Backend-alias Responses WebSockets use
frame inspection even when the legacy `/v1` transport is configured as raw.

Preserve `context.sqlite3` in the state directory and the existing `proxy.affinity_key` across
restarts. Ownership is scoped to the pool and root session, distinguishes users within a shared
workspace, and survives quota failures and authentication changes. Up to 32 physical participants
are recorded per session; a dispatch that would exceed that limit fails before reaching upstream.
Changing or losing the state/key requires starting a new context task.

Each listener maps to an account pool. Comradex uses Codex's continuity signals to keep related work on the same healthy account, while quota thresholds affect only the admission of new threads.

## Affinity and ownership

Routing recognizes client turn state, accepted Codex session/conversation headers, parent-thread and turn-metadata IDs, request `client_metadata.thread_id`, `previous_response_id`, and `prompt_cache_key`. Values are persisted only as keyed BLAKE3 hashes. Conflicting hard owners and unknown previous-response or turn-state anchors fail closed instead of crossing accounts. Returned HTTP turn-state owners are persisted before their headers reach the client, so ending a stream before HTTP EOF cannot strand its next continuation; soft success affinity remains gated on a non-quota terminal.

Soft placement prefers a known prompt-cache cohort, then a session, then thread identity, then a
parent-thread hint. Parent hints are lookup-only: a child cannot rewrite its parent's placement.
A hard owner takes precedence while preserving an existing shared cache/session cohort binding.

Encrypted history without a known hard owner retains normal initial routing for compatibility.
Comradex cannot infer its issuer from ciphertext or soft affinity; the upstream may reject that
initial request. The replay restrictions prevent subsequently trying that history on another account.

Uploaded Codex files are also account-owned. Comradex records the creating account from successful `/files` responses, pins `/files/{file_id}/uploaded` finalization and Responses requests containing `file_id` to that account, and fails closed for conflicting or partially known multi-file ownership. Raw file IDs are hashed in a separate bounded `file-owners.json` snapshot and are never persisted directly; account authentication failures do not erase ownership.

HTTP requests and the frame-aware WebSocket modes enforce file ownership found in request bodies. Raw WebSocket mode intentionally cannot inspect frame-local file IDs.

## Quotas, retries, and streaming

Existing healthy bindings stay put after usage crosses `switch_at`. A reported 100% included-quota window makes an account unavailable for both fresh work and continuations, even when its credit balance would let upstream keep accepting requests. Selection and dispatch validation enforce the same cutoff. Portable work switches to an eligible account; hard account-owned continuations and configured pins stop if their owner is exhausted. Claude thinking and compaction summaries can move; see [Claude Code requests](#claude-code-requests). An exhausted pool returns an error instead of falling back to credits, unless an account is [allowed to use its credit balance](usage.md#credit-balance). Keep `switch_at` below 100 (the default is 80) to move new work earlier; it remains a soft preference and does not interrupt an active answer.

New, unbound work goes first to quota that would otherwise expire unused. Each account's placement rate is its remaining headroom divided by the hours until its next long-window reset. Long windows last a day or more, such as Claude's 7-day and Codex's weekly windows. Shorter windows only cap headroom, because they refill within a session's lifetime. A window that has not started counts as starting now, and an account with unknown usage counts as a full week of headroom. Deadlines closer than 24 hours count as 24 hours, so a closing window cannot absorb every new session. The rate is shared among the sessions active on the account in the last 30 minutes, so long-lived sessions spread across accounts instead of filling one at a time. A Codex session is identified by its prompt cache, session, or thread key; requests without one do not count. Accounts past `switch_at` stay behind every account below it. With [automatic reset redemption](usage.md#reset-credits) enabled, each banked reset adds a full window due at its expiry, the current headroom becomes due by the earliest expiry, and an account holding a redeemable reset is exempt from `switch_at` below 95% usage, since the next usage sweep refills it. Without that setting, banked resets do not affect placement.

An account allowed to use its credit balance stays eligible at 100% while the provider reports credits, and is the pool's last resort. Fresh work and portable conversations go to any member with included quota first, including the preserved account, one past `switch_at`, and one in capacity backoff. Work that cannot move, such as a hard account-owned continuation or a configured pin, continues on its owner's credits instead of stopping. An upstream quota rejection still blocks the account until its window resets, and a reported empty or unknown balance blocks it again.

The default HTTP WebSocket bridge reconstructs a continued conversation from its cached input and completed output. When that history is portable, an exhausted previous account can be replaced automatically on the same client connection, including after a pre-output HTTP quota rejection or a bare quota error before `response.created`. The previous account remains preferred while healthy. Files, turn-state ownership, configured account pins, and nonportable context still prevent cross-account replay; missing cached history requires a full resend from the client. Account switching does not resume a partially delivered answer.

Capacity rejections such as `server_is_overloaded` are tracked separately from quota and
authentication failures. Three rejections within two minutes temporarily steer new work
toward other eligible accounts, starting at one minute and increasing to a ten-minute cap.
Existing owners remain usable, and an account in capacity backoff is still selected when
no alternative is eligible. `comradex status --json` exposes the soft deadline as
`routing.account_states.<account>.capacity_backoff_until_unix`.

A pre-output quota response, account-scoped connection-establishment failure, or selected gateway failure may use one alternate only for portable native Responses or idempotent methods, never for hard account-owned continuity. Native reasoning, encrypted content, source-owned input item IDs, compaction, hosted operation state, and durable operation metadata prevent cross-account replay. Same-account authentication refresh preserves the original body and anchors. File ownership and previous-response or turn-state anchors remain separately enforced. Shared DNS and network-reachability failures remain account-neutral and do not rotate credentials. Successful or ambiguous Live Voice creation is never replayed. On HTTP, a managed-account 401 gets one same-account refresh retry, and a 401/403 never crosses accounts. No response is retried after visible output. When no alternate is eligible, the original upstream rejection and its `Retry-After` or reset headers are preserved; primary, secondary, and tertiary reset windows bound quota cooldowns.

`credit_balance_exhausted`, `organization_spend_limit_exceeded`, `project_spend_limit_exceeded`,
and `organization_usage_limit_exceeded` pass through without alternate-account replay or ordinary
account-quota mutation, including HTTP 429 and streamed errors. Typed codes take precedence over
generic quota wording. Incomplete, oversized, or encoded rejection bodies are forwarded without
guessing their quota scope. Ordinary account quota errors retain normal failover.

A historical native reasoning portability probe passed on the configured Codex backend with `gpt-6-astra`,
two distinct managed identities, and an unchanged tool continuation on September 7, 2026. Both the
same-account control and cross-account continuation completed the synthetic task. This observation
does not establish a contract for every model, account combination, or encrypted payload; routing now
conservatively blocks cross-account replay of these items. The ignored
`native_reasoning_live` integration test repeats that gate using normal Comradex credential resolution;
set `COMRADEX_PROBE_MODEL` to the configured client model and explicitly authorize live account use
before running `mbx test --test native_reasoning_live -- --ignored --nocapture`. It logs only safe
status metadata and keeps credentials, native items, and synthetic response text in memory.

Quota cooldowns recover automatically on the next selection or status request. When upstream reports several quota windows, only windows explicitly reported at 100% constrain a quota rejection; unrelated longer windows do not keep the account blocked. In addition to observing usage headers on proxied responses, a background managed-account sweep fetches Codex's usage endpoint immediately at daemon startup and every five minutes afterward. The latest primary, secondary, and tertiary percentages, reset timestamps, and window durations appear under `routing.account_states.<account>.usage_windows`; `usage_updated_at_unix` records when that view was observed. Fetch failures are isolated per account and preserve the last good view. Fetched exhaustion blocks dispatch without requiring an upstream rejection. Every exhausted window must reset or report recovered usage before the account becomes eligible again; a missing reset deadline stays blocked until usage recovers. Partial headers preserve other windows and known reset deadlines.

This cutoff uses observed usage. Requests already in flight, delayed or missing usage reports, and already-open raw WebSocket tunnels can still consume credits before Comradex observes or can enforce exhaustion; it is not a server-side spending cap. The same applies to an account that stops being allowed to use its credit balance. The default HTTP bridge checks each Responses request and can switch portable continuations on the same client connection.

`comradex status` shows each healthy managed account's remaining quota and reset countdowns; authentication or availability errors replace stale usage details. `comradex status --json` exposes the underlying used percentages, availability, retry deadline, latest usage view, and separately tracked blocking quota windows. Neither Comradex nor Codex needs to be restarted when a quota window resets.

Weekly usage activation is **opt-in**. Set `auto_activate_weekly_usage = true` under `[proxy]` to start freshly reset weekly windows after each usage sweep with a minimal `gpt-5.6-luna` request at `low` reasoning effort. Omitted or `false` leaves activation disabled.

To diagnose missed activations, separately set `log_weekly_usage_activation = true` under `[proxy]` and restart the daemon. It defaults to `false`. This emits INFO events under `comradex::usage_activation_decisions` for each decision, including disabled activation, eligibility/preflight skips, unavailable capacity, duplicate cycles, retry cooldowns, dispatch, completion, and failure/timeout stages. Events include the configured account name, observed quota windows and timestamp, and stored activation timestamps when consulted. They contain no credentials, quota-owner identifiers, prompts, or response bodies. Existing success/error logs remain unchanged. This can produce multiple events per account per usage sweep; disable the setting when finished diagnosing.

Activation uses the menubar's quota-window selection and rounded 100% remaining value, requires a seven-day window with a future reset no more than a week away (plus five minutes of clock tolerance), and rechecks usage before sending. It can activate a window first observed after the reset, including one showing 6d 23h remaining. Requests run sequentially against each exact authenticated account, with no account fallback, tools, or stored conversation. Aliases for the same quota identity share an activation record. Successful requests suppress the same or older reset deadline, allowing five minutes of timestamp drift. A later deadline starts a new cycle without waiting for the old deadline or requiring previous usage observations; all attempts are spaced at least an hour apart to bound retries if the provider keeps moving the deadline, including uncertain or failed requests. Each attempt has a 60-second timeout, and successful requests trigger another usage fetch. State is stored in `usage-activation.json` under the configured state directory; unreadable state disables activation while leaving usage polling and proxying operational.

Requests up to 256 KiB are replayed from memory by default; larger requests use a temporary file, and all bodies have a hard cap. HTTP requests support identity and zstd content encodings. Both compressed and decoded sizes must fit the request cap; decoded bytes count toward the shared spool limit. Invalid compressed streams return 400, oversized requests return 413, and unsupported or stacked encodings return 415 before upstream dispatch. Responses and upgraded streams are forwarded with backpressure. The Responses WebSocket modes may briefly buffer lifecycle metadata as described below; model output is never retained for retry.

Allocation instrumentation is disabled in normal builds. For a diagnostic daemon, build with `mbx build --release --locked --features memory-diagnostics`; `comradex status --json` then includes a `memory` object and text status shows live/peak allocation counters. These size-only counters exclude native-library allocations and allocator fragmentation; bridge counters cover retained history and selected active buffers. Default builds use the standard allocator and omit the memory diagnostics from status.

## Claude Code requests

Apart from relay capacity limits (concurrent requests and buffered body size), Comradex does not reject requests that Anthropic might accept, and does not add anything to them. It pools inference (Messages and token counting) whenever it can swap the account coherently: one subscription OAuth bearer, no API key, an uncompressed JSON body whose `metadata.user_id` carries a session, account, and device identity, and either no request checksum or one it knows how to re-sign. The client, entry point, and beta headers do not matter, so Claude Code launched by T3 Code or any other harness is pooled the same way.

Everything else is forwarded upstream as sent, minus hop-by-hop headers, with the caller's own credential: other endpoints, API-key requests, compressed bodies, and inference whose identity or checksum cannot be rewritten. Freely placed inference also falls back to the caller's credential when no pooled account is eligible; a session assignment, account-owned context, or model pin instead waits for its account or returns an error, as described below. Inference forwarded this way is logged with the reason, never the request contents. Model listing uses the pool's `models_account` when one is configured and the caller is using subscription OAuth.

Prompts, tools, thinking, cache controls, beta headers, and response bytes pass through unchanged. Routing changes only the OAuth bearer, the account and device identity in `metadata.user_id`, and an already-present request checksum. Claude Code sends an empty account ID when it has no cached account profile; routing fills it with the selected account's ID.

New sessions go first to included quota that would otherwise expire unused, shared among the sessions active on each account in the last 30 minutes; see [Quotas, retries, and streaming](#quotas-retries-and-streaming). Accounts past `switch_at` take new sessions only when every other eligible account is past it too. A preferred account still takes new sessions first while below `switch_at`, and a preserved account takes them only from its surplus over an even pace, or when nothing else is eligible. Once placed, a session stays on its account so its prompt cache stays warm. An explicit shared 5-hour or 7-day quota rejection, or a refused subscription, can move a request to another account before its response is forwarded.

Signed thinking, compaction summaries (including their signatures), and a session with another stream in flight stay with their account until its included 5-hour or 7-day quota is exhausted, Anthropic refuses its subscription, or its sign-in ends, then move to another account. Compaction summaries remain usable across accounts. Anthropic drops thinking signed by another organization rather than rejecting the request, so the moved request can lose that earlier reasoning and miss the prompt cache. The new account becomes the conversation and session owner, including when compaction replaces the beginning of the history; later compactions do not move it back when the old account recovers. Files, containers, fallback-credit tokens, server-side thread continuations (`thread.type: continue`), encrypted search results, other opaque server state, and configured model pins never move; those requests wait for their account or return an error. Other permission errors, ambiguous limits, renewing a sign-in that still works, and interrupted streams never move a conversation. When no account can take a request, the error names each account that could have and says whether it is signed out, has a refused subscription, or has reached its usage limit.

Anthropic refuses an account's subscription when its plan has ended, a payment is past due, or the account or its organization is on hold. The sign-in still works, so nothing else about the account looks wrong. Comradex recognizes the refusal from an inference response or a background usage poll, takes the account out of routing, and reports it as `subscription_blocked` in `comradex status`, `account list`, and the menubar. Signing in again does not help; settle it at <https://claude.ai/settings/billing>. Five minutes after it last refused a request, or as soon as its usage can be read again, requests may try the account: work that can move fails over if it is still refused, so the client does not see the attempt. The account counts as available again once it serves a request, or after a new sign-in. A 403 for any other reason goes to the client and leaves the account in routing.

Completed `web_fetch` calls with matching inline plain-text results can move with their history. Other server tools and unmatched fetch calls remain account-bound. `diagnostics.previous_message_id` and the native billing-header `cc_prev_req` hint do not pin an account; they pass through unchanged and may lose cache diagnostics after migration. These exceptions were checked with same-account controls and cross-account replay on distinct Claude organizations using Opus: plain-text web fetches replayed successfully, file references returned 404, encrypted search results were rejected, and server-side thread continuation returned `thread_not_found`. Container creation was unavailable during the probe, and fallback-credit tokens were not tested, so their restrictions remain conservative.

Background usage polling feeds the menubar's 5-hour and 7-day allowance and skips accounts with a confirmed active limit before sending inference. Throttling of the usage endpoint itself does not mark an account as limited; while it lasts, that account's checks back off from five minutes up to an hour.

Comradex terminates TLS and uses its own HTTP client, so framing, header order, and TLS fingerprints differ from a direct Claude Code connection. Anthropic documents gateway use through `ANTHROPIC_BASE_URL`, but pooling substitutes one subscription's credentials for another's. Comradex cannot guarantee that Anthropic will not restrict accounts used this way.
