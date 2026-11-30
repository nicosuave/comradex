# Codex transports

[Back to Comradex](../README.md)

## Responses WebSocket modes

Select behavior with `proxy.responses_websocket_mode`:

- `http_bridge` is an optional compatibility mode. It accepts downstream WebSocket frames and sends each `response.create` through the account-aware HTTP/SSE pipeline. Frame-level conversation metadata takes precedence over connection-level session and cache hints, so a new conversation on an existing downstream socket receives fresh quota-aware routing. Turn state, previous responses, and owned files remain pinned to their account. The bridge supersedes an older in-flight turn when a new create arrives and converts bounded, validated SSE or JSON lifecycle events back into WebSocket text frames.
- `raw` preserves the original handshake-pinned byte relay. One account owns the socket, and Comradex does not inspect its frames, so this mode cannot rotate accounts between conversations on a reused socket.
- `direct` is the default. It keeps upstream WebSocket transport while routing and tracking each `response.create` frame independently. It supports multiplexed, out-of-order turns, reconnects only before visible output, refreshes an expired credential on the same account before considering one alternate, and can remove a stale `previous_response_id` only when the request contains a verified self-contained full resend. If safe internal replay is unavailable, it preserves Codex's canonical `previous_response_not_found` retry classifier while removing account-scoped details.

Direct mode uses the explicit refresh-then-alternate sequence above. Live Voice upgrades are separate from these modes and remain raw, call-bound relays.

Codex interruption uses `response.interrupt` with `mode: "discard_partial_items"`. Direct mode
forwards this control, acknowledgements, finalized items, interrupted items, and terminal usage
unchanged. Once an interrupt is dispatched, the connection keeps its original upstream socket;
later creates cannot replace that socket or replay on another connection. The client decides
whether to require an acknowledgement before continuing. HTTP bridge mode cannot implement
upstream interruption and returns `native_control_unsupported` with guidance to use direct or raw
mode. Existing configurations explicitly selecting `http_bridge` must change that setting and
restart the daemon to use native interruption.

Direct mode also supports native `response.steer`, `response.inject`, and multi-agent result
continuations on their original physical upstream socket. Once a control chain starts, reconnect
and replay are disabled. Controls must reference the current response; injection requires an
explicitly enabled multi-agent create and matching function call identities. Backend acknowledgements
and successor responses pass through unchanged. The chain is bounded to 32 controls, 8 MiB of control
data, 128 responses, 90-second confirmation deadlines, and a 30-minute lifetime. A disconnect or
expired confirmation fails closed because delivery may be unknown. The HTTP bridge rejects these
native controls with guidance to use direct or raw mode; raw mode remains an uninspected relay.

## Optional Desktop backend compatibility

Native Desktop backend compatibility is disabled unless `[proxy.desktop]` specifies a loopback
`address` and an existing `pool`. `comradex install --desktop-relay` sets the macOS launch environment's
`CODEX_API_BASE_URL` to the authenticated listener path. Fully quit and reopen Desktop to apply it.
`comradex uninstall` restores the exact prior value, including unset or empty values; it refuses to
overwrite a later foreign change and retains its recovery record on failure.

The listener forwards `/backend-api/codex/*` through normal pool routing. Other backend HTTP and
WebSocket requests retain Desktop's own authorization and go only to `https://chatgpt.com`.
Successful WHAM usage responses project pool availability into the general rate-limit fields while
preserving credits, plan identity, reset information, and model-specific limits. This is an
availability view, not summed quota. Unrecognized or encoded usage responses pass through unchanged.

The reported Desktop seam currently trusts `localhost:8000`; configure `127.0.0.1:8000` only if
using that integration and the port is available. The authenticated URL path and behavior of an
installed Desktop build still require live qualification. Automated tests cover the local listener,
passthrough, pool routing, usage projection, readiness, and environment restoration; they do not
establish compatibility with every Desktop version.

Both Responses WebSocket modes can use their one unused replay allowance after an explicit capacity rejection when the upstream emitted only empty `response.created`/`response.in_progress` metadata and the terminal proves zero output tokens. Missing usage, output items or deltas (including reasoning and tools), quota failures, and interrupted streams do not qualify. Eligible metadata is buffered for at most one second, 16 frames, or 64 KiB; any other event releases it immediately. A successful alternate therefore exposes one lifecycle with its original response ID and sequence numbers. When no alternate can be dispatched, the original lifecycle and rejection are preserved. File, turn-state, and nonportable context ownership restrictions still apply. Raw HTTP streaming does not use this accepted-work retry.

HTTP bridge sessions have their own `proxy.max_bridge_sessions` limit (256 by default), separate from `proxy.max_upgrades`, which continues to bound raw/direct upstream upgrades and Live Voice. At bridge capacity, Comradex closes the least-recently-used idle session before admitting a replacement. Sessions with active turns are never evicted. Idle bridge sessions close after `proxy.bridge_idle_seconds` (900 by default), and admission waits up to `proxy.bridge_admission_timeout_millis` (2000 by default) for a closing session before returning a retryable `503 at_capacity` response with `Retry-After: 1`.

At the `proxy.max_upgrades` limit, a new direct Responses connection can reclaim the oldest idle direct session and waits up to two seconds for its slot. The idle client receives a normal WebSocket close and reconnects when needed. Active turns, queued creates, native multi-agent children, and chains that require their original socket are never evicted. If no idle direct session is available, the existing retryable `503 at_capacity` response is returned. Raw upgrades and Live Voice retain their existing admission behavior.

## Live Voice

Private Codex Live Voice call creation is account-bound. The daemon accepts only the exact successful `Location` forms `/v1/realtime/calls/{id}`, `/backend-api/codex/realtime/calls/{id}`, and `/realtime/calls/{id}` (relative or absolute URLs), stores only an immutable keyed digest in a bounded two-hour atomic snapshot, rejects ambiguous query forms, and pins every supported sideband WebSocket form to that exact healthy account across daemon restarts. Sideband WebSockets (`/responses`, `/live/*`, `/realtime`) are served under both the `/v1` and `/backend-api/codex` downstream prefixes with identical binding.

Missing, malformed, stale, conflicting, or unavailable bindings fail closed. Sideband frames and call SDP are never logged or retained.
