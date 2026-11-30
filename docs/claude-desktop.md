# Claude Desktop gateway

This gateway supplies local MLX-Serve models and eligible OpenAI models from an
authorized ChatGPT plan to Claude Desktop's third-party inference mode.
Claude Desktop owns the chat history and runs client tools.

For [Claude subscription pooling](clients.md#pool-claude-subscriptions), sign
in each account with `comradex account add <name> --claude` and run
`comradex install --listener claude` to point Claude Code at the pool. The
`claude` listener and the Claude Desktop gateway have separate addresses in
the same `comradex.toml` and can run in one Comradex service.

## Configure Comradex

Add this section to the existing Comradex configuration. Generate a dedicated
gateway key with `openssl rand -hex 32` and substitute it for the placeholder.
Use the port of your running MLX-Serve instance.

```toml
[proxy.claude_desktop]
address = "127.0.0.1:4598"
api_key = "replace-me"
mlx_serve = "127.0.0.1:11234"
```

### Connect a ChatGPT plan

Run `comradex account plan-login personal` on the machine running Comradex and
authorize ChatGPT plan usage in the browser. Each name identifies its own
registration. Use another name to connect another account or workspace.
`comradex account plan-status personal` shows the account and its permission.
If you granted identity only, run `comradex account plan-login personal --consent`
to request plan usage.

Set `chatgpt_plan = "personal"` in `[proxy.claude_desktop]` to use that
connection. You can configure either backend or both. Catalog entries from
the account's OpenAI model list carry the **ChatGPT plan** label.
Usage is selectable and managed in [ChatGPT Settings → Usage](https://chatgpt.com/settings/usage).
To disconnect the profile, run `comradex account plan-logout personal`.

Comradex authenticates to OpenAI's public Responses API with its own delegated
OAuth grant. Claude Desktop's tool loop sends text, supported images, and
client-side tools with inline schemas through the gateway. The ChatGPT plan
preview has its own model and tool limits, including deferred tool discovery,
hosted tools and request-level output limits. See
[Sign in with ChatGPT](https://developers.openai.com/siwc/token-sharing-open-source/sign-in)
and [plan usage limitations](https://developers.openai.com/siwc/token-sharing-open-source/preview-limitations).

Run `comradex check` against the updated configuration. On macOS with the
managed service, apply the change with `comradex service restart`.

The gateway accepts its key as a Bearer token or in `x-api-key`. Its
`GET /v1/models` response lists chat models for the configured backends. The
gateway checks the MLX-Serve catalog before dispatch and again before releasing a
successful response. Entries advertise 1M context when upstream metadata
reports support. The gateway waits up to 300 seconds for MLX-Serve to send
response headers. Set `mlx_response_timeout_seconds` in
`[proxy.claude_desktop]` to adjust that timeout.

Older `[proxy.claude_desktop.codex]` and `[proxy.claude_desktop.acp]`
sections are ignored and can be deleted. A gateway configured with only
retired routes is disabled. Remove any retired aliases from an explicit
Claude Desktop model list.

## Configure Claude Desktop

Open **Developer → Configure Third-Party Inference…** and select **Gateway**
with **Static API key**. Enter the gateway origin, such as
`http://127.0.0.1:4598`, and provide the dedicated key. Use discovery or enter
the exact alias IDs from the model catalog in the model list. Leave the
regular claude.ai sign-in available through the deployment mode chooser.

Set `inferenceGatewayAutoModeServerChecks` to `false` in the third-party
configuration to use Claude's built-in Auto mode review. The gateway returns an
error for provider-side review requests.

For context windows below Claude Desktop's assumed size, set
`CLAUDE_CODE_MAX_CONTEXT_TOKENS` for that deployment. Verify Code and Cowork
with the chosen models before switching a regular workflow to this profile.

[Claude Desktop gateway setup](https://claude.com/docs/third-party/claude-desktop/gateway) ·
[Claude Desktop deployment modes](https://support.claude.com/en/articles/18466091-plan-identity-and-sign-in) ·
[MLX-Serve Messages API](https://github.com/ddalcu/mlx-serve/blob/main/docs/api.md#post-v1messages-anthropic)
