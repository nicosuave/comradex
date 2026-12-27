# Comradex Remote Agents Antigravity Plugin

Connects Antigravity to a remote Comradex MCP server (`[proxy.remote_agents]`) over Streamable HTTP with OAuth.

## Install

From a checkout of this repository:

```sh
agy plugin install plugins/antigravity-remote
```

Because this plugin declares the `COMRADEX_MCP_URL` variable, it starts disabled. Open the plugin in Antigravity's Customizations page, set `COMRADEX_MCP_URL` to your endpoint (for example `https://agents.example.com/mcp`), enable the plugin, and approve the OAuth prompt with your remote-agents owner key.
