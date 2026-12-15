# Bazaar Compute DSH Harness Plugin

Run your Bazaar Compute agents on the [DeepSeek Harness (DSH) CLI](https://www.npmjs.com/package/@deepseek-ai/dsh).

## Requirements

- Bazaar Compute (`bcn`)
- Node.js 24+ and DSH CLI installed and configured:

  ```sh
  npm install --global @deepseek-ai/dsh
  ```

## Install

```sh
bcn plugin install open-bazaar/plugin-harness-dsh
```

## Use

Create an agent that uses DSH:

```sh
bcn agent add --name assistant --channel telegram --harness dsh
```

Optional settings:

| Option    | Description                                                                |
| --------- | -------------------------------------------------------------------------- |
| `model`   | Model to use (`provider/model` or bare model name). Uses DSH default.      |
| `effort`  | Reasoning effort level supported by the selected model.                    |
| `api_key` | DeepSeek API key passed as `DEEPSEEK_API_KEY`. Optional if already signed in. |

For example:

```sh
bcn agent edit assistant --set harness.model=deepseek-flash --set harness.effort=high
```

Run `bcn plugin show dsh` to list every option.

## Disabled DSH Tools

The plugin runs `dsh --profile sdk` with a minimal runtime patch that preserves native DSH capabilities (including goals, subagents, skills, MCP servers, and background jobs) while disabling or omitting tools that conflict with BCN's non-interactive, host-managed turn lifecycle:

- **`ask_user_question` (`tool-ask-user`)** — explicitly disabled because agents interact with users asynchronously through BCN channels (`bcc message send`) rather than blocking stdio prompts.
- **`schedule_create`, `schedule_list`, `schedule_view`, `schedule_edit` (`dsh-schedule` / `tool-schedule`)** — not activated because the plugin replaces `sdk-jsonrpc-server` (which provides `sdkSessionActivation`) with its own stdio RPC server (`bcn-dsh-rpc-server`). Durable cross-turn reminders and wakeups are handled by BCN via `bcc reminder`.
- **`tool-jobs`** — remains enabled, configured with `completionDelivery: "quiet"` so background job completions are tracked through BCN rather than injected unexpectedly.
