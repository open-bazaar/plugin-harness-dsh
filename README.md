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
