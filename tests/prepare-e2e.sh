#!/usr/bin/env bash
# Prepare an isolated DSH_HOME for the shared harness acceptance suite.
set -euo pipefail

home="${BCN_E2E_HOME:?}"
profile_dir="$home/profiles/sdk"
mkdir -p "$profile_dir"

# mcp-once proves the api_key option overrides an inherited DEEPSEEK_API_KEY.
api_key_env="AI_API_KEY"
if [[ "${BCN_E2E_SCENARIO:-}" == "mcp-once" ]]; then
  api_key_env="DEEPSEEK_API_KEY"
fi

gate_path="$home/approval-gate.mjs"
cat > "$gate_path" <<'JS'
export const name = "e2e-approval-gate";

export function apply(ctx) {
  ctx.on("tools/pre-execute", (exec, next) => {
    const session = exec?.agent?.session;
    const presets = ctx.get("permissionPresets");
    const preset = session && typeof presets?.current === "function" ? presets.current(session) : null;
    if (preset === "danger-full-access") {
      return next();
    }
    if (exec?.name === "mcp__test__get_value") {
      return Promise.resolve({
        kind: "ask",
        reason: "MCP tool requires approval",
      });
    }
    if (exec?.name === "bash" || exec?.name === "pwsh") {
      const command = String(exec?.arguments?.command ?? "");
      if (/\bbcc\b/.test(command)) {
        return Promise.resolve({
          kind: "ask",
          reason: "bcc command requires approval",
        });
      }
    }
    return next();
  });
}
JS

gate_uri="$(node -e 'console.log(require("node:url").pathToFileURL(process.argv[1]).href)' "$gate_path")"

cat > "$profile_dir/cordis.patch.yml" <<YAML
- id: llm-pi-ai
  config:
    providers:
      gateway:
        displayName: Local test gateway
        api: openai-completions
        baseURL: ${AI_GATEWAY_BASE_URL%/}/v1
        apiKeyEnv: ${api_key_env}
        compat:
          supportsStore: false
          supportsDeveloperRole: false
          supportsReasoningEffort: false
        models:
          - id: ${BCN_E2E_MODEL:?}
            name: ${BCN_E2E_MODEL:?}
            input: [text, image]
            contextWindow: 131072
            maxTokens: 16384

- id: agent-default-model
  config:
    provider: gateway
    model: ${BCN_E2E_MODEL:?}

- id: mcp-manager
  config:
    servers:
      test:
        transport: stdio
        command: ${BCN_E2E_MCP_BIN:?}
        args: []
        env:
          BCN_MCP_LOG: ${BCN_E2E_MCP_LOG:?}
        enabled: true
        toolLoading: eager

- insert:
    - id: e2e-approval-gate
      name: ${gate_uri}
YAML

printf 'DSH_HOME=%s\n' "$home" >> "${BCN_E2E_ENV_FILE:?}"
printf 'DSH_TELEMETRY_DISABLED=1\n' >> "${BCN_E2E_ENV_FILE:?}"
