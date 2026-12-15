-- Embedded zero-dependency Cordis bridge plugin and workspace overlay management.
local bcn <const> = require "bcn"
local fs <const> = require "bcn.fs"

local bridge <const> = {}

local OVERLAY_PREFIX <const> = ".bcn-dsh-"
local BRIDGE_FILE <const> = "bridge.mjs"
local PATCH_FILE <const> = "patch.json"

bridge.SOURCE = [[import { randomUUID } from "node:crypto";
import { readFile } from "node:fs/promises";
import { createInterface } from "node:readline";

export const name = "bcn-dsh-bridge";

const SUPPORTED_IMAGE_TYPES = new Set([
  "image/png",
  "image/jpeg",
  "image/gif",
  "image/webp",
]);

const FORWARDED_EVENTS = new Set([
  "turn/start",
  "turn/end",
  "tool/call",
  "tool/result",
  "assistant/message",
  "request/context",
  "request/header",
  "compaction/start",
  "compaction/end",
]);

function writeLine(value) {
  process.stdout.write(JSON.stringify(value) + "\n");
}

function errorMessage(error) {
  if (error instanceof Error && error.message) return error.message;
  return String(error);
}

function structuredError(error) {
  if (error === null || typeof error !== "object") {
    return { message: String(error) };
  }
  const out = { message: errorMessage(error) };
  if (typeof error.name === "string" && error.name) out.name = error.name;
  if (typeof error.code === "string" || typeof error.code === "number") out.code = error.code;
  if (typeof error.status === "number") out.status = error.status;
  return out;
}

function formatModel(route) {
  if (!route || typeof route.model !== "string" || !route.model) return null;
  if (typeof route.provider === "string" && route.provider) {
    return route.provider + "/" + route.model;
  }
  return route.model;
}

function parseModelOption(raw, defaults, registeredProviders) {
  const base = defaults && typeof defaults === "object" ? { ...defaults } : {};
  if (typeof raw !== "string" || !raw.trim()) return { route: base, explicit: {} };
  const trimmed = raw.trim();
  const slash = trimmed.indexOf("/");
  if (slash > 0 && slash < trimmed.length - 1) {
    const provider = trimmed.slice(0, slash);
    const model = trimmed.slice(slash + 1);
    if (!registeredProviders || registeredProviders.size === 0 || registeredProviders.has(provider)) {
      return { route: { provider, model }, explicit: { provider, model } };
    }
  }
  return { route: { ...base, model: trimmed }, explicit: { model: trimmed } };
}

export function apply(ctx) {
  const loader = ctx.get("loader");
  if (typeof loader?.await !== "function") {
    writeLine({
      method: "bridge/startupError",
      params: { message: "DSH loader.await() is unavailable" },
    });
    return;
  }
  void (async () => {
    try {
      await loader.await();
      const mcpManager = ctx.get("mcpManager");
      if (typeof mcpManager?.whenSettled === "function") {
        const controller = new AbortController();
        const timer = setTimeout(() => controller.abort(), 5000);
        try {
          await mcpManager.whenSettled(controller.signal);
        } catch {} finally {
          clearTimeout(timer);
        }
      }
      boot(ctx);
    } catch (error) {
      writeLine({
        method: "bridge/startupError",
        params: { message: errorMessage(error) },
      });
    }
  })();
}

function boot(ctx) {
  const agents = ctx.get("agents");
  const persistence = ctx.get("sessionPersistence");
  const llm = ctx.get("llm");
  const jobs = ctx.get("jobs");
  const handles = new Map();
  const routes = new WeakMap();
  const callArgs = new Map();
  const callMeta = new Map();
  const pendingApprovals = new Map();
  let serverSeq = 0;

  const owned = (sessionId) => {
    const handle = handles.get(sessionId);
    if (handle === undefined) {
      throw new Error("Unknown DSH session: " + String(sessionId));
    }
    return handle;
  };

  const defaultRoute = () => {
    const defaults = ctx.get("agentDefaultModel");
    return typeof defaults?.currentSelection === "function" ? defaults.currentSelection() : {};
  };

  const resolveRoute = async (modelOpt, effortOpt, fallback) => {
    const registered = typeof llm?.listProviders === "function"
      ? new Set(llm.listProviders().map((p) => p?.id).filter((id) => typeof id === "string" && id.length > 0))
      : null;
    const { route, explicit } = parseModelOption(modelOpt, fallback ?? defaultRoute(), registered);
    if (typeof effortOpt === "string" && effortOpt.trim()) {
      route.reasoningEffort = effortOpt.trim();
      explicit.reasoningEffort = route.reasoningEffort;
    }
    if ((explicit.provider !== undefined || explicit.model !== undefined || explicit.reasoningEffort !== undefined) && typeof llm?.resolveCallConfig === "function") {
      await llm.resolveCallConfig(route);
    }
    return { route, explicit };
  };

  const agentId = (agent) => agent?.id ?? agent?.session?.header?.id;

  const configureSession = (agentCtx, params) => {
    const text = typeof params.instructions === "string" ? params.instructions.trim() : "";
    if (!text) return;
    const prompt = agentCtx?.systemPrompt;
    if (typeof prompt?.section !== "function") return;
    const baseOrder = typeof prompt.getSectionOrder === "function"
      ? prompt.getSectionOrder("DEPLOYMENT_PERSONA_SUFFIX") + 1
      : 1000;
    prompt.section({
      name: "bcn:instructions",
      order: baseOrder,
      text,
      interpolate: false,
    });
  };

  const applySandboxPolicy = (session, sandboxPolicy) => {
    if (sandboxPolicy !== "workspace-write" && sandboxPolicy !== "danger-full-access") {
      throw new Error("Unsupported sandbox policy: " + String(sandboxPolicy));
    }
    const presets = ctx.get("permissionPresets");
    if (typeof presets?.set === "function") {
      presets.set(session, sandboxPolicy);
      return;
    }
    session.append("sandbox/mode", { mode: sandboxPolicy });
    session.append("approval/policy", { policy: sandboxPolicy === "danger-full-access" ? "never" : "ask" });
  };

  const modelSupportsImages = async (agent) => {
    const route = agent.model?.current?.() ?? routes.get(agent);
    const attachments = ctx.get("attachments");
    if (!route?.provider || !route.model || typeof attachments?.saveImages !== "function" || typeof llm?.resolveModelInfo !== "function") {
      return false;
    }
    try {
      const info = await llm.resolveModelInfo(route.provider, route.model);
      return Array.isArray(info?.input) && info.input.includes("image");
    } catch {
      return false;
    }
  };

  // Observe parsed arguments before approval so approval cards carry exact command/arguments.
  ctx.on("tools/pre-execute", (exec, next) => {
    const sid = agentId(exec?.agent);
    if (sid !== undefined && handles.has(sid) && typeof exec.callId === "string") {
      callArgs.set(exec.callId, exec.arguments);
    }
    return next();
  }, { prepend: true });

  // Route native DSH approval asks to the BCN host over JSON-RPC.
  ctx.on("approval/request", (req, next) => {
    const sid = agentId(req?.agent);
    if (sid === undefined || !handles.has(sid)) {
      return next();
    }
    if (req.signal?.aborted) {
      return Promise.resolve("cancelled");
    }
    serverSeq += 1;
    const id = "approval-" + String(serverSeq);
    const args = typeof req.callId === "string" ? callArgs.get(req.callId) : undefined;
    return new Promise((resolve) => {
      let settled = false;
      const finish = (outcome) => {
        if (settled) return;
        settled = true;
        pendingApprovals.delete(id);
        req.signal?.removeEventListener("abort", onAbort);
        resolve(outcome);
      };
      const onAbort = () => finish("cancelled");
      req.signal?.addEventListener("abort", onAbort, { once: true });
      pendingApprovals.set(id, finish);
      writeLine({
        id,
        method: "approval/request",
        params: {
          sessionId: sid,
          toolName: req.toolName,
          callId: req.callId ?? null,
          reason: req.reason ?? null,
          arguments: args ?? null,
          startedAtMs: Date.now(),
        },
      });
    });
  });

  ctx.on("tools/result", (exec, result) => {
    const sid = agentId(exec?.agent);
    if (sid === undefined || !handles.has(sid) || typeof exec.callId !== "string") return;
    const val = result?.value;
    if (val && typeof val === "object") {
      const meta = {};
      if (typeof val.kind === "string" && val.kind) meta.kind = val.kind;
      if (typeof val.exitCode === "number") meta.exitCode = val.exitCode;
      if (typeof val.cwd === "string" && val.cwd) meta.cwd = val.cwd;
      if (meta.kind !== undefined || meta.exitCode !== undefined || meta.cwd !== undefined) {
        callMeta.set(exec.callId, meta);
      }
    }
  });

  ctx.on("session/event", (session, event) => {
    const sid = session?.header?.id;
    if (sid === undefined || !handles.has(sid)) return;
    let toolMeta;
    if (event?.type === "tool/result") {
      const callId = event.data?.message?.toolCallId;
      if (typeof callId === "string") {
        callArgs.delete(callId);
        toolMeta = callMeta.get(callId);
        callMeta.delete(callId);
      }
    }
    if (!FORWARDED_EVENTS.has(event?.type)) return;
    writeLine({
      method: "session/event",
      params: {
        sessionId: sid,
        event,
        ...(toolMeta !== undefined ? { toolMeta } : {}),
        emittedAtMs: Date.now(),
      },
    });
  });

  ctx.on("agent/assistant-stream", ({ agent, frame }) => {
    const sid = agentId(agent);
    if (sid === undefined || !handles.has(sid)) return;
    const kind = frame?.chunk?.type;
    if (kind !== "text-delta" && kind !== "reasoning-delta") return;
    writeLine({
      method: "agent/stream",
      params: { sessionId: sid, frame, emittedAtMs: Date.now() },
    });
  });

  ctx.on("agent/error", ({ agent, turn, step, error }) => {
    const sid = agentId(agent);
    if (sid === undefined || !handles.has(sid)) return;
    writeLine({
      method: "agent/error",
      params: { sessionId: sid, turn, step, error: structuredError(error), emittedAtMs: Date.now() },
    });
  });

  const commands = {
    async inspect(params) {
      const mcpManager = ctx.get("mcpManager");
      if (typeof mcpManager?.whenSettled === "function") {
        const settleMs = Math.min(Math.max(1000, Math.floor((params?.timeoutMs ?? 15000) / 2)), 15000);
        const controller = new AbortController();
        const timer = setTimeout(() => controller.abort(), settleMs);
        try {
          await mcpManager.whenSettled(controller.signal);
        } catch {
          // Return partial server state when a server times out on startup.
        } finally {
          clearTimeout(timer);
        }
      }

      const selected = defaultRoute();
      const models = [];
      if (typeof llm?.listProviders === "function" && typeof llm?.listModels === "function") {
        for (const provider of llm.listProviders()) {
          try {
            const listed = await llm.listModels(provider.id);
            for (const model of listed) {
              let resolved = null;
              if (typeof llm.resolveModelInfo === "function") {
                try { resolved = await llm.resolveModelInfo(provider.id, model.id); } catch {}
              }
              const reasoning = resolved?.reasoning;
              const efforts = Array.isArray(reasoning?.efforts)
                ? reasoning.efforts.map((e) => e?.id).filter((id) => typeof id === "string" && id.length > 0)
                : [];
              models.push({
                id: provider.id + "/" + model.id,
                name: typeof model.name === "string" && model.name ? model.name : model.id,
                efforts,
                defaultEffort: typeof reasoning?.defaultEffort === "string" ? reasoning.defaultEffort : null,
                isDefault: selected?.provider === provider.id && selected?.model === model.id,
              });
            }
          } catch {
            // Unauthenticated or failing providers contribute no selectable models.
          }
        }
      }

      const skills = [];
      const skillsSvc = ctx.get("skills");
      if (typeof skillsSvc?.snapshot === "function") {
        try {
          const snap = await skillsSvc.snapshot({ cwd: params?.cwd });
          for (const item of snap?.skills ?? []) {
            skills.push({
              name: item.name,
              description: item.description ?? "",
              source: item.source ?? "system",
            });
          }
        } catch {}
      }

      const mcpServers = [];
      const toolsSvc = ctx.get("tools");
      const allTools = typeof toolsSvc?.getAll === "function" ? toolsSvc.getAll() : [];
      if (typeof mcpManager?.list === "function") {
        for (const entry of mcpManager.list()) {
          const prefix = "mcp__" + entry.name + "__";
          const serverTools = [];
          for (const tool of allTools) {
            if (typeof tool?.name === "string" && tool.name.startsWith(prefix)) {
              serverTools.push({
                name: tool.name.slice(prefix.length),
                description: typeof tool.description === "string" ? tool.description : null,
                inputSchema: tool.inputSchema ?? tool.parameters ?? null,
              });
            }
          }
          serverTools.sort((a, b) => a.name.localeCompare(b.name));
          mcpServers.push({
            name: entry.name,
            status: entry.status ?? null,
            tools: serverTools,
          });
        }
      }

      return { models, skills, mcpServers };
    },

    async ["session/create"](params) {
      const { route } = await resolveRoute(params?.model, params?.effort);
      const fsSvc = ctx.get("fs");
      let cwd = params?.cwd;
      if (typeof cwd === "string" && cwd && typeof fsSvc?.resolve === "function" && typeof fsSvc?.processPath === "function") {
        try {
          cwd = fsSvc.processPath(await fsSvc.resolve(cwd));
        } catch {}
      }
      const handle = await agents.create({
        sessionId: typeof params?.sessionId === "string" && params.sessionId ? params.sessionId : randomUUID(),
        meta: cwd ? { cwd } : {},
        agentOptions: route,
        setup: (agentCtx) => configureSession(agentCtx, params ?? {}),
      });
      const { agent } = handle;
      const sid = agentId(agent);
      handles.set(sid, handle);
      routes.set(agent, route);
      if (params?.sandboxPolicy) {
        applySandboxPolicy(agent.session, params.sandboxPolicy);
      }
      return {
        sessionId: sid,
        model: formatModel(agent.model?.current?.() ?? route),
      };
    },

    async ["session/resume"](params) {
      let savedRoute;
      if (typeof persistence?.open === "function") {
        try {
          const stored = await persistence.open(params.sessionId, "read");
          try {
            const log = await stored.read();
            const last = log.events.findLast((ev) => ev.type === "request/header");
            const cfg = last?.data?.header?.config;
            if (cfg?.provider && cfg?.model) {
              savedRoute = {
                provider: cfg.provider,
                model: cfg.model,
                ...(cfg.reasoningEffort ? { reasoningEffort: cfg.reasoningEffort } : {}),
              };
            }
          } finally {
            await stored.close();
          }
        } catch {}
      }
      const { route, explicit } = await resolveRoute(params?.model, params?.effort, savedRoute);
      const handle = await agents.resume({
        resumeSessionId: params.sessionId,
        agentOptions: route,
        setup: (agentCtx) => configureSession(agentCtx, params ?? {}),
      });
      const { agent } = handle;
      if ((explicit.provider !== undefined || explicit.model !== undefined || explicit.reasoningEffort !== undefined) && typeof agent.model?.select === "function") {
        agent.model.select(route);
      }
      const sid = agentId(agent);
      handles.set(sid, handle);
      routes.set(agent, route);
      if (params?.sandboxPolicy) {
        applySandboxPolicy(agent.session, params.sandboxPolicy);
      }
      return {
        sessionId: sid,
        status: agent.status,
        model: formatModel(agent.model?.current?.() ?? route),
      };
    },

    async ["turn/start"](params) {
      const { agent } = owned(params.sessionId);
      const content = [{ type: "text", text: String(params.inputText ?? "") }];
      const atts = Array.isArray(params.attachments) ? params.attachments : [];
      if (atts.length > 0) {
        const canImage = await modelSupportsImages(agent);
        const store = ctx.get("attachments");
        for (const att of atts) {
          const mt = typeof att?.mediaType === "string" ? att.mediaType : "";
          if (canImage && SUPPORTED_IMAGE_TYPES.has(mt) && typeof att?.path === "string") {
            try {
              const data = await readFile(att.path);
              const refs = await store.saveImages([{ data, mediaType: mt }]);
              if (refs.length === 1) {
                content.push({ type: "image", attachment: refs[0] });
                continue;
              }
            } catch {}
          }
          if (typeof att?.path === "string" && att.path) {
            content.push({ type: "text", text: "Attached file: " + att.path });
          }
        }
      }
      const messageId = typeof params.messageId === "string" && params.messageId ? params.messageId : randomUUID();
      const message = Object.freeze({
        id: messageId,
        role: "user",
        content: Object.freeze(content),
        source: Object.freeze({ kind: "user" }),
      });
      agent.followup(message);
      return { messageId };
    },

    ["turn/steer"](params) {
      const { agent } = owned(params.sessionId);
      if (agent.status === "idle") {
        return { accepted: false };
      }
      const messageId = randomUUID();
      const message = Object.freeze({
        id: messageId,
        role: "user",
        content: Object.freeze([{ type: "text", text: String(params.inputText ?? "") }]),
        source: Object.freeze({ kind: "user" }),
      });
      agent.steer(message);
      return { accepted: true, messageId };
    },

    async ["turn/cancel"](params) {
      const { agent } = owned(params.sessionId);
      if (agent.status !== "idle") {
        agent.cancel({ kind: "user" }, { keepInbox: false });
        if (typeof agent.whenIdle === "function") {
          const waitMs = Math.min(Math.max(500, Number(params?.timeoutMs) || 5000), 15000);
          let timer;
          try {
            await Promise.race([
              agent.whenIdle(),
              new Promise((resolve) => { timer = setTimeout(resolve, waitMs); }),
            ]);
          } catch {} finally {
            if (timer !== undefined) clearTimeout(timer);
          }
        }
      }
      return {};
    },

    ["jobs/list"](params) {
      const { agent } = owned(params.sessionId);
      if (typeof jobs?.list !== "function") {
        return { count: 0, jobs: [] };
      }
      const running = jobs.list(agentId(agent)).filter((job) => job && job.status === "running");
      return {
        count: running.length,
        jobs: running.map((job) => ({ id: job.id, kind: job.kind, label: job.label })),
      };
    },

    async dispose() {
      for (const finish of pendingApprovals.values()) {
        finish("cancelled");
      }
      pendingApprovals.clear();
      callArgs.clear();
      callMeta.clear();
      const active = [...handles.values()];
      handles.clear();
      await Promise.allSettled(active.map((handle) => handle.dispose()));
      if (typeof persistence?.flush === "function") {
        try { await persistence.flush(); } catch {}
      }
      return {};
    },
  };

  const input = createInterface({ input: process.stdin, crlfDelay: Infinity });
  input.on("line", (line) => {
    void receive(line);
  });

  async function receive(line) {
    let packet;
    try {
      packet = JSON.parse(line);
    } catch {
      return;
    }
    if (packet === null || typeof packet !== "object") return;
    // Handle responses to bridge-initiated approval requests.
    if (typeof packet.method !== "string") {
      if (typeof packet.id === "string") {
        const finish = pendingApprovals.get(packet.id);
        if (finish !== undefined) {
          const outcome = packet.result?.outcome;
          finish(outcome === "allowed-once" ? "allowed-once" : "rejected");
        }
      }
      return;
    }
    if (packet.id === undefined || !Object.hasOwn(commands, packet.method)) {
      if (packet.id !== undefined) {
        writeLine({
          id: packet.id,
          error: { code: -32601, message: "Unknown bridge method: " + String(packet.method) },
        });
      }
      return;
    }
    try {
      const result = await commands[packet.method](packet.params ?? {});
      writeLine({ id: packet.id, result });
    } catch (error) {
      writeLine({ id: packet.id, error: structuredError(error) });
    }
  }

  ctx.effect(() => () => {
    for (const finish of pendingApprovals.values()) {
      finish("cancelled");
    }
    pendingApprovals.clear();
    input.close();
  });

  writeLine({ method: "bridge/ready", params: {} });
}
]]

function bridge.remove_overlay(overlay)
	if overlay == nil or overlay.removed then
		return
	end
	overlay.removed = true
	pcall(fs.remove, overlay.patch_abs)
	pcall(fs.remove, overlay.bridge_abs)
	pcall(fs.remove, overlay.dir_abs)
end

function bridge.write_overlay(workspace)
	local dir_rel <const> = OVERLAY_PREFIX .. bcn.random_token(9)
	local dir_abs <const> = bcn.path.clean(bcn.path.join(workspace, dir_rel))
	local bridge_abs <const> = bcn.path.clean(bcn.path.join(dir_abs, BRIDGE_FILE))
	local patch_abs <const> = bcn.path.clean(bcn.path.join(dir_abs, PATCH_FILE))
	local bridge_uri <const> = bcn.path.to_file_uri(bridge_abs)

	local overlay <const> = {
		dir_abs = dir_abs,
		bridge_abs = bridge_abs,
		patch_abs = patch_abs,
		removed = false,
	}

	local ok, err = pcall(function()
		fs.write(bridge_abs, bridge.SOURCE)
		local patch <const> = bcn.json.encode({
			{ id = "sdk-jsonrpc-server", disabled = true },
			{ id = "schedule", disabled = true },
			{ id = "tool-schedule", disabled = true },
			{ id = "tool-ask-user", disabled = true },
			{ id = "present", disabled = true },
			{ id = "action-cards", disabled = true },
			{ id = "creation-recommendations", disabled = true },
			{ id = "plugin-recommendations", disabled = true },
			{ insert = { { id = "bcn-dsh-bridge", name = bridge_uri } } },
		})
		fs.write(patch_abs, patch)
	end)
	if not ok then
		bridge.remove_overlay(overlay)
		error(err, 0)
	end
	return overlay
end

return bridge
