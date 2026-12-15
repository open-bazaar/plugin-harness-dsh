-- Embedded zero-dependency Cordis bridge plugin and workspace overlay management.
local bcn <const> = require "bcn"
local fs <const> = require "bcn.fs"
local errors <const> = require "errors"

local bridge <const> = {}

local OVERLAY_PREFIX <const> = ".bcn-dsh-"
local BRIDGE_FILE <const> = "bridge.mjs"
local PATCH_FILE <const> = "patch.json"

local active_overlays <const> = {}
local overlay_queue <const> = bcn.newqueue()
local shutting_down = false

bridge.SOURCE = [[import { randomUUID } from "node:crypto";
import { createInterface } from "node:readline";

export const name = "bcn-dsh-rpc-server";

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

function trimOption(value) {
  return typeof value === "string" ? value.trim() : "";
}

function resolveRoute(llm, baseRoute, modelOpt, effortOpt) {
  const base = baseRoute && typeof baseRoute === "object" ? { ...baseRoute } : {};
  let route = base;
  if (modelOpt) {
    const slash = modelOpt.indexOf("/");
    let matchedProvider = false;
    if (slash > 0 && slash < modelOpt.length - 1) {
      const provider = modelOpt.slice(0, slash);
      const model = modelOpt.slice(slash + 1);
      const registered = typeof llm?.listProviders === "function"
        ? new Set(llm.listProviders().map((p) => p?.id).filter((id) => typeof id === "string" && id.length > 0))
        : null;
      if (!registered || registered.size === 0 || registered.has(provider)) {
        route = { provider, model };
        matchedProvider = true;
      }
    }
    if (!matchedProvider) {
      route = {
        ...(typeof base.provider === "string" && base.provider ? { provider: base.provider } : {}),
        model: modelOpt,
      };
    }
  }
  if (effortOpt) {
    route.reasoningEffort = effortOpt;
  }
  return { route, explicit: Boolean(modelOpt || effortOpt) };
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
  const activeTurns = new Map();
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

  const agentId = (agent) => agent?.id ?? agent?.session?.header?.id;

  const ownedSessionId = (agent) => {
    const sid = agentId(agent);
    if (sid !== undefined && handles.has(sid)) return sid;
    const subagents = ctx.get("subagents");
    if (agent && typeof subagents?.rootOf === "function") {
      try {
        const rootSid = agentId(subagents.rootOf(agent));
        if (rootSid !== undefined && handles.has(rootSid)) return rootSid;
      } catch {}
    }
    return undefined;
  };

  const awaitMcpSettled = async (timeoutMs) => {
    const mcpManager = ctx.get("mcpManager");
    if (typeof mcpManager?.whenSettled !== "function") return;
    const budget = Number(timeoutMs);
    if (!Number.isFinite(budget) || budget <= 0) return;
    const settleMs = Math.max(1, Math.floor(budget / 2));
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), settleMs);
    try {
      await mcpManager.whenSettled(controller.signal);
    } catch {
      // Return partial server state when a server does not finish connecting within caller budget.
    } finally {
      clearTimeout(timer);
    }
  };

  const isGoalDriverActive = () => {
    if (!ctx.registry || typeof ctx.registry.values !== "function") return false;
    for (const runtime of ctx.registry.values()) {
      if (runtime?.name !== "goal-round-driver") continue;
      for (const fiber of runtime.fibers ?? []) {
        if (fiber?.state === 2) return true;
      }
    }
    return false;
  };

  const isGoalDriving = (agent) => {
    const goals = ctx.get("goals");
    if (typeof goals?.get !== "function") return false;
    const goal = goals.get(agent);
    if (goal === undefined || goal.phase !== "active" || goal.activation !== "armed") {
      return false;
    }
    return isGoalDriverActive();
  };

  const waitForGoalProgress = (agent, active) => new Promise((resolve) => {
    if (active.cancelled || agent.status !== "idle" || !isGoalDriving(agent)) {
      resolve();
      return;
    }
    let done = false;
    const unsubs = [];
    const finish = () => {
      if (done) return;
      done = true;
      if (active.wake === finish) active.wake = null;
      for (const off of unsubs) {
        try { off(); } catch {}
      }
      resolve();
    };
    active.wake = finish;
    unsubs.push(ctx.on("agent/status", ({ agent: subject, status }) => {
      if (subject === agent && status !== "idle") finish();
    }));
    unsubs.push(ctx.on("goal/changed", ({ agent: subject }) => {
      if (subject === agent) finish();
    }));
    unsubs.push(ctx.on("internal/status", (fiber) => {
      if (fiber?.runtime?.name === "goal-round-driver" && fiber.state !== 2) finish();
    }));
    unsubs.push(ctx.on("agent/disposed", ({ agent: subject }) => {
      if (subject === agent) finish();
    }));
    if (active.cancelled || agent.status !== "idle" || !isGoalDriving(agent)) {
      finish();
    }
  });

  const settleTurn = async (sid, agent, active) => {
    const subagents = ctx.get("subagents");
    try {
      while (!active.cancelled && handles.has(sid)) {
        if (typeof agent.whenIdle === "function") {
          await agent.whenIdle();
        }
        if (active.cancelled || !handles.has(sid)) break;
        const idleSeq = agent.session?.seq;
        if (typeof subagents?.waitForTreeWork === "function") {
          const hadChildren = await subagents.waitForTreeWork(agent);
          if (active.cancelled || !handles.has(sid)) break;
          if (hadChildren || agent.status !== "idle" || agent.session?.seq !== idleSeq) {
            continue;
          }
        }
        if (isGoalDriving(agent)) {
          await waitForGoalProgress(agent, active);
          if (active.cancelled || !handles.has(sid)) break;
          if (agent.status !== "idle" || agent.session?.seq !== idleSeq || isGoalDriving(agent)) {
            continue;
          }
        }
        if (agent.status === "idle" && agent.session?.seq === idleSeq) {
          break;
        }
      }
    } catch (error) {
      active.settleFailed = true;
      if (!active.cancelled && active.agentError === undefined
        && (active.endReason === undefined || active.endReason.kind === "completed")) {
        active.endReason = { kind: "error", error: structuredError(error) };
      }
    } finally {
      if (activeTurns.get(sid) === active) {
        activeTurns.delete(sid);
      }
      if (!active.cancelled && handles.has(sid)) {
        let reason;
        if (active.agentError !== undefined) {
          reason = { kind: "error", error: active.agentError.error };
        } else if (active.endReason !== undefined && active.endReason.kind !== "completed") {
          reason = active.endReason;
        } else if (active.goalStopped) {
          reason = { kind: "error", error: { message: "Goal execution stopped before reaching a terminal state." } };
        } else if (active.endReason !== undefined) {
          reason = active.endReason;
        } else {
          reason = { kind: "error", error: { message: "DSH turn ended without a terminal turn/end event" } };
        }
        let needsReconciliation = active.settleFailed === true;
        if (reason.kind !== "completed" && typeof agent.inbox?.remove === "function") {
          for (const id of active.messageIds) {
            try {
              agent.inbox.remove(id);
            } catch {
              needsReconciliation = true;
            }
          }
        }
        writeLine({
          method: "bridge/turnSettled",
          params: {
            sessionId: sid,
            messageId: active.messageId,
            turn: active.turn,
            reason,
            ...(needsReconciliation ? { needsReconciliation: true } : {}),
            emittedAtMs: Date.now(),
          },
        });
      }
    }
  };

  const defaultRoute = () => {
    const defaults = ctx.get("agentDefaultModel");
    return typeof defaults?.currentSelection === "function" ? defaults.currentSelection() : {};
  };

  const selectRoute = async (modelOpt, effortOpt, fallback) => {
    const base = fallback && typeof fallback === "object" ? fallback : defaultRoute();
    const { route, explicit } = resolveRoute(llm, base, modelOpt, effortOpt);
    if (explicit && typeof llm?.resolveCallConfig === "function") {
      await llm.resolveCallConfig(route);
    }
    return route;
  };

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

  // Observe parsed arguments before approval so approval cards carry exact command/arguments.
  ctx.on("tools/pre-execute", (exec, next) => {
    const sid = ownedSessionId(exec?.agent);
    if (sid !== undefined && typeof exec.callId === "string") {
      callArgs.set(exec.callId, exec.arguments);
    }
    return next();
  }, { prepend: true });

  // Route native DSH approval asks (including subagent descendants) to the BCN host over JSON-RPC.
  ctx.on("approval/request", (req, next) => {
    const sid = ownedSessionId(req?.agent);
    if (sid === undefined) {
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
    if (typeof exec?.callId === "string") {
      callArgs.delete(exec.callId);
    }
    const sid = agentId(exec?.agent);
    if (sid === undefined || !handles.has(sid) || typeof exec?.callId !== "string") return;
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
    if (event?.type === "tool/result") {
      const callId = event.data?.message?.toolCallId;
      if (typeof callId === "string") {
        callArgs.delete(callId);
      }
    }
    const sid = session?.header?.id;
    if (sid === undefined || !handles.has(sid)) return;
    const active = activeTurns.get(sid);
    if (active !== undefined) {
      if (event?.type === "turn/start") {
        active.turn = event.data?.turn ?? active.turn;
        active.endReason = undefined;
        active.goalStopped = false;
      } else if (event?.type === "turn/end") {
        active.endReason = event.data?.reason;
        if (active.agentError !== undefined && (event.seq ?? 0) >= active.agentError.atOffset) {
          active.agentError = undefined;
        }
      }
    }
    let toolMeta;
    if (event?.type === "tool/result") {
      const callId = event.data?.message?.toolCallId;
      if (typeof callId === "string") {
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

  ctx.on("goal/activation-changed", (change) => {
    const sid = change?.sessionId ?? agentId(change?.agent);
    if (sid === undefined || !handles.has(sid)) return;
    const active = activeTurns.get(sid);
    if (active === undefined) return;
    const agent = handles.get(sid)?.agent;
    const activation = change?.goal?.activation;
    if (activation === "disarmed" && agent && ctx.get("goals")?.get(agent)?.phase === "active") {
      active.goalStopped = true;
    } else if (activation === "armed") {
      active.goalStopped = false;
    }
    if (typeof active.wake === "function") {
      active.wake();
    }
  });

  ctx.on("agent/error", ({ agent, turn, step, error }) => {
    const sid = agentId(agent);
    if (sid === undefined || !handles.has(sid)) return;
    const errObj = structuredError(error);
    const active = activeTurns.get(sid);
    if (active !== undefined) {
      if (turn !== undefined) active.turn = turn;
      active.agentError = { error: errObj, atOffset: agent.session?.seq ?? 0 };
    }
    writeLine({
      method: "agent/error",
      params: { sessionId: sid, turn, step, error: errObj, emittedAtMs: Date.now() },
    });
  });

  const commands = {
    async inspect(params) {
      await awaitMcpSettled(params?.timeoutMs);
      const mcpManager = ctx.get("mcpManager");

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
      await awaitMcpSettled(params?.timeoutMs);
      const route = await selectRoute(trimOption(params?.model), trimOption(params?.effort));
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
      if (params?.sandboxPolicy) {
        applySandboxPolicy(agent.session, params.sandboxPolicy);
      }
      return {
        sessionId: sid,
        model: formatModel(agent.model?.current?.() ?? route),
      };
    },

    async ["session/resume"](params) {
      await awaitMcpSettled(params?.timeoutMs);
      const fallback = defaultRoute();
      const modelOpt = trimOption(params?.model);
      const effortOpt = trimOption(params?.effort);
      const handle = await agents.resume({
        resumeSessionId: params.sessionId,
        agentOptions: fallback,
        setup: async (agentCtx, agent) => {
          configureSession(agentCtx, params ?? {});
          if (modelOpt || effortOpt) {
            const base = agent.model?.current?.() ?? fallback;
            const route = await selectRoute(modelOpt, effortOpt, base);
            if (typeof agent.model?.select === "function" && route.provider && route.model) {
              agent.model.select(route);
            }
          }
        },
      });
      const { agent } = handle;
      const sid = agentId(agent);
      handles.set(sid, handle);
      if (params?.sandboxPolicy) {
        applySandboxPolicy(agent.session, params.sandboxPolicy);
      }
      return {
        sessionId: sid,
        status: agent.status,
        model: formatModel(agent.model?.current?.() ?? fallback),
      };
    },

    ["turn/start"](params) {
      const { agent } = owned(params.sessionId);
      const prev = activeTurns.get(params.sessionId);
      if (prev !== undefined) {
        prev.cancelled = true;
        prev.wake?.();
      }
      const messageId = typeof params.messageId === "string" && params.messageId ? params.messageId : randomUUID();
      const active = {
        messageId,
        messageIds: [messageId],
        turn: null,
        endReason: undefined,
        agentError: undefined,
        goalStopped: false,
        cancelled: false,
        wake: null,
      };
      activeTurns.set(params.sessionId, active);
      const message = Object.freeze({
        id: messageId,
        role: "user",
        content: Object.freeze([{ type: "text", text: String(params.inputText ?? "") }]),
        source: Object.freeze({ kind: "user" }),
      });
      agent.followup(message);
      void settleTurn(params.sessionId, agent, active);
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
      const active = activeTurns.get(params.sessionId);
      if (active !== undefined) {
        active.messageIds.push(messageId);
      }
      return { accepted: true, messageId };
    },

    async ["turn/cancel"](params) {
      const { agent } = owned(params.sessionId);
      const active = activeTurns.get(params.sessionId);
      if (active !== undefined) {
        active.cancelled = true;
        active.wake?.();
        activeTurns.delete(params.sessionId);
      }
      const goals = ctx.get("goals");
      if (typeof goals?.get === "function" && typeof goals?.disarm === "function") {
        const goal = goals.get(agent);
        if (goal?.activation === "armed") {
          try { goals.disarm(agent); } catch {}
        }
      }
      const subagents = ctx.get("subagents");
      const removeIds = new Set(active?.messageIds ?? []);
      const isDescendant = (candidate) => {
        if (candidate === agent || typeof subagents?.rootOf !== "function") return false;
        try {
          return subagents.rootOf(candidate) === agent;
        } catch {
          return false;
        }
      };
      const cancelDescendants = () => {
        let cancelledAny = false;
        if (typeof agents?.list === "function" && typeof subagents?.rootOf === "function") {
          for (const candidate of agents.list()) {
            if (!isDescendant(candidate)) continue;
            if (candidate.status !== "idle") {
              try {
                candidate.cancel({ kind: "parent" }, { keepInbox: false });
                cancelledAny = true;
              } catch {}
            }
          }
        }
        return cancelledAny;
      };
      const removeQueued = (id) => {
        if (typeof agent.inbox?.remove !== "function") return;
        try { agent.inbox.remove(id); } catch {}
      };
      const dropInternalNotice = (message) => {
        const kind = message?.source?.kind;
        if (kind === "subagent-settled" || kind === "agent" || kind === "goal") {
          if (typeof message.id === "string") {
            removeIds.add(message.id);
            removeQueued(message.id);
          }
        }
      };
      const clearPendingNotices = () => {
        for (const id of removeIds) removeQueued(id);
        for (const queue of [agent.inbox?.nextTurn, agent.inbox?.nextStep]) {
          if (!Array.isArray(queue)) continue;
          for (const message of [...queue]) {
            dropInternalNotice(message);
          }
        }
      };
      const unsubs = [];
      unsubs.push(ctx.on("agent/created", ({ agent: child }) => {
        if (isDescendant(child)) {
          try { child.cancel({ kind: "parent" }, { keepInbox: false }); } catch {}
        }
      }));
      unsubs.push(ctx.on("agent/inbox/inserted", ({ agent: target, message }) => {
        if (target === agent) {
          dropInternalNotice(message);
        }
      }));
      try {
        if (agent.status !== "idle") {
          agent.cancel({ kind: "user" }, { keepInbox: true });
          clearPendingNotices();
          cancelDescendants();
          if (typeof agent.whenIdle === "function") {
            try { await agent.whenIdle(); } catch {}
          }
        }
        clearPendingNotices();
        const drainLoop = async () => {
          while (true) {
            const cancelledAny = cancelDescendants();
            clearPendingNotices();
            const hadWork = typeof subagents?.waitForTreeWork === "function"
              ? await subagents.waitForTreeWork(agent)
              : false;
            clearPendingNotices();
            if (!cancelledAny && !hadWork) break;
          }
        };
        if (typeof subagents?.waitForTreeWork === "function" && typeof agent.runMaintenance === "function") {
          while (true) {
            while (agent.status !== "idle") {
              agent.cancel({ kind: "user" }, { keepInbox: true });
              clearPendingNotices();
              if (typeof agent.whenIdle === "function") {
                try { await agent.whenIdle(); } catch {}
              }
            }
            try {
              await agent.runMaintenance(drainLoop);
              break;
            } catch {
              if (agent.status === "idle") {
                await drainLoop();
                break;
              }
            }
          }
        } else {
          await drainLoop();
          if (typeof agent.whenIdle === "function") {
            try { await agent.whenIdle(); } catch {}
          }
        }
      } finally {
        for (const off of unsubs) {
          try { off(); } catch {}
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
      for (const active of activeTurns.values()) {
        active.cancelled = true;
        active.wake?.();
      }
      activeTurns.clear();
      for (const finish of pendingApprovals.values()) {
        finish("cancelled");
      }
      pendingApprovals.clear();
      callArgs.clear();
      callMeta.clear();
      const activeHandles = [...handles.values()];
      handles.clear();
      const subagents = ctx.get("subagents");
      if (typeof subagents?.drainDescendants === "function" && activeHandles.length > 0) {
        try { await subagents.drainDescendants(activeHandles.map((h) => h.agent)); } catch {}
      }
      await Promise.allSettled(activeHandles.map((handle) => handle.dispose()));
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
    for (const active of activeTurns.values()) {
      active.cancelled = true;
      active.wake?.();
    }
    activeTurns.clear();
    for (const finish of pendingApprovals.values()) {
      finish("cancelled");
    }
    pendingApprovals.clear();
    input.close();
  });

  writeLine({ method: "bridge/ready", params: {} });
}
]]

function bridge.is_shutting_down()
	return shutting_down
end

function bridge.mark_shutting_down()
	shutting_down = true
end

local function remove_path(path)
	local ok, err = pcall(fs.remove, path)
	return ok or errors.io_code(err) == "not_found"
end

local function remove_overlay_locked(overlay)
	if overlay == nil or overlay.removed then
		return
	end
	local done = true
	if overlay.wrote_patch then
		done = remove_path(overlay.patch_abs) and done
	end
	if overlay.wrote_bridge then
		done = remove_path(overlay.bridge_abs) and done
		done = remove_path(overlay.dir_abs) and done
	end
	if done then
		overlay.removed = true
		active_overlays[overlay] = nil
	end
end

function bridge.remove_overlay(overlay)
	if overlay == nil or overlay.removed then
		return
	end
	overlay_queue(remove_overlay_locked, overlay)
end

local function cleanup_all_locked()
	local pending = {}
	for overlay in pairs(active_overlays) do
		pending[#pending + 1] = overlay
	end
	for i = 1, #pending do
		remove_overlay_locked(pending[i])
	end
end

function bridge.cleanup_overlays()
	shutting_down = true
	overlay_queue(cleanup_all_locked)
end

local PATCH_INSERT_ENTRY <const> = { id = "bcn-dsh-rpc-server", name = "" }
local PATCH_ITEMS <const> = {
	{ id = "sdk-jsonrpc-server", disabled = true },
	{ id = "tool-ask-user", disabled = true },
	{ id = "tool-jobs", config = { completionDelivery = "quiet" } },
	{ insert = { PATCH_INSERT_ENTRY } },
}

local function write_overlay_locked(overlay, bridge_uri)
	if shutting_down then
		overlay.removed = true
		active_overlays[overlay] = nil
		error(errors.unavailable("DSH plugin is shutting down"), 0)
	end
	local ok, err = pcall(function()
		overlay.wrote_bridge = true
		fs.write(overlay.bridge_abs, bridge.SOURCE)
		if shutting_down then
			error(errors.unavailable("DSH plugin is shutting down"), 0)
		end
		PATCH_INSERT_ENTRY.name = bridge_uri
		local patch <const> = bcn.json.encode(PATCH_ITEMS)
		overlay.wrote_patch = true
		fs.write(overlay.patch_abs, patch)
		if shutting_down then
			error(errors.unavailable("DSH plugin is shutting down"), 0)
		end
	end)
	if not ok then
		remove_overlay_locked(overlay)
		error(err, 0)
	end
	return overlay
end

function bridge.write_overlay(workspace)
	if shutting_down then
		error(errors.unavailable("DSH plugin is shutting down"), 0)
	end
	local dir_rel <const> = OVERLAY_PREFIX .. bcn.random_token(9)
	local dir_abs <const> = bcn.path.join(workspace, dir_rel)
	local bridge_abs <const> = bcn.path.join(dir_abs, BRIDGE_FILE)
	local patch_abs <const> = bcn.path.join(dir_abs, PATCH_FILE)
	local bridge_uri <const> = bcn.path.to_file_uri(bridge_abs)

	local overlay <const> = {
		dir_abs = dir_abs,
		bridge_abs = bridge_abs,
		patch_abs = patch_abs,
		wrote_bridge = false,
		wrote_patch = false,
		removed = false,
	}
	-- Register ownership before the first yielding write so shutdown cleans it up even mid-write.
	active_overlays[overlay] = true
	return overlay_queue(write_overlay_locked, overlay, bridge_uri)
end

return bridge
