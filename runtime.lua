-- Implement the public Harness contract with session-owned DSH bridge processes.
local bcn <const> = require "bcn"
local fs <const> = require "bcn.fs"
local approval <const> = require "approval"
local errors <const> = require "errors"
local source_mod <const> = require "source"
local transport <const> = require "transport"
local values <const> = require "values"

local runtime_mod <const> = {}

local EMPTY <const> = values.EMPTY
local PROVIDER <const> = "dsh"
local DEFAULT_TURN_TIMEOUT_MS <const> = 600000
local DEFAULT_STARTUP_TIMEOUT_MS <const> = 60000
local DEFAULT_STARTUP_TIMEOUT_SEC <const> = 60
local DEFAULT_SHUTDOWN_TIMEOUT_MS <const> = 5000
local DEFAULT_SHUTDOWN_TIMEOUT_SEC <const> = 5
local DEFAULT_RECONCILE_TIMEOUT_MS <const> = 60000
local DEFAULT_BACKGROUND_TIMEOUT_MS <const> = 60000
local FORCE_CLOSE_WAIT_MS <const> = 500
local RECONCILE_ATTEMPTS <const> = 2
local WATCH_FILES <const> = { "AGENTS.md" }

local SANDBOX_POLICIES <const> = {
	["workspace-write"] = "workspace-write",
	["danger-full-access"] = "danger-full-access",
}

local COMMAND_TOOLS <const> = {
	bash = true,
	pwsh = true,
}

local function first_word(s)
	local start = bcn.text.first_non_space(s)
	if start == nil then
		return nil
	end
	local stop = bcn.text.first_space(s, start)
	if stop ~= nil then
		return s:sub(start, stop - 1)
	end
	return start == 1 and s or s:sub(start)
end

local function join_instructions(items)
	if not values.is_table(items) or #items == 0 then
		return ""
	end
	return table.concat(items, "\n\n")
end

local function split_mcp_tool(name)
	if not values.starts_with(name, "mcp__") then
		return nil, nil
	end
	local sep = name:find("__", 6, true)
	if sep == nil or sep <= 6 or sep + 2 > #name then
		return nil, nil
	end
	return name:sub(6, sep - 1), name:sub(sep + 2)
end

local function decode_arguments(raw)
	if values.is_table(raw) then
		return raw
	end
	if not values.is_string(raw) or raw == "" then
		return EMPTY
	end
	local ok, decoded = pcall(bcn.json.decode, raw)
	if ok and values.is_table(decoded) then
		return decoded
	end
	return raw
end

local function collect_content_text(content)
	if not values.is_table(content) then
		return nil
	end
	local n <const> = #content
	if n == 0 then
		return nil
	end
	if n == 1 then
		local block <const> = content[1]
		if values.is_table(block) and block.type == "text" and values.is_string(block.text) then
			return block.text
		end
		return nil
	end
	local texts = table.create(n)
	for i = 1, n do
		local block = content[i]
		if values.is_table(block) and block.type == "text" and values.is_string(block.text) then
			texts[#texts + 1] = block.text
		end
	end
	if #texts == 0 then
		return nil
	end
	return table.concat(texts, "\n")
end

local function is_background_command(args, tool_meta)
	if values.is_table(args) and args.run_in_background == true then
		return true
	end
	if values.is_table(tool_meta) then
		local kind <const> = values.opt(tool_meta.kind)
		return kind == "background" or kind == "promoted"
	end
	return false
end

local function build_tool_info(tool_name, args, workspace, result_text, tool_meta)
	if COMMAND_TOOLS[tool_name] and not is_background_command(args, tool_meta) then
		local cmd = values.is_table(args) and values.opt(args.command) or nil
		local cwd = (values.is_table(tool_meta) and values.opt(tool_meta.cwd))
			or (values.is_table(args) and values.opt(args.workdir))
			or workspace
		local exit_code = values.is_table(tool_meta) and values.opt(tool_meta.exitCode) or nil
		local display = (values.is_string(cmd) and first_word(cmd)) or tool_name
		return display, {
			kind = "command",
			command = cmd,
			cwd = cwd,
			exit_code = exit_code,
			output = result_text,
			actions = bcn.json.array({}),
		}
	end
	local server, mcp_tool = split_mcp_tool(tool_name)
	if server ~= nil then
		return server .. "/" .. mcp_tool, {
			kind = "mcp",
			server = server,
			tool = mcp_tool,
			arguments = bcn.json.strip_nulls(args),
			result = result_text,
		}
	end
	if tool_name == "read" and values.is_table(args) then
		local p = values.opt(args.file_path) or values.opt(args.path)
		if values.is_string(p) then
			return tool_name, { kind = "file", action = "read", path = p }
		end
	elseif (tool_name == "write" or tool_name == "edit") and values.is_table(args) then
		local p = values.opt(args.file_path) or values.opt(args.path)
		if values.is_string(p) then
			return tool_name, {
				kind = "change",
				changes = bcn.json.array({ {
					path = p,
					kind = tool_name == "write" and "add" or "update",
				} }),
			}
		end
	elseif (tool_name == "web_search" or tool_name == "web_fetch") and values.is_table(args) then
		return tool_name, {
			kind = "web",
			action = tool_name == "web_search" and "search" or "open",
			query = values.opt(args.query),
			url = values.opt(args.url),
		}
	end
	return tool_name, {
		kind = "other",
		name = tool_name,
		input = bcn.json.strip_nulls(args),
		output = result_text,
	}
end

local function map_usage(u)
	if not values.is_table(u) then
		return nil
	end
	local input = tonumber(values.opt(u.inputTokens))
	local output = tonumber(values.opt(u.outputTokens))
	if input == nil or output == nil then
		return nil
	end
	local cached = tonumber(values.opt(u.cacheReadTokens)) or 0
	local cache_write = values.opt(u.cacheWriteTokens)
	local reasoning = values.opt(u.reasoningTokens)
	local total = tonumber(values.opt(u.totalTokens)) or (input + cached + (tonumber(cache_write) or 0) + output)
	return {
		input_tokens = math.max(0, math.floor(input)),
		cached_input_tokens = math.max(0, math.floor(cached)),
		cache_write_input_tokens = cache_write,
		output_tokens = math.max(0, math.floor(output)),
		reasoning_output_tokens = reasoning,
		total_tokens = math.max(0, math.floor(total)),
	}
end

local function add_usage(acc, last)
	acc.input_tokens = acc.input_tokens + last.input_tokens
	acc.cached_input_tokens = acc.cached_input_tokens + last.cached_input_tokens
	if last.cache_write_input_tokens ~= nil then
		acc.cache_write_input_tokens = (acc.cache_write_input_tokens or 0) + last.cache_write_input_tokens
	end
	acc.output_tokens = acc.output_tokens + last.output_tokens
	if last.reasoning_output_tokens ~= nil then
		acc.reasoning_output_tokens = (acc.reasoning_output_tokens or 0) + last.reasoning_output_tokens
	end
	acc.total_tokens = acc.total_tokens + last.total_tokens
	return {
		input_tokens = acc.input_tokens,
		cached_input_tokens = acc.cached_input_tokens,
		cache_write_input_tokens = acc.cache_write_input_tokens,
		output_tokens = acc.output_tokens,
		reasoning_output_tokens = acc.reasoning_output_tokens,
		total_tokens = acc.total_tokens,
	}
end

local function turn_end_failure(reason_obj, needs_reconciliation)
	if not values.is_table(reason_obj) then
		return {
			reason = "protocol",
			message = "DSH turn/end missing reason",
			needs_reconciliation = true,
		}
	end
	local kind <const> = values.opt(reason_obj.kind)
	if kind == "completed" then
		return nil
	end
	local reconcile <const> = needs_reconciliation == true
	if kind == "error" then
		local err_obj = values.is_table(reason_obj.error) and reason_obj.error or EMPTY
		return {
			reason = "execution",
			message = tostring(values.opt(err_obj.message) or "DSH turn failed"),
			needs_reconciliation = reconcile,
			code = values.opt(err_obj.code),
		}
	end
	if kind == "aborted" then
		return {
			reason = "execution",
			message = "DSH turn was cancelled",
			needs_reconciliation = reconcile,
		}
	end
	return {
		reason = "execution",
		message = "DSH turn ended with reason: " .. tostring(kind),
		needs_reconciliation = reconcile,
	}
end

local TurnStream <const> = {}
TurnStream.__index = TurnStream

local function new_turn_stream(connection, turn, stream_id, timeout_ms, model)
	local stream
	stream = setmetatable({
		connection = connection,
		turn = turn,
		stream_id = stream_id,
		timeout_ms = timeout_ms,
		model = model,
		provider_turn_id = nil,
		turn_started = false,
		finished = false,
		initial_error = nil,
		tool_calls = {},
		wait_state = {},
		is_finished = function()
			return stream.finished
		end,
	}, TurnStream)
	return stream
end

function TurnStream:output(payload, provider_event, occurred_at_ms)
	return {
		session_id = self.turn.session_id,
		turn_id = self.turn.id,
		payload = payload,
		provider = PROVIDER,
		provider_event = provider_event,
		provider_session_id = self.connection.session.provider_thread_id,
		provider_turn_id = self.provider_turn_id,
		occurred_at_ms = occurred_at_ms,
	}
end

function TurnStream:emit(event)
	bcn.send(self.connection.owner.agent_address, "turn_event", self.stream_id, event)
end

function TurnStream:read_event()
	if self.initial_error ~= nil then
		local err = self.initial_error
		self.initial_error = nil
		self.finished = true
		return {
			session_id = self.turn.session_id,
			turn_id = self.turn.id,
			payload = {
				type = "failed",
				event_name = "dsh.turn.start.unknown",
				failure = errors.failure(err, true),
			},
			provider = PROVIDER,
			provider_event = "turn/start",
			provider_session_id = self.connection.session.provider_thread_id,
		}
	end
	if self.model ~= nil then
		local model = self.model
		self.model = nil
		return self:output({ type = "model.updated", model = model }, "turn/start", bcn.now())
	end

	local expected_sid <const> = self.connection.session.provider_thread_id
	local workspace <const> = tostring(self.connection.request.workspace)

	while not self.finished do
		local packet = self.connection.server.events:pop_wait(self.is_finished, self.wait_state)
		if packet == nil then
			return nil
		end
		if packet.__transport_error ~= nil then
			error(packet.__transport_error, 0)
		end
		local params = packet.params
		if values.opt(params.sessionId) == expected_sid then
			local method <const> = packet.method
			local ts = values.opt(params.emittedAtMs) or bcn.now()
			if method == "agent/stream" then
				if self.turn_started then
					local frame = values.is_table(params.frame) and params.frame or EMPTY
					local chunk = values.is_table(frame.chunk) and frame.chunk or EMPTY
					local ctype <const> = values.opt(chunk.type)
					if ctype == "text-delta" and values.is_string(chunk.text) and chunk.text ~= "" then
						return self:output({
							type = "content.delta",
							kind = "agent_message",
							text = chunk.text,
						}, "agent/assistant-stream", ts)
					elseif ctype == "reasoning-delta" and values.is_string(chunk.text) and chunk.text ~= "" then
						return self:output({
							type = "content.delta",
							kind = "reasoning_text",
							text = chunk.text,
						}, "agent/assistant-stream", ts)
					end
				end
			elseif method == "session/event" then
				local ev = values.is_table(params.event) and params.event or EMPTY
				local ev_type <const> = values.opt(ev.type)
				local data = values.is_table(ev.data) and ev.data or EMPTY
				if ev_type == "turn/start" then
					local turn_num = values.opt(data.turn)
					if turn_num ~= nil then
						self.provider_turn_id = tostring(turn_num)
					end
					if not self.turn_started then
						self.turn_started = true
						return self:output({ type = "started", event_name = "dsh.turn.started" }, "turn/start", ts)
					end
				elseif not self.turn_started then
					-- Discard any trailing events belonging to a previously cancelled turn.
				elseif ev_type == "turn/end" then
					-- Keep the BCN turn open until DSH finishes any armed goal rounds or subagent tree work.
				elseif ev_type == "tool/call" then
					local call_id = values.opt(data.callId)
					local tool_name = values.opt(data.name)
					if values.is_string(call_id) and call_id ~= "" and values.is_string(tool_name) and tool_name ~= "" then
						local args = decode_arguments(values.opt(data.arguments))
						self.tool_calls[call_id] = {
							name = tool_name,
							args = args,
							started_at = ts,
						}
						local display, detail = build_tool_info(tool_name, args, workspace, nil, nil)
						return self:output({
							type = "tool.started",
							call = {
								call_id = call_id,
								name = display,
								detail = detail,
							},
						}, "tool/call", ts)
					end
				elseif ev_type == "tool/result" then
					local msg = values.is_table(data.message) and data.message or EMPTY
					local call_id = values.opt(msg.toolCallId)
					if values.is_string(call_id) and call_id ~= "" then
						local saved = self.tool_calls[call_id]
						self.tool_calls[call_id] = nil
						local tool_name = saved ~= nil and saved.name or (values.opt(msg.toolName) or "tool")
						local args = saved ~= nil and saved.args or EMPTY
						local duration_ms = saved ~= nil and saved.started_at ~= nil and math.max(0, ts - saved.started_at) or nil
						local result_text = collect_content_text(msg.content)
						local display, detail = build_tool_info(tool_name, args, workspace, result_text, values.opt(params.toolMeta))
						local call <const> = {
							call_id = call_id,
							name = display,
							duration_ms = duration_ms,
							detail = detail,
						}
						local failed = msg.isError == true
							or (detail.kind == "command" and (detail.exit_code == nil or detail.exit_code ~= 0))
						if failed then
							return self:output({
								type = "tool.failed",
								call = call,
								error_message = result_text,
							}, "tool/result", ts)
						end
						return self:output({
							type = "tool.completed",
							call = call,
						}, "tool/result", ts)
					end
				elseif ev_type == "request/context" then
					local cw = values.opt(data.contextWindow)
					if values.is_int(cw) then
						self.connection.context_window = cw
					end
				elseif ev_type == "request/header" then
					local header = values.is_table(data.header) and data.header or EMPTY
					local cfg = values.is_table(header.config) and header.config or EMPTY
					local prov = values.opt(cfg.provider)
					local mdl = values.opt(cfg.model)
					if values.is_string(mdl) and mdl ~= "" then
						local full = (values.is_string(prov) and prov ~= "") and (prov .. "/" .. mdl) or mdl
						if full ~= self.connection.model then
							self.connection.model = full
							return self:output({ type = "model.updated", model = full }, "request/header", ts)
						end
					end
				elseif ev_type == "assistant/message" then
					local last = map_usage(data.usage)
					if last ~= nil then
						local total = add_usage(self.connection.usage, last)
						return self:output({
							type = "usage.updated",
							total = total,
							last = last,
							model_context_window = self.connection.context_window,
						}, "assistant/message", ts)
					end
				elseif ev_type == "compaction/start" or ev_type == "compaction/end" then
					local cid = values.opt(data.compactionId) or "compaction"
					return self:output({
						type = ev_type == "compaction/start"
							and "context.compaction.started"
							or "context.compaction.completed",
						compaction_id = tostring(cid),
					}, ev_type, ts)
				end
			elseif method == "bridge/turnSettled" then
				if values.opt(params.messageId) == self.turn.id then
					local turn_num = values.opt(params.turn)
					if turn_num ~= nil then
						self.provider_turn_id = tostring(turn_num)
					end
					self.finished = true
					local reason_obj = params.reason
					local failure = turn_end_failure(reason_obj, values.opt(params.needsReconciliation) == true)
					local metadata = {
						reason = values.is_table(reason_obj) and values.opt(reason_obj.kind) or nil,
					}
					if failure == nil then
						return self:output({
							type = "completed",
							event_name = "dsh.turn.completed",
							metadata = metadata,
						}, "turn/end", ts)
					end
					return self:output({
						type = "failed",
						event_name = "dsh.turn.failed",
						failure = failure,
						metadata = metadata,
					}, "turn/end", ts)
				end
			elseif method == "agent/error" then
				local err_obj = values.is_table(params.error) and params.error or EMPTY
				bcn.log.warning("DSH agent/error for session %s: %s",
					tostring(self.turn.session_id), tostring(values.opt(err_obj.message) or "unknown"))
			end
		end
	end
	return nil
end

function TurnStream:next_event()
	if self.finished then
		return nil
	end
	local ok, event = pcall(self.read_event, self)
	if ok then
		return event
	end
	self.finished = true
	local err = event
	local is_protocol = (type(err) == "table" and err.kind == "BridgeError") or (type(err) ~= "table")
	if type(err) ~= "table" or err.kind == nil then
		err = errors.protocol(tostring(err))
	end
	return {
		session_id = self.turn.session_id,
		turn_id = self.turn.id,
		payload = {
			type = "failed",
			event_name = is_protocol and "dsh.turn.protocol.unknown" or "dsh.turn.transport.unknown",
			failure = errors.failure(err, true),
		},
		provider = PROVIDER,
		provider_session_id = self.connection.session.provider_thread_id,
		provider_turn_id = self.provider_turn_id,
	}
end

function TurnStream:start_pump()
	bcn.fork(function()
		pcall(function()
			while not self.finished do
				local ev = self:next_event()
				if ev == nil then
					break
				end
				self:emit(ev)
			end
		end)
		self.finished = true
		pcall(self.emit, self, nil)
	end)
end

local function finish_stream(stream)
	if stream == nil then
		return
	end
	stream.finished = true
	if stream.connection ~= nil and stream.connection.server ~= nil then
		stream.connection.server.events:wake()
	end
end

function TurnStream:close(timeout_ms)
	local should_cancel = not self.finished
		and self.connection.server ~= nil
		and not self.connection.server.exited
		and self.connection.session.provider_thread_id ~= nil
	finish_stream(self)
	if should_cancel then
		local budget <const> = timeout_ms ~= nil and timeout_ms or self.timeout_ms
		local ok <const> = pcall(self.connection.server.request, self.connection.server, "turn/cancel", {
			sessionId = self.connection.session.provider_thread_id,
		}, budget)
		if not ok then
			self.connection.owner:close_connection(self.connection, self.connection.owner.shutdown_timeout_ms)
		elseif self.connection.server ~= nil then
			self.connection.server.events:clear()
		end
	end
end

local Connection <const> = {}
Connection.__index = Connection

local function new_connection(owner, request)
	return setmetatable({
		owner = owner,
		request = request,
		session = { id = request.id, provider_thread_id = nil },
		server = nil,
		source = nil,
		model = nil,
		context_window = nil,
		usage = {
			input_tokens = 0,
			cached_input_tokens = 0,
			cache_write_input_tokens = nil,
			output_tokens = 0,
			reasoning_output_tokens = nil,
			total_tokens = 0,
		},
		stream = nil,
		watcher = nil,
	}, Connection)
end

function Connection:stop_watch()
	local watcher = self.watcher
	self.watcher = nil
	if watcher ~= nil then
		pcall(watcher.close, watcher)
	end
end

function Connection:start_watch()
	self:stop_watch()
	local ok, watcher = pcall(fs.watch, WATCH_FILES)
	if not ok or watcher == nil then
		return
	end
	self.watcher = watcher
	bcn.fork(function()
		while self.watcher == watcher do
			local w_ok, _, kind = pcall(watcher.next, watcher)
			if not w_ok or kind == nil or self.watcher ~= watcher then
				break
			end
			if kind == "change" or kind == "overflow" then
				bcn.send(self.owner.agent_address, "harness_expire", self.session.id)
			end
		end
	end)
end

function Connection:answer(packet)
	local stream = self.stream
	if stream == nil or stream.finished then
		bcn.log.warning("No active turn owns DSH request %s", tostring(packet.id))
		return approval.decline()
	end
	local params = packet.params
	if values.opt(params.sessionId) ~= self.session.provider_thread_id then
		bcn.log.warning("DSH request %s refers to a different session", tostring(packet.id))
		return approval.decline()
	end
	local ok, res = pcall(approval.interact, packet, self.session.id, stream.turn.id,
		self.owner.agent_address, stream.timeout_ms)
	if not ok then
		bcn.log.error("Could not handle DSH request %s: %s", tostring(packet.id), tostring(res))
		return approval.decline()
	end
	return res
end

function Connection:open(deadline)
	local env = values.copy_shallow(self.request.environment)
	if self.owner.api_key ~= nil then
		env.DEEPSEEK_API_KEY = self.owner.api_key
	end
	local startup_deadline <const> = math.min(deadline, bcn.monotonic_ms() + self.owner.startup_timeout_ms)
	if (startup_deadline - bcn.monotonic_ms()) <= 0 then
		error(errors.timeout("DSH bridge startup timed out"), 0)
	end
	self.source = source_mod.new({
		agent_id = self.owner.input.agent_id,
		harness = PROVIDER,
		session_id = self.request.id,
		provider_session_id = self.session.provider_thread_id,
	})
	self.server = transport.start(
		self.request.workspace,
		env,
		function(packet)
			return self:answer(packet)
		end,
		startup_deadline,
		self.source
	)
	self:start_watch()
end

local DshHarness <const> = {}
DshHarness.__index = DshHarness

function runtime_mod.new(input, options)
	options = options or EMPTY
	local startup_sec <const> = tonumber(input.startup_timeout) or DEFAULT_STARTUP_TIMEOUT_SEC
	local shutdown_sec <const> = tonumber(input.shutdown_timeout) or DEFAULT_SHUTDOWN_TIMEOUT_SEC
	local model = values.opt(options.model)
	if model == "" then
		model = nil
	end
	local effort = values.opt(options.effort)
	if effort == "" then
		effort = nil
	end
	local api_key = values.opt(options.api_key)
	if api_key == "" then
		api_key = nil
	end
	local self <const> = setmetatable({
		input = input,
		agent_address = ".agent." .. input.agent_id,
		startup_timeout_ms = values.clamp_timeout_ms(startup_sec * 1000, DEFAULT_STARTUP_TIMEOUT_MS),
		shutdown_timeout_ms = values.clamp_timeout_ms(shutdown_sec * 1000, DEFAULT_SHUTDOWN_TIMEOUT_MS),
		model = model,
		effort = effort,
		api_key = api_key,
		connections = {},
		sessions = {},
		closing = {},
		releasing = {},
	}, DshHarness)
	return self
end

function DshHarness:close_connection(connection, timeout_ms)
	if connection == nil then
		return nil
	end
	connection:stop_watch()
	if connection.server == nil then
		return nil
	end
	self:prune_closing()
	local server <const> = connection.server
	local sid <const> = connection.session.id
	connection.server = nil
	self.closing[#self.closing + 1] = server
	self.releasing[sid] = server
	server:close(timeout_ms, function()
		if self.releasing[sid] == server then
			self.releasing[sid] = nil
		end
		self:prune_closing()
	end)
	return server
end

function DshHarness:prune_closing()
	local closing = self.closing
	local n <const> = #closing
	if n == 0 then
		return
	end
	local write = 0
	for i = 1, n do
		local server = closing[i]
		if not server.close_done then
			write = write + 1
			closing[write] = server
		end
	end
	for i = write + 1, n do
		closing[i] = nil
	end
end

function DshHarness:start_session(request, timeout_ms)
	local budget <const> = values.clamp_timeout_ms(timeout_ms, DEFAULT_TURN_TIMEOUT_MS)
	local deadline <const> = bcn.monotonic_ms() + budget
	self.sessions[request.id] = request
	local previous = self.connections[request.id]
	self.connections[request.id] = nil
	if previous ~= nil then
		finish_stream(previous.stream)
		self:close_connection(previous, self.shutdown_timeout_ms)
	end
	self:prune_closing()

	local connection = new_connection(self, request)
	local ok, err = pcall(function()
		local sandbox <const> = SANDBOX_POLICIES[request.sandbox_policy]
		if sandbox == nil then
			error(errors.protocol("Unsupported sandbox policy: " .. tostring(request.sandbox_policy)), 0)
		end
		connection:open(deadline)
		local remaining <const> = deadline - bcn.monotonic_ms()
		local result <const> = connection.server:request("session/create", {
			cwd = tostring(request.workspace),
			model = self.model ~= nil and self.model or bcn.json.null,
			effort = self.effort ~= nil and self.effort or bcn.json.null,
			instructions = join_instructions(request.instructions),
			sandboxPolicy = sandbox,
			timeoutMs = remaining,
		}, remaining)
		local sid = values.opt(result.sessionId)
		if not values.is_string(sid) or sid == "" then
			error(errors.protocol("DSH session/create missing sessionId"), 0)
		end
		connection.session = {
			id = request.id,
			provider_thread_id = sid,
		}
		connection.model = values.opt(result.model)
		if connection.source ~= nil then
			connection.source.context.provider_session_id = sid
		end
	end)
	if not ok then
		self:close_connection(connection, self.shutdown_timeout_ms)
		return {
			status = "failed",
			failure = errors.failure(err, false),
		}
	end
	self.connections[request.id] = connection
	return {
		status = "confirmed",
		value = connection.session,
	}
end

function DshHarness:start_turn(session, turn, stream_id, timeout_ms)
	local budget <const> = values.clamp_timeout_ms(timeout_ms, DEFAULT_TURN_TIMEOUT_MS)
	local connection = self.connections[session.id]
	if connection == nil or connection.server == nil or connection.server.closed or connection.server.exited then
		return { unavailable = true, message = "The session's DSH bridge has exited" }
	end
	if connection.stream ~= nil and not connection.stream.finished then
		error("The DSH session already owns an active turn", 0)
	end
	connection.server.events:clear()
	local stream = new_turn_stream(connection, turn, stream_id, budget, connection.model or self.model)
	connection.stream = stream
	if connection.source ~= nil then
		connection.source.turn_id = turn.id
	end

	local ok, res = pcall(connection.server.request, connection.server, "turn/start", {
		sessionId = session.provider_thread_id,
		inputText = turn.input_text,
		messageId = turn.id,
	}, budget)
	if not ok then
		stream.initial_error = res
	end

	stream:start_pump()
	return { ok = true }
end

function DshHarness:close_turn(session_id, stream_id, timeout_ms)
	local connection = self.connections[session_id]
	if connection == nil or connection.stream == nil then
		return
	end
	if stream_id ~= nil and connection.stream.stream_id ~= stream_id then
		return
	end
	local budget = timeout_ms ~= nil
		and values.clamp_timeout_ms(timeout_ms, connection.stream.timeout_ms)
		or connection.stream.timeout_ms
	connection.stream:close(budget)
end

function DshHarness:steer_turn(session, turn, input_text, timeout_ms)
	local budget <const> = values.clamp_timeout_ms(timeout_ms, DEFAULT_TURN_TIMEOUT_MS)
	local connection = self.connections[session.id]
	if connection == nil or connection.stream == nil or connection.stream.finished then
		return false
	end
	if connection.stream.turn.id ~= turn.id then
		return false
	end
	local ok, result = pcall(connection.server.request, connection.server, "turn/steer", {
		sessionId = session.provider_thread_id,
		inputText = input_text,
	}, budget)
	return ok and values.is_table(result) and result.accepted == true
end

function DshHarness:reconcile_session(session, _turn, _stream_id, _has_approval, timeout_ms)
	local budget <const> = values.clamp_timeout_ms(timeout_ms, DEFAULT_RECONCILE_TIMEOUT_MS)
	local deadline <const> = bcn.monotonic_ms() + budget
	if values.opt(session.provider_thread_id) == nil then
		return {
			status = "failed",
			failure = {
				reason = "state_mismatch",
				message = "The DSH session has no provider session to reconcile",
				needs_reconciliation = false,
			},
		}
	end
	local connection = self.connections[session.id]
	self.connections[session.id] = nil
	if connection == nil then
		local req = self.sessions[session.id]
		if req == nil then
			return {
				status = "failed",
				failure = {
					reason = "unavailable",
					message = "No session input owns this DSH session",
					needs_reconciliation = false,
				},
			}
		end
		connection = new_connection(self, req)
		connection.session = session
	end

	for attempt = 1, RECONCILE_ATTEMPTS do
		if connection.server ~= nil then
			finish_stream(connection.stream)
			self:close_connection(connection, self.shutdown_timeout_ms)
		end
		local old <const> = self.releasing[session.id]
		if old ~= nil and not old:wait_close(math.min(self.shutdown_timeout_ms, deadline - bcn.monotonic_ms())) then
			old:force_kill()
			old:wait_exit(FORCE_CLOSE_WAIT_MS)
		end
		local open_ok, open_err = pcall(connection.open, connection, deadline)
		if not open_ok then
			local needs_rec = errors.is(open_err, "BridgeUnavailable") or errors.is(open_err, "TimeoutError")
			return {
				status = "failed",
				failure = errors.failure(open_err, needs_rec),
			}
		end

		local ok, outcome = pcall(function()
			local sandbox <const> = SANDBOX_POLICIES[connection.request.sandbox_policy]
			local remaining <const> = deadline - bcn.monotonic_ms()
			local res <const> = connection.server:request("session/resume", {
				sessionId = session.provider_thread_id,
				model = self.model ~= nil and self.model or bcn.json.null,
				effort = self.effort ~= nil and self.effort or bcn.json.null,
				instructions = join_instructions(connection.request.instructions),
				sandboxPolicy = sandbox,
				timeoutMs = remaining,
			}, remaining)
			if values.opt(res.sessionId) ~= session.provider_thread_id then
				error(errors.bridge("DSH resumed a different provider session", "state_mismatch"), 0)
			end
			connection.model = values.opt(res.model) or connection.model
			connection.stream = nil
			self.connections[session.id] = connection
			return {
				status = "confirmed",
				value = {
					session = connection.session,
					has_stream = false,
				},
			}
		end)
		if ok then
			return outcome
		end
		self:close_connection(connection, self.shutdown_timeout_ms)
		if errors.is(outcome, "BridgeUnavailable") or errors.is(outcome, "TimeoutError") then
			bcn.log.warning("DSH recovery attempt %d failed for session %s: %s",
				attempt, tostring(session.id), errors.message(outcome))
			if attempt == RECONCILE_ATTEMPTS or (deadline - bcn.monotonic_ms()) <= 0 then
				return {
					status = "failed",
					failure = errors.failure(outcome, true),
				}
			end
		else
			local err_obj = outcome
			if type(err_obj) ~= "table" or err_obj.kind == nil then
				err_obj = errors.protocol(tostring(err_obj))
			end
			return {
				status = "failed",
				failure = errors.failure(err_obj, false),
			}
		end
	end
end

function DshHarness:has_background_job(session, timeout_ms)
	local connection = self.connections[session.id]
	if connection == nil or connection.server == nil or connection.server.exited then
		return false
	end
	local budget <const> = values.clamp_timeout_ms(timeout_ms, DEFAULT_BACKGROUND_TIMEOUT_MS)
	local ok, result = pcall(connection.server.request, connection.server, "jobs/list", {
		sessionId = session.provider_thread_id,
	}, budget)
	if not ok or not values.is_table(result) then
		return false
	end
	local count = values.opt(result.count)
	return type(count) == "number" and count > 0
end

function DshHarness:stop_session(session, timeout_ms)
	local budget <const> = values.clamp_timeout_ms(timeout_ms, self.shutdown_timeout_ms)
	self.sessions[session.id] = nil
	local connection = self.connections[session.id]
	self.connections[session.id] = nil
	if connection ~= nil then
		finish_stream(connection.stream)
		local server = self:close_connection(connection, budget)
		if server ~= nil and not server:wait_close(budget) then
			bcn.log.warning("DSH session %s cleanup continues in the background", tostring(session.id))
		end
	end
	self:prune_closing()
	return { status = "confirmed", value = session }
end

function DshHarness:close()
	local connections = self.connections
	self.connections = {}
	self.sessions = {}
	for _, connection in pairs(connections) do
		finish_stream(connection.stream)
		self:close_connection(connection, self.shutdown_timeout_ms)
	end
	self:prune_closing()
	local closing = self.closing
	if #closing == 0 then
		return
	end
	-- Detach before yielding so close callbacks -> prune_closing() cannot compact the table mid-iteration.
	self.closing = {}
	local deadline <const> = bcn.monotonic_ms() + self.shutdown_timeout_ms
	for i = 1, #closing do
		local remaining = deadline - bcn.monotonic_ms()
		if remaining <= 0 or not closing[i]:wait_close(remaining) then
			bcn.log.warning("Forcing DSH cleanup at the node shutdown deadline")
			for j = 1, #closing do
				closing[j]:force_kill()
			end
			for j = 1, #closing do
				closing[j]:wait_close(FORCE_CLOSE_WAIT_MS)
			end
			break
		end
	end
end

return runtime_mod
