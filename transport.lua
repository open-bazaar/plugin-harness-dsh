-- Own a DSH bridge process over JSON-lines stdio and clean up its workspace overlay.
local bcn <const> = require "bcn"
local process <const> = require "bcn.process"
local bridge <const> = require "bridge"
local errors <const> = require "errors"
local values <const> = require "values"

local transport <const> = {}

local EMPTY <const> = values.EMPTY
local FORCE_CLOSE_WAIT_MS <const> = 500
local DISPOSE_TIMEOUT_MS <const> = 2000
local JSONRPC_INTERNAL_ERROR <const> = -32603

local active_servers <const> = {}

local EventQueue <const> = {}
EventQueue.__index = EventQueue

local function new_event_queue()
	return setmetatable({
		head = 1,
		tail = 0,
		waiter = nil,
	}, EventQueue)
end

function EventQueue:wake()
	local w = self.waiter
	if w ~= nil and w.waiting then
		w.waiting = false
		self.waiter = nil
		bcn.wakeup(w.co)
	end
end

function EventQueue:push(item)
	local tail <const> = self.tail + 1
	self.tail = tail
	self[tail] = item
	self:wake()
end

function EventQueue:clear()
	local err_item = nil
	for i = self.head, self.tail do
		local item = self[i]
		self[i] = nil
		if err_item == nil and type(item) == "table" and item.__transport_error ~= nil then
			err_item = item
		end
	end
	if err_item ~= nil then
		self[1] = err_item
		self.head, self.tail = 1, 1
	else
		self.head, self.tail = 1, 0
	end
end

function EventQueue:pop_wait(stop_fn, state)
	while true do
		if stop_fn() then
			return nil
		end
		if self.head <= self.tail then
			local head <const> = self.head
			local item = self[head]
			self[head] = nil
			if head == self.tail then
				self.head, self.tail = 1, 0
			else
				self.head = head + 1
			end
			return item
		end
		state.co = coroutine.running()
		state.waiting = true
		self.waiter = state
		if state.waiting and self.head > self.tail and not stop_fn() then
			bcn.wait(state.co)
		end
		if self.waiter == state then
			self.waiter = nil
		end
		state.waiting = false
	end
end

local BridgeServer <const> = {}
BridgeServer.__index = BridgeServer

local function remaining_ms(deadline)
	return deadline - bcn.monotonic_ms()
end

function transport.start(workspace, environment, handler, deadline, source)
	if bridge.is_shutting_down() then
		error(errors.unavailable("DSH plugin is shutting down"), 0)
	end
	if remaining_ms(deadline) <= 0 then
		error(errors.timeout("DSH bridge startup timed out"), 0)
	end
	local ok_ov, overlay = pcall(bridge.write_overlay, workspace)
	if not ok_ov then
		if errors.is(overlay, "BridgeUnavailable") then
			error(overlay, 0)
		end
		error(errors.os_error(errors.message(overlay), errors.io_code(overlay)), 0)
	end
	if bridge.is_shutting_down() then
		bridge.remove_overlay(overlay)
		error(errors.unavailable("DSH plugin is shutting down"), 0)
	end
	if remaining_ms(deadline) <= 0 then
		bridge.remove_overlay(overlay)
		error(errors.timeout("DSH bridge startup timed out"), 0)
	end
	local ok, proc = pcall(process.spawn, {
		command = "dsh",
		args = { "--profile", "sdk", "--patch", overlay.patch_abs },
		dir = workspace,
		env = environment or EMPTY,
		trim_newline = true,
	})
	if not ok then
		bridge.remove_overlay(overlay)
		error(errors.os_error(errors.message(proc), errors.io_code(proc)), 0)
	end
	if bridge.is_shutting_down() then
		pcall(proc.kill, proc)
		bridge.remove_overlay(overlay)
		error(errors.unavailable("DSH plugin is shutting down"), 0)
	end
	local self <const> = setmetatable({
		proc = proc,
		overlay = overlay,
		handler = handler,
		source = source,
		pending = {},
		requests = {},
		stderr_last = nil,
		events = new_event_queue(),
		sequence = 0,
		write_queue = bcn.newqueue(),
		ready = false,
		ready_err = nil,
		ready_waiter = nil,
		exit_code = nil,
		exited = false,
		exit_waiters = {},
		reader_done = false,
		errors_done = false,
		io_waiters = {},
		error = nil,
		closed = false,
		stdin_closed = false,
		close_started = false,
		close_done = false,
		close_waiters = {},
		on_close_done = nil,
		source_closed = false,
	}, BridgeServer)
	active_servers[self] = true

	bcn.fork(function()
		self:read_loop()
	end)
	bcn.fork(function()
		self:read_errors_loop()
	end)
	bcn.fork(function()
		self:watch_loop()
	end)

	local wait_budget <const> = remaining_ms(deadline)
	local ready_ok, ready_err = pcall(self.wait_ready, self, wait_budget)
	if not ready_ok then
		-- Remove the overlay immediately and terminate the child asynchronously so caller deadline is respected.
		self:abort_async()
		error(ready_err, 0)
	end
	if bridge.is_shutting_down() then
		self:force_kill()
		self:wait_exit(FORCE_CLOSE_WAIT_MS)
		self:finish_close()
		error(errors.unavailable("DSH plugin is shutting down"), 0)
	end
	return self
end

function transport.shutdown()
	bridge.mark_shutting_down()
	local servers = {}
	for srv in pairs(active_servers) do
		servers[#servers + 1] = srv
	end
	for i = 1, #servers do
		servers[i]:force_kill()
	end
	for i = 1, #servers do
		servers[i]:wait_exit(FORCE_CLOSE_WAIT_MS)
		active_servers[servers[i]] = nil
	end
	bridge.cleanup_overlays()
end

function BridgeServer:wake_ready(err)
	if self.ready or self.ready_err ~= nil then
		return
	end
	if err ~= nil then
		self.ready_err = err
	else
		self.ready = true
	end
	local w = self.ready_waiter
	if w ~= nil and w.waiting then
		w.waiting = false
		self.ready_waiter = nil
		bcn.wakeup(w.co)
	end
end

function BridgeServer:wait_ready(timeout_ms)
	if self.ready then
		return
	end
	if self.ready_err ~= nil then
		error(self.ready_err, 0)
	end
	if self.error ~= nil then
		error(self.error, 0)
	end
	if timeout_ms <= 0 then
		error(errors.timeout("DSH bridge startup timed out"), 0)
	end
	local co <const> = coroutine.running()
	local state <const> = { co = co, waiting = true }
	self.ready_waiter = state
	if not self.ready and self.ready_err == nil and self.error == nil then
		bcn.sleep(timeout_ms, co)
	end
	state.waiting = false
	if self.ready_waiter == state then
		self.ready_waiter = nil
	end
	if self.ready then
		return
	end
	if self.ready_err ~= nil then
		error(self.ready_err, 0)
	end
	if self.error ~= nil then
		error(self.error, 0)
	end
	error(errors.timeout("DSH bridge startup timed out"), 0)
end

function BridgeServer:wake_io_waiters()
	if self.reader_done and self.errors_done and #self.io_waiters > 0 then
		local waiters = self.io_waiters
		self.io_waiters = {}
		for i = 1, #waiters do
			bcn.wakeup(waiters[i])
		end
	end
end

function BridgeServer:fail(err)
	if self.error ~= nil then
		return
	end
	self.error = err
	self:wake_ready(err)
	for _, waiter in pairs(self.pending) do
		if not waiter.done then
			waiter.done = true
			waiter.ok = false
			waiter.err = err
			if waiter.waiting then
				waiter.waiting = false
				bcn.wakeup(waiter.co)
			end
		end
	end
	self.events:push({ __transport_error = err })
end

local function write_locked(self, packet, allow_closed)
	if self.error ~= nil then
		error(self.error, 0)
	end
	if self.exited or (self.closed and not allow_closed) then
		error(errors.unavailable("DSH bridge is no longer running"), 0)
	end
	local data <const> = bcn.json.encode(packet)
	local ok, err = pcall(self.proc.write_line, self.proc, data)
	if ok then
		if self.source ~= nil and not self.source_closed then
			self.source:publish(data, "sent", packet)
		end
		return
	end
	local msg = "DSH bridge exited (" .. tostring(self.exit_code) .. ")"
	local tail = self.stderr_last
	if tail ~= nil and tail ~= "" then
		msg = msg .. ": " .. tail
	elseif err ~= nil then
		msg = msg .. ": " .. errors.message(err)
	end
	error(errors.unavailable(msg, self.exit_code or errors.io_code(err)), 0)
end

function BridgeServer:write(packet, allow_closed)
	if self.error ~= nil then
		error(self.error, 0)
	end
	if self.exited or (self.closed and not allow_closed) then
		error(errors.unavailable("DSH bridge is no longer running"), 0)
	end
	return self.write_queue(write_locked, self, packet, allow_closed)
end

local function send_request(self, method, params, timeout_ms, allow_closed)
	if timeout_ms <= 0 then
		error(errors.timeout("DSH request timed out: " .. tostring(method)), 0)
	end
	local deadline <const> = bcn.monotonic_ms() + timeout_ms
	self.sequence = self.sequence + 1
	local id <const> = self.sequence
	local waiter <const> = {
		co = coroutine.running(),
		waiting = false,
		done = false,
		ok = false,
		value = nil,
		err = nil,
	}
	self.pending[id] = waiter
	local write_ok, write_err = pcall(self.write, self, { id = id, method = method, params = params }, allow_closed)
	if not write_ok then
		self.pending[id] = nil
		error(write_err, 0)
	end
	if not waiter.done then
		local remaining <const> = deadline - bcn.monotonic_ms()
		if remaining > 0 then
			waiter.waiting = true
			bcn.sleep(remaining, waiter.co)
			waiter.waiting = false
		end
		if not waiter.done then
			waiter.done = true
			waiter.ok = false
			waiter.err = errors.timeout("DSH request timed out: " .. tostring(method))
		end
	end
	self.pending[id] = nil
	if not waiter.ok then
		error(waiter.err, 0)
	end
	if not values.is_table(waiter.value) then
		error(errors.protocol("DSH response result must be an object"), 0)
	end
	return waiter.value
end

function BridgeServer:request(method, params, timeout_ms)
	return send_request(self, method, params, timeout_ms, false)
end

function BridgeServer:answer(packet, id, state)
	local ok, response = pcall(function()
		local handled_ok, res = pcall(self.handler, packet)
		if handled_ok then
			return { id = id, result = res }
		end
		bcn.log.error("Rejecting DSH request %s: %s", tostring(id), tostring(res))
		return {
			id = id,
			error = {
				code = JSONRPC_INTERNAL_ERROR,
				message = errors.message(res),
			},
		}
	end)
	if state.cancelled or self.closed then
		if self.requests[id] == state then
			self.requests[id] = nil
		end
		return
	end
	if ok and response ~= nil then
		local write_ok, write_err = pcall(self.write, self, response)
		if not write_ok then
			bcn.log.error("Could not send response to DSH request %s: %s",
				tostring(id), tostring(write_err))
		end
	end
	if self.requests[id] == state then
		self.requests[id] = nil
	end
end

local function validate_packet(raw)
	if not values.is_table(raw) then
		return nil, nil, nil, "DSH JSON-RPC packet must be an object"
	end
	local id = values.opt(raw.id)
	if id ~= nil and not values.is_int(id) and not values.is_string(id) then
		return nil, nil, nil, "DSH packet id must be an integer or string"
	end
	local method = values.opt(raw.method)
	if method ~= nil and not values.is_string(method) then
		return nil, nil, nil, "DSH packet method must be a string"
	end
	local params = values.opt(raw.params)
	if params == nil then
		params = EMPTY
	elseif not values.is_table(params) then
		return nil, nil, nil, "DSH packet params must be an object"
	end
	raw.params = params
	return id, method, params, nil
end

function BridgeServer:read_loop()
	local ok, err = pcall(function()
		while true do
			local data = self.proc:read_line()
			if data == nil then
				break
			end
			-- Ignore non-JSON lines written before our Cordis bridge owns stdout.
			if not self.ready and data:byte(1) ~= 123 then
				if bcn.log.enabled("debug") then
					bcn.log.debug("DSH startup stdout: %s", data)
				end
			else
				local dec_ok, decoded = pcall(bcn.json.decode, data)
				if not dec_ok then
					if self.source ~= nil and not self.source_closed then
						self.source:publish(data, "received", nil)
					end
					error(errors.protocol("Invalid DSH JSON: " .. tostring(decoded)), 0)
				end
				local id, method, params, val_err = validate_packet(decoded)
				if val_err ~= nil then
					if self.source ~= nil and not self.source_closed then
						self.source:publish(data, "received", nil)
					end
					error(errors.protocol(val_err), 0)
				end
				if self.source ~= nil and not self.source_closed then
					self.source:publish(data, "received", decoded, id, method, params)
				end
				if method == "bridge/ready" then
					self:wake_ready(nil)
				elseif method == "bridge/startupError" then
					local msg = values.opt(params.message) or "DSH bridge failed to start"
					self:wake_ready(errors.bridge(tostring(msg), "unavailable"))
				elseif method ~= nil then
					if not self.closed then
						if id ~= nil then
							if self.requests[id] == nil then
								local state <const> = { cancelled = false }
								self.requests[id] = state
								bcn.fork(function()
									self:answer(decoded, id, state)
								end)
							end
						else
							self.events:push(decoded)
						end
					end
				elseif values.is_int(id) then
					local waiter = self.pending[id]
					if waiter ~= nil and not waiter.done then
						waiter.done = true
						local err_val = values.opt(decoded.error)
						if err_val ~= nil then
							local err_tbl = values.is_table(err_val) and err_val or EMPTY
							local msg = tostring(values.opt(err_tbl.message) or "DSH request failed")
							waiter.ok = false
							waiter.err = errors.bridge(msg, "execution", values.opt(err_tbl.code))
						else
							waiter.ok = true
							waiter.value = values.opt(decoded.result)
						end
						if waiter.waiting then
							waiter.waiting = false
							bcn.wakeup(waiter.co)
						end
					end
				end
			end
		end
	end)
	if not ok then
		local fail_err = err
		if type(fail_err) ~= "table" or fail_err.kind == nil then
			fail_err = errors.protocol(tostring(fail_err))
		end
		self:fail(fail_err)
		if not self.exited then
			pcall(self.proc.kill, self.proc)
		end
	end
	self.reader_done = true
	self:wake_io_waiters()
end

function BridgeServer:read_errors_loop()
	pcall(function()
		while true do
			local line = self.proc:read_error_line()
			if line == nil then
				break
			end
			self.stderr_last = line
			if bcn.log.enabled("debug") then
				bcn.log.debug("DSH bridge stderr: %s", line)
			end
			if self.source ~= nil and not self.source_closed then
				self.source:stderr(line)
			end
		end
	end)
	self.errors_done = true
	self:wake_io_waiters()
end

function BridgeServer:close_source(code)
	if self.source ~= nil and not self.source_closed then
		self.source_closed = true
		pcall(self.source.closed, self.source, code)
	end
end

function BridgeServer:watch_loop()
	local ok, code = pcall(self.proc.wait, self.proc)
	if not ok then
		code = -1
	end
	while not (self.reader_done and self.errors_done) do
		local co <const> = coroutine.running()
		self.io_waiters[#self.io_waiters + 1] = co
		bcn.wait(co)
	end
	self.exit_code = code
	self.exited = true
	active_servers[self] = nil
	bridge.remove_overlay(self.overlay)
	if #self.exit_waiters > 0 then
		local waiters = self.exit_waiters
		self.exit_waiters = {}
		for i = 1, #waiters do
			local w = waiters[i]
			if w.waiting then
				w.waiting = false
				bcn.wakeup(w.co)
			end
		end
	end
	self:close_source(code)
	local msg = "DSH bridge exited (" .. tostring(code) .. ")"
	local tail = self.stderr_last
	if tail ~= nil and tail ~= "" then
		msg = msg .. ": " .. tail
	end
	self:fail(errors.unavailable(msg, code))
end

function BridgeServer:wait_exit(timeout_ms)
	if self.exited or timeout_ms <= 0 then
		return self.exited
	end
	local co <const> = coroutine.running()
	local state <const> = { co = co, waiting = true }
	self.exit_waiters[#self.exit_waiters + 1] = state
	if not self.exited then
		bcn.sleep(timeout_ms, co)
	end
	state.waiting = false
	return self.exited
end

function BridgeServer:close_stdin()
	if not self.stdin_closed then
		self.stdin_closed = true
		pcall(self.proc.close_stdin, self.proc)
	end
end

function BridgeServer:force_kill()
	self.closed = true
	self.stdin_closed = true
	if not self.exited then
		pcall(self.proc.kill, self.proc)
	end
	bridge.remove_overlay(self.overlay)
end

function BridgeServer:finish_close()
	active_servers[self] = nil
	bridge.remove_overlay(self.overlay)
	self:fail(errors.unavailable("DSH bridge was closed"))
	self:close_source(self.exit_code)
	self.close_done = true
	local cb = self.on_close_done
	self.on_close_done = nil
	if cb ~= nil then
		pcall(cb, self)
	end
	local waiters = self.close_waiters
	self.close_waiters = {}
	for i = 1, #waiters do
		local w = waiters[i]
		if w.waiting then
			w.waiting = false
			bcn.wakeup(w.co)
		end
	end
end

function BridgeServer:abort_async()
	self.closed = true
	self.stdin_closed = true
	for _, state in pairs(self.requests) do
		state.cancelled = true
	end
	self.requests = {}
	bridge.remove_overlay(self.overlay)
	if not self.close_started then
		self.close_started = true
		bcn.fork(function()
			if not self.exited then
				pcall(self.proc.kill, self.proc)
			end
			self:wait_exit(FORCE_CLOSE_WAIT_MS)
			self:finish_close()
		end)
	end
end

function BridgeServer:wait_close(wait_ms)
	if self.close_done then
		return true
	end
	if wait_ms ~= nil and wait_ms <= 0 then
		return false
	end
	local co <const> = coroutine.running()
	local state <const> = { co = co, waiting = true }
	self.close_waiters[#self.close_waiters + 1] = state
	if not self.close_done then
		if wait_ms ~= nil then
			bcn.sleep(wait_ms, co)
		else
			bcn.wait(co)
		end
	end
	state.waiting = false
	return self.close_done
end

function BridgeServer:close(timeout_ms, wait, on_done)
	if on_done ~= nil then
		if self.close_done then
			pcall(on_done, self)
		else
			self.on_close_done = on_done
		end
	end
	local should_dispose = not self.closed and self.ready and not self.exited and self.error == nil
	self.closed = true
	for _, state in pairs(self.requests) do
		state.cancelled = true
	end
	self.requests = {}
	local budget <const> = timeout_ms
	if not self.close_started then
		self.close_started = true
		bcn.fork(function()
			pcall(function()
				local started <const> = bcn.monotonic_ms()
				if should_dispose then
					local dispose_ms <const> = math.min(DISPOSE_TIMEOUT_MS, math.max(200, budget // 2))
					pcall(send_request, self, "dispose", EMPTY, dispose_ms, true)
				end
				self:close_stdin()
				local elapsed = bcn.monotonic_ms() - started
				local graceful = math.max(100, ((budget - elapsed) * 3) // 5)
				if not self:wait_exit(graceful) then
					if not self.exited then
						pcall(self.proc.kill, self.proc)
					end
					local remaining = budget - (bcn.monotonic_ms() - started)
					if remaining > 0 then
						self:wait_exit(remaining)
					end
				end
				if not self.exited then
					pcall(self.proc.kill, self.proc)
					self:wait_exit(FORCE_CLOSE_WAIT_MS)
				end
			end)
			self:finish_close()
		end)
	end
	if wait ~= false then
		return self:wait_close(budget)
	end
	return self.close_done
end

return transport
