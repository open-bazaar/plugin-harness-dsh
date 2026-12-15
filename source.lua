-- Publish native DSH bridge JSON-lines traffic through bcn.events when subscribed.
local bcn <const> = require "bcn"
local values <const> = require "values"

local source <const> = {}

local EMPTY <const> = values.EMPTY
local PROVIDER <const> = "dsh"
local EVENT_STDERR <const> = "harness.source.stderr"
local EVENT_CLOSED <const> = "harness.source.closed"

local EVENT_NAMES <const> = {
	sent = "harness.source.sent",
	received = "harness.source.received",
}

local scratch_ctx <const> = {}
local scratch_payload <const> = { provider = PROVIDER }

local function fill_ctx(base)
	for k in pairs(scratch_ctx) do
		scratch_ctx[k] = nil
	end
	for k, v in pairs(base) do
		scratch_ctx[k] = v
	end
	return scratch_ctx
end

local SourceAudit <const> = {}
SourceAudit.__index = SourceAudit

function source.new(context)
	return setmetatable({
		context = context,
		id = bcn.uuid.v7(),
		sequence = 0,
		turn_id = nil,
		requests = { sent = {}, received = {} },
	}, SourceAudit)
end

function SourceAudit:stderr(data)
	if not bcn.events.subscribed(EVENT_STDERR) then
		return
	end
	local ctx = fill_ctx(self.context)
	ctx.turn_id = self.turn_id
	local payload <const> = scratch_payload
	payload.source_id = self.id
	payload.sequence = nil
	payload.direction = nil
	payload.data = data
	payload.occurred_at_ms = nil
	payload.monotonic_ns = nil
	bcn.events.publish(EVENT_STDERR, ctx, payload)
	payload.data = nil
end

local function track_request(self, direction, pkt_id, params, ctx)
	local reply_dir <const> = direction == "sent" and "received" or "sent"
	if not bcn.events.subscribed(EVENT_NAMES[reply_dir]) then
		return nil
	end
	local provider_session_id <const> = values.opt(params.sessionId)
	if provider_session_id ~= nil and self.context.provider_session_id == nil then
		self.context.provider_session_id = provider_session_id
	end
	local saved <const> = values.copy_shallow(ctx)
	saved.turn_id = self.turn_id or saved.turn_id
	saved.provider_session_id = provider_session_id or saved.provider_session_id
	self.requests[reply_dir][pkt_id] = saved
	return saved
end

function SourceAudit:publish(data, direction, packet, known_id, known_method, known_params)
	self.sequence = self.sequence + 1
	local subscribed <const> = bcn.events.subscribed(EVENT_NAMES[direction])
	local pending <const> = self.requests[direction]
	if not subscribed then
		if type(packet) == "table" then
			local pkt_id <const> = known_params == nil and values.opt(packet.id) or known_id
			if pkt_id ~= nil then
				local pkt_method <const> = known_params == nil and values.opt(packet.method) or known_method
				if pkt_method == nil then
					pending[pkt_id] = nil
				else
					local params <const> = known_params or (values.is_table(packet.params) and packet.params or EMPTY)
					track_request(self, direction, pkt_id, params, self.context)
				end
			end
		end
		return
	end
	local occurred_at_ms <const> = bcn.now()
	local observed <const> = bcn.monotonic_ns()
	local ctx = self.context
	if type(packet) == "table" then
		local pkt_id = known_id
		local pkt_method = known_method
		if known_params == nil then
			pkt_id = values.opt(packet.id)
			pkt_method = values.opt(packet.method)
		end
		local params <const> = known_params or (values.is_table(packet.params) and packet.params or EMPTY)
		local result <const> = values.is_table(packet.result) and packet.result or EMPTY
		local provider_session_id <const> = values.opt(params.sessionId) or values.opt(result.sessionId)
		if provider_session_id ~= nil and self.context.provider_session_id == nil then
			self.context.provider_session_id = provider_session_id
		end

		if pkt_method ~= nil and pkt_id ~= nil then
			ctx = track_request(self, direction, pkt_id, params, ctx)
			if ctx == nil then
				ctx = fill_ctx(self.context)
				ctx.turn_id = self.turn_id or ctx.turn_id
				ctx.provider_session_id = provider_session_id or ctx.provider_session_id
			end
		else
			local matched = false
			if pkt_method == nil and pkt_id ~= nil then
				local saved = pending[pkt_id]
				if saved ~= nil then
					pending[pkt_id] = nil
					ctx = saved
					matched = true
				end
			end
			ctx = fill_ctx(ctx)
			if not matched then
				ctx.turn_id = self.turn_id or ctx.turn_id
			end
			ctx.provider_session_id = provider_session_id or ctx.provider_session_id
		end
	end

	local payload <const> = scratch_payload
	payload.source_id = self.id
	payload.sequence = self.sequence
	payload.direction = direction
	payload.data = data
	payload.occurred_at_ms = occurred_at_ms
	payload.monotonic_ns = observed
	bcn.events.publish(EVENT_NAMES[direction], ctx, payload, occurred_at_ms)
	payload.data = nil
end

function SourceAudit:closed(returncode)
	if not bcn.events.subscribed(EVENT_CLOSED) then
		return
	end
	bcn.events.publish(EVENT_CLOSED, self.context, {
		source_id = self.id,
		sequence = self.sequence,
		returncode = returncode,
	})
end

return source
