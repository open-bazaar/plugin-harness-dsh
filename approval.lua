-- Translate DSH bridge approval requests through the public approval contract.
local bcn <const> = require "bcn"
local values <const> = require "values"

local approval <const> = {}

local EMPTY <const> = values.EMPTY
local APPROVAL_METHOD <const> = "approval/request"
local ONCE_SCOPES <const> = { "once" }

local COMMAND_TOOLS <const> = {
	bash = true,
	pwsh = true,
}

function approval.decline()
	return { outcome = "rejected" }
end

local function classify_action(tool_name)
	if COMMAND_TOOLS[tool_name] then
		return "command_execution"
	end
	if values.starts_with(tool_name, "mcp__") then
		return "mcp_tool_approval"
	end
	return tool_name ~= nil and tool_name ~= "" and tool_name or "tool_approval"
end

function approval.interact(packet, session_id, turn_id, agent_address, timeout_ms)
	if values.opt(packet.method) ~= APPROVAL_METHOD then
		bcn.log.warning("Unsupported DSH bridge request: %s", tostring(packet.method))
		return approval.decline()
	end
	local params <const> = values.is_table(packet.params) and packet.params or EMPTY
	local tool_name <const> = values.opt(params.toolName)
	local args = values.opt(params.arguments)
	local details = {
		tool = tool_name,
		callId = values.opt(params.callId),
		reason = values.opt(params.reason),
	}
	if values.is_table(args) then
		local clean_args = bcn.json.strip_nulls(args)
		details.arguments = clean_args
		if COMMAND_TOOLS[tool_name] and values.is_string(clean_args.command) then
			details.command = clean_args.command
		end
	elseif values.is_string(args) and args ~= "" then
		details.arguments = args
	end

	local request <const> = {
		request_id = tostring(packet.id),
		session_id = session_id,
		turn_id = turn_id,
		action = classify_action(tool_name),
		details = details,
		allowed_scopes = bcn.json.array(ONCE_SCOPES),
		created_at_ms = values.opt(params.startedAtMs) or bcn.now(),
	}
	local result <const> = bcn.call(agent_address, "request_approval", request, timeout_ms)
	if values.is_table(result) and result.decision == "approved" then
		return { outcome = "allowed-once" }
	end
	return approval.decline()
end

return approval
