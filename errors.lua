-- Structured DSH error types and HarnessFailure classification.
local errors <const> = {}

local DEFAULT_MESSAGE <const> = "DSH error"
local DEFAULT_TIMEOUT_MESSAGE <const> = "DSH request timed out"
local DEFAULT_PROTOCOL_MESSAGE <const> = "DSH protocol error"
local DEFAULT_OS_MESSAGE <const> = "DSH OS error"

local error_mt <const> = {
	__tostring = function(e)
		return e.message or e.kind or DEFAULT_MESSAGE
	end,
}

local function make(kind, message, reason, code)
	return setmetatable({
		kind = kind,
		message = tostring(message or kind),
		reason = reason,
		code = code,
	}, error_mt)
end

function errors.bridge(message, reason, code)
	return make("BridgeError", message, reason or "execution", code)
end

function errors.unavailable(message, code)
	return make("BridgeUnavailable", message, "connection_lost", code)
end

function errors.timeout(message)
	return make("TimeoutError", message or DEFAULT_TIMEOUT_MESSAGE, "timeout", nil)
end

function errors.protocol(message)
	return make("BridgeError", message or DEFAULT_PROTOCOL_MESSAGE, "protocol", nil)
end

function errors.os_error(message, code)
	return make("OSError", message or DEFAULT_OS_MESSAGE, "unavailable", code)
end

function errors.is(err, kind)
	return type(err) == "table" and err.kind == kind
end

function errors.io_code(err)
	if type(err) == "table" and type(err.code) == "string" and err.code ~= "" then
		return err.code
	end
	return nil
end

function errors.message(err)
	if type(err) == "table" and type(err.message) == "string" and err.message ~= "" then
		return err.message
	end
	local s = tostring(err)
	return s ~= "" and s or DEFAULT_MESSAGE
end

function errors.failure(err, needs_reconciliation)
	local reason = "internal"
	local code = nil
	local message = errors.message(err)
	if type(err) == "table" then
		if err.kind == "BridgeUnavailable" then
			reason = "connection_lost"
			code = err.code
		elseif err.kind == "BridgeError" then
			reason = err.reason or "execution"
			code = err.code
		elseif err.kind == "TimeoutError" then
			reason = "timeout"
		elseif err.kind == "OSError" then
			reason = "unavailable"
			code = err.code
		elseif type(err.reason) == "string" then
			reason = err.reason
			code = err.code
		end
	end
	return {
		reason = reason,
		message = message,
		needs_reconciliation = (needs_reconciliation == true) and (reason ~= "execution"),
		code = code,
	}
end

return errors
