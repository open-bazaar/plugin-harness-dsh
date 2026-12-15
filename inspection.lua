-- Query DSH metadata (CLI version, models, skills, MCP servers) without creating
-- an agent session or turn.
local bcn <const> = require "bcn"
local process <const> = require "bcn.process"
local approval <const> = require "approval"
local errors <const> = require "errors"
local transport <const> = require "transport"
local values <const> = require "values"

local inspection <const> = {}

local EMPTY <const> = values.EMPTY
local DEFAULT_INSPECT_TIMEOUT_MS <const> = 60000
local CLOSE_TIMEOUT_MS <const> = 5000
local VERSION_ARGS <const> = { "--version" }

local SKILL_SOURCES <const> = {
	["project-dsh"] = "workspace",
	["project-agents"] = "workspace",
	["user-dsh"] = "personal",
	["user-agents"] = "personal",
}

local function map_mcp_status(status)
	if not values.is_table(status) then
		return nil, nil
	end
	local state <const> = values.opt(status.state)
	if state == "connected" then
		return "connected", nil
	elseif state == "connecting" or state == "reconnecting" then
		return "connecting", nil
	elseif state == "disabled" then
		return "disabled", nil
	elseif state == "waiting-authorization" or state == "waiting-credentials" then
		local reason = values.opt(status.lastError) or state
		return { kind = "failed", reason = tostring(reason) }, "signed_out"
	elseif state == "failed" then
		local reason = values.opt(status.lastError) or values.opt(status.reason) or "failed"
		return { kind = "failed", reason = tostring(reason) }, nil
	end
	return nil, nil
end

local function run_version(workspace, budget)
	if budget <= 0 then
		return false, nil, "dsh --version timed out"
	end
	local ok, res = pcall(process.run, {
		command = "dsh",
		args = VERSION_ARGS,
		dir = workspace,
		env = EMPTY,
		timeout_ms = budget,
	})
	if not ok then
		if errors.io_code(res) == "timeout" then
			return false, nil, "dsh --version timed out"
		end
		return false, nil, errors.message(res)
	end
	local stdout <const> = bcn.text.trim(res.stdout)
	local stderr <const> = bcn.text.trim(res.stderr)
	if res.code ~= 0 or stdout == "" then
		return false, nil, stderr ~= "" and stderr or ("dsh --version exited (" .. tostring(res.code) .. ")")
	end
	local lines <const> = bcn.text.splitlines(stdout)
	local first = #lines > 0 and bcn.text.trim(lines[1]) or stdout
	local last_space = bcn.text.last_space_end(first)
	local version = last_space == nil and first or first:sub(last_space)
	return true, version, nil
end

function inspection.inspect(workspace, timeout_ms)
	local budget <const> = values.clamp_timeout_ms(timeout_ms, DEFAULT_INSPECT_TIMEOUT_MS)
	local deadline <const> = bcn.monotonic_ms() + budget
	local ok_ver, version, ver_err = run_version(workspace, budget)
	if not ok_ver then
		return {
			available = false,
			version = nil,
			models = bcn.json.array({}),
			skills = bcn.json.array({}),
			mcp_servers = bcn.json.array({}),
			error = ver_err,
		}
	end

	local server = nil
	local models = {}
	local skills = {}
	local servers = {}

	local ok, err = pcall(function()
		local remaining = deadline - bcn.monotonic_ms()
		if remaining <= 0 then
			error(errors.timeout("DSH inspect timed out"), 0)
		end
		server = transport.start(workspace, EMPTY, approval.decline, deadline, nil)
		remaining = deadline - bcn.monotonic_ms()
		if remaining <= 0 then
			error(errors.timeout("DSH inspect timed out"), 0)
		end
		local res <const> = server:request("inspect", {
			cwd = tostring(workspace),
			timeoutMs = remaining,
		}, remaining)

		local raw_models = values.is_table(res.models) and res.models or EMPTY
		models = table.create(#raw_models)
		for i = 1, #raw_models do
			local item = raw_models[i]
			if values.is_table(item) and values.is_string(item.id) then
				local raw_efforts = values.is_table(item.efforts) and item.efforts or EMPTY
				local efforts = table.create(#raw_efforts)
				for j = 1, #raw_efforts do
					if values.is_string(raw_efforts[j]) then
						efforts[#efforts + 1] = raw_efforts[j]
					end
				end
				models[#models + 1] = {
					id = item.id,
					name = values.opt(item.name) or item.id,
					efforts = bcn.json.array(efforts),
					default_effort = values.opt(item.defaultEffort),
					default = item.isDefault == true,
				}
			end
		end

		local raw_skills = values.is_table(res.skills) and res.skills or EMPTY
		skills = table.create(#raw_skills)
		for i = 1, #raw_skills do
			local skill = raw_skills[i]
			if values.is_table(skill) and values.is_string(skill.name) then
				skills[#skills + 1] = {
					name = skill.name,
					description = values.opt(skill.description) or "",
					source = SKILL_SOURCES[values.opt(skill.source)] or "system",
				}
			end
		end

		local raw_servers = values.is_table(res.mcpServers) and res.mcpServers or EMPTY
		servers = table.create(#raw_servers)
		for i = 1, #raw_servers do
			local entry = raw_servers[i]
			if values.is_table(entry) and values.is_string(entry.name) then
				local raw_tools = values.is_table(entry.tools) and entry.tools or EMPTY
				local tools = table.create(#raw_tools)
				for j = 1, #raw_tools do
					local tool = raw_tools[j]
					if values.is_table(tool) and values.is_string(tool.name) then
						tools[#tools + 1] = {
							name = tool.name,
							description = values.opt(tool.description),
							input_schema = bcn.json.strip_nulls(tool.inputSchema),
						}
					end
				end
				local conn, auth = map_mcp_status(entry.status)
				servers[#servers + 1] = {
					name = entry.name,
					connection = conn,
					auth = auth,
					tools = bcn.json.array(tools),
				}
			end
		end
	end)

	if server ~= nil then
		if ok then
			pcall(server.close, server, CLOSE_TIMEOUT_MS, false)
			local remaining <const> = deadline - bcn.monotonic_ms()
			if remaining > 0 then
				pcall(server.wait_close, server, math.min(CLOSE_TIMEOUT_MS, remaining))
			end
		else
			pcall(server.abort_async, server)
		end
	end

	return {
		available = true,
		version = version,
		models = bcn.json.array(models),
		skills = bcn.json.array(skills),
		mcp_servers = bcn.json.array(servers),
		error = not ok and errors.message(err) or nil,
	}
end

return inspection
