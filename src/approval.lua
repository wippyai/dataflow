-- The approval guard of a run. Work that an agent started from a chat runs
-- where nobody can be asked, so a function that asks for approval is refused
-- there (wippy.agent:approval_guard). The guard is a context key; a run takes
-- it from its creator, keeps it in its metadata and hands it to every node,
-- and a node writes it last into the context of each call it makes.
local ctx = require("ctx")
local funcs = require("funcs")
local approval_guard = require("approval_guard")

local approval = {}

approval.KEY = approval_guard.CONTEXT_KEY

local CHECK = "userspace.dataflow:approval_check"

type Refusal = { code: string?, kind: string, message: string, retryable: boolean, details: any }

-- The guard of the calling context, or nil.
function approval.current(): any
    local guard = ctx.get(approval.KEY)
    return guard
end

-- `context` for a call made under `guard`; without a guard it is unchanged.
function approval.stamp(context: any, guard: any): any
    if guard == nil then return context end
    local stamped = {}
    for key, value in pairs(context or {}) do stamped[key] = value end
    stamped[approval.KEY] = guard
    return stamped
end

-- Keeps the guard of a run's stored metadata in the metadata that replaces it.
function approval.keep(stored: any, metadata: any)
    if type(stored) == "table" and stored[approval.KEY] ~= nil then
        metadata[approval.KEY] = stored[approval.KEY]
    end
end

-- Why `func_id` may not run with `input` under `guard`, or nil. The check runs
-- in its own function, because a run's actor may call a function whose
-- registry entry it can't read.
function approval.refusal(guard: any, func_id: string, input: any): Refusal?
    if guard == nil then return nil end
    local _, err = funcs.new():call(CHECK, { func_id = func_id, input = input })
    if not err then return nil end
    local details = err:details() :: any
    if type(details) == "table" and details.code then
        return { code = details.code, kind = err:kind(), message = err:message(), retryable = false, details = details }
    end
    local code = approval_guard.CODE.UNCHECKED
    return { code = code, kind = errors.PERMISSION_DENIED, retryable = false,
        message = func_id .. " was not run, because it could not be checked whether it needs your approval.",
        details = { code = code, tool = func_id, cause = err:kind() } }
end

return approval
