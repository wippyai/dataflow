local ctx = require("ctx")
local store = require("store")
local time = require("time")

local function count(name: string): number
    local calls = assert(store.get("app.approval_guard:calls"))
    local key = tostring(ctx.get("scenario")) .. ":" .. name
    local seen = calls:get(key)
    local number = (tonumber(seen) or 0) + 1
    assert(calls:set(key, number))
    calls:release()
    return number
end

local M = {}

function M.marked()
    count("marked")
    return { ran = true }
end

function M.plain()
    count("plain")
    return { ran = true }
end

function M.hold()
    time.sleep(tostring(math.floor(ctx.get("hold_ms") :: number)) .. "ms")
    return { held = true }
end

function M.flaky()
    if count("flaky") == 1 then
        return nil, errors.new({ kind = errors.UNAVAILABLE, message = "try again", retryable = true })
    end
    return { ran = true }
end

return M
