local approval_guard = require("approval_guard")

-- Whether a function may run under the approval guard: true, or the typed
-- error the guard answers.
local function check(request: { func_id: string, input: any }): (any, any)
    local refused = approval_guard.check({ [approval_guard.CONTEXT_KEY] = true }, request.func_id, request.input)
    if refused then return nil, refused end
    return true, nil
end

return { check = check }
