local env = require("env")

-- The function that creates the chat artifact for a dataflow started from a
-- session. The application chooses it through the session_artifact_func_id
-- requirement; its default is userspace.dataflow.session:artifact.

local ENV_ID = "userspace.dataflow.env:session_artifact_func_id"

local artifact_function = {}

function artifact_function.id(): (string?, string?)
    local value, err = env.get(ENV_ID)
    if err then
        return nil, "Failed to read the session artifact function: " .. tostring(err)
    end
    if type(value) ~= "string" or value == "" then
        return nil, "The session artifact function is not configured"
    end
    return value, nil
end

return artifact_function
