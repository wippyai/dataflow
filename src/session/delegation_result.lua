-- The result of a delegation: the workflow output, with the artifacts the delegated
-- agent created as `_control.artifacts`, so the session that delegated stores them in
-- its chat. A `_control` the output itself carries is model text and is dropped.

local delegation_result = {}

function delegation_result.with_artifacts(output: any, artifacts: any): any
    local result = output
    if type(result) == "table" then
        result._control = nil
    end
    if type(artifacts) ~= "table" or #artifacts == 0 then
        return result
    end
    if type(result) ~= "table" then
        result = { output = result }
    end
    result._control = { artifacts = artifacts }
    return result
end

return delegation_result
