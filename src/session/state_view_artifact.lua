local json = require("json")
local approval_projection = require("approval_projection")

-- The default chat artifact of a run started from a session: the dataflow state view
-- page. An application names another library through the session_artifact requirement.
-- build({ dataflow_id, session_id, metadata }) returns the artifact to store,
-- { kind, title, content, meta }, or nil and the reason the chat gets none. A chat that
-- requires tool approval isolates its content, and the page can read no run there.

local state_view_artifact = {}

-- For tests: another reader of the chat's approval state.
state_view_artifact._approval_projection = nil

function state_view_artifact.build(run: any): (any, string?)
    local projection = state_view_artifact._approval_projection or approval_projection
    local protection, protection_err = projection.artifact_field(run.session_id)
    if not protection then return nil, "Failed to read the chat's tool approval: " .. tostring(protection_err) end
    if protection.active then
        return nil, "This chat requires tool approval, and runs are not shown inline in such chats"
    end
    local params, err = json.encode({ id = run.dataflow_id })
    if err then return nil, "Failed to encode view parameters: " .. tostring(err) end
    return {
        kind = "view_ref",
        title = run.metadata.title or "Workflow Execution",
        content = params,
        meta = {
            content_type = "text/html",
            description = "Workflow execution state",
            status = "active",
            page_id = "userspace.dataflow.session.views:state",
            display_type = "inline-interactive"
        }
    }, nil
end

return state_view_artifact
