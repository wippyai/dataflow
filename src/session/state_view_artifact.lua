local json = require("json")

-- The default chat artifact of a run started from a session: the dataflow state view
-- page. An application names another library through the session_artifact requirement.
-- build({ dataflow_id, session_id, metadata }) returns the artifact to store,
-- { kind, title, content, meta }, or nil and the reason the chat gets none.

local state_view_artifact = {}

function state_view_artifact.build(run: any): (any, string?)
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
