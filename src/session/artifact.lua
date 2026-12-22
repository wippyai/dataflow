local ctx = require("ctx")
local artifact_repo = require("artifact_repo")
local session_artifact = require("session_artifact")

-- Stores and announces the chat artifact of a run started from a session. The library
-- the application names builds it; the import is resolved when the application is
-- linked, so a run needs no right to read the choice.

local function handle(args)
    args = args or {}

    local dataflow_id = args.dataflow_id
    if not dataflow_id then
        return {
            success = false,
            error = "dataflow_id is required"
        }
    end

    local session_id, _ = ctx.get("session_id")
    if not session_id then
        return {
            success = false,
            error = "session_id not found in context"
        }
    end

    local built, build_err = session_artifact.build({
        dataflow_id = dataflow_id,
        session_id = session_id,
        metadata = args.metadata or {}
    })
    if not built then
        return {
            success = false,
            error = build_err
        }
    end

    local _, err = artifact_repo.create(dataflow_id, session_id, built.kind, built.title, built.content, built.meta)
    if err then
        return {
            success = false,
            error = "Failed to create artifact: " .. err
        }
    end

    process.send("session." .. session_id, "command", {
        command = "artifact",
        artifact_id = dataflow_id
    })

    return {
        success = true,
        artifact_id = dataflow_id
    }
end

return { handle = handle }
