local function install(db, handler)
    local _, err = db:execute("CREATE INDEX idx_dataflow_finished_handler ON dataflows (" .. handler
        .. ",dataflow_id) WHERE parent_dataflow_id IS NULL AND status IN ('completed','failed','cancelled','terminated')")
    if err then error(errors.wrap(err, "Index finished Dataflows by completion handler")) end
end

local function remove(db)
    local _, err = db:execute("DROP INDEX idx_dataflow_finished_handler")
    if err then error(errors.wrap(err, "Drop finished Dataflow handler index")) end
end

return require("migration").define(function()
    migration("Index finished workflow roots by completion handler", function()
        database("postgres", function()
            up(function(db) install(db, "(COALESCE(metadata->>'resume_handler',metadata->>'on_complete'))") end)
            down(remove)
        end)
        database("sqlite", function()
            up(function(db) install(db, "(CASE WHEN json_valid(metadata) THEN COALESCE(json_extract(metadata,'$.resume_handler'),json_extract(metadata,'$.on_complete')) END)") end)
            down(remove)
        end)
    end)
end)
