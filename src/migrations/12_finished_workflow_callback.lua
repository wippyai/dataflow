local function install(db, callback)
    local _, err = db:execute("CREATE INDEX idx_dataflow_finished_callback ON dataflows (" .. callback
        .. ",dataflow_id) WHERE parent_dataflow_id IS NULL AND status IN ('completed','failed','cancelled','terminated')")
    if err then error(errors.wrap(err, "Index finished Dataflows by completion callback")) end
end

local function remove(db)
    local _, err = db:execute("DROP INDEX idx_dataflow_finished_callback")
    if err then error(errors.wrap(err, "Drop finished Dataflow callback index")) end
end

return require("migration").define(function()
    migration("Index finished workflow roots by completion callback", function()
        database("postgres", function()
            up(function(db) install(db, "(metadata->>'on_complete')") end)
            down(remove)
        end)
        database("sqlite", function()
            up(function(db) install(db, "(CASE WHEN json_valid(metadata) THEN json_extract(metadata,'$.on_complete') END)") end)
            down(remove)
        end)
    end)
end)
