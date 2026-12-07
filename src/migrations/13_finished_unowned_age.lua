local function install(db, age, handler)
    local _, err = db:execute("CREATE INDEX idx_dataflows_unowned_finished_age ON dataflows (" .. age
        .. ",dataflow_id) WHERE parent_dataflow_id IS NULL AND status IN ('completed','failed','cancelled','terminated')"
        .. " AND " .. handler .. " IS NULL")
    if err then error(errors.wrap(err, "Index unowned finished Dataflows by age")) end
end

local function remove(db)
    local _, err = db:execute("DROP INDEX idx_dataflows_unowned_finished_age")
    if err then error(errors.wrap(err, "Drop unowned finished Dataflow age index")) end
end

return require("migration").define(function()
    migration("Index unowned finished Dataflow roots by age", function()
        database("postgres", function()
            up(function(db) install(db, "updated_at", "(COALESCE(metadata->>'resume_handler',metadata->>'on_complete'))") end)
            down(remove)
        end)
        database("sqlite", function()
            up(function(db)
                install(db, "julianday(updated_at)",
                    "(CASE WHEN json_valid(metadata) THEN COALESCE(json_extract(metadata,'$.resume_handler'),json_extract(metadata,'$.on_complete')) END)")
            end)
            down(remove)
        end)
    end)
end)
