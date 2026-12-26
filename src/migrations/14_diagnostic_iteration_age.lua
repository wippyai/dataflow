-- Keep this allowlist aligned with the diagnostic sweeper.
local DIAGNOSTICS = "('cycle.state','cycle.function_result','iteration.error','iteration.result','node.input','node.yield','node.yield.result','parallel.progress')"

local function install(db, age)
    local _, drop_err = db:execute("DROP INDEX IF EXISTS idx_diagnostic_data_age")
    if drop_err then error(tostring(drop_err)) end
    local _, err = db:execute("CREATE INDEX IF NOT EXISTS idx_diagnostic_data_age ON dataflow_data("
        .. age .. ",data_id) WHERE type IN " .. DIAGNOSTICS)
    if err then error(tostring(err)) end
end

return require("migration").define(function()
    migration("Include iteration diagnostics in diagnostic data age index", function()
        database("postgres", function() up(function(db) install(db, "created_at") end) end)
        database("sqlite", function() up(function(db) install(db, "julianday(created_at)") end) end)
    end)
end)
