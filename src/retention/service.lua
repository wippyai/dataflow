local env = require("env")
local sql = require("sql")
local time = require("time")
local logger = require("logger"):named("dataflow.retention")
local sweeper = require("sweeper")

local M = {}

local SQLITE_VACUUM_PAGES = 2048

local function read(name)
    return env.get("userspace.dataflow.env:" .. name)
end

local function is_sqlite(dialect)
    return dialect == sql.type.SQLITE or tostring(dialect) == "sqlite"
end

function M.reclaim_sqlite(db)
    if not db then return false end
    local ok_type, dialect, type_err = pcall(function() return db:type() end)
    if not ok_type then
        logger:warn("SQLite reclaim skipped: failed to inspect database dialect", { error = tostring(dialect) })
        return false
    end
    if type_err then
        logger:warn("SQLite reclaim skipped: failed to inspect database dialect", { error = tostring(type_err) })
        return false
    end
    if not is_sqlite(dialect) then
        return false
    end

    local ok_vacuum, vacuum_res, vacuum_err = pcall(function()
        return db:execute("PRAGMA incremental_vacuum(" .. tostring(SQLITE_VACUUM_PAGES) .. ")")
    end)
    if not ok_vacuum then
        logger:warn("SQLite incremental_vacuum failed", { error = tostring(vacuum_res) })
    elseif vacuum_err then
        logger:warn("SQLite incremental_vacuum failed", { error = tostring(vacuum_err) })
    end

    local ok_ckpt, ckpt_res, ckpt_err = pcall(function()
        return db:execute("PRAGMA wal_checkpoint(PASSIVE)")
    end)
    if not ok_ckpt then
        logger:warn("SQLite wal_checkpoint failed", { error = tostring(ckpt_res) })
    elseif ckpt_err then
        logger:warn("SQLite wal_checkpoint failed", { error = tostring(ckpt_err) })
    end

    return ok_vacuum and not vacuum_err and ok_ckpt and not ckpt_err
end

function M.run()
    local events = process.events()
    -- Wait for migrations on first startup; later failures retry on the tick.
    local delay = "30s"
    logger:info("Dataflow retention service started")
    while true do
        local tick = time.after(delay)
        local selected = channel.select({ events:case_receive(), tick:case_receive() })
        if selected.channel == events then
            if selected.value.kind == process.event.CANCEL then return end
        else
            local days, days_err = read("diagnostic_retention_days")
            local finished_days, finished_err = read("finished_retention_days")
            local batch, batch_err = read("retention_batch_size")
            local interval, interval_err = read("retention_interval_seconds")
            local db_id, db_err = read("retention_db")
            local config, config_err = sweeper.validate({ days = days, finished_days = finished_days, batch_size = batch })
            local seconds = tonumber(interval)
            if days_err or finished_err or batch_err or interval_err or db_err or config_err or
                not seconds or seconds < 60 or seconds > 86400 or seconds % 1 ~= 0 then
                logger:error("Invalid dataflow retention configuration", {
                    error = days_err or finished_err or batch_err or interval_err or db_err or config_err or "interval must be 60..86400 seconds" })
                delay = "60s"
            else
                delay = tostring(seconds) .. "s"
                if config.days > 0 or config.finished_days > 0 then
                    local db, open_err = sql.get(tostring(db_id))
                    if open_err then
                        logger:error("Retention database unavailable", { error = open_err })
                    else
                        local cancelled = false
                        local function yield_batch(pause)
                            local ready = time.after(pause)
                            local choice = channel.select({ events:case_receive(), ready:case_receive() })
                            if choice.channel == events and choice.value.kind == process.event.CANCEL then
                                cancelled = true
                                return false
                            end
                            return true
                        end
                        local stats, sweep_err = sweeper.run(db, config, yield_batch)
                        if not cancelled and not sweep_err and sweeper.removed(stats) then
                            M.reclaim_sqlite(db)
                        end
                        db:release()
                        if cancelled then return end
                        if sweep_err then
                            logger:error("Dataflow retention pass failed", { error = sweep_err })
                        else
                            if sweeper.removed(stats) then
                                logger:info("Dataflow retention pass completed", stats)
                            else
                                logger:debug("Dataflow retention pass completed", stats)
                            end
                        end
                    end
                else
                    logger:info("Dataflow retention disabled", { days = 0, finished_days = 0 })
                end
            end
        end
    end
end

return M
