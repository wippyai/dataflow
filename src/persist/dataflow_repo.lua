local sql = require("sql")
local json = require("json")
local time = require("time")
local consts = require("dataflow_consts")

local DB_RESOURCE = "app:db"

local dataflow_repo = {}

local FINISHED = "('completed','failed','cancelled','terminated')"
local FAMILY = [[WITH RECURSIVE family(id) AS (
    SELECT dataflow_id FROM dataflows WHERE dataflow_id=$1
    UNION ALL SELECT child.dataflow_id FROM family
    JOIN dataflows child ON child.parent_dataflow_id=family.id
) ]]
local HAS_ACTIVE_DESCENDANT = [[EXISTS (WITH RECURSIVE descendants(id,status) AS (
    SELECT dataflow_id,status FROM dataflows WHERE parent_dataflow_id=root.dataflow_id
    UNION ALL SELECT child.dataflow_id,child.status FROM descendants
    JOIN dataflows child ON child.parent_dataflow_id=descendants.id
) SELECT 1 FROM descendants WHERE status IS NULL OR status NOT IN ]] .. FINISHED .. ")"

local function handler_field(dialect)
    if dialect == sql.type.POSTGRES or dialect == "postgres" then return "(COALESCE(metadata->>'resume_handler',metadata->>'on_complete'))" end
    return "(CASE WHEN json_valid(metadata) THEN COALESCE(json_extract(metadata,'$.resume_handler'),json_extract(metadata,'$.on_complete')) END)"
end

function dataflow_repo.unowned_finished_predicate(postgres)
    return "parent_dataflow_id IS NULL AND status IN " .. FINISHED .. " AND "
        .. handler_field(postgres and "postgres" or "sqlite") .. " IS NULL"
end

function dataflow_repo.list_finished(handler, after, limit)
    local db, open_err = sql.get(DB_RESOURCE)
    if open_err or not db then
        return nil, open_err or errors.new({ kind = errors.UNAVAILABLE, message = "Dataflow database is unavailable" })
    end
    local dialect, type_err = db:type()
    if type_err then db:release(); return nil, type_err end
    local handler_column = handler_field(dialect)
    local statement = "SELECT dataflow_id FROM dataflows root WHERE parent_dataflow_id IS NULL AND status IN "
        .. FINISHED .. " AND " .. handler_column .. "=$1 AND NOT " .. HAS_ACTIVE_DESCENDANT
    local rows, query_err
    if after then
        rows, query_err = (db :: any):query(statement .. " AND dataflow_id>$2 ORDER BY dataflow_id LIMIT $3",
            { handler, after, limit })
    else
        rows, query_err = (db :: any):query(statement .. " ORDER BY dataflow_id LIMIT $2", { handler, limit })
    end
    db:release()
    if query_err then return nil, errors.wrap(query_err, "List finished Dataflows") end
    return rows
end

local function delete_family(tx, dialect, id, actor_id, handler, retention)
    local postgres = dialect == sql.type.POSTGRES or dialect == "postgres"
    if not postgres then
        local _, lock_err = tx:execute("UPDATE dataflows SET updated_at=updated_at WHERE dataflow_id=$1", { id })
        if lock_err then return nil, lock_err end
    end
    local roots, root_err = tx:query("SELECT actor_id,parent_dataflow_id," .. handler_field(dialect)
        .. " AS handler FROM dataflows WHERE dataflow_id=$1" .. (postgres and " FOR UPDATE" or ""), { id })
    if root_err then return nil, root_err end
    local root = roots[1]
    if not root then return retention == nil end
    if retention then
        if root.handler ~= nil or root.parent_dataflow_id ~= nil then return false end
    elseif root.actor_id ~= actor_id and (handler == nil or root.handler ~= handler) then
        return nil, errors.new({ kind = errors.PERMISSION_DENIED, message = "Dataflow owner differs" })
    end
    if root.parent_dataflow_id ~= nil then
        return nil, errors.new({ kind = errors.INVALID, message = "Delete a Dataflow family by its root" })
    end

    local eligible = "f.status IN " .. FINISHED
    local params = { id }
    if retention then
        eligible = eligible .. (postgres and " AND f.updated_at < CAST($2 AS timestamp)"
            or " AND julianday(f.updated_at) < julianday($2)")
        params[2] = retention.cutoff
    end
    local family_query = FAMILY .. "SELECT f.dataflow_id, " .. eligible
        .. " AS eligible FROM family JOIN dataflows f ON f.dataflow_id=family.id ORDER BY f.dataflow_id"
    local family, family_err = tx:query(family_query .. (postgres and " FOR UPDATE OF f" or ""), params)
    if family_err then return nil, family_err end
    if postgres then
        -- A child can commit while the lock query waits on its parent.
        local current, current_err = tx:query(family_query, params)
        if current_err then return nil, current_err end
        if #current ~= #family then
            return nil, errors.new({ kind = errors.CONFLICT, retryable = true, message = "Dataflow family changed" })
        end
        family = current
    end
    for _, member in ipairs(family) do
        if member.eligible ~= true and member.eligible ~= 1 then
            if retention then return false end
            return nil, errors.new({ kind = errors.CONFLICT, retryable = true, message = "Dataflow family is active" })
        end
    end

    if postgres then
        -- Lock nodes before checking outside references that could cascade.
        local _, lock_err = tx:query(FAMILY .. [[SELECT 1 FROM family
            JOIN dataflow_nodes n ON n.dataflow_id=family.id ORDER BY n.node_id FOR UPDATE OF n]], { id })
        if lock_err then return nil, lock_err end
    end
    local external, external_err = tx:query(FAMILY .. [[, family_nodes(id) AS (
        SELECT n.node_id FROM family JOIN dataflow_nodes n ON n.dataflow_id=family.id
    )
    SELECT 1 FROM family_nodes p JOIN dataflow_nodes n ON n.parent_node_id=p.id
        WHERE n.dataflow_id NOT IN (SELECT id FROM family)
    UNION ALL
    SELECT 1 FROM family_nodes p JOIN dataflow_data d ON d.node_id=p.id
        WHERE d.dataflow_id NOT IN (SELECT id FROM family)
    LIMIT 1]], { id })
    if external_err then return nil, external_err end
    if external[1] then
        if retention then return false end
        return nil, errors.new({ kind = errors.CONFLICT, retryable = true,
            message = "Another Dataflow references nodes in the family" })
    end
    if retention and retention.dry_run then return true end

    -- Explicitly remove dependents for SQLite hosts with foreign keys disabled.
    for _, name in ipairs({ "dataflow_wakes", "dataflow_activations", "dataflow_commits", "dataflow_data",
        "dataflow_nodes", "dataflows" }) do
        local _, err = tx:execute(FAMILY .. "DELETE FROM " .. name .. " WHERE dataflow_id IN (SELECT id FROM family)", { id })
        if err then return nil, errors.wrap(err, "Delete finished rows from " .. name) end
    end
    return true
end

local function delete_in_transaction(db, dialect, id, actor_id, handler, retention)
    local tx, begin_err = (db :: any):begin()
    if begin_err or not tx then
        return nil, begin_err or errors.new({ kind = errors.UNAVAILABLE, message = "Dataflow transaction is unavailable" })
    end
    if retention and (dialect == sql.type.POSTGRES or dialect == "postgres") then
        local _, timeout_err = tx:execute("SET LOCAL lock_timeout = '2s'")
        if timeout_err then
            tx:rollback()
            return nil, timeout_err
        end
        _, timeout_err = tx:execute("SET LOCAL statement_timeout = '30s'")
        if timeout_err then
            tx:rollback()
            return nil, timeout_err
        end
    end
    local deleted, delete_err = delete_family(tx, dialect, id, actor_id, handler, retention)
    if delete_err then
        tx:rollback()
        return nil, delete_err
    end
    local _, commit_err = tx:commit()
    if commit_err then return nil, errors.wrap(commit_err, "Commit Dataflow delete") end
    return deleted
end

function dataflow_repo.delete_finished(id, actor_id, handler)
    local db, open_err = sql.get(DB_RESOURCE)
    if open_err or not db then
        return nil, open_err or errors.new({ kind = errors.UNAVAILABLE, message = "Dataflow database is unavailable" })
    end
    local dialect, type_err = db:type()
    if type_err then db:release(); return nil, type_err end
    local deleted, delete_err = delete_in_transaction(db, dialect, id, actor_id, handler)
    db:release()
    return deleted, delete_err
end

function dataflow_repo.expire_finished(db, dialect, id, cutoff, dry_run)
    return delete_in_transaction(db, dialect, id, nil, nil, { cutoff = cutoff, dry_run = dry_run })
end

local function has_actor_context(value)
    return (type(value) == "string" and value ~= "") or
        (type(value) == "table" and next(value) ~= nil)
end

local function get_db()
    local db, err = sql.get(DB_RESOURCE)
    if err then
        return nil, "Failed to connect to database: " .. err
    end
    return db
end

local function parse_dataflow_metadata(dataflow_row)
    if dataflow_row and dataflow_row.metadata and type(dataflow_row.metadata) == "string" then
        if dataflow_row.metadata == "" or dataflow_row.metadata == "{}" then
            dataflow_row.metadata = {}
        else
            local decoded, err_decode = json.decode(dataflow_row.metadata)
            if not err_decode then
                dataflow_row.metadata = decoded
            else
                dataflow_row.metadata = {}
            end
        end
    elseif dataflow_row and (dataflow_row.metadata == nil) then
        dataflow_row.metadata = {}
    end
    return dataflow_row
end

function dataflow_repo.get(dataflow_id)
    if not dataflow_id or dataflow_id == "" then return nil, "Workflow ID is required" end
    local db, err_db = get_db()
    if err_db then return nil, err_db end
    local query = sql.builder.select(
            "dataflow_id", "parent_dataflow_id", "actor_id", "actor_context",
            "type", "status", "metadata", "created_at", "updated_at"
        )
        :from("dataflows")
        :where("dataflow_id = ?", dataflow_id)
        :limit(1)
    local executor = query:run_with(db)
    local dataflows_data, err_query = executor:query()
    db:release()
    if err_query then return nil, "Failed to get dataflow: " .. err_query end
    if not dataflows_data or #dataflows_data == 0 then return nil, "Workflow not found" end
    return parse_dataflow_metadata(dataflows_data[1])
end

function dataflow_repo.get_by_user(dataflow_id: string, actor_id: string): (any?, error?)
    if not dataflow_id or dataflow_id == "" then
        return nil, errors.new({ kind = errors.INVALID, message = "Workflow ID is required" })
    end
    if not actor_id or actor_id == "" then
        return nil, errors.new({ kind = errors.INVALID, message = "Actor ID is required" })
    end

    local db, err_db = sql.get(DB_RESOURCE)
    if err_db or not db then
        return nil, errors.new({ kind = errors.UNAVAILABLE, message = "Dataflow database is unavailable",
            details = { cause = err_db } })
    end

    local query = sql.builder.select(
            "dataflow_id", "parent_dataflow_id", "actor_id", "actor_context",
            "type", "status", "metadata", "created_at", "updated_at"
        )
        :from("dataflows")
        :where(sql.builder.and_({
            sql.builder.eq({dataflow_id = dataflow_id}),
            sql.builder.eq({actor_id = actor_id})
        }))
        :limit(1)

    local executor = query:run_with(db)
    local dataflows_data, err_query = executor:query()
    db:release()

    if err_query then
        return nil, errors.new({ kind = errors.UNAVAILABLE, message = "Dataflow lookup failed",
            details = { cause = err_query } })
    end
    if not dataflows_data or #dataflows_data == 0 then
        return nil, errors.new({ kind = errors.NOT_FOUND, message = "Workflow not found or access denied" })
    end

    return parse_dataflow_metadata(dataflows_data[1]), nil
end

function dataflow_repo.capture_context_if_empty(dataflow_id, actor_id, actor_context)
    if type(dataflow_id) ~= "string" or dataflow_id == "" then
        return nil, "Workflow ID is required"
    end
    if type(actor_id) ~= "string" or actor_id == "" then
        return nil, "Actor ID is required"
    end
    if type(actor_context) ~= "string" or actor_context == "" then
        return nil, "Actor context is required"
    end

    local db, db_err = get_db()
    if db_err then return nil, db_err end
    local db_type, type_err = db:type()
    if type_err then
        db:release()
        return nil, "Failed to detect database type: " .. tostring(type_err)
    end
    local empty_predicate = sql.builder.expr("(actor_context IS NULL OR actor_context = '')")
    if db_type == sql.type.POSTGRES or db_type == "postgres" then
        empty_predicate = sql.builder.expr("actor_context IS NULL")
    end
    local update_result, update_err = sql.builder.update("dataflows")
        :set("actor_context", actor_context)
        :set("updated_at", time.now():format(time.RFC3339NANO))
        :where("dataflow_id = ?", dataflow_id)
        :where("actor_id = ?", actor_id)
        :where(empty_predicate)
        :run_with(db):exec()
    if update_err then
        db:release()
        return nil, "Failed to capture workflow execution context: " .. tostring(update_err)
    end

    local rows, query_err = sql.builder.select(
            "dataflow_id", "parent_dataflow_id", "actor_id", "actor_context",
            "type", "status", "metadata", "created_at", "updated_at"
        )
        :from("dataflows")
        :where("dataflow_id = ?", dataflow_id)
        :where("actor_id = ?", actor_id)
        :limit(1)
        :run_with(db):query()
    db:release()
    if query_err then
        return nil, "Failed to read captured workflow execution context: " .. tostring(query_err)
    end
    if not rows or not rows[1] then
        return nil, "Workflow not found or access denied"
    end
    local workflow = parse_dataflow_metadata(rows[1])
    if not has_actor_context(workflow.actor_context) then
        return nil, "Workflow execution context remains empty after capture"
    end
    workflow.context_captured = update_result and (update_result.rows_affected or 0) > 0
    return workflow, nil
end

function dataflow_repo.get_nodes_for_dataflow(dataflow_id)
    if not dataflow_id or dataflow_id == "" then return nil, "Workflow ID is required" end

    local db, err_db = get_db()
    if err_db then return nil, err_db end

    local nodes_query = sql.builder.select("*")
        :from("dataflow_nodes")
        :where("dataflow_id = ?", dataflow_id)
        :order_by("node_id ASC")

    local nodes_executor = nodes_query:run_with(db)
    local nodes, err_nodes = nodes_executor:query()
    db:release()

    if err_nodes then return nil, "Failed to fetch dataflow nodes: " .. err_nodes end

    local processed_nodes = {}
    for i, node in ipairs(nodes or {}) do
        if node.metadata and type(node.metadata) == "string" then
            local decoded, err_decode = json.decode(node.metadata)
            if not err_decode then
                node.metadata = decoded
            else
                node.metadata = {}
            end
        else
            node.metadata = {}
        end

        if node.config and type(node.config) == "string" then
            local decoded_config, err_decode_config = json.decode(node.config)
            if not err_decode_config then
                node.config = decoded_config
            else
                node.config = {}
            end
        else
            node.config = {}
        end

        table.insert(processed_nodes, node)
    end

    return processed_nodes
end

function dataflow_repo.count_by_user(actor_id, filters)
    filters = filters or {}
    if not actor_id or actor_id == "" then return nil, "User ID is required" end

    local db, err_db = get_db()
    if err_db then return nil, err_db end

    local query_builder = sql.builder.select("COUNT(*) as total")
        :from("dataflows")
        :where("actor_id = ?", actor_id)

    if filters.status then query_builder = query_builder:where("status = ?", filters.status) end
    if filters.type then query_builder = query_builder:where("type = ?", filters.type) end
    if filters.parent_dataflow_id then
        if type(filters.parent_dataflow_id) == "string" and
           string.upper(filters.parent_dataflow_id) == "NULL" then
            query_builder = query_builder:where(sql.builder.expr("parent_dataflow_id IS NULL"))
        else
            query_builder = query_builder:where("parent_dataflow_id = ?", filters.parent_dataflow_id)
        end
    end

    local executor = query_builder:run_with(db)
    local result, err_query = executor:query()
    db:release()

    if err_query then return nil, "Failed to count dataflows: " .. err_query end
    if not result or #result == 0 then return 0 end

    return result[1].total or 0
end

function dataflow_repo.list_by_user(actor_id, filters)
    filters = filters or {}
    if not actor_id or actor_id == "" then return nil, "User ID is required" end
    local db, err_db = get_db()
    if err_db then return nil, err_db end
    local query_builder = sql.builder.select(
            "dataflow_id", "parent_dataflow_id", "actor_id", "actor_context",
            "type", "status", "metadata", "created_at", "updated_at"
        )
        :from("dataflows")
        :where("actor_id = ?", actor_id)
    if filters.status then query_builder = query_builder:where("status = ?", filters.status) end
    if filters.type then query_builder = query_builder:where("type = ?", filters.type) end
    if filters.parent_dataflow_id then
        if type(filters.parent_dataflow_id) == "string" and
           string.upper(filters.parent_dataflow_id) == "NULL" then
            query_builder = query_builder:where(sql.builder.expr("parent_dataflow_id IS NULL"))
        else
            query_builder = query_builder:where("parent_dataflow_id = ?", filters.parent_dataflow_id)
        end
    end
    query_builder = query_builder:order_by("created_at DESC")
    if filters.limit and type(filters.limit) == "number" and filters.limit > 0 then
        query_builder = query_builder:limit(filters.limit)
    end

    if filters.offset and type(filters.offset) == "number" and filters.offset >= 0 then
        query_builder = query_builder:offset(filters.offset)
    end

    local executor = query_builder:run_with(db)
    local dataflows_data, err_query = executor:query()
    db:release()

    if err_query then return nil, "Failed to list dataflows by user: " .. err_query end
    local result_dataflows = {}
    if dataflows_data then
        for _, wf_row in ipairs(dataflows_data) do
            table.insert(result_dataflows, parse_dataflow_metadata(wf_row))
        end
    end

    return result_dataflows
end

-- List non-terminal dataflows (pending or running) across all actors, oldest first.
-- Used once at process boot to reconcile runs whose orchestrator died with the app.
function dataflow_repo.list_non_terminal(limit)
    local db, err_db = get_db()
    if err_db then return nil, err_db end

    local query = sql.builder.select(
            "dataflow_id", "parent_dataflow_id", "actor_id", "actor_context",
            "type", "status", "metadata", "created_at", "updated_at"
        )
        :from("dataflows")
        :where("status IN (?, ?)", consts.STATUS.PENDING, consts.STATUS.RUNNING)
        :order_by("created_at ASC")

    if limit and type(limit) == "number" and limit > 0 then
        query = query:limit(limit)
    end

    local executor = query:run_with(db)
    local rows, err_query = executor:query()
    db:release()

    if err_query then return nil, "Failed to list non-terminal dataflows: " .. err_query end

    local result = {}
    for _, row in ipairs(rows or {}) do
        table.insert(result, parse_dataflow_metadata(row))
    end
    return result
end

function dataflow_repo.list_children(parent_dataflow_id, filters)
    filters = filters or {}
    if not parent_dataflow_id or parent_dataflow_id == "" then return nil, "Parent Workflow ID is required" end
    local db, err_db = get_db()

    if err_db then return nil, err_db end

    local query_builder = sql.builder.select(
            "dataflow_id", "parent_dataflow_id", "actor_id", "actor_context",
            "type", "status", "metadata", "created_at", "updated_at"
        )
        :from("dataflows")
        :where("parent_dataflow_id = ?", parent_dataflow_id)

    if filters.status then query_builder = query_builder:where("status = ?", filters.status) end
    if filters.type then query_builder = query_builder:where("type = ?", filters.type) end

    query_builder = query_builder:order_by("created_at ASC")

    if filters.limit and type(filters.limit) == "number" and filters.limit > 0 then
        query_builder = query_builder:limit(filters.limit)
    end

    if filters.offset and type(filters.offset) == "number" and filters.offset >= 0 then
        query_builder = query_builder:offset(filters.offset)
    end

    local executor = query_builder:run_with(db)
    local dataflows_data, err_query = executor:query()
    db:release()

    if err_query then return nil, "Failed to list child dataflows: " .. err_query end
    local result_dataflows = {}
    if dataflows_data then
        for _, wf_row in ipairs(dataflows_data) do
            table.insert(result_dataflows, parse_dataflow_metadata(wf_row))
        end
    end
    return result_dataflows
end

return dataflow_repo
