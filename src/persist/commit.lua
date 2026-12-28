local logger = require("logger"):named("dataflow.commit")
local sql = require("sql")
local json = require("json")
local uuid = require("uuid")
local time = require("time")
local security = require("security")
local ops = require("ops")
local commit_repo = require("commit_repo")
local consts = require("dataflow_consts")
local encoding = require("encoding")
local activation_repo = require("activation_repo")

local commit = {}

-- Helper function to get database connection
local function get_db()
    local db, err = sql.get(consts.APP_DB)
    if err then
        return nil, "Failed to connect to database: " .. err
    end
    return db
end

-- Isolated method for sending process messages (can be mocked in tests)
function commit._send_process_message(target_process, topic, payload)
    process.send(target_process, topic, payload)
end

-- Notify the exact-deadline actor only after a transaction commits. The
-- indexed row is authoritative; this message only recalculates its timer.
local function notify_wake_index(dataflow_id)
    commit._send_process_message("dataflow.overseer", "dataflow.activation.changed", {
        source = "wake_index",
        dataflow_id = dataflow_id,
    })
end

function commit.notify_activation(dataflow_id, generation)
    if type(dataflow_id) ~= "string" or dataflow_id == "" then
        return nil, "Dataflow ID is required"
    end
    generation = tonumber(generation)
    if not generation or generation < 1 or generation % 1 ~= 0 then
        return nil, "Activation generation must be a positive integer"
    end
    commit._send_process_message("dataflow.node_runner", "dataflow.activation.changed", {
        dataflow_id = dataflow_id,
        generation = generation,
    })
    return true, nil
end

function commit.request_activation_tx(tx, dataflow_id, launch_args, now_value)
    return activation_repo.request_activation_tx(
        tx, dataflow_id, launch_args, now_value or commit._get_current_timestamp())
end

function commit.request_activation(dataflow_id, launch_args, options)
    options = options or {}
    local db, db_err = get_db()
    if db_err then return nil, db_err end
    local tx, begin_err = db:begin()
    if begin_err then
        db:release()
        return nil, "Failed to begin transaction: " .. tostring(begin_err)
    end

    local activation, activation_err = commit.request_activation_tx(tx, dataflow_id, launch_args)
    if activation_err then
        tx:rollback()
        db:release()
        return nil, activation_err
    end
    local _, commit_err = tx:commit()
    if commit_err then
        tx:rollback()
        db:release()
        return nil, "Failed to commit activation request: " .. tostring(commit_err)
    end
    db:release()

    if options.notify ~= false and activation and activation.changed and not activation.terminal then
        local called, notify_ok, notify_err = pcall(
            commit.notify_activation, dataflow_id, activation.generation)
        if not called then
            activation.notify_error = tostring(notify_ok)
        elseif notify_err then
            activation.notify_error = tostring(notify_err)
        end
    end
    return activation, nil
end

-- Terminalize an activation only if the generation that lost its runtime owner
-- still owns the workflow. A newer start/signal generation wins the fence and
-- is never failed by a stale EXIT event.
function commit.fail_activation(dataflow_id, generation, failure)
    if type(dataflow_id) ~= "string" or dataflow_id == "" then
        return nil, "Dataflow ID is required"
    end
    generation = tonumber(generation)
    if not generation or generation < 1 or generation % 1 ~= 0 then
        return nil, "Activation generation must be a positive integer"
    end
    if type(failure) ~= "table" then return nil, "Failure details are required" end

    local commands: { any } = {
        {
            type = ops.COMMAND_TYPES.COMPLETE_WORKFLOW,
            payload = {
                activation_generation = generation,
                status = consts.STATUS.COMPLETED_FAILURE,
                metadata = { runtime_failure = failure, error = failure.message },
                merge_metadata = true,
            },
        },
    }
    local execute: any = commit.execute
    local result, execute_err = execute(dataflow_id, uuid.v7(), commands)
    if execute_err then return nil, execute_err end
    local projection = result and result.results and result.results[1] or nil
    if not projection then return nil, "Runtime failure produced no lifecycle projection" end
    return {
        completed = projection.completed == true,
        terminal = projection.terminal == true,
        current_generation = projection.current_generation,
        status = projection.status,
    }, nil
end

function commit.disable_terminal_activation(dataflow_id)
    local db, db_err = get_db()
    if db_err then return nil, db_err end
    local tx, begin_err = db:begin()
    if begin_err then
        db:release()
        return nil, "Failed to begin transaction: " .. tostring(begin_err)
    end
    local result, disable_err = activation_repo.disable_terminal_tx(
        tx, dataflow_id, commit._get_current_timestamp())
    if disable_err then
        tx:rollback()
        db:release()
        return nil, disable_err
    end
    local _, commit_err = tx:commit()
    if commit_err then
        tx:rollback()
        db:release()
        return nil, "Failed to commit terminal activation cleanup: " .. tostring(commit_err)
    end
    db:release()

    local notify_errors = {}
    local overseer_called, overseer_err = pcall(commit._send_process_message,
        "dataflow.overseer", "dataflow.activation.changed", {
            dataflow_id = dataflow_id,
            terminal = true,
        })
    if not overseer_called then table.insert(notify_errors, tostring(overseer_err)) end
    result.notify_errors = #notify_errors > 0 and notify_errors or nil
    return result, nil
end

-- Isolated method for getting current user ID (can be mocked in tests)
function commit._get_current_user_id(): string
    local actor = security.actor()
    if not actor then
        return ""
    end
    return actor:id()
end

-- Isolated method for getting current timestamp (can be mocked in tests)
function commit._get_current_timestamp()
    return time.now():format(time.RFC3339NANO)
end

-- Function to notify subscribers about dataflow changes
-- Send updates to the user process with topics "dataflows" and "dataflow:{dataflow_id}"
function commit.publish_updates(dataflow_id, op_id, result)
    if not result or not result.changes_made or not result.results then
        return
    end

    local user_id = commit._get_current_user_id()
    if not user_id or user_id == "" then
        return
    end

    local user_process = "user." .. user_id
    local now_ts = commit._get_current_timestamp()

    local has_node_events = false
    local has_workflow_changes = false

    -- Process all operations
    for _, cmd_result in ipairs(result.results) do
        if not (cmd_result and cmd_result.changes_made and cmd_result.input) then
            goto continue
        end

        local cmd_type = cmd_result.input.type
        local payload = cmd_result.input.payload or {}

        -- Handle node operations
        if cmd_type == ops.COMMAND_TYPES.CREATE_NODE or
           cmd_type == ops.COMMAND_TYPES.UPDATE_NODE or
           cmd_type == ops.COMMAND_TYPES.DELETE_NODE then

            has_node_events = true

            local node_update = {
                dataflow_id = dataflow_id,
                node_id = cmd_result.node_id or payload.node_id,
                parent_node_id = payload.parent_node_id,
                op_type = cmd_type,
                updated_at = now_ts,
                node_type = payload.node_type,
                status = payload.status,
                metadata = payload.metadata,
                deleted = cmd_type == ops.COMMAND_TYPES.DELETE_NODE
            }

            commit._send_process_message(user_process, "dataflow:" .. dataflow_id, node_update)

        -- Track workflow operations
        elseif cmd_type == ops.COMMAND_TYPES.CREATE_WORKFLOW or
               cmd_type == ops.COMMAND_TYPES.UPDATE_WORKFLOW or
               cmd_type == ops.COMMAND_TYPES.COMPLETE_WORKFLOW or
               cmd_type == ops.COMMAND_TYPES.PASSIVATE_WORKFLOW or
               cmd_type == ops.COMMAND_TYPES.DELETE_WORKFLOW then

            has_workflow_changes = true
        end

        ::continue::
    end

    -- Send workflow event ONLY if no node events and there are workflow changes
    if not has_node_events and has_workflow_changes then
        commit._send_process_message(user_process, "dataflow:" .. dataflow_id, {
            dataflow_id = dataflow_id,
            updated_at = now_ts
        })
    end
end

-- Execute commands directly with a transaction
-- @param tx (sql.Transaction): Database transaction to use
-- @param dataflow_id (string): ID of the dataflow to operate on
-- @param op_id (string): Operation ID (generated if nil)
-- @param commands (table): Array of command tables
-- @param options (table): Optional parameters
-- @return (table, string): Result of operations and error message if failed
function commit.tx_execute(tx, dataflow_id, op_id, commands, options)
    if not tx then
        return nil, "Transaction is required"
    end

    if not dataflow_id then
        return nil, "Dataflow ID is required"
    end

    if not commands or type(commands) ~= "table" or #commands == 0 then
        return nil, "Commands array cannot be empty"
    end

    -- Generate operation ID if not provided
    op_id = op_id or uuid.v7()
    options = options or {}

    -- Preprocess commands to handle COMMIT_COMMAND
    local processed_commands = {}
    local commit_ids = {} -- Track which commits we've processed
    local skipped_commit_ids = {}
    local seen_apply_commit_ids = {}

    -- First pass: Preprocess commands, expanding commits
    for i, command in ipairs(commands) do
        if command.type == consts.COMMAND.APPLY_COMMIT then
            local payload = command.payload or {}
            local commit_id = payload.commit_id

            if not commit_id then
                return nil, "Commit ID is required for COMMIT_COMMAND at index " .. i
            end

            -- A replay can hand us the same commit again. Skip anything already
            -- applied, and also collapse duplicate commit_ids in the same batch.
            if seen_apply_commit_ids[commit_id] then
                table.insert(skipped_commit_ids, commit_id)
                goto continue_command
            end
            seen_apply_commit_ids[commit_id] = true

            -- Claim before expanding the durable command. A SELECT followed by
            -- execution lets two orchestrators observe op_id = NULL and apply
            -- the same command concurrently. The conditional UPDATE is the
            -- portable compare-and-set fence: PostgreSQL serializes contenders,
            -- while SQLite admits one writer. A failed command rolls the claim
            -- back with the surrounding transaction.
            local claim_result, claim_err = sql.builder.update("dataflow_commits")
                :set("op_id", op_id)
                :where("commit_id = ?", commit_id)
                :where("dataflow_id = ?", dataflow_id)
                :where("op_id IS NULL")
                :run_with(tx)
                :exec()
            if claim_err then
                return nil, "Failed to claim commit: " .. claim_err .. " at index " .. i
            end

            local commit_query = sql.builder.select("*")
                :from("dataflow_commits")
                :where("commit_id = ?", commit_id)
                :where("dataflow_id = ?", dataflow_id)
                :limit(1)

            local executor = commit_query:run_with(tx)
            local commits, err_query = executor:query()

            if err_query then
                return nil, "Failed to query commit: " .. err_query .. " at index " .. i
            end

            if not commits or #commits == 0 then
                return nil, "Commit not found: " .. commit_id .. " at index " .. i
            end

            local commit_data = commits[1]

            if (claim_result.rows_affected or 0) == 0 then
                if commit_data.op_id == nil or tostring(commit_data.op_id) == "" then
                    return nil, "Commit could not be claimed: " .. commit_id .. " at index " .. i
                end
                table.insert(skipped_commit_ids, commit_id)
                goto continue_command
            end

            -- Add to tracking list
            table.insert(commit_ids, commit_id)

            -- Parse payload JSON
            local commit_payload
            if commit_data.payload and type(commit_data.payload) == "string" then
                local decoded, err = json.decode(commit_data.payload)
                if err then
                    return nil, "Failed to decode commit payload: " .. err
                end
                commit_payload = decoded
            else
                commit_payload = commit_data.payload
            end

            -- Extract commands from the commit payload
            local commit_commands = commit_payload.commands

            if not commit_commands then
                return nil, "No commands found in commit " .. commit_id .. " at index " .. i
            end

            -- Add all commit commands to our processed list
            for _, cmd in ipairs(commit_commands) do
                table.insert(processed_commands, cmd)
            end
        else
            -- Regular command, add as-is
            table.insert(processed_commands, command)
        end

        ::continue_command::
    end

    -- Add commands to update last_commit_id for any commits we processed
    for _, commit_id in ipairs(commit_ids) do
        -- Add command to update the dataflow's last_commit_id
        table.insert(processed_commands, {
            type = ops.COMMAND_TYPES.UPDATE_WORKFLOW,
            payload = {
                dataflow_id = dataflow_id,
                last_commit_id = commit_id
            }
        })
    end

    -- COMPLETE_WORKFLOW is a generation-fenced batch precondition. It must run
    -- first so a stale orchestrator cannot mutate node details before learning
    -- that a newer activation owns the workflow.
    local completion_count = 0
    local completion_index = nil
    for index, command in ipairs(processed_commands) do
        if command.type == ops.COMMAND_TYPES.COMPLETE_WORKFLOW then
            completion_count = completion_count + 1
            completion_index = index
        end
    end
    if completion_count > 1 then
        return nil, "COMPLETE_WORKFLOW may appear at most once in a command batch"
    end
    if completion_index ~= nil and completion_index ~= 1 then
        return nil, "COMPLETE_WORKFLOW must be the first command in a command batch"
    end

    -- Execute the processed operations within the provided transaction
    local result, err
    local completion_blocked = false
    if completion_index == 1 then
        result, err = ops.execute(tx, dataflow_id, op_id, { processed_commands[1] })
        local projection = result and result.results and result.results[1] or nil
        completion_blocked = not err and projection and projection.completed == false
        if not err and not completion_blocked and #processed_commands > 1 then
            local remaining = {}
            for index = 2, #processed_commands do remaining[#remaining + 1] = processed_commands[index] end
            local detail_result, detail_err = ops.execute(tx, dataflow_id, op_id, remaining)
            if detail_err then
                err = detail_err
            else
                for _, command_result in ipairs(detail_result.results or {}) do
                    table.insert(result.results, command_result)
                end
                result.changes_made = result.changes_made == true or detail_result.changes_made == true
            end
        end
    else
        result, err = ops.execute(tx, dataflow_id, op_id, processed_commands)
    end
    if err then
        return nil, err
    end

    -- A blocked completion is intentionally retryable. Release only claims
    -- owned by this operation; successful claims already carry their durable
    -- op_id from the compare-and-set above.
    if completion_blocked then
        for _, commit_id in ipairs(commit_ids) do
            local update_q = sql.builder.update("dataflow_commits")
                :set("op_id", sql.as.null())
                :where("commit_id = ?", commit_id)
                :where("dataflow_id = ?", dataflow_id)
                :where("op_id = ?", op_id)
            local update_exec = update_q:run_with(tx)
            local _, release_err = update_exec:exec()
            if release_err then
                return nil, "Failed to release blocked commit claim: " .. release_err
            end
        end
    elseif #commit_ids > 0 then
        -- Strip outbox payload and metadata once commands have been applied
        -- into dataflow_nodes/dataflow_data. Retaining commit_id and op_id
        -- preserves replay fencing and last_commit_id without duplicating
        -- multi-KB payloads on disk for the retention window.
        local chunk_size = 500
        for first = 1, #commit_ids, chunk_size do
            local last = math.min(first + chunk_size - 1, #commit_ids)
            local strip_q = sql.builder.update("dataflow_commits")
                :set("payload", "{}")
                :set("metadata", "{}")
                :where("dataflow_id = ?", dataflow_id)
                :where("op_id = ?", op_id)
            if first == last then
                strip_q = strip_q:where("commit_id = ?", commit_ids[first])
            else
                local placeholders = {}
                local chunk_ids = {}
                for idx = first, last do
                    placeholders[#placeholders + 1] = "?"
                    chunk_ids[#chunk_ids + 1] = commit_ids[idx]
                end
                strip_q = strip_q:where(
                    "commit_id IN (" .. table.concat(placeholders, ", ") .. ")",
                    unpack(chunk_ids))
            end
            local _, strip_err = strip_q:run_with(tx):exec()
            if strip_err then
                return nil, "Failed to strip applied commit payload: " .. strip_err
            end
        end
    end

    -- Add commit_ids to result for reference
    if #commit_ids > 0 then
        result.commit_ids = commit_ids
    end

    if #skipped_commit_ids > 0 then
        result.skipped_commit_ids = skipped_commit_ids
    end

    result.wake_index_changed = false
    for _, command_result in ipairs(type(result.results) == "table" and result.results or {}) do
        if type(command_result) == "table" and command_result.wake_index_changed == true then
            result.wake_index_changed = true
            break
        end
    end

    -- Handle publishing if enabled (default is true)
    if options.publish ~= false then
        commit.publish_updates(dataflow_id, op_id, result)
    end

    return result, nil
end

-- Execute commands directly (without using commit table)
-- Creates its own transaction and handles publishing
-- @param dataflow_id (string): ID of the dataflow to operate on
-- @param op_id (string): Operation ID (generated if nil)
-- @param commands (table): Array of command tables
-- @param options (table): Optional parameters
-- @return (table, string): Result of operations and error message if failed
function commit.execute(dataflow_id, op_id, commands, options)
    if not dataflow_id then
        return nil, "Dataflow ID is required"
    end

    if not commands then
        return nil, "Commands are required"
    end

    -- Ensure commands is always an array
    if type(commands) ~= "table" then
        return nil, "Commands must be an array of tables"
    end

    -- Check if commands is empty
    if #commands == 0 then
        return nil, "Commands array cannot be empty"
    end

    -- Generate operation ID if not provided
    op_id = op_id or uuid.v7()
    options = options or {}

    -- Get database connection
    local db, err_db = get_db()
    if err_db then
        return nil, err_db
    end

    -- Begin transaction
    local tx, err_tx = db:begin()
    if err_tx then
        db:release()
        return nil, "Failed to begin transaction: " .. err_tx
    end

    -- Execute the operations
    local result, err_op = commit.tx_execute(tx, dataflow_id, op_id, commands, { publish = false })

    -- Handle errors
    if err_op then
        tx:rollback()
        db:release()
        return nil, err_op
    end

    -- Commit the transaction
    local success, err_commit = tx:commit()
    if err_commit then
        tx:rollback()
        db:release()
        return nil, "Failed to commit transaction: " .. err_commit
    end

    -- Release the connection
    db:release()

    for _, command_result in ipairs(result.results or {}) do
        local command = command_result.input or {}
        local payload = command.payload or {}
        if command_result.failure then
            local metadata = command_result.failure.metadata
            if type(metadata) == "string" then metadata = json.decode(metadata) end
            metadata = type(metadata) == "table" and metadata or {}
            local failure = metadata.error or metadata.error_message
            local failure_kind = type(failure) == "table" and (failure.code or failure.kind) or nil
            local failure_message = type(failure) == "table" and failure.message or failure
            logger:warn("Node failed", {
                dataflow_id = dataflow_id,
                node_id = command_result.node_id,
                node_type = command_result.failure.node_type,
                error_kind = type(failure_kind) == "string" and failure_kind or "NodeFailed",
                error_message = type(failure_message) == "string" and failure_message or "Node failed",
            })
        end
        if command.type == consts.COMMAND_TYPES.COMPLETE_WORKFLOW and command_result.completed == true and
            payload.status == consts.STATUS.COMPLETED_FAILURE then
            local failure = (payload.metadata or {}).error
            if type(failure) == "string" then
                local decoded = json.decode(failure)
                if type(decoded) == "table" then failure = decoded end
            end
            local failure_message = type(failure) == "table" and failure.message or failure
            logger:error("Workflow failed", {
                dataflow_id = command_result.dataflow_id or dataflow_id,
                error_kind = "WorkflowFailed",
                error_message = type(failure_message) == "string" and failure_message or "Workflow failed",
            })
        end
    end

    local wake_index_changed = result.wake_index_changed == true
    result.wake_index_changed = nil
    if wake_index_changed then
        local notified, notify_err = pcall(notify_wake_index, dataflow_id)
        if not notified then result.notify_error = tostring(notify_err) end
    end

    -- Handle publishing if enabled (default is true)
    if options.publish ~= false then
        commit.publish_updates(dataflow_id, op_id, result)
    end

    -- Return the result
    return result, nil
end

-- Create a commit in the database and send a notification
-- @param dataflow_id (string): ID of the dataflow to operate on
-- @param op_id (string): Operation ID (generated if nil)
-- @param commands (table): Array of command tables
-- @param context (table): Optional context data
-- @return (table, string): Result of the commit operation or error
function commit.submit(dataflow_id, op_id, commands, context)
    -- Validate inputs
    if not dataflow_id or dataflow_id == "" then
        return nil, "Dataflow ID is required"
    end

    if not commands or (type(commands) ~= "table") then
        return nil, "Commands must be a table or array of commands"
    end

    -- Generate op_id if not provided
    op_id = op_id or uuid.v7()

    -- Create payload for commit
    local payload = {
        op_id = op_id,
        commands = commands
    }

    -- Create commit in database using modified commit_repo that doesn't update last_commit_id
    local commit_id = uuid.v7()
    local commit_result, err = commit._create_commit_only(commit_id, dataflow_id, payload)
    if err then
        return nil, "Failed to create commit: " .. err
    end

    commit._send_process_message("dataflow." .. dataflow_id, consts.MESSAGE_TOPIC.COMMIT, {
        commit_id = commit_id,
        context = context or {},
    })

    return {
        commit_id = commit_id,
        activation_generation = commit_result.activation_generation,
        notify_errors = commit_result.notify_errors,
    }, nil
end

-- Internal function to create commit without updating last_commit_id
-- This is what submit() should use instead of commit_repo.create()
function commit._create_commit_only(commit_id, dataflow_id, payload, metadata)
    if not commit_id then
        return nil, "Commit ID is required"
    end

    if not dataflow_id then
        return nil, "Dataflow ID is required"
    end

    if not payload then
        return nil, "Payload is required"
    end

    local db, err_db = get_db()
    if err_db then
        return nil, err_db
    end

    -- Process payload - encode tables as JSON
    local payload_json
    if type(payload) == "table" then
        local encoded, err = json.encode(payload)
        if err then
            db:release()
            return nil, "Failed to encode payload: " .. err
        end
        payload_json = encoded
    else
        payload_json = tostring(payload)
    end
    -- Storage boundary: the commit payload carries node content verbatim and
    -- external bytes must not fail the write.
    payload_json = encoding.ensure_utf8(payload_json)

    -- Process metadata - encode tables as JSON or use empty object
    local metadata_json = "{}"
    if metadata ~= nil then
        if type(metadata) == "table" then
            local encoded, err = json.encode(metadata)
            if err then
                db:release()
                return nil, "Failed to encode metadata: " .. err
            end
            metadata_json = encoded
        elseif type(metadata) == "string" then
            metadata_json = metadata
        end
    end
    metadata_json = encoding.ensure_utf8(metadata_json)

    -- Create timestamp
    local created_at = time.now():format(time.RFC3339NANO)

    -- Begin transaction
    local tx, err_tx = db:begin()
    if err_tx then
        db:release()
        return nil, "Failed to begin transaction: " .. err_tx
    end

    -- Insert the commit record only (don't update dataflow's last_commit_id)
    local insert_query = sql.builder.insert("dataflow_commits")
        :set_map({
            commit_id = commit_id,
            dataflow_id = dataflow_id,
            op_id = sql.as.null(),
            payload = payload_json,
            metadata = metadata_json,
            created_at = created_at
        })

    local executor = insert_query:run_with(tx)
    local result, err_exec = executor:exec()

    if err_exec then
        tx:rollback()
        db:release()
        return nil, "Failed to create commit: " .. err_exec
    end

    -- Project every durable trigger in the same transaction as its outbox
    -- commit. Keys are transition identities, never timestamps or result data.
    local commands = type(payload) == "table" and payload.commands or {}
    local wake_index_changed = false
    local activation_changed = false
    local activation_generation = nil
    for _, command in ipairs(type(commands) == "table" and commands or {}) do
        local row = type(command) == "table" and command or {}
        local body = type(row.payload) == "table" and row.payload or {}
        if row.type == consts.COMMAND_TYPES.CREATE_DATA and body.data_type == consts.DATA_TYPE.NODE_SIGNAL then
            local signal_data_id = body.data_id
            if type(signal_data_id) == "string" and signal_data_id ~= "" then
                local activation, activation_err = activation_repo.activate_for_signal_tx(
                    tx, dataflow_id, "signal:" .. signal_data_id, created_at, created_at)
                if activation_err then
                    tx:rollback(); db:release()
                    return nil, "Failed to project signal activation: " .. tostring(activation_err)
                end
                if activation and activation.terminal then
                    tx:rollback(); db:release()
                    return nil, "Signal rejected because dataflow is terminal: " .. tostring(activation.status)
                end
                if activation and activation.wake_inserted then
                    wake_index_changed = true
                    activation_changed = activation.changed == true
                end
                activation_generation = activation and activation.generation or activation_generation
            end
        elseif row.type == consts.COMMAND_TYPES.CREATE_DATA and body.data_type == consts.DATA_TYPE.NODE_YIELD and
            type(body.content) == "table" and type(body.content.yield_context) == "table" then
            local deadline = body.content.yield_context.timeout_deadline
            local yield_id = body.content.yield_id or body.key
            if type(deadline) == "string" and deadline ~= "" and type(yield_id) == "string" and yield_id ~= "" then
                local wake, wake_err = activation_repo.register_yield_wake_tx(
                    tx, dataflow_id, yield_id, deadline)
                if wake_err then
                    tx:rollback(); db:release()
                    return nil, "Failed to project yield wake: " .. tostring(wake_err)
                end
                wake_index_changed = wake_index_changed or wake.changed == true
            end
        end
    end

    -- Commit transaction
    local _, err_commit = tx:commit()
    if err_commit then
        tx:rollback()
        db:release()
        return nil, "Failed to commit transaction: " .. err_commit
    end

    db:release()

    local notify_errors = {}
    if activation_changed then
        local called, notify_ok, notify_err = pcall(
            commit.notify_activation, dataflow_id, activation_generation)
        if not called then
            table.insert(notify_errors, tostring(notify_ok))
        elseif notify_err then
            table.insert(notify_errors, tostring(notify_err))
        end
    elseif wake_index_changed then
        local called, notify_err = pcall(notify_wake_index, dataflow_id)
        if not called then table.insert(notify_errors, tostring(notify_err)) end
    end

    -- Return the created commit
    return {
        commit_id = commit_id,
        dataflow_id = dataflow_id,
        payload = payload,
        metadata = type(metadata) == "table" and metadata or {},
        created_at = created_at,
        activation_generation = activation_generation,
        notify_errors = #notify_errors > 0 and notify_errors or nil,
    }
end

-- Get pending commits for a dataflow that need to be processed
-- @param dataflow_id (string): ID of the dataflow
-- @return (table, string): Array of commit IDs or error message
function commit.get_pending_commits(dataflow_id)
    if not dataflow_id or dataflow_id == "" then
        return nil, "Dataflow ID is required"
    end

    -- Get the dataflow to find the last processed commit
    local db, err_db = get_db()
    if err_db then
        return nil, err_db
    end

    local query = sql.builder.select("last_commit_id")
        :from("dataflows")
        :where("dataflow_id = ?", dataflow_id)
        :limit(1)

    local executor = query:run_with(db)
    local results, err_query = executor:query()

    if err_query then
        db:release()
        return nil, "Failed to query dataflow: " .. err_query
    end

    -- Query for pending (unprocessed) commits - op_id is NULL for submitted but not yet applied commits
    local commits_query = sql.builder.select("commit_id")
        :from("dataflow_commits")
        :where("dataflow_id = ?", dataflow_id)
        :where("op_id IS NULL")
        :order_by("commit_id ASC")

    executor = commits_query:run_with(db)
    results, err_query = executor:query()
    db:release()

    if err_query then
        return nil, "Failed to query pending commits: " .. err_query
    end

    local commit_ids = {}
    for _, row in ipairs(results or {}) do
        table.insert(commit_ids, row.commit_id)
    end

    return commit_ids, nil
end

return commit
