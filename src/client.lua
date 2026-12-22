local uuid = require("uuid")
local time = require("time")
local consts = require("dataflow_consts")
local approval = require("approval")
local failure = require("failure")
local json = require("json")
local dataflow_repo = require("dataflow_repo")
local commit = require("commit")
local data_reader = require("data_reader")
local funcs = require("funcs")
local security = require("security")
local execution_frame = require("execution_frame")

-- Get default dependencies
local function get_default_deps()
    return {
        dataflow_repo = dataflow_repo,
        commit = commit,
        data_reader = data_reader,
        process = process,
        funcs = funcs,
        security = security,
        execution_frame = execution_frame
    }
end

local client = {}
local methods = {}
local mt = { __index = methods }

local TERMINAL_STATUS = {
    [consts.STATUS.COMPLETED_SUCCESS] = true,
    [consts.STATUS.COMPLETED_FAILURE] = true,
    [consts.STATUS.CANCELLED] = true,
    [consts.STATUS.TERMINATED] = true
}

local function has_actor_context(value)
    return (type(value) == "string" and value ~= "") or
        (type(value) == "table" and next(value) ~= nil)
end

function methods:_capture_identity()
    local result, capture_err = self._deps.execution_frame.capture()
    if capture_err then
        return nil, capture_err
    end
    if type(result) ~= "table" then
        return nil, "execution identity capture returned invalid result"
    end
    if type(result.actor_id) ~= "string" or result.actor_id == "" then
        return nil, "execution identity capture returned no actor"
    end
    if result.actor_id ~= self._actor_id then
        return nil, "execution identity capture actor mismatch"
    end
    if type(result.actor_context) ~= "string" or result.actor_context == "" then
        return nil, "execution identity capture returned no context"
    end
    return {
        actor_id = result.actor_id,
        actor_context = result.actor_context,
    }, nil
end

-- Constructor
function client.new(deps)
    deps = deps or get_default_deps()

    -- Get current security actor
    local actor = deps.security.actor()

    if not actor then
        return nil, "No current security actor available"
    end

    local scope = deps.security.scope()
    if not scope then
        return nil, "No current security scope available"
    end

    -- Get actor ID
    local actor_id = actor:id()

    -- Validate actor ID is not empty
    if not actor_id or actor_id == "" then
        return nil, "Actor ID cannot be empty"
    end

    local instance = {
        _actor = actor,
        _actor_id = actor_id,
        _scope = scope,
        _deps = deps
    }

    return setmetatable(instance, mt) :: any, nil
end

function methods:_owned_workflow(dataflow_id)
    if not dataflow_id or dataflow_id == "" then
        return nil, "Workflow ID is required"
    end

    local workflow, err = self._deps.dataflow_repo.get_by_user(dataflow_id, self._actor_id)
    if err or type(workflow) ~= "table" then
        return nil, failure.prefix("failed to load owned workflow: ", err or "workflow not found")
    end
    if workflow.actor_id ~= self._actor_id then
        return nil, "workflow actor differs from current actor"
    end

    return workflow, nil
end

local function handler_authority(self, handler)
    if type(handler) ~= "string" or handler == "" then
        return errors.new({ kind = errors.INVALID, message = "A Dataflow owner handler ID is required" })
    end
    if self._scope:evaluate(self._actor, "dataflow.retention", handler) ~= "allow" then
        return errors.new({ kind = errors.PERMISSION_DENIED, message = "Dataflow retention permission is required" })
    end
end

function methods:list_finished(handler, after, limit)
    local err = handler_authority(self, handler)
    if err then return nil, err end
    limit = limit or 100
    if type(limit) ~= "number" or limit < 1 or limit > 1000 or limit % 1 ~= 0
        or (after ~= nil and (type(after) ~= "string" or after == "")) then
        return nil, errors.new({ kind = errors.INVALID, message = "Invalid Dataflow retention page" })
    end
    return self._deps.dataflow_repo.list_finished(handler, after, limit)
end

function methods:delete_finished(dataflow_id, handler)
    if type(dataflow_id) ~= "string" or dataflow_id == "" then
        return nil, errors.new({ kind = errors.INVALID, message = "A Dataflow ID is required" })
    end
    if handler ~= nil then
        local err = handler_authority(self, handler)
        if err then return nil, err end
    end
    return self._deps.dataflow_repo.delete_finished(dataflow_id, self._actor_id, handler)
end

function methods:_ensure_workflow_context(workflow)
    if type(workflow) ~= "table" then return nil, "workflow is required" end
    if has_actor_context(workflow.actor_context) then
        return workflow, nil
    end
    local identity, identity_err = self:_capture_identity()
    if identity_err then return nil, identity_err end
    if type(self._deps.dataflow_repo.capture_context_if_empty) ~= "function" then
        return nil, "workflow execution context upgrade is unavailable"
    end
    local persisted, persist_err = self._deps.dataflow_repo.capture_context_if_empty(
        workflow.dataflow_id, self._actor_id, identity.actor_context)
    if persist_err or type(persisted) ~= "table" then
        return nil, failure.prefix("failed to persist workflow execution context: ",
            persist_err or "invalid persistence result")
    end
    if persisted.actor_id ~= self._actor_id then
        return nil, "persisted workflow actor differs from current actor"
    end
    if not has_actor_context(persisted.actor_context) then
        return nil, "persisted workflow execution context is empty"
    end
    return persisted, nil
end

function methods:_actor_for_workflow(dataflow_id)
    local workflow, err = self:_owned_workflow(dataflow_id)
    if not workflow then
        return nil, err
    end
    if TERMINAL_STATUS[workflow.status] then return self._actor, nil end
    workflow, err = self:_ensure_workflow_context(workflow)
    if not workflow then return nil, err end
    return self._actor, nil
end

-- Create workflow with optional commands and options
function methods:create_workflow(commands, options)
    commands = commands or {}
    options = options or {}

    local dataflow_id = options.dataflow_id or uuid.v7()
    local workflow_type = options.type or "workflow"
    local metadata = options.metadata or {}

    -- Preserve the legacy completion-hook reference across orchestrator lives.
    -- Delivery is best-effort; new flows should model completion as an explicit
    -- terminal node in the graph instead of relying on this compatibility hook.
    if type(options.on_complete) == "string" and options.on_complete ~= "" then
        metadata.on_complete = options.on_complete
    end

    local guard = approval.current()
    if guard ~= nil then metadata[approval.KEY] = guard end

    -- Create workflow command
    local identity_row, identity_err = self:_capture_identity()
    if identity_err then return nil, identity_err end

    local workflow_command = {
        type = consts.COMMAND_TYPES.CREATE_WORKFLOW,
        payload = {
            dataflow_id = dataflow_id,
            type = workflow_type,
            actor_id = self._actor_id,
            actor_context = identity_row.actor_context,
            metadata = metadata
        }
    }

    -- Combine workflow command with additional commands
    local all_commands = { workflow_command }
    for _, cmd in ipairs(commands) do
        table.insert(all_commands, cmd)
    end

    -- Execute commands
    local result, err = self._deps.commit.execute(dataflow_id, uuid.v7(), all_commands)
    if err then
        return nil, err
    end

    return dataflow_id, nil
end

local function terminal_activation_error(activation)
    return "Failed to activate workflow in terminal state: " .. tostring(activation.status)
end

-- Persist a durable activation request. A terminal workflow accepts none and
-- answers its status.
function methods:_request_activation(dataflow_id, options, commit_options)
    local launch_args = {
        dataflow_id = dataflow_id
    }

    if options.init_func_id then
        launch_args.init_func_id = options.init_func_id
    end

    if options.on_complete then
        launch_args.on_complete = options.on_complete
    end

    local activation, activation_err = self._deps.commit.request_activation(
        dataflow_id, launch_args, commit_options)
    if activation_err then
        return nil, failure.prefix("Failed to activate workflow: ", activation_err)
    end
    if type(activation) ~= "table" then
        return nil, "Failed to activate workflow: invalid activation result"
    end
    if activation.terminal == true then
        return { dataflow_id = dataflow_id, terminal = true, status = activation.status }, nil
    end
    return {
        dataflow_id = dataflow_id,
        terminal = false,
        generation = tonumber(activation.generation),
        launch_args = launch_args,
    }, nil
end

-- Check ownership and persist the activation that wait() runs. The activation
-- is durable when this returns, and the caller owns its start: it passes the
-- activation to wait() or to release(). The overseer's safety scan starts an
-- activation whose caller is gone.
function methods:activate(dataflow_id, options)
    options = options or {}

    if not dataflow_id or dataflow_id == "" then
        return nil, "Dataflow ID is required"
    end

    local _, actor_err = self:_actor_for_workflow(dataflow_id)
    if actor_err then
        return nil, failure.prefix("Failed to execute workflow: ", actor_err)
    end

    -- Notifying the overseer here would let it start the orchestrator before
    -- wait() registers its own.
    local activation, activation_err = self:_request_activation(dataflow_id, options, { notify = false })
    if not activation then return nil, activation_err end
    local generation = activation.generation
    if not activation.terminal and (not generation or generation < 1 or generation % 1 ~= 0) then
        return nil, "Failed to activate workflow: invalid activation generation"
    end
    return activation, nil
end

-- Hand an activation to the overseer, which starts the workflow.
function methods:release(activation)
    if type(activation) ~= "table" then
        return nil, "Workflow activation is required"
    end
    if activation.terminal == true then return true, nil end
    return self._deps.commit.notify_activation(activation.dataflow_id, activation.generation)
end

-- Run an activation in the caller and return the workflow result. When another
-- orchestrator owns the workflow, the result is pending.
function methods:wait(activation, options)
    if type(activation) ~= "table" then
        return nil, "Workflow activation is required"
    end
    if activation.terminal == true then
        return nil, terminal_activation_error(activation)
    end
    options = options or {}
    local fetch_output = options.fetch_output
    if fetch_output == nil then
        fetch_output = true
    end
    local dataflow_id = activation.dataflow_id

    local orchestrator_args = { activation_generation = activation.generation }
    for key, value in pairs(activation.launch_args) do orchestrator_args[key] = value end

    local executor = self._deps.funcs.new()
        :with_actor(self._actor)
        :with_scope(self._scope)

    local call_ok, orch_result, err = pcall(function()
        return executor:call(consts.ORCHESTRATOR, orchestrator_args)
    end)

    if not call_ok then
        pcall(self.release, self, activation)
        return nil, failure.prefix("Failed to execute workflow: ", orch_result)
    end

    if err then
        pcall(self.release, self, activation)
        return nil, failure.prefix("Failed to execute workflow: ", err)
    end

    if not orch_result then
        pcall(self.release, self, activation)
        return nil, "No result returned from orchestrator"
    end

    -- Build consistent result format
    local result = {
        success = orch_result.success,
        dataflow_id = orch_result.dataflow_id or dataflow_id,
        data = nil,
        error = orch_result.error,
        error_details = orch_result.error_details,
        pending = orch_result.pending == true,
        passivated = orch_result.passivated == true,
    }

    -- Handle workflow failure: return both result AND error so callers can
    -- use either pattern: `if err then` or `if not result.success then`.
    if not orch_result.success then
        local err_message = result.error or "Workflow failed"
        result.error = err_message
        return result, errors.new({
            message = err_message,
            kind = "WorkflowFailed",
            details = {
                dataflow_id = result.dataflow_id,
                success = false,
                error_details = result.error_details
            }
        })
    end


    if result.pending then
        return result, nil
    end

    -- Handle successful workflow - fetch outputs if requested
    if fetch_output then
        local outputs, output_err = self:output(dataflow_id)
        if output_err then
            return nil, failure.prefix("Failed to fetch workflow outputs: ", output_err)
        end
        result.data = outputs
    end

    return result, nil
end

-- Execute workflow synchronously
function methods:execute(dataflow_id, options)
    local activation, err = self:activate(dataflow_id, options)
    if not activation then return nil, err end
    return self:wait(activation, options)
end

-- Get workflow output data as key=>value pairs
function methods:output(dataflow_id)
    if not dataflow_id or dataflow_id == "" then
        return nil, "Dataflow ID is required"
    end

    if not self._deps.data_reader then
        return nil, "Data reader dependency not available"
    end

    -- Fetch all workflow outputs with error handling
    local output_data, output_err = self._deps.data_reader.with_dataflow(dataflow_id)
        :with_data_types(consts.DATA_TYPE.WORKFLOW_OUTPUT)
        :fetch_options({ replace_references = true })
        :all()

    if output_err then
        return nil, failure.prefix("Failed to fetch workflow outputs: ", output_err)
    end

    if not output_data or #output_data == 0 then
        return {}, nil -- Return empty table if no outputs
    end

    local outputs = {}
    local root_output = nil

    for _, data in ipairs(output_data) do
        local key = data.key or ""
        local content = data.content

        -- Parse JSON content if it's a string
        if type(content) == "string" and data.content_type == consts.CONTENT_TYPE.JSON then
            local decoded, decode_err = json.decode(content)
            if not decode_err then
                content = decoded
            end
        end

        if key == "" then
            -- Root output - store separately
            root_output = content
        else
            -- Named output
            outputs[key] = content
        end
    end

    -- If we have a root output and no named outputs, return the root content directly
    if root_output and next(outputs) == nil then
        return root_output, nil
    end

    -- If we have a root output and named outputs, include root as special key
    if root_output then
        outputs[""] = root_output
    end

    return outputs, nil
end

-- The artifacts the agents of a workflow created through their tool control
-- (data of type artifact written by the agent node), as
-- { title, content, content_type, type, description, instructions = false } in the reader's order.
function methods:artifacts(dataflow_id)
    if not dataflow_id or dataflow_id == "" then
        return nil, "Dataflow ID is required"
    end
    if not self._deps.data_reader then
        return nil, "Data reader dependency not available"
    end

    local rows, rows_err = self._deps.data_reader.with_dataflow(dataflow_id)
        :with_data_types(consts.DATA_TYPE.ARTIFACT)
        :all()
    if rows_err then
        return nil, failure.prefix("Failed to fetch workflow artifacts: ", rows_err)
    end

    local artifacts = {}
    for _, row in ipairs(rows or {}) do
        local metadata = type(row.metadata) == "table" and row.metadata or {}
        if metadata.created_in_control and type(row.content) == "string" then
            table.insert(artifacts, {
                title = metadata.title or row.key or "Untitled",
                content = row.content,
                content_type = row.content_type,
                type = metadata.artifact_type,
                description = metadata.comment,
                -- The chat that delegated shows it as its own artifact message: its
                -- agent never saw the call that made it, so it cannot place an embed tag.
                instructions = false,
            })
        end
    end
    return artifacts, nil
end

-- Start workflow asynchronously
function methods:start(dataflow_id, options)
    options = options or {}

    if not dataflow_id or dataflow_id == "" then
        return nil, "Dataflow ID is required"
    end
    local workflow, ownership_err = self:_owned_workflow(dataflow_id)
    if not workflow then return nil, failure.prefix("Failed to authorize workflow activation: ", ownership_err) end
    if TERMINAL_STATUS[workflow.status] then
        return nil, "Failed to activate workflow in terminal state: " .. tostring(workflow.status)
    end
    workflow, ownership_err = self:_ensure_workflow_context(workflow)
    if not workflow then return nil, failure.prefix("Failed to prepare workflow activation: ", ownership_err) end

    local activation, activation_err = self:_request_activation(dataflow_id, options)
    if not activation then return nil, activation_err end
    if activation.terminal then return nil, terminal_activation_error(activation) end

    return dataflow_id, nil
end

-- Cancel workflow
function methods:cancel(dataflow_id, timeout)
    if not dataflow_id or dataflow_id == "" then
        return false, "Workflow ID is required"
    end

    timeout = timeout or "30s"

    -- Verify workflow exists and user has access
    local workflow, err = self._deps.dataflow_repo.get_by_user(dataflow_id, self._actor_id)
    if err then
        return false, err
    end

    if not workflow then
        return false, "Workflow not found"
    end

    -- Check if workflow can be cancelled
    local cancellable_states = {
        [consts.STATUS.PENDING] = true,
        [consts.STATUS.RUNNING] = true,
        [consts.STATUS.WAITING] = true
    }

    if not cancellable_states[workflow.status] then
        return false, "Workflow cannot be cancelled in current state: " .. workflow.status
    end

    -- Persist the business outcome before touching the runtime process. A
    -- process CANCEL is also used during application shutdown and therefore
    -- cannot itself carry cancellation semantics.
    local _result, update_err = self._deps.commit.execute(dataflow_id, uuid.v7(), {
        {
            type = consts.COMMAND_TYPES.UPDATE_WORKFLOW,
            payload = {
                status = consts.STATUS.CANCELLED,
                metadata = {
                    cancelled_at = time.now():format(time.RFC3339),
                    cancelled_by = self._actor_id,
                },
            },
        },
    })
    if update_err then return false, failure.prefix("Failed to cancel workflow: ", update_err) end

    local pid = self._deps.process.registry.lookup("dataflow." .. dataflow_id)
    local process_cancelled = false
    local cancel_error = nil
    if pid then
        local success, cancel_err = self._deps.process.cancel(pid, timeout)
        process_cancelled = success == true
        cancel_error = success and nil or tostring(cancel_err or "unknown error")
    end

    return true, nil, {
        dataflow_id = dataflow_id,
        timeout = timeout,
        process_cancelled = process_cancelled,
        status_updated = true,
        cancel_error = cancel_error,
        message = pid and "Workflow cancelled; runtime stop requested" or
            "Workflow cancelled without a live process",
    }
end

-- Terminate workflow
function methods:terminate(dataflow_id)
    if not dataflow_id or dataflow_id == "" then
        return false, "Workflow ID is required"
    end

    -- Verify workflow exists and user has access
    local workflow, err = self._deps.dataflow_repo.get_by_user(dataflow_id, self._actor_id)
    if err then
        return false, err
    end

    if not workflow then
        return false, "Workflow not found"
    end

    -- Check if workflow is already finished
    local finished_states = {
        [consts.STATUS.COMPLETED_SUCCESS] = true,
        [consts.STATUS.COMPLETED_FAILURE] = true,
        [consts.STATUS.CANCELLED] = true,
        [consts.STATUS.TERMINATED] = true
    }

    if finished_states[workflow.status] then
        return false, "Workflow already finished with status: " .. workflow.status
    end

    local info = {
        dataflow_id = dataflow_id,
        process_terminated = false,
        status_updated = false
    }

    -- Persist the terminal state first so an EXIT can never race the overseer
    -- into projecting an operational failure over an administrative outcome.
    local update_commands = {
        {
            type = consts.COMMAND_TYPES.UPDATE_WORKFLOW,
            payload = {
                status = consts.STATUS.TERMINATED,
                metadata = {
                    terminated_at = time.now():format(time.RFC3339),
                    terminated_by = self._actor_id
                }
            }
        }
    }

    local result, update_err = self._deps.commit.execute(dataflow_id, uuid.v7(), update_commands)
    if update_err then
        return false, failure.prefix("Failed to update workflow status: ", update_err), info
    end

    info.status_updated = true

    local pid = self._deps.process.registry.lookup("dataflow." .. dataflow_id)
    if pid then
        local terminate_success, terminate_err = self._deps.process.terminate(pid)
        if terminate_success then
            info.process_terminated = true
        else
            info.terminate_error = terminate_err
        end
    end
    return true, nil, info
end

-- Get workflow status
function methods:get_status(dataflow_id)
    if not dataflow_id or dataflow_id == "" then
        return nil, "Workflow ID is required"
    end

    -- Get workflow with actor verification
    local workflow, err = self._deps.dataflow_repo.get_by_user(dataflow_id, self._actor_id)
    if err then
        return nil, err
    end

    if not workflow then
        return nil, "Workflow not found"
    end

    return workflow.status, nil
end

-- Send a signal to a waiting signal node. commit.submit atomically persists the
-- signal activation and owns the post-commit overseer notification.
function methods:signal(dataflow_id, signal_id, data)
    if not dataflow_id or dataflow_id == "" then
        return nil, "Workflow ID is required"
    end
    if not signal_id or signal_id == "" then
        return nil, "Signal ID is required"
    end

    local workflow, get_err = self:_owned_workflow(dataflow_id)
    if get_err or not workflow then
        return nil, errors.new({
            message = "Cannot signal workflow: " .. (get_err or "not found"),
            kind = "WorkflowNotFound",
            details = { dataflow_id = dataflow_id }
        })
    end
    if TERMINAL_STATUS[workflow.status] then
        return nil, errors.new({
            message = "Cannot signal workflow in terminal state: " .. tostring(workflow.status),
            kind = "WorkflowTerminal",
            details = { dataflow_id = dataflow_id, status = workflow.status }
        })
    end
    workflow, get_err = self:_ensure_workflow_context(workflow)
    if not workflow then return nil, failure.prefix("Cannot signal workflow: ", get_err) end

    -- 1. Write signal commit to outbox (durable, survives crashes)
    local op_id = uuid.v7()
    local result, err = self._deps.commit.submit(dataflow_id, op_id, {
        {
            type = consts.COMMAND_TYPES.CREATE_DATA,
            payload = {
                data_id = uuid.v7(),
                data_type = consts.DATA_TYPE.NODE_SIGNAL,
                content = data or {},
                content_type = consts.CONTENT_TYPE.JSON,
                key = signal_id,
            }
        }
    })

    if err then
        return nil, failure.prefix("Failed to send signal: ", err)
    end

    return result, nil
end

-- Ensure the desired activation exists and notify the overseer. A registered
-- orchestrator PID remains observable for compatibility; a newly accepted
-- activation is explicitly pending and is never represented as a PID.
function methods:revive(dataflow_id)
    if not dataflow_id or dataflow_id == "" then
        return nil, "Workflow ID is required"
    end
    local workflow, ownership_err = self:_owned_workflow(dataflow_id)
    if not workflow then return nil, failure.prefix("Failed to authorize workflow revival: ", ownership_err) end
    if TERMINAL_STATUS[workflow.status] then
        return nil, nil, {
            accepted = false,
            pending = false,
            terminal = true,
            status = workflow.status,
            spawned = false,
        }
    end

    local pid = self._deps.process.registry.lookup("dataflow." .. dataflow_id)
    if pid then
        return pid, nil, {
            accepted = true,
            pending = false,
            existing = true,
            spawned = false,
        }
    end

    workflow, ownership_err = self:_ensure_workflow_context(workflow)
    if not workflow then return nil, failure.prefix("Failed to prepare workflow revival: ", ownership_err) end

    local activation, activation_err = self._deps.commit.request_activation(dataflow_id, {
        dataflow_id = dataflow_id
    })
    if activation_err then
        return nil, activation_err
    end
    if type(activation) ~= "table" then
        return nil, "invalid activation result"
    end
    if activation.terminal == true then
        return nil, nil, {
            accepted = false,
            pending = false,
            terminal = true,
            status = activation.status,
            spawned = false,
        }
    end
    return nil, nil, {
        accepted = true,
        pending = true,
        dataflow_id = dataflow_id,
        generation = activation.generation,
        spawned = false,
    }
end

return client
