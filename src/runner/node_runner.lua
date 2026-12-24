local time = require("time")
local logger = require("logger"):named("dataflow.node_runner")
local pg = require("pg")
local activation_repo = require("activation_repo")
local commit = require("commit")
local consts = require("consts")
local dataflow_repo = require("dataflow_repo")
local execution_frame = require("execution_frame")

local M = {
    activation_repo = activation_repo,
    commit = commit,
    consts = consts,
    dataflow_repo = dataflow_repo,
    execution_frame = execution_frame,
    process = process,
    channel = channel,
    pg = pg,
    sql = require("sql"),
    time = time,
}

local NAME = "dataflow.node_runner"
local SCOPE_ID = "userspace.dataflow.runner:runners"
local GROUP = "wippy.dataflow:runners"
local TOPIC_CHANGED = "dataflow.activation.changed"
local TOPIC_EXECUTE = "dataflow.runner.execute"
local RUNTIME_EPOCH_ENV = "userspace.dataflow.env:runtime_epoch"
local OVERSEER_NAME = "dataflow.overseer"

local TERMINAL_STATUS = {
    [consts.STATUS.COMPLETED_SUCCESS] = true,
    [consts.STATUS.COMPLETED_FAILURE] = true,
    [consts.STATUS.CANCELLED] = true,
    [consts.STATUS.TERMINATED] = true,
}

type TrackedRun = {
    dataflow_id: string,
    generation: number,
    claim_epoch: string,
    pid: string,
}

type RunnerState = {
    scope: any,
    self_pid: string?,
    self_node: string?,
    runtime_epoch: string?,
    cursor: number,
    by_pid: { [string]: TrackedRun },
    by_dataflow: { [string]: TrackedRun },
}

local function is_not_found(err: any): boolean
    if err == nil then return false end
    local kind_ok, kind = pcall(function() return err:kind() end)
    if kind_ok and tostring(kind) == "NotFound" then return true end
    return string.lower(tostring(err)):find("not found", 1, true) ~= nil
end

local function is_already_monitoring(value: any): boolean
    return string.lower(tostring(value or "")):find("already monitoring", 1, true) ~= nil
end

local function is_terminal(status: any): boolean
    return TERMINAL_STATUS[tostring(status or "")] == true
end

local function now_value(): string
    return M.time.now():format(M.time.RFC3339NANO)
end

-- Extract a cluster node identifier from either a Wippy PID string
-- ("{node-2@app:processes|0x0014a}" or "node-2@app:processes|0x0014a") or a
-- composite claim epoch ("node-2|<runtime_epoch>"). Returns nil for local
-- single-node PIDs and plain UUID epochs.
function M.parse_node_id(value: any): string?
    if type(value) ~= "string" or value == "" then return nil end
    local pid_node = value:match("^%{?([^@|{}]+)@[^|{}]+|")
    if pid_node and pid_node ~= "" then return pid_node end
    local epoch_node = value:match("^([^|@{}]+)|.+$")
    if epoch_node and epoch_node ~= "" then return epoch_node end
    return nil
end

function M.make_claim_epoch(node_id: string?, runtime_epoch: string): string
    if type(node_id) == "string" and node_id ~= "" then
        return node_id .. "|" .. runtime_epoch
    end
    return runtime_epoch
end

-- Sorted deterministic round-robin selection over live runner PIDs.
function M.select_runner(members: { string }?, cursor: number, excluded_nodes: { [string]: boolean }?): (string?, number)
    local list: { string } = {}
    for _, raw in ipairs(members or {}) do
        local pid = tostring(raw or "")
        if pid ~= "" then
            local node_id = M.parse_node_id(pid)
            if not (excluded_nodes and node_id and excluded_nodes[node_id]) then
                table.insert(list, pid)
            end
        end
    end
    if #list == 0 then return nil, cursor end
    table.sort(list)
    local index = (cursor % #list) + 1
    return list[index], cursor + 1
end

function M.live_nodes_from_members(members: { string }?): { [string]: boolean }
    local nodes: { [string]: boolean } = {}
    for _, raw in ipairs(members or {}) do
        local node_id = M.parse_node_id(tostring(raw or ""))
        if node_id then nodes[node_id] = true end
    end
    return nodes
end

function M.new_state(self_pid: string?, runtime_epoch: string?): RunnerState
    return {
        scope = nil,
        self_pid = self_pid,
        self_node = M.parse_node_id(self_pid),
        runtime_epoch = runtime_epoch,
        cursor = 0,
        by_pid = {},
        by_dataflow = {},
    }
end

local function with_tx(fn: (any) -> (any?, string?)): (any?, string?)
    local db, db_err = M.sql.get(tostring(M.consts.APP_DB))
    if db_err then return nil, tostring(db_err) end
    local tx, begin_err = db:begin()
    if begin_err then
        db:release()
        return nil, tostring(begin_err)
    end
    local ok, result, op_err = pcall(fn, tx)
    if not ok or op_err then
        tx:rollback()
        db:release()
        return nil, not ok and tostring(result) or op_err
    end
    local committed, commit_err = tx:commit()
    if not committed or commit_err then
        tx:rollback()
        db:release()
        return nil, tostring(commit_err or "transaction did not commit")
    end
    db:release()
    return result, nil
end

M.with_tx = with_tx

local function load_runtime_epoch(): (string?, string?)
    local value, err = env.get(RUNTIME_EPOCH_ENV)
    if err then
        if is_not_found(err) then return nil, nil end
        return nil, tostring(err)
    end
    if value == nil or tostring(value) == "" then return nil, nil end
    return tostring(value), nil
end

M.load_runtime_epoch = load_runtime_epoch

local function lookup_owner(dataflow_id: string): (string?, string?)
    local ok, pid, err = pcall(M.process.registry.lookup, "dataflow." .. dataflow_id)
    if not ok then return nil, tostring(pid) end
    if pid == nil and err ~= nil then
        if is_not_found(err) then return nil, nil end
        return nil, tostring(err)
    end
    return pid and tostring(pid) or nil, nil
end

local function clone_launch_args(value: any): { [string]: any }
    local result: { [string]: any } = {}
    if type(value) == "table" then
        for key, item in pairs(value) do result[key] = item end
    end
    return result
end

local function failure_message(event: any): string
    local result = event and event.result or nil
    if result and result.error ~= nil then return tostring(result.error) end
    local value = result and result.value or nil
    if type(value) == "table" then
        if value.error ~= nil then return tostring(value.error) end
        if value.message ~= nil then return tostring(value.message) end
    end
    return "active orchestrator exited before reaching a durable terminal or waiting state"
end

local function untrack(state: RunnerState, tracked: TrackedRun?)
    if not tracked then return end
    if state.by_pid[tracked.pid] == tracked then
        state.by_pid[tracked.pid] = nil
    end
    if state.by_dataflow[tracked.dataflow_id] == tracked then
        state.by_dataflow[tracked.dataflow_id] = nil
    end
end

local function track(state: RunnerState, dataflow_id: string, generation: number, claim_epoch: string, pid: string)
    local previous = state.by_dataflow[dataflow_id]
    if previous then untrack(state, previous) end
    local record: TrackedRun = {
        dataflow_id = dataflow_id,
        generation = generation,
        claim_epoch = claim_epoch,
        pid = pid,
    }
    state.by_pid[pid] = record
    state.by_dataflow[dataflow_id] = record
end

local function ensure_epoch(state: RunnerState): (string?, string?)
    if state.runtime_epoch and state.runtime_epoch ~= "" then
        return state.runtime_epoch, nil
    end
    local epoch, err = M.load_runtime_epoch()
    if err then return nil, err end
    if not epoch then return nil, "dataflow runtime epoch is not ready" end
    state.runtime_epoch = epoch
    return epoch, nil
end

local function get_members(state: RunnerState): { string }
    if not state.scope then return {} end
    local ok, members, err = pcall(function()
        return state.scope:get_members(GROUP)
    end)
    if not ok or err or type(members) ~= "table" then
        if err then
            logger:debug("runner group member lookup failed", { error = tostring(err) })
        end
        return {}
    end
    return members :: { string }
end

local function monitor_owner(pid: string): (boolean, string?)
    local ok, monitored, monitor_err = pcall(M.process.monitor, pid)
    if ok and (monitored == true or is_already_monitoring(monitored) or is_already_monitoring(monitor_err)) then
        return true, nil
    end
    return false, not ok and tostring(monitored) or tostring(monitor_err or "monitor failed")
end

-- Execute a workflow activation locally on this node, guarded by atomic DB
-- ownership CAS (claim_epoch_tx) so racing nodes can never both spawn.
function M.execute_local(state: RunnerState, payload: any): (boolean?, string?)
    if type(payload) ~= "table" then return false, "execute payload must be a table" end
    local dataflow_id = type(payload.dataflow_id) == "string" and payload.dataflow_id or ""
    if dataflow_id == "" then return false, "dataflow_id is required" end

    local epoch, epoch_err = ensure_epoch(state)
    if not epoch then return false, epoch_err end

    local activation, activation_err = M.activation_repo.get(dataflow_id)
    if activation_err then return false, tostring(activation_err) end
    if not activation or activation.desired_active ~= true then
        return true, nil
    end
    local generation = tonumber(activation.generation)
    if not generation or generation < 1 or generation % 1 ~= 0 then
        return false, "invalid activation generation"
    end

    local workflow, workflow_err = M.dataflow_repo.get(dataflow_id)
    if workflow_err then return false, tostring(workflow_err) end
    if not workflow or is_terminal(workflow.status) then
        return true, nil
    end

    local reclaim_from_epoch = type(payload.reclaim_from_epoch) == "string" and
        payload.reclaim_from_epoch ~= "" and payload.reclaim_from_epoch or nil
    local reclaim_from_node = reclaim_from_epoch and M.parse_node_id(reclaim_from_epoch) or nil

    -- Check existing registry owner before claiming. On dead-node reclaim, ignore
    -- a stale EVENTUAL entry still attributed to the departed node.
    local existing_pid, lookup_err = lookup_owner(dataflow_id)
    if lookup_err then return false, "owner lookup failed: " .. lookup_err end
    if existing_pid then
        local existing_node = M.parse_node_id(existing_pid)
        if not (reclaim_from_node and existing_node == reclaim_from_node) then
            return true, nil
        end
    end

    local claim_token = M.make_claim_epoch(state.self_node, epoch)
    local observed_epoch = reclaim_from_epoch
    local claimed, claim_err = M.with_tx(function(tx)
        local result, err = M.activation_repo.claim_epoch_tx(
            tx, dataflow_id, generation, observed_epoch, claim_token, now_value())
        return result, err and tostring(err) or nil
    end)
    if claim_err then return false, tostring(claim_err) end
    if not claimed or claimed.claimed ~= true then
        -- Another runner or the overseer already claimed this generation.
        return true, nil
    end

    local actor, scope, frame_err = M.execution_frame.reconstruct(
        workflow.actor_id, workflow.actor_context)
    if frame_err or not actor or not scope then
        local _, fail_err = M.commit.fail_activation(dataflow_id, generation, {
            source = NAME,
            reason = "execution_frame_unavailable",
            message = tostring(frame_err or "missing actor or scope"),
            failed_at = now_value(),
        })
        if fail_err then return false, tostring(fail_err) end
        return true, nil
    end

    local args = clone_launch_args(activation.launch_args)
    args.dataflow_id = dataflow_id
    args.activation_generation = generation
    args.managed_by_runner = true
    if reclaim_from_node then
        args.reclaim_from_node = reclaim_from_node
    end

    local spawn_ok, spawn_pid, spawn_err = pcall(function()
        return M.process.with_context({})
            :with_name("dataflow." .. dataflow_id)
            :with_actor(actor)
            :with_scope(scope)
            :spawn_monitored(tostring(M.consts.ORCHESTRATOR), tostring(M.consts.HOST_ID), args)
    end)
    if not spawn_ok then
        spawn_err = tostring(spawn_pid)
        spawn_pid = nil
    end
    if not spawn_pid then
        local owner_after = select(1, lookup_owner(dataflow_id))
        if owner_after then
            local owner_node = M.parse_node_id(owner_after)
            if not (reclaim_from_node and owner_node == reclaim_from_node) then
                return true, nil
            end
        end
        local _, fail_err = M.commit.fail_activation(dataflow_id, generation, {
            source = NAME,
            reason = "spawn_failed",
            message = tostring(spawn_err or "spawn returned no PID"),
            failed_at = now_value(),
        })
        if fail_err then return false, tostring(fail_err) end
        return true, nil
    end

    local pid_str = tostring(spawn_pid)
    track(state, dataflow_id, generation, claim_token, pid_str)
    local monitored, monitor_err = monitor_owner(pid_str)
    if not monitored then
        local latest = select(1, M.activation_repo.get(dataflow_id))
        untrack(state, state.by_pid[pid_str])
        if latest and latest.desired_active == true and tonumber(latest.generation) == generation
            and tostring(latest.owner_epoch or "") == claim_token then
            local owner_after = select(1, lookup_owner(dataflow_id))
            if not owner_after then
                M.commit.fail_activation(dataflow_id, generation, {
                    source = NAME,
                    reason = "owner_exit",
                    message = tostring(monitor_err or "orchestrator exited before monitor attached"),
                    failed_at = now_value(),
                })
            end
        end
    end
    return true, nil
end

-- Dispatch an activation round-robin across all live cluster runners (including
-- headless worker nodes that receive no direct HTTP traffic). Falls back to
-- local execution when no peer runners are present.
function M.dispatch(state: RunnerState, payload: any): (string?, string?)
    if type(payload) ~= "table" then return nil, "dispatch payload must be a table" end
    local dataflow_id = type(payload.dataflow_id) == "string" and payload.dataflow_id or ""
    if dataflow_id == "" then return nil, "dataflow_id is required" end

    local members = get_members(state)
    local target, next_cursor = M.select_runner(members, state.cursor)
    state.cursor = next_cursor

    if target and state.self_pid and target ~= state.self_pid then
        local msg = {
            dataflow_id = dataflow_id,
            generation = payload.generation,
            reclaim_from_epoch = payload.reclaim_from_epoch,
            dispatched_by = state.self_pid,
        }
        local ok, sent, send_err = pcall(M.process.send, target, TOPIC_EXECUTE, msg)
        if ok and sent ~= false then
            return target, nil
        end
        logger:warn("remote runner dispatch failed; falling back locally", {
            dataflow_id = dataflow_id,
            target = target,
            error = tostring(ok and send_err or sent),
        })
    end

    local exec_ok, exec_err = M.execute_local(state, payload)
    if not exec_ok then return nil, exec_err end
    return state.self_pid or "local", nil
end

-- Handle EXIT / LINK_DOWN / MONITOR_DOWN for orchestrators spawned by this node.
-- Clean passivation is a no-op; abnormal exit while this node still owns the
-- exact generation terminalizes that generation (preventing crash loops).
function M.handle_exit(state: RunnerState, event: any): (boolean?, string?)
    local pid = event and event.from and tostring(event.from) or nil
    local tracked = pid and state.by_pid[pid] or nil
    if not tracked then return true, nil end
    untrack(state, tracked)

    local result = event and event.result
    local value = result and result.value
    if result and result.error == nil and type(value) == "table" and
        value.success == true and (value.passivated == true or value.pending == true) and
        value.error == nil then
        return true, nil
    end

    local activation, activation_err = M.activation_repo.get(tracked.dataflow_id)
    if activation_err then return false, tostring(activation_err) end
    if not activation or activation.desired_active ~= true then
        return true, nil
    end
    if tonumber(activation.generation) ~= tracked.generation then
        return true, nil
    end
    if tostring(activation.owner_epoch or "") ~= tracked.claim_epoch then
        -- Ownership moved (e.g. reclaimed after partition heal); never fail the new owner.
        return true, nil
    end

    local _, fail_err = M.commit.fail_activation(tracked.dataflow_id, tracked.generation, {
        source = NAME,
        reason = "owner_exit",
        message = failure_message(event),
        failed_at = now_value(),
    })
    if fail_err then return false, tostring(fail_err) end
    return true, nil
end

local function register_local_name(): (boolean, string?)
    local local_scope = M.process.registry.LOCAL
    local registered, err
    if local_scope ~= nil then
        registered, err = M.process.registry.register(NAME, nil, local_scope)
    else
        registered, err = M.process.registry.register(NAME)
    end
    if not registered or err then
        return false, tostring(err or "local registration failed")
    end
    return true, nil
end

local function open_runner_scope(): any
    if not M.pg or type(M.pg.open) ~= "function" then return nil end
    local ok, scope, err = pcall(M.pg.open, SCOPE_ID)
    if not ok or err or not scope then
        logger:warn("dataflow runner pg scope unavailable; running node-local only", {
            scope = SCOPE_ID,
            error = tostring(ok and err or scope),
        })
        return nil
    end
    local join_ok, _, join_err = pcall(function() return scope:join(GROUP) end)
    if not join_ok or join_err then
        logger:warn("dataflow runner failed to join pg group; running node-local only", {
            group = GROUP,
            error = tostring(join_ok and join_err or _),
        })
        pcall(function() scope:release() end)
        return nil
    end
    return scope
end

function M.run(_args: any)
    local registered, reg_err = register_local_name()
    if not registered then
        error("dataflow node_runner registration failed: " .. tostring(reg_err))
    end

    local self_pid = type(M.process.pid) == "function" and tostring(M.process.pid()) or nil
    local epoch = select(1, M.load_runtime_epoch())
    local state = M.new_state(self_pid, epoch)
    state.scope = open_runner_scope()

    logger:info("dataflow node_runner started", {
        pid = self_pid,
        node = state.self_node,
        pg_enabled = state.scope ~= nil,
    })

    local inbox = M.process.inbox()
    local events = M.process.events()
    while true do
        local result = M.channel.select({ inbox:case_receive(), events:case_receive() })
        if not result.ok then break end
        if result.channel == events then
            local event = result.value
            if event and event.kind == M.process.event.CANCEL then
                break
            elseif event and (
                event.kind == M.process.event.EXIT or
                event.kind == M.process.event.LINK_DOWN or
                event.kind == M.process.event.MONITOR_DOWN
            ) then
                local ok, exit_err = M.handle_exit(state, event)
                if not ok then
                    logger:warn("node_runner orchestrator exit handling failed", {
                        from = tostring(event.from or ""),
                        error = tostring(exit_err),
                    })
                end
            end
        else
            local message = result.value
            local topic = message and tostring(message:topic()) or ""
            local payload = message and message:payload():data() or nil
            if type(payload) == "table" and type(payload.runtime_epoch) == "string" and
                payload.runtime_epoch ~= "" then
                state.runtime_epoch = payload.runtime_epoch
            end
            if topic == TOPIC_CHANGED then
                if type(payload) == "table" then
                    if payload.source == "wake_index" or payload.terminal == true then
                        pcall(M.process.send, OVERSEER_NAME, TOPIC_CHANGED, payload)
                    elseif payload.dataflow_id then
                        local _, dispatch_err = M.dispatch(state, payload)
                        if dispatch_err then
                            logger:warn("node_runner dispatch failed", {
                                dataflow_id = tostring(payload.dataflow_id),
                                error = tostring(dispatch_err),
                            })
                        end
                    end
                end
            elseif topic == TOPIC_EXECUTE then
                if type(payload) == "table" and payload.dataflow_id then
                    local ok, exec_err = M.execute_local(state, payload)
                    if not ok then
                        logger:warn("node_runner local execution failed", {
                            dataflow_id = tostring(payload.dataflow_id),
                            error = tostring(exec_err),
                        })
                    end
                end
            end
        end
    end

    if state.scope then
        pcall(function() state.scope:leave(GROUP) end)
        pcall(function() state.scope:release() end)
    end
    pcall(M.process.registry.unregister, NAME, M.process.registry.LOCAL)
    return { status = "shutdown" }
end

M.NAME = NAME
M.SCOPE_ID = SCOPE_ID
M.GROUP = GROUP
M.TOPIC_CHANGED = TOPIC_CHANGED
M.TOPIC_EXECUTE = TOPIC_EXECUTE
return M
