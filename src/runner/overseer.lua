local time = require("time")
local logger = require("logger"):named("dataflow.overseer")
local activation_repo = require("activation_repo")
local commit = require("commit")
local consts = require("consts")
local dataflow_repo = require("dataflow_repo")
local execution_frame = require("execution_frame")
local node_runner = require("node_runner")
local overseer_state = require("overseer_state")
local pg = require("pg")
local sql = require("sql")

local M = {
    activation_repo = activation_repo,
    commit = commit,
    consts = consts,
    dataflow_repo = dataflow_repo,
    execution_frame = execution_frame,
    node_runner = node_runner,
    overseer_state = overseer_state,
    process = process,
    channel = channel,
    pg = pg,
    sql = sql,
    time = time,
}

local NAME = "dataflow.overseer"
local TOPIC = "dataflow.activation.changed"
local SAFETY_INTERVAL = "30s"
local SCAN_LIMIT = 100
local MAX_STEPS_PER_GENERATION = 10
local RUNTIME_EPOCH_ENV = "userspace.dataflow.env:runtime_epoch"

type OwnerReference = {
    dataflow_id: string,
    generation: number,
}

type OwnershipRecord = {
    dataflow_id: string,
    generation: number,
    phase: string,
    pid: string?,
    claim_required: boolean,
    claim_from_epoch: string?,
    candidate_pid: string?,
    exit: { pid: string, message: string?, released_generation: number? }?,
}

type OwnershipState = {
    by_dataflow: { [string]: OwnershipRecord },
    by_pid: { [string]: string },
}

type Decision = {
    kind: string,
    reason: string,
    dataflow_id: string?,
    generation: number?,
    pid: string?,
    message: string?,
    observed_epoch: string?,
}

type Runtime = {
    ownership: OwnershipState,
    nudges: { [string]: Nudge },
    known: { [string]: boolean },
    bootstrapped: boolean,
    epoch: string?,
    runners_scope: any?,
    runner_cursor: number,
}

type Nudge = {
    dataflow_id: string,
    generation: number,
    wake_key: string?,
    wake_at: string?,
}

type Activation = {
    dataflow_id: string?,
    generation: number?,
    desired_active: boolean?,
    owner_epoch: string?,
    launch_args: table?,
    promoted: boolean?,
    requested_at: string?,
    updated_at: string?,
}

type Workflow = {
    dataflow_id: string?,
    actor_id: string?,
    actor_context: any,
    status: string?,
}

type WakeRow = {
    dataflow_id: string,
    wake_key: string,
    wake_at: string,
}

local TERMINAL_STATUS = {
    [consts.STATUS.COMPLETED_SUCCESS] = true,
    [consts.STATUS.COMPLETED_FAILURE] = true,
    [consts.STATUS.CANCELLED] = true,
    [consts.STATUS.TERMINATED] = true,
}

local function schema_not_ready(err: any): boolean
    local message = string.lower(tostring(err or ""))
    local missing = message:find("no such table", 1, true) ~= nil or
        message:find("no such column", 1, true) ~= nil or
        message:find("does not exist", 1, true) ~= nil
    return missing and (message:find("dataflow_wakes", 1, true) ~= nil or
        message:find("dataflow_activations", 1, true) ~= nil or
        message:find("activation_generation", 1, true) ~= nil or
        message:find("dataflows", 1, true) ~= nil)
end

local function duration_until(value: string): (number?, string?)
    if value == "" then return nil, "deadline is missing" end
    local deadline, err = M.time.parse(M.time.RFC3339NANO, value)
    if err then deadline, err = M.time.parse(M.time.RFC3339, value) end
    if err then return nil, "invalid deadline: " .. value end
    local now = M.time.now()
    if now:after(deadline) or now:equal(deadline) then return 0, nil end
    return deadline:sub(now):nanoseconds(), nil
end

local function now_value(): string
    return M.time.now():format(M.time.RFC3339NANO)
end

local function with_tx(fn: (any) -> (any?, string?)): (any?, string?)
    local db, db_err = M.sql.get(tostring(M.consts.APP_DB))
    if db_err then return nil, tostring(db_err) end
    local tx, begin_err = db:begin()
    if begin_err then
        db:release()
        return nil, tostring(begin_err)
    end
    local ok, result, operation_err = pcall(fn, tx)
    if not ok or operation_err then
        tx:rollback()
        db:release()
        return nil, not ok and tostring(result) or operation_err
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

-- Keep the replaceable test seam while preserving the callback's two-result
-- contract for strict callers. Fields read through M are intentionally dynamic.
local function call_with_tx(fn: (any) -> (any?, string?)): (any?, string?)
    return M.with_tx(fn)
end

local function is_terminal(status: string?): boolean
    return TERMINAL_STATUS[tostring(status or "")] == true
end

local function log_flow(message: string, dataflow_id: string, err: any)
    logger:warn(message, {
        dataflow_id = dataflow_id,
        error = tostring(err or ""),
    })
end

local function is_not_found(err: any): boolean
    if err == nil then return false end
    local kind_ok, kind = pcall(function() return err:kind() end)
    if kind_ok and tostring(kind) == "NotFound" then return true end
    return string.lower(tostring(err)):find("not found", 1, true) ~= nil
end

local function is_already_monitoring(value: any): boolean
    return string.lower(tostring(value or "")):find(
        "already monitoring", 1, true) ~= nil
end

local function lookup_owner(dataflow_id: string): (string?, string?)
    local ok, pid, lookup_err = pcall(M.process.registry.lookup, "dataflow." .. dataflow_id)
    if not ok then return nil, tostring(pid) end
    if pid == nil and lookup_err ~= nil then
        if is_not_found(lookup_err) then return nil, nil end
        return nil, tostring(lookup_err)
    end
    return pid and tostring(pid) or nil, nil
end

local function apply_transition(
    runtime: Runtime,
    next_state: OwnershipState?,
    decision: Decision?,
    err: any
): (Decision?, string?)
    if err then return nil, tostring(err) end
    if not next_state or not decision then return nil, "overseer transition returned no result" end
    runtime.ownership = next_state :: OwnershipState
    return decision :: Decision, nil
end

local function clone_launch_args(value: { [string]: any }?): { [string]: any }
    local result: { [string]: any } = {}
    for key, item in pairs(value or {}) do result[key] = item end
    return result
end

function M.new_runtime(epoch: string?): Runtime
    return {
        ownership = M.overseer_state.new() :: OwnershipState,
        nudges = {},
        known = {},
        bootstrapped = false,
        epoch = epoch,
        runners_scope = nil,
        runner_cursor = 0,
    }
end

local function live_runner_members(runtime: Runtime): { string }
    if not runtime.runners_scope then return {} end
    local ok, members, err = pcall(function()
        return runtime.runners_scope:get_members(M.node_runner.GROUP)
    end)
    if not ok or err or type(members) ~= "table" then
        return {}
    end
    return members :: { string }
end

local function dispatch_to_runner(
    runtime: Runtime,
    members: { string },
    dataflow_id: string,
    generation: number,
    reclaim_from_epoch: string?
): (boolean?, string?)
    local target, next_cursor = M.node_runner.select_runner(members, runtime.runner_cursor)
    if not target then return false, "no live dataflow runner members" end
    runtime.runner_cursor = next_cursor
    local ok, sent, send_err = pcall(M.process.send, target, M.node_runner.TOPIC_EXECUTE, {
        dataflow_id = dataflow_id,
        generation = generation,
        reclaim_from_epoch = reclaim_from_epoch,
        dispatched_by = NAME,
    })
    if not ok or sent == false then
        return false, not ok and tostring(sent) or tostring(send_err or "runner dispatch failed")
    end
    return true, nil
end

local PEER_ORPHAN_GRACE_NS = 10 * 1000 * 1000 * 1000

local function is_older_than_grace(timestamp: string?): boolean
    if type(timestamp) ~= "string" or timestamp == "" then return false end
    if not M.time or type(M.time.parse) ~= "function" or type(M.time.now) ~= "function" then
        return false
    end
    local parsed, err = M.time.parse(M.time.RFC3339NANO, timestamp)
    if err or not parsed then
        parsed, err = M.time.parse(M.time.RFC3339, timestamp)
    end
    if err or not parsed then return false end
    local elapsed = M.time.now():sub(parsed):nanoseconds()
    return elapsed >= PEER_ORPHAN_GRACE_NS
end

local function maybe_reconcile_distributed(
    runtime: Runtime,
    activation: Activation,
    workflow: Workflow?,
    nudge: Nudge?
): (boolean, boolean?, string?)
    if activation.desired_active ~= true then return false, nil, nil end
    if workflow and is_terminal(workflow.status) then return false, nil, nil end
    local dataflow_id = tostring(activation.dataflow_id or "")
    local generation = tonumber(activation.generation)
    if dataflow_id == "" or not generation then return false, nil, nil end

    local members = live_runner_members(runtime)
    if #members == 0 then return false, nil, nil end

    local owner_epoch = activation.owner_epoch
    local owner_node = owner_epoch and M.node_runner.parse_node_id(owner_epoch) or nil
    local live_nodes = M.node_runner.live_nodes_from_members(members)

    if owner_node ~= nil then
        local self_pid = type(M.process.pid) == "function" and tostring(M.process.pid()) or nil
        local self_node = M.node_runner.parse_node_id(self_pid)
        local current_self_epoch = (self_node and runtime.epoch)
            and M.node_runner.make_claim_epoch(self_node, runtime.epoch) or nil
        local stale_same_node_boot = (self_node ~= nil and owner_node == self_node
            and current_self_epoch ~= nil and owner_epoch ~= current_self_epoch)

        if live_nodes[owner_node] and not stale_same_node_boot then
            -- Distributed owner node is healthy; deliver any pending wake nudge
            -- directly to the live orchestrator PID and otherwise leave it alone.
            -- If a peer node restarted quickly with a new boot epoch before
            -- reclaim, its pre-restart orchestrator is absent from the registry
            -- past the propagation grace window and must be reclaimed.
            local existing_pid = select(1, lookup_owner(dataflow_id))
            if existing_pid then
                if nudge then
                    pcall(M.process.send, existing_pid, M.consts.MESSAGE_TOPIC.WAKE, nudge)
                end
                return true, true, nil
            end
            if self_node ~= nil and owner_node ~= self_node
                and is_older_than_grace(activation.updated_at) then
                logger:info("reclaiming orphaned dataflow whose peer owner is absent after grace window", {
                    dataflow_id = dataflow_id,
                    generation = generation,
                    owner_node = owner_node,
                    owner_epoch = owner_epoch,
                })
                local ok, dispatch_err = dispatch_to_runner(
                    runtime, members, dataflow_id, generation, owner_epoch)
                return true, ok, dispatch_err
            end
            return true, true, nil
        end
        if stale_same_node_boot then
            local existing_pid = select(1, lookup_owner(dataflow_id))
            if existing_pid then
                -- Already adopted by a live process in the new runtime.
                return true, true, nil
            end
            logger:info("reclaiming dataflow from previous boot epoch on local node", {
                dataflow_id = dataflow_id,
                generation = generation,
                previous_epoch = owner_epoch,
                current_epoch = current_self_epoch,
            })
            local ok, dispatch_err = dispatch_to_runner(
                runtime, members, dataflow_id, generation, owner_epoch)
            return true, ok, dispatch_err
        end
        -- Owner node left the cluster. Confirm no surviving node already hosts it.
        local existing_pid = select(1, lookup_owner(dataflow_id))
        if existing_pid then
            local existing_node = M.node_runner.parse_node_id(existing_pid)
            if existing_node and live_nodes[existing_node] then
                if nudge then
                    pcall(M.process.send, existing_pid, M.consts.MESSAGE_TOPIC.WAKE, nudge)
                end
                return true, true, nil
            end
        end
        logger:info("reviving orphaned dataflow from departed node", {
            dataflow_id = dataflow_id,
            generation = generation,
            departed_node = owner_node,
        })
        local ok, dispatch_err = dispatch_to_runner(
            runtime, members, dataflow_id, generation, owner_epoch)
        return true, ok, dispatch_err
    end

    if owner_epoch == nil then
        local existing_pid = select(1, lookup_owner(dataflow_id))
        if existing_pid then
            -- Already running (e.g. direct synchronous client:execute). Let the
            -- existing overseer_state path adopt or nudge it.
            return false, nil, nil
        end
        local ok, dispatch_err = dispatch_to_runner(
            runtime, members, dataflow_id, generation, nil)
        return true, ok, dispatch_err
    end

    -- Plain single-box UUID owner_epoch; preserve existing overseer_state semantics.
    return false, nil, nil
end

local function load_runtime_epoch(): (string?, string?)
    local value, err = env.get(RUNTIME_EPOCH_ENV)
    -- The service can start before the migrations-ready bootloader. A missing
    -- value is expected readiness state, not an operational failure.
    if err then
        if is_not_found(err) then return nil, nil end
        return nil, tostring(err)
    end
    if value == nil or tostring(value) == "" then return nil, nil end
    return tostring(value), nil
end

M.load_runtime_epoch = load_runtime_epoch

local function deliver_nudge(runtime: Runtime, dataflow_id: string, pid: string): (boolean?, string?)
    local nudge = runtime.nudges[dataflow_id]
    if not nudge then return true, nil end
    local ok, sent, send_err = pcall(M.process.send, pid, M.consts.MESSAGE_TOPIC.WAKE, nudge)
    if not ok or not sent then return nil, not ok and tostring(sent) or tostring(send_err) end
    runtime.nudges[dataflow_id] = nil
    return true, nil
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

local function monitor_owner(pid: string): (boolean, string?)
    local ok, monitored, monitor_err = pcall(M.process.monitor, pid)
    if ok and (monitored == true or is_already_monitoring(monitored) or is_already_monitoring(monitor_err)) then
        return true, nil
    end
    return false, not ok and tostring(monitored) or tostring(monitor_err or "monitor failed")
end

function M.drive_decision(runtime: Runtime, initial: Decision?): (boolean?, string?)
    local decision = initial
    local steps = 0
    local chain_generation: number? = nil
    while true do
        if not decision or decision.kind == M.overseer_state.ACTION.NONE then
            if decision and (decision.reason == "owner_monitored" or
                decision.reason == "existing_owner_claimed" or
                decision.reason == "existing_owner_verified") and decision.pid then
                local owner_pid = decision.pid :: string
                local owner = M.overseer_state.owner_for_pid(
                    runtime.ownership, owner_pid) :: OwnerReference?
                if owner then
                    local delivered, delivery_err = deliver_nudge(
                        runtime, owner.dataflow_id, owner_pid)
                    if not delivered then
                        log_flow("owner nudge delivery failed", owner.dataflow_id, delivery_err)
                    end
                end
            end
            return true, nil
        end

        local dataflow_id = decision.dataflow_id
        local generation = decision.generation
        if not dataflow_id or not generation then return nil, "decision identity is missing" end
        -- A newer durable generation is progress made by a committer, not by this
        -- chain; only steps that leave the generation unchanged can livelock.
        if generation ~= chain_generation then
            chain_generation = generation
            steps = 0
        end
        steps = steps + 1
        if steps > MAX_STEPS_PER_GENERATION then
            return nil, "overseer decision chain exceeded safety bound"
        end

        if decision.kind == M.overseer_state.ACTION.INSPECT_OWNER then
            local pid, lookup_err = lookup_owner(dataflow_id)
            if lookup_err then return nil, "canonical owner lookup failed: " .. lookup_err end
            decision = select(1, apply_transition(runtime,
                M.overseer_state.on_owner_observation(runtime.ownership, {
                    dataflow_id = dataflow_id,
                    generation = generation,
                    registered_pid = pid,
                    message = decision.message,
                })))

        elseif decision.kind == M.overseer_state.ACTION.CLAIM then
            if not runtime.epoch then return nil, "runtime epoch is unavailable" end
            local claimed, claim_err = call_with_tx(function(tx)
                local result, err = M.activation_repo.claim_epoch_tx(
                    tx, dataflow_id, generation, decision.observed_epoch,
                    runtime.epoch, now_value())
                return result, err and tostring(err) or nil
            end)
            if claim_err then
                apply_transition(runtime, M.overseer_state.on_claim_observation(runtime.ownership, {
                    dataflow_id = dataflow_id, generation = generation, error = tostring(claim_err),
                }))
                return nil, tostring(claim_err)
            end
            decision = select(1, apply_transition(runtime,
                M.overseer_state.on_claim_observation(runtime.ownership, {
                    dataflow_id = dataflow_id,
                    generation = generation,
                    claimed = claimed ~= nil and claimed.claimed == true,
                })))

        elseif decision.kind == M.overseer_state.ACTION.REFRESH then
            local current, current_err = M.activation_repo.get(dataflow_id)
            local workflow, workflow_err = M.dataflow_repo.get(dataflow_id)
            if current_err then return nil, tostring(current_err) end
            if not current then
                return M.reconcile_activation(runtime, {
                    dataflow_id = dataflow_id, generation = generation, desired_active = false,
                })
            end
            if workflow_err then
                return nil, tostring(current_err or workflow_err)
            end
            return M.reconcile_activation(runtime, current, workflow)

        elseif decision.kind == M.overseer_state.ACTION.MONITOR then
            if not decision.pid then return nil, "monitor decision has no PID" end
            local monitor_ok, monitor_err = monitor_owner(decision.pid :: string)
            local registered_pid = nil
            if not monitor_ok then registered_pid = select(1, lookup_owner(dataflow_id)) end
            decision = select(1, apply_transition(runtime,
                M.overseer_state.on_monitor_observation(runtime.ownership, {
                    dataflow_id = dataflow_id,
                    generation = generation,
                    pid = decision.pid,
                    monitor_ok = monitor_ok,
                    registered_pid = registered_pid,
                    error = monitor_err,
                })))

        elseif decision.kind == M.overseer_state.ACTION.STOP then
            if not decision.pid then return nil, "stop decision has no PID" end
            local registered_pid, lookup_err = lookup_owner(dataflow_id)
            if lookup_err then return nil, "terminal owner lookup failed: " .. lookup_err end
            if not registered_pid then
                decision = nil
                goto continue_decision
            end
            local target_pid = registered_pid
            local cancel_ok, cancelled, cancel_err = pcall(M.process.cancel, target_pid, "5s")
            if not cancel_ok or cancelled ~= true then
                local cancel_failure = cancel_ok and cancel_err or cancelled
                if is_not_found(cancel_failure) then
                    decision = nil
                else
                    local terminate_ok, terminated, terminate_err = pcall(
                        M.process.terminate, target_pid)
                    local terminate_failure = terminate_ok and terminate_err or terminated
                    if (not terminate_ok or terminated ~= true) and
                        not is_not_found(terminate_failure) then
                        return nil, "failed to stop terminal orchestrator: " .. tostring(
                            terminate_err or terminated or cancel_err or cancelled)
                    end
                    decision = nil
                end
            else
                decision = nil
            end

        elseif decision.kind == M.overseer_state.ACTION.SPAWN then
            local activation, activation_err = M.activation_repo.get(dataflow_id)
            local workflow, workflow_err = M.dataflow_repo.get(dataflow_id)
            if activation_err or workflow_err or not activation or not workflow then
                decision = select(1, apply_transition(runtime,
                    M.overseer_state.on_spawn_observation(runtime.ownership, {
                        dataflow_id = dataflow_id,
                        generation = generation,
                        error = "durable spawn state unavailable: " .. tostring(
                            activation_err or workflow_err or "missing row"),
                    })))
            elseif activation.desired_active ~= true or
                tonumber(activation.generation) ~= generation or is_terminal(workflow.status) then
                decision = select(1, apply_transition(runtime,
                    M.overseer_state.on_activation(runtime.ownership, {
                        dataflow_id = dataflow_id,
                        generation = tonumber(activation.generation) or generation,
                        desired_active = activation.desired_active == true,
                        status = tostring(workflow.status),
                        owner_epoch = activation.owner_epoch and
                            tostring(activation.owner_epoch) or nil,
                        runtime_epoch = runtime.epoch,
                    })))
            else
                local actor, scope, frame_err = M.execution_frame.reconstruct(
                    workflow.actor_id, workflow.actor_context)
                if frame_err or not actor or not scope then
                    decision = select(1, apply_transition(runtime,
                        M.overseer_state.on_spawn_observation(runtime.ownership, {
                            dataflow_id = dataflow_id,
                            generation = generation,
                            error = "execution frame reconstruction failed: " .. tostring(
                                frame_err or "missing actor or scope"),
                        })))
                else
                    local args = clone_launch_args(activation.launch_args :: { [string]: any }?)
                    args.dataflow_id = dataflow_id
                    args.activation_generation = generation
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
                    local registered_pid = select(1, lookup_owner(dataflow_id))
                    decision = select(1, apply_transition(runtime,
                        M.overseer_state.on_spawn_observation(runtime.ownership, {
                            dataflow_id = dataflow_id,
                            generation = generation,
                            spawn_pid = spawn_pid and tostring(spawn_pid) or nil,
                            registered_pid = registered_pid,
                            error = spawn_pid and nil or tostring(spawn_err or "spawn returned no PID"),
                        })))
                    if spawn_pid and decision and decision.kind == M.overseer_state.ACTION.MONITOR and
                        decision.pid == tostring(spawn_pid) then
                        -- A spawn under a taken name answers with the process that holds
                        -- it and installs no monitor, so the monitor is requested here.
                        -- A refusal means the process has exited: an activation it
                        -- released needs no EXIT, any other one waits for the EXIT of
                        -- the process this spawn started.
                        local latest = nil
                        if not monitor_owner(tostring(spawn_pid)) then
                            local latest_err = nil
                            latest, latest_err = M.activation_repo.get(dataflow_id)
                            if latest_err then return nil, tostring(latest_err) end
                        end
                        if latest and (latest.desired_active ~= true or tonumber(latest.generation) ~= generation) then
                            return M.reconcile_activation(runtime, latest)
                        end
                        decision = select(1, apply_transition(runtime,
                            M.overseer_state.on_monitor_observation(runtime.ownership, {
                                dataflow_id = dataflow_id, generation = generation,
                                pid = tostring(spawn_pid), monitor_ok = true,
                            })))
                    end
                end
            end

        elseif decision.kind == M.overseer_state.ACTION.FAIL then
            local failure, failure_err = M.commit.fail_activation(dataflow_id, generation, {
                source = "dataflow.overseer",
                reason = decision.reason,
                message = decision.message,
                failed_at = now_value(),
            })
            if failure_err then return nil, failure_err end
            if failure and failure.completed == true then
                decision = select(1, apply_transition(runtime,
                    M.overseer_state.on_failed(runtime.ownership, {
                        dataflow_id = dataflow_id,
                        generation = generation,
                    })))
            else
                -- A racing signal can invalidate the completion fence, but it
                -- cannot erase the observed crash and admit a replacement.
                decision = {
                    kind = M.overseer_state.ACTION.REFRESH,
                    reason = "failure_generation_changed",
                    dataflow_id = dataflow_id,
                    generation = generation,
                }
            end
        else
            return nil, "unknown overseer decision " .. tostring(decision.kind)
        end
        ::continue_decision::
    end
end

function M.reconcile_activation(
    runtime: Runtime,
    raw_activation: any,
    raw_workflow: any?,
    nudge: Nudge?
): (boolean?, string?)
    if type(raw_activation) ~= "table" then return nil, "activation must be a table" end
    local normalized_launch_args: table? = nil
    if type(raw_activation.launch_args) == "table" then
        normalized_launch_args = raw_activation.launch_args :: table
    end
    local activation: Activation = {
        dataflow_id = raw_activation.dataflow_id and
            tostring(raw_activation.dataflow_id) or nil,
        generation = tonumber(raw_activation.generation),
        desired_active = raw_activation.desired_active == true,
        owner_epoch = raw_activation.owner_epoch and tostring(raw_activation.owner_epoch) or nil,
        launch_args = normalized_launch_args,
        promoted = raw_activation.promoted == true,
        requested_at = raw_activation.requested_at and
            tostring(raw_activation.requested_at) or nil,
        updated_at = raw_activation.updated_at and tostring(raw_activation.updated_at) or nil,
    }
    local workflow: Workflow? = nil
    if type(raw_workflow) == "table" then
        workflow = {
            dataflow_id = raw_workflow.dataflow_id and tostring(raw_workflow.dataflow_id) or nil,
            actor_id = raw_workflow.actor_id and tostring(raw_workflow.actor_id) or nil,
            actor_context = raw_workflow.actor_context,
            status = raw_workflow.status and tostring(raw_workflow.status) or nil,
        }
    end
    local dataflow_id = tostring(activation.dataflow_id or "")
    local generation = tonumber(activation.generation)
    if dataflow_id == "" or not generation then return nil, "activation identity is invalid" end
    if not runtime.epoch then return nil, "runtime epoch is unavailable" end

    local handled, dist_ok, dist_err = maybe_reconcile_distributed(
        runtime, activation, workflow, nudge)
    if handled then
        return dist_ok, dist_err
    end

    runtime.known[dataflow_id] = true

    local current = M.overseer_state.owner_for_dataflow(runtime.ownership, dataflow_id)
    local released = current and current.exit and current.exit.released_generation
    if activation.desired_active == true and (not current or generation > current.generation or
        (released and released < generation)) then
        runtime.nudges[dataflow_id] = nudge or {
            dataflow_id = dataflow_id,
            generation = generation,
        }
    elseif activation.desired_active ~= true or (workflow and is_terminal(workflow.status)) then
        runtime.nudges[dataflow_id] = nil
    end

    local next_state, next_decision, transition_err = M.overseer_state.on_activation(
        runtime.ownership, {
        dataflow_id = dataflow_id,
        generation = generation,
        desired_active = activation.desired_active == true,
        status = workflow and tostring(workflow.status) or nil,
        owner_epoch = activation.owner_epoch and tostring(activation.owner_epoch) or nil,
        runtime_epoch = runtime.epoch,
    })
    local decision, state_err = apply_transition(
        runtime, next_state, next_decision, transition_err)
    if state_err then return nil, state_err end
    local ok, drive_err = M.drive_decision(runtime, decision)
    if ok and not M.overseer_state.owner_for_dataflow(runtime.ownership, dataflow_id) then
        runtime.nudges[dataflow_id] = nil
        runtime.known[dataflow_id] = nil
    end
    return ok, drive_err
end

local function pending_due(now: string, limit: number): ({ WakeRow }?, string?)
    local db, db_err = M.sql.get(tostring(M.consts.APP_DB))
    if db_err then return nil, tostring(db_err) end
    local db_type, type_err = db:type()
    if type_err then db:release(); return nil, tostring(type_err) end
    local placeholder = "?"
    if db_type == M.sql.type.POSTGRES or db_type == "postgres" then placeholder = "$1" end
    local query = [[
        SELECT dataflow_id, wake_key, wake_at FROM dataflow_wakes
        WHERE activation_generation IS NULL AND wake_at <= ]] .. placeholder .. [[
        ORDER BY wake_at ASC, dataflow_id ASC, wake_key ASC LIMIT ]] .. tostring(limit)
    local rows, query_err = db:query(query, { now })
    db:release()
    if query_err then return nil, tostring(query_err) end
    return ((rows or {}) :: any) :: { WakeRow }, nil
end

M.pending_due = pending_due

function M.promote_due(runtime: Runtime): (number?, string?)
    local now = now_value()
    local rows, due_err = M.pending_due(now, SCAN_LIMIT)
    if due_err then return nil, due_err end
    local promoted = 0
    for _, row in ipairs(rows or {}) do
        local activation, activation_err = call_with_tx(function(tx)
            local result, err = M.activation_repo.activate_due_tx(
                tx, tostring(row.dataflow_id), tostring(row.wake_key), now)
            return result, err and tostring(err) or nil
        end)
        if activation_err then
            if schema_not_ready(activation_err) then return nil, activation_err end
            log_flow("due wake promotion failed", tostring(row.dataflow_id), activation_err)
        elseif activation and activation.promoted then
            promoted = promoted + 1
            local promoted_generation = tonumber(activation.generation)
            if not promoted_generation then
                log_flow("promoted activation has invalid generation",
                    tostring(row.dataflow_id), "generation is missing")
                goto continue_due
            end
            local ok, reconcile_err = M.reconcile_activation(
                runtime, activation :: Activation, nil, {
                dataflow_id = tostring(row.dataflow_id),
                generation = promoted_generation,
                wake_key = tostring(row.wake_key),
                wake_at = row.wake_at and tostring(row.wake_at) or nil,
            })
            if not ok then
                log_flow("promoted activation reconciliation failed",
                    tostring(row.dataflow_id), reconcile_err)
            end
        end
        ::continue_due::
    end
    return promoted, nil
end

function M.reconcile_all(runtime: Runtime): (number?, string?)
    local active, list_err = M.activation_repo.list_active()
    if list_err then return nil, tostring(list_err) end
    local active_ids: { [string]: boolean } = {}
    local active_count = 0
    for _, activation in ipairs(active or {}) do
        active_count = active_count + 1
        local id = tostring(activation.dataflow_id)
        active_ids[id] = true
        local ok, reconcile_err = M.reconcile_activation(runtime, activation)
        if not ok then log_flow("active activation reconciliation failed", id, reconcile_err) end
    end

    local inactive_ids = {}
    for dataflow_id in pairs(runtime.known) do
        if not active_ids[dataflow_id] then table.insert(inactive_ids, dataflow_id) end
    end
    for _, dataflow_id in ipairs(inactive_ids) do
        local owner = M.overseer_state.owner_for_dataflow(runtime.ownership, dataflow_id)
        if owner then
            local activation, activation_err = M.activation_repo.get(dataflow_id)
            local workflow, workflow_err = M.dataflow_repo.get(dataflow_id)
            if activation_err or workflow_err then
                log_flow("inactive activation reconciliation failed", dataflow_id,
                    activation_err or workflow_err)
            else
                local snapshot = activation or {
                    dataflow_id = dataflow_id,
                    generation = owner.generation,
                    desired_active = false,
                }
                local ok, reconcile_err = M.reconcile_activation(runtime, snapshot, workflow)
                if not ok then log_flow("inactive state application failed", dataflow_id, reconcile_err) end
            end
        end
    end
    return active_count, nil
end

function M.bootstrap(runtime: Runtime): (number?, string?)
    if not runtime.epoch then
        local epoch, epoch_err = M.load_runtime_epoch()
        if epoch_err then return nil, epoch_err end
        if not epoch then return nil, "dataflow runtime epoch is not ready" end
        runtime.epoch = epoch
    end
    local _, due_err = M.promote_due(runtime)
    if due_err then return nil, due_err end
    local count, reconcile_err = M.reconcile_all(runtime)
    if reconcile_err then return nil, reconcile_err end
    runtime.bootstrapped = true
    return count, nil
end

function M.handle_activation_hint(runtime: Runtime, payload: any): (boolean?, string?)
    if type(payload) ~= "table" or type(payload.dataflow_id) ~= "string" or
        payload.dataflow_id == "" then
        return nil, "activation hint identity is invalid"
    end
    local activation, activation_err = M.activation_repo.get(payload.dataflow_id)
    if activation_err then return nil, tostring(activation_err) end
    if not activation then return nil, "activation row is missing" end
    local workflow, workflow_err = M.dataflow_repo.get(payload.dataflow_id)
    if workflow_err then return nil, tostring(workflow_err) end
    return M.reconcile_activation(runtime, activation, workflow)
end

function M.safety_reconcile(runtime: Runtime): (number?, string?)
    local _, due_err = M.promote_due(runtime)
    if due_err then return nil, due_err end
    return M.reconcile_all(runtime)
end

function M.handle_exit(runtime: Runtime, event: any): (boolean?, string?)
    local pid = event and event.from and tostring(event.from) or nil
    local owner = pid and M.overseer_state.owner_for_pid(runtime.ownership, pid) or nil
    if not owner or not pid then return true, nil end

    local released_generation = nil
    local result = event and event.result
    local value = result and result.value
    if result and result.error == nil and type(value) == "table" and
        value.success == true and value.passivated == true and value.error == nil then
        released_generation = tonumber(value.activation_generation)
    end
    -- Record the observation in the existing owner record before fallible IO.
    -- A safety scan can then classify it against the latest durable generation.
    local next_state, next_decision, transition_err = M.overseer_state.on_exit(
        runtime.ownership, {
        pid = pid,
        generation = owner.generation,
        message = failure_message(event),
        released_generation = released_generation,
    })
    local decision, state_err = apply_transition(
        runtime, next_state, next_decision, transition_err)
    if state_err then return nil, state_err end
    return M.drive_decision(runtime, decision)
end

function M.next_pending_wake(): (any?, string?)
    local db, db_err = M.sql.get(tostring(M.consts.APP_DB))
    if db_err then return nil, tostring(db_err) end
    local db_type, type_err = db:type()
    if type_err then
        db:release()
        return nil, tostring(type_err)
    end
    -- Lua SQL currently formats time.Time at second precision. Read PostgreSQL
    -- deadlines as text so sub-second wakes retain the database's precision.
    local deadline = db_type == "postgres"
        and [[to_char(wake_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"')]]
        or "wake_at"
    local rows, query_err = db:query([[
        SELECT dataflow_id, wake_key, ]] .. deadline .. [[ AS wake_at FROM dataflow_wakes
        WHERE activation_generation IS NULL
        ORDER BY wake_at ASC, dataflow_id ASC, wake_key ASC LIMIT 1
    ]])
    db:release()
    if query_err then return nil, tostring(query_err) end
    return rows and rows[1] or nil, nil
end

function M.notify(payload: any?): (boolean?, string?)
    return M.process.send(NAME, TOPIC, payload or {})
end

local function reconcile_or_log(runtime: Runtime, operation: (Runtime) -> (any?, string?))
    local ok, err = operation(runtime)
    if not ok and err then
        local waiting_for_epoch = tostring(err):find(
            "dataflow runtime epoch is not ready", 1, true) ~= nil
        if schema_not_ready(err) or waiting_for_epoch then
            runtime.bootstrapped = false
            logger:debug("overseer waiting for boot readiness", { error = tostring(err) })
        else
            logger:warn("overseer reconciliation failed", { error = tostring(err) })
        end
    end
end

local function is_already_exists(err: any): boolean
    if err == nil then return false end
    local ok, kind = pcall(function() return err:kind() end)
    if ok and tostring(kind) == "AlreadyExists" then return true end
    return string.lower(tostring(err)):find("already", 1, true) ~= nil
end

local STANDBY_BACKOFF_BASE_MS = 250
local STANDBY_BACKOFF_MAX_MS = 2000

local function is_transient_registry_error(err: any): boolean
    if err == nil then return false end
    local kind_ok, kind = pcall(function() return err:kind() end)
    if kind_ok and (tostring(kind) == "Unavailable" or tostring(kind) == "Timeout") then
        return true
    end
    local retry_ok, retryable = pcall(function() return err:retryable() end)
    if retry_ok and retryable == true then return true end
    local msg = string.lower(tostring(err))
    return msg:find("no raft leader", 1, true) ~= nil
        or msg:find("not the raft leader", 1, true) ~= nil
        or msg:find("leadership", 1, true) ~= nil
        or msg:find("not available", 1, true) ~= nil
        or msg:find("not a managed member", 1, true) ~= nil
        or msg:find("unavailable", 1, true) ~= nil
        or msg:find("timeout", 1, true) ~= nil
        or msg:find("timed out", 1, true) ~= nil
end

local function wait_standby_backoff(events: any, attempt: integer): string?
    local shift = math.min(math.max(attempt - 1, 0), 3)
    local delay_ms = math.min(STANDBY_BACKOFF_MAX_MS, STANDBY_BACKOFF_BASE_MS * (2 ^ shift))
    local timer = M.time.after(tostring(delay_ms) .. "ms")
    while true do
        local result = M.channel.select({ events:case_receive(), timer:case_receive() })
        if not result.ok then return "cancel" end
        if result.channel == timer then return nil end
        local event = result.value
        if type(event) == "table" and event.kind == M.process.event.CANCEL then
            return "cancel"
        end
    end
end

local function claim_overseer_singleton(events: any): (boolean, string?)
    local consistent_scope = M.process.registry.CONSISTENT
    local self_pid = type(M.process.pid) == "function" and tostring(M.process.pid()) or nil
    local monitor_miss: any = nil
    local last_owner_pid: string? = nil
    local same_owner_retries = 0
    local transient_retries = 0
    while true do
        local registered, register_err
        if consistent_scope ~= nil then
            registered, register_err = M.process.registry.register(NAME, nil, consistent_scope)
        else
            registered, register_err = M.process.registry.register(NAME)
        end
        if registered and not register_err then
            return true, nil
        end
        if consistent_scope ~= nil and not is_already_exists(register_err)
            and is_transient_registry_error(register_err) then
            transient_retries = transient_retries + 1
            if transient_retries == 1 then
                logger:info("dataflow overseer registration deferred during cluster transition; retrying", {
                    error = tostring(register_err),
                })
            end
            local stop_reason = wait_standby_backoff(events, transient_retries)
            if stop_reason then return false, stop_reason end
            goto continue_claim
        end
        if consistent_scope == nil or not is_already_exists(register_err) then
            error("overseer registration failed: " .. tostring(register_err))
        end
        local owner, lookup_err = M.process.registry.lookup(NAME, consistent_scope)
        if lookup_err and not is_not_found(lookup_err) then
            if is_transient_registry_error(lookup_err) then
                transient_retries = transient_retries + 1
                if transient_retries == 1 then
                    logger:info("dataflow overseer owner lookup deferred during cluster transition; retrying", {
                        error = tostring(lookup_err),
                    })
                end
                local stop_reason = wait_standby_backoff(events, transient_retries)
                if stop_reason then return false, stop_reason end
                goto continue_claim
            end
            error("overseer owner lookup failed: " .. tostring(lookup_err))
        end
        transient_retries = 0
        if owner then
            local owner_pid = tostring(owner)
            if self_pid and owner_pid == self_pid then return true, nil end
            if owner_pid == last_owner_pid then
                same_owner_retries = same_owner_retries + 1
                local stop_reason = wait_standby_backoff(events, same_owner_retries)
                if stop_reason then return false, stop_reason end
            else
                last_owner_pid = owner_pid
                same_owner_retries = 0
            end
            local monitored, monitor_err = M.process.monitor(owner_pid)
            if monitor_err or not monitored then
                if monitor_err and is_transient_registry_error(monitor_err) then
                    transient_retries = transient_retries + 1
                    local stop_reason = wait_standby_backoff(events, transient_retries)
                    if stop_reason then return false, stop_reason end
                    goto continue_claim
                end
                if monitor_miss or (monitor_err and not is_not_found(monitor_err)) then
                    error("overseer monitor failed: " .. tostring(monitor_err or "no acknowledgement"))
                end
                monitor_miss = monitor_err or true
            else
                if same_owner_retries == 0 then
                    logger:info("dataflow overseer standing by behind active owner", { owner_pid = owner_pid })
                end
                while true do
                    local result = M.channel.select({ events:case_receive() })
                    if not result.ok then return false, "cancel" end
                    local event = result.value
                    if type(event) == "table" then
                        if event.kind == M.process.event.CANCEL then
                            return false, "cancel"
                        elseif tostring(event.from) == owner_pid and (
                            event.kind == M.process.event.EXIT or
                            event.kind == M.process.event.LINK_DOWN or
                            event.kind == M.process.event.MONITOR_DOWN
                        ) then
                            if same_owner_retries == 0 then
                                logger:info("active dataflow overseer exited; promoting standby", { previous_owner = owner_pid })
                            end
                            break
                        end
                    end
                end
                monitor_miss = nil
            end
        elseif monitor_miss then
            error("overseer claim failed after owner exit: " .. tostring(monitor_miss))
        end
        ::continue_claim::
    end
end

local function open_runner_membership(): (any?, any?)
    if not M.pg or type(M.pg.open) ~= "function" then return nil, nil end
    local ok, scope, err = pcall(M.pg.open, M.node_runner.SCOPE_ID)
    if not ok or err or not scope then
        logger:warn("overseer pg runner scope unavailable; using local fallback", {
            scope = M.node_runner.SCOPE_ID,
            error = tostring(ok and err or scope),
        })
        return nil, nil
    end
    local mon_ok, sub, _, mon_err = pcall(function()
        return scope:monitor(M.node_runner.GROUP)
    end)
    if not mon_ok or mon_err or not sub then
        logger:warn("overseer pg runner monitor unavailable", {
            group = M.node_runner.GROUP,
            error = tostring(mon_ok and mon_err or sub),
        })
        return scope, nil
    end
    return scope, sub
end

function M.run(_args: any)
    local events = M.process.events()
    local claimed, stop_reason = claim_overseer_singleton(events)
    if not claimed then
        return { status = stop_reason or "stopped" }
    end

    local runtime = M.new_runtime()
    local runners_scope, membership = open_runner_membership()
    runtime.runners_scope = runners_scope
    reconcile_or_log(runtime, M.bootstrap)
    local inbox = M.process.inbox()

    -- The scan runs every interval; traffic must not postpone it.
    local safety_timer = M.time.after(SAFETY_INTERVAL)
    local membership_ch = membership and membership:channel() or nil
    while true do
        local wake_timer = nil
        local cases = { inbox:case_receive(), events:case_receive(), safety_timer:case_receive() }
        if membership_ch then
            table.insert(cases, membership_ch:case_receive())
        end

        local wake, wake_err = M.next_pending_wake()
        if not wake_err and wake then
            local wait_ns = select(1, duration_until(tostring(wake.wake_at)))
            if wait_ns ~= nil then
                -- An already-due wake must still yield before reconciliation;
                -- time.after rejects zero durations.
                wake_timer = M.time.after(math.max(wait_ns, 1))
                table.insert(cases, wake_timer:case_receive())
            end
        elseif wake_err and not schema_not_ready(wake_err) then
            logger:warn("could not inspect nearest dataflow wake", { error = tostring(wake_err) })
        end

        local result = M.channel.select(cases)
        if not result.ok then break end
        if membership_ch and result.channel == membership_ch then
            local event = result.value
            if type(event) == "table" and event.kind == "member.left" then
                logger:info("dataflow runner member left cluster; reconciling orphans")
                reconcile_or_log(runtime, runtime.bootstrapped and M.safety_reconcile or M.bootstrap)
            end
        elseif result.channel == events then
            local event = result.value
            if event.kind == M.process.event.CANCEL then break end
            if event.kind == M.process.event.EXIT
                or event.kind == M.process.event.LINK_DOWN
                or event.kind == M.process.event.MONITOR_DOWN then
                local ok, exit_err = M.handle_exit(runtime, event)
                if not ok then log_flow("orchestrator EXIT reconciliation failed",
                    tostring(event.from or ""), exit_err) end
            end
        elseif result.channel == wake_timer then
            reconcile_or_log(runtime, runtime.bootstrapped and M.promote_due or M.bootstrap)
        elseif result.channel == inbox then
            local message = result.value
            local topic = message and tostring(message:topic()) or ""
            local payload = message and message:payload():data() or nil
            if topic == TOPIC and type(payload) == "table" and
                type(payload.runtime_epoch) == "string" and payload.runtime_epoch ~= "" then
                runtime.epoch = payload.runtime_epoch
            end
            if not runtime.bootstrapped then
                reconcile_or_log(runtime, M.bootstrap)
            elseif topic == TOPIC and type(payload) == "table" and payload.dataflow_id then
                local function targeted(current: Runtime)
                    return M.handle_activation_hint(current, payload)
                end
                reconcile_or_log(runtime, targeted)
            elseif topic == TOPIC then
                reconcile_or_log(runtime, M.promote_due)
            end
        else
            safety_timer = M.time.after(SAFETY_INTERVAL)
            reconcile_or_log(runtime, runtime.bootstrapped and M.safety_reconcile or M.bootstrap)
        end
    end
    if membership then pcall(function() membership:close() end) end
    if runners_scope then pcall(function() runners_scope:release() end) end
    return { status = "shutdown" }
end

M.NAME = NAME
M.TOPIC = TOPIC
M.duration_until = duration_until
M.schema_not_ready = schema_not_ready
M._claim_overseer_singleton = claim_overseer_singleton
return M
