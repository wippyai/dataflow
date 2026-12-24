local test = require("test")
local overseer: any = require("overseer")
local CURRENT_EPOCH = "runtime-current"

local function activation(id: string, generation: number, launch_args: any?): any
    return {
        dataflow_id = id,
        generation = generation,
        desired_active = true,
        launch_args = launch_args or {},
    }
end

local function workflow(id: string, status: string?): any
    return {
        dataflow_id = id,
        actor_id = "actor:" .. id,
        actor_context = "frame:" .. id,
        status = status or overseer.consts.STATUS.RUNNING,
    }
end

local function process_error(kind: string, message: string)
    return setmetatable({ kind = function() return kind end }, {
        __tostring = function() return message end,
    })
end

local function captures()
    return {
        owners = {},
        lookups = {},
        monitors = {},
        spawns = {},
        sends = {},
        cancels = {},
        terminates = {},
        failures = {},
        claims = {},
        reconstructions = {},
    }
end

local function process_mock(captured)
    local mock = {
        event = { EXIT = "EXIT", LINK_DOWN = "LINK_DOWN", CANCEL = "CANCEL" },
        registry = {
            lookup = function(name)
                table.insert(captured.lookups, name)
                local pid = captured.owners[name]
                if pid then return pid, nil end
                return nil, process_error("NotFound", "name not registered")
            end,
        },
        -- captured.monitors lists installed monitors; like the runtime, a pid is monitored once.
        monitor = function(pid)
            for _, monitored in ipairs(captured.monitors) do
                if monitored == tostring(pid) then return nil, "already monitoring" end
            end
            table.insert(captured.monitors, tostring(pid))
            return true, nil
        end,
        send = function(pid, topic, payload)
            table.insert(captured.sends, { pid = tostring(pid), topic = topic, payload = payload })
            return true, nil
        end,
        cancel = function(pid, timeout)
            table.insert(captured.cancels, { pid = tostring(pid), timeout = timeout })
            return true, nil
        end,
        terminate = function(pid)
            table.insert(captured.terminates, tostring(pid))
            return true, nil
        end,
    }
    mock.with_context = function(context)
        local spawner: any = { context = context }
        function spawner:with_name(name)
            self.name = name
            return self
        end
        function spawner:with_actor(actor)
            self.actor = actor
            return self
        end
        function spawner:with_scope(scope)
            self.scope = scope
            return self
        end
        function spawner:spawn_monitored(source, host, args)
            local pid = "pid-" .. tostring(args.dataflow_id) .. "-" .. tostring(args.activation_generation)
            table.insert(captured.monitors, pid)
            captured.owners[self.name] = pid
            table.insert(captured.spawns, {
                source = source,
                host = host,
                args = args,
                context = self.context,
                name = self.name,
                actor = self.actor,
                scope = self.scope,
                pid = pid,
            })
            return pid, nil
        end
        return spawner
    end
    return mock
end

local function run_tests()
    test.describe("Dataflow overseer IO", function()
        local originals
        local observed
        local activations: { [string]: any } = {}
        local workflows: { [string]: any } = {}

        test.before_each(function()
            originals = {
                activation_repo = overseer.activation_repo,
                commit = overseer.commit,
                dataflow_repo = overseer.dataflow_repo,
                execution_frame = overseer.execution_frame,
                process = overseer.process,
                sql = overseer.sql,
                with_tx = overseer.with_tx,
                pending_due = overseer.pending_due,
                bootstrap = overseer.bootstrap,
                next_pending_wake = overseer.next_pending_wake,
                time = overseer.time,
                channel = overseer.channel,
            }
            observed = captures()
            activations = {} :: { [string]: any }
            workflows = {} :: { [string]: any }
            overseer.process = process_mock(observed)
            overseer.execution_frame = {
                reconstruct = function(actor_id, actor_context)
                    table.insert(observed.reconstructions, {
                        actor_id = actor_id,
                        actor_context = actor_context,
                    })
                    return "restored:" .. actor_id, "scope:" .. actor_id, nil
                end,
            }
            overseer.activation_repo = {
                get = function(id) return activations[id], nil end,
                claim_epoch_tx = function(_tx, id, generation, observed_epoch, runtime_epoch)
                    local row = activations[id]
                    local matches = row and row.generation == generation and row.desired_active and
                        row.owner_epoch == observed_epoch
                    table.insert(observed.claims, {
                        dataflow_id = id,
                        generation = generation,
                        observed_epoch = observed_epoch,
                        runtime_epoch = runtime_epoch,
                        claimed = matches == true,
                    })
                    if matches then row.owner_epoch = runtime_epoch end
                    if not row then return nil, "activation missing" end
                    local result = {}
                    for key, value in pairs(row) do result[key] = value end
                    result.claimed = matches == true
                    return result, nil
                end,
                list_active = function()
                    local rows = {}
                    for _, row in pairs(activations) do
                        if row.desired_active then table.insert(rows, row) end
                    end
                    return rows, nil
                end,
            }
            overseer.dataflow_repo = {
                get = function(id)
                    if workflows[id] then return workflows[id], nil end
                    return nil, "Workflow not found"
                end,
            }
            overseer.commit = {
                fail_activation = function(id, generation, failure)
                    table.insert(observed.failures, {
                        dataflow_id = id,
                        generation = generation,
                        failure = failure,
                    })
                    activations[id].desired_active = false
                    workflows[id].status = overseer.consts.STATUS.COMPLETED_FAILURE
                    return { completed = true, current_generation = generation }, nil
                end,
            }
            overseer.with_tx = function(fn) return fn({}) end
            overseer.pending_due = function() return {}, nil end
        end)

        test.after_each(function()
            for key, value in pairs(originals) do overseer[key] = value end
        end)

        test.it("does not restart a crashed owner when a signal advances before EXIT", function()
            local id = "audit_crash"
            activations[id] = activation(id, 1)
            workflows[id] = workflow(id)
            local runtime = overseer.new_runtime(CURRENT_EPOCH)
            test.is_true(select(1, overseer.reconcile_activation(runtime, activations[id])))
            local pid = observed.spawns[1].pid
            activations[id] = activation(id, 2)
            observed.owners["dataflow." .. id] = nil
            test.is_true(select(1, overseer.handle_exit(runtime, {
                from = pid, result = { error = "unexpected crash" },
            })))
            test.eq(#observed.spawns, 1, "crashed work must not respawn")
            test.eq(#observed.failures, 1)
        end)

        test.it("retains a same-generation EXIT across a temporary database read failure", function()
            local id = "audit_read"
            activations[id] = activation(id, 1)
            workflows[id] = workflow(id)
            local runtime = overseer.new_runtime(CURRENT_EPOCH)
            test.is_true(select(1, overseer.reconcile_activation(runtime, activations[id])))
            local pid = observed.spawns[1].pid
            observed.owners["dataflow." .. id] = nil
            local get = overseer.activation_repo.get
            overseer.activation_repo.get = function() return nil, "temporary database read failure" end
            local handled, err = overseer.handle_exit(runtime, {
                from = pid, result = { error = "unexpected crash" },
            })
            test.is_nil(handled)
            test.contains(err, "temporary database read failure")
            overseer.activation_repo.get = get
            test.not_nil(select(1, overseer.safety_reconcile(runtime)))
            test.eq(#observed.spawns, 1)
            test.eq(#observed.failures, 1, "the exited owner must settle once durable reads recover")
            test.is_nil(overseer.overseer_state.owner_for_dataflow(runtime.ownership, id))
        end)
        test.it("acquires unclaimed work after a temporary claim transaction failure", function()
            local id = "audit_claim"
            activations[id] = activation(id, 1)
            workflows[id] = workflow(id)
            local runtime = overseer.new_runtime(CURRENT_EPOCH)
            overseer.with_tx = function() return nil, "temporary transaction failure" end
            local handled, err = overseer.reconcile_activation(runtime, activations[id])
            test.is_nil(handled)
            test.contains(err, "temporary transaction failure")
            test.eq(#observed.spawns, 0)
            overseer.with_tx = function(fn) return fn({}) end
            test.not_nil(select(1, overseer.safety_reconcile(runtime)))
            test.eq(#observed.spawns, 1, "unclaimed work must be acquired once the database recovers")
            test.eq(#observed.failures, 0)
        end)

        for _, recovery in ipairs({ "hint", "safety scan" }) do
            test.it("acquires work after a canonical lookup failure: " .. recovery, function()
                local id = "lookup_failure"
                activations[id] = activation(id, 1)
                workflows[id] = workflow(id)
                local runtime = overseer.new_runtime(CURRENT_EPOCH)
                local lookup = overseer.process.registry.lookup
                overseer.process.registry.lookup = function()
                    return nil, process_error("Unavailable", "registry unavailable")
                end
                local handled, err = overseer.reconcile_activation(runtime, activations[id])
                test.is_nil(handled)
                test.contains(err, "registry unavailable")
                test.eq(#observed.spawns, 0)
                overseer.process.registry.lookup = lookup
                if recovery == "hint" then
                    test.is_true(select(1, overseer.handle_activation_hint(runtime, { dataflow_id = id })))
                else
                    test.not_nil(select(1, overseer.safety_reconcile(runtime)))
                end
                test.eq(#observed.spawns, 1)
            end)

            test.it("persists an owner failure after a failure-write error: " .. recovery, function()
                local id = "failure_write"
                activations[id] = activation(id, 1)
                workflows[id] = workflow(id)
                local runtime = overseer.new_runtime(CURRENT_EPOCH)
                test.is_true(select(1, overseer.reconcile_activation(runtime, activations[id])))
                local pid = observed.spawns[1].pid
                observed.owners["dataflow." .. id] = nil
                local fail_activation = overseer.commit.fail_activation
                overseer.commit.fail_activation = function() return nil, "temporary write failure" end
                local ok, err = overseer.handle_exit(runtime, { from = pid, result = { error = "owner crashed" } })
                test.is_nil(ok)
                test.contains(err, "temporary write failure")
                overseer.commit.fail_activation = fail_activation
                if recovery == "hint" then
                    test.is_true(select(1, overseer.handle_activation_hint(runtime, { dataflow_id = id })))
                else
                    test.not_nil(select(1, overseer.safety_reconcile(runtime)))
                end
                test.eq(#observed.failures, 1)
                test.eq(#observed.spawns, 1)
            end)
        end

        test.it("arms the safety scan once per interval regardless of inbox traffic", function()
            local inbox = { case_receive = function() return {} end }
            local events = { case_receive = function() return {} end }
            local safety = { case_receive = function() return {} end }
            local other = { case_receive = function() return {} end }
            local message = {
                topic = function() return "unrelated" end,
                payload = function() return { data = function() return nil end } end,
            }
            overseer.process.registry.register = function() return true, nil end
            overseer.process.inbox = function() return inbox end
            overseer.process.events = function() return events end
            overseer.bootstrap = function() return true, nil end
            overseer.next_pending_wake = function() return nil, nil end
            local safety_arms = 0
            overseer.time = {
                parse = originals.time.parse,
                now = originals.time.now,
                RFC3339 = originals.time.RFC3339,
                RFC3339NANO = originals.time.RFC3339NANO,
                after = function(duration)
                    if duration == "30s" then
                        safety_arms = safety_arms + 1
                        return safety
                    end
                    return other
                end,
            }
            local script = {
                { ok = true, channel = inbox, value = message },
                { ok = true, channel = inbox, value = message },
                { ok = true, channel = inbox, value = message },
                { ok = true, channel = safety },
                { ok = false },
            }
            local index = 0
            overseer.channel = { select = function()
                index = index + 1
                return script[index]
            end }

            overseer.run({})

            test.eq(safety_arms, 2, "traffic does not re-arm the pending safety scan; only its firing does")
        end)

        for _, repository in ipairs({ "activation_repo", "dataflow_repo" }) do
        for _, clean_release in ipairs({ false, true }) do
            test.it("retains exit classification after " .. repository .. " read failure: release=" ..
                tostring(clean_release), function()
                local id = "exit_read_failure"
                activations[id] = activation(id, 1)
                workflows[id] = workflow(id)
                local runtime = overseer.new_runtime(CURRENT_EPOCH)
                test.is_true(select(1, overseer.reconcile_activation(runtime, activations[id])))
                local pid = observed.spawns[1].pid
                observed.owners["dataflow." .. id] = nil
                local get = overseer[repository].get
                overseer[repository].get = function() return nil, "temporary read failure" end
                local result = clean_release and { value = {
                    success = true, passivated = true, activation_generation = 1,
                } } or { error = "owner crashed" }
                local ok, err = overseer.handle_exit(runtime, { from = pid, result = result })
                test.is_nil(ok)
                test.contains(err, "temporary read failure")
                test.is_nil(overseer.overseer_state.owner_for_pid(runtime.ownership, pid))
                test.not_nil(overseer.overseer_state.owner_for_dataflow(runtime.ownership, id).exit)
                -- A signal advances durable state while the database is unavailable.
                activations[id] = activation(id, 2)
                overseer[repository].get = get
                test.not_nil(select(1, overseer.safety_reconcile(runtime)))
                test.eq(#observed.spawns, clean_release and 2 or 1)
                test.eq(#observed.failures, clean_release and 0 or 1)
                if clean_release then
                    local owner = test.not_nil(overseer.overseer_state.owner_for_dataflow(runtime.ownership, id))
                    test.eq(owner.pid, observed.spawns[2].pid)
                    test.is_nil(owner.exit, "settled ownership must release its exit evidence")
                    test.eq(observed.sends[#observed.sends].pid, owner.pid)
                else
                    test.is_nil(overseer.overseer_state.owner_for_dataflow(runtime.ownership, id))
                    test.is_nil(runtime.known[id])
                end
                test.is_nil(runtime.nudges[id])
                -- Re-delivery of the old exit cannot disturb the settled result.
                test.is_true(select(1, overseer.handle_exit(runtime, { from = pid, result = result })))
                test.eq(#observed.spawns, clean_release and 2 or 1)
                test.eq(#observed.failures, clean_release and 0 or 1)
            end)
        end
        end

        test.it("cleans exit evidence after cancellation during a database outage", function()
            local id = "exit_cancel"
            activations[id] = activation(id, 1)
            workflows[id] = workflow(id)
            local runtime = overseer.new_runtime(CURRENT_EPOCH)
            test.is_true(select(1, overseer.reconcile_activation(runtime, activations[id])))
            local pid = observed.spawns[1].pid
            observed.owners["dataflow." .. id] = nil
            local get = overseer.activation_repo.get
            overseer.activation_repo.get = function() return nil, "temporary read failure" end
            test.is_nil(select(1, overseer.handle_exit(runtime, { from = pid, result = { error = "crashed" } })))
            overseer.activation_repo.get = get
            activations[id].desired_active = false
            workflows[id].status = overseer.consts.STATUS.CANCELLED
            test.not_nil(select(1, overseer.safety_reconcile(runtime)))
            test.is_nil(overseer.overseer_state.owner_for_dataflow(runtime.ownership, id))
            test.is_nil(overseer.overseer_state.owner_for_pid(runtime.ownership, pid))
            test.is_nil(runtime.nudges[id])
            test.is_nil(runtime.known[id])
            test.eq(#observed.failures, 0)
            test.eq(#observed.spawns, 1)
        end)

        test.it("rechecks an exit after a temporary canonical lookup failure", function()
            local id = "exit_lookup"
            activations[id] = activation(id, 1)
            workflows[id] = workflow(id)
            local runtime = overseer.new_runtime(CURRENT_EPOCH)
            test.is_true(select(1, overseer.reconcile_activation(runtime, activations[id])))
            local pid = observed.spawns[1].pid
            observed.owners["dataflow." .. id] = nil
            local lookup = overseer.process.registry.lookup
            overseer.process.registry.lookup = function() return nil, "registry unavailable" end
            test.is_nil(select(1, overseer.handle_exit(runtime, { from = pid, result = { error = "crashed" } })))
            overseer.process.registry.lookup = lookup
            test.not_nil(select(1, overseer.safety_reconcile(runtime)))
            test.eq(#observed.failures, 1)
            test.eq(#observed.spawns, 1)
            test.is_nil(overseer.overseer_state.owner_for_dataflow(runtime.ownership, id))
        end)

        test.it("keeps a crash terminal when a signal races failure persistence", function()
            local id = "failure_fence"
            activations[id] = activation(id, 1)
            workflows[id] = workflow(id)
            local runtime = overseer.new_runtime(CURRENT_EPOCH)
            test.is_true(select(1, overseer.reconcile_activation(runtime, activations[id])))
            local pid = observed.spawns[1].pid
            observed.owners["dataflow." .. id] = nil
            local fail = overseer.commit.fail_activation
            overseer.commit.fail_activation = function(flow_id, generation, failure)
                if generation == 1 then
                    activations[id] = activation(id, 2)
                    return { completed = false, current_generation = 2 }, nil
                end
                return fail(flow_id, generation, failure)
            end
            test.is_true(select(1, overseer.handle_exit(runtime, { from = pid, result = { error = "crashed" } })))
            test.eq(#observed.failures, 1)
            test.eq(observed.failures[1].generation, 2)
            test.eq(#observed.spawns, 1)
            test.is_nil(overseer.overseer_state.owner_for_dataflow(runtime.ownership, id))
            test.is_nil(runtime.nudges[id])
            test.is_nil(runtime.known[id])
        end)

        test.it("reclaims an uncertain committed epoch without duplicating the owner", function()
            local id = "uncertain_claim"
            activations[id] = activation(id, 1)
            workflows[id] = workflow(id)
            local runtime = overseer.new_runtime(CURRENT_EPOCH)
            overseer.with_tx = function(fn)
                fn({})
                return nil, "commit outcome unavailable"
            end
            test.is_nil(select(1, overseer.reconcile_activation(runtime, activations[id])))
            test.eq(activations[id].owner_epoch, CURRENT_EPOCH)
            test.eq(#observed.spawns, 0)
            overseer.with_tx = function(fn) return fn({}) end
            test.not_nil(select(1, overseer.safety_reconcile(runtime)))
            test.eq(#observed.spawns, 1)
            test.eq(#observed.failures, 0)
            test.eq(observed.claims[2].observed_epoch, CURRENT_EPOCH)
            test.not_nil(select(1, overseer.safety_reconcile(runtime)))
            test.eq(#observed.spawns, 1)
        end)

        for _, clean_release in ipairs({ false, true }) do
        for _, advance in ipairs({ false, true }) do
            test.it("does not restart a lost adoption candidate: release=" .. tostring(clean_release) ..
                "/advance=" .. tostring(advance), function()
                local id = "lost_candidate"
                activations[id] = activation(id, 1)
                workflows[id] = workflow(id)
                local runtime = overseer.new_runtime(CURRENT_EPOCH)
                local old_pid
                if clean_release then
                    test.is_true(select(1, overseer.reconcile_activation(runtime, activations[id])))
                    old_pid = observed.spawns[1].pid
                    activations[id] = activation(id, 2)
                end
                observed.owners["dataflow." .. id] = "direct-owner"
                overseer.with_tx = function() return nil, "transaction unavailable" end
                if clean_release then
                    test.is_nil(select(1, overseer.handle_exit(runtime, { from = old_pid, result = { value = {
                        success = true, passivated = true, activation_generation = 1,
                    } } })))
                else
                    test.is_nil(select(1, overseer.reconcile_activation(runtime, activations[id])))
                end
                if advance then activations[id] = activation(id, activations[id].generation + 1) end
                observed.owners["dataflow." .. id] = nil
                overseer.with_tx = function(fn) return fn({}) end
                test.not_nil(select(1, overseer.safety_reconcile(runtime)))
                test.eq(#observed.failures, 1)
                test.eq(#observed.spawns, clean_release and 1 or 0)
                test.is_nil(overseer.overseer_state.owner_for_dataflow(runtime.ownership, id))
            end)
        end
        end

        test.it("never arms a zero-duration timer for an overdue wake", function()
            local wake_duration = nil
            local timer = { case_receive = function() return {} end }
            overseer.process.registry.register = function() return true, nil end
            overseer.process.inbox = function() return timer end
            overseer.process.events = function() return timer end
            overseer.bootstrap = function() return true, nil end
            overseer.next_pending_wake = function()
                return { wake_at = "2000-01-01T00:00:00Z" }, nil
            end
            overseer.time = {
                parse = originals.time.parse,
                now = originals.time.now,
                RFC3339 = originals.time.RFC3339,
                RFC3339NANO = originals.time.RFC3339NANO,
                after = function(duration)
                    if type(duration) == "number" then
                        wake_duration = duration
                        test.is_true(duration > 0, "time.after rejects zero and negative durations")
                    end
                    return timer
                end,
            }
            overseer.channel = { select = function() return { ok = false } end }

            overseer.run({})

            test.not_nil(wake_duration, "the due wake still schedules immediate reconciliation")
        end)

        test.it("recovers each durable boot activation once under its frozen actor and scope", function()
            activations.boot = activation("boot", 3, { init_func_id = "app:init" })
            activations.boot.owner_epoch = "runtime-before-restart"
            workflows.boot = workflow("boot")
            local runtime = overseer.new_runtime(CURRENT_EPOCH)
            local count, err = overseer.bootstrap(runtime)
            test.is_nil(err)
            test.eq(count, 1)
            test.is_true(runtime.bootstrapped)
            test.eq(#observed.spawns, 1)
            local spawn = observed.spawns[1]
            test.eq(spawn.name, "dataflow.boot")
            test.eq(spawn.source, overseer.consts.ORCHESTRATOR)
            test.eq(spawn.host, overseer.consts.HOST_ID)
            test.eq(spawn.args.activation_generation, 3)
            test.eq(spawn.args.init_func_id, "app:init")
            test.eq(spawn.actor, "restored:actor:boot")
            test.eq(spawn.scope, "scope:actor:boot")
            test.eq(#observed.claims, 1)
            test.eq(observed.claims[1].observed_epoch, "runtime-before-restart")

            local second, second_err = overseer.safety_reconcile(runtime)
            test.is_nil(second_err)
            test.eq(second, 1)
            test.eq(#observed.spawns, 1)
        end)

        test.it("adopts an existing canonical owner without reconstructing or spawning", function()
            activations.live = activation("live", 1)
            workflows.live = workflow("live")
            observed.owners["dataflow.live"] = "pid-existing"
            local ok, err = overseer.reconcile_activation(
                overseer.new_runtime(CURRENT_EPOCH), test.not_nil(activations.live) :: any)
            test.is_nil(err)
            test.is_true(ok)
            test.eq(#observed.spawns, 0)
            test.eq(#observed.reconstructions, 0)
            test.eq(#observed.claims, 1)
            test.eq(observed.claims[1].runtime_epoch, CURRENT_EPOCH)
            test.eq(observed.monitors[1], "pid-existing")
        end)

        test.it("nudges an existing owner for each signal generation without monitoring it again", function()
            activations.burst = activation("burst", 1)
            workflows.burst = workflow("burst")
            local runtime = overseer.new_runtime(CURRENT_EPOCH)
            test.is_true(select(1, overseer.reconcile_activation(runtime, activations.burst)))
            local pid = observed.spawns[1].pid

            for generation = 2, 11 do
                activations.burst.generation = generation
                activations.burst.owner_epoch = nil
                local ok, err = overseer.reconcile_activation(runtime, activations.burst)
                test.is_nil(err)
                test.is_true(ok)
                test.eq(#observed.sends, generation, "each new generation wakes the owner")
                test.eq(observed.sends[generation].pid, pid)
                test.eq(observed.sends[generation].topic, overseer.consts.MESSAGE_TOPIC.WAKE)
                test.eq(observed.sends[generation].payload.generation, generation)
                test.is_nil(runtime.nudges.burst, "delivered nudge is removed")
            end

            test.is_true(select(1, overseer.reconcile_activation(runtime, activations.burst)))
            test.is_true(select(1, overseer.reconcile_activation(runtime, activation("burst", 10))))
            test.eq(#observed.sends, 11, "duplicate and stale generations do not send another nudge")
            test.eq(#observed.spawns, 1)
            test.eq(#observed.monitors, 1)
            test.eq(#observed.failures, 0)
        end)

        test.it("spawns the final generation when signals commit during every claim of one chain", function()
            activations.race = activation("race", 1)
            workflows.race = workflow("race")
            local claim = overseer.activation_repo.claim_epoch_tx
            local commits = 0
            overseer.activation_repo.claim_epoch_tx = function(...)
                local result, err = claim(...)
                if commits < 6 then
                    commits = commits + 1
                    activations.race.generation = activations.race.generation + 1
                    activations.race.owner_epoch = nil
                end
                return result, err
            end

            local runtime = overseer.new_runtime(CURRENT_EPOCH)
            local ok, err = overseer.reconcile_activation(runtime, activations.race)
            test.is_nil(err)
            test.is_true(ok)
            test.eq(#observed.spawns, 1, "one owner for the final generation")
            test.eq(observed.spawns[1].args.activation_generation, 7)

            local _, safety_err = overseer.safety_reconcile(runtime)
            test.is_nil(safety_err)
            test.eq(#observed.spawns, 1, "the safety scan does not spawn a second owner")
            test.eq(#observed.failures, 0)
        end)

        for _, ordering in ipairs({"lookup", "exit"}) do
            test.it("completes signal resume after passivation with ordered " .. ordering, function()
                local id = "passivated_" .. ordering
                activations[id] = activation(id, 1)
                workflows[id] = workflow(id)
                local runtime = overseer.new_runtime(CURRENT_EPOCH)
                test.is_true(select(1, overseer.reconcile_activation(runtime, activations[id])))
                local old_pid = observed.spawns[1].pid
                activations[id].desired_active = false
                observed.owners["dataflow." .. id] = nil
                activations[id] = activation(id, 2)
                if ordering == "exit" then
                    local lookup = overseer.process.registry.lookup
                    local exit_pending = true
                    overseer.process.registry.lookup = function(name)
                        if exit_pending then
                            exit_pending = false
                            local exited, exit_err = overseer.handle_exit(runtime, {from = old_pid, result = {value = {
                                success = true, passivated = true, activation_generation = 1,
                            }}})
                            test.is_nil(exit_err)
                            test.is_true(exited)
                        end
                        return lookup(name)
                    end
                    local ok, err = overseer.reconcile_activation(runtime, activations[id])
                    test.is_nil(err)
                    test.is_true(ok)
                else
                    local ok, err = overseer.reconcile_activation(runtime, activations[id])
                    test.is_nil(err)
                    test.is_true(ok)
                    test.eq(#observed.spawns, 1, "a missing name must wait for the monitored EXIT")
                    test.is_true(select(1, overseer.handle_exit(runtime, {from = old_pid, result = {value = {
                        success = true, passivated = true, activation_generation = 1,
                    }}})))
                end
                test.eq(#observed.failures, 0)
                test.eq(#observed.spawns, 2)
                local owner = test.not_nil(overseer.overseer_state.owner_for_dataflow(runtime.ownership, id))
                test.eq(owner.generation, 2)
                test.eq(owner.pid, observed.spawns[2].pid)
                test.eq(observed.sends[2].pid, owner.pid)
                test.eq(observed.sends[2].payload.generation, 2)
                test.is_nil(runtime.nudges[id])
                workflows[id].status = overseer.consts.STATUS.COMPLETED_SUCCESS
                activations[id].desired_active = false
                test.is_true(select(1, overseer.reconcile_activation(runtime, activations[id], workflows[id])))
                test.is_nil(overseer.overseer_state.owner_for_dataflow(runtime.ownership, id))
                test.eq(#observed.failures, 0)
            end)
        end

        for _, inactive_hint in ipairs({false, true}) do
        for _, hint_before_exit in ipairs({false, true}) do
            test.it("resumes a generation adopted while its old owner was parking: hint=" ..
                tostring(hint_before_exit) .. "/inactive=" .. tostring(inactive_hint), function()
                local id = "parking_handoff"
                activations[id] = activation(id, 1)
                workflows[id] = workflow(id)
                local runtime = overseer.new_runtime(CURRENT_EPOCH)
                test.is_true(select(1, overseer.reconcile_activation(runtime, activations[id])))
                local old_pid = observed.spawns[1].pid

                -- The owner released generation 1, but still has its canonical
                -- name while finishing. A signal arrives before it exits.
                if inactive_hint then
                    activations[id].desired_active = false
                    test.is_true(select(1, overseer.reconcile_activation(runtime, activations[id])))
                    test.eq(#observed.cancels, 0, "a parked generation exits through its own lifecycle")
                end
                activations[id] = activation(id, 2)
                test.is_true(select(1, overseer.reconcile_activation(runtime, activations[id])))
                test.eq(#observed.spawns, 1)
                test.eq(#observed.sends, 2, "a newly claimed generation must wake the existing owner")
                test.eq(#observed.monitors, 1, "keep the existing monitor across passivation")
                test.eq(observed.sends[2].pid, old_pid)
                observed.owners["dataflow." .. id] = nil
                if hint_before_exit then
                    test.is_true(select(1, overseer.reconcile_activation(runtime, activations[id])))
                    test.eq(#observed.failures, 0, "the installed monitor supplies the exit result")
                end
                local ok, err = overseer.handle_exit(runtime, { from = old_pid, result = { value = {
                    success = true, pending = true, passivated = true, activation_generation = 1,
                } } })
                test.is_nil(err)
                test.is_true(ok)
                test.eq(#observed.failures, 0)
                test.eq(#observed.spawns, 2)
                test.eq(observed.spawns[2].args.activation_generation, 2)
                test.eq(observed.sends[#observed.sends].pid, observed.spawns[2].pid)
                test.is_nil(overseer.overseer_state.owner_for_pid(runtime.ownership, old_pid))
                test.is_nil(runtime.nudges[id])
            end)
        end
        end

        test.it("releases a parked owner's tracking when no new signal arrives", function()
            local id = "parked_cleanup"
            activations[id] = activation(id, 1)
            workflows[id] = workflow(id)
            local runtime = overseer.new_runtime(CURRENT_EPOCH)
            test.is_true(select(1, overseer.reconcile_activation(runtime, activations[id])))
            local pid = observed.spawns[1].pid
            activations[id].desired_active = false
            test.is_true(select(1, overseer.reconcile_activation(runtime, activations[id])))
            test.eq(#observed.cancels, 0)
            test.not_nil(overseer.overseer_state.owner_for_pid(runtime.ownership, pid))
            observed.owners["dataflow." .. id] = nil
            test.is_true(select(1, overseer.handle_exit(runtime, { from = pid, result = { value = {
                success = true, passivated = true, activation_generation = 1,
            } } })))
            test.is_nil(overseer.overseer_state.owner_for_dataflow(runtime.ownership, id))
            test.is_nil(overseer.overseer_state.owner_for_pid(runtime.ownership, pid))
            test.is_nil(runtime.nudges[id])
            test.eq(#observed.failures, 0)
            test.eq(#observed.spawns, 1)
        end)

        for _, result in ipairs({
            { value = { success = true, passivated = true, activation_generation = 2 } },
            { value = { success = true, passivated = true, activation_generation = 3 } },
            { value = { success = true, passivated = true, activation_generation = 0 } },
            { value = { success = false, passivated = true, activation_generation = 1 } },
            { value = { success = true, passivated = false, activation_generation = 1 } },
            { value = { success = true, passivated = true, activation_generation = 1, error = "failed" } },
            { error = "owner crashed", value = {
                success = true, passivated = true, activation_generation = 1,
            } },
        }) do
            test.it("fails an exited owner without proof of releasing an older generation: " ..
                tostring(result.error or result.value.activation_generation) .. "/" ..
                tostring(result.value.success) .. "/" .. tostring(result.value.passivated), function()
                local id = "unproven_handoff"
                activations[id] = activation(id, 1)
                workflows[id] = workflow(id)
                local runtime = overseer.new_runtime(CURRENT_EPOCH)
                test.is_true(select(1, overseer.reconcile_activation(runtime, activations[id])))
                local pid = observed.spawns[1].pid
                activations[id] = activation(id, 2)
                test.is_true(select(1, overseer.reconcile_activation(runtime, activations[id])))
                observed.owners["dataflow." .. id] = nil
                test.is_true(select(1, overseer.reconcile_activation(runtime, activations[id])))
                test.eq(#observed.failures, 0, "wait for the monitored EXIT before classifying it")
                test.is_true(select(1, overseer.handle_exit(runtime, { from = pid, result = result })))
                test.eq(#observed.spawns, 1, "a crash must not respawn business work")
                test.eq(#observed.failures, 1)
                test.is_nil(overseer.overseer_state.owner_for_dataflow(runtime.ownership, id))
                test.is_nil(overseer.overseer_state.owner_for_pid(runtime.ownership, pid))
            end)
        end

        test.it("retries an undelivered nudge after verifying the existing owner", function()
            activations.retry_nudge = activation("retry_nudge", 1)
            workflows.retry_nudge = workflow("retry_nudge")
            local runtime = overseer.new_runtime(CURRENT_EPOCH)
            local send = overseer.process.send
            overseer.process.send = function() return nil, "mailbox unavailable" end

            test.is_true(select(1, overseer.reconcile_activation(runtime, activations.retry_nudge)))
            test.not_nil(runtime.nudges.retry_nudge, "failed delivery keeps the nudge")
            overseer.process.send = send

            local ok, err = overseer.reconcile_activation(runtime, activations.retry_nudge)
            test.is_nil(err)
            test.is_true(ok)
            test.eq(#observed.sends, 1)
            test.eq(observed.sends[1].payload.generation, 1)
            test.is_nil(runtime.nudges.retry_nudge)
            test.eq(#observed.monitors, 1)
        end)

        test.it("keeps the atomic spawn monitor when the owner exits before another lookup", function()
            local id = "fast_park"
            activations[id] = activation(id, 1)
            workflows[id] = workflow(id)
            local lookup = overseer.process.registry.lookup
            overseer.process.registry.lookup = function(name)
                if #observed.spawns > 0 then observed.owners[name] = nil end
                return lookup(name)
            end
            overseer.process.monitor = function() return nil, "pid not registered" end
            local runtime = overseer.new_runtime(CURRENT_EPOCH)
            test.is_true(select(1, overseer.reconcile_activation(runtime, activations[id])))
            test.eq(#observed.failures, 0, "spawn_monitored installed the monitor before dispatch")
            local pid = observed.spawns[1].pid
            test.not_nil(overseer.overseer_state.owner_for_pid(runtime.ownership, pid))
            activations[id].desired_active = false
            test.is_true(select(1, overseer.handle_exit(runtime, { from = pid, result = { value = {
                success = true, passivated = true, activation_generation = 1,
            } } })))
            test.is_nil(overseer.overseer_state.owner_for_pid(runtime.ownership, pid))
            test.eq(#observed.failures, 0)
        end)

        test.it("monitors the owner that already holds the name when spawning", function()
            activations.taken = activation("taken", 1)
            workflows.taken = workflow("taken")
            local spawn_context = overseer.process.with_context
            overseer.process.with_context = function(context)
                local spawner = spawn_context(context)
                function spawner:spawn_monitored()
                    observed.owners[self.name] = "pid-direct-call"
                    return "pid-direct-call", nil
                end
                return spawner
            end
            test.is_true(select(1, overseer.reconcile_activation(
                overseer.new_runtime(CURRENT_EPOCH), activations.taken)))
            test.eq(observed.monitors[1], "pid-direct-call")
        end)

        test.it("releases an owner that parks between the spawn and its monitor", function()
            activations.parked = activation("parked", 1)
            workflows.parked = workflow("parked")
            local spawn_context = overseer.process.with_context
            overseer.process.with_context = function(context)
                local spawner = spawn_context(context)
                function spawner:spawn_monitored()
                    activations.parked.desired_active = false
                    return "pid-direct-call", nil
                end
                return spawner
            end
            overseer.process.monitor = function() return nil, "pid not registered" end
            local runtime = overseer.new_runtime(CURRENT_EPOCH)
            test.is_true(select(1, overseer.reconcile_activation(runtime, activations.parked)))
            test.is_nil(overseer.overseer_state.owner_for_dataflow(runtime.ownership, "parked"))
            test.eq(#observed.failures, 0)
        end)

        test.it("uses the monitor installed atomically by spawn_monitored", function()
            activations.monitored = activation("monitored", 1)
            workflows.monitored = workflow("monitored")
            overseer.process.monitor = function(pid)
                error("spawn_monitored already installed the monitor for " .. tostring(pid))
            end

            local ok, err = overseer.reconcile_activation(
                overseer.new_runtime(CURRENT_EPOCH), activations.monitored)
            test.is_nil(err)
            test.is_true(ok)
            test.eq(#observed.spawns, 1)
            test.eq(#observed.failures, 0)
            test.eq(observed.monitors[1], observed.spawns[1].pid)
        end)

        test.it("fails a missing owner after an overseer-only restart in the same runtime epoch", function()
            activations.service_restart = activation("service_restart", 7)
            activations.service_restart.owner_epoch = CURRENT_EPOCH
            workflows.service_restart = workflow("service_restart")

            local ok, err = overseer.reconcile_activation(
                overseer.new_runtime(CURRENT_EPOCH),
                test.not_nil(activations.service_restart) :: any)
            test.is_nil(err)
            test.is_true(ok)
            test.eq(#observed.claims, 0)
            test.eq(#observed.spawns, 0)
            test.eq(#observed.failures, 1)
            test.eq(observed.failures[1].failure.reason, "same_runtime_owner_missing")
        end)

        test.it("terminalizes a runtime owner loss once and never respawns it", function()
            activations.crash = activation("crash", 4)
            workflows.crash = workflow("crash")
            local runtime = overseer.new_runtime(CURRENT_EPOCH)
            test.is_true(select(1, overseer.reconcile_activation(runtime, activations.crash)))
            local pid = observed.spawns[1].pid
            observed.owners["dataflow.crash"] = nil

            local handled, exit_err = overseer.handle_exit(runtime, {
                kind = overseer.process.event.EXIT,
                from = pid,
                result = { error = "executor panicked" },
            })
            test.is_nil(exit_err)
            test.is_true(handled)
            test.eq(#observed.failures, 1)
            test.eq(observed.failures[1].generation, 4)
            test.eq(observed.failures[1].failure.message, "executor panicked")
            test.eq(#observed.spawns, 1)

            local _, safety_err = overseer.safety_reconcile(runtime)
            test.is_nil(safety_err)
            test.eq(#observed.failures, 1)
            test.eq(#observed.spawns, 1)
        end)

        test.it("does not let a stale EXIT fail a newer activation generation", function()
            activations.race = activation("race", 1)
            workflows.race = workflow("race")
            local runtime = overseer.new_runtime(CURRENT_EPOCH)
            test.is_true(select(1, overseer.reconcile_activation(runtime, activations.race)))
            local old_pid = observed.spawns[1].pid

            activations.race = activation("race", 2)
            observed.owners["dataflow.race"] = "pid-new"
            local handled, err = overseer.handle_exit(runtime, {
                kind = overseer.process.event.EXIT,
                from = old_pid,
                result = { error = "old owner exited" },
            })
            test.is_nil(err)
            test.is_true(handled)
            test.eq(#observed.failures, 0)
            test.eq(#observed.spawns, 1)
            test.eq(observed.monitors[#observed.monitors], "pid-new")
        end)

        test.it("fails an unreconstructable execution frame instead of root-spawning or retrying", function()
            activations.frame = activation("frame", 2)
            workflows.frame = workflow("frame")
            overseer.execution_frame = {
                reconstruct = function() return nil, nil, "policy no longer exists" end,
            }
            local ok, err = overseer.reconcile_activation(
                overseer.new_runtime(CURRENT_EPOCH), test.not_nil(activations.frame) :: any)
            test.is_nil(err)
            test.is_true(ok)
            test.eq(#observed.spawns, 0)
            test.eq(#observed.failures, 1)
            test.contains(observed.failures[1].failure.message, "policy no longer exists")
        end)

        test.it("stops a monitored process after durable cancellation", function()
            activations.cancelled = activation("cancelled", 5)
            workflows.cancelled = workflow("cancelled")
            local runtime = overseer.new_runtime(CURRENT_EPOCH)
            test.is_true(select(1, overseer.reconcile_activation(runtime, activations.cancelled)))
            local pid = observed.spawns[1].pid
            activations.cancelled.desired_active = false
            workflows.cancelled.status = overseer.consts.STATUS.CANCELLED

            local ok, err = overseer.reconcile_activation(
                runtime, test.not_nil(activations.cancelled) :: any,
                test.not_nil(workflows.cancelled) :: any)
            test.is_nil(err)
            test.is_true(ok)
            test.eq(#observed.cancels, 1)
            test.eq(observed.cancels[1].pid, pid)
            test.eq(#observed.failures, 0)
        end)

        test.it("promotes an exact due wake once and nudges the acquired owner", function()
            local due = activation("due", 6)
            due.promoted = true
            activations.due = due
            workflows.due = workflow("due")
            local calls = 0
            overseer.pending_due = function()
                return { { dataflow_id = "due", wake_key = "yield:one", wake_at = "2026-07-24T00:00:00Z" } }, nil
            end
            overseer.activation_repo.activate_due_tx = function(_tx, id, key)
                calls = calls + 1
                test.eq(id, "due")
                test.eq(key, "yield:one")
                if calls == 1 then return due, nil end
                return { promoted = false, already_promoted = true, generation = 6 }, nil
            end

            local runtime = overseer.new_runtime(CURRENT_EPOCH)
            local first, first_err = overseer.promote_due(runtime)
            local second, second_err = overseer.promote_due(runtime)
            test.is_nil(first_err)
            test.is_nil(second_err)
            test.eq(first, 1)
            test.eq(second, 0)
            test.eq(#observed.spawns, 1)
            test.eq(#observed.sends, 1)
            test.eq(observed.sends[1].topic, overseer.consts.MESSAGE_TOPIC.WAKE)
            test.eq(observed.sends[1].payload.wake_key, "yield:one")
            test.eq(observed.sends[1].payload.generation, 6)
        end)

        test.it("recovers an activation whose notification was lost on the safety scan", function()
            local runtime = overseer.new_runtime(CURRENT_EPOCH)
            activations.lost = activation("lost", 9)
            workflows.lost = workflow("lost")
            local count, err = overseer.safety_reconcile(runtime)
            test.is_nil(err)
            test.eq(count, 1)
            test.eq(#observed.spawns, 1)
            test.eq(observed.spawns[1].args.activation_generation, 9)
        end)

        test.it("recognizes missing SQLite and PostgreSQL migration state", function()
            test.is_true(overseer.schema_not_ready("no such table: dataflow_activations"))
            test.is_true(overseer.schema_not_ready('relation "dataflow_wakes" does not exist'))
            test.is_false(overseer.schema_not_ready("database connection lost"))
        end)

        test.it("notifies only the overseer topology", function()
            local ok, err = overseer.notify({ dataflow_id = "df", generation = 1 })
            test.is_nil(err)
            test.is_true(ok)
            test.eq(#observed.sends, 1)
            test.eq(observed.sends[1].pid, "dataflow.overseer")
            test.eq(observed.sends[1].topic, "dataflow.activation.changed")
        end)

        test.it("backs off exponentially on repeated MONITOR_DOWN for same standby owner", function()
            local owner_pid = "{node-2@app:processes|0x00026}"
            local register_calls = 0
            local backoff_delays = {}
            local events_ch = {
                case_receive = function(self) return { ch = self } end,
            }
            local pending_timer = nil

            overseer.process.pid = function() return "{node-1@app:processes|0x00027}" end
            overseer.process.event = {
                CANCEL = "CANCEL",
                EXIT = "EXIT",
                LINK_DOWN = "LINK_DOWN",
                MONITOR_DOWN = "MONITOR_DOWN",
            }
            overseer.process.registry.CONSISTENT = "consistent"
            overseer.process.registry.register = function()
                register_calls = register_calls + 1
                if register_calls >= 6 then
                    return true, nil
                end
                return false, errors.new({ kind = errors.ALREADY_EXISTS, message = "already registered" })
            end
            overseer.process.registry.lookup = function()
                return owner_pid, nil
            end
            overseer.process.monitor = function()
                return true, nil
            end
            overseer.time = {
                after = function(delay)
                    backoff_delays[#backoff_delays + 1] = delay
                    pending_timer = {
                        case_receive = function(self) return { ch = self } end,
                    }
                    return pending_timer
                end,
            }
            overseer.channel = {
                select = function(cases)
                    if #cases == 2 and pending_timer then
                        local t = pending_timer
                        pending_timer = nil
                        return { ok = true, channel = t, value = true }
                    end
                    return {
                        ok = true,
                        channel = events_ch,
                        value = { kind = "MONITOR_DOWN", from = owner_pid },
                    }
                end,
            }

            local claimed, reason = overseer._claim_overseer_singleton(events_ch)
            test.is_true(claimed)
            test.is_nil(reason)
            test.eq(#backoff_delays, 4)
            test.eq(backoff_delays[1], "250ms")
            test.eq(backoff_delays[2], "500ms")
            test.eq(backoff_delays[3], "1000ms")
            test.eq(backoff_delays[4], "2000ms")
        end)

        test.it("wakes immediately on CANCEL during standby backoff", function()
            local owner_pid = "{node-2@app:processes|0x00026}"
            local events_ch = {
                case_receive = function(self) return { ch = self } end,
            }

            overseer.process.pid = function() return "{node-1@app:processes|0x00027}" end
            overseer.process.event = {
                CANCEL = "CANCEL",
                EXIT = "EXIT",
                LINK_DOWN = "LINK_DOWN",
                MONITOR_DOWN = "MONITOR_DOWN",
            }
            overseer.process.registry.CONSISTENT = "consistent"
            overseer.process.registry.register = function()
                return false, errors.new({ kind = errors.ALREADY_EXISTS, message = "already registered" })
            end
            overseer.process.registry.lookup = function()
                return owner_pid, nil
            end
            overseer.process.monitor = function() return true, nil end
            overseer.time = {
                after = function()
                    return { case_receive = function(self) return { ch = self } end }
                end,
            }
            overseer.channel = {
                select = function(cases)
                    if #cases == 2 then
                        return { ok = true, channel = events_ch, value = { kind = "CANCEL" } }
                    end
                    return { ok = true, channel = events_ch, value = { kind = "MONITOR_DOWN", from = owner_pid } }
                end,
            }

            local claimed, reason = overseer._claim_overseer_singleton(events_ch)
            test.is_false(claimed)
            test.eq(reason, "cancel")
        end)

        test.it("retries transient raft leadership errors during singleton claim until leader recovers", function()
            local register_calls = 0
            local backoff_delays = {}
            local events_ch = {
                case_receive = function(self) return { ch = self } end,
            }
            local pending_timer = nil

            overseer.process.pid = function() return "{node-2@app:processes|0x0002b}" end
            overseer.process.event = {
                CANCEL = "CANCEL",
                EXIT = "EXIT",
                LINK_DOWN = "LINK_DOWN",
                MONITOR_DOWN = "MONITOR_DOWN",
            }
            overseer.process.registry.CONSISTENT = "consistent"
            overseer.process.registry.register = function()
                register_calls = register_calls + 1
                if register_calls == 1 then
                    return false, errors.new({ kind = errors.UNAVAILABLE, message = "no raft leader", retryable = true })
                elseif register_calls == 2 then
                    return false, "not the raft leader"
                elseif register_calls == 3 then
                    return false, errors.new({ kind = errors.TIMEOUT, message = "raft commit timed out" })
                end
                return true, nil
            end
            overseer.time = {
                after = function(delay)
                    backoff_delays[#backoff_delays + 1] = delay
                    pending_timer = {
                        case_receive = function(self) return { ch = self } end,
                    }
                    return pending_timer
                end,
            }
            overseer.channel = {
                select = function(cases)
                    if #cases == 2 and pending_timer then
                        local t = pending_timer
                        pending_timer = nil
                        return { ok = true, channel = t, value = true }
                    end
                    error("unexpected select call")
                end,
            }

            local claimed, reason = overseer._claim_overseer_singleton(events_ch)
            test.is_true(claimed)
            test.is_nil(reason)
            test.eq(register_calls, 4)
            test.eq(#backoff_delays, 3)
            test.eq(backoff_delays[1], "250ms")
            test.eq(backoff_delays[2], "500ms")
            test.eq(backoff_delays[3], "1000ms")
        end)

        test.it("fails fast on non-transient singleton registration error", function()
            local register_calls = 0
            local events_ch = {
                case_receive = function(self) return { ch = self } end,
            }

            overseer.process.pid = function() return "{node-2@app:processes|0x0002b}" end
            overseer.process.registry.CONSISTENT = "consistent"
            overseer.process.registry.register = function()
                register_calls = register_calls + 1
                return false, errors.new({ kind = errors.PERMISSION_DENIED, message = "policy denied" })
            end

            local ok, err = pcall(overseer._claim_overseer_singleton, events_ch)
            test.is_false(ok)
            test.eq(register_calls, 1)
            test.is_true(tostring(err):find("policy denied", 1, true) ~= nil)
        end)
    end)
end

return { run_tests = test.run_cases(run_tests) }
