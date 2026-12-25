local test = require("test")
local node_runner = require("node_runner")
local overseer = require("overseer")

local function run_tests()
    test.describe("Distributed Dataflow Node Runner", function()
        local saved_runner
        local saved_overseer
        local observed

        local function reset()
            observed = {
                sends = {},
                spawns = {},
                failures = {},
                claims = {},
                lookups = {},
                monitors = {},
            }
            saved_runner = {
                activation_repo = node_runner.activation_repo,
                commit = node_runner.commit,
                dataflow_repo = node_runner.dataflow_repo,
                execution_frame = node_runner.execution_frame,
                process = node_runner.process,
                with_tx = node_runner.with_tx,
                load_runtime_epoch = node_runner.load_runtime_epoch,
            }
            saved_overseer = {
                process = overseer.process,
            }
        end

        local function restore()
            for k, v in pairs(saved_runner) do node_runner[k] = v end
            for k, v in pairs(saved_overseer) do overseer[k] = v end
        end

        test.before_each(reset)
        test.after_each(restore)

        test.it("parses node IDs from PIDs and composite claim epochs", function()
            test.eq(node_runner.parse_node_id("{node-2@app:processes|0x0014a}"), "node-2")
            test.eq(node_runner.parse_node_id("node-3@app:processes|0x00999"), "node-3")
            test.eq(node_runner.parse_node_id("node-1|0194abcd-1234-5678-9abc-def012345678"), "node-1")
            test.is_nil(node_runner.parse_node_id("{app:processes|0x0014a}"))
            test.is_nil(node_runner.parse_node_id("0194abcd-1234-5678-9abc-def012345678"))
            test.is_nil(node_runner.parse_node_id(""))
            test.is_nil(node_runner.parse_node_id(nil))

            test.eq(node_runner.make_claim_epoch("node-2", "ep-1"), "node-2|ep-1")
            test.eq(node_runner.make_claim_epoch(nil, "ep-1"), "ep-1")
        end)

        test.it("spreads launches round-robin across all live runners including headless workers", function()
            local members = {
                "{node-3@app:processes|0x03}",
                "{node-1@app:processes|0x01}",
                "{node-2@app:processes|0x02}",
            }
            local counts = {}
            local state = node_runner.new_state("{node-1@app:processes|0x01}", "ep-1")
            state.scope = {
                get_members = function() return members, nil end,
            }
            local local_execs = 0
            node_runner.process = {
                send = function(pid, topic, payload)
                    table.insert(observed.sends, { pid = pid, topic = topic, payload = payload })
                    return true, nil
                end,
                registry = {
                    lookup = function() return nil, "not found" end,
                },
                monitor = function() return true, nil end,
                with_context = function()
                    local builder = {}
                    function builder:with_name() return self end
                    function builder:with_actor() return self end
                    function builder:with_scope() return self end
                    function builder:spawn_monitored(entry, host, args)
                        local_execs = local_execs + 1
                        table.insert(observed.spawns, { entry = entry, host = host, args = args })
                        return "{node-1@app:processes|0x100" .. local_execs .. "}", nil
                    end
                    return builder
                end,
            }
            node_runner.with_tx = function(fn) return fn({}) end
            node_runner.activation_repo = {
                get = function(id)
                    return { dataflow_id = id, generation = 1, desired_active = true, owner_epoch = nil }, nil
                end,
                claim_epoch_tx = function(_tx, id, gen, obs, tok)
                    table.insert(observed.claims, { id = id, gen = gen, obs = obs, tok = tok })
                    return { claimed = true }, nil
                end,
            }
            node_runner.dataflow_repo = {
                get = function(id)
                    return { dataflow_id = id, status = "pending", actor_id = "u1", actor_context = "ctx" }, nil
                end,
            }
            node_runner.execution_frame = {
                reconstruct = function() return { id = "u1" }, { id = "s1" }, nil end,
            }

            for i = 1, 6 do
                local target, err = node_runner.dispatch(state, { dataflow_id = "wf-" .. i, generation = 1 })
                test.is_nil(err)
                counts[target] = (counts[target] or 0) + 1
            end

            -- Exact 2/2/2 distribution across ingress node-1 and headless node-2, node-3
            test.eq(counts["{node-1@app:processes|0x01}"], 2)
            test.eq(counts["{node-2@app:processes|0x02}"], 2)
            test.eq(counts["{node-3@app:processes|0x03}"], 2)
            test.eq(local_execs, 2)
            test.eq(#observed.sends, 4)
            for _, send in ipairs(observed.sends) do
                test.eq(send.topic, node_runner.TOPIC_EXECUTE)
            end
            for _, spawn in ipairs(observed.spawns) do
                test.is_true(spawn.args.managed_by_runner)
            end
        end)

        test.it("prevents duplicate spawns when two nodes race on the same generation", function()
            local owner = nil
            local spawn_count = 0
            node_runner.with_tx = function(fn) return fn({}) end
            node_runner.activation_repo = {
                get = function(id)
                    return { dataflow_id = id, generation = 2, desired_active = true, owner_epoch = owner }, nil
                end,
                claim_epoch_tx = function(_tx, _id, _gen, obs, tok)
                    if obs == nil and owner == nil then
                        owner = tok
                        return { claimed = true }, nil
                    end
                    if obs ~= nil and owner == obs then
                        owner = tok
                        return { claimed = true }, nil
                    end
                    return { claimed = false }, nil
                end,
            }
            node_runner.dataflow_repo = {
                get = function(id)
                    return { dataflow_id = id, status = "running", actor_id = "u1", actor_context = "ctx" }, nil
                end,
            }
            node_runner.execution_frame = {
                reconstruct = function() return { id = "u1" }, { id = "s1" }, nil end,
            }
            node_runner.process = {
                registry = { lookup = function() return nil, "not found" end },
                monitor = function() return true, nil end,
                with_context = function()
                    local builder = {}
                    function builder:with_name() return self end
                    function builder:with_actor() return self end
                    function builder:with_scope() return self end
                    function builder:spawn_monitored()
                        spawn_count = spawn_count + 1
                        return "{node-1@app:processes|0xaaa}", nil
                    end
                    return builder
                end,
            }

            local node_a = node_runner.new_state("{node-1@app:processes|0x01}", "ep-a")
            local node_b = node_runner.new_state("{node-2@app:processes|0x02}", "ep-b")

            local ok_a, err_a = node_runner.execute_local(node_a, { dataflow_id = "wf-race", generation = 2 })
            local ok_b, err_b = node_runner.execute_local(node_b, { dataflow_id = "wf-race", generation = 2 })

            test.is_true(ok_a)
            test.is_nil(err_a)
            test.is_true(ok_b)
            test.is_nil(err_b)
            test.eq(spawn_count, 1)
            test.eq(owner, "node-1|ep-a")
        end)

        test.it("ignores clean passivation and stale owners on exit but fails same-node crashes", function()
            local db_row = {
                dataflow_id = "wf-exit",
                generation = 3,
                desired_active = true,
                owner_epoch = "node-1|ep-a",
            }
            node_runner.activation_repo = {
                get = function() return db_row, nil end,
            }
            node_runner.commit = {
                fail_activation = function(id, gen, details)
                    table.insert(observed.failures, { id = id, gen = gen, details = details })
                    return { completed = true }, nil
                end,
            }

            local state = node_runner.new_state("{node-1@app:processes|0x01}", "ep-a")
            state.by_pid["p1"] = { dataflow_id = "wf-exit", generation = 3, claim_epoch = "node-1|ep-a", pid = "p1" }
            state.by_dataflow["wf-exit"] = state.by_pid["p1"]

            -- Clean passivation does not fail
            node_runner.handle_exit(state, {
                from = "p1",
                result = { value = { success = true, passivated = true } },
            })
            test.eq(#observed.failures, 0)

            -- Re-track and simulate ownership moved to node-2 before exit arrived
            state.by_pid["p2"] = { dataflow_id = "wf-exit", generation = 3, claim_epoch = "node-1|ep-a", pid = "p2" }
            state.by_dataflow["wf-exit"] = state.by_pid["p2"]
            db_row.owner_epoch = "node-2|ep-b"
            node_runner.handle_exit(state, {
                from = "p2",
                result = { error = "boom" },
            })
            test.eq(#observed.failures, 0)

            -- Same-node owner crash terminalizes exact generation
            db_row.owner_epoch = "node-1|ep-a"
            state.by_pid["p3"] = { dataflow_id = "wf-exit", generation = 3, claim_epoch = "node-1|ep-a", pid = "p3" }
            state.by_dataflow["wf-exit"] = state.by_pid["p3"]
            node_runner.handle_exit(state, {
                from = "p3",
                result = { error = "crash" },
            })
            test.eq(#observed.failures, 1)
            test.eq(observed.failures[1].id, "wf-exit")
            test.eq(observed.failures[1].gen, 3)
        end)

        test.it("overseer ignores live-node workflows and revives departed-node orphans round-robin", function()
            local surviving = {
                "{node-1@app:processes|0x01}",
                "{node-3@app:processes|0x03}",
            }
            local runtime = overseer.new_runtime("overseer-ep")
            runtime.runners_scope = {
                get_members = function() return surviving, nil end,
            }
            overseer.process = {
                send = function(pid, topic, payload)
                    table.insert(observed.sends, { pid = pid, topic = topic, payload = payload })
                    return true, nil
                end,
                registry = {
                    lookup = function(name)
                        if name == "dataflow.wf-dead" then
                            -- Simulate stale dead-node EVENTUAL entry not reaped yet!
                            return "{node-2@app:processes|0xdead}", nil
                        end
                        if name == "dataflow.wf-moved" then
                            -- Already live on surviving node-3
                            return "{node-3@app:processes|0xbeef}", nil
                        end
                        return nil, "not found"
                    end,
                },
            }

            -- 1. Live node-1 workflow -> untouched
            local ok1, err1 = overseer.reconcile_activation(runtime, {
                dataflow_id = "wf-live",
                generation = 1,
                desired_active = true,
                owner_epoch = "node-1|ep-1",
            })
            test.is_true(ok1); test.is_nil(err1)
            test.eq(#observed.sends, 0)

            -- 2. Departed node-2 workflow whose EVENTUAL entry already moved to live node-3 -> untouched
            local ok2, err2 = overseer.reconcile_activation(runtime, {
                dataflow_id = "wf-moved",
                generation = 1,
                desired_active = true,
                owner_epoch = "node-2|ep-2",
            })
            test.is_true(ok2); test.is_nil(err2)
            test.eq(#observed.sends, 0)

            -- 3. Departed node-2 orphan with stale dead-node EVENTUAL entry -> revived with reclaim_from_epoch
            local ok3, err3 = overseer.reconcile_activation(runtime, {
                dataflow_id = "wf-dead",
                generation = 4,
                desired_active = true,
                owner_epoch = "node-2|ep-2",
            })
            test.is_true(ok3); test.is_nil(err3)
            test.eq(#observed.sends, 1)
            test.eq(observed.sends[1].pid, "{node-1@app:processes|0x01}")
            test.eq(observed.sends[1].topic, node_runner.TOPIC_EXECUTE)
            test.eq(observed.sends[1].payload.reclaim_from_epoch, "node-2|ep-2")

            -- 4. Unclaimed activation (owner_epoch == nil) -> dispatched to next survivor (node-3)
            local ok4, err4 = overseer.reconcile_activation(runtime, {
                dataflow_id = "wf-unclaimed",
                generation = 1,
                desired_active = true,
                owner_epoch = nil,
            })
            test.is_true(ok4); test.is_nil(err4)
            test.eq(#observed.sends, 2)
            test.eq(observed.sends[2].pid, "{node-3@app:processes|0x03}")
            test.is_nil(observed.sends[2].payload.reclaim_from_epoch)
        end)

        test.it("reclaims previous boot epoch on the same node after restart but leaves current epoch alone", function()
            local runtime = overseer.new_runtime("boot-ep-2")
            runtime.runners_scope = {
                get_members = function() return { "{local@app:processes|0x01}" }, nil end,
            }
            overseer.process = {
                pid = function() return "{local@app:processes|0x02}" end,
                send = function(pid, topic, payload)
                    table.insert(observed.sends, { pid = pid, topic = topic, payload = payload })
                    return true, nil
                end,
                registry = {
                    lookup = function() return nil, "not found" end,
                },
            }

            -- Current boot epoch on same node -> left untouched (prevents crash loop)
            local ok1, err1 = overseer.reconcile_activation(runtime, {
                dataflow_id = "wf-current-boot",
                generation = 1,
                desired_active = true,
                owner_epoch = "local|boot-ep-2",
            })
            test.is_true(ok1); test.is_nil(err1)
            test.eq(#observed.sends, 0)

            -- Previous boot epoch on same node -> reclaimed immediately
            local ok2, err2 = overseer.reconcile_activation(runtime, {
                dataflow_id = "wf-prev-boot",
                generation = 1,
                desired_active = true,
                owner_epoch = "local|boot-ep-1",
            })
            test.is_true(ok2); test.is_nil(err2)
            test.eq(#observed.sends, 1)
            test.eq(observed.sends[1].topic, node_runner.TOPIC_EXECUTE)
            test.eq(observed.sends[1].payload.reclaim_from_epoch, "local|boot-ep-1")
        end)

        test.it("reclaims peer activation when peer restarted and registry owner is absent past grace", function()
            local runtime = overseer.new_runtime("boot-ep-2")
            runtime.runners_scope = {
                get_members = function()
                    return { "{node-1@app:processes|0x01}", "{node-2@app:processes|0x02}" }, nil
                end,
            }
            overseer.process = {
                pid = function() return "{node-1@app:processes|0x09}" end,
                send = function(pid, topic, payload)
                    table.insert(observed.sends, { pid = pid, topic = topic, payload = payload })
                    return true, nil
                end,
                registry = {
                    lookup = function() return nil, "not found" end,
                },
            }

            -- Stale peer activation whose updated_at is past grace -> reclaimed
            local ok1, err1 = overseer.reconcile_activation(runtime, {
                dataflow_id = "wf-peer-restarted",
                generation = 2,
                desired_active = true,
                owner_epoch = "node-2|old-boot-ep",
                updated_at = "2020-01-01T00:00:00Z",
            })
            test.is_true(ok1); test.is_nil(err1)
            test.eq(#observed.sends, 1)
            test.eq(observed.sends[1].topic, node_runner.TOPIC_EXECUTE)
            test.eq(observed.sends[1].payload.reclaim_from_epoch, "node-2|old-boot-ep")
        end)
    end)
end

return { run_tests = test.run_cases(run_tests) }
