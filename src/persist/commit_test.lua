local test = require("test")
local uuid = require("uuid")
local json = require("json")
local time = require("time")
local sql = require("sql")

local commit = require("commit")
local ops = require("ops")
local consts = require("dataflow_consts")

local function rebind(query, db_type)
    if db_type ~= "postgres" and db_type ~= sql.type.POSTGRES then return query end
    local index = 0
    return (query:gsub("%?", function()
        index = index + 1
        return "$" .. index
    end))
end

local function define_tests()
    describe("Commit Module", function()
        local test_ctx = {
            db = nil,
            tx = nil,
            resources = nil,
            isolated_dataflows = {},
            mocks = {}
        }

        -- Mock storage for tracking calls
        local mock_calls = {}

        -- Helper function to setup mocks
        local function setup_mocks()
            mock_calls = {
                process_messages = {},
                user_id_calls = 0,
                timestamp_calls = 0,
            }

            -- Mock process message sending
            test_ctx.mocks.original_send_process_message = commit._send_process_message
            commit._send_process_message = function(_target_process, _topic, _payload)
                table.insert(mock_calls.process_messages, {
                    target_process = _target_process,
                    topic = _topic,
                    payload = _payload
                })
            end

            -- Mock user ID retrieval
            test_ctx.mocks.original_get_current_user_id = commit._get_current_user_id
            commit._get_current_user_id = function()
                mock_calls.user_id_calls = mock_calls.user_id_calls + 1
                return "test-user-123"
            end

            -- Mock timestamp retrieval
            test_ctx.mocks.original_get_current_timestamp = commit._get_current_timestamp
            commit._get_current_timestamp = function()
                mock_calls.timestamp_calls = mock_calls.timestamp_calls + 1
                return "2023-01-01T12:00:00.123456789Z"
            end
        end

        -- Helper function to restore mocks
        local function restore_mocks()
            if test_ctx.mocks.original_send_process_message then
                commit._send_process_message = test_ctx.mocks.original_send_process_message
            end
            if test_ctx.mocks.original_get_current_user_id then
                commit._get_current_user_id = test_ctx.mocks.original_get_current_user_id
            end
            if test_ctx.mocks.original_get_current_timestamp then
                commit._get_current_timestamp = test_ctx.mocks.original_get_current_timestamp
            end
            test_ctx.mocks = {}
        end

        before_each(function()
            setup_mocks()

            local db, err_db = sql.get("app:db")
            if err_db then error("Failed to connect to database: " .. err_db) end
            test_ctx.db = db

            local tx, err_tx = db:begin()
            if err_tx then
                db:release()
                test_ctx.db = nil
                error("Failed to begin transaction: " .. err_tx)
            end
            test_ctx.tx = tx
        end)

        after_each(function()
            restore_mocks()

            if test_ctx.tx then
                test_ctx.tx:rollback()
                test_ctx.tx = nil
            end

            if test_ctx.db then
                test_ctx.db:release()
                test_ctx.db = nil
            end

            if #test_ctx.isolated_dataflows > 0 then
                local cleanup_db, cleanup_db_err = sql.get("app:db")
                if cleanup_db_err then
                    error("Failed to connect for isolated dataflow cleanup: " .. cleanup_db_err)
                end
                for _, dataflow_id in ipairs(test_ctx.isolated_dataflows) do
                    local _, cleanup_err = sql.builder.delete("dataflows")
                        :where("dataflow_id = ?", dataflow_id)
                        :run_with(cleanup_db):exec()
                    if cleanup_err then
                        cleanup_db:release()
                        error("Failed to clean isolated dataflow " .. dataflow_id .. ": " .. cleanup_err)
                    end
                end
                cleanup_db:release()
                test_ctx.isolated_dataflows = {}
            end

            test_ctx.resources = nil
        end)

        local function get_test_transaction()
            return assert(test_ctx.tx, "test transaction must be initialized")
        end

        local function setup_test_resources()
            local test_actor_id = "test-user-" .. uuid.v7()
            local tx = get_test_transaction()

            local dataflow_id = uuid.v7()
            local now_ts = time.now():format(time.RFC3339NANO)

            local insert_query = sql.builder.insert("dataflows")
                :set_map({
                    dataflow_id = dataflow_id,
                    actor_id = test_actor_id,
                    type = "test_dataflow",
                    status = "active",
                    metadata = "{}",
                    created_at = now_ts,
                    updated_at = now_ts
                })

            local insert_exec = insert_query:run_with(tx)
            local _, err_insert = insert_exec:exec()

            if err_insert then
                error("Failed to create test dataflow: " .. err_insert)
            end

            test_ctx.resources = {
                actor_id = test_actor_id,
                dataflow_id = dataflow_id
            }

            return test_ctx.resources
        end

        -- Helper function to create isolated dataflow for tests that need their own transactions
        local function create_isolated_dataflow()
            local dataflow_id = uuid.v7()
            local actor_id = "test-actor-" .. uuid.v7()
            local now_ts = time.now():format(time.RFC3339NANO)

            local db, err_db = sql.get("app:db")
            if err_db then
                error("Failed to connect to database: " .. err_db)
            end

            local tx, err_tx = db:begin()
            if err_tx then
                db:release()
                error("Failed to begin transaction: " .. err_tx)
            end

            local insert_query = sql.builder.insert("dataflows")
                :set_map({
                    dataflow_id = dataflow_id,
                    actor_id = actor_id,
                    type = "test_dataflow",
                    status = "active",
                    metadata = "{}",
                    created_at = now_ts,
                    updated_at = now_ts
                })

            local insert_exec = insert_query:run_with(tx)
            local _, err_create = insert_exec:exec()

            if err_create then
                tx:rollback()
                db:release()
                error("Failed to create test dataflow: " .. err_create)
            end

            local _, err_commit = tx:commit()
            if err_commit then
                tx:rollback()
                db:release()
                error("Failed to commit dataflow creation: " .. err_commit)
            end

            db:release()
            table.insert(test_ctx.isolated_dataflows, dataflow_id)
            return dataflow_id
        end

        local function count_rows(tx, table_name, filters)
            local query = sql.builder.select("COUNT(*) AS row_count")
                :from(table_name)

            for _, filter in ipairs(filters or {}) do
                query = query:where(filter[1], filter[2])
            end

            local executor = query:run_with(tx)
            local rows, err = executor:query()
            if err then
                error("Failed to count rows in " .. table_name .. ": " .. err)
            end

            return rows[1].row_count
        end

        local function count_process_messages(target_process, topic)
            local count = 0
            for _, message in ipairs(mock_calls.process_messages) do
                if message.target_process == target_process and message.topic == topic then
                    count = count + 1
                end
            end
            return count
        end

        local function get_commit_row(tx, commit_id)
            local query = sql.builder.select("op_id", "payload", "metadata")
                :from("dataflow_commits")
                :where("commit_id = ?", commit_id)
                :limit(1)

            local executor = query:run_with(tx)
            local rows, err = executor:query()
            if err then
                error("Failed to load commit row: " .. err)
            end

            return rows[1]
        end

        local function get_commit_op_id(tx, commit_id)
            local row = get_commit_row(tx, commit_id)
            return row and row.op_id or nil
        end

        describe("publish_updates", function()
            it("should publish to the current actor id", function()
                commit._get_current_user_id = function()
                    return "ambient-user-456"
                end

                local dataflow_id = "test-dataflow-id"
                local result = {
                    changes_made = true,
                    results = {
                        {
                            changes_made = true,
                            input = {
                                type = ops.COMMAND_TYPES.UPDATE_WORKFLOW,
                                payload = {
                                    status = "completed"
                                }
                            }
                        }
                    }
                }

                commit.publish_updates(dataflow_id, "test-op-id", result)

                test.eq(#mock_calls.process_messages, 1)
                local msg = (mock_calls.process_messages :: any)[1]
                test.eq(msg.target_process, "user.ambient-user-456")
                test.eq(msg.topic, "dataflow:" .. dataflow_id)
            end)

            it("should not publish without an ambient actor", function()
                commit._get_current_user_id = function()
                    return ""
                end

                local result = {
                    changes_made = true,
                    results = {
                        {
                            changes_made = true,
                            input = {
                                type = ops.COMMAND_TYPES.UPDATE_WORKFLOW,
                                payload = {
                                    status = "completed"
                                }
                            }
                        }
                    }
                }

                commit.publish_updates("test-dataflow-id", "test-op-id", result)

                test.eq(#mock_calls.process_messages, 0)
            end)

            it("should do nothing when result has no changes", function()
                local result = {
                    changes_made = false,
                    results = {}
                }

                commit.publish_updates("test-dataflow-id", "test-op-id", result)

                test.eq(#mock_calls.process_messages, 0)
                test.eq(mock_calls.user_id_calls, 0)
                test.eq(mock_calls.timestamp_calls, 0)
            end)

            it("should do nothing when result is nil", function()
                commit.publish_updates("test-dataflow-id", "test-op-id", nil)

                test.eq(#mock_calls.process_messages, 0)
            end)

            it("should send workflow updates for CREATE_WORKFLOW command", function()
                local dataflow_id = "test-dataflow-id"
                local op_id = "test-op-id"
                local result = {
                    changes_made = true,
                    results = {
                        {
                            changes_made = true,
                            input = {
                                type = ops.COMMAND_TYPES.CREATE_WORKFLOW,
                                payload = {
                                    type = "test_workflow",
                                    status = "active",
                                    metadata = { test = "data" }
                                }
                            }
                        }
                    }
                }

                commit.publish_updates(dataflow_id, op_id, result)

                test.eq(mock_calls.user_id_calls, 1)
                test.eq(mock_calls.timestamp_calls, 1)
                test.eq(#mock_calls.process_messages, 1)

                local msg = (mock_calls.process_messages :: any)[1]
                test.eq(msg.target_process, "user.test-user-123")
                test.eq(msg.topic, "dataflow:" .. dataflow_id)
                test.eq(msg.payload.dataflow_id, dataflow_id)
                test.not_nil(msg.payload.updated_at)
            end)

            it("should send only node update for CREATE_NODE command", function()
                local dataflow_id = "test-dataflow-id"
                local _op_id = "test-op-id"
                local node_id = "test-node-id"
                local result = {
                    changes_made = true,
                    results = {
                        {
                            changes_made = true,
                            node_id = node_id,
                            input = {
                                type = ops.COMMAND_TYPES.CREATE_NODE,
                                payload = {
                                    node_type = "test_node",
                                    status = "pending",
                                    metadata = { node = "data" }
                                }
                            }
                        }
                    }
                }

                commit.publish_updates(dataflow_id, _op_id, result)

                test.eq(#mock_calls.process_messages, 1)

                local msg = (mock_calls.process_messages :: any)[1]
                test.eq(msg.target_process, "user.test-user-123")
                test.eq(msg.topic, "dataflow:" .. dataflow_id)
                test.eq(msg.payload.node_id, node_id)
                test.eq(msg.payload.op_type, ops.COMMAND_TYPES.CREATE_NODE)
                test.eq(msg.payload.deleted, false)
            end)

            it("should mark deleted=true for DELETE_NODE command", function()
                local dataflow_id = "test-dataflow-id"
                local _op_id = "test-op-id"
                local result = {
                    changes_made = true,
                    results = {
                        {
                            changes_made = true,
                            node_id = "test-node-id",
                            input = {
                                type = ops.COMMAND_TYPES.DELETE_NODE,
                                payload = {}
                            }
                        }
                    }
                }

                commit.publish_updates(dataflow_id, _op_id, result)

                test.eq(#mock_calls.process_messages, 1)
                test.eq((mock_calls.process_messages :: any)[1].payload.deleted, true)
            end)

            it("should send workflow event when no node events present", function()
                local dataflow_id = "test-dataflow-id"
                local op_id = "test-op-id"
                local result = {
                    changes_made = true,
                    results = {
                        {
                            changes_made = true,
                            input = {
                                type = ops.COMMAND_TYPES.UPDATE_WORKFLOW,
                                payload = {
                                    status = "completed",
                                    metadata = { final = "state" }
                                }
                            }
                        }
                    }
                }

                commit.publish_updates(dataflow_id, op_id, result)

                test.eq(mock_calls.user_id_calls, 1)
                test.eq(mock_calls.timestamp_calls, 1)
                test.eq(#mock_calls.process_messages, 1)

                local msg = (mock_calls.process_messages :: any)[1]
                test.eq(msg.target_process, "user.test-user-123")
                test.eq(msg.topic, "dataflow:" .. dataflow_id)
                test.eq(msg.payload.dataflow_id, dataflow_id)
                test.not_nil(msg.payload.updated_at)
            end)

            it("publishes passivation and completion as workflow transitions", function()
                local dataflow_id = "test-dataflow-id"
                for _, command_type in ipairs({
                    ops.COMMAND_TYPES.PASSIVATE_WORKFLOW,
                    ops.COMMAND_TYPES.COMPLETE_WORKFLOW,
                }) do
                    mock_calls.process_messages = {}
                    commit.publish_updates(dataflow_id, "test-op-id", {
                        changes_made = true,
                        results = { {
                            changes_made = true,
                            input = { type = command_type, payload = {} },
                        } },
                    })
                    test.eq(#mock_calls.process_messages, 1)
                    local message = (mock_calls.process_messages :: any)[1]
                    test.eq(message.target_process, "user.test-user-123")
                    test.eq(message.topic, "dataflow:" .. dataflow_id)
                    test.eq(message.payload.dataflow_id, dataflow_id)
                end
            end)

            it("should handle mixed operation types", function()
                local dataflow_id = "test-dataflow-id"
                local _op_id = "test-op-id"
                local result = {
                    changes_made = true,
                    results = {
                        {
                            changes_made = true,
                            input = {
                                type = ops.COMMAND_TYPES.CREATE_WORKFLOW,
                                payload = { type = "test_workflow" }
                            }
                        },
                        {
                            changes_made = true,
                            node_id = "test-node-id",
                            input = {
                                type = ops.COMMAND_TYPES.CREATE_NODE,
                                payload = { node_type = "test_node" }
                            }
                        }
                    }
                }

                commit.publish_updates(dataflow_id, _op_id, result)

                -- When there are node events, workflow events are suppressed
                test.eq(#mock_calls.process_messages, 1)

                local msg = (mock_calls.process_messages :: any)[1]
                test.eq(msg.topic, "dataflow:" .. dataflow_id)
                test.eq(msg.payload.node_id, "test-node-id")
                test.eq(msg.payload.op_type, ops.COMMAND_TYPES.CREATE_NODE)
            end)
        end)

        describe("tx_execute", function()
            it("should execute commands within provided transaction", function()
                local resources = setup_test_resources()
                local tx = get_test_transaction()

                local commands = {
                    {
                        type = ops.COMMAND_TYPES.CREATE_NODE,
                        payload = {
                            node_id = uuid.v7(),
                            node_type = "test_node"
                        }
                    }
                }

                local result, err = commit.tx_execute(tx, resources.dataflow_id, nil, commands, { publish = false })

                test.is_nil(err)
                test.not_nil(result)
                test.is_true(result.changes_made)
                test.eq(#result.results, 1)
                test.not_nil(result.results[1].node_id)

                test.eq(#mock_calls.process_messages, 0)
            end)

            it("should make fenced completion a mutation precondition for terminal details", function()
                local resources = setup_test_resources()
                local tx = get_test_transaction()
                local now_ts = time.now():format(time.RFC3339NANO)
                local node_id = uuid.v7()
                local db_type = select(1, tx:db_type())
                local _, activation_err = tx:execute(rebind([[
                    INSERT INTO dataflow_activations(
                        dataflow_id, generation, desired_active, requested_at, updated_at
                    ) VALUES (?, ?, ?, ?, ?)
                ]], db_type), { resources.dataflow_id, 2, true, now_ts, now_ts })
                test.is_nil(activation_err)
                local _, node_err = tx:execute(rebind([[
                    INSERT INTO dataflow_nodes(
                        node_id, dataflow_id, type, status, metadata, created_at, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?)
                ]], db_type), {
                    node_id, resources.dataflow_id, "test_node", consts.STATUS.PENDING,
                    "{}", now_ts, now_ts,
                })
                test.is_nil(node_err)

                local function terminal_batch(generation)
                    return {
                        {
                            type = ops.COMMAND_TYPES.COMPLETE_WORKFLOW,
                            payload = {
                                activation_generation = generation,
                                status = consts.STATUS.COMPLETED_FAILURE,
                                metadata = { error = "spawn failed" },
                            },
                        },
                        {
                            type = ops.COMMAND_TYPES.UPDATE_NODE,
                            payload = {
                                node_id = node_id,
                                status = consts.STATUS.COMPLETED_FAILURE,
                                metadata = { error = "spawn failed" },
                            },
                        },
                    }
                end

                local stale, stale_err = commit.tx_execute(
                    tx, resources.dataflow_id, nil, terminal_batch(1), { publish = false })
                test.is_nil(stale_err)
                test.is_false((stale.results[1] :: any).completed)
                test.eq(#stale.results, 1)
                local stale_nodes, stale_node_err = tx:query(
                    rebind("SELECT status FROM dataflow_nodes WHERE node_id = ?", db_type), { node_id })
                local stale_flows, stale_flow_err = tx:query(
                    rebind("SELECT status FROM dataflows WHERE dataflow_id = ?", db_type),
                    { resources.dataflow_id })
                test.is_nil(stale_node_err)
                test.is_nil(stale_flow_err)
                test.eq(stale_nodes[1].status, consts.STATUS.PENDING)
                test.eq(stale_flows[1].status, "active")

                local current, current_err = commit.tx_execute(
                    tx, resources.dataflow_id, nil, terminal_batch(2), { publish = false })
                test.is_nil(current_err)
                test.is_true((current.results[1] :: any).completed)
                test.eq(#current.results, 2)
                local current_nodes, current_node_err = tx:query(
                    rebind("SELECT status FROM dataflow_nodes WHERE node_id = ?", db_type), { node_id })
                local current_flows, current_flow_err = tx:query(
                    rebind("SELECT status FROM dataflows WHERE dataflow_id = ?", db_type),
                    { resources.dataflow_id })
                test.is_nil(current_node_err)
                test.is_nil(current_flow_err)
                test.eq(current_nodes[1].status, consts.STATUS.COMPLETED_FAILURE)
                test.eq(current_flows[1].status, consts.STATUS.COMPLETED_FAILURE)
            end)

            it("should reject a completion fence that is not the first batch command", function()
                local resources = setup_test_resources()
                local result, err = commit.tx_execute(get_test_transaction(), resources.dataflow_id, nil, {
                    {
                        type = ops.COMMAND_TYPES.UPDATE_WORKFLOW,
                        payload = { metadata = { should_not_apply = true } },
                    },
                    {
                        type = ops.COMMAND_TYPES.COMPLETE_WORKFLOW,
                        payload = {
                            activation_generation = 1,
                            status = consts.STATUS.COMPLETED_FAILURE,
                        },
                    },
                }, { publish = false })

                test.is_nil(result)
                test.contains(err, "COMPLETE_WORKFLOW must be the first")
            end)

            it("should fail with missing transaction", function()
                local commands = {
                    {
                        type = ops.COMMAND_TYPES.CREATE_NODE,
                        payload = {
                            node_id = uuid.v7(),
                            node_type = "test_node"
                        }
                    }
                }

                local result, err = commit.tx_execute(nil, uuid.v7(), nil, commands)

                test.is_nil(result)
                test.contains(err, "Transaction is required")
            end)

            it("should expand APPLY_COMMIT commands", function()
                local resources = setup_test_resources()
                local tx = get_test_transaction()

                local commit_id = uuid.v7()
                local commit_payload = {
                    op_id = uuid.v7(),
                    commands = {
                        {
                            type = ops.COMMAND_TYPES.CREATE_NODE,
                            payload = {
                                node_id = uuid.v7(),
                                node_type = "commit_test_node"
                            }
                        }
                    }
                }

                local payload_json = json.encode(commit_payload)
                local now_ts = time.now():format(time.RFC3339NANO)

                local insert_query = sql.builder.insert("dataflow_commits")
                    :set_map({
                        commit_id = commit_id,
                        dataflow_id = resources.dataflow_id,
                        op_id = sql.as.null(),
                        payload = payload_json,
                        metadata = "{}",
                        created_at = now_ts
                    })

                local insert_exec = insert_query:run_with(tx)
                local _, insert_err = insert_exec:exec()
                test.is_nil(insert_err)

                local commands = {
                    {
                        type = "APPLY_COMMIT",
                        payload = {
                            commit_id = commit_id
                        }
                    }
                }

                local result, err = commit.tx_execute(tx, resources.dataflow_id, nil, commands, { publish = false })

                test.is_nil(err)
                test.not_nil(result)
                test.is_true(result.changes_made)
                test.not_nil(result.commit_ids)
                test.eq(#result.commit_ids, 1)
                test.eq(result.commit_ids[1], commit_id)

                test.eq(#result.results, 2)
            end)

            it("should skip replaying an already applied commit", function()
                local resources = setup_test_resources()
                local tx = get_test_transaction()
                local commit_id = uuid.v7()
                local op_id = uuid.v7()
                local node_type = "replay_guard_node"
                local data_type = "replay_guard_data"
                local data_key = "replay-guard-key"
                local commit_payload = {
                    op_id = op_id,
                    commands = {
                        {
                            type = ops.COMMAND_TYPES.CREATE_NODE,
                            payload = {
                                node_type = node_type
                            }
                        },
                        {
                            type = ops.COMMAND_TYPES.CREATE_DATA,
                            payload = {
                                data_type = data_type,
                                key = data_key,
                                content = "durable replay test"
                            }
                        }
                    }
                }

                local payload_json = json.encode(commit_payload)
                local now_ts = time.now():format(time.RFC3339NANO)

                local insert_query = sql.builder.insert("dataflow_commits")
                    :set_map({
                        commit_id = commit_id,
                        dataflow_id = resources.dataflow_id,
                        op_id = sql.as.null(),
                        payload = payload_json,
                        metadata = "{}",
                        created_at = now_ts
                    })

                local insert_exec = insert_query:run_with(tx)
                local _, insert_err = insert_exec:exec()
                test.is_nil(insert_err)

                local apply_commands = {
                    {
                        type = consts.COMMAND.APPLY_COMMIT,
                        payload = {
                            commit_id = commit_id
                        }
                    }
                }

                local result1, err1 = commit.tx_execute(tx, resources.dataflow_id, op_id, apply_commands, { publish = false })

                test.is_nil(err1)
                test.not_nil(result1)
                test.is_true(result1.changes_made)
                test.eq(count_rows(tx, "dataflow_nodes", {
                    { "dataflow_id = ?", resources.dataflow_id },
                    { "type = ?", node_type }
                }), 1)
                test.eq(count_rows(tx, "dataflow_data", {
                    { "dataflow_id = ?", resources.dataflow_id },
                    { "type = ?", data_type },
                    { "key = ?", data_key }
                }), 1)
                test.eq(get_commit_op_id(tx, commit_id), op_id)

                local result2, err2 = commit.tx_execute(tx, resources.dataflow_id, op_id, apply_commands, { publish = false })

                test.is_nil(err2)
                test.not_nil(result2)
                test.is_false(result2.changes_made)
                test.eq(#result2.results, 0)
                test.not_nil(result2.skipped_commit_ids)
                test.eq(#(result2.skipped_commit_ids :: any), 1)
                test.eq((result2.skipped_commit_ids :: any)[1], commit_id)

                test.eq(count_rows(tx, "dataflow_nodes", {
                    { "dataflow_id = ?", resources.dataflow_id },
                    { "type = ?", node_type }
                }), 1)
                test.eq(count_rows(tx, "dataflow_data", {
                    { "dataflow_id = ?", resources.dataflow_id },
                    { "type = ?", data_type },
                    { "key = ?", data_key }
                }), 1)
                test.eq(get_commit_op_id(tx, commit_id), op_id)
            end)

            it("rolls back a commit claim when expanded commands fail", function()
                if test_ctx.tx then test_ctx.tx:rollback(); test_ctx.tx = nil end
                if test_ctx.db then test_ctx.db:release(); test_ctx.db = nil end

                local dataflow_id = create_isolated_dataflow()
                local commit_id = uuid.v7()
                local payload_json = json.encode({
                    commands = {
                        { type = "NOT_A_DATAFLOW_COMMAND", payload = {} },
                    },
                })
                local db = test.not_nil(select(1, sql.get("app:db"))) :: any
                local _, insert_err = db:execute(rebind([[
                    INSERT INTO dataflow_commits(
                        commit_id, dataflow_id, op_id, payload, metadata, created_at
                    ) VALUES (?, ?, NULL, ?, ?, ?)
                ]], select(1, db:type())), {
                    commit_id, dataflow_id, payload_json, "{}",
                    time.now():format(time.RFC3339NANO),
                })
                db:release()
                test.is_nil(insert_err)

                local result, execute_err = commit.execute(dataflow_id, uuid.v7(), {
                    {
                        type = consts.COMMAND.APPLY_COMMIT,
                        payload = { commit_id = commit_id },
                    },
                }, { publish = false })
                test.is_nil(result)
                test.contains(execute_err, "Unknown command type")

                local verify_db = test.not_nil(select(1, sql.get("app:db"))) :: any
                local rows, query_err = verify_db:query(rebind(
                    "SELECT op_id, payload FROM dataflow_commits WHERE commit_id = ?",
                    select(1, verify_db:type())), { commit_id })
                verify_db:release()
                test.is_nil(query_err)
                test.eq(#rows, 1)
                test.is_nil(rows[1].op_id)
                local decoded_payload, decode_err = json.decode(rows[1].payload)
                test.is_nil(decode_err)
                test.eq(decoded_payload.commands[1].type, "NOT_A_DATAFLOW_COMMAND")
            end)

            it("strips applied commit payload and metadata while preserving replay fencing, last_commit_id, and pending rows", function()
                local resources = setup_test_resources()
                local tx = get_test_transaction()
                local db_type = select(1, tx:db_type())
                local op_id = uuid.v7()
                local commit_id_1 = uuid.v7()
                local commit_id_2 = uuid.v7()
                local pending_commit_id = uuid.v7()
                local big_content = string.rep("payload-bloat-", 256)
                local now_ts = time.now():format(time.RFC3339NANO)

                local function seed_commit(cid, key, content, meta)
                    local payload_json = json.encode({
                        op_id = op_id,
                        commands = {
                            {
                                type = ops.COMMAND_TYPES.CREATE_DATA,
                                payload = {
                                    data_type = "strip_test_data",
                                    key = key,
                                    content = content,
                                },
                            },
                        },
                    })
                    local _, insert_err = sql.builder.insert("dataflow_commits")
                        :set_map({
                            commit_id = cid,
                            dataflow_id = resources.dataflow_id,
                            op_id = sql.as.null(),
                            payload = payload_json,
                            metadata = json.encode(meta),
                            created_at = now_ts,
                        })
                        :run_with(tx)
                        :exec()
                    test.is_nil(insert_err)
                end

                seed_commit(commit_id_1, "k1", big_content, { source = "worker-1" })
                seed_commit(commit_id_2, "k2", big_content, { source = "worker-2" })
                seed_commit(pending_commit_id, "k3", "still-pending", { source = "pending" })

                local apply_commands = {
                    { type = consts.COMMAND.APPLY_COMMIT, payload = { commit_id = commit_id_1 } },
                    { type = consts.COMMAND.APPLY_COMMIT, payload = { commit_id = commit_id_2 } },
                }

                local result, err = commit.tx_execute(tx, resources.dataflow_id, op_id, apply_commands, { publish = false })
                test.is_nil(err)
                test.not_nil(result)
                test.is_true(result.changes_made)
                test.eq(#result.commit_ids, 2)

                -- Applied commits retain op_id for replay fencing but have empty payload and metadata.
                for _, cid in ipairs({ commit_id_1, commit_id_2 }) do
                    local row = get_commit_row(tx, cid)
                    test.not_nil(row)
                    test.eq(row.op_id, op_id)
                    local decoded_payload = json.decode(row.payload)
                    local decoded_meta = json.decode(row.metadata)
                    test.is_nil(next(decoded_payload))
                    test.is_nil(next(decoded_meta))
                end

                -- dataflows.last_commit_id is preserved and points to the latest applied commit.
                local flows, flow_err = tx:query(rebind(
                    "SELECT last_commit_id FROM dataflows WHERE dataflow_id = ?",
                    db_type), { resources.dataflow_id })
                test.is_nil(flow_err)
                test.eq(flows[1].last_commit_id, commit_id_2)

                -- Materialized data in dataflow_data kept the full content.
                test.eq(count_rows(tx, "dataflow_data", {
                    { "dataflow_id = ?", resources.dataflow_id },
                    { "type = ?", "strip_test_data" },
                }), 2)

                -- Replaying the stripped commits is still idempotently fenced.
                local replay, replay_err = commit.tx_execute(tx, resources.dataflow_id, uuid.v7(), apply_commands, { publish = false })
                test.is_nil(replay_err)
                test.is_false(replay.changes_made)
                test.eq(#(replay.skipped_commit_ids :: any), 2)
                test.eq(count_rows(tx, "dataflow_data", {
                    { "dataflow_id = ?", resources.dataflow_id },
                    { "type = ?", "strip_test_data" },
                }), 2)

                -- Pending commit (op_id IS NULL) retains its full payload and metadata.
                local pending_row = get_commit_row(tx, pending_commit_id)
                test.not_nil(pending_row)
                test.is_nil(pending_row.op_id)
                local pending_payload = json.decode(pending_row.payload)
                local pending_meta = json.decode(pending_row.metadata)
                test.eq(pending_payload.commands[1].payload.content, "still-pending")
                test.eq(pending_meta.source, "pending")
            end)

            it("releases a stale generation-fenced commit claim", function()
                local resources = setup_test_resources()
                local tx = get_test_transaction()
                local db_type = select(1, tx:db_type())
                local now_ts = time.now():format(time.RFC3339NANO)
                local commit_id = uuid.v7()
                local _, activation_err = tx:execute(rebind([[
                    INSERT INTO dataflow_activations(
                        dataflow_id, generation, desired_active, requested_at, updated_at
                    ) VALUES (?, ?, ?, ?, ?)
                ]], db_type), { resources.dataflow_id, 2, true, now_ts, now_ts })
                test.is_nil(activation_err)
                local payload_json = json.encode({
                    commands = {
                        {
                            type = ops.COMMAND_TYPES.COMPLETE_WORKFLOW,
                            payload = {
                                activation_generation = 1,
                                status = consts.STATUS.COMPLETED_FAILURE,
                            },
                        },
                    },
                })
                local _, insert_err = tx:execute(rebind([[
                    INSERT INTO dataflow_commits(
                        commit_id, dataflow_id, op_id, payload, metadata, created_at
                    ) VALUES (?, ?, NULL, ?, ?, ?)
                ]], db_type), {
                    commit_id, resources.dataflow_id, payload_json, '{"reason":"blocked"}', now_ts,
                })
                test.is_nil(insert_err)

                local result, execute_err = commit.tx_execute(
                    tx, resources.dataflow_id, uuid.v7(), {
                        {
                            type = consts.COMMAND.APPLY_COMMIT,
                            payload = { commit_id = commit_id },
                        },
                    }, { publish = false })
                test.is_nil(execute_err)
                test.is_false((result.results[1] :: any).completed)
                local blocked_row = get_commit_row(tx, commit_id)
                test.is_nil(blocked_row.op_id)
                local blocked_payload = json.decode(blocked_row.payload)
                local blocked_meta = json.decode(blocked_row.metadata)
                test.eq(blocked_payload.commands[1].type, ops.COMMAND_TYPES.COMPLETE_WORKFLOW)
                test.eq(blocked_meta.reason, "blocked")
                local flows, flow_err = tx:query(rebind(
                    "SELECT last_commit_id FROM dataflows WHERE dataflow_id = ?",
                    db_type), { resources.dataflow_id })
                test.is_nil(flow_err)
                test.is_nil(flows[1].last_commit_id)
            end)
        end)

        describe("get_pending_commits - No Transaction Conflicts", function()
            it("should return empty array when no commits exist", function()
                if test_ctx.tx then
                    test_ctx.tx:rollback()
                    test_ctx.tx = nil
                end
                if test_ctx.db then
                    test_ctx.db:release()
                    test_ctx.db = nil
                end

                local dataflow_id = create_isolated_dataflow()

                local commits, err = commit.get_pending_commits(dataflow_id)

                test.is_nil(err)
                test.not_nil(commits)
                test.eq(#commits, 0)
            end)

            it("should return all commits when no last_commit_id using submit", function()
                if test_ctx.tx then
                    test_ctx.tx:rollback()
                    test_ctx.tx = nil
                end
                if test_ctx.db then
                    test_ctx.db:release()
                    test_ctx.db = nil
                end

                local dataflow_id = create_isolated_dataflow()

                local commands = {
                    {
                        type = ops.COMMAND_TYPES.CREATE_NODE,
                        payload = {
                            node_id = uuid.v7(),
                            node_type = "pending_test_node"
                        }
                    }
                }

                local submit_result, submit_err = commit.submit(dataflow_id, nil, commands)
                test.is_nil(submit_err)
                test.not_nil(submit_result.commit_id)

                local commits, err = commit.get_pending_commits(dataflow_id)

                test.is_nil(err)
                test.not_nil(commits)
                test.eq(#commits, 1)
                test.eq((commits :: any)[1], submit_result.commit_id)
            end)

            it("should fail with missing dataflow_id", function()
                local commits, err = commit.get_pending_commits(nil)

                test.is_nil(commits)
                test.contains(err, "Dataflow ID is required")
            end)
        end)

        describe("Integration Tests - No Transaction Conflicts", function()
            it("should handle full workflow from submit to execute", function()
                if test_ctx.tx then
                    test_ctx.tx:rollback()
                    test_ctx.tx = nil
                end
                if test_ctx.db then
                    test_ctx.db:release()
                    test_ctx.db = nil
                end

                local dataflow_id = create_isolated_dataflow()

                -- Step 1: Submit a commit
                local commands = {
                    {
                        type = ops.COMMAND_TYPES.CREATE_NODE,
                        payload = {
                            node_id = uuid.v7(),
                            node_type = "integration_test_node"
                        }
                    }
                }

                local submit_result, submit_err = commit.submit(dataflow_id, nil, commands)
                test.is_nil(submit_err)
                test.not_nil(submit_result.commit_id)

                -- Step 2: Get pending commits
                local pending_commits, pending_err = commit.get_pending_commits(dataflow_id)
                test.is_nil(pending_err)
                test.eq(#pending_commits, 1)
                test.eq((pending_commits :: any)[1], submit_result.commit_id)

                -- Step 3: Execute the commit
                local apply_commands = {
                    {
                        type = "APPLY_COMMIT",
                        payload = {
                            commit_id = submit_result.commit_id
                        }
                    }
                }

                local execute_result, execute_err = commit.execute(dataflow_id, nil, apply_commands, { publish = false })
                test.is_nil(execute_err)
                test.is_true(execute_result.changes_made)
                test.eq((execute_result :: any).commit_ids[1], submit_result.commit_id)

                -- Step 4: Verify no more pending commits
                local final_pending, final_err = commit.get_pending_commits(dataflow_id)
                test.is_nil(final_err)
                test.eq(#final_pending, 0)
            end)
        end)

        describe("wake index notification", function()
            it("requests activation durably and notifies only after commit", function()
                if test_ctx.tx then test_ctx.tx:rollback(); test_ctx.tx = nil end
                if test_ctx.db then test_ctx.db:release(); test_ctx.db = nil end
                local dataflow_id = create_isolated_dataflow()

                local activation_raw, activation_err = commit.request_activation(
                    dataflow_id, { init_func_id = "app:init" })
                test.is_nil(activation_err)
                local activation = test.not_nil(activation_raw) :: any
                test.eq(activation.generation, 1)
                test.is_true(activation.desired_active)
                test.eq(count_process_messages(
                    "dataflow.node_runner", "dataflow.activation.changed"), 1)
                local message = test.not_nil(mock_calls.process_messages[1]) :: any
                test.eq(message.payload.dataflow_id, dataflow_id)
                test.eq(message.payload.generation, 1)

                local second_raw, second_err = commit.request_activation(
                    dataflow_id, { init_func_id = "app:second" }, { notify = false })
                test.is_nil(second_err)
                local second = test.not_nil(second_raw) :: any
                test.eq(second.generation, 2)
                test.eq(count_process_messages(
                    "dataflow.node_runner", "dataflow.activation.changed"), 1)
                local notified, notify_err = commit.notify_activation(dataflow_id, second.generation)
                test.is_nil(notify_err)
                test.is_true(notified)
                test.eq(count_process_messages(
                    "dataflow.node_runner", "dataflow.activation.changed"), 2)
            end)

            it("does not notify activation when a terminal request is rejected", function()
                if test_ctx.tx then test_ctx.tx:rollback(); test_ctx.tx = nil end
                if test_ctx.db then test_ctx.db:release(); test_ctx.db = nil end
                local dataflow_id = create_isolated_dataflow()
                local db = test.not_nil(select(1, sql.get("app:db"))) :: any
                local _, update_err = db:execute(
                    "UPDATE dataflows SET status = $1 WHERE dataflow_id = $2",
                    { consts.STATUS.COMPLETED_SUCCESS, dataflow_id })
                db:release()
                test.is_nil(update_err)

                local activation_raw, activation_err = commit.request_activation(dataflow_id, {})
                test.is_nil(activation_err)
                local activation = test.not_nil(activation_raw) :: any
                test.is_true(activation.terminal)
                test.is_false(activation.changed)
                test.eq(count_process_messages(
                    "dataflow.node_runner", "dataflow.activation.changed"), 0)
            end)

            it("returns a committed activation when its notification hint fails", function()
                if test_ctx.tx then test_ctx.tx:rollback(); test_ctx.tx = nil end
                if test_ctx.db then test_ctx.db:release(); test_ctx.db = nil end
                local dataflow_id = create_isolated_dataflow()
                commit._send_process_message = function()
                    error("overseer unavailable")
                end

                local activation_raw, activation_err = commit.request_activation(dataflow_id, {})
                test.is_nil(activation_err)
                local activation = test.not_nil(activation_raw) :: any
                test.eq(activation.generation, 1)
                test.contains(activation.notify_error, "overseer unavailable")

                local db = test.not_nil(select(1, sql.get("app:db"))) :: any
                local rows, query_err = db:query([[
                    SELECT generation, desired_active FROM dataflow_activations WHERE dataflow_id = $1
                ]], { dataflow_id })
                db:release()
                test.is_nil(query_err)
                test.eq(tonumber(rows[1].generation), 1)
                test.is_true(rows[1].desired_active == true or tonumber(rows[1].desired_active) == 1)
            end)

            it("disables legacy terminal activation and reconciles after commit", function()
                if test_ctx.tx then test_ctx.tx:rollback(); test_ctx.tx = nil end
                if test_ctx.db then test_ctx.db:release(); test_ctx.db = nil end
                local dataflow_id = create_isolated_dataflow()
                local activation, activation_err = commit.request_activation(
                    dataflow_id, {}, { notify = false })
                test.is_nil(activation_err)
                test.not_nil(activation)
                local db = test.not_nil(select(1, sql.get("app:db"))) :: any
                local _, wake_err = db:execute([[
                    INSERT INTO dataflow_wakes(dataflow_id, wake_key, wake_at, activation_generation)
                    VALUES ($1, $2, $3, $4)
                ]], { dataflow_id, "signal:legacy-terminal", "2023-01-01T12:00:00Z", 1 })
                test.is_nil(wake_err)
                local _, terminal_err = db:execute(
                    "UPDATE dataflows SET status = $1 WHERE dataflow_id = $2",
                    { consts.STATUS.COMPLETED_FAILURE, dataflow_id })
                db:release()
                test.is_nil(terminal_err)

                local result, disable_err = commit.disable_terminal_activation(dataflow_id)
                test.is_nil(disable_err)
                test.is_true(result.terminal)
                test.eq(count_process_messages(
                    "dataflow.overseer", "dataflow.activation.changed"), 1)
                test.eq(count_process_messages(
                    "dataflow.overseer", "dataflow.activation.changed"), 1)

                db = test.not_nil(select(1, sql.get("app:db"))) :: any
                local rows, query_err = db:query([[
                    SELECT desired_active FROM dataflow_activations WHERE dataflow_id = $1
                ]], { dataflow_id })
                local wakes, wakes_err = db:query(
                    "SELECT wake_key FROM dataflow_wakes WHERE dataflow_id = $1", { dataflow_id })
                db:release()
                test.is_nil(query_err)
                test.is_nil(wakes_err)
                test.is_true(rows[1].desired_active == false or tonumber(rows[1].desired_active) == 0)
                test.eq(#wakes, 0)
            end)

            it("projects a signal wake and activation in the commit transaction", function()
                if test_ctx.tx then test_ctx.tx:rollback(); test_ctx.tx = nil end
                if test_ctx.db then test_ctx.db:release(); test_ctx.db = nil end
                local dataflow_id = create_isolated_dataflow()
                local signal_id = uuid.v7()
                local command = {
                    type = ops.COMMAND_TYPES.CREATE_DATA,
                    payload = {
                        data_id = signal_id,
                        data_type = consts.DATA_TYPE.NODE_SIGNAL,
                        content = { signal_id = "resume" },
                    },
                }

                local result, err = commit.submit(dataflow_id, nil, { command })
                test.is_nil(err)
                test.eq(result.activation_generation, 1)
                test.eq(count_process_messages(
                    "dataflow.node_runner", "dataflow.activation.changed"), 1)
                test.eq(count_process_messages(
                    "dataflow.node_runner", "dataflow.activation.changed"), 1)

                local db = test.not_nil(select(1, sql.get("app:db"))) :: any
                local rows, query_err = db:query([[
                    SELECT w.activation_generation, a.generation, a.desired_active
                    FROM dataflow_wakes w
                    JOIN dataflow_activations a ON a.dataflow_id = w.dataflow_id
                    WHERE w.dataflow_id = $1 AND w.wake_key = $2
                ]], { dataflow_id, "signal:" .. signal_id })
                db:release()
                test.is_nil(query_err)
                test.eq(#rows, 1)
                test.eq(tonumber(rows[1].activation_generation), 1)
                test.eq(tonumber(rows[1].generation), 1)
                test.is_true(rows[1].desired_active == true or tonumber(rows[1].desired_active) == 1)

                local duplicate, duplicate_err = commit.submit(dataflow_id, nil, { command })
                test.is_nil(duplicate_err)
                test.eq(duplicate.activation_generation, 1)
                test.eq(count_process_messages(
                    "dataflow.node_runner", "dataflow.activation.changed"), 1)
                test.eq(count_process_messages(
                    "dataflow.node_runner", "dataflow.activation.changed"), 1)
            end)

            it("rejects a terminal-losing signal without leaving an outbox row", function()
                if test_ctx.tx then test_ctx.tx:rollback(); test_ctx.tx = nil end
                if test_ctx.db then test_ctx.db:release(); test_ctx.db = nil end
                local dataflow_id = create_isolated_dataflow()
                local db = test.not_nil(select(1, sql.get("app:db"))) :: any
                local _, terminal_err = db:execute(
                    "UPDATE dataflows SET status = $1 WHERE dataflow_id = $2",
                    { consts.STATUS.COMPLETED_SUCCESS, dataflow_id })
                test.is_nil(terminal_err)
                local before_rows, before_err = db:query(
                    "SELECT COUNT(*) AS row_count FROM dataflow_commits WHERE dataflow_id = $1",
                    { dataflow_id })
                test.is_nil(before_err)
                local signal_id = uuid.v7()
                local result, submit_err = commit.submit(dataflow_id, nil, { {
                    type = ops.COMMAND_TYPES.CREATE_DATA,
                    payload = {
                        data_id = signal_id,
                        data_type = consts.DATA_TYPE.NODE_SIGNAL,
                        content = { signal_id = "late" },
                    },
                } })
                test.is_nil(result)
                test.contains(submit_err, "terminal")
                local after_rows, after_err = db:query(
                    "SELECT COUNT(*) AS row_count FROM dataflow_commits WHERE dataflow_id = $1",
                    { dataflow_id })
                test.is_nil(after_err)
                local wakes, wake_err = db:query(
                    "SELECT wake_key FROM dataflow_wakes WHERE dataflow_id = $1", { dataflow_id })
                db:release()
                test.is_nil(wake_err)
                test.eq(tonumber(after_rows[1].row_count), tonumber(before_rows[1].row_count))
                test.eq(#wakes, 0)
                test.eq(#mock_calls.process_messages, 0)
            end)

            it("notifies once after a committed wake-index transition", function()
                if test_ctx.tx then test_ctx.tx:rollback(); test_ctx.tx = nil end
                if test_ctx.db then test_ctx.db:release(); test_ctx.db = nil end
                local dataflow_id = create_isolated_dataflow()
                local wake_db, wake_db_err = sql.get("app:db")
                test.is_nil(wake_db_err)
                test.not_nil(wake_db)
                local _, wake_insert_err = sql.builder.insert("dataflow_wakes")
                    :columns("dataflow_id", "wake_key", "wake_at")
                    :values(dataflow_id, "yield:terminal-test", "2099-01-01T00:00:00Z")
                    :run_with(wake_db)
                    :exec()
                wake_db:release()
                test.is_nil(wake_insert_err)

                local result, err = commit.execute(dataflow_id, nil, { {
                    type = ops.COMMAND_TYPES.UPDATE_WORKFLOW,
                    payload = { dataflow_id = dataflow_id, status = consts.STATUS.COMPLETED_SUCCESS },
                } }, { publish = false })

                test.is_nil(err)
                test.not_nil(result)
                test.eq(count_process_messages("dataflow.overseer", "dataflow.activation.changed"), 1)
                local message = test.not_nil(mock_calls.process_messages[1]) :: any
                test.eq(message.target_process, "dataflow.overseer")
                test.eq(message.topic, "dataflow.activation.changed")
            end)

            it("does not notify for unrelated commits or failed transactions", function()
                if test_ctx.tx then test_ctx.tx:rollback(); test_ctx.tx = nil end
                if test_ctx.db then test_ctx.db:release(); test_ctx.db = nil end
                local dataflow_id = create_isolated_dataflow()

                local result, err = commit.execute(dataflow_id, nil, { {
                    type = ops.COMMAND_TYPES.CREATE_NODE,
                    payload = { node_id = uuid.v7(), node_type = "notification_test" },
                } }, { publish = false })
                test.is_nil(err)
                test.not_nil(result)
                test.eq(count_process_messages("dataflow.overseer", "dataflow.activation.changed"), 0)

                result, err = commit.execute(dataflow_id, nil, { {
                    type = ops.COMMAND_TYPES.UPDATE_WORKFLOW,
                    payload = { dataflow_id = dataflow_id, status = consts.STATUS.COMPLETED_SUCCESS },
                } }, { publish = false })
                test.is_nil(err)
                test.not_nil(result)
                test.eq(count_process_messages("dataflow.overseer", "dataflow.activation.changed"), 1)

                result, err = commit.execute(dataflow_id, nil, { {
                    type = consts.COMMAND.APPLY_COMMIT,
                    payload = { commit_id = uuid.v7() },
                } }, { publish = false })
                test.is_nil(result)
                test.not_nil(err)
                test.eq(count_process_messages("dataflow.overseer", "dataflow.activation.changed"), 1)
            end)

            it("notifies once after a timed-yield wake is committed to the outbox", function()
                if test_ctx.tx then test_ctx.tx:rollback(); test_ctx.tx = nil end
                if test_ctx.db then test_ctx.db:release(); test_ctx.db = nil end
                local dataflow_id = create_isolated_dataflow()
                local yield_id = uuid.v7()

                local result, err = commit.submit(dataflow_id, nil, { {
                    type = ops.COMMAND_TYPES.CREATE_DATA,
                    payload = {
                        data_id = uuid.v7(),
                        data_type = consts.DATA_TYPE.NODE_YIELD,
                        content = {
                            yield_id = yield_id,
                            yield_context = {
                                timeout_deadline = "2099-01-01T00:00:00Z",
                            },
                        },
                    },
                } })

                test.is_nil(err)
                test.not_nil(result)
                test.eq(count_process_messages("dataflow.overseer", "dataflow.activation.changed"), 1)
            end)
        end)

        describe("Edge Cases and Error Handling", function()
            it("should handle get_pending_commits with non-existent dataflow", function()
                if test_ctx.tx then
                    test_ctx.tx:rollback()
                    test_ctx.tx = nil
                end
                if test_ctx.db then
                    test_ctx.db:release()
                    test_ctx.db = nil
                end

                local fake_dataflow_id = uuid.v7()
                local commits, err = commit.get_pending_commits(fake_dataflow_id)

                test.is_nil(err)
                test.not_nil(commits)
                test.eq(#commits, 0)
            end)

            it("should handle execute with invalid commit ID in APPLY_COMMIT", function()
                if test_ctx.tx then
                    test_ctx.tx:rollback()
                    test_ctx.tx = nil
                end
                if test_ctx.db then
                    test_ctx.db:release()
                    test_ctx.db = nil
                end

                local dataflow_id = create_isolated_dataflow()

                local apply_commands = {
                    {
                        type = "APPLY_COMMIT",
                        payload = {
                            commit_id = uuid.v7()
                        }
                    }
                }

                local result, err = commit.execute(dataflow_id, nil, apply_commands)

                test.is_nil(result)
                test.contains(err, "Commit not found")
            end)

            it("should preserve commit order with rapid submissions", function()
                if test_ctx.tx then
                    test_ctx.tx:rollback()
                    test_ctx.tx = nil
                end
                if test_ctx.db then
                    test_ctx.db:release()
                    test_ctx.db = nil
                end

                local dataflow_id = create_isolated_dataflow()

                local commit_ids = {}
                for i = 1, 5 do
                    local commands = {
                        {
                            type = ops.COMMAND_TYPES.CREATE_NODE,
                            payload = {
                                node_id = uuid.v7(),
                                node_type = "rapid_test_node_" .. i
                            }
                        }
                    }

                    local result, err = commit.submit(dataflow_id, nil, commands)
                    test.is_nil(err)
                    table.insert(commit_ids, result.commit_id)
                end

                local pending_commits, pending_err = commit.get_pending_commits(dataflow_id)
                test.is_nil(pending_err)
                test.eq(#pending_commits, 5)

                -- Verify commit IDs are in ascending order (UUID v7 time-based)
                for i = 2, #pending_commits do
                    test.is_true((pending_commits :: any)[i] > (pending_commits :: any)[i-1])
                end

                -- Verify they match submitted order
                for i = 1, #commit_ids do
                    test.eq((pending_commits :: any)[i], commit_ids[i])
                end
            end)

            it("should handle submit with invalid parameters", function()
                if test_ctx.tx then
                    test_ctx.tx:rollback()
                    test_ctx.tx = nil
                end
                if test_ctx.db then
                    test_ctx.db:release()
                    test_ctx.db = nil
                end

                local _result1, err1 = commit.submit("", nil, {})
                test.is_nil(_result1)
                test.contains(err1, "Dataflow ID is required")

                local _result2, err2 = commit.submit(uuid.v7(), nil, nil)
                test.is_nil(_result2)
                test.contains(err2, "Commands must be a table or array of commands")
            end)
        end)


    end)
end

return test.run_cases(define_tests)
