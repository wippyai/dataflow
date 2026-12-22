local test = require("test")
local uuid = require("uuid")
local time = require("time")
local funcs = require("funcs")

local client = require("client")
local consts = require("consts")

local function define_tests()
    describe("Workflow Client", function()
        local mock_deps: any
        local captured_calls
        local mock_security_actor: any

        before_each(function()
            captured_calls = {
                commit_execute = {},
                commit_submit = {},
                activation_request = {},
                activation_notify = {},
                funcs_call = {},
                process_spawn = {},
                process_with_actor = {},
                process_with_scope = {},
                process_cancel = {},
                process_terminate = {},
                process_lookup = {},
                process_send = {},
                dataflow_repo_get = {},
                dataflow_repo_get_direct = {},
                dataflow_repo_capture_context = {},
                funcs_with_actor = {},
                funcs_with_scope = {},
                execution_frame_capture = {},
                contract_get = {},
                data_reader_calls = {}
            }

            mock_security_actor = {
                id = function() return "test-actor-123" end
            }

            mock_deps = {
                dataflow_repo = {
                    get = function(dataflow_id: string)
                        table.insert(captured_calls.dataflow_repo_get_direct, {
                            dataflow_id = dataflow_id
                        })
                        return {
                            dataflow_id = dataflow_id,
                            status = "running",
                            actor_id = "test-actor-123",
                            actor_context = '{"kind":"dataflow.execution_frame","version":1}',
                            type = "test_workflow"
                        }, nil
                    end,
                    get_by_user = function(dataflow_id: string, actor_id: string)
                        table.insert(captured_calls.dataflow_repo_get, {
                            dataflow_id = dataflow_id,
                            actor_id = actor_id
                        })
                        return {
                            dataflow_id = dataflow_id,
                            status = "running",
                            actor_id = actor_id,
                            actor_context = '{"kind":"dataflow.execution_frame","version":1}',
                            type = "test_workflow"
                        }, nil
                    end,
                    capture_context_if_empty = function(dataflow_id: string, actor_id: string, actor_context: string)
                        table.insert(captured_calls.dataflow_repo_capture_context, {
                            dataflow_id = dataflow_id,
                            actor_id = actor_id,
                            actor_context = actor_context,
                        })
                        return {
                            dataflow_id = dataflow_id,
                            status = "running",
                            actor_id = actor_id,
                            actor_context = actor_context,
                            type = "test_workflow",
                            context_captured = true,
                        }, nil
                    end
                },
                commit = {
                    execute = function(dataflow_id: string, op_id: string, commands: { any }, options: any?)
                        table.insert(captured_calls.commit_execute, {
                            dataflow_id = dataflow_id,
                            op_id = op_id,
                            commands = commands,
                            options = options
                        })
                        return { changes_made = true }, nil
                    end,
                    submit = function(dataflow_id: string, op_id: string, commands: { any }, context: any?)
                        table.insert(captured_calls.commit_submit, {
                            dataflow_id = dataflow_id,
                            op_id = op_id,
                            commands = commands,
                            context = context
                        })
                        return { commit_id = "mock-commit-id", activation_generation = 1 }, nil
                    end,
                    request_activation = function(dataflow_id: string, launch_args: any, options: any?)
                        table.insert(captured_calls.activation_request, {
                            dataflow_id = dataflow_id,
                            launch_args = launch_args,
                            options = options,
                        })
                        return {
                            changed = true,
                            terminal = false,
                            generation = #captured_calls.activation_request,
                        }, nil
                    end,
                    notify_activation = function(dataflow_id: string, generation: number)
                        table.insert(captured_calls.activation_notify, {
                            dataflow_id = dataflow_id,
                            generation = generation,
                        })
                        return true, nil
                    end
                },
                data_reader = {
                    with_dataflow = function(dataflow_id: string)
                        table.insert(captured_calls.data_reader_calls, {
                            method = "with_dataflow",
                            dataflow_id = dataflow_id
                        })
                        return {
                            with_data_types = function(data_types: { string })
                                table.insert(captured_calls.data_reader_calls, {
                                    method = "with_data_types",
                                    data_types = data_types
                                })
                                return {
                                    fetch_options = function(options: any?)
                                        table.insert(captured_calls.data_reader_calls, {
                                            method = "fetch_options",
                                            options = options
                                        })
                                        return {
                                            all = function()
                                                table.insert(captured_calls.data_reader_calls, {
                                                    method = "all"
                                                })
                                                return {
                                                    {
                                                        key = "result",
                                                        content = '{"message":"test output","processed":true}',
                                                        content_type = consts.CONTENT_TYPE.JSON
                                                    },
                                                    {
                                                        key = "backup",
                                                        content = '{"backup_data":"saved"}',
                                                        content_type = consts.CONTENT_TYPE.JSON
                                                    }
                                                }
                                            end,
                                            one = function()
                                                table.insert(captured_calls.data_reader_calls, {
                                                    method = "one"
                                                })
                                                return {
                                                    key = "",
                                                    content = '{"root_output":"test data"}',
                                                    content_type = consts.CONTENT_TYPE.JSON
                                                }
                                            end
                                        }
                                    end,
                                    all = function()
                                        table.insert(captured_calls.data_reader_calls, {
                                            method = "all"
                                        })
                                        return {}
                                    end
                                }
                            end
                        }
                    end
                },
                process = {
                    with_context = function(_ctx: any)
                        error("client must never build a process spawner")
                    end,
                    spawn = function(_process_type: string, _host: string, _args: any)
                        error("client must never spawn a process")
                    end,
                    registry = {
                        lookup = function(process_name: string)
                            table.insert(captured_calls.process_lookup, { process_name = process_name })
                            return "mock-registry-pid-789"
                        end
                    },
                    send = function(target: string, topic: string, payload: any)
                        table.insert(captured_calls.process_send, {
                            target = target,
                            topic = topic,
                            payload = payload,
                        })
                        return true, nil
                    end,
                    cancel = function(pid: string, timeout: string)
                        table.insert(captured_calls.process_cancel, { pid = pid, timeout = timeout })
                        return true, nil
                    end,
                    terminate = function(pid: string)
                        table.insert(captured_calls.process_terminate, { pid = pid })
                        return true, nil
                    end
                },
                funcs = {
                    new = function()
                        local executor = {}
                        function executor:with_actor(actor: any)
                            table.insert(captured_calls.funcs_with_actor, actor)
                            return self
                        end
                        function executor:with_scope(scope: any)
                            table.insert(captured_calls.funcs_with_scope, scope)
                            return self
                        end
                        function executor:call(func_name: string, args: any)
                            table.insert(captured_calls.funcs_call, {
                                func_name = func_name,
                                args = args
                            })
                            return {
                                success = true,
                                dataflow_id = args.dataflow_id or "generated-id-123",
                                output = { message = "execution completed" }
                            }, nil
                        end
                        return executor
                    end
                },
                security = {
                    actor = function()
                        return mock_security_actor
                    end,
                    scope = function()
                        return "test-scope"
                    end,
                    new_actor = function(actor_id: string, meta: any)
                        return {
                            id = function() return actor_id end,
                            meta = meta
                        }
                    end
                },
                execution_frame = {
                    capture = function()
                        table.insert(captured_calls.execution_frame_capture, true)
                        return {
                            actor_id = "test-actor-123",
                            actor_context = '{"kind":"dataflow.execution_frame","version":1,"actor_meta":{},"policy_ids":[]}',
                        }, nil
                    end,
                },
                contract = {
                    get = function(...)
                        table.insert(captured_calls.contract_get, { ... })
                        error("client must never open the deprecated identity contract")
                    end,
                }
            }
        end)

        describe("Constructor", function()
            it("should create client with current security actor", function()
                local instance, err = client.new(mock_deps)

                test.is_nil(err)
                test.not_nil(instance)
                test.eq(instance._actor_id, "test-actor-123")
                test.eq(instance._deps, mock_deps)
            end)

            it("should create client with default dependencies when none provided", function()
                local instance, err = client.new(mock_deps)

                test.is_nil(err)
                test.not_nil(instance)
                test.eq(instance._actor_id, "test-actor-123")
            end)

            it("should fail closed when no security actor is available", function()
                local no_actor_deps: { [string]: any } = {}
                for k, v in pairs(mock_deps) do
                    no_actor_deps[k] = v
                end
                no_actor_deps.security = {
                    actor = function() return nil end,
                    scope = function() return "test-scope" end,
                }

                local instance, err = client.new(no_actor_deps)

                test.is_nil(instance)
                test.contains(err, "No current security actor")
            end)

            it("should fail closed when no security scope is available", function()
                local no_scope_deps: { [string]: any } = {}
                for k, v in pairs(mock_deps) do
                    no_scope_deps[k] = v
                end
                no_scope_deps.security = {
                    actor = function() return mock_security_actor end,
                    scope = function() return nil end,
                }

                local instance, err = client.new(no_scope_deps)

                test.is_nil(instance)
                test.contains(err, "No current security scope")
            end)

            it("should fail when security actor id() returns empty string", function()
                local empty_id_deps: { [string]: any } = {}
                for k, v in pairs(mock_deps) do
                    empty_id_deps[k] = v
                end
                empty_id_deps.security = {
                    actor = function()
                        return {
                            id = function() return "" end
                        }
                    end,
                    scope = function() return "test-scope" end,
                }

                local instance, err = client.new(empty_id_deps)

                test.is_nil(instance)
                test.contains(err, "Actor ID cannot be empty")
            end)
        end)

        describe("Workflow Actor Propagation", function()
            it("should reuse current actor when workflow actor id matches", function()
                mock_deps.security.new_actor = function(actor_id: string)
                    error("should not create actor " .. actor_id)
                end

                local instance, err = client.new(mock_deps)
                test.is_nil(err)

                local actor = instance:_actor_for_workflow("workflow-123")

                test.not_nil(actor)
                test.eq(actor:id(), "test-actor-123")
                test.eq(#captured_calls.dataflow_repo_get, 1)
            end)

            it("should reject direct actor reconstruction when stored actor differs", function()
                mock_deps.dataflow_repo.get_by_user = function(dataflow_id: string)
                    return {
                        dataflow_id = dataflow_id,
                        actor_id = "other-actor",
                        actor_context = '{"kind":"dataflow.execution_frame","version":1}',
                        status = "running"
                    }, nil
                end

                mock_deps.security.new_actor = function(actor_id: string, meta: any)
                    error("should not create actor " .. actor_id)
                end

                local instance, err = client.new(mock_deps)
                test.is_nil(err)

                local actor, actor_err = instance:_actor_for_workflow("workflow-456")

                test.is_nil(actor)
                test.contains(actor_err, "workflow actor differs")
            end)

        end)

        describe("Create Workflow Method", function()
            local test_client: any

            before_each(function()
                test_client, _ = client.new(mock_deps)
                test.not_nil(test_client._deps)
                test.not_nil(test_client._deps.data_reader)
            end)

            for _, kind in ipairs({errors.INVALID, errors.PERMISSION_DENIED, errors.UNAVAILABLE, errors.INTERNAL}) do
                for _, retryable in ipairs({false, true}) do
                    it("UPSTREAM-DATAFLOW-LIVE-AUTHORITY creation preserves " .. kind .. " retryable=" .. tostring(retryable), function()
                        local provider_err = errors.new({kind = kind, retryable = retryable,
                            message = "authority capture refuses", details = {code = "authority_refusal",
                                cause = {kind = errors.NOT_FOUND, message = "credential is absent", retryable = false}}})
                        mock_deps.execution_frame.capture = function() return nil, provider_err end
                        local dataflow_id, err = test_client:create_workflow()
                        test.is_nil(dataflow_id)
                        test.eq(err, provider_err)
                        test.eq(err:kind(), kind)
                        test.eq(err:retryable(), retryable)
                        test.eq(err:details().code, "authority_refusal")
                        test.eq(err:details().cause.kind, errors.NOT_FOUND)
                        test.eq(err:details().cause.message, "credential is absent")
                        test.eq(err:details().cause.retryable, false)
                        test.eq(#captured_calls.commit_execute, 0)
                        test.eq(#captured_calls.contract_get, 0)
                    end)
                end
            end

            it("should create workflow with no additional commands", function()
                local dataflow_id, err = test_client:create_workflow()

                test.is_nil(err)
                test.not_nil(dataflow_id)
                test.eq(type(dataflow_id), "string")

                test.eq(#captured_calls.commit_execute, 1)
                local call = captured_calls.commit_execute[1]
                test.eq(call.dataflow_id, dataflow_id)
                test.eq(#call.commands, 1)
                test.eq(call.commands[1].type, consts.COMMAND_TYPES.CREATE_WORKFLOW)
                test.eq(call.commands[1].payload.actor_id, "test-actor-123")
                test.contains(call.commands[1].payload.actor_context, "dataflow.execution_frame")
                test.eq(call.commands[1].payload.type, "workflow")
                test.eq(#captured_calls.execution_frame_capture, 1)
                test.eq(#captured_calls.contract_get, 0)
            end)

            it("persists the internal execution frame without opening a contract", function()
                mock_deps.execution_frame = {
                    capture = function()
                        table.insert(captured_calls.execution_frame_capture, true)
                        return {
                            actor_id = "test-actor-123",
                            actor_context = '{"kind":"dataflow.execution_frame","version":1,"actor_meta":{"tenant":"acme"},"policy_ids":[]}',
                        }, nil
                    end,
                }
                test_client, _ = client.new(mock_deps)

                local dataflow_id, err = test_client:create_workflow()

                test.is_nil(err)
                test.not_nil(dataflow_id)
                test.eq(#captured_calls.execution_frame_capture, 1)
                test.eq(#captured_calls.contract_get, 0)
                local call = captured_calls.commit_execute[1]
                test.contains(call.commands[1].payload.actor_context, '"tenant":"acme"')
            end)

            it("fails creation when the internal frame captures a different actor", function()
                mock_deps.execution_frame = {
                    capture = function()
                        return {
                            actor_id = "other-actor",
                            actor_context = '{"kind":"dataflow.execution_frame","version":1,"actor_meta":{},"policy_ids":[]}',
                        }, nil
                    end,
                }
                test_client, _ = client.new(mock_deps)

                local dataflow_id, err = test_client:create_workflow()

                test.is_nil(dataflow_id)
                test.contains(err, "actor mismatch")
                test.eq(#captured_calls.commit_execute, 0)
            end)

            it("fails creation when internal frame capture fails", function()
                mock_deps.execution_frame.capture = function()
                    return nil, "metadata is not durable"
                end

                local dataflow_id, err = test_client:create_workflow()

                test.is_nil(dataflow_id)
                test.contains(err, "metadata is not durable")
                test.eq(#captured_calls.commit_execute, 0)
                test.eq(#captured_calls.contract_get, 0)
            end)

            it("should create workflow with additional commands", function()
                local additional_commands = {
                    {
                        type = consts.COMMAND_TYPES.CREATE_NODE,
                        payload = {
                            node_id = "test-node-1",
                            node_type = "func"
                        }
                    },
                    {
                        type = consts.COMMAND_TYPES.CREATE_DATA,
                        payload = {
                            data_id = "test-data-1",
                            data_type = consts.DATA_TYPE.NODE_INPUT,
                            content = "test input"
                        }
                    }
                }

                local dataflow_id, err = test_client:create_workflow(additional_commands)

                test.is_nil(err)
                test.not_nil(dataflow_id)

                local call = captured_calls.commit_execute[1]
                test.eq(#call.commands, 3)
                test.eq(call.commands[1].type, consts.COMMAND_TYPES.CREATE_WORKFLOW)
                test.eq(call.commands[2].type, consts.COMMAND_TYPES.CREATE_NODE)
                test.eq(call.commands[3].type, consts.COMMAND_TYPES.CREATE_DATA)
            end)

            it("should create workflow with custom options", function()
                local custom_id = "custom-workflow-id"
                local dataflow_id, err = test_client:create_workflow({}, {
                    dataflow_id = custom_id,
                    type = "custom_type",
                    metadata = { version = "1.0" }
                })

                test.is_nil(err)
                test.eq(dataflow_id, custom_id)

                local call = captured_calls.commit_execute[1]
                test.eq(call.dataflow_id, custom_id)
                test.eq(call.commands[1].payload.type, "custom_type")
                test.eq(call.commands[1].payload.metadata.version, "1.0")
            end)

            it("should handle commit execution failure", function()
                mock_deps.commit.execute = function()
                    return nil, "Database error"
                end

                local dataflow_id, err = test_client:create_workflow()

                test.is_nil(dataflow_id)
                test.eq(err, "Database error")
            end)

            it("should persist on_complete hook into workflow metadata", function()
                local dataflow_id, err = test_client:create_workflow({}, {
                    on_complete = "app:notify_complete"
                })

                test.is_nil(err)
                test.not_nil(dataflow_id)

                local call = captured_calls.commit_execute[1]
                test.eq(call.commands[1].payload.metadata.on_complete, "app:notify_complete")
            end)
        end)

        describe("Execute Method", function()
            local test_client: any

            before_each(function()
                test_client, _ = client.new(mock_deps)
            end)

            it("should execute existing workflow synchronously with outputs", function()
                test.not_nil(mock_deps.data_reader)
                test.eq(type(mock_deps.data_reader.with_dataflow), "function")

                local result, err = test_client:execute("existing-workflow-123")

                test.is_nil(err)
                test.not_nil(result)
                test.is_true(result.success)
                test.eq(result.dataflow_id, "existing-workflow-123")
                test.not_nil(result.data)
                test.not_nil(result.data.result)
                test.eq(result.data.result.message, "test output")
                test.not_nil(result.data.backup)

                test.eq(#captured_calls.funcs_call, 1)
                local call = captured_calls.funcs_call[1]
                test.eq(call.func_name, consts.ORCHESTRATOR)
                test.eq(call.args.dataflow_id, "existing-workflow-123")
                test.is_nil(call.args.init_func_id)
                test.eq(call.args.activation_generation, 1)
                test.eq(#captured_calls.funcs_with_scope, 1)
                test.eq(captured_calls.funcs_with_scope[1], "test-scope")
                test.eq(#captured_calls.activation_request, 1)
                test.eq(captured_calls.activation_request[1].dataflow_id, "existing-workflow-123")
                test.eq(captured_calls.activation_request[1].options.notify, false)
                test.eq(#captured_calls.activation_notify, 0)
                test.eq(#captured_calls.process_spawn, 0)
                test.eq(#captured_calls.contract_get, 0)
            end)

            it("should execute workflow with init function", function()
                local result, err = test_client:execute("existing-workflow-123", {
                    init_func_id = "app:visualizer"
                })

                test.is_nil(err)
                test.is_true(result.success)

                local call = captured_calls.funcs_call[1]
                test.eq(call.args.init_func_id, "app:visualizer")
                test.eq(captured_calls.activation_request[1].launch_args.init_func_id, "app:visualizer")
            end)

            it("returns the ordinary Dataflow handle when synchronous execution passivates", function()
                mock_deps.funcs.new = function()
                    local executor = {}
                    function executor:with_actor(_actor: any) return self end
                    function executor:with_scope(_scope: any) return self end
                    function executor:call(_ref: string, args: any)
                        return {
                            success = true,
                            dataflow_id = args.dataflow_id,
                            pending = true,
                            passivated = true,
                        }, nil
                    end
                    return executor
                end
                local result, err = test_client:execute("waiting-workflow")
                test.is_nil(err)
                test.eq(result.dataflow_id, "waiting-workflow")
                test.eq(result.pending, true)
                test.eq(result.passivated, true)
                test.is_nil(result.data)
            end)

            it("should execute workflow without fetching outputs when disabled", function()
                local result, err = test_client:execute("existing-workflow-123", {
                    fetch_output = false
                })

                test.is_nil(err)
                test.is_true(result.success)
                test.is_nil(result.data)

                local reader_calls: number = 0
                for _, call in ipairs(captured_calls.data_reader_calls) do
                    if call.method == "with_dataflow" then
                        reader_calls = reader_calls + 1
                    end
                end
                test.eq(reader_calls, 0)
            end)

            it("should fail with missing dataflow_id", function()
                local result, err = test_client:execute("")

                test.is_nil(result)
                test.contains(err, "Dataflow ID is required")
            end)

            it("does not create an activation before actor ownership is validated", function()
                mock_deps.dataflow_repo.get_by_user = function()
                    return nil, "Workflow not found or access denied"
                end

                local result, err = test_client:execute("other-workflow")

                test.is_nil(result)
                test.contains(err, "access denied")
                test.eq(#captured_calls.activation_request, 0)
                test.eq(#captured_calls.funcs_call, 0)
            end)

            it("captures and persists a legacy execution frame before synchronous activation", function()
                mock_deps.dataflow_repo.get_by_user = function(dataflow_id: string, actor_id: string)
                    return {
                        dataflow_id = dataflow_id,
                        actor_id = actor_id,
                        actor_context = nil,
                        status = consts.STATUS.PENDING,
                    }, nil
                end

                local result, err = test_client:execute("legacy-workflow", { fetch_output = false })

                test.is_nil(err)
                test.not_nil(result)
                test.eq(#captured_calls.execution_frame_capture, 1)
                test.eq(#captured_calls.dataflow_repo_capture_context, 1)
                local capture = captured_calls.dataflow_repo_capture_context[1]
                test.eq(capture.dataflow_id, "legacy-workflow")
                test.eq(capture.actor_id, "test-actor-123")
                test.contains(capture.actor_context, "dataflow.execution_frame")
                test.eq(#captured_calls.activation_request, 1)
                test.eq(#captured_calls.funcs_call, 1)
            end)

            it("should handle funcs execution failure", function()
                mock_deps.funcs.new = function()
                    local executor = {}
                    function executor:with_actor(actor: any)
                        return self
                    end
                    function executor:with_scope(_scope: any) return self end
                    function executor:call()
                            return nil, "Orchestrator failed"
                    end
                    return executor
                end

                local result, err = test_client:execute("existing-workflow-123")

                test.is_nil(result)
                test.contains(err, "Orchestrator failed")
                test.eq(#captured_calls.activation_notify, 1)
                test.eq(captured_calls.activation_notify[1].dataflow_id, "existing-workflow-123")
                test.eq(captured_calls.activation_notify[1].generation, 1)
                test.eq(#captured_calls.process_spawn, 0)
            end)

            it("notifies the overseer when the direct call returns no result", function()
                mock_deps.funcs.new = function()
                    local executor = {}
                    function executor:with_actor(_actor: any) return self end
                    function executor:with_scope(_scope: any) return self end
                    function executor:call() return nil, nil end
                    return executor
                end

                local result, err = test_client:execute("existing-workflow-123")

                test.is_nil(result)
                test.contains(err, "No result returned")
                test.eq(#captured_calls.activation_notify, 1)
                test.eq(captured_calls.activation_notify[1].generation, 1)
            end)

            it("notifies the overseer when the direct call raises", function()
                mock_deps.funcs.new = function()
                    local executor = {}
                    function executor:with_actor(_actor: any) return self end
                    function executor:with_scope(_scope: any) return self end
                    function executor:call() error("transport closed") end
                    return executor
                end

                local result, err = test_client:execute("existing-workflow-123")

                test.is_nil(result)
                test.contains(err, "transport closed")
                test.eq(#captured_calls.activation_notify, 1)
                test.eq(captured_calls.activation_notify[1].generation, 1)
            end)

            it("does not call the orchestrator when activation is terminal", function()
                mock_deps.commit.request_activation = function()
                    return { changed = false, terminal = true, status = consts.STATUS.COMPLETED_SUCCESS }, nil
                end

                local result, err = test_client:execute("existing-workflow-123")

                test.is_nil(result)
                test.contains(err, "terminal state")
                test.eq(#captured_calls.funcs_call, 0)
                test.eq(#captured_calls.activation_notify, 0)
            end)

            it("preserves node causes alongside the existing workflow failure message", function()
                local cause = {
                    kind = "PermissionDenied",
                    message = "Provider rejects the request",
                    retryable = false,
                    details = { error_type = "payment_required", provider = "test_provider", model = "test_model" }
                }
                local error_details = { { node_id = "agent-node", error = {
                    code = "AGENT_EXEC_FAILED", message = cause.message, cause = cause
                } } }
                mock_deps.funcs.new = function()
                    local executor = {}
                    function executor:with_actor() return self end
                    function executor:with_scope() return self end
                    function executor:call()
                        return { success = false, error = "Node failed", error_details = error_details }, nil
                    end
                    return executor
                end

                local result, err = test_client:execute("existing-workflow-123")

                test.eq(result.error, "Node failed")
                test.eq(err:kind(), "WorkflowFailed")
                test.eq(err:message(), "Node failed")
                test.eq(result.error_details, error_details)
                local returned_error = err:details().error_details[1].error
                test.eq(returned_error.code, "AGENT_EXEC_FAILED")
                test.eq(returned_error.message, cause.message)
                test.eq(returned_error.cause.kind, cause.kind)
                test.eq(returned_error.cause.message, cause.message)
                test.is_false(returned_error.cause.retryable)
                test.eq(returned_error.cause.details.error_type, cause.details.error_type)
                test.eq(returned_error.cause.details.provider, cause.details.provider)
                test.eq(returned_error.cause.details.model, cause.details.model)
            end)

            it("keeps the text and the kind of a refused orchestrator call", function()
                mock_deps.funcs.new = function()
                    local executor = {}
                    function executor:with_actor() return self end
                    function executor:with_scope() return self end
                    function executor:call()
                        return nil, errors.new({ kind = errors.PERMISSION_DENIED, message = "call denied", retryable = false })
                    end
                    return executor
                end

                local result, err = test_client:execute("existing-workflow-123")

                test.is_nil(result)
                test.eq(tostring(err), "Failed to execute workflow: call denied")
                test.is_true(errors.is(err, errors.PERMISSION_DENIED))
                test.is_false(err:retryable())
            end)

            it("should handle orchestrator returning workflow failure", function()
                mock_deps.funcs.new = function()
                    local executor = {}
                    function executor:with_actor(actor: any)
                        return self
                    end
                    function executor:with_scope(_scope: any) return self end
                    function executor:call()
                            return {
                                success = false,
                                dataflow_id = "existing-workflow-123",
                                error = "Workflow deadlocked"
                            }, nil
                    end
                    return executor
                end

                local result, err = test_client:execute("existing-workflow-123")

                test.not_nil(result, "result returned on failure")
                test.eq(result.success, false, "marked as failed")
                test.eq(result.error, "Workflow deadlocked", "error message in result")
                test.not_nil(err, "structured error also returned")
            end)
        end)

        describe("Artifacts Method", function()
            it("lists the artifacts agents created through their control, with title, content and render type", function()
                mock_deps.data_reader.with_dataflow = function(dataflow_id)
                    test.eq(dataflow_id, "test-workflow-id")
                    return {
                        with_data_types = function(_self, data_type)
                            test.eq(data_type, consts.DATA_TYPE.ARTIFACT)
                            return {
                                all = function()
                                    return {
                                        { key = "Report", content = "# Report", content_type = "text/markdown",
                                            metadata = { title = "Report", artifact_type = "standalone", comment = "Weekly", created_in_control = true } },
                                        { key = "Other", content = "not from control", content_type = "text/plain", metadata = {} },
                                    }
                                end
                            }
                        end
                    }
                end
                local test_client = client.new(mock_deps)
                local artifacts, err = test_client:artifacts("test-workflow-id")
                test.is_nil(err)
                test.eq(#artifacts, 1)
                test.eq(artifacts[1].title, "Report")
                test.eq(artifacts[1].content, "# Report")
                test.eq(artifacts[1].content_type, "text/markdown")
                test.eq(artifacts[1].type, "standalone")
                test.eq(artifacts[1].description, "Weekly")
                test.eq(artifacts[1].instructions, false)
            end)

            it("returns the reader's failure", function()
                mock_deps.data_reader.with_dataflow = function()
                    return { with_data_types = function() return { all = function() return nil, "reader down" end } end }
                end
                local artifacts, err = client.new(mock_deps):artifacts("test-workflow-id")
                test.is_nil(artifacts)
                test.contains(tostring(err), "reader down")
            end)
        end)

        describe("Activate, Wait and Release Methods", function()
            local test_client: any

            before_each(function()
                test_client, _ = client.new(mock_deps)
            end)

            it("persists the activation and leaves its start to the caller", function()
                local activation, err = test_client:activate("workflow-1", {
                    init_func_id = "app:visualizer", on_complete = "app:completed",
                })

                test.is_nil(err)
                test.eq(activation.dataflow_id, "workflow-1")
                test.eq(activation.generation, 1)
                test.is_false(activation.terminal)
                test.eq(#captured_calls.dataflow_repo_get, 1)
                local request = captured_calls.activation_request[1]
                test.eq(request.launch_args.init_func_id, "app:visualizer")
                test.eq(request.launch_args.on_complete, "app:completed")
                test.eq(request.options.notify, false)
                test.eq(#captured_calls.activation_notify, 0)
                test.eq(#captured_calls.funcs_call, 0)
            end)

            it("runs exactly the activation it receives", function()
                local activation = test_client:activate("workflow-1", {
                    init_func_id = "app:visualizer", on_complete = "app:completed",
                })
                local result, err = test_client:wait(activation)

                test.is_nil(err)
                test.is_true(result.success)
                test.eq(result.data.result.message, "test output")
                test.eq(#captured_calls.activation_request, 1)
                test.eq(#captured_calls.funcs_call, 1)
                local args = captured_calls.funcs_call[1].args
                test.eq(args.dataflow_id, "workflow-1")
                test.eq(args.activation_generation, 1)
                test.eq(args.init_func_id, "app:visualizer")
                test.eq(args.on_complete, "app:completed")
            end)

            it("reports a terminal workflow and refuses to run it", function()
                mock_deps.commit.request_activation = function()
                    return { changed = false, terminal = true, status = consts.STATUS.CANCELLED }, nil
                end
                local activation, err = test_client:activate("workflow-1")
                test.is_nil(err)
                test.is_true(activation.terminal)
                test.eq(activation.status, consts.STATUS.CANCELLED)

                local result, wait_err = test_client:wait(activation)
                test.is_nil(result)
                test.eq(wait_err, "Failed to activate workflow in terminal state: cancelled")
                test.is_true(test_client:release(activation))
                test.eq(#captured_calls.funcs_call, 0)
                test.eq(#captured_calls.activation_notify, 0)
            end)

            it("hands an activation to the overseer", function()
                local activation = test_client:activate("workflow-1")
                local released, err = test_client:release(activation)

                test.is_nil(err)
                test.is_true(released)
                test.eq(#captured_calls.activation_notify, 1)
                test.eq(captured_calls.activation_notify[1].dataflow_id, "workflow-1")
                test.eq(captured_calls.activation_notify[1].generation, 1)
                test.eq(#captured_calls.funcs_call, 0)
            end)

            it("requires an activation", function()
                local result, err = test_client:wait(nil)
                test.is_nil(result)
                test.eq(err, "Workflow activation is required")
                local released, release_err = test_client:release(nil)
                test.is_nil(released)
                test.eq(release_err, "Workflow activation is required")
            end)
        end)

        describe("Output Method", function()
            local test_client: any

            before_each(function()
                test_client, _ = client.new(mock_deps)
                test.not_nil(test_client._deps)
                test.not_nil(test_client._deps.data_reader)
            end)

            it("should fetch workflow outputs as key-value pairs", function()
                local outputs, err = test_client:output("test-workflow-id")

                test.is_nil(err)
                test.not_nil(outputs)
                test.not_nil(outputs.result)
                test.eq(outputs.result.message, "test output")
                test.not_nil(outputs.backup)
                test.eq(outputs.backup.backup_data, "saved")
            end)

            it("should return empty table when no outputs exist", function()
                mock_deps.data_reader.with_dataflow = function()
                    return {
                        with_data_types = function()
                            return {
                                fetch_options = function()
                                    return {
                                        all = function()
                                            return {}
                                        end
                                    }
                                end
                            }
                        end
                    }
                end

                local outputs, err = test_client:output("test-workflow-id")

                test.is_nil(err)
                test.not_nil(outputs)
                test.is_nil(next(outputs))
            end)

            it("should handle root output correctly", function()
                mock_deps.data_reader.with_dataflow = function()
                    return {
                        with_data_types = function()
                            return {
                                fetch_options = function()
                                    return {
                                        all = function()
                                            return {
                                                {
                                                    key = "",
                                                    content = '{"root_data":"test"}',
                                                    content_type = consts.CONTENT_TYPE.JSON
                                                }
                                            }
                                        end
                                    }
                                end
                            }
                        end
                    }
                end

                local outputs, err = test_client:output("test-workflow-id")

                test.is_nil(err)
                test.not_nil(outputs)
                test.eq(outputs.root_data, "test")
            end)

            it("should fail with missing dataflow_id", function()
                local outputs, err = test_client:output("")

                test.is_nil(outputs)
                test.contains(err, "Dataflow ID is required")
            end)
        end)

        describe("Start Method", function()
            local test_client: any

            before_each(function()
                test_client, _ = client.new(mock_deps)
                test.not_nil(test_client._deps)
                test.not_nil(test_client._deps.data_reader)
            end)

            it("should start workflow asynchronously", function()
                local dataflow_id, err = test_client:start("existing-workflow-456")

                test.is_nil(err)
                test.eq(dataflow_id, "existing-workflow-456")

                test.eq(#captured_calls.activation_request, 1)
                local request = captured_calls.activation_request[1]
                test.eq(request.dataflow_id, "existing-workflow-456")
                test.eq(request.launch_args.dataflow_id, "existing-workflow-456")
                test.is_nil(request.launch_args.init_func_id)
                test.is_nil(request.options)
                test.eq(#captured_calls.process_spawn, 0)
                test.eq(#captured_calls.contract_get, 0)
            end)

            it("does not perform process or wake IO during first launch", function()
                mock_deps.process.send = function()
                    error("workflow launch IO belongs to commit and overseer")
                end
                mock_deps.process.terminate = function()
                    error("workflow launch must not terminate a process")
                end

                local dataflow_id, err = test_client:start("first-workflow")

                test.is_nil(err)
                test.eq(dataflow_id, "first-workflow")
                test.eq(#captured_calls.activation_request, 1)
                test.eq(#captured_calls.process_spawn, 0)
            end)

            it("should start workflow with init function", function()
                local dataflow_id, err = test_client:start("existing-workflow-456", {
                    init_func_id = "app:setup"
                })

                test.is_nil(err)
                test.eq(dataflow_id, "existing-workflow-456")

                local request = captured_calls.activation_request[1]
                test.eq(request.launch_args.init_func_id, "app:setup")
            end)

            it("should thread on_complete hook into orchestrator args", function()
                local dataflow_id, err = test_client:start("existing-workflow-456", {
                    on_complete = "app:notify_complete"
                })

                test.is_nil(err)
                test.eq(dataflow_id, "existing-workflow-456")

                local request = captured_calls.activation_request[1]
                test.eq(request.launch_args.on_complete, "app:notify_complete")
            end)

            it("should fail with missing dataflow_id", function()
                local dataflow_id, err = test_client:start("")

                test.is_nil(dataflow_id)
                test.contains(err, "Dataflow ID is required")
            end)

            it("should fail when activation persistence fails", function()
                mock_deps.commit.request_activation = function() return nil, "database unavailable" end

                local dataflow_id, err = test_client:start("existing-workflow-456")

                test.is_nil(dataflow_id)
                test.contains(err, "Failed to activate workflow")
                test.contains(err, "database unavailable")
                test.eq(#captured_calls.process_spawn, 0)
            end)

            for _, case in ipairs({
                { name = "activation", text = "Failed to activate workflow: Service unavailable", arrange = function(cause)
                    mock_deps.commit.request_activation = function() return nil, cause end
                end },
                { name = "ownership read", arrange = function(cause)
                    mock_deps.dataflow_repo.get_by_user = function() return nil, cause end
                end, text = "Failed to authorize workflow activation: failed to load owned workflow: Service unavailable" },
            }) do
                it("keeps the text and the kind of a failed " .. case.name, function()
                    case.arrange(errors.new({ kind = errors.UNAVAILABLE, message = "Service unavailable",
                        retryable = true, details = { code = "X" } }))

                    local dataflow_id, err = test_client:start("existing-workflow-456")

                    test.is_nil(dataflow_id)
                    test.eq(tostring(err), case.text)
                    test.is_true(errors.is(err, errors.UNAVAILABLE))
                    test.is_true(err:retryable())
                    test.eq(err:details().code, "X")
                end)
            end

            it("should refuse a terminal activation", function()
                mock_deps.commit.request_activation = function()
                    return { terminal = true, changed = false, status = consts.STATUS.TERMINATED }, nil
                end

                local dataflow_id, err = test_client:start("existing-workflow-456")

                test.is_nil(dataflow_id)
                test.contains(err, "terminal state")
                test.eq(#captured_calls.process_spawn, 0)
            end)

            it("refuses cross-actor asynchronous activation before persistence", function()
                mock_deps.dataflow_repo.get_by_user = function()
                    return nil, "Workflow not found or access denied"
                end

                local dataflow_id, err = test_client:start("other-workflow")

                test.is_nil(dataflow_id)
                test.contains(err, "access denied")
                test.eq(#captured_calls.activation_request, 0)
                test.eq(#captured_calls.execution_frame_capture, 0)
            end)

            it("upgrades a legacy workflow before asynchronous activation", function()
                mock_deps.dataflow_repo.get_by_user = function(dataflow_id: string, actor_id: string)
                    return {
                        dataflow_id = dataflow_id,
                        actor_id = actor_id,
                        actor_context = "",
                        status = consts.STATUS.PENDING,
                    }, nil
                end

                local dataflow_id, err = test_client:start("legacy-workflow")

                test.is_nil(err)
                test.eq(dataflow_id, "legacy-workflow")
                test.eq(#captured_calls.execution_frame_capture, 1)
                test.eq(#captured_calls.dataflow_repo_capture_context, 1)
                test.eq(#captured_calls.activation_request, 1)
            end)

            it("accepts a PostgreSQL JSONB execution frame without recapturing it", function()
                mock_deps.dataflow_repo.get_by_user = function(dataflow_id: string, actor_id: string)
                    return {
                        dataflow_id = dataflow_id,
                        actor_id = actor_id,
                        actor_context = {
                            kind = "dataflow.execution_frame",
                            version = 1,
                            policy_ids = {},
                        },
                        status = consts.STATUS.PENDING,
                    }, nil
                end

                local dataflow_id, err = test_client:start("postgres-workflow")

                test.is_nil(err)
                test.eq(dataflow_id, "postgres-workflow")
                test.eq(#captured_calls.execution_frame_capture, 0)
                test.eq(#captured_calls.dataflow_repo_capture_context, 0)
                test.eq(#captured_calls.activation_request, 1)
            end)

            it("accepts the persisted winner when legacy context capture races", function()
                mock_deps.dataflow_repo.get_by_user = function(dataflow_id: string, actor_id: string)
                    return {
                        dataflow_id = dataflow_id,
                        actor_id = actor_id,
                        actor_context = nil,
                        status = consts.STATUS.PENDING,
                    }, nil
                end
                mock_deps.dataflow_repo.capture_context_if_empty = function(
                    dataflow_id: string, actor_id: string, actor_context: string)
                    table.insert(captured_calls.dataflow_repo_capture_context, {
                        dataflow_id = dataflow_id,
                        actor_id = actor_id,
                        actor_context = actor_context,
                    })
                    return {
                        dataflow_id = dataflow_id,
                        actor_id = actor_id,
                        actor_context = '{"kind":"dataflow.execution_frame","version":1,"winner":"other-call"}',
                        status = consts.STATUS.PENDING,
                        context_captured = false,
                    }, nil
                end

                local dataflow_id, err = test_client:start("legacy-race")

                test.is_nil(err)
                test.eq(dataflow_id, "legacy-race")
                test.eq(#captured_calls.dataflow_repo_capture_context, 1)
                test.eq(#captured_calls.activation_request, 1)
            end)

            it("does not upgrade or activate legacy workflow from a mismatched frame", function()
                mock_deps.dataflow_repo.get_by_user = function(dataflow_id: string, actor_id: string)
                    return {
                        dataflow_id = dataflow_id,
                        actor_id = actor_id,
                        actor_context = nil,
                        status = consts.STATUS.PENDING,
                    }, nil
                end
                mock_deps.execution_frame.capture = function()
                    return {
                        actor_id = "other-actor",
                        actor_context = '{"kind":"dataflow.execution_frame","version":1}',
                    }, nil
                end

                local dataflow_id, err = test_client:start("legacy-workflow")

                test.is_nil(dataflow_id)
                test.contains(err, "actor mismatch")
                test.eq(#captured_calls.dataflow_repo_capture_context, 0)
                test.eq(#captured_calls.activation_request, 0)
            end)

            it("does not capture context for an owned terminal legacy workflow", function()
                mock_deps.dataflow_repo.get_by_user = function(dataflow_id: string, actor_id: string)
                    return {
                        dataflow_id = dataflow_id,
                        actor_id = actor_id,
                        actor_context = nil,
                        status = consts.STATUS.COMPLETED_SUCCESS,
                    }, nil
                end

                local dataflow_id, err = test_client:start("legacy-terminal")

                test.is_nil(dataflow_id)
                test.contains(err, "terminal state")
                test.eq(#captured_calls.execution_frame_capture, 0)
                test.eq(#captured_calls.dataflow_repo_capture_context, 0)
                test.eq(#captured_calls.activation_request, 0)
            end)
        end)

        describe("Cancel Method", function()
            local test_client: any

            before_each(function()
                test_client, _ = client.new(mock_deps)
                test.not_nil(test_client._deps)
                test.not_nil(test_client._deps.data_reader)
            end)

            it("should cancel workflow successfully", function()
                local success, err, info = test_client:cancel("workflow-123", "45s")

                test.is_true(success)
                test.is_nil(err)
                test.not_nil(info)
                local i = info :: any
                test.eq(i.dataflow_id, "workflow-123")
                test.eq(i.timeout, "45s")
                test.contains(i.message, "runtime stop requested")

                test.eq(#captured_calls.dataflow_repo_get, 1)
                test.eq(#captured_calls.process_lookup, 1)
                test.eq(#captured_calls.process_cancel, 1)

                test.eq(captured_calls.process_lookup[1].process_name, "dataflow.workflow-123")
                test.eq(captured_calls.process_cancel[1].timeout, "45s")
            end)

            it("should use default timeout", function()
                test_client:cancel("workflow-123")

                test.eq(captured_calls.process_cancel[1].timeout, "30s")
            end)

            it("should fail with missing dataflow_id", function()
                local success, err = test_client:cancel("")

                test.is_false(success)
                test.contains(err, "Workflow ID is required")
            end)

            it("should fail when workflow not found", function()
                mock_deps.dataflow_repo.get_by_user = function() return nil, "Workflow not found" end

                local success, err = test_client:cancel("workflow-123")

                test.is_false(success)
                test.eq(err, "Workflow not found")
            end)

            it("should fail when workflow not in cancellable state", function()
                mock_deps.dataflow_repo.get_by_user = function()
                    return { status = "completed" }, nil
                end

                local success, err = test_client:cancel("workflow-123")

                test.is_false(success)
                test.contains(err, "cannot be cancelled in current state: completed")
            end)

            it("should cancel a parked run via direct status update when no live process exists", function()
                mock_deps.process.registry.lookup = function() return nil end
                mock_deps.dataflow_repo.get_by_user = function()
                    return { status = consts.STATUS.WAITING }, nil
                end

                local success, err, info = test_client:cancel("workflow-123")

                test.is_true(success)
                test.is_nil(err)
                test.eq(#captured_calls.process_cancel, 0)
                test.eq(#captured_calls.commit_execute, 1)

                local commit_call = captured_calls.commit_execute[1]
                test.eq(commit_call.commands[1].type, consts.COMMAND_TYPES.UPDATE_WORKFLOW)
                test.eq(commit_call.commands[1].payload.status, consts.STATUS.CANCELLED)

                local i = info :: any
                test.is_false(i.process_cancelled)
                test.is_true(i.status_updated)
            end)

            it("should fail when parked-run cancel commit fails", function()
                mock_deps.process.registry.lookup = function() return nil end
                mock_deps.commit.execute = function() return nil, "Commit failed" end

                local success, err = test_client:cancel("workflow-123")

                test.is_false(success)
                test.contains(err, "Failed to cancel workflow: Commit failed")
            end)

            it("should keep durable cancellation when the runtime stop request fails", function()
                mock_deps.process.cancel = function() return false, "Cancel failed" end

                local success, err, info = test_client:cancel("workflow-123")

                test.is_true(success)
                test.is_nil(err)
                local result = test.not_nil(info) :: any
                test.is_true(result.status_updated)
                test.is_false(result.process_cancelled)
                test.eq(result.cancel_error, "Cancel failed")
            end)
        end)

        describe("Terminate Method", function()
            local test_client: any

            before_each(function()
                test_client, _ = client.new(mock_deps)
                test.not_nil(test_client._deps)
                test.not_nil(test_client._deps.data_reader)
            end)

            it("should terminate workflow successfully", function()
                local success, err, info = test_client:terminate("workflow-456")

                test.is_true(success)
                test.is_nil(err)
                test.not_nil(info)
                local i = info :: any
                test.eq(i.dataflow_id, "workflow-456")
                test.is_true(i.process_terminated)
                test.is_true(i.status_updated)

                test.eq(#captured_calls.dataflow_repo_get, 1)
                test.eq(#captured_calls.process_lookup, 1)
                test.eq(#captured_calls.process_terminate, 1)
                test.eq(#captured_calls.commit_execute, 1)

                local commit_call = captured_calls.commit_execute[1]
                test.eq(commit_call.commands[1].type, consts.COMMAND_TYPES.UPDATE_WORKFLOW)
                test.eq(commit_call.commands[1].payload.status, "terminated")
            end)

            it("should fail with missing dataflow_id", function()
                local success, err = test_client:terminate("")

                test.is_false(success)
                test.contains(err, "Workflow ID is required")
            end)

            it("should fail when workflow already finished", function()
                mock_deps.dataflow_repo.get_by_user = function()
                    return { status = "completed" }, nil
                end

                local success, err = test_client:terminate("workflow-456")

                test.is_false(success)
                test.contains(err, "already finished with status: completed")
            end)

            it("should handle process not found gracefully", function()
                mock_deps.process.registry.lookup = function() return nil end

                local success, err, info = test_client:terminate("workflow-456")

                test.is_true(success)
                test.is_nil(err)
                local i = info :: any
                test.is_false(i.process_terminated)
                test.is_true(i.status_updated)
            end)

            it("should handle process termination failure", function()
                mock_deps.process.terminate = function() return false, "Terminate failed" end

                local success, _err, info = test_client:terminate("workflow-456")

                test.is_true(success)
                local i = info :: any
                test.is_false(i.process_terminated)
                test.eq(i.terminate_error, "Terminate failed")
            end)

            it("should fail when commit execution fails", function()
                mock_deps.commit.execute = function() return nil, "Commit failed" end

                local success, err, info = test_client:terminate("workflow-456")

                test.is_false(success)
                test.contains(err, "Failed to update workflow status: Commit failed")
                test.not_nil(info)
                local i = info :: any
                test.is_false(i.process_terminated)
                test.eq(#captured_calls.process_lookup, 0)
                test.eq(#captured_calls.process_terminate, 0)
            end)
        end)

        describe("Get Status Method", function()
            local test_client: any

            before_each(function()
                test_client, _ = client.new(mock_deps)
                test.not_nil(test_client._deps)
                test.not_nil(test_client._deps.data_reader)
            end)

            it("should get workflow status successfully", function()
                local status, err = test_client:get_status("workflow-789")

                test.is_nil(err)
                test.eq(status, "running")

                test.eq(#captured_calls.dataflow_repo_get, 1)
                test.eq(captured_calls.dataflow_repo_get[1].dataflow_id, "workflow-789")
                test.eq(captured_calls.dataflow_repo_get[1].actor_id, "test-actor-123")
            end)

            it("should fail with missing dataflow_id", function()
                local status, err = test_client:get_status("")

                test.is_nil(status)
                test.contains(err, "Workflow ID is required")
            end)

            it("should fail when workflow not found", function()
                mock_deps.dataflow_repo.get_by_user = function() return nil, "Not found" end

                local status, err = test_client:get_status("workflow-789")

                test.is_nil(status)
                test.eq(err, "Not found")
            end)

            it("should return different statuses", function()
                mock_deps.dataflow_repo.get_by_user = function()
                    return { status = "completed" }, nil
                end

                local status, err = test_client:get_status("workflow-789")

                test.is_nil(err)
                test.eq(status, "completed")
            end)
        end)

        describe("Signal Method", function()
            local test_client: any

            before_each(function()
                test_client, _ = client.new(mock_deps)
                test.not_nil(test_client._deps)
            end)

            it("should write a durable NODE_SIGNAL commit for a running workflow", function()
                local result, err = test_client:signal("workflow-123", "approve", { decision = "yes" })

                test.is_nil(err)
                test.not_nil(result)
                test.eq(#captured_calls.commit_submit, 1)

                local submit_call = captured_calls.commit_submit[1]
                test.eq(submit_call.dataflow_id, "workflow-123")
                test.eq(submit_call.commands[1].type, consts.COMMAND_TYPES.CREATE_DATA)
                test.eq(submit_call.commands[1].payload.data_type, consts.DATA_TYPE.NODE_SIGNAL)
                test.eq(submit_call.commands[1].payload.key, "approve")
            end)

            it("does not inspect or spawn an orchestrator", function()
                local _, err = test_client:signal("workflow-123", "approve", {})

                test.is_nil(err)
                test.eq(#captured_calls.process_spawn, 0)
                test.eq(#captured_calls.process_lookup, 0)
                test.eq(#captured_calls.contract_get, 0)
            end)

            it("relies only on atomic submit activation when no process is live", function()
                mock_deps.process.registry.lookup = function()
                    error("signal must not inspect the process registry")
                end
                mock_deps.process.send = function()
                    error("signal must not notify outside commit.submit")
                end

                local result, err = test_client:signal("workflow-123", "approve", {})

                test.is_nil(err)
                test.not_nil(result)
                test.eq(#captured_calls.commit_submit, 1)
                test.eq(#captured_calls.process_spawn, 0)
                test.eq(#captured_calls.process_lookup, 0)
            end)

            it("should refuse to signal a terminal workflow", function()
                mock_deps.dataflow_repo.get_by_user = function(dataflow_id: string)
                    return {
                        dataflow_id = dataflow_id,
                        status = consts.STATUS.COMPLETED_SUCCESS,
                        actor_id = "test-actor-123",
                        actor_context = '{"kind":"dataflow.execution_frame","version":1}'
                    }, nil
                end

                local result, err = test_client:signal("workflow-123", "approve", {})

                test.is_nil(result)
                test.not_nil(err)
                test.contains(tostring(err), "terminal state")
                test.eq(#captured_calls.commit_submit, 0)
            end)

            it("should refuse to signal a missing workflow", function()
                mock_deps.dataflow_repo.get_by_user = function() return nil, "Workflow not found" end

                local result, err = test_client:signal("workflow-123", "approve", {})

                test.is_nil(result)
                test.not_nil(err)
                test.contains(tostring(err), "not found")
                test.eq(#captured_calls.commit_submit, 0)
            end)

            it("refuses a cross-actor signal before creating its outbox", function()
                mock_deps.dataflow_repo.get_by_user = function()
                    return nil, "Workflow not found or access denied"
                end

                local result, err = test_client:signal("other-workflow", "approve", {})

                test.is_nil(result)
                test.contains(tostring(err), "access denied")
                test.eq(#captured_calls.commit_submit, 0)
                test.eq(#captured_calls.execution_frame_capture, 0)
            end)

            it("should fail with missing signal_id", function()
                local result, err = test_client:signal("workflow-123", "")

                test.is_nil(result)
                test.contains(err, "Signal ID is required")
            end)

            it("should fail with missing dataflow_id", function()
                local result, err = test_client:signal("", "approve")

                test.is_nil(result)
                test.contains(err, "Workflow ID is required")
            end)
        end)

        describe("Revive Method", function()
            local test_client: any

            before_each(function()
                test_client, _ = client.new(mock_deps)
                test.not_nil(test_client._deps)
            end)

            it("should return the live pid without respawning", function()
                local pid, err, info = test_client:revive("workflow-123")

                test.is_nil(err)
                test.eq(pid, "mock-registry-pid-789")
                test.eq(#captured_calls.process_spawn, 0)
                local i = info :: any
                test.is_false(i.spawned)
            end)

            it("accepts a pending activation when none is registered", function()
                mock_deps.process.registry.lookup = function() return nil end

                local pid, err, info = test_client:revive("workflow-123")

                test.is_nil(err)
                test.is_nil(pid)
                test.eq(#captured_calls.activation_request, 1)
                test.eq(captured_calls.activation_request[1].dataflow_id, "workflow-123")
                test.eq(captured_calls.activation_request[1].launch_args.dataflow_id, "workflow-123")
                test.eq(#captured_calls.process_spawn, 0)
                test.eq(#captured_calls.contract_get, 0)
                local i = info :: any
                test.is_true(i.accepted)
                test.is_true(i.pending)
                test.is_false(i.spawned)
                test.eq(i.generation, 1)
            end)

            it("refuses cross-actor revival before process lookup or activation", function()
                mock_deps.process.registry.lookup = function() return nil end
                mock_deps.dataflow_repo.get_by_user = function()
                    return nil, "Workflow not found or access denied"
                end
                test_client, _ = client.new(mock_deps)

                local pid, err, info = test_client:revive("workflow-456")

                test.is_nil(pid)
                test.is_nil(info)
                test.contains(err, "access denied")
                test.eq(#captured_calls.process_spawn, 0)
                test.eq(#captured_calls.process_lookup, 0)
                test.eq(#captured_calls.contract_get, 0)
                test.eq(#captured_calls.activation_request, 0)
            end)

            it("persists a legacy frame before restart activation", function()
                mock_deps.process.registry.lookup = function() return nil end
                mock_deps.dataflow_repo.get_by_user = function(dataflow_id: string, actor_id: string)
                    return {
                        dataflow_id = dataflow_id,
                        actor_id = actor_id,
                        actor_context = nil,
                        status = consts.STATUS.WAITING,
                    }, nil
                end

                local pid, err, info = test_client:revive("legacy-workflow")

                test.is_nil(pid)
                test.is_nil(err)
                test.eq(#captured_calls.execution_frame_capture, 1)
                test.eq(#captured_calls.dataflow_repo_capture_context, 1)
                test.eq(#captured_calls.activation_request, 1)
                local details = info :: any
                test.is_true(details.accepted)
                test.is_true(details.pending)
            end)

            it("surfaces activation persistence failure without spawning", function()
                mock_deps.process.registry.lookup = function() return nil end
                mock_deps.commit.request_activation = function() return nil, "activation unavailable" end

                local pid, err = test_client:revive("workflow-456")

                test.is_nil(pid)
                test.contains(err, "activation unavailable")
                test.eq(#captured_calls.process_spawn, 0)
            end)

            it("returns a terminal non-acceptance without inventing a pid", function()
                mock_deps.process.registry.lookup = function() return nil end
                mock_deps.commit.request_activation = function()
                    return {
                        changed = false,
                        terminal = true,
                        status = consts.STATUS.COMPLETED_SUCCESS,
                    }, nil
                end

                local pid, err, info = test_client:revive("workflow-456")

                test.is_nil(pid)
                test.is_nil(err)
                test.eq(#captured_calls.process_spawn, 0)
                local i = info :: any
                test.is_false(i.accepted)
                test.is_false(i.pending)
                test.is_true(i.terminal)
                test.eq(i.status, consts.STATUS.COMPLETED_SUCCESS)
            end)

            it("should fail with missing dataflow_id", function()
                local pid, err = test_client:revive("")

                test.is_nil(pid)
                test.contains(err, "Workflow ID is required")
            end)
        end)

        describe("Integration Scenarios", function()
            local test_client: any

            before_each(function()
                test_client, _ = client.new(mock_deps)
                test.not_nil(test_client._deps)
                test.not_nil(test_client._deps.data_reader)
            end)

            it("should handle complete workflow lifecycle", function()
                local dataflow_id, create_err = test_client:create_workflow({
                    {
                        type = consts.COMMAND_TYPES.CREATE_NODE,
                        payload = {
                            node_id = "test-node",
                            node_type = "func"
                        }
                    }
                })
                test.is_nil(create_err)
                test.not_nil(dataflow_id)

                local result, exec_err = test_client:execute(dataflow_id)
                test.is_nil(exec_err)
                test.is_true(result.success)
                test.not_nil(result.data)

                local status, status_err = test_client:get_status(dataflow_id)
                test.is_nil(status_err)
                test.eq(status, "running")

                local cancel_success, cancel_err = test_client:cancel(dataflow_id)
                test.is_true(cancel_success)
                test.is_nil(cancel_err)
            end)

            it("should handle actor ownership verification", function()
                test_client:get_status("test-workflow")
                test_client:cancel("test-workflow")
                test_client:terminate("test-workflow")

                test.eq(#captured_calls.dataflow_repo_get, 3)
                for _, call in ipairs(captured_calls.dataflow_repo_get) do
                    test.eq(call.actor_id, "test-actor-123")
                end
            end)

            it("should handle create and start workflow separately", function()
                local dataflow_id, create_err = test_client:create_workflow({
                    {
                        type = consts.COMMAND_TYPES.CREATE_NODE,
                        payload = {
                            node_id = "async-node",
                            node_type = "func"
                        }
                    }
                })
                test.is_nil(create_err)

                local start_id, start_err = test_client:start(dataflow_id)
                test.is_nil(start_err)
                test.eq(start_id, dataflow_id)

                local activation_call = captured_calls.activation_request[1]
                test.eq(activation_call.dataflow_id, dataflow_id)
                test.eq(activation_call.launch_args.dataflow_id, dataflow_id)
                test.eq(#captured_calls.process_spawn, 0)
            end)

            it("should preserve error field on success result for partial-success workflows", function()
                mock_deps.funcs.new = function()
                    local executor = {}
                    function executor:with_actor(actor: any)
                        return self
                    end
                    function executor:with_scope(_scope: any) return self end
                    function executor:call()
                            return {
                                success = true,
                                dataflow_id = "partial-workflow",
                                error = "Node execution failed"
                            }, nil
                    end
                    return executor
                end

                local result, err = test_client:execute("partial-workflow")

                -- success=true takes precedence; error field is informational
                test.not_nil(result, "result returned on partial success")
                test.eq(result.success, true, "success flag honored")
                test.eq(result.error, "Node execution failed", "error preserved in result")
                test.is_nil(err, "no structured error when success=true")
            end)

            it("BC_REGRESSION_C1_client_execute_returns_result_with_failure_marker", function()
                local _, setup_err = funcs.call("app.await_authority:setup")
                test.is_nil(setup_err)

                local real_client, client_err = client.new()
                test.is_nil(client_err)
                test.not_nil(real_client)

                local node_id = uuid.v7()
                local input_data_id = uuid.v7()
                local node_input_id = uuid.v7()

                local dataflow_id, create_err = (real_client :: any):create_workflow({
                    {
                        type = consts.COMMAND_TYPES.CREATE_NODE,
                        payload = {
                            node_id = node_id,
                            node_type = "userspace.dataflow.node.func:node",
                            status = consts.STATUS.PENDING,
                            config = {
                                func_id = "userspace.dataflow.node:nonexistent_func",
                                data_targets = {
                                    {
                                        data_type = consts.DATA_TYPE.WORKFLOW_OUTPUT,
                                        key = "result",
                                        content_type = consts.CONTENT_TYPE.JSON
                                    }
                                }
                            }
                        }
                    },
                    {
                        type = consts.COMMAND_TYPES.CREATE_DATA,
                        payload = {
                            data_id = input_data_id,
                            data_type = consts.DATA_TYPE.WORKFLOW_INPUT,
                            content = { message = "bc regression" },
                            content_type = consts.CONTENT_TYPE.JSON
                        }
                    },
                    {
                        type = consts.COMMAND_TYPES.CREATE_DATA,
                        payload = {
                            data_id = node_input_id,
                            data_type = consts.DATA_TYPE.NODE_INPUT,
                            node_id = node_id,
                            key = input_data_id,
                            discriminator = "default",
                            content = "",
                            content_type = consts.CONTENT_TYPE.REFERENCE
                        }
                    }
                }, { metadata = { title = "BC C1 execute failure contract" } })
                test.is_nil(create_err)
                test.not_nil(dataflow_id)

                local result, err = (real_client :: any):execute(dataflow_id :: string)

                -- execute returns both values on failure: result table AND
                -- a structured error, so callers can use either `if err then`
                -- or `if not result.success then`.
                test.not_nil(result, "result table always returned")
                test.not_nil(err, "error always surfaced on failure")
                test.eq(result.success, false, "result.success is false")
                test.eq(type(result.error), "string", "result.error is a non-empty string")
                test.is_true(#result.error > 0)
            end)
        end)
    end)
end

return test.run_cases(define_tests)
