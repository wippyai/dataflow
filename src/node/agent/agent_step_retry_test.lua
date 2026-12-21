local test = require("test")
local agent_node = require("agent_node")
local node_sdk = require("node_sdk")
local agent_context = require("agent_context")
local prompt_builder = require("prompt_builder")
local agent_consts = require("agent_consts")
local json = require("json")

local function run_step_retry_case(opts)
    local step_calls = 0
    local waits = {}
    local error_records = {}
    local lifecycle_calls = 0

    local instance = {
        id = "test_agent",
        model = "test_model",
        bindings = {
            before_step = {
                {
                    id = "probe_before_step",
                    handler = function()
                        lifecycle_calls = lifecycle_calls + 1
                        return {}
                    end,
                }
            }
        },
        step = function(_, prompt, step_options)
            step_calls = step_calls + 1
            return opts.on_step(step_calls, prompt, step_options)
        end,
    }
    if opts.no_bindings then
        instance.bindings = nil
    end

    local config = {
        agent = instance.id,
        model = instance.model,
        arena = {
            tool_calling = "auto",
            max_iterations = opts.max_iterations or 1,
            step_retry = opts.step_retry,
        },
    }

    local query = {}
    query.with_nodes = function(self) return self end
    query.with_data_types = function(self) return self end
    query.with_data_keys = function(self) return self end
    query.order_by = function(self) return self end
    query.all = function() return {} end
    query.one = function() return nil end

    local n = node_sdk.new({
        node_id = "test_node",
        dataflow_id = "test_workflow",
        node = { config = config, metadata = {} },
    }, {
        commit = {
            execute = function(_, _, _) return {} end,
            submit = function(_, _, _) return {} end,
        },
        data_reader = { with_dataflow = function() return query end },
        process = {
            listen = function()
                return { receive = function() return { response_data = {} }, true end }
            end,
            send = function() return true end,
        },
    } :: any) :: any

    local original_persist = n.persist_data
    n.persist_data = function(self, kind, value, options)
        if kind == agent_consts.DATA_TYPE.AGENT_ERROR then
            error_records[#error_records + 1] = { kind = kind, value = value, options = options }
        end
        return original_persist(self, kind, value, options)
    end
    n.inputs = function() return {} end

    local ctx = {
        current_model = instance.model,
        current_agent_id = instance.id,
        configure_delegate_tools = function() end,
        load_agent = function() return instance end,
        get_current_agent = function() return instance end,
        get_config = function() return { current_agent_id = instance.id, current_model = instance.model } end,
    }

    local prompt_builds = 0
    local builder = {}
    for _, method in ipairs({ "with_arena_config", "with_initial_input", "with_pending_history" }) do
        builder[method] = function(self) return self end
    end
    builder.build_prompt = function()
        prompt_builds = prompt_builds + 1
        return {
            get_messages = function() return { { role = "user" } } end,
            add_system = function() end,
            add_developer = function() end,
        }
    end

    local saved_node, saved_ctx, saved_builder = node_sdk.new, agent_context.new, prompt_builder.new
    local saved_wait = agent_node._deps and agent_node._deps.wait
    node_sdk.new = function() return n end
    agent_context.new = function() return ctx end
    prompt_builder.new = function() return builder end
    if agent_node._deps then
        agent_node._deps.wait = function(delay_ms)
            waits[#waits + 1] = delay_ms
            if opts.cancel_on_wait and #waits == opts.cancel_on_wait then
                return false
            end
            return true
        end
    end

    local ok, result = pcall(agent_node.run, {})

    node_sdk.new, agent_context.new, prompt_builder.new = saved_node, saved_ctx, saved_builder
    if agent_node._deps then
        agent_node._deps.wait = saved_wait
    end

    test.is_true(ok, tostring(result))
    local encoded, encode_err = json.encode(result)
    test.is_nil(encode_err)
    return json.decode(encoded), {
        step_calls = step_calls,
        waits = waits,
        error_records = error_records,
        lifecycle_calls = lifecycle_calls,
        prompt_builds = prompt_builds,
    }
end

local function define_tests()
    describe("Agent step transient provider retries", function()
        it("retries temporary HTTP 503 failures with exponential backoff and completes without agent.error rows", function()
            local stored, stats = run_step_retry_case({
                no_bindings = true,
                step_retry = {
                    initial_interval = 250,
                    backoff_coefficient = 2,
                    maximum_interval = 1000,
                    maximum_attempts = 3,
                },
                on_step = function(attempt)
                    if attempt < 3 then
                        return nil, errors.new({
                            kind = errors.UNAVAILABLE,
                            retryable = true,
                            message = "no ready replica",
                            details = { error_type = "server_error", status_code = 503, provider = "test_provider" },
                        })
                    end
                    return {
                        result = "Completed after provider recovery",
                        finish_reason = "stop",
                        tokens = { prompt_tokens = 10, completion_tokens = 5, total_tokens = 15 },
                        metadata = {},
                    }, nil
                end,
            })

            test.is_true(stored.success)
            test.eq(stats.step_calls, 3)
            test.eq(stats.prompt_builds, 1)
            test.eq(#stats.waits, 2)
            test.eq(stats.waits[1], 250)
            test.eq(stats.waits[2], 500)
            test.eq(#stats.error_records, 0)
        end)

        for _, case in ipairs({
            {
                name = "HTTP 503 unavailable",
                kind = errors.UNAVAILABLE,
                message = "no ready replica",
                details = { error_type = "server_error", status_code = 503 },
                expected_prefix = "Model provider remained temporarily unavailable after 3 attempts: no ready replica",
            },
            {
                name = "HTTP 429 rate limit",
                kind = errors.RATE_LIMITED,
                message = "rate limit exceeded",
                details = { error_type = "rate_limit_exceeded", status_code = 429 },
                expected_prefix = "Model provider rate limit persisted after 3 attempts: rate limit exceeded",
            },
            {
                name = "provider timeout",
                kind = errors.TIMEOUT,
                message = "request timed out",
                details = { error_type = "timeout_error" },
                expected_prefix = "Model provider timed out after 3 attempts: request timed out",
            },
        }) do
            it("fails plainly when retries are exhausted on " .. case.name, function()
                local stored, stats = run_step_retry_case({
                    no_bindings = true,
                    step_retry = {
                        initial_interval = 100,
                        backoff_coefficient = 2,
                        maximum_interval = 500,
                        maximum_attempts = 3,
                    },
                    on_step = function()
                        return nil, errors.new({
                            kind = case.kind,
                            retryable = true,
                            message = case.message,
                            details = case.details,
                        })
                    end,
                })

                test.is_false(stored.success)
                test.eq(stats.step_calls, 3)
                test.eq(#stats.waits, 2)
                test.eq(stats.waits[1], 100)
                test.eq(stats.waits[2], 200)
                test.eq(#stats.error_records, 1)
                test.eq(stats.error_records[1].value.message, case.expected_prefix)
                test.eq(stats.error_records[1].options.metadata.attempts, 3)
                test.eq(stats.error_records[1].options.metadata.error_kind, case.kind)
                test.is_true(stats.error_records[1].options.metadata.retryable)

                test.eq(stored.error.code, agent_consts.ERROR.AGENT_EXEC_FAILED)
                test.eq(stored.error.message, case.expected_prefix)
                test.eq(stored.message, case.expected_prefix)
                test.eq(stored.error.attempts, 3)
                test.eq(stored.error.cause.kind, case.kind)
                test.is_true(stored.error.cause.retryable)
                test.eq(stored.error.cause.message, case.message)
                test.eq(stored.error.last_error.kind, case.kind)
                test.eq(stored.error.last_error.message, case.message)
                if case.details.status_code then
                    test.eq(stored.error.cause.details.status_code, case.details.status_code)
                end
            end)
        end

        for _, case in ipairs({
            {
                name = "permanent authentication error",
                err = errors.new({ kind = errors.PERMISSION_DENIED, retryable = false, message = "invalid api key" }),
                expected_message = "invalid api key",
            },
            {
                name = "unknown retryability native error",
                err = errors.new({ kind = errors.UNAVAILABLE, message = "no ready replica" }),
                expected_message = "no ready replica",
            },
            {
                name = "plain string error containing HTTP 503 text",
                err = "HTTP 503: no ready replica",
                expected_message = "HTTP 503: no ready replica",
            },
            {
                name = "canceled error",
                err = errors.new({ kind = errors.CANCELED, retryable = true, message = "call canceled" }),
                expected_message = "call canceled",
            },
            {
                name = "non-provider internal error marked retryable",
                err = errors.new({ kind = errors.INTERNAL, retryable = true, message = "bug" }),
                expected_message = "bug",
            },
        }) do
            it("does not retry " .. case.name, function()
                local stored, stats = run_step_retry_case({
                    no_bindings = true,
                    step_retry = {
                        initial_interval = 100,
                        maximum_attempts = 3,
                    },
                    on_step = function()
                        return nil, case.err
                    end,
                })

                test.is_false(stored.success)
                test.eq(stats.step_calls, 1)
                test.eq(#stats.waits, 0)
                test.eq(#stats.error_records, 1)
                test.eq(stats.error_records[1].options.metadata.attempts, 1)
                test.eq(stored.error.code, agent_consts.ERROR.AGENT_EXEC_FAILED)
                test.eq(stored.error.message, case.expected_message)
                test.eq(stored.message, case.expected_message)
                test.eq(stored.error.attempts, 1)
            end)
        end

        it("stops retrying immediately when canceled during backoff", function()
            local stored, stats = run_step_retry_case({
                no_bindings = true,
                step_retry = {
                    initial_interval = 100,
                    maximum_attempts = 4,
                },
                cancel_on_wait = 1,
                on_step = function()
                    return nil, errors.new({
                        kind = errors.UNAVAILABLE,
                        retryable = true,
                        message = "no ready replica",
                        details = { error_type = "server_error", status_code = 503 },
                    })
                end,
            })

            test.is_false(stored.success)
            test.eq(stats.step_calls, 1)
            test.eq(#stats.waits, 1)
            test.eq(stored.error.attempts, 1)
            test.eq(stored.error.cause.kind, errors.CANCELED)
            test.is_false(stored.error.cause.retryable)
            test.contains(stored.error.message, "canceled")
            test.contains(stored.error.message, "no ready replica")
            test.eq(stored.error.last_error.kind, errors.UNAVAILABLE)
        end)

        it("rejects invalid arena.step_retry config before executing the agent", function()
            local stored, stats = run_step_retry_case({
                no_bindings = true,
                step_retry = { maximum_attempts = 0 },
                on_step = function()
                    return { result = "should not run" }, nil
                end,
            })

            test.is_false(stored.success)
            test.eq(stats.step_calls, 0)
            test.eq(stored.error.code, agent_consts.ERROR.INVALID_CONFIG)
            test.contains(stored.error.message, "maximum_attempts")
        end)
    end)
end

return test.run_cases(define_tests)
