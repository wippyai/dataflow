local test = require("test")
local uuid = require("uuid")
local time = require("time")
local json = require("json")
local client = require("client")
local commit = require("commit")
local consts = require("consts")
local data_reader = require("data_reader")
local node_reader = require("node_reader")
local workflow_state = require("workflow_state")
local agent_consts = require("agent_consts")
local helpers = require("recovery_helpers")

local STUB = "userspace.dataflow.node.agent.stub:"
local AGENT_NODE = "userspace.dataflow.node.agent:node"
local REASON = "The model has no ready replica"

local function rows(id, kind, node_id)
    local reader = data_reader.with_dataflow(id):with_data_types(kind)
    if node_id then reader = reader:with_nodes(node_id) end
    local found, err = reader:all()
    test.is_nil(err)
    return found or {}
end

local function decode(value)
    if type(value) == "string" then return json.decode(value) end
    return value
end

local function create(scenario, declaration, metadata)
    scenario.scenario_id = uuid.v7()
    local node_id, input_id = uuid.v7(), uuid.v7()
    local config = {
        agent = STUB .. "recovery_test_agent",
        show_tool_calls = false,
        arena = {
            prompt = "Run the scenario.", max_iterations = 5, tool_calling = "auto",
            tools = { STUB .. "recovery_tool" },
        },
        data_targets = { { data_type = consts.DATA_TYPE.WORKFLOW_OUTPUT, key = "result",
            content_type = consts.CONTENT_TYPE.TEXT } },
        error_targets = { { data_type = consts.DATA_TYPE.WORKFLOW_OUTPUT, key = "error" } },
    }
    for key, value in pairs(declaration or {}) do config[key] = value end
    local c = client.new()
    local id, err = c:create_workflow({
        { type = consts.COMMAND_TYPES.CREATE_NODE, payload = { node_id = node_id, node_type = AGENT_NODE,
            status = consts.STATUS.PENDING, config = config, metadata = metadata } },
        { type = consts.COMMAND_TYPES.CREATE_DATA, payload = { data_id = input_id,
            data_type = consts.DATA_TYPE.WORKFLOW_INPUT, content = scenario, content_type = consts.CONTENT_TYPE.JSON } },
        { type = consts.COMMAND_TYPES.CREATE_DATA, payload = { data_id = uuid.v7(),
            data_type = consts.DATA_TYPE.NODE_INPUT, node_id = node_id, key = input_id, content = "",
            content_type = consts.CONTENT_TYPE.REFERENCE } },
    })
    test.is_nil(err)
    helpers.reset_metrics(scenario.scenario_id)
    return c, id, node_id, scenario.scenario_id
end

local function wait_until_finished(c, id)
    local deadline = time.now():add(20 * time.SECOND)
    while time.now():before(deadline) do
        local status = c:get_status(id)
        if status == consts.STATUS.COMPLETED_SUCCESS or status == consts.STATUS.COMPLETED_FAILURE then return status end
        time.sleep("10ms")
    end
    error("the workflow does not finish")
end

local function finish(c, id)
    c:execute(id)
    return wait_until_finished(c, id)
end

local function only_output(id, key)
    local output = rows(id, consts.DATA_TYPE.WORKFLOW_OUTPUT)
    test.eq(#output, 1)
    test.eq(output[1].key, key)
    return output[1].content
end

local function node_of(id, node_id)
    return node_reader.with_dataflow(id):with_nodes(node_id):one()
end

-- The distinct timer waits of a node, by yield id.
local function waits(id, node_id)
    local found, count = {}, 0
    for _, row in ipairs(rows(id, consts.DATA_TYPE.NODE_YIELD, node_id)) do
        local content = decode(row.content)
        if content.yield_context.wait_for_timer then
            test.is_nil(found[content.yield_id], "each wait has its own id")
            found[content.yield_id] = content.yield_context.timeout_deadline
            count = count + 1
        end
    end
    return count, found
end

local function calls(scenario_id)
    return helpers.get_metrics(scenario_id).llm_calls
end

local function define_tests()
    describe("Agent provider pause", function()
        it("waits durably through two refusals and then answers", function()
            local c, id, node_id, scenario_id = create({ mode = "text_final", refusal = { calls = { 1, 2 } } },
                { retry_policy = { initial_interval = "30ms", maximum_attempts = 5 } })
            test.eq(finish(c, id), consts.STATUS.COMPLETED_SUCCESS)
            test.eq(only_output(id, "result"), "final:text_final:" .. scenario_id .. ":0")
            test.eq(calls(scenario_id), 3)
            test.eq((waits(id, node_id)), 2)
            test.eq(#rows(id, agent_consts.DATA_TYPE.AGENT_ERROR, node_id), 0, "a passing refusal is no failure")
            test.is_false(node_of(id, node_id).metadata.func_retry)
        end)

        it("ends at the deadline with the provider's reason and the waited time", function()
            local c, id, node_id, scenario_id = create({ mode = "text_final", refusal = { always = true } }, {
                retry_policy = { initial_interval = "200ms", maximum_interval = "400ms", maximum_attempts = 0 },
                schedule_to_close_timeout = "2s",
            })
            local started = time.now()
            finish(c, id)
            test.is_true(time.now():sub(started):milliseconds() < 10000, "the window bounds the wait")
            local failure = decode(only_output(id, "error"))
            test.eq(failure.code, agent_consts.ERROR.AGENT_EXEC_FAILED)
            test.is_true(failure.attempts > 2)
            test.eq(failure.attempts, calls(scenario_id))
            test.contains(failure.message, REASON)
            local attempts, seconds = failure.message:match("%((%d+) attempts in (%d+) seconds%)$")
            test.eq(tonumber(attempts), failure.attempts)
            test.is_true(tonumber(seconds) >= 1)
            test.eq(failure.cause.kind, errors.UNAVAILABLE)
            test.eq(failure.last_error.details.status_code, 503)
            test.eq(#rows(id, agent_consts.DATA_TYPE.AGENT_ERROR, node_id), 1)
        end)

        for _, case in ipairs({
            { name = "a wait that ends after the window", in_flight = false },
            { name = "an attempt interrupted at the end of the window", in_flight = true },
        }) do
            it("records the failed step and ends the agent on " .. case.name, function()
                local now = math.floor(time.now():unix_nano() / time.MILLISECOND)
                local past = time.unix(0, (now - 3000) * time.MILLISECOND)
                local c, id, node_id, scenario_id = create({ mode = "text_final" }, {
                    active_traits = { STUB .. "lifecycle_test_trait" },
                    retry_policy = { initial_interval = "10ms", maximum_attempts = 0 },
                    schedule_to_close_timeout = "2s",
                }, { func_retry = { attempt = 3, step = 1, first_attempt_at = now - 5000, in_flight = case.in_flight,
                    wait_until = not case.in_flight and past:format(time.RFC3339NANO) or nil,
                    last_error = { kind = errors.UNAVAILABLE, retryable = true, message = REASON,
                        details = { code = "no_replica" } } } })
                helpers.reset_metrics(id)
                finish(c, id)
                local failure = decode(only_output(id, "error"))
                test.eq(failure.code, agent_consts.ERROR.AGENT_EXEC_FAILED)
                test.eq(failure.attempts, 3)
                test.contains(failure.message, "(3 attempts in ")
                local recorded = rows(id, agent_consts.DATA_TYPE.AGENT_ERROR, node_id)
                test.eq(#recorded, 1, "the failed step is recorded")
                test.eq(recorded[1].key, "1_error")
                test.eq(recorded[1].metadata.iteration, 1)
                test.eq(recorded[1].metadata.error_kind, errors.UNAVAILABLE)
                test.is_true(recorded[1].metadata.retryable)
                test.eq(decode(recorded[1].content).message, failure.cause.message)
                if not case.in_flight then
                    test.eq(failure.cause.message, REASON)
                    test.eq(recorded[1].metadata.code, "no_replica")
                end
                test.eq(calls(scenario_id), 0, "no attempt starts after the window")
                local hooks = helpers.get_metrics(id)
                test.eq(hooks.lifecycle_deactivate, 1, "the agent ends once")
                test.eq(hooks.lifecycle_activate, 0, "the refused attempt activated the agent")
                test.is_false(node_of(id, node_id).metadata.func_retry)
            end)
        end

        for _, case in ipairs({
            { name = "a wrong key", kind = errors.PERMISSION_DENIED, retryable = false },
            { name = "an unknown model", kind = errors.NOT_FOUND, retryable = false },
            { name = "an unavailable provider that asks for no retry", kind = errors.UNAVAILABLE, retryable = false },
            { name = "a retryable error of another kind", kind = errors.INTERNAL, retryable = true },
        }) do
            it("fails at once on " .. case.name, function()
                local c, id, node_id, scenario_id = create({ mode = "text_final", refusal = { always = true,
                    kind = case.kind, retryable = case.retryable, message = "Refused" } },
                    { retry_policy = { initial_interval = "10ms" } })
                finish(c, id)
                local failure = decode(only_output(id, "error"))
                test.eq(failure.message, "Refused")
                test.eq(failure.cause.kind, case.kind)
                test.eq(failure.attempts, 1)
                test.eq(calls(scenario_id), 1)
                test.eq((waits(id, node_id)), 0)
            end)
        end

        it("holds no process while it waits and resumes from the database at its deadline", function()
            local c, id, node_id, scenario_id = create({ mode = "text_final", refusal = { calls = { 1 } } },
                { retry_policy = { initial_interval = "2s" } })
            local result, err = c:execute(id)
            test.is_nil(err)
            test.is_true(result.passivated, "expected passivation: " .. json.encode(result))
            local pid = process.registry.lookup("dataflow." .. id)
            test.is_nil(pid)
            local node = node_of(id, node_id)
            test.eq(node.status, consts.STATUS.WAITING)
            test.eq(node.metadata.status_message, "The model provider is not available. The step starts again after a wait.")
            local deadline = node.metadata.func_retry.wait_until

            local state = workflow_state.new(id)
            test.is_nil(select(2, state:load_state()))
            test.is_nil(select(2, state:recover()))
            local snapshot = state:get_scheduler_snapshot()
            test.is_nil(next(snapshot.active_processes))
            test.eq(snapshot.active_yields[node_id].timeout_deadline, deadline)
            test.eq(calls(scenario_id), 1)

            test.eq(wait_until_finished(c, id), consts.STATUS.COMPLETED_SUCCESS)
            test.is_true(time.now():after(time.parse(time.RFC3339NANO, deadline)), "the original deadline holds")
            test.eq(calls(scenario_id), 2)
        end)

        for kind, status in pairs({
            [errors.UNAVAILABLE] = "The model provider is not available. The step starts again after a wait.",
            [errors.RATE_LIMITED] = "The model provider limits the number of requests. The step starts again after a wait.",
            [errors.TIMEOUT] = "The model provider did not answer in time. The step starts again after a wait.",
        }) do
            it("shows a plain status while it waits on " .. kind .. " and drops it after", function()
                local c, id, node_id = create({ mode = "text_final", refusal = { calls = { 1 }, kind = kind,
                    message = "key placeholder-key refused, body {\"messages\":[\"private text\"]}" } },
                    { retry_policy = { initial_interval = "500ms" } })
                local result = c:execute(id)
                test.is_true(result.passivated)
                test.eq(node_of(id, node_id).metadata.status_message, status)
                test.eq(wait_until_finished(c, id), consts.STATUS.COMPLETED_SUCCESS)
                local finished = node_of(id, node_id).metadata.status_message
                test.is_true(type(finished) == "string" and finished ~= "" and not finished:find("provider", 1, true))
            end)
        end

        it("shows progress while the next attempt runs", function()
            local c, id, node_id = create({ mode = "thinking_rounds", rounds = 0, refusal = { calls = { 1 } },
                slow_request = 2, slow_ms = 1500 }, { retry_policy = { initial_interval = "100ms" } })
            c:execute(id)
            local deadline = time.now():add(5 * time.SECOND)
            local record = node_of(id, node_id).metadata.func_retry
            while not (record and record.in_flight) and time.now():before(deadline) do
                time.sleep("20ms")
                record = node_of(id, node_id).metadata.func_retry
            end
            test.is_true(record.in_flight)
            local running = node_of(id, node_id).metadata.status_message
            test.is_true(type(running) == "string" and not running:find("provider", 1, true))
            test.eq(wait_until_finished(c, id), consts.STATUS.COMPLETED_SUCCESS)
        end)

        it("counts an attempt interrupted by a restart", function()
            local now = time.now():unix_nano() / time.MILLISECOND
            local c, id, node_id, scenario_id = create({ mode = "text_final" },
                { retry_policy = { initial_interval = "10ms", maximum_attempts = 3 } },
                { func_retry = { attempt = 2, step = 1, first_attempt_at = now, in_flight = true } })
            test.eq(finish(c, id), consts.STATUS.COMPLETED_SUCCESS)
            local count, found = waits(id, node_id)
            test.eq(count, 1)
            test.not_nil(found[node_id .. ":retry:1:2"])
            test.eq(calls(scenario_id), 1)
        end)

        it("fails on a stored retry state it cannot read", function()
            local c, id, node_id, scenario_id = create({ mode = "text_final" }, { retry_policy = {} },
                { func_retry = { attempt = "two" } })
            finish(c, id)
            test.eq(decode(only_output(id, "error")).code, "INVALID_RETRY_STATE")
            test.is_false(node_of(id, node_id).metadata.func_retry)
            test.eq(calls(scenario_id), 0)
        end)

        it("keeps the tool results committed before the pause", function()
            local c, id, node_id, scenario_id = create({ mode = "single_tool_then_final", refusal = { calls = { 2, 3 } } },
                { retry_policy = { initial_interval = "30ms", maximum_attempts = 5 } })
            test.eq(finish(c, id), consts.STATUS.COMPLETED_SUCCESS)
            test.eq(only_output(id, "result"), "final:single_tool_then_final:" .. scenario_id .. ":1")
            test.eq(helpers.get_metrics(scenario_id).tool_attempts, 1)
            test.eq(#rows(id, agent_consts.DATA_TYPE.AGENT_ACTION, node_id), 2)
            test.eq((waits(id, node_id)), 2)
        end)

        it("waits its own time for each step that is refused", function()
            local c, id, node_id, scenario_id = create({ mode = "two_tool_turns", refusal = { calls = { 1, 3, 5 } } },
                { retry_policy = { initial_interval = "100ms", maximum_attempts = 2 } })
            test.eq(finish(c, id), consts.STATUS.COMPLETED_SUCCESS)
            test.eq(calls(scenario_id), 6)
            test.eq(helpers.get_metrics(scenario_id).tool_attempts, 2)
            local count, found = waits(id, node_id)
            test.eq(count, 3)
            for step = 1, 3 do
                test.not_nil(found[node_id .. ":retry:" .. step .. ":1"], "step " .. step)
            end
            test.eq(#rows(id, consts.DATA_TYPE.NODE_YIELD_RESULT, node_id) >= 3, true)
        end)

        it("carries a delegated agent of the run over the pause", function()
            local child_id = uuid.v7()
            helpers.reset_metrics(child_id)
            local c, id, node_id = create({ mode = "thinking_rounds", rounds = 1, delegate_at = 1,
                delegate_to = STUB .. "recovery_test_agent",
                delegate_input = { scenario_id = child_id, mode = "text_final", refusal = { calls = { 1 } } } }, {
                retry_policy = { initial_interval = "50ms" },
                arena = { prompt = "Run the scenario.", max_iterations = 5, tool_calling = "auto",
                    tools = { STUB .. "recovery_tool", STUB .. "recovery_control_tool" } },
            })
            test.eq(finish(c, id), consts.STATUS.COMPLETED_SUCCESS)
            local children = node_reader.with_dataflow(id):with_parent_nodes(node_id):all()
            test.eq(#children, 1)
            test.eq(children[1].status, consts.STATUS.COMPLETED_SUCCESS)
            test.eq((waits(id, children[1].node_id)), 1)
        end)

        it("answers a caller without a declaration as a single attempt", function()
            local c, id, node_id, scenario_id = create({ mode = "text_final", refusal = { always = true } },
                { error_targets = {} })
            local result, err = c:execute(id)
            test.contains(tostring(err), REASON)
            test.is_true(tostring(err):find("attempts", 1, true) == nil)
            test.is_nil(result and result.pending or nil)
            test.eq(c:get_status(id), consts.STATUS.COMPLETED_FAILURE)
            test.eq(calls(scenario_id), 1)
            test.eq((waits(id, node_id)), 0)
            test.is_nil(node_of(id, node_id).metadata.func_retry)
        end)

        it("rejects a per-attempt timeout and a window without a policy", function()
            local c = client.new()
            for field, declaration in pairs({
                start_to_close_timeout = { retry_policy = {}, start_to_close_timeout = "1s" },
                schedule_to_close_timeout = { schedule_to_close_timeout = "1s" },
                initial_interval = { retry_policy = { initial_interval = "never" } },
            }) do
                declaration.agent = STUB .. "recovery_test_agent"
                declaration.arena = { prompt = "Run." }
                local _, err = c:create_workflow({ { type = consts.COMMAND_TYPES.CREATE_NODE,
                    payload = { node_id = uuid.v7(), node_type = AGENT_NODE, config = declaration } } })
                test.not_nil(err)
                test.contains(tostring(err), field)
            end
        end)
    end)
end

return test.run_cases(define_tests)
