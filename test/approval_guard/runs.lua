local ctx = require("ctx")
local client = require("client")
local compiler = require("compiler")
local flow = require("flow")

local AGENT = "userspace.dataflow.node.agent.stub:recovery_test_agent"
local PASS = "userspace.dataflow.node.func:test_func"

type Spec = {
    step: string,
    target: string?,
    scenario: string,
    context: {[string]: any}?,
    execute: boolean?,
    hold_ms: number?,
    metadata: {[string]: any}?,
}

local M = {}

local function step_context(spec: Spec): {[string]: any}
    local context: {[string]: any} = { scenario = spec.scenario }
    for key, value in pairs(spec.context or {}) do context[key] = value end
    return context
end

-- One flow whose single step calls spec.target in the way spec.step names.
local function commands_of(spec: Spec): any
    local context = step_context(spec)
    local target = spec.target or ""
    local builder: any = flow.create():with_input({
        scenario_id = spec.scenario, mode = spec.step == "exit" and "multiple_finish_then_retry" or "single_tool_then_final",
        items = { "one" }, target = target,
    })
    if spec.step == "func" then
        builder:func(target, { context = context })
    elseif spec.step == "retry" then
        builder:func(target, { context = context, retry_policy = { maximum_attempts = 3, initial_interval = "10ms" } })
    elseif spec.step == "after" then
        builder:to("first"):func(PASS):as("first"):to("last", "passed")
            :func(target, { context = context, inputs = { required = { "passed" } } }):as("last")
    elseif spec.step == "restart" then
        -- The second step holds the run open for the restart, and the third waits
        -- for it. Its refusal is routed to the output, so the run completes.
        builder:to("first"):func(PASS):as("first"):to("hold", "passed")
            :func("app.approval_guard:hold", { context = { hold_ms = spec.hold_ms or 10 },
                inputs = { required = { "passed" } } }):as("hold"):to("last", "held")
            :func(target, { context = context, inputs = { required = { "held" } } }):as("last")
            :to("@success"):error_to("@success")
    elseif spec.step == "nested" then
        builder:func("app.approval_guard:start_nested", { context = context })
    elseif spec.step == "cycle" then
        builder:cycle({ func_id = target, max_iterations = 1 })
    elseif spec.step == "item" or spec.step == "reduction" then
        builder:parallel({ source_array_key = "items", on_error = "fail_fast",
            template = flow.template():func(PASS):to("@success") })
    elseif spec.step == "agent" then
        builder:agent(AGENT, { arena = { prompt = "Use the tool.", max_iterations = 3, tool_calling = "auto",
            tools = { target }, context = context } })
    elseif spec.step == "exit" then
        builder:agent(AGENT, { arena = { prompt = "Finish.", max_iterations = 2, tool_calling = "any",
            exit_schema = { type = "object", properties = { answer = { type = "string" } }, required = { "answer" } },
            exit_func_id = target, tools = { "userspace.dataflow.node.agent.stub:recovery_tool" }, context = context } })
    end
    if spec.step ~= "restart" then builder:to("@success"):error_to("@fail") end

    local compiled, compile_err = compiler.compile(builder.operations, {})
    if compile_err then error(compile_err) end
    for _, command in ipairs((compiled :: any).commands) do
        local config = command.payload.config
        if type(config) == "table" and config.source_array_key then
            if spec.step == "item" then
                config.item_steps = { { type = "map", func_id = target, context = context } }
            else
                config.filter, config.unwrap = nil, nil
                config.reduction_extract = "successes"
                config.reduction_steps = { { type = "aggregate", func_id = target, context = context } }
            end
        elseif type(config) == "table" and config.func_id == target and spec.step == "cycle" then
            config.context = context
        end
    end
    return (compiled :: any).commands
end

function M.run(spec: Spec)
    local c = assert(client.new()) :: any
    local id, create_err = c:create_workflow(commands_of(spec), { metadata = spec.metadata or { title = spec.step } })
    if create_err then error(create_err) end
    if spec.execute == false then return { dataflow_id = id } end
    local result, run_err = c:execute(id)
    return { dataflow_id = id, success = type(result) == "table" and result.success == true,
        data = type(result) == "table" and result.data or nil,
        error = run_err and tostring(run_err) or nil,
        details = type(result) == "table" and result.error_details or nil }
end

function M.nested(input: any)
    local result = M.run({ step = "func", target = input.target, scenario = ctx.get("scenario") :: string })
    if not result.success then return nil, result.error end
    return result.data
end

return M
