local test = require("test")
local uuid = require("uuid")
local logger = require("logger")
local client = require("client")
local consts = require("consts")
local node_reader = require("node_reader")
local commit = require("commit")
local json = require("json")
local events = require("events")
local channel = require("channel")
local time = require("time")

local LEVEL_WARN, LEVEL_ERROR = 1, 2
local PRIVATE_DETAIL = "private-error-detail"

local function next_entry(entries: any, deadline: any, what: string): any
    local selected = channel.select({ entries:case_receive(), deadline:case_receive() })
    if selected.channel ~= entries then error(what .. " does not reach the log stream") end
    return selected.value.data
end

-- Opens the runtime's log stream at a marker, so records of earlier work stay out.
local function open_log(): any
    local subscription, subscription_err = events.subscribe("logs", "logs.entry")
    test.is_nil(subscription_err)
    local entries = (subscription :: any):channel()
    local opened = "failure log opens " .. uuid.v7()
    logger:info(opened)
    local deadline = time.after("5s")
    while next_entry(entries, deadline, "opening marker").entry.message ~= opened do end
    return { subscription = subscription, entries = entries }
end

-- The records since open_log. The stream keeps emission order, so the closing
-- marker follows every record a finished workflow has written.
local function close_log(log: any): { any }
    local closed = "failure log closes " .. uuid.v7()
    logger:info(closed)
    local records: { any } = {}
    local deadline = time.after("5s")
    while true do
        local record = next_entry(log.entries, deadline, "closing marker")
        if record.entry.message == closed then break end
        records[#records + 1] = record
    end
    log.subscription:close()
    return records
end

local function fields_of(record: any): any
    local fields = {}
    for _, field in ipairs(record.fields) do
        fields[field.key] = field.string
    end
    return fields
end

-- A record's fields are exactly these strings (aside from the runtime's pid and
-- location metadata), so no structured value whose content the stream does not
-- carry can hide in it.
local function check_record(record: any, level: integer, expected: any)
    test.eq(record.entry.level, level)
    local payload_fields = {}
    for _, field in ipairs(record.fields) do
        test.eq(field.type, "string", field.key)
        if field.key ~= "pid" and field.key ~= "location" then
            payload_fields[#payload_fields + 1] = field
        end
    end
    test.eq(#payload_fields, #expected)
    local fields = fields_of(record)
    for _, pair in ipairs(expected) do test.eq(fields[pair[1]], pair[2], pair[1]) end
end

local function check_failure_records(log: any, expected: any)
    local node_failures, workflow_failures = {}, {}
    for _, record in ipairs(close_log(log)) do
        local fields = fields_of(record)
        local text = json.encode(record)
        test.is_nil(string.find(text, PRIVATE_DETAIL, 1, true), "a private error detail reaches the log: " .. record.entry.message)
        if fields.dataflow_id == expected.dataflow_id and record.entry.level >= LEVEL_WARN then
            if fields.node_id == expected.node_id then
                node_failures[#node_failures + 1] = record
            elseif fields.node_id == nil then
                workflow_failures[#workflow_failures + 1] = record
            end
        end
    end
    test.eq(#node_failures, 1, "failure records of the node")
    check_record(node_failures[1], LEVEL_WARN, {
        { "dataflow_id", expected.dataflow_id }, { "node_id", expected.node_id },
        { "node_type", expected.node_type }, { "error_kind", expected.error_kind },
        { "error_message", expected.node_message or "Service unavailable" },
    })
    test.eq(#workflow_failures, expected.workflow_message and 1 or 0, "failure records of the workflow")
    if expected.workflow_message then
        local message = fields_of(workflow_failures[1]).error_message
        test.contains(message, expected.workflow_message)
        check_record(workflow_failures[1], LEVEL_ERROR, {
            { "dataflow_id", expected.dataflow_id }, { "error_kind", "WorkflowFailed" }, { "error_message", message },
        })
    end
end

local function define_tests()
    describe("Failure log reporter", function()
        for _, handled in ipairs({false, true}) do
            it(handled and "logs a handled node failure in a successful workflow" or
                "logs a failed node and an unsuccessful workflow", function()
                local log = open_log()
                local c = test.not_nil(client.new()) :: any
                local node_id = uuid.v7()
                local handler_id = uuid.v7()
                local commands = {
                    { type = consts.COMMAND_TYPES.CREATE_NODE, payload = {
                        node_id = node_id, node_type = "userspace.dataflow.node.func:node",
                        status = consts.STATUS.PENDING,
                        config = {
                            func_id = "userspace.dataflow.node.func:native_error_func",
                            error_targets = handled and {{data_type = consts.DATA_TYPE.NODE_INPUT,
                                node_id = handler_id, key = "default"}} or nil,
                        },
                        metadata = {error_observed = handled},
                    } },
                    { type = consts.COMMAND_TYPES.CREATE_DATA, payload = {
                        data_id = uuid.v7(), data_type = consts.DATA_TYPE.NODE_INPUT,
                        node_id = node_id, key = "default", content = {
                            kind = "Unavailable", message = "Service unavailable",
                            details = { credential = PRIVATE_DETAIL },
                        },
                    } },
                }
                if handled then
                    table.insert(commands, {type = consts.COMMAND_TYPES.CREATE_NODE, payload = {
                        node_id = handler_id, node_type = "userspace.dataflow.node.func:node",
                        status = consts.STATUS.PENDING,
                        config = {func_id = "userspace.dataflow.node.func:test_func",
                            data_targets = {{data_type = consts.DATA_TYPE.WORKFLOW_OUTPUT}}},
                    }})
                end
                local dataflow_id, create_err = c:create_workflow(commands)
                test.is_nil(create_err)
                local result, execute_err = c:execute(dataflow_id)
                if handled then test.is_nil(execute_err) else test.not_nil(execute_err) end
                test.eq(result.success, handled)
                test.eq(c:get_status(dataflow_id), handled and consts.STATUS.COMPLETED_SUCCESS or consts.STATUS.COMPLETED_FAILURE)
                local node = node_reader.with_dataflow(dataflow_id):with_nodes(node_id):one()
                test.eq(node.status, consts.STATUS.COMPLETED_FAILURE)
                check_failure_records(log, { dataflow_id = dataflow_id, node_id = node_id,
                    workflow_message = not handled and "Service unavailable" or nil,
                    node_type = "userspace.dataflow.node.func:node", error_kind = "FUNCTION_EXECUTION_FAILED" })
            end)
        end
        it("logs a failed tool call consumed by a successful agent", function()
            local log = open_log()
            local c = test.not_nil(client.new()) :: any
            local node_id = uuid.v7()
            local dataflow_id, create_err = c:create_workflow({
                {type = consts.COMMAND_TYPES.CREATE_NODE, payload = {
                    node_id = node_id, node_type = "userspace.dataflow.node.agent:node",
                    status = consts.STATUS.PENDING,
                    config = {
                        agent = "userspace.dataflow.node.agent.stub:recovery_test_agent",
                        arena = {prompt = "Run the tool.", max_iterations = 4,
                            tools = {"userspace.dataflow.node.agent.stub:recovery_tool"}},
                        data_targets = {{data_type = consts.DATA_TYPE.WORKFLOW_OUTPUT}},
                    },
                }},
                {type = consts.COMMAND_TYPES.CREATE_DATA, payload = {
                    data_id = uuid.v7(), node_id = node_id, key = "default",
                    data_type = consts.DATA_TYPE.NODE_INPUT,
                    content = {scenario_id = uuid.v7(), mode = "failing_tool_then_final",
                        fail_message = "Service unavailable"},
                }},
            })
            test.is_nil(create_err)
            local result, execute_err = c:execute(dataflow_id)
            test.is_nil(execute_err)
            test.is_true(result.success)
            local nodes = node_reader.with_dataflow(dataflow_id):with_node_types("tool.call"):all()
            test.eq(#nodes, 1)
            test.eq(nodes[1].status, consts.STATUS.COMPLETED_FAILURE)
            local _, replay_err = commit.execute(dataflow_id, uuid.v7(), {
                {type = consts.COMMAND_TYPES.UPDATE_NODE, payload = {
                    node_id = nodes[1].node_id, status = consts.STATUS.COMPLETED_FAILURE,
                }},
            })
            test.is_nil(replay_err)
            check_failure_records(log, {dataflow_id = dataflow_id, node_id = nodes[1].node_id,
                node_type = "tool.call", error_kind = "NodeFailed"})
        end)
        it("logs scalar defaults when structured errors carry no message", function()
            local log = open_log()
            local c = test.not_nil(client.new()) :: any
            local node_id = uuid.v7()
            local dataflow_id, create_err = c:create_workflow({
                {type = consts.COMMAND_TYPES.CREATE_NODE, payload = {
                    node_id = node_id, node_type = "tool.call", status = consts.STATUS.RUNNING,
                }},
            })
            test.is_nil(create_err)
            local _, node_err = commit.execute(dataflow_id, uuid.v7(), {
                {type = consts.COMMAND_TYPES.UPDATE_NODE, payload = {
                    node_id = node_id, status = consts.STATUS.COMPLETED_FAILURE,
                    metadata = {error = {code = "NO_MESSAGE", details = {credential = PRIVATE_DETAIL}}},
                }},
            })
            test.is_nil(node_err)
            local activation, activation_err = commit.request_activation(dataflow_id, {}, {notify = false})
            test.is_nil(activation_err)
            local _, completion_err = commit.execute(dataflow_id, uuid.v7(), {
                {type = consts.COMMAND_TYPES.COMPLETE_WORKFLOW, payload = {
                    activation_generation = activation.generation, status = consts.STATUS.COMPLETED_FAILURE,
                    metadata = {error = json.encode({details = {credential = PRIVATE_DETAIL}})},
                }},
            })
            test.is_nil(completion_err)
            check_failure_records(log, {dataflow_id = dataflow_id, node_id = node_id,
                node_type = "tool.call", error_kind = "NO_MESSAGE",
                node_message = "Node failed", workflow_message = "Workflow failed"})
        end)
    end)
end

return { run_tests = test.run_cases(define_tests) }
