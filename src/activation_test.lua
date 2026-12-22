local test = require("test")
local uuid = require("uuid")
local time = require("time")
local client = require("client")
local consts = require("consts")
local data_reader = require("data_reader")

local TERMINAL = {
    [consts.STATUS.COMPLETED_SUCCESS] = true,
    [consts.STATUS.COMPLETED_FAILURE] = true,
}

local function define_tests()
    describe("Activation between activate and wait", function()
        local c: any

        before_each(function()
            local created, err = client.new()
            test.is_nil(err)
            c = created
        end)

        local function create(input: any): string
            local node_id, input_id = uuid.v7(), uuid.v7()
            local id, err = c:create_workflow({
                {
                    type = consts.COMMAND_TYPES.CREATE_NODE,
                    payload = {
                        node_id = node_id,
                        node_type = "userspace.dataflow.node.func:node",
                        status = consts.STATUS.PENDING,
                        config = {
                            func_id = "userspace.dataflow.node.func:test_func",
                            data_targets = { {
                                data_type = consts.DATA_TYPE.WORKFLOW_OUTPUT,
                                key = "result",
                                content_type = consts.CONTENT_TYPE.JSON,
                            } },
                        },
                    },
                },
                {
                    type = consts.COMMAND_TYPES.CREATE_DATA,
                    payload = {
                        data_id = input_id,
                        data_type = consts.DATA_TYPE.WORKFLOW_INPUT,
                        content = input,
                        content_type = consts.CONTENT_TYPE.JSON,
                    },
                },
                {
                    type = consts.COMMAND_TYPES.CREATE_DATA,
                    payload = {
                        data_id = uuid.v7(),
                        data_type = consts.DATA_TYPE.NODE_INPUT,
                        node_id = node_id,
                        key = input_id,
                        discriminator = "default",
                        content = "",
                        content_type = consts.CONTENT_TYPE.REFERENCE,
                    },
                },
            })
            test.is_nil(err)
            return id
        end

        local function activate(id: string): any
            local activation, err = c:activate(id)
            test.is_nil(err)
            return activation
        end

        local function finished_within(id: string, seconds: number): string?
            for _ = 1, seconds * 10 do
                local status, err = c:get_status(id)
                test.is_nil(err)
                if TERMINAL[status] then return status end
                time.sleep("100ms")
            end
            return nil
        end

        local function node_results(id: string): integer
            return #(data_reader.with_dataflow(id) :: any)
                :with_data_types(consts.DATA_TYPE.NODE_RESULT):all()
        end

        it("runs a workflow whose caller is gone within one safety scan", function()
            local id = create({ message = "abandoned" })
            activate(id)
            test.eq(c:get_status(id), consts.STATUS.PENDING)

            test.eq(finished_within(id, 40), consts.STATUS.COMPLETED_SUCCESS)
            test.eq(node_results(id), 1)
        end)

        it("runs a released workflow at once", function()
            local id = create({ message = "released" })
            local released, err = c:release(activate(id))
            test.is_nil(err)
            test.is_true(released)

            test.eq(finished_within(id, 5), consts.STATUS.COMPLETED_SUCCESS)
            test.eq(node_results(id), 1)
        end)

        it("answers pending while a newer activation runs, and the workflow runs once", function()
            local id = create({ message = "superseded", delay_ms = 1500 })
            local older = activate(id)
            local _, start_err = c:start(id)
            test.is_nil(start_err)
            for _ = 1, 50 do
                if c:get_status(id) == consts.STATUS.RUNNING then break end
                time.sleep("20ms")
            end

            local result, err = c:wait(older)
            test.is_nil(err)
            test.is_true(result.success)
            test.is_true(result.pending)
            test.eq(finished_within(id, 10), consts.STATUS.COMPLETED_SUCCESS)
            test.eq(node_results(id), 1)
        end)

        it("returns the outcome of a workflow another activation has finished", function()
            for _, case in ipairs({
                { fail = false, status = consts.STATUS.COMPLETED_SUCCESS },
                { fail = true, status = consts.STATUS.COMPLETED_FAILURE },
            }) do
                local id = create({ message = "finished", should_fail = case.fail })
                local older = activate(id)
                local _, start_err = c:start(id)
                test.is_nil(start_err)
                test.eq(finished_within(id, 10), case.status)

                local result, err = c:wait(older)
                test.eq(result.success, not case.fail)
                test.is_false(result.pending)
                if case.fail then
                    test.eq(err:kind(), "WorkflowFailed")
                    test.not_nil(result.error)
                    test.eq(#result.error_details, 1)
                else
                    test.is_nil(err)
                    test.eq(result.data.result.message, "finished")
                end
                test.eq(node_results(id), 1)
            end
        end)

        it("returns the result of the activation it runs", function()
            local id = create({ message = "waited" })
            local result, err = c:wait(activate(id))
            test.is_nil(err)
            test.is_true(result.success)
            test.eq(result.data.result.message, "waited")
            test.eq(node_results(id), 1)
        end)
    end)
end

local run_tests = test.run_cases(define_tests)

return { run_tests = run_tests }
