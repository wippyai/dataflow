local test = require("test")
local env = require("env")
local funcs = require("funcs")
local flow = require("flow")
local dataflow_repo = require("dataflow_repo")

local MEMBER = "dataflow.member"

local function echo(args)
    return args
end

local function started_by(created_by)
    local rows, err = dataflow_repo.list_by_user(MEMBER, {})
    test.is_nil(err)
    local count = 0
    for _, row in ipairs(rows or {}) do
        if type(row.metadata) == "table" and row.metadata.created_by == created_by then count = count + 1 end
    end
    return count
end

local function define_tests()
    test.describe("starting a run with a member's rights", function()
        test.it("runs as an actor that may not read the module's settings", function()
            local value, err = env.get("userspace.dataflow.env:checkpoint_function_id")
            test.is_nil(value)
            test.not_nil(err)
        end)

        test.it("runs a flow", function()
            local output, err = (flow.create() :: any):with_input({ crates = 42 }):func("app:session_start_echo"):run()
            test.is_nil(err)
            test.eq(output.crates, 42)
        end)

        test.it("starts a flow", function()
            local id, err = (flow.create() :: any):with_input({ crates = 42 }):func("app:session_start_echo"):start()
            test.is_nil(err)
            test.not_nil(id)
        end)

        test.it("starts a delegated run", function()
            local before = started_by("userspace.dataflow.session:delegate")
            funcs.new():with_context({ to_agent_id = "app:no_such_agent" })
                :call("userspace.dataflow.session:delegate", { message = "count the crates" })
            test.eq(started_by("userspace.dataflow.session:delegate"), before + 1)
        end)
    end)
end

return { run_tests = test.run_cases(define_tests), echo = echo }
