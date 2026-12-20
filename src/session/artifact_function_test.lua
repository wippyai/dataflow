local test = require("test")
local env = require("env")
local artifact_function = require("artifact_function")

local ENV_ID = "userspace.dataflow.env:session_artifact_func_id"

local function define_tests()
    describe("session artifact function", function()
        it("is the dataflow state view function when the application binds nothing", function()
            local id, err = artifact_function.id()
            test.is_nil(err)
            test.eq(id, "userspace.dataflow.session:artifact")
        end)

        it("is the function the application binds", function()
            local before = env.get(ENV_ID)
            local _, set_err = env.set(ENV_ID, "example.app:run_card")
            test.is_nil(set_err)
            local id, err = artifact_function.id()
            env.set(ENV_ID, before)
            test.is_nil(err)
            test.eq(id, "example.app:run_card")
        end)
    end)
end

return test.run_cases(define_tests)
