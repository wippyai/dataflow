local test = require("test")
local state_view_artifact = require("state_view_artifact")

local function with_approval(answer, err)
    state_view_artifact._approval_projection = { artifact_field = function() return answer, err end }
    local built, reason = state_view_artifact.build({ dataflow_id = "df-1", session_id = "s-1", metadata = {} })
    state_view_artifact._approval_projection = nil
    return built, reason
end

local function define_tests()
    test.describe("default session artifact", function()
        test.it("is not made for a chat that requires tool approval", function()
            local built, reason = with_approval({ active = true })
            test.is_nil(built)
            test.contains(reason, "requires tool approval")
        end)

        test.it("is not made when the chat's approval state cannot be read", function()
            local built, reason = with_approval(nil, "storage is unavailable")
            test.is_nil(built)
            test.contains(reason, "storage is unavailable")
        end)

        test.it("is the dataflow state view page of the run", function()
            local built, err = state_view_artifact.build({ dataflow_id = "df-1", session_id = "s-1", metadata = { title = "Helper" } })
            test.is_nil(err)
            test.eq(built.kind, "view_ref")
            test.eq(built.title, "Helper")
            test.eq(built.content, '{"id":"df-1"}')
            test.eq(built.meta.page_id, "userspace.dataflow.session.views:state")
        end)
    end)
end

return { run_tests = test.run_cases(define_tests) }
