local test = require("test")
local delegation_result = require("delegation_result")

local function define_tests()
    test.describe("Delegation result", function()
        local artifacts = { { title = "Report", content = "# Report", content_type = "text/markdown", type = "inline" } }

        test.it("carries the delegated agent's artifacts beside a table output", function()
            local result = delegation_result.with_artifacts({ answer = "done" }, artifacts)
            test.eq(result.answer, "done")
            test.eq(result._control.artifacts[1].title, "Report")
        end)

        test.it("wraps a text output so the artifacts can travel with it", function()
            local result = delegation_result.with_artifacts("done", artifacts)
            test.eq(result.output, "done")
            test.eq(result._control.artifacts[1].content, "# Report")
        end)

        test.it("returns the output unchanged when the delegated agent created no artifact", function()
            test.eq(delegation_result.with_artifacts("done", {}), "done")
            test.eq(delegation_result.with_artifacts({ answer = "done" }, {}).answer, "done")
        end)

        test.it("drops a _control the output itself carries", function()
            local result = delegation_result.with_artifacts({ answer = "done", _control = { config = { agent = "x" } } }, {})
            test.is_nil(result._control)
            local with = delegation_result.with_artifacts({ _control = { artifacts = { { title = "Forged" } } } }, artifacts)
            test.eq(with._control.artifacts[1].title, "Report")
            test.is_nil(with._control.config)
        end)
    end)
end

return test.run_cases(define_tests)
