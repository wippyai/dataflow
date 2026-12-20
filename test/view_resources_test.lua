local test = require("test")
local registry = require("registry")

local M = {}

local NAMESPACE = "userspace.dataflow.session.views"

local function define_tests()
    test.describe("session view resources", function()
        local resources
        test.before_all(function()
            local entries, err = registry.find({ [".ns"] = NAMESPACE, ["meta.type"] = "view.resource" })
            test.is_nil(err)
            resources = entries or {}
            test.gt(#resources, 0)
        end)

        test.it("loads no script or stylesheet from the Tailwind CDN", function()
            for _, entry in ipairs(resources) do
                local url = entry.meta.url or ""
                test.is_nil(url:find("cdn.tailwindcss.com", 1, true))
            end
        end)

        test.it("ships the Tailwind utilities as an inline stylesheet", function()
            local found
            for _, entry in ipairs(resources) do
                if entry.id == NAMESPACE .. ":tailwindcss" then found = entry end
            end
            found = test.not_nil(found)
            test.eq(found.meta.resource_type, "style")
            test.not_nil(found.meta.inline:find(".flex{display:flex}", 1, true))
            test.not_nil(found.meta.inline:find(".bg-surface-50{", 1, true))
        end)
    end)
end

M.run_tests = test.run_cases(define_tests)

return M
