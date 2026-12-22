local test = require("test")
local authority = require("authority")
local client = require("client")
local commit = require("commit")
local consts = require("consts")
local funcs = require("funcs")
local json = require("json")
local security = require("security")
local sql = require("sql")
local store = require("store")
local time = require("time")
local uuid = require("uuid")

-- Runs under the approval guard: the context key a host sets on work that an
-- agent started. A function that asks for approval is refused in every place a
-- run calls a function; every other function runs.

local NS = "app.approval_guard:"
local KEY = "tool_approval_guard"
local MARKED, PLAIN = NS .. "marked", NS .. "plain"
local REFUSED = "Send letter needs your approval, and nobody can be asked inside delegated work or a workflow."

local function calls(scenario: string, name: string): number
    local counts = assert(store.get(NS .. "calls"))
    local seen = counts:get(scenario .. ":" .. name)
    counts:release()
    return tonumber(seen) or 0
end

local function run_as(executor: any, spec: any, guard: any): (any, string)
    spec.scenario = uuid.v7()
    if guard ~= nil then executor = executor:with_context({ [KEY] = guard }) end
    local result, err = executor:call(NS .. "run", spec)
    test.is_nil(err)
    return test.not_nil(result), spec.scenario
end

local function run(spec: any, guard: any): (any, string)
    return run_as(funcs.new(), spec, guard)
end

local function says_refused(result: any): boolean
    return string.find(assert(json.encode(result)), REFUSED, 1, true) ~= nil
end

local function define_tests()
    test.describe("Runs under the approval guard", function()
        for _, step in ipairs({ "func", "cycle", "item", "reduction", "after", "nested" }) do
            test.it("refuses a function that asks for approval: " .. step, function()
                local result, scenario = run({ step = step, target = MARKED }, {})
                test.eq(calls(scenario, "marked"), 0)
                test.is_false(result.success)
                test.is_true(says_refused(result), tostring(result.error))
            end)

            test.it("runs a function that does not ask: " .. step, function()
                local result, scenario = run({ step = step, target = PLAIN }, {})
                test.is_true(result.success, tostring(result.error))
                test.eq(calls(scenario, "plain"), 1)
            end)

            test.it("runs a function that asks when the guard is not set: " .. step, function()
                local result, scenario = run({ step = step, target = MARKED })
                test.is_true(result.success, tostring(result.error))
                test.eq(calls(scenario, "marked"), 1)
            end)
        end

        test.it("refuses the tool of an agent step and lets the agent finish", function()
            local result, scenario = run({ step = "agent", target = MARKED }, {})
            test.eq(calls(scenario, "marked"), 0)
            test.is_true(result.success, tostring(result.error))
            result, scenario = run({ step = "agent", target = PLAIN }, {})
            test.is_true(result.success, tostring(result.error))
            test.eq(calls(scenario, "plain"), 1)
        end)

        test.it("refuses an exit function that asks for approval", function()
            local _, scenario = run({ step = "exit", target = MARKED }, {})
            test.eq(calls(scenario, "marked"), 0)
            _, scenario = run({ step = "exit", target = PLAIN }, {})
            test.is_true(calls(scenario, "plain") > 0)
        end)

        test.it("keeps the guard when a step's own context overrides the key", function()
            for _, step in ipairs({ "func", "cycle", "item", "reduction", "agent" }) do
                local _, scenario = run({ step = step, target = MARKED, context = { [KEY] = false } }, {})
                test.eq(calls(scenario, "marked"), 0, step)
            end
        end)

        test.it("takes the guard from the creator's context over the given metadata", function()
            local _, scenario = run({ step = "func", target = MARKED, metadata = { [KEY] = false } }, {})
            test.eq(calls(scenario, "marked"), 0)
            _, scenario = run({ step = "func", target = MARKED, metadata = { [KEY] = {} } })
            test.eq(calls(scenario, "marked"), 0, "stored creation options carry it")
        end)

        test.it("keeps the guard in the run, whoever starts it and whatever updates its metadata", function()
            local c = assert(client.new()) :: any
            for label, update in pairs({
                untouched = { note = "seen" },
                overridden = { [KEY] = false },
                replaced = { note = "seen" },
            }) do
                local result, scenario = run({ step = "func", target = MARKED, execute = false }, {})
                local _, update_err = commit.execute(result.dataflow_id, uuid.v7(), { {
                    type = consts.COMMAND_TYPES.UPDATE_WORKFLOW,
                    payload = { metadata = update, merge_metadata = label ~= "replaced" },
                } })
                test.is_nil(update_err, label)
                local _, run_err = c:execute(result.dataflow_id)
                test.not_nil(run_err, label)
                test.eq(calls(scenario, "marked"), 0, label)
            end
        end)

        test.it("sends a refusal along the step's error route", function()
            local result = run({ step = "restart", target = MARKED }, {})
            test.is_true(result.success, tostring(result.error))
            test.is_true(says_refused(result))
        end)

        test.it("retries a function that does not ask and never retries a refusal", function()
            -- The run sleeps between the attempts, so execute() returns before it ends.
            local result, scenario = run({ step = "retry", target = NS .. "flaky" }, {})
            local c = assert(client.new()) :: any
            local status
            for _ = 1, 200 do
                status = c:get_status(result.dataflow_id)
                if status == consts.STATUS.COMPLETED_SUCCESS or status == consts.STATUS.COMPLETED_FAILURE then break end
                time.sleep("50ms")
            end
            test.eq(status, consts.STATUS.COMPLETED_SUCCESS)
            test.eq(calls(scenario, "flaky"), 2)
            result, scenario = run({ step = "retry", target = MARKED }, {})
            test.is_false(result.success)
            test.eq(calls(scenario, "marked"), 0)
        end)

        -- A member with every right except those the named policy leaves out.
        local function member_without(name: string): any
            local actor = assert(security.new_actor(uuid.v7(), { role = "user" }))
            local scope = assert(security.new_scope({
                assert(security.policy(NS .. name .. "_policy")),
                assert(security.policy(NS .. "settings_read_policy")),
            }))
            local db = assert(sql.get("app:db"))
            local _, schema_err = authority.create_schema(db)
            test.is_nil(schema_err)
            local tokens = assert(security.token_store("app.await_authority:tokens"))
            local _, insert_err = db:execute([[INSERT INTO await_authority_subjects
                (subject_id, groups_json, active, credential_id, token) VALUES ($1, $2, 1, $1, $3)]],
                { actor:id(), assert(json.encode({ NS .. name })), assert(tokens:create(actor, scope)) })
            db:release()
            test.is_nil(insert_err)
            return funcs.new():with_actor(actor):with_scope(scope)
        end

        test.it("decides for a member who may call a function but not read its entry", function()
            local member = member_without("no_registry_read")
            for _, step in ipairs({ "func", "cycle", "item", "reduction" }) do
                local result, scenario = run_as(member, { step = step, target = PLAIN }, {})
                test.is_true(result.success, step .. ": " .. tostring(result.error))
                test.eq(calls(scenario, "plain"), 1, step)
                result, scenario = run_as(member, { step = step, target = MARKED }, {})
                test.eq(calls(scenario, "marked"), 0, step)
                test.is_true(says_refused(result), step .. ": " .. tostring(result.error))
            end
        end)

        test.it("says that a call could not be checked for a member who may not call the check", function()
            local member = member_without("no_check")
            local result, scenario = run_as(member, { step = "func", target = PLAIN }, {})
            test.eq(calls(scenario, "plain"), 0)
            test.not_nil(string.find(assert(json.encode(result)), "could not be checked whether it needs your approval", 1, true))
            result, scenario = run_as(member, { step = "func", target = PLAIN })
            test.is_true(result.success, tostring(result.error))
        end)
    end)
end

return { run_tests = test.run_cases(define_tests) }
