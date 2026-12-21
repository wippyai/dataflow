local test = require("test")
local env = require("env")
local funcs = require("funcs")
local json = require("json")
local security = require("security")
local sql = require("sql")
local uuid = require("uuid")
local authority = require("authority")
local flow = require("flow")
local dataflow_repo = require("dataflow_repo")

local DELEGATE = "userspace.dataflow.session:delegate"

local function echo(args)
    return args
end

-- What a member does, called with the member's actor and scope.
local function as_member(args)
    if args.step == "read" then
        local value, err = env.get("userspace.dataflow.env:checkpoint_function_id")
        return { value = value, error = err and tostring(err) or nil }
    end
    if args.step == "delegate" then
        local _, err = funcs.new():with_context({ to_agent_id = "app:no_such_agent" })
            :call(DELEGATE, { message = "count the crates" })
        return { error = err and tostring(err) or nil }
    end
    local builder = (flow.create() :: any):with_input({ crates = 42 }):func("app:session_start_echo")
    local value, err
    if args.step == "run" then value, err = builder:run() else value, err = builder:start() end
    return { value = value, error = err and tostring(err) or nil }
end

local function define_tests()
    test.describe("starting a run with a member's rights", function()
        local actor, scope

        local function member(step)
            local result, err = funcs.new():with_actor(actor):with_scope(scope):call("app:session_start_member", { step = step })
            test.is_nil(err)
            return result
        end

        test.before_all(function()
            actor = assert(security.new_actor(uuid.v7(), { role = "member" }))
            scope = assert(security.new_scope({
                assert(security.policy("app:test_policy")), assert(security.policy("app:member_settings_denied")),
            }))
            local db = assert(sql.get("app:db"))
            local _, schema_err = authority.create_schema(db)
            test.is_nil(schema_err)
            local token = assert(assert(security.token_store("app.await_authority:tokens")):create(actor, scope))
            local _, insert_err = db:execute([[INSERT INTO await_authority_subjects
                (subject_id, groups_json, active, credential_id, token) VALUES ($1, $2, 1, $1, $3)]],
                { actor:id(), assert(json.encode({ "app:test_runtime", "app:member" })), token })
            db:release()
            test.is_nil(insert_err)
        end)

        test.it("may not read the module's settings", function()
            local read = member("read")
            test.is_nil(read.value)
            test.contains(read.error, "not allowed")
        end)

        test.it("runs a flow", function()
            local run = member("run")
            test.is_nil(run.error)
            test.eq(run.value.crates, 42)
        end)

        test.it("starts a flow", function()
            local start = member("start")
            test.is_nil(start.error)
            test.not_nil(start.value)
        end)

        test.it("starts a delegated run", function()
            member("delegate")
            local rows, err = dataflow_repo.list_by_user(actor:id(), {})
            test.is_nil(err)
            local started = 0
            for _, row in ipairs(rows or {}) do
                if type(row.metadata) == "table" and row.metadata.created_by == DELEGATE then started = started + 1 end
            end
            test.eq(started, 1)
        end)
    end)
end

return { run_tests = test.run_cases(define_tests), echo = echo, as_member = as_member }
