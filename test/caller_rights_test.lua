local test = require("test")
local security = require("security")
local funcs = require("funcs")
local time = require("time")
local json = require("json")
local env = require("env")
local client = require("client")
local flow = require("flow")
local consts = require("consts")
local sql = require("sql")
local uuid = require("uuid")
local authority = require("authority")

local M = {}

local GROUPS = {"app:test_runtime", "app:no_module_settings"}

function M.start_flow()
    local _, denied = env.get("userspace.dataflow.env:web_host_origin")
    test.not_nil(denied, "the caller has no right to read module settings")

    local c = assert(client.new())
    local id, start_err = flow.create():with_input({ message = "caller rights" })
        :func("userspace.dataflow.node.func:test_func"):to("@success"):start()
    test.is_nil(start_err)
    id = test.not_nil(id)
    local status, status_err
    for _ = 1, 100 do
        status, status_err = c:get_status(id)
        test.is_nil(status_err)
        if status == consts.STATUS.COMPLETED_SUCCESS or status == consts.STATUS.COMPLETED_FAILURE then break end
        time.sleep("50ms")
    end
    test.eq(status, consts.STATUS.COMPLETED_SUCCESS)
    return id
end

local function define_tests()
    test.describe("caller rights", function()
        test.it("starts a flow for a caller who cannot read the module's settings", function()
            local actor = assert(security.new_actor(uuid.v7(), {role = "user"}))
            local scope = assert(security.new_scope({
                assert(security.policy("app:test_policy")),
                assert(security.policy("app:no_module_settings_policy")),
            }))
            local db = assert(sql.get("app:db"))
            local _, schema_err = authority.create_schema(db)
            test.is_nil(schema_err)
            local tokens = assert(security.token_store("app.await_authority:tokens"))
            local token = assert(tokens:create(actor, scope))
            local _, insert_err = db:execute([[INSERT INTO await_authority_subjects
                (subject_id, groups_json, active, credential_id, token) VALUES ($1, $2, 1, $1, $3)]],
                {actor:id(), assert(json.encode(GROUPS)), token})
            db:release()
            test.is_nil(insert_err)
            local id, err = funcs.new():with_actor(actor):with_scope(scope):call("app:caller_rights_start")
            test.is_nil(err)
            test.not_nil(id)
        end)
    end)
end

M.run_tests = test.run_cases(define_tests)
return M
