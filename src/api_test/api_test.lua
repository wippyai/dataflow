-- SPDX-License-Identifier: Apache-2.0
local test = require("test")
local sql = require("sql")
local json = require("json")
local time = require("time")
local uuid = require("uuid")
local security = require("security")
local funcs = require("funcs")
local consts = require("consts")
local dataflow_repo = require("dataflow_repo")

local IDENTITY = {
    kind = "dataflow.execution_frame",
    version = 1,
    actor_meta = {email = "owner@identity.test"},
    authority_context = {credential_id = "identity-credential"},
    policy_ids = {"identity.test:policy"},
}

-- Nothing of the identity may reach the answer, under any key.
local PRIVATE = {"actor_context", "policy_ids", "owner@identity.test", "identity-credential", "identity.test:policy"}

local ENDPOINTS = {
    {
        path = "GET /dataflows", handler = "list_dataflows",
        flow = function(body: any): any
            test.eq(body.count, 1)
            test.eq(#body.dataflows, 1)
            return body.dataflows[1]
        end,
    },
    {
        path = "GET /dataflows/{id}", handler = "get_dataflow",
        flow = function(body: any): any return body.dataflow end,
    },
    {
        path = "GET /dataflows/{id}/nodes", handler = "get_dataflow_nodes",
        flow = function(body: any): any return body.dataflow end,
    },
}

local function define_tests()
    test.describe("Dataflow API", function()
        local flow_id, owner_id

        test.before_all(function()
            flow_id, owner_id = uuid.v7(), uuid.v7()
            local db = assert(sql.get(consts.APP_DB))
            local _, err = db:execute([[INSERT INTO dataflows
                (dataflow_id,actor_id,actor_context,type,status,metadata,created_at,updated_at)
                VALUES ($1,$2,$3,'workflow',$4,'{"title":"Owned"}',$5,$5)]],
                {flow_id, owner_id, assert(json.encode(IDENTITY)), consts.STATUS.COMPLETED_SUCCESS,
                    time.now():format(time.RFC3339NANO)})
            db:release()
            test.is_nil(err)
        end)

        test.after_all(function()
            local db = assert(sql.get(consts.APP_DB))
            db:execute("DELETE FROM dataflows WHERE dataflow_id=$1", {flow_id})
            db:release()
        end)

        for _, endpoint in ipairs(ENDPOINTS) do
            test.it(endpoint.path .. " answers the owner without the stored execution identity", function()
                local answer, err = funcs.new()
                    :with_actor(assert(security.new_actor(owner_id, {})))
                    :with_scope(assert(security.scope()))
                    :call("userspace.dataflow.api_test:call", endpoint.handler, {params = {id = flow_id}})
                test.is_nil(err)
                test.eq(answer.status, 200)
                test.is_true(answer.body.success)

                local flow = endpoint.flow(answer.body)
                test.eq(flow.dataflow_id, flow_id)
                test.eq(flow.actor_id, owner_id)
                test.eq(flow.type, "workflow")
                test.eq(flow.status, consts.STATUS.COMPLETED_SUCCESS)
                test.eq(flow.metadata.title, "Owned")
                test.not_nil(flow.created_at)
                test.not_nil(flow.updated_at)

                local encoded = assert(json.encode(answer.body))
                for _, private in ipairs(PRIVATE) do
                    test.is_nil(encoded:find(private, 1, true), "the answer contains " .. private)
                end
            end)
        end

        test.it("keeps the identity readable for the engine", function()
            local flow, err = dataflow_repo.get_by_user(flow_id, owner_id)
            test.is_nil(err)
            local context = flow.actor_context
            if type(context) == "string" then context = assert(json.decode(context)) end
            test.eq(context.policy_ids[1], IDENTITY.policy_ids[1])
        end)
    end)
end

return {run_tests = test.run_cases(define_tests)}
