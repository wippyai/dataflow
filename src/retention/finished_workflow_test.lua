local sql = require("sql")
local uuid = require("uuid")
local security = require("security")
local json = require("json")
local time = require("time")
local client = require("client")
local sweeper = require("sweeper")
local test = require("test")

local STAMP = "2000-01-01T00:00:00Z"

local function define_tests()
    describe("finished workflow deletion", function()
        local db, cli
        local ids
        local callback
        local owner

        local function insert(name, values)
            local _, err = sql.builder.insert(name):set_map(values):run_with(db):exec()
            test.is_nil(err)
        end

        local function seed(status, actor, handler, parent, resume_handler, updated_at)
            local id = uuid.v7()
            local metadata = assert(json.encode({ on_complete = handler, resume_handler = resume_handler, run_id = id }))
            insert("dataflows", { dataflow_id = id, parent_dataflow_id = parent, actor_id = actor,
                type = "workflow", status = status, metadata = metadata, created_at = STAMP, updated_at = updated_at or STAMP })
            ids[#ids + 1] = id
            local node = uuid.v7()
            insert("dataflow_nodes", { node_id = node, dataflow_id = id, type = "func", status = status,
                created_at = STAMP, updated_at = STAMP })
            insert("dataflow_commits", { commit_id = uuid.v7(), dataflow_id = id, payload = "{}", created_at = STAMP })
            insert("dataflow_data", { data_id = uuid.v7(), dataflow_id = id, node_id = node,
                type = "node.result", content = "durable evidence", created_at = STAMP })
            return id, node
        end

        local function assert_rows(id, expected)
            for _, name in ipairs({"dataflows", "dataflow_commits", "dataflow_data", "dataflow_nodes"}) do
                local rows, err = sql.builder.select("COUNT(*) AS n"):from(name)
                    :where("dataflow_id = ?", id):run_with(db):query()
                test.is_nil(err)
                test.eq(tonumber(rows[1].n), expected, name)
            end
        end

        before_each(function()
            db = assert(sql.get("app:db"))
            cli = assert(client.new())
            owner = assert(security.actor()):id()
            ids = {}
            callback = "test.retention:" .. uuid.v7()
        end)

        after_each(function()
            for i = #ids, 1, -1 do
                for _, name in ipairs({"dataflow_wakes", "dataflow_activations", "dataflow_data", "dataflow_commits", "dataflow_nodes", "dataflows"}) do
                    local _, err = sql.builder.delete(name):where("dataflow_id = ?", ids[i]):run_with(db):exec()
                    test.is_nil(err)
                end
            end
            db:release()
        end)

        it("deletes a terminal family and all its rows with an idempotent owner call", function()
            local root = seed("failed", owner)
            local child = seed("completed", owner, nil, root)
            local live = seed("running", owner, callback)
            local other = seed("completed", "other-owner", callback)
            local blocked = seed("failed", owner, callback)
            local live_child = seed("waiting", owner, nil, blocked)

            local denied, denied_err = cli:delete_finished(other)
            test.is_nil(denied)
            test.is_true(errors.is(denied_err, errors.PERMISSION_DENIED))
            for _, id in ipairs({live, blocked}) do
                local deleted, err = cli:delete_finished(id)
                test.is_nil(deleted)
                test.is_true(errors.is(err, errors.CONFLICT))
            end
            local deleted, err = cli:delete_finished(root, callback)
            test.is_nil(err)
            test.is_true(deleted)
            test.is_true((cli:delete_finished(root)))
            assert_rows(root, 0)
            assert_rows(child, 0)
            for _, id in ipairs({live, other, blocked, live_child}) do assert_rows(id, 1) end
        end)

        it("drains a callback owner backlog over multiple pages and preserves other and live workflows", function()
            local stale = {}
            for i = 1, 6 do stale[i] = seed("completed", "other-owner", callback) end
            stale[7] = seed("completed", "other-owner", nil, nil, callback)
            local live = seed("running", "other-owner", callback)
            local blocked = seed("failed", "other-owner", callback)
            local live_child = seed("waiting", "other-owner", nil, blocked)
            local unrelated = seed("completed", "other-owner", callback .. "-unrelated")
            local denied, denied_err = cli:delete_finished(unrelated, callback)
            test.is_nil(denied)
            test.is_true(errors.is(denied_err, errors.PERMISSION_DENIED))
            local after
            for _, expected in ipairs({3, 3, 1, 0}) do
                local page, list_err = cli:list_finished(callback, after, 3)
                test.is_nil(list_err)
                test.eq(#page, expected)
                for _, row in ipairs(page) do
                    local deleted, err = cli:delete_finished(row.dataflow_id, callback)
                    test.is_nil(err)
                    test.is_true(deleted)
                    after = row.dataflow_id
                end
            end
            for _, id in ipairs(stale) do assert_rows(id, 0) end
            assert_rows(live, 1)
            assert_rows(blocked, 1)
            assert_rows(live_child, 1)
            assert_rows(unrelated, 1)
        end)

        it("preserves a live flow that references a node in a finished family", function()
            local root, root_node = seed("completed", owner)
            local live, live_node = seed("running", owner)
            local _, link_err = db:execute("UPDATE dataflow_nodes SET parent_node_id=$1 WHERE node_id=$2",
                { root_node, live_node })
            test.is_nil(link_err)

            local deleted, err = cli:delete_finished(root)
            test.is_nil(deleted)
            test.is_true(errors.is(err, errors.CONFLICT))
            assert_rows(root, 1)
            assert_rows(live, 1)
        end)

        it("keeps whole-family expiry off by default and at zero", function()
            local root = seed("completed", "other-owner")
            for _, options in ipairs({ { days = 30 }, { days = 30, finished_days = "0" } }) do
                local _, err = sweeper.run(db, options)
                test.is_nil(err)
                assert_rows(root, 1)
            end
        end)

        it("drains stale unowned families across pages and resumes after yielding to cancellation", function()
            local recent = time.now():format(time.RFC3339)
            local oldest = "1999-01-01T00:00:00Z"
            local blocked = seed("failed", "other-owner", nil, nil, nil, oldest)
            local active_child = seed("waiting", "other-owner", nil, blocked)
            local fresh_family = seed("completed", "other-owner", nil, nil, nil, oldest)
            local fresh_child = seed("completed", "other-owner", nil, fresh_family, nil, recent)
            local referenced, referenced_node = seed("failed", "other-owner", nil, nil, nil, oldest)
            local running, running_node = seed("running", "other-owner")
            local _, link_err = db:execute("UPDATE dataflow_nodes SET parent_node_id=$1 WHERE node_id=$2",
                { referenced_node, running_node })
            test.is_nil(link_err)
            local keep = { blocked, active_child, fresh_family, fresh_child, referenced, running,
                seed("completed", "other-owner", callback), seed("completed", "other-owner", nil, nil, callback),
                (seed("completed", "other-owner", nil, nil, nil, recent)) }
            local stale = {}
            for _, status in ipairs({ "completed", "failed", "cancelled", "terminated", "completed", "failed", "cancelled" }) do
                stale[#stale + 1] = seed(status, "other-owner")
            end
            local child = seed("completed", "other-owner", nil, stale[1])
            local grandchild = seed("completed", "other-owner", nil, child)
            insert("dataflow_wakes", { dataflow_id = grandchild, wake_key = "test", wake_at = STAMP })
            insert("dataflow_activations", { dataflow_id = grandchild, generation = 1, desired_active = false,
                requested_at = STAMP, updated_at = STAMP })
            local options = { finished_days = "30", batch_size = 3 }

            local pages = 0
            local stopped, stop_err = sweeper.run(db, options, function()
                pages = pages + 1
                return pages < 2
            end)
            test.is_nil(stop_err)
            test.eq(stopped.finished, 3)

            local yields = 0
            local drained, drain_err = sweeper.run(db, options, function()
                yields = yields + 1
                return true
            end)
            test.is_nil(drain_err)
            test.eq(drained.finished, 4)
            test.eq(yields, 2)
            for _, id in ipairs(stale) do assert_rows(id, 0) end
            assert_rows(child, 0)
            assert_rows(grandchild, 0)
            for _, name in ipairs({ "dataflow_wakes", "dataflow_activations" }) do
                local rows, err = sql.builder.select("COUNT(*) AS n"):from(name)
                    :where("dataflow_id = ?", grandchild):run_with(db):query()
                test.is_nil(err)
                test.eq(tonumber(rows[1].n), 0, name)
            end
            for _, id in ipairs(keep) do assert_rows(id, 1) end

            local again, again_err = sweeper.run(db, options)
            test.is_nil(again_err)
            test.eq(again.finished, 0)
            test.is_true(sweeper.removed(drained))
            test.is_false(sweeper.removed(again))
        end)

        it("counts eligible finished families in a dry run and leaves them intact", function()
            local root = seed("completed", "other-owner")
            local child = seed("failed", "other-owner", nil, root)
            local _, validation_err = sweeper.validate({ finished_days = -1 })
            test.is_true(errors.is(validation_err, errors.INVALID))
            local stats, err = sweeper.run(db, { finished_days = 30, batch_size = 1, dry_run = true })
            test.is_nil(err)
            test.eq(stats.finished_candidates, 1)
            test.eq(stats.finished, 0)
            assert_rows(root, 1)
            assert_rows(child, 1)
        end)
    end)
end

return test.run_cases(define_tests)
