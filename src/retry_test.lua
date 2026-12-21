local test = require("test")
local retry = require("retry")

local function define_tests()
    describe("Func retry policy", function()
        it("preserves the opt-in boundary and normalizes bounded defaults and durations", function()
            local config, err = retry.normalize({})
            test.is_nil(err)
            test.is_nil(config.retry_policy)
            config, err = retry.normalize({retry_policy = {}, start_to_close_timeout = "30s", schedule_to_close_timeout = "6h"})
            test.is_nil(err)
            test.eq(config.start_to_close_timeout, 30000)
            test.eq(config.schedule_to_close_timeout, 21600000)
            test.eq(config.retry_policy.initial_interval, 1000)
            test.eq(config.retry_policy.maximum_interval, 100000)
            test.eq(config.retry_policy.backoff_coefficient, 2)
            test.eq(config.retry_policy.maximum_attempts, 3)
            test.eq(#config.retry_policy.non_retryable_error_types, 0)
            local numeric = retry.normalize({retry_policy = {initial_interval = 12.5}, start_to_close_timeout = 250})
            test.eq(numeric.retry_policy.maximum_interval, 1250)
            test.eq(numeric.start_to_close_timeout, 250)
        end)

        for _, case in ipairs({
            {field = "initial_interval", value = "bad"}, {field = "initial_interval", value = 0},
            {field = "initial_interval", value = -1}, {field = "initial_interval", value = true},
            {field = "maximum_interval", value = "1ms"}, {field = "maximum_interval", value = math.huge},
            {field = "backoff_coefficient", value = 0.9}, {field = "backoff_coefficient", value = "2"},
            {field = "backoff_coefficient", value = 0/0}, {field = "maximum_attempts", value = -1},
            {field = "maximum_attempts", value = 1.5}, {field = "maximum_attempts", value = "3"},
            {field = "maximum_attempts", value = 9007199254740992},
            {field = "non_retryable_error_types", value = "Invalid"},
            {field = "non_retryable_error_types", value = {false}},
            {field = "non_retryable_error_types", value = {""}},
            {field = "non_retryable_error_types", value = {Invalid = true}},
        }) do
            it("rejects invalid " .. case.field .. "=" .. tostring(case.value), function()
                local _, err = retry.normalize({retry_policy = {[case.field] = case.value}})
                test.not_nil(err)
                test.contains(err, case.field)
            end)
        end
        it("rejects invalid policy and timeout declarations", function()
            test.not_nil(select(2, retry.normalize({retry_policy = false})))
            for _, field in ipairs({"start_to_close_timeout", "schedule_to_close_timeout"}) do
                for _, value in ipairs({"bad", "0s", -1, {}, math.huge}) do
                    local _, err = retry.normalize({[field] = value})
                    test.not_nil(err)
                    test.contains(err, field)
                end
            end
        end)

        it("requires an overall deadline for an explicitly unlimited attempt count", function()
            local _, err = retry.normalize({retry_policy = {maximum_attempts = 0}})
            test.not_nil(err)
            test.contains(err, "schedule_to_close_timeout")
            local config, bounded_err = retry.normalize({retry_policy = {maximum_attempts = 0},
                schedule_to_close_timeout = "1h"})
            test.is_nil(bounded_err)
            test.eq(config.retry_policy.maximum_attempts, 0)
            test.eq(config.schedule_to_close_timeout, 3600000)
        end)

        it("computes exponential delays, caps, constant intervals and very large attempt numbers", function()
            local config = retry.normalize({retry_policy = {initial_interval = 100, maximum_interval = 500}})
            for attempt, expected in ipairs({100, 200, 400, 500, 500}) do
                test.eq(retry.next_delay(config.retry_policy, attempt), expected)
            end
            test.eq(retry.next_delay(config.retry_policy, 100000), 500)
            config = retry.normalize({retry_policy = {backoff_coefficient = 1}})
            test.eq(retry.next_delay(config.retry_policy, 100000), 1000)
        end)

        for _, case in ipairs({
            {kind = "Canceled", retryable = true, expected = false},
            {kind = "Unavailable", retryable = false, expected = false},
            {kind = "Invalid", retryable = true, expected = false},
            {kind = "Timeout", retryable = true, expected = true},
            {kind = "Unavailable", expected = true},
            {expected = true},
        }) do
            it("classifies " .. tostring(case.kind) .. " retryable=" .. tostring(case.retryable), function()
                local config = retry.normalize({retry_policy = {non_retryable_error_types = {"Invalid"}}})
                local cause = errors.new({kind = case.kind or "Internal", message = "Call failed", retryable = case.retryable,
                    details = {code = "DETAIL"}})
                local extracted = retry.extract_error(cause)
                test.eq(extracted.kind, case.kind or "Internal")
                test.eq(extracted.retryable, case.retryable)
                test.eq(extracted.details.code, "DETAIL")
                test.eq(retry.is_retryable(config.retry_policy, extracted), case.expected)
            end)
        end

        it("stops at attempt limits and the next-start schedule deadline with no jitter", function()
            local config = retry.normalize({retry_policy = {initial_interval = 100, maximum_attempts = 3},
                schedule_to_close_timeout = 1000})
            local cause = {kind = "Unavailable"}
            test.eq(retry.decide(config, cause, 1, 1000, 1000).next_at, 1100)
            test.eq(retry.decide(config, cause, 2, 1000, 1000).delay, 200)
            test.is_false(retry.decide(config, cause, 3, 1000, 1000).retry)
            test.is_true(retry.decide(config, cause, 1, 1000, 1900).retry)
            test.is_false(retry.decide(config, cause, 1, 1000, 1901).retry)
            config = retry.normalize({retry_policy = {maximum_attempts = 0}, schedule_to_close_timeout = "1h"})
            test.is_true(retry.decide(config, cause, 100000, 0, 0).retry)
            test.is_false(retry.decide(config, cause, 100000, 0, 3600000).retry)
            test.is_false(retry.decide({}, cause, 1, 0, 0).retry)
        end)
    end)

    describe("Agent step retry policy", function()
        it("leaves step retry off when omitted and normalizes bounded defaults", function()
            local policy, err = retry.normalize_agent_step_retry(nil)
            test.is_nil(err)
            test.is_nil(policy)

            policy, err = retry.normalize_agent_step_retry({})
            test.is_nil(err)
            test.eq(policy.initial_interval, 1000)
            test.eq(policy.maximum_interval, 60000)
            test.eq(policy.backoff_coefficient, 2)
            test.eq(policy.maximum_attempts, 3)

            policy, err = retry.normalize_agent_step_retry({
                initial_interval = "50ms",
                backoff_coefficient = 1.5,
                maximum_interval = "5s",
                maximum_attempts = 4,
            })
            test.is_nil(err)
            test.eq(policy.initial_interval, 50)
            test.eq(policy.backoff_coefficient, 1.5)
            test.eq(policy.maximum_interval, 5000)
            test.eq(policy.maximum_attempts, 4)

            local small, small_err = retry.normalize_agent_step_retry({ initial_interval = 25 })
            test.is_nil(small_err)
            test.eq(small.maximum_interval, 2500)
        end)

        for _, case in ipairs({
            { name = "non-table", raw = true, match = "step_retry" },
            { name = "zero attempts", raw = { maximum_attempts = 0 }, match = "maximum_attempts" },
            { name = "excessive attempts", raw = { maximum_attempts = 11 }, match = "maximum_attempts" },
            { name = "fractional attempts", raw = { maximum_attempts = 2.5 }, match = "maximum_attempts" },
            { name = "invalid initial_interval", raw = { initial_interval = "0s" }, match = "initial_interval" },
            { name = "oversized initial_interval", raw = { initial_interval = "61s" }, match = "initial_interval" },
            { name = "oversized maximum_interval", raw = { maximum_interval = "61s" }, match = "maximum_interval" },
            { name = "maximum_interval below initial_interval", raw = { initial_interval = "2s", maximum_interval = "1s" }, match = "maximum_interval" },
            { name = "backoff_coefficient below 1", raw = { backoff_coefficient = 0.5 }, match = "backoff_coefficient" },
            { name = "unknown field", raw = { jitter = true }, match = "jitter" },
        }) do
            it("rejects " .. case.name, function()
                local policy, err = retry.normalize_agent_step_retry(case.raw)
                test.is_nil(policy)
                test.not_nil(err)
                test.contains(err, case.match)
            end)
        end

        for _, case in ipairs({
            { name = "Unavailable retryable=true", outcome = { kind = errors.UNAVAILABLE, retryable = true, message = "no ready replica" }, expected = true },
            { name = "RateLimited retryable=true", outcome = { kind = errors.RATE_LIMITED, retryable = true, message = "too many requests" }, expected = true },
            { name = "Timeout retryable=true", outcome = { kind = errors.TIMEOUT, retryable = true, message = "timed out" }, expected = true },
            { name = "Unavailable retryable=false", outcome = { kind = errors.UNAVAILABLE, retryable = false, message = "no ready replica" }, expected = false },
            { name = "Unavailable retryable=nil", outcome = { kind = errors.UNAVAILABLE, message = "no ready replica" }, expected = false },
            { name = "Canceled retryable=true", outcome = { kind = errors.CANCELED, retryable = true, message = "canceled" }, expected = false },
            { name = "Internal retryable=true", outcome = { kind = errors.INTERNAL, retryable = true, message = "internal" }, expected = false },
            { name = "Invalid retryable=true", outcome = { kind = errors.INVALID, retryable = true, message = "bad request" }, expected = false },
            { name = "PermissionDenied retryable=false", outcome = { kind = errors.PERMISSION_DENIED, retryable = false, message = "payment required" }, expected = false },
            { name = "NotFound retryable=false", outcome = { kind = errors.NOT_FOUND, retryable = false, message = "model not found" }, expected = false },
            { name = "plain text containing 503", outcome = retry.extract_error("HTTP 503: no ready replica"), expected = false },
        }) do
            it("classifies transient provider error: " .. case.name, function()
                test.eq(retry.is_transient_provider_error(case.outcome), case.expected)
            end)
        end

        it("validates arena.step_retry on agent nodes while keeping func retry fields func-only", function()
            local ok, err = retry.validate({ arena = { step_retry = { maximum_attempts = 3 } } }, "agent")
            test.is_true(ok)
            test.is_nil(err)

            ok, err = retry.validate({ arena = { step_retry = { maximum_attempts = 0 } } }, "userspace.dataflow.node.agent:node")
            test.is_nil(ok)
            test.not_nil(err)
            test.contains(err, "maximum_attempts")

            ok, err = retry.validate({ retry_policy = {} }, "agent")
            test.is_nil(ok)
            test.not_nil(err)
            test.contains(err, "only on func")
        end)
    end)
end

return test.run_cases(define_tests)
