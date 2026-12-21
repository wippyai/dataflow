local json = require("json")
local uuid = require("uuid")
local expr = require("expr")
local time = require("time")
local consts = require("consts")
local retry = require("retry")

type YieldChannel = Channel<any>

type ProcessDeps = {
    listen: (topic: string, options: any?) -> (YieldChannel, any?),
    send: (pid: string, topic: string, payload: any) -> (boolean, any?),
}

type NodeDeps = {
    commit: any,
    data_reader: any,
    process: ProcessDeps,
}

local default_deps = {
    commit = require("commit"),
    data_reader = require("data_reader"),
    process = process
}

local node = {}
local methods = {}
local mt = { __index = methods }

local PARK_ARM_MAX_DEPTH = 32
local PARK_ARM_MAX_ENTRIES = 10000

local function park_arm_invalid(message: string)
    return { code = "PARK_ARM_INVALID", message = message }
end

-- Park declarations cross both the commit and process boundaries. Snapshot only
-- plain data here so runtime-owned tables, metatables, and later caller mutation
-- cannot leak into the durable declaration.
local function snapshot_park_value(value: any, depth: number, state: any): (any, any?)
    local value_type = type(value)
    if value_type == "nil" or value_type == "boolean" or value_type == "string" then
        return value, nil
    end
    if value_type == "number" then
        if value ~= value or value == math.huge or value == -math.huge then
            return nil, park_arm_invalid("park arm.args contains a non-finite number")
        end
        return value, nil
    end
    if value_type ~= "table" then
        return nil, park_arm_invalid("park arm.args contains unsupported value type " .. value_type)
    end
    if depth > PARK_ARM_MAX_DEPTH then
        return nil, park_arm_invalid("park arm.args exceeds maximum depth of " .. tostring(PARK_ARM_MAX_DEPTH))
    end
    if state.active[value] then
        return nil, park_arm_invalid("park arm.args contains a cycle")
    end

    state.active[value] = true
    local copied = table.create(0, 0)
    -- Raw iteration deliberately ignores __pairs and other metatable behavior.
    for key, child in next, value do
        local key_type = type(key)
        if key_type ~= "string" and not (
            key_type == "number" and key > 0 and key < math.huge and key % 1 == 0
        ) then
            state.active[value] = nil
            return nil, park_arm_invalid("park arm.args contains an unsupported table key")
        end

        state.entries = state.entries + 1
        if state.entries > PARK_ARM_MAX_ENTRIES then
            state.active[value] = nil
            return nil, park_arm_invalid("park arm.args exceeds maximum entry count of " .. tostring(PARK_ARM_MAX_ENTRIES))
        end

        local copied_child, child_err = snapshot_park_value(child, depth + 1, state)
        if child_err then
            state.active[value] = nil
            return nil, child_err
        end
        copied[key] = copied_child
    end
    state.active[value] = nil
    return copied, nil
end

local function snapshot_park_args(args: any): (any, any?)
    return snapshot_park_value(args or table.create(0, 0), 1, {
        active = {},
        entries = 0,
    })
end

local function merge_metadata(existing, new_fields)
    local existing_count = 0
    local new_count = 0

    if type(existing) == "table" then
        for _ in pairs(existing) do
            existing_count = existing_count + 1
        end
    end

    if type(new_fields) == "table" then
        for _ in pairs(new_fields) do
            new_count = new_count + 1
        end
    end

    local result = table.create(0, existing_count + new_count)

    if type(existing) == "table" then
        for k, v in pairs(existing) do
            result[k] = v
        end
    end
    if type(new_fields) == "table" then
        for k, v in pairs(new_fields) do
            result[k] = v
        end
    end
    return result
end

local function create_transform_env(raw_inputs)
    local input_count = 0
    for _ in pairs(raw_inputs) do
        input_count = input_count + 1
    end

    local inputs_by_key = table.create(0, input_count)
    local default_content = nil

    for key, input_data in pairs(raw_inputs) do
        inputs_by_key[key] = input_data.content

        if key == "default" or key == "" then
            default_content = input_data.content
        end
    end

    local primary_input
    if input_count == 1 then
        for _, content in pairs(inputs_by_key) do
            primary_input = content
            break
        end
    else
        primary_input = default_content
    end

    return {
        input = primary_input,
        inputs = inputs_by_key
    }
end

local function resolve_dataflow_references(self, value)
    if type(value) ~= "table" then
        return value
    end

    if value._dataflow_ref then
        local reader = (self._deps.data_reader.with_dataflow(self.dataflow_id) :: any)
            :with_data(value._dataflow_ref)
            :fetch_options({ replace_references = true })

        local data = reader:one()
        if data and data.content then
            if data.content_type == consts.CONTENT_TYPE.JSON and type(data.content) == "string" then
                local parsed, _ = json.decode(data.content)
                return parsed or data.content
            end
            return data.content
        end
        return value
    end

    if #value > 0 and value[1] and value[1]._dataflow_ref then
        local resolved = {}
        for i, item in ipairs(value) do
            resolved[i] = resolve_dataflow_references(self, item)
        end
        return resolved
    end

    return value
end

local function parse_signal_timeout(timeout_value: any)
    if timeout_value == nil then
        return nil, nil
    end

    local duration: any = nil
    local err: any = nil

    if type(timeout_value) == "number" then
        if timeout_value ~= timeout_value or timeout_value == math.huge or timeout_value == -math.huge then
            return nil, consts.ERROR.SIGNAL_TIMEOUT_INVALID .. ": expected a finite millisecond number"
        end
        duration, err = time.parse_duration(timeout_value * time.MILLISECOND)
    elseif type(timeout_value) == "string" then
        duration, err = time.parse_duration(timeout_value)
    else
        return nil, consts.ERROR.SIGNAL_TIMEOUT_INVALID .. ": expected string duration or millisecond number"
    end

    if err then
        return nil, consts.ERROR.SIGNAL_TIMEOUT_INVALID .. ": " .. tostring(timeout_value)
    end

    if not duration or duration:nanoseconds() <= 0 then
        return nil, consts.ERROR.SIGNAL_TIMEOUT_INVALID .. ": must be greater than zero"
    end

    return duration, nil
end

function node.new(args, deps: NodeDeps?)
    if not args then
        return nil, "Node args required"
    end
    if not args.node_id or not args.dataflow_id then
        return nil, "Node args must contain node_id and dataflow_id"
    end

    local effective_deps = deps or default_deps

    local yield_reply_topic = consts.MESSAGE_TOPIC.YIELD_REPLY_PREFIX .. args.node_id
    local yield_channel = effective_deps.process.listen(yield_reply_topic)

    local instance = {
        node_id = args.node_id,
        dataflow_id = args.dataflow_id,
        node = args.node or {},
        path = args.path or table.create(1, 0),
        approval_guard = args.approval_guard,

        _config = (args.node and args.node.config) or {},
        data_targets = (args.node and args.node.config and args.node.config.data_targets) or table.create(0, 0),
        error_targets = (args.node and args.node.config and args.node.config.error_targets) or table.create(0, 0),

        _metadata = (args.node and args.node.metadata) or {},
        _queued_commands = table.create(10, 0),
        _created_data_ids = table.create(5, 0),
        _cached_inputs = nil,

        _yield_channel = yield_channel,
        _yield_reply_topic = yield_reply_topic,
        _last_yield_id = nil,

        _deps = effective_deps
    }

    if not instance.path[1] or instance.path[1] ~= args.node_id then
        table.insert(instance.path, args.node_id)
    end

    return setmetatable(instance, mt) :: any, nil
end

function methods:config()
    return self._config
end

function methods:metadata()
    return self._metadata
end

function methods:_transform_inputs_with_expr(raw_inputs, transform_config)
    local env = create_transform_env(raw_inputs)

    if type(transform_config) == "string" then
        local content, err = expr.eval(transform_config, env)
        if err then
            return nil, "Input transformation failed: " .. tostring(err)
        end
        return {
            ["default"] = {
                content = content,
                metadata = {},
                key = "default",
                discriminator = nil
            }
        }, nil
    end

    if type(transform_config) ~= "table" then
        return nil, "Node [" .. self.node_id .. "] input_transform must be string or table"
    end

    local field_count = 0
    for _ in pairs(transform_config :: {[string]: string}) do
        field_count = field_count + 1
    end

    local result = table.create(0, field_count)
    for field_name, expression in pairs(transform_config :: {[string]: string}) do
        if type(expression) ~= "string" then
            return nil, "Transform failed for " .. field_name .. ": expression must be a string"
        end

        local content, err = expr.eval(expression, env)
        if err then
            return nil, "Transform failed for " .. field_name .. ": " .. tostring(err)
        end
        -- A field whose expression resolves to nil is an input that does not
        -- exist: consumers see it exactly like an input that was never
        -- delivered, matching raw-input presence semantics.
        if content ~= nil then
            result[field_name] = {
                content = content,
                metadata = {},
                discriminator = field_name
            }
        end
    end
    return result, nil
end

function methods:_load_raw_inputs()
    local ok, input_data_or_err = pcall(function()
        return (self._deps.data_reader.with_dataflow(self.dataflow_id) :: any)
            :with_nodes(self.node_id)
            :with_data_types(consts.DATA_TYPE.NODE_INPUT)
            :fetch_options({ replace_references = true })
            :all()
    end)
    if not ok then
        return nil, "Node [" .. self.node_id .. "] failed to query inputs: " .. tostring(input_data_or_err)
    end

    local input_data = input_data_or_err

    local inputs_map = table.create(0, #input_data)

    for _, input in ipairs(input_data) do
        local parsed_content = input.content

        if input.content_type == consts.CONTENT_TYPE.JSON and type(input.content) == "string" then
            local parsed, err = json.decode(input.content)
            if not err then
                parsed_content = parsed
            end
        end

        local map_key = input.discriminator or input.key or "default"
        inputs_map[map_key] = {
            content = parsed_content,
            metadata = input.metadata or {},
            key = input.key,
            discriminator = input.discriminator,
            data_id = input.data_id,
            content_type = input.content_type
        }
    end

    return inputs_map, nil
end

function methods:inputs()
    if self._cached_inputs then
        return self._cached_inputs, nil
    end

    local raw_inputs, raw_inputs_err = self:_load_raw_inputs()
    if raw_inputs_err then
        return nil, raw_inputs_err
    end

    local transform_config = self._config.input_transform
    if transform_config then
        local transformed, err = self:_transform_inputs_with_expr(raw_inputs, transform_config)
        if err then
            return nil, err
        end
        self._cached_inputs = transformed
        return transformed, nil
    end

    self._cached_inputs = raw_inputs
    return raw_inputs, nil
end

function methods:input(key)
    if not key then
        return nil, "Input key is required"
    end

    local inputs_map, err = self:inputs()
    if err then
        return nil, err
    end
    return inputs_map[key], nil
end

function methods:with_child_nodes(definitions)
    if not definitions or type(definitions) ~= "table" then
        return nil, "Child definitions required"
    end

    local child_ids = table.create(#definitions, 0)

    for i, definition in ipairs(definitions) do
        if type(definition) ~= "table" then
            return nil, "Invalid child definition at index " .. i
        end

        local node_type = definition.node_type
        if type(node_type) ~= "string" or node_type == "" then
            return nil, "Child definition at index " .. i .. " missing node_type"
        end

        local child_id = definition.node_id or uuid.v7()
        child_ids[i] = child_id

        table.insert(self._queued_commands, {
            type = consts.COMMAND_TYPES.CREATE_NODE,
            payload = {
                node_id = child_id,
                node_type = node_type,
                parent_node_id = self.node_id,
                status = definition.status or consts.STATUS.PENDING,
                config = definition.config,
                metadata = definition.metadata
            }
        })
    end

    return child_ids, nil
end

local function build_data_command(self, data_type, content, options)
    if not data_type or data_type == "" then
        return nil, "Node [" .. self.node_id .. "] data type is required"
    end

    if content == nil then
        return nil, "Node [" .. self.node_id .. "] content is required"
    end

    options = options or {}

    local content_type = options.content_type
    if not content_type then
        local content_kind = type(content)
        if content_kind == "table" or content_kind == "number" or content_kind == "boolean" then
            content_type = consts.CONTENT_TYPE.JSON
        else
            content_type = consts.CONTENT_TYPE.TEXT
        end
    end

    local metadata = options.metadata
    if data_type == consts.DATA_TYPE.NODE_INPUT and content_type ~= consts.CONTENT_TYPE.REFERENCE and
        (type(metadata) ~= "table" or type(metadata.author) ~= "table") then
        metadata = merge_metadata(metadata, { author = { kind = "unknown" } })
    end

    return {
        type = consts.COMMAND_TYPES.CREATE_DATA,
        payload = {
            data_id = options.data_id or uuid.v7(),
            data_type = data_type,
            key = options.key,
            content = content,
            content_type = content_type,
            discriminator = options.discriminator,
            node_id = options.node_id,
            metadata = metadata
        }
    }, nil
end

local function queue_data_command(self, command)
    table.insert(self._created_data_ids, command.payload.data_id)
    table.insert(self._queued_commands, command)
end

function methods:data(data_type, content, options)
    local command, err = build_data_command(self, data_type, content, options)
    if err then return nil, err end
    queue_data_command(self, command)
    return self, nil
end

-- Persist an independent row without submitting or retaining unrelated node commands.
function methods:persist_data(data_type, content, options)
    local command, err = build_data_command(self, data_type, content, options)
    if err then return nil, err end
    local result, persist_err = self._deps.commit.execute(self.dataflow_id, uuid.v7(), { command })
    if not result then return nil, persist_err end
    table.insert(self._created_data_ids, command.payload.data_id)
    return self, nil
end

function methods.update_metadata(self: any, updates: any)
    if not updates or type(updates) ~= "table" then
        return self, nil
    end

    self._metadata = merge_metadata(self._metadata, updates)

    local command: any = {
        type = consts.COMMAND_TYPES.UPDATE_NODE,
        payload = {
            node_id = self.node_id,
            metadata = self._metadata
        }
    }

    table.insert(self._queued_commands, command)
    return self, nil
end

function methods.update_config(self: any, updates: any)
    if not updates or type(updates) ~= "table" then
        return self, nil
    end

    self._config = merge_metadata(self._config, updates)

    local command: any = {
        type = consts.COMMAND_TYPES.UPDATE_NODE,
        payload = {
            node_id = self.node_id,
            config = self._config
        }
    }

    table.insert(self._queued_commands, command)
    return self, nil
end

function methods:submit()
    if #self._queued_commands == 0 then
        return true, nil
    end

    local op_id = uuid.v7()
    local success, err = self._deps.commit.submit(self.dataflow_id, op_id, self._queued_commands)

    if success then
        self._queued_commands = table.create(10, 0)
        return true, nil
    else
        return false, err or "unknown"
    end
end

local function durable_yield(self: table, options: any, park: boolean)
    options = options or {}

    local completion_policy = options.completion_policy
    local concurrency_group_key = options.concurrency_group_key
    local max_concurrent_nodes = options.max_concurrent_nodes
    if completion_policy ~= nil or concurrency_group_key ~= nil or max_concurrent_nodes ~= nil then
        if completion_policy ~= "any_group" or type(concurrency_group_key) ~= "string" or
           concurrency_group_key == "" or type(max_concurrent_nodes) ~= "number" or
           max_concurrent_nodes % 1 ~= 0 or max_concurrent_nodes < 1 or max_concurrent_nodes > 1000 then
            return nil, "completion_policy='any_group' requires a non-empty concurrency_group_key and " ..
                "an integer max_concurrent_nodes between 1 and 1000"
        end
    end

    local timer_wait = options.wait_for_timer == true
    if timer_wait then
        if options.wait_for_signal or options.signal_id ~= nil or options.arm ~= nil or
           (options.run_nodes and next(options.run_nodes) ~= nil) or options.timeout ~= nil then
            return nil, "timer wait requires only an absolute timeout_deadline"
        end
        local deadline, deadline_err = time.parse(time.RFC3339NANO, options.timeout_deadline or "")
        if deadline_err or not deadline then return nil, "timer wait requires a valid absolute timeout_deadline" end
    end

    local yield_id = options.yield_id or uuid.v7()
    if type(yield_id) ~= "string" or yield_id == "" then
        return nil, "yield_id must be a non-empty string when provided"
    end
    local op_id = uuid.v7()
    local timeout_duration, timeout_err = parse_signal_timeout(options.timeout)
    if timeout_err then
        return nil, timeout_err
    end

    local timeout_deadline = timer_wait and options.timeout_deadline or nil
    local timeout_ms = nil
    if timeout_duration then
        timeout_deadline = time.now():add(timeout_duration):format(time.RFC3339NANO)
        timeout_ms = timeout_duration:milliseconds()
    end

    local yield_data_id = options.yield_data_id or uuid.v7()
    local yield_command: table = {
        type = consts.COMMAND_TYPES.CREATE_DATA,
        payload = {
            data_id = yield_data_id,
            data_type = consts.DATA_TYPE.NODE_YIELD,
            content = {
                node_id = self.node_id,
                yield_id = yield_id,
                reply_to = self._yield_reply_topic,
                yield_context = {
                    run_nodes = options.run_nodes or table.create(0, 0),
                    completion_policy = options.completion_policy,
                    concurrency_group_key = options.concurrency_group_key,
                    max_concurrent_nodes = options.max_concurrent_nodes,
                    wait_for_signal = options.wait_for_signal,
                    wait_for_timer = options.wait_for_timer,
                    signal_id = options.signal_id,
                    timeout = options.timeout,
                    timeout_ms = timeout_ms,
                    timeout_deadline = timeout_deadline,
                    park_ack = options.wait_for_signal == true or timer_wait,
                    arm = park and options.arm or nil,
                }
            },
            content_type = consts.CONTENT_TYPE.JSON,
            key = yield_id,
            node_id = self.node_id
        }
    }
    table.insert(self._queued_commands, yield_command)
    if type(options.supersede_yield_data_id) == "string" and
       options.supersede_yield_data_id ~= "" and options.supersede_yield_data_id ~= yield_data_id then
        table.insert(self._queued_commands, {
            type = consts.COMMAND_TYPES.DELETE_DATA,
            payload = { data_id = options.supersede_yield_data_id }
        })
    end
    if type(options.supersede_yield_result_data_id) == "string" and
       options.supersede_yield_result_data_id ~= "" then
        table.insert(self._queued_commands, {
            type = consts.COMMAND_TYPES.DELETE_DATA,
            payload = { data_id = options.supersede_yield_result_data_id }
        })
    end

    local submitted, err = self._deps.commit.submit(self.dataflow_id, op_id, self._queued_commands)
    if not submitted then
        return nil, "Failed to submit yield: " .. (err or "unknown")
    end
    self._queued_commands = table.create(10, 0)

    local yield_signal = {
        request_context = {
            yield_id = yield_id,
            node_id = self.node_id,
            reply_to = self._yield_reply_topic
        },
        yield_context = {
            run_nodes = options.run_nodes or table.create(0, 0),
            completion_policy = options.completion_policy,
            concurrency_group_key = options.concurrency_group_key,
            max_concurrent_nodes = options.max_concurrent_nodes,
            wait_for_signal = options.wait_for_signal,
            wait_for_timer = options.wait_for_timer,
            signal_id = options.signal_id,
            timeout = options.timeout,
            timeout_ms = timeout_ms,
            timeout_deadline = timeout_deadline,
            park_ack = options.wait_for_signal == true or timer_wait,
            arm = park and options.arm or nil,
        }
    }

    local success = self._deps.process.send(
        "dataflow." .. self.dataflow_id,
        consts.MESSAGE_TOPIC.YIELD_REQUEST,
        yield_signal
    )

    if not success then
        return nil, "Failed to send yield signal"
    end

    if not self._yield_channel then
        return nil, "Yield channel unavailable"
    end

    local received, ok = self._yield_channel:receive()
    if options.wait_for_signal == true or timer_wait then
        -- The reply topic is stable for the node, so a replacement process can
        -- inherit a queued reply for an earlier yield in the same durable wait.
        -- Ignore stale episodes; the orchestrator replays the durable result to
        -- this yield id after it tracks the replacement request.
        while ok and (type(received) ~= "table" or received.yield_id ~= yield_id) do
            received, ok = self._yield_channel:receive()
        end
    end
    if not ok then return nil, "Yield channel closed" end

    if options.wait_for_signal == true or timer_wait then
        -- Prequeued signal compatibility: the orchestrator may satisfy the
        -- durable wait immediately instead of issuing a separate park ACK.
        if type(received) == "table" and type(received.response_data) == "table" then
            self._last_yield_id = yield_id
            return received.response_data.run_node_results or table.create(0, 0), nil
        end
        if type(received) ~= "table" or received.yield_id ~= yield_id then
            return nil, { code = "PARK_ACK_UNAVAILABLE", message = "park acknowledgement unavailable" }
        end
        if received.parked ~= true then
            if type(received.error) == "table" then return nil, received.error end
            return nil, { code = "PARK_ARM_FAILED", message = tostring(received.error or "unknown") }
        end

        if type(received.response_data) == "table" then
            self._last_yield_id = yield_id
            return received.response_data.run_node_results or table.create(0, 0), nil
        end

        -- The wait is durable and armed when requested. Release this node
        -- process; its signal or indexed deadline reactivates it.
        self._last_yield_id = yield_id
        return nil, nil
    end

    self._last_yield_id = yield_id

    if received and received.response_data then
        return received.response_data.run_node_results or table.create(0, 0), nil
    end

    return table.create(0, 0), nil
end

function methods.yield(self: table, options)
    return durable_yield(self, options, false)
end

-- Persist and track a wait before the orchestrator invokes a declared external arm.
-- The arm runs in the orchestrator's isolated function context under the workflow's
-- frozen authority; node code never receives or manufactures an actor.
function methods.park(self: table, options)
    options = options or {}
    if options.wait_for_signal ~= true then
        return nil, { code = "PARK_SIGNAL_REQUIRED", message = "park requires wait_for_signal=true" }
    end
    if type(options.signal_id) ~= "string" or options.signal_id == "" then
        return nil, { code = "PARK_SIGNAL_REQUIRED", message = "park requires a non-empty signal_id" }
    end
    local arm = options.arm
    if type(arm) ~= "table" or type(arm.ref) ~= "string" or arm.ref == "" then
        return nil, { code = "PARK_ARM_INVALID", message = "park arm.ref must be a non-empty string" }
    end
    if arm.args ~= nil and type(arm.args) ~= "table" then
        return nil, { code = "PARK_ARM_INVALID", message = "park arm.args must be a table" }
    end
    local arm_args, arm_args_err = snapshot_park_args(arm.args)
    if arm_args_err then
        return nil, arm_args_err
    end

    local park_options = {}
    for key, value in pairs(options) do
        park_options[key] = value
    end
    park_options.arm = {
        ref = arm.ref,
        args = arm_args,
    }
    return durable_yield(self, park_options, true)
end

function methods:query()
    return self._deps.data_reader.with_dataflow(self.dataflow_id)
end

local function route_targets(self, content, targets, env, label, target_prefix, default_node_id)
    local commands = table.create(#targets, 0)

    for target_idx, target in ipairs(targets) do
        local target_desc = target_prefix .. "[" .. target_idx .. "]"
        if target.discriminator then
            target_desc = target_desc .. " (discriminator=" .. target.discriminator .. ")"
        end
        if target.node_id then
            target_desc = target_desc .. " -> node[" .. target.node_id .. "]"
        end

        if target.condition then
            local should_create, condition_err = expr.eval(target.condition :: string, env)
            if condition_err then
                return nil, label .. " condition evaluation failed for " .. target_desc .. ": " .. tostring(condition_err)
            end
            if not should_create then
                goto continue
            end
        end

        local routed_content = content
        if target.transform ~= nil then
            local transformed, transform_err = expr.eval(target.transform :: string, env)
            if transform_err then
                return nil, label .. " transform failed for " .. target_desc ..
                    " (expression: " .. tostring(target.transform) .. "): " .. tostring(transform_err)
            end
            routed_content = transformed
        end

        if routed_content == nil then
            return nil, "Node [" .. self.node_id .. "] " .. string.lower(label) .. " content is nil for " .. target_desc ..
                       " (transform: " .. tostring(target.transform or "none") .. ")"
        end

        local command, data_err = build_data_command(self, target.data_type, routed_content, {
            data_id = target.data_id,
            key = target.key,
            discriminator = target.discriminator,
            node_id = target.node_id or default_node_id,
            content_type = target.content_type,
            metadata = target.metadata
        })
        if data_err then
            return nil, "Node [" .. self.node_id .. "] failed to create data for " .. target_desc .. ": " .. data_err
        end
        table.insert(commands, command)

        ::continue::
    end

    return commands, nil
end

local function queue_routes(self, commands)
    local routed_data_ids = table.create(#commands, 0)
    for _, command in ipairs(commands) do
        queue_data_command(self, command)
        table.insert(routed_data_ids, command.payload.data_id)
    end
    return routed_data_ids
end

function methods:_route_outputs(content, targets)
    local resolved_content = resolve_dataflow_references(self, content)
    local inputs_map, inputs_err = self:inputs()
    if inputs_err then
        return nil, "Node [" .. self.node_id .. "] failed to load inputs for output routing: " .. tostring(inputs_err)
    end

    local commands, route_err = route_targets(self, resolved_content, targets or self.data_targets, {
        output = resolved_content,
        input = inputs_map or {},
        inputs = inputs_map or {},
        node = self
    }, "Output", "target", self.node_id)
    if route_err then
        return nil, route_err
    end
    return queue_routes(self, commands), nil
end

-- Prepares every error-target command without queueing, so a routing failure leaves no partial data.
function methods:_prepare_error_routes(error_content)
    return route_targets(self, error_content, self.error_targets, {
        error = error_content,
        node = self
    }, "Error", "error_target", self.node_id)
end

function methods:_submit_final()
    if #self._queued_commands == 0 then
        return true, nil
    end

    local result, err = self._deps.commit.submit(
        self.dataflow_id,
        uuid.v7(),
        self._queued_commands
    )

    self._queued_commands = table.create(10, 0)
    return result ~= nil, err
end

function methods:complete(output_content, message, extra_metadata)
    if extra_metadata then
        local _, meta_err = self:update_metadata(extra_metadata)
        if meta_err then
            return {
                success = false,
                message = "Node [" .. self.node_id .. "] failed to update metadata: " .. (meta_err :: string),
                error = meta_err,
                data_ids = table.create(0, 0)
            }
        end
    end

    if message then
        local _, msg_err = self:update_metadata({ status_message = message })
        if msg_err then
            return {
                success = false,
                message = "Node [" .. self.node_id .. "] failed to set status message: " .. (msg_err :: string),
                error = msg_err,
                data_ids = table.create(0, 0)
            }, msg_err
        end
    end

    local data_ids = table.create(#self.data_targets, 0)
    if output_content ~= nil then
        local routed_ids, route_err = self:_route_outputs(output_content)
        if route_err then
            -- A data-target transform is part of this node's execution.  Returning a
            -- bare failed completion leaves the node result for the orchestrator, but
            -- skips this node's configured error targets entirely.  Route it through
            -- the same failure path as a function error so the Error boundary gets the
            -- original expression message and durable node metadata.
            local failure_message = "Node [" .. self.node_id .. "] failed to route outputs: " .. tostring(route_err)
            local failure_result, failure_err = self:fail(failure_message, failure_message)
            if failure_err then
                return failure_result, failure_err
            end
            return failure_result, failure_message
        end
        data_ids = routed_ids
    end

    local success, err = self:_submit_final()
    if not success then
        return {
            success = false,
            message = "Node [" .. self.node_id .. "] failed to submit final commands: " .. (err or "unknown"),
            error = err,
            data_ids = table.create(0, 0)
        }, err
    end

    return {
        success = true,
        message = message or "Node execution completed successfully",
        data_ids = data_ids
    }
end

function methods:fail(error_details, message, extra_metadata)
    local native_cause = nil
    if type(error_details) == "userdata" then
        message = message or tostring(error_details)
        native_cause = error_details
    elseif type(error_details) == "table" and type(error_details.message) == "userdata" then
        native_cause = error_details.message
    end
    if type(message) == "userdata" then
        native_cause = native_cause or message
        message = tostring(message)
    end
    if native_cause then
        local payload = type(error_details) == "table" and error_details or {
            message = tostring(error_details or message)
        }
        local payload_message = payload.message
        if payload_message == nil or type(payload_message) == "userdata" then
            payload_message = tostring(native_cause)
        end
        error_details = merge_metadata(payload, { message = payload_message, cause = retry.extract_error(native_cause) })
    end

    local error_msg = error_details or "Unknown error"
    local status_msg = message or error_msg

    local error_metadata = {
        status_message = status_msg,
        error = error_msg
    }

    if extra_metadata then
        error_metadata = merge_metadata(error_metadata, extra_metadata)
    end

    -- Error-target expressions read the failure metadata during routing.
    self._metadata = merge_metadata(self._metadata, error_metadata)

    local route_commands = {}
    local routing_failure = nil
    if error_details ~= nil then
        local prepared, route_err = self:_prepare_error_routes(error_details)
        if route_err then
            status_msg = "Node [" .. self.node_id .. "] failed to route errors: " .. tostring(route_err)
            error_msg = { message = status_msg, error = error_msg }
            routing_failure = error_msg
            error_metadata.status_message = status_msg
            error_metadata.error = error_msg
        else
            route_commands = prepared
        end
    end

    self:update_metadata(error_metadata)
    local data_ids = queue_routes(self, route_commands)

    local success, err = self:_submit_final()
    if not success then
        return {
            success = false,
            message = "Node [" .. self.node_id .. "] failed to submit final commands: " .. (err or "unknown"),
            error = err,
            data_ids = table.create(0, 0)
        }, err
    end

    return {
        success = false,
        message = status_msg,
        error = error_msg,
        data_ids = data_ids
    }, routing_failure
end

function methods:command(cmd)
    if not cmd or not cmd.type then
        return nil, "Command must have a type"
    end

    table.insert(self._queued_commands, cmd)
    return self, nil
end

function methods:delete_data(data_id)
    if not data_id or data_id == "" then
        return nil, "Data ID is required"
    end

    local command: any = {
        type = consts.COMMAND_TYPES.DELETE_DATA,
        payload = { data_id = data_id }
    }

    table.insert(self._queued_commands, command)
    return self, nil
end

function methods:find_data(data_type, discriminator)
    local reader = (self._deps.data_reader.with_dataflow(self.dataflow_id) :: any)
        :with_nodes(self.node_id)
        :with_data_types(data_type)

    if discriminator then
        reader = reader:with_data_discriminators(discriminator)
    end

    return reader:all()
end

function methods:created_data_ids()
    return self._created_data_ids
end

return node
