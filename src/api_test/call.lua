-- SPDX-License-Identifier: Apache-2.0
-- Runs one API handler under the calling actor and returns its answer.
local http = require("http")

local HANDLERS: { [string]: any } = {
    list_dataflows = require("list_dataflows"),
    get_dataflow = require("get_dataflow"),
    get_dataflow_nodes = require("get_dataflow_nodes"),
}

local function run(name: string, request: any): any
    http.state = {query = request.query, params = request.params}
    HANDLERS[name].handler()
    return {status = http.state.status, body = http.state.body}
end

return {run = run}
