-- SPDX-License-Identifier: Apache-2.0
-- Stands in for the native http module: gives a handler its request and keeps
-- what the handler answers.
local http = require("http")

type Map = { [string]: any }

local M = {STATUS = http.STATUS, CONTENT = http.CONTENT}
M.state = {} :: Map

function M.request(): any
    local req: any = {}
    function req:query(name: string): string? return (M.state.query or {})[name] end
    function req:param(name: string): string? return (M.state.params or {})[name] end
    return req
end

function M.response(): any
    local res: any = {}
    function res:set_status(status: any) M.state.status = status end
    function res:set_content_type(_: any) end
    function res:write_json(body: any) M.state.body = body end
    return res
end

return M
