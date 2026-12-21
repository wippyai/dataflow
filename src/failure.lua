local failure = {}

-- Puts context in front of the text of a cause. A structured cause keeps its
-- kind, retryability and details.
function failure.prefix(context: string, cause: any): any
    local message = context .. tostring(cause)
    if type(cause) ~= "userdata" then return message end
    return errors.new({ message = message, kind = cause:kind(), retryable = cause:retryable(), details = cause:details() })
end

return failure
