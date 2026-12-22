<p align="center">
    <a href="https://wippy.ai" target="_blank">
        <picture>
            <source media="(prefers-color-scheme: dark)" srcset="https://github.com/wippyai/.github/blob/main/logo/wippy-text-dark.svg?raw=true">
            <img width="30%" align="center" src="https://github.com/wippyai/.github/blob/main/logo/wippy-text-light.svg?raw=true" alt="Wippy logo">
        </picture>
    </a>
</p>
<h1 align="center">Dataflow</h1>
<div align="center">

[![Latest Release](https://img.shields.io/github/v/release/wippyai/dataflow?style=flat-square)][releases-page]
[![License](https://img.shields.io/github/license/wippyai/dataflow?style=flat-square)](LICENSE)
[![Documentation](https://img.shields.io/badge/Wippy-Documentation-brightgreen.svg?style=flat-square)][wippy-documentation]

</div>


[wippy-documentation]: https://docs.wippy.ai
[releases-page]: https://github.com/wippyai/dataflow/releases
[packcli]: https://github.com/wippyai/wippy-releases/releases
[modules-registry]: https://modules.wippy.ai

## Live execution authority

A host with mutable subject authority binds its existing native identity resolver through the Dataflow dependency:

```yaml
parameters:
  - name: userspace.dataflow:execution_authority_imports
    value:
      execution_identity_resolver: app:execution_authority
  - name: userspace.dataflow:refresh_perms
    value: true
```

The imported `library.lua` exports two methods:

```lua
capture(actor, scope) -> authority_context, error
resolve({subject_id, authority_only = true, actor_meta, authority_context}) -> actor, scope, error
```

`capture` receives the current native actor and scope and returns a durable plain table. The host includes the references or descriptors that preserve every explicit narrowing ceiling. It returns an error when a restriction has no durable representation. Dataflow bounds, copies and persists this table as the optional `authority_context` field of its execution frame. The host keeps credentials and authority in its own stores; the frame contains no bearer token.

`resolve` uses the host's existing live authority mechanism, such as native token validation backed by `subject_lookup`. It checks current subject status, memberships and credential restrictions and returns native Security actor/scope objects. The actor ID matches `subject_id`. The scope includes every captured explicit ceiling. Dataflow passes that scope to execution unchanged, which preserves native restrictions attached to its policies. Captured policy IDs do not supply authority when this binding is present.

With both the binding and `refresh_perms: true`, the overseer resolves identity on activation, including Await resume and runtime recovery. Synchronous resolution also uses the host resolver when the ambient frame matches the stored frame. These are execution boundaries; Dataflow does not poll during running nodes or add a provider lookup to each persistence operation. Resolver errors, changed principals, malformed results and missing resolvers for saved restriction contexts fail execution without a policy snapshot fallback.

Both provider methods return errors through their declared result tuple. Dataflow calls them directly and returns provider errors unchanged, preserving native kind, retryability, details and cause. The provider returns an error for operational failures; it does not raise an exception. Dataflow returns `Invalid` for changed principals or malformed binding/results and `Unavailable` when a saved authority context has no configured provider.

The library runs under the calling execution frame. Its declared modules/imports and the host's narrow reconstruction permissions determine access to its authority provider; Dataflow adds no wildcard authority or host-specific permission. The host uses a module-owned authority boundary for protected reads. Calling scopes with a resolver binding allow `registry.get` for `userspace.dataflow:execution_authority_settings`; the module's overseer includes this exact read permission.

The binding defaults to an empty import map and `refresh_perms` defaults to false. With either absent, capture and resolution make no provider calls and existing snapshot frames retain their actor/policy reconstruction behavior. Enabling both also covers existing frames: `authority_context` is absent, and the host uses the existing actor metadata to resolve any stored credential restriction or returns an error if it cannot preserve it. No schema migration or stored-data rewrite occurs. A host keeps its resolver and refresh setting enabled while frames containing its restriction contexts remain runnable; disabling either refuses those frames instead of discarding their saved restrictions.

## Finished workflow deletion

`client:delete_finished(id)` removes a terminal root and its terminal descendants,
including durable inputs, outputs, commits, and nodes. The creator can call it.
An already absent root succeeds. An active member or a node reference from
another family prevents deletion.

A host with the `dataflow.retention` permission on a handler ID can call
`client:list_finished(handler, after, limit)` for a page of finished
root IDs ordered by ID. Pass the last ID as `after` to continue. The host checks
its own references before calling `client:delete_finished(id, handler)`.
Dataflow matches the persisted `resume_handler` metadata or, when absent, the
completion function.
Each deletion commits one whole family. The optional retention service uses the
same deletion for terminal families past `finished_retention_days` whose root
has no owner handler. Diagnostic retention has its own window.

## Synchronous runs in two steps

`client:execute(id, options)` is `client:activate(id, options)` followed by
`client:wait(activation, options)`. A caller that records the start of a run
does it between the two. `activate` checks ownership and persists the activation;
`init_func_id` and `on_complete` belong to it. It returns `{ dataflow_id,
terminal, generation }`, or `terminal = true` and the `status` of a workflow that
has ended. `wait` runs the activation and returns the result `execute` returns;
`fetch_output` belongs to it. When another orchestrator owns the workflow, the
result has `pending = true`.

A caller that does not wait calls `client:release(activation)`, and the overseer
starts the workflow at once. When the caller is gone, the overseer's safety scan
starts it within 30 seconds.

## Workflow failure details

`client:execute` keeps the failure message in `result.error` and the `WorkflowFailed` error message. The optional `error_details` array appears in both the result and the error's details. Each record identifies its node and error. Routed errors also retain the original `node_error` alongside the transformed `error`, preserving the declared output shape. The orchestrator persists these details and includes them in its existing completion hook.

Node failures retain native error kind, message, retryability, and details in the optional `cause` field. The shared `n:fail` boundary converts native errors passed directly, in the payload message, or as the status message into plain data before persistence and error routing. Unknown retryability leaves `cause.retryable` absent. Existing node codes and readable messages remain unchanged. Historical failures without a structured cause retain their existing fields.

Error routes use the same condition, transform, and data validation as output routes. A routing failure queues no data from that routing batch. `n:fail` stores and returns `{ message = <routing failure>, error = <original error> }` in the node's error payload and returns that payload as its second result. The original error retains all its fields, including its native `cause`. Workflow failure details carry the same payload. Valid conditional routes keep their existing behavior.

## Approval guard

A tool can ask for approval before it runs (`meta.approval`, see `wippy/agent`). Nobody can be asked inside a workflow, so a run that an agent started from a chat refuses such a function. The host sets the context key `tool_approval_guard` on the calls it releases:

- `client:create_workflow` stores the key in the run's metadata when the creating context or the given metadata holds it. No metadata update removes it.
- Every node of the run gets it, also after a restart, and passes it on in the context of its calls. A run that such a call creates takes it over. A park arm runs under it too.
- Agent steps refuse the tool call and the agent goes on. A function step, a cycle, a parallel item or reduction step and an agent's exit function get a typed failure: `tool_approval_required`, or `tool_approval_unchecked` when the function's entry can't be read.

A run without the key calls its functions unchecked, as a run started by a person, a schedule or an event does.

`wippy.agent:approval_check` reads the called function's entry with a right of its own, so the run's actor needs no `registry.get` on it. The host must allow the actors of its runs `funcs.call` on `wippy.agent:approval_check`. Without that right a guarded run refuses every function, cycle and parallel step with "could not be checked".

`scripts/direct-calls.sh` lists every place in this module that calls a registry function itself. A new one that calls a function named by an author must ask `approval.refusal` first.

## Func retries

Func config accepts Temporal's `start_to_close_timeout`,
`schedule_to_close_timeout` and `retry_policy` names. Durations are positive
runtime duration strings or millisecond numbers. Both timeouts are absent by
default. Without a policy, a func keeps its single attempt and existing restart
behavior. An empty policy defaults to 1s initial backoff, coefficient 2.0, a maximum
interval of 100 times the initial interval, three attempts (counting the first
attempt), and an empty `non_retryable_error_types` list. An explicit
`maximum_attempts = 0` removes the count limit only when a positive
`schedule_to_close_timeout` bounds the overall retry window.
Agent nodes accept `retry_policy` and `schedule_to_close_timeout`, see
[Agent provider pauses](#agent-provider-pauses). Other node kinds reject these
declarations.

Backoff after attempt n is `min(initial_interval * backoff_coefficient^(n-1),
maximum_interval)`, without jitter. Retries stop at the attempt limit or when the
next attempt starts after the schedule-to-close deadline. That deadline starts
at the first attempt's durable dispatch reservation and includes persistence,
calls and backoff; restarts preserve it. Per-attempt calls use the shorter of
start-to-close and the remaining whole window. Cancellation, native
`retryable == false`, and listed error kinds stop retries in that order. Timeout
cancels the attempt and supplies a retryable `Timeout`; other call errors,
including unknown retryability, retry. Input/validation failures, routing,
`_control` processing and other failures after a successful call do not retry.

Node metadata `func_retry` persists the attempt number, first-attempt time,
in-flight reservation, last structured error and absolute backoff deadline.
Attempts are durable dispatch reservations: a crash immediately after reservation
consumes an attempt. On re-entry, an unfinished reservation becomes retryable
`Unavailable` with an interruption message. Backoff resumes at its original
deadline without consuming an attempt. Retry-enabled function context exposes
`attempt` and a stable `idempotency_key` of `<dataflow_id>:<node_id>` across
attempts and restarts. Calls without a retry policy preserve caller-supplied
context, including existing values for those keys.
Final failure keeps the existing structured `cause` and adds `attempts` and
`last_error`; error routes fire once. Success clears the retry record.

The timer-only yield uses the optional `wait_for_timer` marker with
`timeout_deadline` in the existing durable yield context. It accepts no signal
address, appears in no pending-signal inspection and completes only at its
deadline. The existing atomic wake index and passivation paths release both node
and orchestrator processes during backoff, including waits of an hour or more.
Stored yields without the marker keep their existing behavior. See
[the flow specification](flow/flow.spec.md#func-attempt-timeouts-and-retry-policy)
for the declaration and exact defaults.

## Agent provider pauses

An agent node with a `retry_policy` waits when its model provider refuses a step
for the moment, with the same durable backoff as a func. A step retries when the
error is `retryable` and its kind is `Unavailable`, `RateLimited` or `Timeout`;
every other refusal fails the node at once. Without a policy a refused step fails
the node, and a synchronous caller gets the error directly.

Each step has its own attempts and its own window. The window starts with the
step's first attempt. Committed actions, observations and tool results stay: only
the refused model call runs again. The record of a retried step is `func_retry`
with the iteration in `step`, and its backoff yield is
`<node_id>:retry:<step>:<attempt>`. While the node waits, no node or orchestrator
process runs and `status_message` says in fixed words that the provider is
unavailable, limits requests or did not answer; the next attempt replaces it. The
provider's own text stays in the retry record and the final failure.

Lifecycle hooks follow the attempts. `before_step` runs again for each attempt of
a step. `activate` runs again each time the node resumes after a wait, without a
`deactivate` before it. Hooks with outside effects key them on the node and the
iteration.

The final failure has the code `AGENT_EXEC_FAILED`, the typed `cause`, `attempts`
and `last_error`. After more than one attempt its message ends with the number of
attempts and the seconds since the first one. A caller that needs its answer in
the same call leaves the policy out: `client:execute` returns while the run waits.
Delegated agents take the policy of the node that delegates.
