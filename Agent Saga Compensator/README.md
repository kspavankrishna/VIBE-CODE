# Agent Saga Compensator

When an AI agent opens a branch, creates a cloud resource and posts to Slack, then fails on step four, someone has to undo steps one to three in the right order. This is an Erlang/OTP saga runner that does that for you, with a crash safe write ahead journal, in doubt handling for timeouts and stable idempotency keys for every call.

**Language:** Erlang | **Lines:** 1574 | **Added:** 2026-12-02

## What this solves

Agents and workflow engines now do real work against real systems. A single "ship this fix" task might create a git branch, push a commit, open a pull request, provision a preview environment, post a link to a channel and charge a usage meter. Each of those is a side effect in a different system with its own API, its own failure modes and no shared transaction. When step five fails you are left with a half finished world: a dangling branch, a preview environment billing by the hour and a PR nobody will ever merge.

The standard answer is the saga pattern. Every forward step has a compensating step that undoes it. When something fails you run the compensations in reverse. Most saga code you find online stops there. That version breaks in production in a handful of predictable ways:

1. **A timeout is treated as a failure.** The HTTP call to create the environment timed out, so the code assumes nothing happened and skips its compensation. The environment was created anyway. Now it leaks forever.
2. **The process dies mid step.** The node restarts while step three is in flight. On restart nobody knows whether step three happened, so either it gets run twice or it never gets undone.
3. **Retries create duplicates.** Retrying "create PR" without an idempotency key gives you two PRs.
4. **Compensations fail too.** Deleting the branch returns 503. Naive code either gives up silently or loops forever.
5. **Some steps cannot be undone.** Once you send the email or charge the card, rolling back is not an option. Steps after that point must be pushed forward, not reversed.
6. **The code changed between crash and restart.** The saga definition on disk now has different steps than the one that was running. Replaying the old journal against the new plan compensates the wrong things.

Agent Saga Compensator handles all six explicitly. It is a single gen_server you drop into any OTP application, plus a behaviour your saga module implements.

## Why I built it

I kept seeing the same failure in agent runs: the model would do three useful things, hit an error on the fourth, report the error and stop. The three useful things stayed behind as garbage. Asking the model to clean up after itself does not work reliably, because the cleanup needs the exact IDs it created, needs to happen even if the agent process died and needs to happen in dependency order. That is a job for boring durable infrastructure, not for a prompt.

Erlang was the obvious fit. Each saga runs in its own process, each external call runs in its own killable worker and the coordinator is a single serialised owner of the journal. Supervision, links and monitors give you the failure detection for free. What OTP does not give you is the saga logic, the journal format or the in doubt rules, so that is what this file adds.

## When to use it

Use it when an agent or a backend workflow performs two or more side effects in different systems and you need all or nothing behaviour across them. Typical cases:

- An AI coding agent that creates branches, PRs, CI runs and preview deployments.
- Tool calling agents that book, reserve or provision things across several APIs.
- Infra automation that creates DNS records, certificates, buckets and IAM bindings as one unit.
- Billing flows where a reservation must be released if a later step fails.

Do not use it when one database transaction already covers everything. Do not use it if your steps cannot be made idempotent, because no saga runner can save you from a non idempotent call that times out. Do not use it as a general job queue either, since it is built for correctness of a bounded number of concurrent multi step operations, not for millions of tiny jobs per second.

## How it works

### The saga module

You write a module that implements the `'AgentSagaCompensator'` behaviour:

- `steps(Input)` returns the plan, a list of atoms or maps. A map can set `kind`, `timeout_ms`, `max_attempts`, `compensate_attempts` and `on_doubt`.
- `forward(Step, Ctx)` performs the effect and returns `{ok, Result}`, `{retry, Why}`, `{retry, Why, DelayMs}` or `{error, Why}`.
- `compensate(Step, Ctx)` undoes it and returns `ok`, `{retry, ...}` or `{error, Why}`.
- `probe(Step, Ctx)` is optional. It answers "did the forward call with this idempotency key actually land?" with `{applied, Result}`, `not_applied` or `unknown`.

`validate_plan/2` checks the plan before anything runs. Step names must be unique atoms, unknown options are rejected (so a typo like `timout_ms` fails loudly) and the order must read compensatable steps, then at most one `pivot`, then only `retriable` steps. That is the classic saga shape: everything before the pivot can be undone, the pivot is the point of no return and everything after it is retried forward until it succeeds. `check_order/2` enforces this and reports `compensatable_after_commit_point` or `pivot_after_commit_point` when it is violated.

### The context every callback receives

`ctx/5` builds a map with `saga_id`, `step`, `attempt`, `timeout_ms`, `input`, `results` (the stored result of every step that finished so far), `in_doubt`, `idempotency_key` and `forward_key`. The key comes from `idempotency_key/3` and is simply the saga id plus the step name, with `:undo` appended for compensations. `forward_key` is always the forward call's key, so a compensation for an in doubt step can look up what the forward call may have created. It never changes across retries, restarts or resumes, so you can pass it straight into an `Idempotency-Key` header and the remote API will deduplicate for you. Saga ids are restricted to letters, digits, dot, dash and underscore so the key is always safe in a header.

### Write ahead journal

Every state change is one record in an append only file. `encode/4` serialises `{SagaId, WallMs, Event}` and `frame_of/1` wraps it as a 32 bit length, a CRC32 and the payload. `append/2` writes the frame and calls `file:datasync` before the coordinator replies, so the runner never calls an external API until the intent to call it is on disk. The sequence for a step is always `{intent, Step, Attempt}`, the call, then `{done, Step, Result}`. The test `happy_path_and_write_ahead_order` asserts that exact order straight from the file.

On startup `parse_journal/1` and `parse_frames/3` read the file back. The rules are strict on purpose:

- A frame cut short by end of file, or a bad CRC on the very last frame, is a torn final write. With the default `on_torn_tail => truncate` the file is truncated to the last good frame and the dropped byte count shows up in `stats/1` as `torn_tail_bytes`. With `refuse` startup fails with `{torn_tail, ...}` so an operator can look first.
- A bad frame with valid data after it is real corruption. Startup fails with `{corrupt_frame_at, Offset}`. It never guesses.
- The file starts with the magic `ASCJ` and a format version, so pointing it at the wrong file fails cleanly.

Replaying is done by `replay/2` using the same pure `apply_event/3` and `step_apply/2` functions that the live path uses, so a restart rebuilds exactly the state memory had. Each transition, such as "step failed, switch to compensating", is a single record, which means there is no window where half a transition is on disk.

### Runners and workers

`schedule/1` starts at most `max_running` runner processes. Each runner walks the plan in `forward_all/2`, calling `attempt_forward/3` per step. `invoke/4` runs your callback in a separate linked worker with a hard deadline. If the deadline passes the worker is killed. If the coordinator dies the runner kills its worker and exits, so nothing keeps calling external APIs without a journal behind it.

`classify/2` turns raw outcomes into decisions. This is the core rule of the whole module: for `forward`, a timeout, a crash, a worker exit or a malformed return is **in doubt**, not a failure. The effect may have happened. Only an explicit `{error, Why}` or exhausted `{retry, ...}` counts as a definite "did not happen".

### In doubt resolution

`resolve_doubt/4` handles the in doubt case:

1. If the step set `on_doubt => probe`, call `probe/2`. `{applied, Result}` records the step as done and moves on. `not_applied` journals `{probed, Step, not_applied}` and retries with the same key.
2. Otherwise, for a compensatable step, journal `{doubt, Step, Why}` and compensate it along with everything before it. The compensation gets `in_doubt => true` so it knows the thing it is deleting may not exist and should treat "not found" as success.
3. For a pivot or retriable step, retry forward with the same idempotency key until `max_attempts`, then park with `{in_doubt, Step, Why}`.

After a crash, a step whose last record is an intent with no outcome is treated the same way, with the reason `recovered_after_restart`.

### Compensation

`compensate_all/1` collects every compensatable step that is done, in doubt or partially compensated, in reverse plan order. `attempt_compensate/3` retries `{retry, ...}`, timeouts and crashes with full jitter backoff from `backoff_ms/3` (or the server supplied delay, capped by `retry_after_cap_ms`). An explicit `{error, Why}` from a compensation means a human is needed, so the saga parks with `{compensation_rejected, Step, Why}`. Running out of attempts parks with `{compensation_exhausted, Step, Why}`. Compensation is strict: it never skips a stuck step to undo an earlier one, because earlier resources are usually dependencies of later ones.

### Parking, resuming, cancelling

A parked saga holds its place and releases anyone waiting in `await/3`. `resume/2` re-derives the plan, refuses with `{plan_drift, OldHash, NewHash}` if the step names or kinds changed, journals `{resumed}`, resets attempt counters and continues from where it stopped. `cancel/2` journals `{cancel_requested}`. The runner honours it at the next step boundary by compensating everything done so far. After the pivot has started, cancel returns `{error, past_commit_point}`, because undoing is no longer possible.

### Plan drift and recovery

`plan_hash/1` hashes the ordered list of step names and kinds with `erlang:phash2`, which is stable across machines and ERTS versions. On restart `recover_one/2` recomputes it. If it differs the saga is parked with `{plan_drift, ...}` instead of being compensated against a plan it was not running.

### Bounded memory and compaction

Finished sagas move to a terminal map capped by `retain_terminal`. `maybe_compact/1` rewrites the journal when it is above `compact_min_bytes` and less than half of it is live. `do_compact/1` writes live events plus a small `{tomb, Outcome, Failure}` record per retained terminal saga into a sibling file, fsyncs it and renames it over the original. The tombstones keep `run/4` idempotent across restarts: running an id that already completed returns `{ok, {existing, completed}}` instead of doing the work again.

Oversized terms never bloat the journal. If a result or reason exceeds `max_term_bytes`, `shrink/2` replaces it with a marker such as `{oversize_result, Bytes}` while keeping the leading tags of reasons. An input that is too large is rejected up front with `{input_too_large, Bytes}`.

## Usage

Compile the behaviour first, then your saga module:

```bash
erlc -o ebin AgentSagaCompensator.erl
erlc -pa ebin -o ebin AgentSagaCompensatorTest.erl
erl -noshell -pa ebin -eval "'AgentSagaCompensatorTest':run_and_halt()."
```

That runs the 25 scenario tests: crash recovery mid step, torn tails, corruption, plan drift, cancel before and after the pivot, compensation parking and resume, retention and compaction. `AgentSagaCompensatorTest` also doubles as a complete example of the behaviour.

A saga module for an agent that opens a preview environment:

```erlang
-module(preview_saga).
-behaviour('AgentSagaCompensator').
-export([steps/1, forward/2, compensate/2, probe/2]).

steps(_Input) ->
    [create_branch,
     #{name => create_env, timeout_ms => 60000, on_doubt => probe},
     #{name => post_link, kind => pivot},
     #{name => record_audit, kind => retriable}].

forward(create_branch, #{input := #{repo := Repo}, idempotency_key := Key}) ->
    case git_api:create_branch(Repo, Key) of
        {ok, Ref} -> {ok, Ref};
        {error, conflict} -> {error, branch_exists};
        {error, {http, 429, RetryAfterMs}} -> {retry, rate_limited, RetryAfterMs};
        {error, Other} -> {retry, Other}
    end;
forward(create_env, #{results := #{create_branch := Ref}, idempotency_key := Key}) ->
    env_api:create(Ref, Key);
forward(post_link, #{results := #{create_env := EnvUrl}}) ->
    chat_api:post(EnvUrl);
forward(record_audit, Ctx) ->
    audit_log:write(Ctx).

compensate(Step, #{results := Results, forward_key := Key}) ->
    case maps:find(Step, Results) of
        {ok, Created} -> undo(Step, Created);
        error -> undo_by_key(Step, Key)
    end.

undo(create_branch, Ref) -> git_api:delete_branch(Ref);
undo(create_env, EnvUrl) -> env_api:delete(EnvUrl).

undo_by_key(create_branch, Key) -> git_api:delete_branch_by_key(Key);
undo_by_key(create_env, Key) -> env_api:delete_by_key(Key).

probe(create_env, #{idempotency_key := Key}) ->
    case env_api:find_by_key(Key) of
        {ok, EnvUrl} -> {applied, EnvUrl};
        not_found -> not_applied;
        _ -> unknown
    end.
```

`git_api`, `env_api`, `chat_api` and `audit_log` stand for your own client modules. Then start the coordinator (usually under your supervisor) and run sagas:

```erlang
{ok, Pid} = 'AgentSagaCompensator':start_link({local, sagas},
                #{journal => "/var/lib/myapp/sagas.journal", max_running => 32}),
{ok, started} = 'AgentSagaCompensator':run(sagas, <<"agent-run-8812">>, preview_saga,
                                           #{repo => <<"acme/web">>}),
{ok, #{phase := Phase}} = 'AgentSagaCompensator':await(sagas, <<"agent-run-8812">>, 120000),
'AgentSagaCompensator':status(sagas, <<"agent-run-8812">>),
'AgentSagaCompensator':cancel(sagas, <<"agent-run-8812">>),
'AgentSagaCompensator':resume(sagas, <<"agent-run-8812">>),
'AgentSagaCompensator':list(sagas),
'AgentSagaCompensator':stats(sagas),
'AgentSagaCompensator':compact(sagas),
{ok, Records, Info} = 'AgentSagaCompensator':read_journal("/var/lib/myapp/sagas.journal").
```

`Phase` is `completed`, `compensated` or `parked`. A step missing from `results` during compensation was in doubt: the call went out but no result came back. That is why the example falls back to deleting by `forward_key`. Each client call is expected to return `ok`, `{retry, Why}` or `{error, Why}` in the shape the behaviour asks for.

Options for `start/1`, `start_link/1` and `start_link/2`: `journal` (required), `sync` (default `true`), `max_running` (64), `retain_terminal` (10000), `backoff_base_ms` (200), `backoff_cap_ms` (30000), `retry_after_cap_ms` (300000), `max_term_bytes` (65536), `compact_min_bytes` (8 MB), `on_event` (a `fun(SagaId, Event)` for metrics, OTel spans or audit, called after each durable write), `on_torn_tail` (`truncate` or `refuse`) and `auto_resume` (`true`; with `false` recovered sagas park as `recovered_awaiting_resume`). Unknown options are rejected.

## Notes

- Tested on Erlang/OTP 25. It uses only `kernel` and `stdlib`, no external dependencies.
- Your `forward` and `compensate` calls must be idempotent under the key they receive. That is the contract that makes in doubt retries and crash recovery safe. Compensations should treat "already gone" as `ok`.
- `steps/1` runs inside the coordinator, so it must be pure and fast. Derive the plan from the input only.
- Atoms in the journal are decoded without the `safe` flag because step names and module names may not be loaded yet at boot. The journal is your own file. Do not point it at untrusted data.
- With `sync => false` you trade durability for speed: a power cut can lose the last records. A lost intent means a step can run without a matching compensation record. Keep it on in production.
- Compaction renames over the journal atomically, but Erlang has no portable directory fsync. On ext4 and XFS with default mount options this is fine. On exotic filesystems compaction leaves the old file in place after a power cut.
- After a journal write failure the coordinator goes degraded and refuses new work and further steps instead of acting without a record. Restart it once the disk is healthy and the torn tail logic picks up where it left off.
- The duplicate run guarantee lasts as long as the terminal entry is retained. Size `retain_terminal` to cover your longest client retry window.
- Not distributed. Run one coordinator per journal. If you need failover, put the journal on a volume that moves with the leader. Only start the coordinator on the node holding the leadership lease.
- The tests write throwaway journals under `TMPDIR`.
