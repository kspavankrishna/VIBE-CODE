-module('AgentSagaCompensator').
-behaviour(gen_server).

-export([start/1, start_link/1, start_link/2, stop/1]).
-export([run/4, await/3, status/2, cancel/2, resume/2, list/1, stats/1, compact/1]).
-export([validate_plan/2, read_journal/1]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2]).

-callback steps(Input :: term()) -> [atom() | map()].
-callback forward(Step :: atom(), Ctx :: map()) ->
    {ok, term()} | {retry, term()} | {retry, term(), non_neg_integer()} | {error, term()}.
-callback compensate(Step :: atom(), Ctx :: map()) ->
    ok | {retry, term()} | {retry, term(), non_neg_integer()} | {error, term()}.
-callback probe(Step :: atom(), Ctx :: map()) -> {applied, term()} | not_applied | unknown.
-optional_callbacks([probe/2]).

-define(HEADER, <<"ASCJ", 1:16>>).
-define(HEADER_BYTES, 6).
-define(MAX_SAGA_ID_BYTES, 200).
-define(CALL_TIMEOUT, 30000).
-define(DEFAULT_TIMEOUT_MS, 30000).
-define(DEFAULT_FORWARD_ATTEMPTS, 3).
-define(DEFAULT_RETRIABLE_ATTEMPTS, 20).
-define(DEFAULT_COMPENSATE_ATTEMPTS, 8).
-define(TOMB_ESTIMATE_BYTES, 96).
-define(MAX_TERM_CEILING, 16#3FFFFFFF).
-define(STEP_KEYS, [name, kind, timeout_ms, max_attempts, compensate_attempts, on_doubt]).
-define(STEP_KINDS, [compensatable, pivot, retriable]).
-define(RUNNER_CFG_KEYS, [backoff_base_ms, backoff_cap_ms, retry_after_cap_ms]).
-define(DEFAULTS, #{sync => true,
                    max_running => 64,
                    retain_terminal => 10000,
                    backoff_base_ms => 200,
                    backoff_cap_ms => 30000,
                    retry_after_cap_ms => 300000,
                    max_term_bytes => 65536,
                    compact_min_bytes => 8388608,
                    on_event => undefined,
                    on_torn_tail => truncate,
                    auto_resume => true}).

-record(saga, {id, module, input, plan, plan_hash,
               phase = forward, parked_from, parked_reason, failure,
               cancel = false, steps = #{}, created, updated,
               events = [], bytes = 0, runner}).

-record(st, {path, fd, cfg, bytes = 0,
             sagas = #{}, terminal = #{}, order = queue:new(),
             running = #{}, queue = queue:new(), waiters = #{},
             degraded, torn_bytes = 0, orphans = 0, compactions = 0}).

%%% ------------------------------------------------------------------
%%% Public API
%%% ------------------------------------------------------------------

start(Opts) -> gen_server:start(?MODULE, Opts, []).

start_link(Opts) -> gen_server:start_link(?MODULE, Opts, []).

start_link(Name, Opts) -> gen_server:start_link(Name, ?MODULE, Opts, []).

stop(Server) -> gen_server:stop(Server).

run(Server, SagaId, Module, Input) ->
    gen_server:call(Server, {run, SagaId, Module, Input}, infinity).

await(Server, SagaId, Timeout) ->
    try gen_server:call(Server, {await, SagaId}, Timeout)
    catch exit:{timeout, _} -> {error, timeout}
    end.

status(Server, SagaId) -> gen_server:call(Server, {status, SagaId}, ?CALL_TIMEOUT).

cancel(Server, SagaId) -> gen_server:call(Server, {cancel, SagaId}, ?CALL_TIMEOUT).

resume(Server, SagaId) -> gen_server:call(Server, {resume, SagaId}, ?CALL_TIMEOUT).

list(Server) -> gen_server:call(Server, list, ?CALL_TIMEOUT).

stats(Server) -> gen_server:call(Server, stats, ?CALL_TIMEOUT).

compact(Server) -> gen_server:call(Server, compact, infinity).

read_journal(Path) ->
    case file:read_file(Path) of
        {ok, Bin} ->
            case parse_journal(Bin) of
                {ok, Recs, Good, Tail} ->
                    {ok, [{Sid, Ms, Ev} || {Sid, Ms, Ev, _} <- Recs],
                     #{valid_bytes => Good, tail => Tail}};
                {error, _} = Err -> Err
            end;
        {error, Why} -> {error, {journal_read_failed, Why}}
    end.

validate_plan(Module, Steps) when is_list(Steps), Steps =/= [] ->
    _ = code:ensure_loaded(Module),
    try
        Norm = [normalize_step(Module, S) || S <- Steps],
        Names = [N || #{name := N} <- Norm],
        case Names -- lists:usort(Names) of
            [] -> ok;
            Dups -> throw({duplicate_step_names, lists:usort(Dups)})
        end,
        ok = check_order(Norm, before_commit),
        {ok, Norm}
    catch
        throw:Why -> {error, Why}
    end;
validate_plan(_Module, Other) ->
    {error, {plan_must_be_a_nonempty_list, Other}}.

%%% ------------------------------------------------------------------
%%% gen_server
%%% ------------------------------------------------------------------

init(Opts) ->
    process_flag(trap_exit, true),
    case parse_opts(Opts) of
        {error, Why} ->
            {stop, Why};
        {ok, Cfg = #{journal := Path}} ->
            case open_journal(Path, maps:get(on_torn_tail, Cfg)) of
                {error, Why} ->
                    {stop, Why};
                {ok, Fd, Recs, Bytes, Torn} ->
                    case Torn > 0 of
                        true -> logger:warning("saga journal ~ts: dropped ~b torn tail bytes",
                                               [Path, Torn]);
                        false -> ok
                    end,
                    St0 = #st{path = Path, fd = Fd, cfg = Cfg, bytes = Bytes, torn_bytes = Torn},
                    St1 = lists:foldl(fun replay/2, St0, Recs),
                    St2 = recover_live(St1),
                    {ok, schedule(St2)}
            end
    end.

handle_call({run, Sid, Module, Input}, _From, St) ->
    case check_run(Sid, St) of
        {existing, Label} ->
            {reply, {ok, {existing, Label}}, St};
        {error, _} = Err ->
            {reply, Err, St};
        ok ->
            case derive_plan(Module, Input) of
                {error, _} = Err -> {reply, Err, St};
                {ok, Plan, Hash} -> start_saga(St, Sid, Module, Input, Plan, Hash)
            end
    end;

handle_call({status, Sid}, _From, St) ->
    case maps:find(Sid, St#st.sagas) of
        {ok, S} -> {reply, {ok, live_status(S)}, St};
        error -> {reply, terminal_reply(Sid, St), St}
    end;

handle_call({await, Sid}, From, St) ->
    case maps:find(Sid, St#st.sagas) of
        {ok, S = #saga{phase = parked}} ->
            {reply, {ok, live_status(S)}, St};
        {ok, _} ->
            W = maps:update_with(Sid, fun(L) -> [From | L] end, [From], St#st.waiters),
            {noreply, St#st{waiters = W}};
        error ->
            {reply, terminal_reply(Sid, St), St}
    end;

handle_call({cancel, Sid}, _From, St) ->
    case maps:find(Sid, St#st.sagas) of
        error ->
            case maps:is_key(Sid, St#st.terminal) of
                true -> {reply, {error, already_finished}, St};
                false -> {reply, {error, not_found}, St}
            end;
        {ok, #saga{cancel = true}} ->
            {reply, ok, St};
        {ok, #saga{phase = compensating}} ->
            {reply, ok, St};
        {ok, S} ->
            case past_commit_point(S) of
                true -> {reply, {error, past_commit_point}, St};
                false ->
                    case commit(St, Sid, {cancel_requested}) of
                        {ok, St1, _} -> {reply, ok, St1};
                        {error, Why, St1} -> {reply, {error, Why}, St1}
                    end
            end
    end;

handle_call({resume, Sid}, _From, St) ->
    case maps:find(Sid, St#st.sagas) of
        {ok, S = #saga{phase = parked, module = M, input = In, plan_hash = H}} ->
            case derive_plan(M, In) of
                {ok, Plan, H} ->
                    St0 = put_saga(St, S#saga{plan = Plan}),
                    case commit(St0, Sid, {resumed}) of
                        {ok, St1, _} -> {reply, ok, schedule(enqueue(St1, Sid))};
                        {error, Why, St1} -> {reply, {error, Why}, St1}
                    end;
                {ok, _Plan, H2} ->
                    {reply, {error, {plan_drift, H, H2}}, St};
                {error, _} = Err ->
                    {reply, Err, St}
            end;
        {ok, _} ->
            {reply, {error, not_parked}, St};
        error ->
            {reply, {error, not_found}, St}
    end;

handle_call(list, _From, St) ->
    Live = [{Sid, phase_label(S)} || {Sid, S} <- lists:keysort(1, maps:to_list(St#st.sagas))],
    {reply, Live, St};

handle_call(stats, _From, St) ->
    Sagas = maps:values(St#st.sagas),
    {reply, #{journal_path => St#st.path,
              journal_bytes => St#st.bytes,
              live => length(Sagas),
              running => map_size(St#st.running),
              queued => queue:len(St#st.queue),
              parked => length([x || #saga{phase = parked} <- Sagas]),
              terminal => map_size(St#st.terminal),
              degraded => St#st.degraded,
              torn_tail_bytes => St#st.torn_bytes,
              orphan_records => St#st.orphans,
              compactions => St#st.compactions}, St};

handle_call(compact, _From, St = #st{bytes = Before}) ->
    case do_compact(St) of
        {ok, St1} -> {reply, {ok, #{before_bytes => Before, after_bytes => St1#st.bytes}}, St1};
        {error, Why, St1} -> {reply, {error, Why}, St1}
    end;

handle_call({journal, Sid, Event}, {Pid, _Tag}, St) ->
    case maps:find(Sid, St#st.sagas) of
        {ok, #saga{runner = Pid}} ->
            case commit(St, Sid, Event) of
                {ok, St1, Stored} ->
                    Cancel = case maps:find(Sid, St1#st.sagas) of
                                 {ok, #saga{cancel = C}} -> C;
                                 error -> false
                             end,
                    {reply, {ok, Cancel, Stored}, schedule(St1)};
                {error, Why, St1} ->
                    {reply, {error, Why}, St1}
            end;
        _ ->
            {reply, {error, fenced}, St}
    end;

handle_call(Other, _From, St) ->
    {reply, {error, {unknown_call, Other}}, St}.

handle_cast(_Msg, St) -> {noreply, St}.

handle_info({'EXIT', Pid, Reason}, St) ->
    case maps:take(Pid, St#st.running) of
        error ->
            {noreply, St};
        {Sid, Running} ->
            St1 = St#st{running = Running},
            case maps:find(Sid, St1#st.sagas) of
                {ok, S = #saga{runner = Pid}} ->
                    St2 = put_saga(St1, S#saga{runner = undefined}),
                    {noreply, schedule(park(St2, Sid, runner_exit_reason(Reason)))};
                _ ->
                    {noreply, schedule(St1)}
            end
    end;
handle_info(_Msg, St) ->
    {noreply, St}.

terminate(_Reason, St) ->
    [exit(Pid, shutdown) || Pid <- maps:keys(St#st.running)],
    case St#st.fd of
        undefined -> ok;
        Fd -> _ = file:close(Fd), ok
    end.

%%% ------------------------------------------------------------------
%%% Starting, recovering and settling sagas (coordinator side)
%%% ------------------------------------------------------------------

check_run(Sid, St) ->
    case valid_saga_id(Sid) of
        false -> {error, {bad_saga_id, Sid}};
        true ->
            case {St#st.degraded, maps:find(Sid, St#st.sagas), maps:find(Sid, St#st.terminal)} of
                {D, _, _} when D =/= undefined -> {error, {journal_degraded, D}};
                {_, {ok, S}, _} -> {existing, phase_label(S)};
                {_, _, {ok, {Outcome, _, _}}} -> {existing, Outcome};
                _ -> ok
            end
    end.

start_saga(St, Sid, Module, Input, Plan, Hash) ->
    Ms = now_ms(),
    Event = {started, Module, Input, Hash},
    Payload = term_to_binary({Sid, Ms, Event}),
    case byte_size(Payload) > max_term_bytes(St) of
        true ->
            {reply, {error, {input_too_large, byte_size(Payload)}}, St};
        false ->
            Frame = frame_of(Payload),
            case append(St, Frame) of
                {error, Why, St1} ->
                    {reply, {error, Why}, St1};
                {ok, St1} ->
                    notify(St1, Sid, Event),
                    S = #saga{id = Sid, module = Module, input = Input, plan = Plan,
                              plan_hash = Hash, created = Ms, updated = Ms,
                              events = [Frame], bytes = byte_size(Frame)},
                    {reply, {ok, started}, schedule(enqueue(put_saga(St1, S), Sid))}
            end
    end.

valid_saga_id(Sid) when is_binary(Sid), byte_size(Sid) > 0, byte_size(Sid) =< ?MAX_SAGA_ID_BYTES ->
    lists:all(fun(C) -> (C >= $a andalso C =< $z) orelse (C >= $A andalso C =< $Z)
                            orelse (C >= $0 andalso C =< $9)
                            orelse C =:= $- orelse C =:= $_ orelse C =:= $.
              end, binary_to_list(Sid));
valid_saga_id(_) -> false.

derive_plan(Module, Input) when is_atom(Module) ->
    case code:ensure_loaded(Module) of
        {module, Module} ->
            Required = [{steps, 1}, {forward, 2}, {compensate, 2}],
            case [F || {F, A} <- Required, not erlang:function_exported(Module, F, A)] of
                [] ->
                    try Module:steps(Input) of
                        Steps ->
                            case validate_plan(Module, Steps) of
                                {ok, Plan} -> {ok, Plan, plan_hash(Plan)};
                                Invalid -> Invalid
                            end
                    catch
                        Class:Reason -> {error, {steps_raised, Class, Reason}}
                    end;
                Missing ->
                    {error, {callbacks_missing, Module, Missing}}
            end;
        {error, Why} ->
            {error, {module_not_loadable, Module, Why}}
    end;
derive_plan(Module, _Input) ->
    {error, {bad_module, Module}}.

plan_hash(Plan) ->
    erlang:phash2([{N, K} || #{name := N, kind := K} <- Plan], 4294967296).

normalize_step(Module, Name) when is_atom(Name) ->
    normalize_step(Module, #{name => Name});
normalize_step(Module, Spec = #{name := Name}) when is_atom(Name) ->
    case maps:keys(Spec) -- ?STEP_KEYS of
        [] -> ok;
        Unknown -> throw({unknown_step_options, Name, lists:sort(Unknown)})
    end,
    Kind = maps:get(kind, Spec, compensatable),
    lists:member(Kind, ?STEP_KINDS) orelse throw({bad_step_option, Name, kind, Kind}),
    DefaultAttempts = case Kind of
                          retriable -> ?DEFAULT_RETRIABLE_ATTEMPTS;
                          _ -> ?DEFAULT_FORWARD_ATTEMPTS
                      end,
    OnDoubt = maps:get(on_doubt, Spec, compensate),
    lists:member(OnDoubt, [compensate, probe]) orelse throw({bad_step_option, Name, on_doubt, OnDoubt}),
    case OnDoubt =:= probe andalso not erlang:function_exported(Module, probe, 2) of
        true -> throw({probe_not_exported, Module, Name});
        false -> ok
    end,
    #{name => Name,
      kind => Kind,
      on_doubt => OnDoubt,
      timeout_ms => pos_option(Name, timeout_ms, maps:get(timeout_ms, Spec, ?DEFAULT_TIMEOUT_MS)),
      max_attempts => pos_option(Name, max_attempts, maps:get(max_attempts, Spec, DefaultAttempts)),
      compensate_attempts => pos_option(Name, compensate_attempts,
                                        maps:get(compensate_attempts, Spec, ?DEFAULT_COMPENSATE_ATTEMPTS))};
normalize_step(_Module, Bad) ->
    throw({bad_step, Bad}).

pos_option(_Name, _Key, V) when is_integer(V), V > 0 -> V;
pos_option(Name, Key, V) -> throw({bad_step_option, Name, Key, V}).

%% Steps must read compensatable* pivot? retriable*. Once a pivot or a
%% retriable step is reached the saga can only move forward.
check_order([], _) -> ok;
check_order([#{kind := compensatable} | T], before_commit) -> check_order(T, before_commit);
check_order([#{kind := compensatable, name := N} | _], after_commit) ->
    throw({compensatable_after_commit_point, N});
check_order([#{kind := pivot} | T], before_commit) -> check_order(T, after_commit);
check_order([#{kind := pivot, name := N} | _], after_commit) ->
    throw({pivot_after_commit_point, N});
check_order([#{kind := retriable} | T], _) -> check_order(T, after_commit).

past_commit_point(#saga{plan = Plan, steps = Steps}) when is_list(Plan) ->
    lists:any(fun(#{name := N, kind := K}) ->
                      K =/= compensatable andalso maps:get(state, step_get(N, Steps)) =/= pending
              end, Plan);
past_commit_point(_) -> false.

replay({Sid, Ms, {started, M, In, H}, Frame}, St) ->
    case maps:is_key(Sid, St#st.sagas) orelse maps:is_key(Sid, St#st.terminal) of
        true ->
            St#st{orphans = St#st.orphans + 1};
        false ->
            S = #saga{id = Sid, module = M, input = In, plan_hash = H, created = Ms,
                      updated = Ms, events = [Frame], bytes = byte_size(Frame)},
            put_saga(St, S)
    end;
replay({Sid, Ms, {tomb, Outcome, Failure}, _Frame}, St) ->
    remember_terminal(St, Sid, Outcome, Ms, Failure);
replay({Sid, Ms, Event, Frame}, St) ->
    case maps:find(Sid, St#st.sagas) of
        error ->
            St#st{orphans = St#st.orphans + 1};
        {ok, S} ->
            S1 = (apply_event(Event, Ms, S))#saga{events = [Frame | S#saga.events],
                                                 bytes = S#saga.bytes + byte_size(Frame)},
            case Event of
                {finished, Outcome} ->
                    St1 = St#st{sagas = maps:remove(Sid, St#st.sagas)},
                    remember_terminal(St1, Sid, Outcome, Ms, S1#saga.failure);
                _ ->
                    put_saga(St, S1)
            end
    end.

recover_live(St) ->
    Sagas = lists:keysort(#saga.created, maps:values(St#st.sagas)),
    lists:foldl(fun recover_one/2, St, Sagas).

recover_one(#saga{phase = parked}, St) ->
    St;
recover_one(S = #saga{id = Sid, module = M, input = In, plan_hash = H}, St) ->
    case derive_plan(M, In) of
        {ok, Plan, H} ->
            St1 = put_saga(St, S#saga{plan = Plan}),
            case maps:get(auto_resume, St#st.cfg) of
                true -> enqueue(St1, Sid);
                false -> park(St1, Sid, recovered_awaiting_resume)
            end;
        {ok, _Plan, H2} ->
            park(St, Sid, {plan_drift, H, H2});
        {error, Why} ->
            park(St, Sid, {plan_unavailable, Why})
    end.

runner_exit_reason({journal_failed, Why}) -> {journal_unavailable, Why};
runner_exit_reason(normal) -> runner_exited_without_outcome;
runner_exit_reason(Other) -> {runner_crashed, Other}.

%% Write one event, then apply it. The record hits disk (and fsync when
%% sync is on) before the in-memory state moves, so memory never runs
%% ahead of what a restart would rebuild.
commit(St, Sid, Event) ->
    S = maps:get(Sid, St#st.sagas),
    Ms = now_ms(),
    {Frame, Stored} = encode(Sid, Ms, Event, max_term_bytes(St)),
    case append(St, Frame) of
        {error, Why, St1} ->
            {error, Why, St1};
        {ok, St1} ->
            notify(St1, Sid, Stored),
            S1 = (apply_event(Stored, Ms, S))#saga{events = [Frame | S#saga.events],
                                                  bytes = S#saga.bytes + byte_size(Frame)},
            {ok, settle(St1, S1, Stored, Ms), Stored}
    end.

settle(St, S = #saga{id = Sid}, {finished, Outcome}, Ms) ->
    St1 = drop_runner(St, S),
    St2 = St1#st{sagas = maps:remove(Sid, St1#st.sagas)},
    Entry = {Outcome, Ms, S#saga.failure},
    St3 = remember_terminal(St2, Sid, Outcome, Ms, S#saga.failure),
    St4 = reply_waiters(St3, Sid, {ok, terminal_status(Sid, Entry)}),
    maybe_compact(St4);
settle(St, S = #saga{id = Sid}, {parked, Why}, _Ms) ->
    logger:warning("saga ~ts parked: ~0P", [Sid, Why, 30]),
    St1 = drop_runner(St, S),
    S1 = S#saga{runner = undefined},
    St2 = put_saga(St1, S1),
    reply_waiters(St2, Sid, {ok, live_status(S1)});
settle(St, S, _Event, _Ms) ->
    put_saga(St, S).

%% A park that cannot be journaled (the disk is gone) still has to stop
%% the saga and release waiters, so it falls back to memory only.
park(St, Sid, Why) ->
    case commit(St, Sid, {parked, Why}) of
        {ok, St1, _} ->
            St1;
        {error, _, St1} ->
            S = maps:get(Sid, St1#st.sagas),
            Ms = now_ms(),
            S1 = apply_event({parked, Why}, Ms, S),
            settle(St1, S1, {parked, Why}, Ms)
    end.

drop_runner(St, #saga{runner = undefined}) -> St;
drop_runner(St, #saga{runner = Pid}) -> St#st{running = maps:remove(Pid, St#st.running)}.

remember_terminal(St, Sid, Outcome, Ms, Failure) ->
    Order = case maps:is_key(Sid, St#st.terminal) of
                true -> St#st.order;
                false -> queue:in(Sid, St#st.order)
            end,
    evict(St#st{terminal = maps:put(Sid, {Outcome, Ms, Failure}, St#st.terminal), order = Order}).

evict(St = #st{terminal = T, order = Q, cfg = #{retain_terminal := Max}}) when map_size(T) > Max ->
    {{value, Oldest}, Q1} = queue:out(Q),
    evict(St#st{terminal = maps:remove(Oldest, T), order = Q1});
evict(St) ->
    St.

reply_waiters(St, Sid, Reply) ->
    case maps:take(Sid, St#st.waiters) of
        error -> St;
        {Froms, Rest} ->
            [gen_server:reply(F, Reply) || F <- Froms],
            St#st{waiters = Rest}
    end.

enqueue(St, Sid) -> St#st{queue = queue:in(Sid, St#st.queue)}.

schedule(St = #st{queue = Q, running = R, cfg = #{max_running := Max}}) ->
    case map_size(R) < Max andalso queue:out(Q) of
        {{value, Sid}, Q1} ->
            St1 = St#st{queue = Q1},
            case maps:find(Sid, St1#st.sagas) of
                {ok, S = #saga{runner = undefined, phase = Ph, plan = Plan}}
                  when (Ph =:= forward orelse Ph =:= compensating), is_list(Plan) ->
                    schedule(start_runner(St1, S));
                _ ->
                    schedule(St1)
            end;
        _ ->
            St
    end.

start_runner(St, S = #saga{id = Sid}) ->
    Snap = #{coord => self(),
             sid => Sid,
             module => S#saga.module,
             input => S#saga.input,
             plan => S#saga.plan,
             steps => S#saga.steps,
             phase => S#saga.phase,
             cancel => S#saga.cancel,
             cfg => maps:with(?RUNNER_CFG_KEYS, St#st.cfg)},
    Pid = spawn_link(fun() -> runner(Snap) end),
    St#st{running = maps:put(Pid, Sid, St#st.running),
          sagas = maps:put(Sid, S#saga{runner = Pid}, St#st.sagas)}.

put_saga(St, S = #saga{id = Sid}) -> St#st{sagas = maps:put(Sid, S, St#st.sagas)}.

notify(#st{cfg = #{on_event := undefined}}, _Sid, _Event) -> ok;
notify(#st{cfg = #{on_event := Fun}}, Sid, Event) ->
    try Fun(Sid, Event) catch _:_ -> ok end,
    ok.

max_term_bytes(#st{cfg = #{max_term_bytes := Max}}) -> Max.

now_ms() -> erlang:system_time(millisecond).

%%% ------------------------------------------------------------------
%%% Pure state machine shared by live commits and journal replay
%%% ------------------------------------------------------------------

apply_event(Event, Ms, S = #saga{steps = Steps}) ->
    S1 = S#saga{steps = step_apply(Event, Steps), updated = Ms},
    case Event of
        {failed, N, Why} -> S1#saga{phase = compensating, failure = {N, Why}};
        {doubt, N, Why} -> S1#saga{phase = compensating, failure = {N, {in_doubt, Why}}};
        {cancelled} -> S1#saga{phase = compensating, failure = cancelled};
        {cancel_requested} -> S1#saga{cancel = true};
        {parked, Why} -> S1#saga{phase = parked, parked_from = parked_from(S), parked_reason = Why};
        {resumed} -> S1#saga{phase = resume_phase(S), parked_reason = undefined};
        {finished, Outcome} -> S1#saga{phase = Outcome};
        _ -> S1
    end.

parked_from(#saga{phase = parked, parked_from = From}) -> From;
parked_from(#saga{phase = Phase}) -> Phase.

resume_phase(#saga{parked_from = compensating}) -> compensating;
resume_phase(_) -> forward.

step_get(Name, Steps) ->
    maps:get(Name, Steps, #{state => pending, attempts => 0, comp_attempts => 0,
                            result => none, doubt => false}).

step_set(Name, Changes, Steps) ->
    maps:put(Name, maps:merge(step_get(Name, Steps), Changes), Steps).

step_apply({intent, N, A}, Steps) -> step_set(N, #{state => attempting, attempts => A}, Steps);
step_apply({done, N, R}, Steps) -> step_set(N, #{state => done, result => {ok, R}, doubt => false}, Steps);
step_apply({failed, N, _}, Steps) -> step_set(N, #{state => failed}, Steps);
step_apply({doubt, N, _}, Steps) -> step_set(N, #{state => in_doubt, doubt => true}, Steps);
step_apply({probed, N, not_applied}, Steps) -> step_set(N, #{state => pending, doubt => false}, Steps);
step_apply({comp_intent, N, A}, Steps) -> step_set(N, #{state => compensating, comp_attempts => A}, Steps);
step_apply({comp_done, N}, Steps) -> step_set(N, #{state => compensated}, Steps);
step_apply({resumed}, Steps) -> maps:map(fun(_, V) -> V#{attempts := 0, comp_attempts := 0} end, Steps);
step_apply(_, Steps) -> Steps.

%%% ------------------------------------------------------------------
%%% Status views
%%% ------------------------------------------------------------------

phase_label(#saga{phase = forward, runner = undefined}) -> queued;
phase_label(#saga{phase = forward}) -> running;
phase_label(#saga{phase = Phase}) -> Phase.

live_status(S = #saga{id = Sid, steps = Steps, plan = Plan}) ->
    Named = case Plan of
                L when is_list(L) -> [{N, K} || #{name := N, kind := K} <- L];
                _ -> [{N, unknown} || N <- lists:sort(maps:keys(Steps))]
            end,
    #{saga_id => Sid,
      module => S#saga.module,
      phase => phase_label(S),
      failure => S#saga.failure,
      parked_reason => S#saga.parked_reason,
      cancel_requested => S#saga.cancel,
      created_ms => S#saga.created,
      updated_ms => S#saga.updated,
      steps => [step_view(N, K, step_get(N, Steps)) || {N, K} <- Named]}.

step_view(N, K, #{state := State, attempts := A, comp_attempts := CA, doubt := D}) ->
    #{name => N, kind => K, state => State, attempts => A,
      compensate_attempts => CA, in_doubt => D}.

terminal_status(Sid, {Outcome, Ms, Failure}) ->
    #{saga_id => Sid, phase => Outcome, finished_ms => Ms, failure => Failure}.

terminal_reply(Sid, St) ->
    case maps:find(Sid, St#st.terminal) of
        {ok, Entry} -> {ok, terminal_status(Sid, Entry)};
        error -> {error, not_found}
    end.

%%% ------------------------------------------------------------------
%%% Runner: one process per active saga, owns no durable state
%%% ------------------------------------------------------------------

runner(Snap = #{phase := Phase}) ->
    process_flag(trap_exit, true),
    _ = case Phase of
            forward -> forward_all(maps:get(plan, Snap), Snap);
            compensating -> compensate_all(Snap)
        end,
    ok.

forward_all([], Snap) ->
    _ = journal(Snap, {finished, completed}),
    stop;
forward_all([Step = #{name := Name, kind := Kind} | Rest], Snap) ->
    #{state := State, attempts := Attempts} = step_get(Name, maps:get(steps, Snap)),
    case State of
        done ->
            forward_all(Rest, Snap);
        attempting ->
            %% An intent with no outcome: the process died mid call.
            continue(resolve_doubt(Step, Attempts, recovered_after_restart, Snap), Rest);
        pending when Kind =/= retriable ->
            case maps:get(cancel, Snap) of
                true -> compensate_all(journal(Snap, {cancelled}));
                false -> continue(attempt_forward(Step, Attempts + 1, Snap), Rest)
            end;
        pending ->
            continue(attempt_forward(Step, Attempts + 1, Snap), Rest);
        Other ->
            _ = journal(Snap, {parked, {inconsistent_step_state, Name, Other}}),
            stop
    end.

continue({next, Snap}, Rest) -> forward_all(Rest, Snap);
continue(stop, _Rest) -> stop.

attempt_forward(Step = #{name := Name}, Attempt, Snap) ->
    Snap1 = journal(Snap, {intent, Name, Attempt}),
    case invoke(forward, Step, Attempt, Snap1) of
        {ok, Result} -> {next, journal(Snap1, {done, Name, Result})};
        {retry, Why, Hint} -> retry_or_give_up(Step, Attempt, Why, Hint, Snap1);
        {error, Why} -> give_up(Step, {rejected, Why}, Snap1);
        {doubt, Why} -> resolve_doubt(Step, Attempt, Why, Snap1)
    end.

retry_or_give_up(Step = #{max_attempts := Max}, Attempt, _Why, Hint, Snap) when Attempt < Max ->
    pause(backoff_ms(Attempt, Hint, Snap), Snap),
    attempt_forward(Step, Attempt + 1, Snap);
retry_or_give_up(Step, _Attempt, Why, _Hint, Snap) ->
    give_up(Step, {retries_exhausted, Why}, Snap).

give_up(#{name := N, kind := retriable}, Why, Snap) ->
    _ = journal(Snap, {parked, {forward_stuck, N, Why}}),
    stop;
give_up(#{name := N}, Why, Snap) ->
    compensate_all(journal(Snap, {failed, N, Why})).

%% Timeouts, crashes and malformed replies do not mean "it failed". The
%% remote side may have applied the effect. Ask the probe if there is
%% one, otherwise compensate (before the commit point) or retry with the
%% same idempotency key (after it).
resolve_doubt(Step = #{name := N, kind := Kind, max_attempts := Max}, Attempt, Why, Snap) ->
    case probe(Step, Attempt, Snap) of
        {applied, Result} ->
            {next, journal(Snap, {done, N, Result})};
        not_applied ->
            Snap1 = journal(Snap, {probed, N, not_applied}),
            retry_or_give_up(Step, Attempt, {not_applied_after, Why}, undefined, Snap1);
        unknown when Kind =:= compensatable ->
            compensate_all(journal(Snap, {doubt, N, Why}));
        unknown when Attempt < Max ->
            pause(backoff_ms(max(Attempt, 1), undefined, Snap), Snap),
            attempt_forward(Step, Attempt + 1, Snap);
        unknown ->
            _ = journal(Snap, {parked, {in_doubt, N, Why}}),
            stop
    end.

probe(Step = #{on_doubt := probe}, Attempt, Snap) -> invoke(probe, Step, Attempt, Snap);
probe(_Step, _Attempt, _Snap) -> unknown.

compensate_all(Snap) ->
    Steps = maps:get(steps, Snap),
    Todo = [S || S = #{name := N, kind := compensatable} <- lists:reverse(maps:get(plan, Snap)),
                 needs_compensation(maps:get(state, step_get(N, Steps)))],
    compensate_loop(Todo, Snap).

needs_compensation(done) -> true;
needs_compensation(in_doubt) -> true;
needs_compensation(attempting) -> true;
needs_compensation(compensating) -> true;
needs_compensation(_) -> false.

compensate_loop([], Snap) ->
    _ = journal(Snap, {finished, compensated}),
    stop;
compensate_loop([Step = #{name := N} | Rest], Snap) ->
    #{comp_attempts := Done} = step_get(N, maps:get(steps, Snap)),
    case attempt_compensate(Step, Done + 1, Snap) of
        {next, Snap1} -> compensate_loop(Rest, Snap1);
        stop -> stop
    end.

attempt_compensate(Step = #{name := N, compensate_attempts := Max}, Attempt, Snap) ->
    Snap1 = journal(Snap, {comp_intent, N, Attempt}),
    case invoke(compensate, Step, Attempt, Snap1) of
        ok ->
            {next, journal(Snap1, {comp_done, N})};
        {error, Why} ->
            _ = journal(Snap1, {parked, {compensation_rejected, N, Why}}),
            stop;
        {retry, _Why, Hint} when Attempt < Max ->
            pause(backoff_ms(Attempt, Hint, Snap1), Snap1),
            attempt_compensate(Step, Attempt + 1, Snap1);
        {retry, Why, _Hint} ->
            _ = journal(Snap1, {parked, {compensation_exhausted, N, Why}}),
            stop
    end.

journal(Snap = #{coord := C, sid := Sid, steps := Steps}, Event) ->
    case gen_server:call(C, {journal, Sid, Event}, infinity) of
        {ok, Cancel, Stored} -> Snap#{steps := step_apply(Stored, Steps), cancel := Cancel};
        {error, Why} -> exit({journal_failed, Why})
    end.

%% Each callback runs in its own linked worker so a hung HTTP client
%% can be killed at the deadline without taking the runner with it.
invoke(Callback, #{name := Name, timeout_ms := T}, Attempt,
       Snap = #{module := M, coord := C}) ->
    Ctx = ctx(Callback, Name, Attempt, T, Snap),
    Parent = self(),
    Ref = make_ref(),
    Pid = spawn_link(fun() -> Parent ! {Ref, guarded_apply(M, Callback, [Name, Ctx])} end),
    receive
        {Ref, Raw} ->
            unlink(Pid),
            flush_exit(Pid),
            classify(Callback, Raw);
        {'EXIT', Pid, Reason} ->
            classify(Callback, {exited, Reason});
        {'EXIT', C, _Reason} ->
            exit(Pid, kill),
            exit(shutdown)
    after T ->
            unlink(Pid),
            exit(Pid, kill),
            flush_exit(Pid),
            classify(Callback, {timeout, T})
    end.

guarded_apply(M, F, Args) ->
    try {returned, apply(M, F, Args)}
    catch Class:Reason -> {raised, Class, Reason}
    end.

flush_exit(Pid) ->
    receive {'EXIT', Pid, _} -> ok after 0 -> ok end.

classify(probe, {returned, {applied, R}}) -> {applied, R};
classify(probe, {returned, not_applied}) -> not_applied;
classify(probe, _) -> unknown;
classify(forward, {returned, {ok, R}}) -> {ok, R};
classify(compensate, {returned, ok}) -> ok;
classify(_, {returned, {error, Why}}) -> {error, Why};
classify(_, {returned, {retry, Why}}) -> {retry, Why, undefined};
classify(_, {returned, {retry, Why, Ms}}) when is_integer(Ms), Ms >= 0 -> {retry, Why, Ms};
classify(forward, {returned, Other}) -> {doubt, {bad_return, Other}};
classify(forward, {raised, Class, Reason}) -> {doubt, {raised, Class, Reason}};
classify(forward, {exited, Reason}) -> {doubt, {worker_exit, Reason}};
classify(forward, {timeout, T}) -> {doubt, {timeout_ms, T}};
classify(compensate, {returned, Other}) -> {retry, {bad_return, Other}, undefined};
classify(compensate, {raised, Class, Reason}) -> {retry, {raised, Class, Reason}, undefined};
classify(compensate, {exited, Reason}) -> {retry, {worker_exit, Reason}, undefined};
classify(compensate, {timeout, T}) -> {retry, {timeout_ms, T}, undefined}.

ctx(Callback, Name, Attempt, T, #{sid := Sid, input := In, steps := Steps}) ->
    #{saga_id => Sid,
      step => Name,
      attempt => Attempt,
      timeout_ms => T,
      input => In,
      idempotency_key => idempotency_key(Sid, Name, Callback),
      forward_key => idempotency_key(Sid, Name, forward),
      results => results(Steps),
      in_doubt => maps:get(doubt, step_get(Name, Steps))}.

idempotency_key(Sid, Name, compensate) ->
    <<Sid/binary, $:, (atom_to_binary(Name, utf8))/binary, ":undo">>;
idempotency_key(Sid, Name, _) ->
    <<Sid/binary, $:, (atom_to_binary(Name, utf8))/binary>>.

results(Steps) ->
    maps:fold(fun(N, #{result := {ok, R}}, Acc) -> Acc#{N => R};
                 (_, _, Acc) -> Acc
              end, #{}, Steps).

backoff_ms(_Attempt, Hint, #{cfg := #{retry_after_cap_ms := Cap}}) when is_integer(Hint) ->
    min(Hint, Cap);
backoff_ms(Attempt, _Hint, #{cfg := #{backoff_base_ms := Base, backoff_cap_ms := Cap}}) ->
    Ceiling = min(Cap, Base bsl min(max(Attempt - 1, 0), 30)),
    rand:uniform(Ceiling + 1) - 1.

pause(Ms, #{coord := C}) ->
    receive {'EXIT', C, _} -> exit(shutdown)
    after Ms -> ok
    end.

%%% ------------------------------------------------------------------
%%% Journal: framed, checksummed, append only
%%% ------------------------------------------------------------------

frame_of(Payload) ->
    <<(byte_size(Payload)):32, (erlang:crc32(Payload)):32, Payload/binary>>.

encode(Sid, Ms, Event, Max) ->
    Payload = term_to_binary({Sid, Ms, Event}),
    case byte_size(Payload) =< Max of
        true -> {frame_of(Payload), Event};
        false ->
            Small = shrink(Event, byte_size(Payload)),
            {frame_of(term_to_binary({Sid, Ms, Small})), Small}
    end.

shrink({done, N, _}, Size) -> {done, N, {oversize_result, Size}};
shrink({failed, N, Why}, Size) -> {failed, N, shrink_reason(Why, Size)};
shrink({doubt, N, Why}, Size) -> {doubt, N, shrink_reason(Why, Size)};
shrink({parked, Why}, Size) -> {parked, shrink_reason(Why, Size)};
shrink({tomb, Outcome, Why}, Size) -> {tomb, Outcome, shrink_reason(Why, Size)};
shrink(Other, _Size) -> Other.

%% Keep the leading tags of a reason (they drive dashboards and alerts)
%% and replace only the bulky last element.
shrink_reason(Why, Size) when is_tuple(Why), tuple_size(Why) >= 2 ->
    Head = [shrink_tag(E) || E <- lists:droplast(tuple_to_list(Why))],
    list_to_tuple(Head ++ [{oversize, Size}]);
shrink_reason(_Why, Size) ->
    {oversize, Size}.

shrink_tag(E) when is_atom(E); is_number(E) -> E;
shrink_tag(E) when is_binary(E), byte_size(E) =< 256 -> E;
shrink_tag(_) -> elided.

append(St = #st{degraded = D}, _Frame) when D =/= undefined ->
    {error, {journal_degraded, D}, St};
append(St = #st{fd = Fd, cfg = #{sync := Sync}, bytes = B}, Frame) ->
    Written = case file:write(Fd, Frame) of
                  ok when Sync -> file:datasync(Fd);
                  Other -> Other
              end,
    case Written of
        ok ->
            {ok, St#st{bytes = B + byte_size(Frame)}};
        {error, Why} ->
            logger:error("saga journal ~ts write failed, refusing further work: ~p",
                         [St#st.path, Why]),
            {error, {journal_write_failed, Why}, St#st{degraded = Why}}
    end.

open_journal(Path, OnTorn) ->
    case filelib:ensure_dir(Path) of
        ok ->
            case load_journal(Path, OnTorn) of
                {ok, Recs, Good, Torn} ->
                    case file:open(Path, [append, raw, binary]) of
                        {ok, Fd} -> {ok, Fd, Recs, Good, Torn};
                        {error, Why} -> {error, {journal_open_failed, Why}}
                    end;
                {error, _} = Err ->
                    Err
            end;
        {error, Why} ->
            {error, {journal_dir_failed, Why}}
    end.

load_journal(Path, OnTorn) ->
    case file:read_file(Path) of
        {error, enoent} ->
            fresh_journal(Path, 0);
        {error, Why} ->
            {error, {journal_read_failed, Why}};
        {ok, Bin} ->
            case parse_journal(Bin) of
                {error, _} = Err ->
                    Err;
                {ok, Recs, Good, clean} ->
                    {ok, Recs, Good, 0};
                {ok, [], 0, {torn, 0}} ->
                    fresh_journal(Path, 0);
                {ok, Recs, Good, {torn, N}} when OnTorn =:= truncate ->
                    case Good < ?HEADER_BYTES of
                        true -> fresh_journal(Path, N);
                        false ->
                            case truncate_file(Path, Good) of
                                ok -> {ok, Recs, Good, N};
                                {error, Why} -> {error, {journal_truncate_failed, Why}}
                            end
                    end;
                {ok, _Recs, Good, {torn, N}} ->
                    {error, {torn_tail, #{valid_bytes => Good, torn_bytes => N}}}
            end
    end.

fresh_journal(Path, Torn) ->
    case write_synced(Path, ?HEADER) of
        ok -> {ok, [], ?HEADER_BYTES, Torn};
        {error, Why} -> {error, {journal_create_failed, Why}}
    end.

parse_journal(<<"ASCJ", 1:16, Rest/binary>>) ->
    parse_frames(Rest, ?HEADER_BYTES, []);
parse_journal(<<"ASCJ", Version:16, _/binary>>) ->
    {error, {unsupported_journal_version, Version}};
parse_journal(Bin) when byte_size(Bin) < ?HEADER_BYTES ->
    case binary:longest_common_prefix([Bin, ?HEADER]) =:= byte_size(Bin) of
        true -> {ok, [], 0, {torn, byte_size(Bin)}};
        false -> {error, not_a_saga_journal}
    end;
parse_journal(_) ->
    {error, not_a_saga_journal}.

%% A bad frame that ends exactly at end of file, or a frame cut short by
%% end of file, is a torn final write. A bad frame with valid bytes after
%% it is real corruption and the journal is refused, never guessed at.
parse_frames(<<>>, Off, Acc) ->
    {ok, lists:reverse(Acc), Off, clean};
parse_frames(<<Len:32, Crc:32, Tail/binary>>, Off, Acc) when byte_size(Tail) >= Len ->
    <<Payload:Len/binary, After/binary>> = Tail,
    case erlang:crc32(Payload) =:= Crc andalso decode(Payload) of
        {ok, {Sid, Ms, Ev}} ->
            Frame = <<Len:32, Crc:32, Payload/binary>>,
            parse_frames(After, Off + 8 + Len, [{Sid, Ms, Ev, Frame} | Acc]);
        _ when After =:= <<>> ->
            {ok, lists:reverse(Acc), Off, {torn, 8 + Len}};
        _ ->
            {error, {corrupt_frame_at, Off}}
    end;
parse_frames(Rest, Off, Acc) ->
    {ok, lists:reverse(Acc), Off, {torn, byte_size(Rest)}}.

decode(Payload) ->
    try binary_to_term(Payload) of
        {Sid, Ms, _Ev} = T when is_binary(Sid), is_integer(Ms) -> {ok, T};
        _ -> error
    catch
        _:_ -> error
    end.

truncate_file(Path, Offset) ->
    case file:open(Path, [read, write, raw, binary]) of
        {ok, F} ->
            R = case file:position(F, Offset) of
                    {ok, _} ->
                        case file:truncate(F) of
                            ok -> file:datasync(F);
                            E -> E
                        end;
                    E -> E
                end,
            _ = file:close(F),
            R;
        E ->
            E
    end.

write_synced(Path, Data) ->
    case file:open(Path, [write, raw, binary]) of
        {ok, F} ->
            R = case file:write(F, Data) of
                    ok -> file:datasync(F);
                    E -> E
                end,
            _ = file:close(F),
            R;
        E ->
            E
    end.

maybe_compact(St = #st{bytes = B, degraded = undefined, cfg = #{compact_min_bytes := Min}}) when B > Min ->
    LiveBytes = maps:fold(fun(_, #saga{bytes = X}, Acc) -> Acc + X end, 0, St#st.sagas)
        + map_size(St#st.terminal) * ?TOMB_ESTIMATE_BYTES,
    case LiveBytes * 2 < B of
        false -> St;
        true ->
            case do_compact(St) of
                {ok, St1} -> St1;
                {error, Why, St1} ->
                    logger:warning("saga journal compaction failed: ~p", [Why]),
                    St1
            end
    end;
maybe_compact(St) ->
    St.

%% Rewrite into a sibling file, fsync it, then rename over the live
%% journal. A crash at any point leaves either the old or the new file.
do_compact(St = #st{degraded = D}) when D =/= undefined ->
    {error, {journal_degraded, D}, St};
do_compact(St = #st{path = Path, fd = Fd}) ->
    Tmp = Path ++ ".compact",
    Max = max_term_bytes(St),
    Tombs = [element(1, encode(Sid, Ms, {tomb, O, F}, Max))
             || Sid <- queue:to_list(St#st.order),
                {O, Ms, F} <- [maps:get(Sid, St#st.terminal)]],
    Live = [lists:reverse(S#saga.events)
            || S <- lists:keysort(#saga.created, maps:values(St#st.sagas))],
    Data = [?HEADER, Tombs, Live],
    case write_synced(Tmp, Data) of
        ok ->
            case file:rename(Tmp, Path) of
                ok ->
                    _ = file:close(Fd),
                    case file:open(Path, [append, raw, binary]) of
                        {ok, Fd2} ->
                            {ok, St#st{fd = Fd2, bytes = iolist_size(Data),
                                       compactions = St#st.compactions + 1}};
                        {error, Why} ->
                            {error, {journal_reopen_failed, Why},
                             St#st{fd = undefined, degraded = {reopen_failed, Why}}}
                    end;
                {error, Why} ->
                    _ = file:delete(Tmp),
                    {error, {compact_rename_failed, Why}, St}
            end;
        {error, Why} ->
            _ = file:delete(Tmp),
            {error, {compact_write_failed, Why}, St}
    end.

%%% ------------------------------------------------------------------
%%% Options
%%% ------------------------------------------------------------------

parse_opts(Opts) when is_map(Opts) ->
    Unknown = maps:keys(Opts) -- [journal | maps:keys(?DEFAULTS)],
    case {Unknown, maps:find(journal, Opts)} of
        {[_ | _], _} ->
            {error, {unknown_options, lists:sort(Unknown)}};
        {[], error} ->
            {error, journal_path_required};
        {[], {ok, P}} when is_list(P); is_binary(P) ->
            check_cfg(maps:merge(?DEFAULTS, Opts#{journal => unicode:characters_to_list(P)}));
        {[], {ok, P}} ->
            {error, {bad_journal_path, P}}
    end;
parse_opts(Other) ->
    {error, {options_must_be_a_map, Other}}.

check_cfg(Cfg) ->
    Pos = fun(V) -> is_integer(V) andalso V > 0 end,
    NonNeg = fun(V) -> is_integer(V) andalso V >= 0 end,
    Checks = [{max_running, Pos},
              {retain_terminal, NonNeg},
              {backoff_base_ms, Pos},
              {backoff_cap_ms, Pos},
              {retry_after_cap_ms, NonNeg},
              {max_term_bytes, fun(V) -> is_integer(V) andalso V >= 256 andalso V =< ?MAX_TERM_CEILING end},
              {compact_min_bytes, NonNeg},
              {sync, fun is_boolean/1},
              {auto_resume, fun is_boolean/1},
              {on_torn_tail, fun(V) -> V =:= truncate orelse V =:= refuse end},
              {on_event, fun(V) -> V =:= undefined orelse is_function(V, 2) end}],
    case [{K, maps:get(K, Cfg)} || {K, Ok} <- Checks, not Ok(maps:get(K, Cfg))] of
        [] -> {ok, Cfg};
        Bad -> {error, {bad_options, Bad}}
    end.
