-module('AgentSagaCompensatorTest').
-behaviour('AgentSagaCompensator').

-export([steps/1, forward/2, compensate/2, probe/2]).
-export([run/0, run_and_halt/0]).

-define(SUT, 'AgentSagaCompensator').
-define(LOG, asc_test_log).
-define(COUNTS, asc_test_counts).
-define(KEYS, asc_test_keys).
-define(WAIT, 10000).

%%% ------------------------------------------------------------------
%%% Scripted saga callbacks. The input map says what each step does on
%%% its Nth call, so every failure mode can be driven deterministically.
%%% ------------------------------------------------------------------

steps(#{steps := Steps, drift_key := Key}) ->
    case persistent_term:get(Key, false) of
        true -> Steps ++ [drift_extra];
        false -> Steps
    end;
steps(#{steps := Steps}) ->
    Steps.

forward(Name, Ctx = #{input := In}) ->
    act(forward, Name, Ctx, maps:get(Name, maps:get(fwd, In, #{}), [ok])).

compensate(Name, Ctx = #{input := In}) ->
    act(compensate, Name, Ctx, maps:get(Name, maps:get(comp, In, #{}), [ok])).

probe(Name, Ctx = #{input := In}) ->
    log(probe, Name, Ctx),
    maps:get(Name, maps:get(probe, In, #{}), unknown).

act(Kind, Name, Ctx = #{input := In}, Script) ->
    N = ets:update_counter(?COUNTS, {Kind, Name}, 1, {{Kind, Name}, 0}),
    log(Kind, Name, Ctx),
    perform(Kind, Name, N, lists:nth(min(N, length(Script)), Script), In).

perform(forward, Name, N, ok, _) -> {ok, {made, Name, N}};
perform(compensate, _, _, ok, _) -> ok;
perform(_, _, _, {error, Why}, _) -> {error, Why};
perform(_, _, _, retry, _) -> {retry, transient};
perform(_, _, _, {retry_after, Ms}, _) -> {retry, throttled, Ms};
perform(_, _, _, crash, _) -> error(simulated_crash);
perform(_, _, _, hang, _) -> receive after infinity -> ok end;
perform(_, _, _, bad_shape, _) -> what_is_this;
perform(forward, _, _, {big, Bytes}, _) -> {ok, binary:copy(<<"x">>, Bytes)};
perform(_, Name, _, block, #{owner := Owner}) ->
    Owner ! {blocked, Name, self()},
    receive after infinity -> ok end;
perform(Kind, Name, N, {notify_sleep, Ms}, In = #{owner := Owner}) ->
    Owner ! {blocked, Name, self()},
    timer:sleep(Ms),
    perform(Kind, Name, N, ok, In).

log(Kind, Name, Ctx) ->
    ets:insert(?KEYS, {erlang:unique_integer([monotonic, positive]), Kind, Name,
                       maps:get(forward_key, Ctx)}),
    ets:insert(?LOG, {erlang:unique_integer([monotonic, positive]), Kind, Name,
                      maps:get(idempotency_key, Ctx), maps:get(in_doubt, Ctx),
                      lists:sort(maps:keys(maps:get(results, Ctx)))}).

%%% ------------------------------------------------------------------
%%% Runner
%%% ------------------------------------------------------------------

run_and_halt() ->
    case run() of
        ok -> erlang:halt(0);
        _ -> erlang:halt(1)
    end.

run() ->
    ensure_tables(),
    Tests = [{happy_path_and_write_ahead_order, fun t_happy/0},
             {definite_failure_compensates_in_reverse, fun t_failure_compensates/0},
             {timeout_is_doubt_not_failure, fun t_timeout_in_doubt/0},
             {malformed_reply_is_doubt, fun t_bad_return/0},
             {probe_applied_continues, fun t_probe_applied/0},
             {probe_not_applied_retries_same_key, fun t_probe_not_applied/0},
             {transient_retry_and_retry_after, fun t_transient_retry/0},
             {retries_exhausted_compensates_nothing, fun t_retry_exhausted/0},
             {compensation_retries_until_ok, fun t_compensation_retry/0},
             {compensation_rejected_parks_then_resumes, fun t_compensation_park_resume/0},
             {pivot_then_retriable_goes_forward, fun t_pivot_forward/0},
             {retriable_stuck_parks_then_resumes, fun t_retriable_stuck/0},
             {cancel_refused_past_commit_point, fun t_cancel_past_pivot/0},
             {cancel_before_pivot_compensates, fun t_cancel_before_pivot/0},
             {crash_recovery_with_probe, fun t_crash_recovery_probe/0},
             {crash_recovery_compensates_in_doubt, fun t_crash_recovery_compensate/0},
             {torn_tail_truncated_or_refused, fun t_torn_tail/0},
             {mid_file_corruption_refused, fun t_mid_corruption/0},
             {duplicate_run_is_idempotent, fun t_duplicate_run/0},
             {plan_and_option_validation, fun t_validation/0},
             {compaction_keeps_tombstones, fun t_compaction/0},
             {terminal_retention_is_bounded, fun t_retention/0},
             {plan_drift_parks_on_recovery, fun t_plan_drift/0},
             {oversize_result_is_marked, fun t_oversize/0},
             {max_running_is_respected, fun t_max_running/0}],
    Results = [run_one(Name, Fun) || {Name, Fun} <- Tests],
    Failed = [Name || {Name, fail} <- Results],
    io:format("~n~b passed, ~b failed~n", [length(Tests) - length(Failed), length(Failed)]),
    case Failed of
        [] -> ok;
        _ -> {failed, Failed}
    end.

run_one(Name, Fun) ->
    ets:delete_all_objects(?LOG),
    ets:delete_all_objects(?COUNTS),
    ets:delete_all_objects(?KEYS),
    flush(),
    try Fun() of
        _ -> io:format("PASS ~p~n", [Name]), {Name, pass}
    catch
        Class:Reason:Stack ->
            io:format("FAIL ~p~n  ~p:~p~n  ~p~n", [Name, Class, Reason, lists:sublist(Stack, 4)]),
            {Name, fail}
    end.

ensure_tables() ->
    [ets:new(T, [named_table, public, ordered_set]) || T <- [?LOG, ?COUNTS, ?KEYS],
                                                         ets:info(T) =:= undefined],
    ok.

%%% ------------------------------------------------------------------
%%% Tests
%%% ------------------------------------------------------------------

t_happy() ->
    {Path, S} = fresh(#{}),
    {ok, started} = ?SUT:run(S, <<"order-1">>, ?MODULE, in([a, b, c], #{})),
    {ok, #{phase := completed, failure := undefined}} = ?SUT:await(S, <<"order-1">>, ?WAIT),
    eq([{forward, a}, {forward, b}, {forward, c}], calls(), calls),
    [{_, forward, c, Key, false, Seen}] = [R || R = {_, forward, c, _, _, _} <- ets:tab2list(?LOG)],
    eq(<<"order-1:c">>, Key, idempotency_key),
    eq([a, b], Seen, results_visible_to_c),
    {ok, Recs, #{tail := clean}} = ?SUT:read_journal(Path),
    eq([started, {intent, a}, {done, a}, {intent, b}, {done, b}, {intent, c}, {done, c},
        {finished, completed}], [summarize(E) || {_, _, E} <- Recs], journal_order),
    ok = ?SUT:stop(S).

t_failure_compensates() ->
    {_, S} = fresh(#{}),
    {ok, started} = ?SUT:run(S, <<"order-2">>, ?MODULE,
                             in([a, b, c], #{fwd => #{c => [{error, card_declined}]}})),
    {ok, #{phase := compensated, failure := {c, {rejected, card_declined}}}} =
        ?SUT:await(S, <<"order-2">>, ?WAIT),
    eq([{forward, a}, {forward, b}, {forward, c}, {compensate, b}, {compensate, a}], calls(), calls),
    [<<"order-2:b:undo">>] = [K || {_, compensate, b, K, _, _} <- ets:tab2list(?LOG)],
    [<<"order-2:b">>] = [K || {_, compensate, b, K} <- ets:tab2list(?KEYS)],
    ok = ?SUT:stop(S).

t_timeout_in_doubt() ->
    {_, S} = fresh(#{}),
    Steps = [a, #{name => b, timeout_ms => 50}, c],
    {ok, started} = ?SUT:run(S, <<"t3">>, ?MODULE, in(Steps, #{fwd => #{b => [hang]}})),
    {ok, #{phase := compensated, failure := {b, {in_doubt, {timeout_ms, 50}}}}} =
        ?SUT:await(S, <<"t3">>, ?WAIT),
    eq([{forward, a}, {forward, b}, {compensate, b}, {compensate, a}], calls(), calls),
    [true] = [D || {_, compensate, b, _, D, _} <- ets:tab2list(?LOG)],
    [false] = [D || {_, compensate, a, _, D, _} <- ets:tab2list(?LOG)],
    ok = ?SUT:stop(S).

t_bad_return() ->
    {_, S} = fresh(#{}),
    {ok, started} = ?SUT:run(S, <<"t4">>, ?MODULE, in([a, b], #{fwd => #{b => [bad_shape]}})),
    {ok, #{phase := compensated, failure := {b, {in_doubt, {bad_return, what_is_this}}}}} =
        ?SUT:await(S, <<"t4">>, ?WAIT),
    eq([{forward, a}, {forward, b}, {compensate, b}, {compensate, a}], calls(), calls),
    ok = ?SUT:stop(S).

t_probe_applied() ->
    {_, S} = fresh(#{}),
    Steps = [a, #{name => b, on_doubt => probe}, c],
    In = in(Steps, #{fwd => #{b => [crash]}, probe => #{b => {applied, found_it}}}),
    {ok, started} = ?SUT:run(S, <<"t5">>, ?MODULE, In),
    {ok, #{phase := completed}} = ?SUT:await(S, <<"t5">>, ?WAIT),
    eq([{forward, a}, {forward, b}, {probe, b}, {forward, c}], calls(), calls),
    [[a, b]] = [Seen || {_, forward, c, _, _, Seen} <- ets:tab2list(?LOG)],
    ok = ?SUT:stop(S).

t_probe_not_applied() ->
    {_, S} = fresh(#{}),
    Steps = [a, #{name => b, on_doubt => probe}, c],
    In = in(Steps, #{fwd => #{b => [crash, ok]}, probe => #{b => not_applied}}),
    {ok, started} = ?SUT:run(S, <<"t6">>, ?MODULE, In),
    {ok, #{phase := completed}} = ?SUT:await(S, <<"t6">>, ?WAIT),
    eq([{forward, a}, {forward, b}, {probe, b}, {forward, b}, {forward, c}], calls(), calls),
    [K, K] = [Key || {_, forward, b, Key, _, _} <- ets:tab2list(?LOG)],
    eq(<<"t6:b">>, K, same_key_on_retry),
    ok = ?SUT:stop(S).

t_transient_retry() ->
    {_, S} = fresh(#{}),
    In = in([a, b], #{fwd => #{a => [retry, {retry_after, 5}, ok]}}),
    {ok, started} = ?SUT:run(S, <<"t7">>, ?MODULE, In),
    {ok, #{phase := completed}} = ?SUT:await(S, <<"t7">>, ?WAIT),
    eq([{forward, a}, {forward, a}, {forward, a}, {forward, b}], calls(), calls),
    ok = ?SUT:stop(S).

t_retry_exhausted() ->
    {_, S} = fresh(#{}),
    In = in([#{name => a, max_attempts => 2}, b], #{fwd => #{a => [retry]}}),
    {ok, started} = ?SUT:run(S, <<"t8">>, ?MODULE, In),
    {ok, #{phase := compensated, failure := {a, {retries_exhausted, transient}}}} =
        ?SUT:await(S, <<"t8">>, ?WAIT),
    eq([{forward, a}, {forward, a}], calls(), calls),
    ok = ?SUT:stop(S).

t_compensation_retry() ->
    {_, S} = fresh(#{}),
    In = in([a, b, c], #{fwd => #{c => [{error, no}]}, comp => #{b => [retry, crash, ok]}}),
    {ok, started} = ?SUT:run(S, <<"t9">>, ?MODULE, In),
    {ok, #{phase := compensated}} = ?SUT:await(S, <<"t9">>, ?WAIT),
    eq([{forward, a}, {forward, b}, {forward, c}, {compensate, b}, {compensate, b},
        {compensate, b}, {compensate, a}], calls(), calls),
    ok = ?SUT:stop(S).

t_compensation_park_resume() ->
    {_, S} = fresh(#{}),
    In = in([a, b, c], #{fwd => #{c => [{error, no}]}, comp => #{b => [{error, needs_human}, ok]}}),
    {ok, started} = ?SUT:run(S, <<"t10">>, ?MODULE, In),
    {ok, #{phase := parked, parked_reason := {compensation_rejected, b, needs_human}}} =
        ?SUT:await(S, <<"t10">>, ?WAIT),
    ok = ?SUT:resume(S, <<"t10">>),
    {error, not_parked} = ?SUT:resume(S, <<"t10">>),
    {ok, #{phase := compensated}} = ?SUT:await(S, <<"t10">>, ?WAIT),
    eq([{forward, a}, {forward, b}, {forward, c}, {compensate, b}, {compensate, b},
        {compensate, a}], calls(), calls),
    ok = ?SUT:stop(S).

t_pivot_forward() ->
    {_, S} = fresh(#{}),
    Steps = [a, #{name => p, kind => pivot}, #{name => r, kind => retriable}],
    {ok, started} = ?SUT:run(S, <<"t11">>, ?MODULE, in(Steps, #{fwd => #{r => [retry, retry, ok]}})),
    {ok, #{phase := completed}} = ?SUT:await(S, <<"t11">>, ?WAIT),
    eq([{forward, a}, {forward, p}, {forward, r}, {forward, r}, {forward, r}], calls(), calls),
    ok = ?SUT:stop(S).

t_retriable_stuck() ->
    {_, S} = fresh(#{}),
    Steps = [a, #{name => p, kind => pivot}, #{name => r, kind => retriable, max_attempts => 2}],
    {ok, started} = ?SUT:run(S, <<"t12">>, ?MODULE, in(Steps, #{fwd => #{r => [retry, retry, ok]}})),
    {ok, #{phase := parked, parked_reason := {forward_stuck, r, {retries_exhausted, transient}}}} =
        ?SUT:await(S, <<"t12">>, ?WAIT),
    {error, past_commit_point} = ?SUT:cancel(S, <<"t12">>),
    ok = ?SUT:resume(S, <<"t12">>),
    {ok, #{phase := completed}} = ?SUT:await(S, <<"t12">>, ?WAIT),
    eq(0, length([x || {_, compensate, _, _, _, _} <- ets:tab2list(?LOG)]), no_compensation),
    ok = ?SUT:stop(S).

t_cancel_past_pivot() ->
    {_, S} = fresh(#{}),
    Steps = [#{name => p, kind => pivot}, #{name => r, kind => retriable, timeout_ms => 100}],
    {ok, started} = ?SUT:run(S, <<"t13">>, ?MODULE, in(Steps, #{fwd => #{r => [block, ok]}})),
    receive {blocked, r, _} -> ok after ?WAIT -> error(never_blocked) end,
    {error, past_commit_point} = ?SUT:cancel(S, <<"t13">>),
    {ok, #{phase := completed}} = ?SUT:await(S, <<"t13">>, ?WAIT),
    [K, K] = [Key || {_, forward, r, Key, _, _} <- ets:tab2list(?LOG)],
    ok = ?SUT:stop(S).

t_cancel_before_pivot() ->
    {_, S} = fresh(#{}),
    Steps = [a, #{name => b, timeout_ms => 5000}, #{name => p, kind => pivot}],
    {ok, started} = ?SUT:run(S, <<"t14">>, ?MODULE, in(Steps, #{fwd => #{b => [{notify_sleep, 150}]}})),
    receive {blocked, b, _} -> ok after ?WAIT -> error(never_blocked) end,
    ok = ?SUT:cancel(S, <<"t14">>),
    {ok, #{phase := compensated, failure := cancelled}} = ?SUT:await(S, <<"t14">>, ?WAIT),
    eq([{forward, a}, {forward, b}, {compensate, b}, {compensate, a}], calls(), calls),
    {error, already_finished} = ?SUT:cancel(S, <<"t14">>),
    ok = ?SUT:stop(S).

t_crash_recovery_probe() ->
    {Path, S1} = fresh(#{}),
    Steps = [a, #{name => b, on_doubt => probe}, c],
    In = in(Steps, #{fwd => #{b => [block, ok]}, probe => #{b => not_applied}}),
    {ok, started} = ?SUT:run(S1, <<"t15">>, ?MODULE, In),
    receive {blocked, b, _} -> ok after ?WAIT -> error(never_blocked) end,
    kill(S1),
    {ok, S2} = start(Path, #{}),
    {ok, #{phase := completed}} = ?SUT:await(S2, <<"t15">>, ?WAIT),
    eq([{forward, a}, {forward, b}, {probe, b}, {forward, b}, {forward, c}], calls(), calls),
    ok = ?SUT:stop(S2).

t_crash_recovery_compensate() ->
    {Path, S1} = fresh(#{}),
    {ok, started} = ?SUT:run(S1, <<"t16">>, ?MODULE, in([a, b, c], #{fwd => #{b => [block]}})),
    receive {blocked, b, _} -> ok after ?WAIT -> error(never_blocked) end,
    kill(S1),
    {ok, S2} = start(Path, #{}),
    {ok, #{phase := compensated, failure := {b, {in_doubt, recovered_after_restart}}}} =
        ?SUT:await(S2, <<"t16">>, ?WAIT),
    eq([{forward, a}, {forward, b}, {compensate, b}, {compensate, a}], calls(), calls),
    [true] = [D || {_, compensate, b, _, D, _} <- ets:tab2list(?LOG)],
    ok = ?SUT:stop(S2).

t_torn_tail() ->
    {Path, S1} = fresh(#{}),
    {ok, started} = ?SUT:run(S1, <<"t17">>, ?MODULE, in([a], #{})),
    {ok, #{phase := completed}} = ?SUT:await(S1, <<"t17">>, ?WAIT),
    ok = ?SUT:stop(S1),
    ok = file:write_file(Path, <<0, 0, 0, 40, 1, 2, 3, 4, 5>>, [append]),
    {error, {torn_tail, #{torn_bytes := 9}}} = start(Path, #{on_torn_tail => refuse}),
    {ok, S2} = start(Path, #{}),
    #{torn_tail_bytes := 9} = ?SUT:stats(S2),
    {ok, #{phase := completed}} = ?SUT:status(S2, <<"t17">>),
    {ok, started} = ?SUT:run(S2, <<"t17b">>, ?MODULE, in([a], #{})),
    {ok, #{phase := completed}} = ?SUT:await(S2, <<"t17b">>, ?WAIT),
    ok = ?SUT:stop(S2),
    {ok, _, #{tail := clean}} = ?SUT:read_journal(Path),
    ok.

t_mid_corruption() ->
    {Path, S1} = fresh(#{}),
    {ok, started} = ?SUT:run(S1, <<"t18">>, ?MODULE, in([a, b], #{})),
    {ok, #{phase := completed}} = ?SUT:await(S1, <<"t18">>, ?WAIT),
    ok = ?SUT:stop(S1),
    {ok, Bin} = file:read_file(Path),
    <<Head:20/binary, Byte, Rest/binary>> = Bin,
    ok = file:write_file(Path, <<Head/binary, (Byte bxor 16#FF), Rest/binary>>),
    {error, {corrupt_frame_at, 6}} = start(Path, #{}),
    ok.

t_duplicate_run() ->
    {_, S} = fresh(#{}),
    In = in([a, #{name => b, timeout_ms => 5000}], #{fwd => #{b => [{notify_sleep, 100}]}}),
    {ok, started} = ?SUT:run(S, <<"t19">>, ?MODULE, In),
    {ok, {existing, running}} = ?SUT:run(S, <<"t19">>, ?MODULE, In),
    {ok, #{phase := completed}} = ?SUT:await(S, <<"t19">>, ?WAIT),
    {ok, {existing, completed}} = ?SUT:run(S, <<"t19">>, ?MODULE, In),
    eq(1, length([x || {_, forward, a, _, _, _} <- ets:tab2list(?LOG)]), ran_once),
    ok = ?SUT:stop(S).

t_validation() ->
    {error, {duplicate_step_names, [a]}} = ?SUT:validate_plan(?MODULE, [a, b, a]),
    {error, {compensatable_after_commit_point, b}} =
        ?SUT:validate_plan(?MODULE, [#{name => p, kind => pivot}, b]),
    {error, {pivot_after_commit_point, q}} =
        ?SUT:validate_plan(?MODULE, [#{name => p, kind => pivot}, #{name => q, kind => pivot}]),
    {error, {unknown_step_options, a, [colour]}} =
        ?SUT:validate_plan(?MODULE, [#{name => a, colour => red}]),
    {error, {bad_step_option, a, timeout_ms, 0}} =
        ?SUT:validate_plan(?MODULE, [#{name => a, timeout_ms => 0}]),
    {error, {probe_not_exported, lists, a}} =
        ?SUT:validate_plan(lists, [#{name => a, on_doubt => probe}]),
    {error, {plan_must_be_a_nonempty_list, []}} = ?SUT:validate_plan(?MODULE, []),
    {ok, [#{kind := retriable, max_attempts := 20}]} =
        ?SUT:validate_plan(?MODULE, [#{name => r, kind => retriable}]),
    {Path, S} = fresh(#{}),
    {error, {bad_saga_id, <<"has space">>}} = ?SUT:run(S, <<"has space">>, ?MODULE, in([a], #{})),
    {error, {bad_saga_id, "list-id"}} = ?SUT:run(S, "list-id", ?MODULE, in([a], #{})),
    {error, {callbacks_missing, lists, _}} = ?SUT:run(S, <<"v1">>, lists, #{}),
    {error, {steps_raised, error, _}} = ?SUT:run(S, <<"v2">>, ?MODULE, not_a_map),
    {error, not_found} = ?SUT:status(S, <<"nope">>),
    {error, not_found} = ?SUT:resume(S, <<"nope">>),
    ok = ?SUT:stop(S),
    {error, {unknown_options, [colour]}} = start(Path, #{colour => blue}),
    {error, {bad_options, [{max_running, 0}]}} = start(Path, #{max_running => 0}),
    ok.

t_compaction() ->
    {Path, S1} = fresh(#{compact_min_bytes => 1}),
    Ids = [list_to_binary("bulk-" ++ integer_to_list(I)) || I <- lists:seq(1, 20)],
    [begin
         {ok, started} = ?SUT:run(S1, Id, ?MODULE, in([a, b], #{})),
         {ok, #{phase := completed}} = ?SUT:await(S1, Id, ?WAIT)
     end || Id <- Ids],
    #{compactions := C, journal_bytes := Bytes} = ?SUT:stats(S1),
    true = C >= 1,
    {ok, #{before_bytes := Bytes, after_bytes := After}} = ?SUT:compact(S1),
    true = After =< Bytes,
    ok = ?SUT:stop(S1),
    {ok, Recs, #{tail := clean}} = ?SUT:read_journal(Path),
    eq(20, length([x || {_, _, {tomb, completed, _}} <- Recs]), tombstones),
    {ok, S2} = start(Path, #{}),
    {ok, {existing, completed}} = ?SUT:run(S2, <<"bulk-1">>, ?MODULE, in([a, b], #{})),
    ok = ?SUT:stop(S2).

t_retention() ->
    {_, S} = fresh(#{retain_terminal => 3}),
    [begin
         Id = list_to_binary("ret-" ++ integer_to_list(I)),
         {ok, started} = ?SUT:run(S, Id, ?MODULE, in([a], #{})),
         {ok, #{phase := completed}} = ?SUT:await(S, Id, ?WAIT)
     end || I <- lists:seq(1, 6)],
    #{terminal := 3} = ?SUT:stats(S),
    {error, not_found} = ?SUT:status(S, <<"ret-1">>),
    {ok, #{phase := completed}} = ?SUT:status(S, <<"ret-6">>),
    ok = ?SUT:stop(S).

t_plan_drift() ->
    Key = {asc_drift, erlang:unique_integer()},
    {Path, S1} = fresh(#{}),
    In = in([a, b], #{drift_key => Key, fwd => #{b => [block]}}),
    {ok, started} = ?SUT:run(S1, <<"t23">>, ?MODULE, In),
    receive {blocked, b, _} -> ok after ?WAIT -> error(never_blocked) end,
    kill(S1),
    persistent_term:put(Key, true),
    {ok, S2} = start(Path, #{}),
    {ok, #{phase := parked, parked_reason := {plan_drift, _, _}}} = ?SUT:status(S2, <<"t23">>),
    {error, {plan_drift, _, _}} = ?SUT:resume(S2, <<"t23">>),
    persistent_term:erase(Key),
    ok = ?SUT:resume(S2, <<"t23">>),
    {ok, #{phase := compensated}} = ?SUT:await(S2, <<"t23">>, ?WAIT),
    eq([{forward, a}, {forward, b}, {compensate, b}, {compensate, a}], calls(), calls),
    ok = ?SUT:stop(S2).

t_oversize() ->
    {Path, S} = fresh(#{max_term_bytes => 1024}),
    In = in([a, b], #{fwd => #{a => [{big, 5000}]}}),
    {ok, started} = ?SUT:run(S, <<"t24">>, ?MODULE, In),
    {ok, #{phase := completed}} = ?SUT:await(S, <<"t24">>, ?WAIT),
    {ok, Recs, _} = ?SUT:read_journal(Path),
    [{done, a, {oversize_result, _}}] = [E || {_, _, E = {done, a, _}} <- Recs],
    {error, {input_too_large, _}} =
        ?SUT:run(S, <<"t24b">>, ?MODULE, In#{pad => binary:copy(<<"y">>, 4000)}),
    ok = ?SUT:stop(S).

t_max_running() ->
    {_, S} = fresh(#{max_running => 2}),
    Ids = [list_to_binary("mr-" ++ integer_to_list(I)) || I <- lists:seq(1, 5)],
    In = in([#{name => a, timeout_ms => 5000}], #{fwd => #{a => [{notify_sleep, 80}]}}),
    [{ok, started} = ?SUT:run(S, Id, ?MODULE, In) || Id <- Ids],
    #{running := Running, queued := Queued} = ?SUT:stats(S),
    true = Running =< 2,
    eq(5, Running + Queued, accounted),
    [{ok, #{phase := completed}} = ?SUT:await(S, Id, ?WAIT) || Id <- Ids],
    ok = ?SUT:stop(S).

%%% ------------------------------------------------------------------
%%% Helpers
%%% ------------------------------------------------------------------

in(Steps, Extra) -> maps:merge(#{steps => Steps, owner => self()}, Extra).

fresh(Extra) ->
    Dir = filename:join(os:getenv("TMPDIR", "/tmp"),
                        lists:flatten(io_lib:format("asc_test_~s_~b_~b",
                                                    [os:getpid(), erlang:system_time(),
                                                     erlang:unique_integer([positive])]))),
    Path = filename:join(Dir, "saga.journal"),
    {ok, S} = start(Path, Extra),
    {Path, S}.

start(Path, Extra) ->
    ?SUT:start(maps:merge(#{journal => Path, backoff_base_ms => 1, backoff_cap_ms => 5}, Extra)).

kill(Pid) ->
    Ref = monitor(process, Pid),
    exit(Pid, kill),
    receive {'DOWN', Ref, process, Pid, _} -> ok end.

calls() -> [{K, N} || {_, K, N, _, _, _} <- ets:tab2list(?LOG)].

summarize({started, _, _, _}) -> started;
summarize({finished, O}) -> {finished, O};
summarize(E) when tuple_size(E) >= 2 -> {element(1, E), element(2, E)};
summarize(E) -> E.

eq(Same, Same, _What) -> ok;
eq(Expected, Actual, What) -> error({mismatch, What, {expected, Expected}, {actual, Actual}}).

flush() ->
    receive _ -> flush() after 0 -> ok end.
