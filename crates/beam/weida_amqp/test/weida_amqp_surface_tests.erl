%% The surface, and what every function refuses before it starts anything;
%% no socket is opened. The Python package's tests/unit/test_surfaces.py
%% for what has an Erlang meaning (docs/libraries/amqp-beam.md section 4:
%% one surface, every waiting function with a trailing timeout, a dropped
%% handle refusing what is asked of it), as the JVM package's SurfaceTest.
%% The unit tier.
-module(weida_amqp_surface_tests).

-include_lib("eunit/include/eunit.hrl").

surface_test_() ->
    weida_testing:tests([
        {"every function that waits takes a trailing timeout", fun trailing_timeouts/0},
        {"the waiting functions are the ones exported with a timeout last", fun every_waiting_function/0},
        {"a context owns a reactor, and its term is the reactor's", fun owned_and_shared/0},
        {"the worker threads are at least one", fun worker_threads/0},
        {"a dropped context refuses a connect with HandleClosed", fun dropped_context/0},
        {"a connect refuses what it cannot send before it starts", fun connect_refuses/0},
        {"the default container id is this package's", fun container_id/0},
        {"a handle of another kind is badarg", fun another_kind/0},
        {"a delivering process sends to a pid or a registered name", fun receivers/0}
    ]).

%% The waiting functions with their arity: each takes Timeout last.
waiting() ->
    H = make_ref(),
    [
        {connect, 4, fun(T) -> weida_amqp:connect("127.0.0.1", 1, #{}, T) end},
        {connection_connect, 5, fun(T) -> weida_amqp:connection_connect(H, "127.0.0.1", 1, #{}, T) end},
        {connection_begin, 2, fun(T) -> weida_amqp:connection_begin(H, T) end},
        {connection_begin, 3, fun(T) -> weida_amqp:connection_begin(H, #{}, T) end},
        {connection_close, 2, fun(T) -> weida_amqp:connection_close(H, T) end},
        {connection_close, 4, fun(T) -> weida_amqp:connection_close(H, undefined, undefined, T) end},
        {connection_closed, 2, fun(T) -> weida_amqp:connection_closed(H, T) end},
        {session_attach, 5, fun(T) -> weida_amqp:session_attach(H, <<"l">>, sender, <<"q">>, T) end},
        {session_attach, 6, fun(T) -> weida_amqp:session_attach(H, <<"l">>, sender, <<"q">>, #{}, T) end},
        {session_flow, 3, fun(T) -> weida_amqp:session_flow(H, false, T) end},
        {session_end, 2, fun(T) -> weida_amqp:session_end(H, T) end},
        {session_end, 4, fun(T) -> weida_amqp:session_end(H, undefined, undefined, T) end},
        {session_next_event, 2, fun(T) -> weida_amqp:session_next_event(H, T) end},
        {link_grant_credit, 3, fun(T) -> weida_amqp:link_grant_credit(H, 1, T) end},
        {link_drain, 2, fun(T) -> weida_amqp:link_drain(H, T) end},
        {link_stop, 2, fun(T) -> weida_amqp:link_stop(H, T) end},
        {link_replenish_session_window, 2, fun(T) -> weida_amqp:link_replenish_session_window(H, T) end},
        {link_accept, 3, fun(T) -> weida_amqp:link_accept(H, 0, T) end},
        {link_reject, 3, fun(T) -> weida_amqp:link_reject(H, 0, T) end},
        {link_reject, 5, fun(T) -> weida_amqp:link_reject(H, 0, undefined, undefined, T) end},
        {link_release, 3, fun(T) -> weida_amqp:link_release(H, 0, T) end},
        {link_modify, 5, fun(T) -> weida_amqp:link_modify(H, 0, undefined, undefined, T) end},
        {link_settle, 5, fun(T) -> weida_amqp:link_settle(H, 0, 0, accepted, T) end},
        {link_settled, 3, fun(T) -> weida_amqp:link_settled(H, 0, T) end},
        {link_send, 3, fun(T) -> weida_amqp:link_send(H, <<"m">>, T) end},
        {link_send_nowait, 3, fun(T) -> weida_amqp:link_send_nowait(H, <<"m">>, T) end},
        {link_send_payload, 3, fun(T) -> weida_amqp:link_send_payload(H, <<"m">>, T) end},
        {link_detach, 2, fun(T) -> weida_amqp:link_detach(H, T) end},
        {link_detach, 5, fun(T) -> weida_amqp:link_detach(H, true, undefined, undefined, T) end},
        {link_next_delivery, 2, fun(T) -> weida_amqp:link_next_delivery(H, T) end},
        {link_next_event, 2, fun(T) -> weida_amqp:link_next_event(H, T) end}
    ].

trailing_timeouts() ->
    % A negative, a float or an atom other than infinity is a caller's
    % mistake, refused before anything starts (these handles are no
    % handles, so a valid timeout gets as far as the NIF's own badarg).
    [?assertError(badarg, Wait(Bad)) || {_, _, Wait} <- waiting(), Bad <- [-1, 1.5, forever]],
    ?assertEqual(31, length(waiting())).

every_waiting_function() ->
    % Every exported function whose name says it waits (a connect, an op of
    % a connection, a session or a link, a take) is listed above with each
    % of its arities: none is left without a timeout.
    Listed = lists:sort([{Name, Arity} || {Name, Arity, _} <- waiting()]),
    Reads = [
        link_name,
        link_role,
        link_output_handle,
        link_input_handle,
        link_get_state,
        link_negotiated,
        link_remote_source,
        link_remote_target,
        link_credit,
        link_may_send,
        link_unsettled,
        link_deliver,
        link_events_deliver,
        link_options_validate,
        session_outgoing_channel,
        session_incoming_channel,
        session_get_state,
        session_windows,
        session_may_send,
        session_events_deliver,
        session_options_new,
        connection_state,
        connection_remote,
        connection_get_options,
        connection_options_validate
    ],
    Exported = lists:sort([
        {Name, Arity}
     || {Name, Arity} <- weida_amqp:module_info(exports),
        lists:any(
            fun(Prefix) -> lists:prefix(Prefix, atom_to_list(Name)) end, ["connect", "connection_", "session_", "link_"]
        ),
        not lists:member(Name, Reads)
    ]),
    ?assertEqual(Exported, Listed).

owned_and_shared() ->
    {ok, Context} = weida_amqp:context_owned(1),
    % A context term is the reactor: a copy of it is the same context, and
    % dropping either drops it.
    Second = Context,
    ok = weida_amqp:drop(Second),
    ?assertMatch(
        {error, #{kind := 'HandleClosed'}},
        weida_amqp:connection_connect(Context, "127.0.0.1", 1, #{}, infinity)
    ).

worker_threads() ->
    ?assertError(badarg, weida_amqp:context_owned(0)),
    ?assertError(badarg, weida_amqp:context_owned(-1)),
    ?assertError(badarg, weida_amqp:context_owned(two)),
    {ok, Context} = weida_amqp:context_owned(2),
    weida_amqp:drop(Context).

dropped_context() ->
    {ok, Context} = weida_amqp:context_owned(1),
    ok = weida_amqp:drop(Context),
    ok = weida_amqp:drop(Context),
    {error, Failure} = weida_amqp:connection_connect(Context, "127.0.0.1", 1, #{}, infinity),
    ?assertMatch(#{kind := 'HandleClosed', code := closed}, Failure).

connect_refuses() ->
    {ok, Context} = weida_amqp:context_owned(1),
    ?assertError(badarg, weida_amqp:connection_connect(Context, undefined, 1, #{}, infinity)),
    ?assertError(badarg, weida_amqp:connection_connect(Context, <<"127.0.0.1", 0>>, 1, #{}, infinity)),
    ?assertError(badarg, weida_amqp:connection_connect(Context, "127.0.0.1", 65536, #{}, infinity)),
    ?assertError(badarg, weida_amqp:connection_connect(Context, "127.0.0.1", -1, #{}, infinity)),
    ?assertError(badarg, weida_amqp:connection_connect(Context, "127.0.0.1", 1, #{colour => blue}, infinity)),
    ?assertError(badarg, weida_amqp:connection_connect(Context, "127.0.0.1", 1, not_a_map, infinity)),
    weida_amqp:drop(Context).

container_id() ->
    {ok, #{container_id := Id}} = weida_amqp:connection_options_validate(#{}),
    ?assertEqual(<<"weida-amqp-beam">>, Id).

another_kind() ->
    % A context is not a connection: the NIF's resource type check.
    {ok, Context} = weida_amqp:context_owned(1),
    ?assertError(badarg, weida_amqp:connection_state(Context)),
    ?assertError(badarg, weida_amqp:link_credit(Context)),
    ?assertError(badarg, weida_amqp:session_windows(Context)),
    ?assertError(badarg, weida_amqp:delivery_body(Context)),
    weida_amqp:drop(Context).

receivers() ->
    [
        ?assertError(badarg, Deliver(make_ref(), To))
     || Deliver <- [fun weida_amqp:link_deliver/2, fun weida_amqp:link_events_deliver/2, fun weida_amqp:session_events_deliver/2],
        To <- [no_such_process, undefined, "name", 42]
    ].
