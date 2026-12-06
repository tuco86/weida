%% The values that cross: a message is a list of frames, the constants are
%% the header's, and what a monitor or a device reports reads libzmq's own
%% forms. The Python package's tests/unit/test_values.py and test_convert.py
%% for what needs no socket to connect, as the JavaScript package's
%% values.test.js and convert.test.js. The unit tier.
-module(weida_zmq_values_tests).

-include_lib("eunit/include/eunit.hrl").
-include("../include/weida_zmq.hrl").

values_test_() ->
    weida_testing:tests([
        {"the constants are the header's", fun constants/0},
        {"the named constants are the library's", fun named_constants/0},
        {"a message is a binary or a list of frames", fun message_forms/0},
        {"a message of no frames does not exist", fun no_frames/0},
        {"a string with a nul is refused, not truncated", fun nul/0},
        {"integers are held to their c types", fun c_types/0},
        {"a monitor event is typed and reads libzmq's two-frame form", fun monitor_event/0},
        {"the statistics of a steerable proxy read as counters", fun statistics/0}
    ]).

constants() ->
    Constants = weida_zmq:constants(),
    ?assertEqual(107, map_size(Constants)),
    ?assertEqual(1, weida_zmq:constant(<<"EFSM">>)),
    ?assertEqual(1, weida_zmq:constant('WEIDA_ZMQ_EFSM')),
    ?assertEqual(1, weida_zmq:constant("EFSM")),
    ?assertEqual(maps:get(<<"WEIDA_ZMQ_EAGAIN">>, Constants), weida_zmq:constant(<<"EAGAIN">>)),
    ?assertError(badarg, weida_zmq:constant(<<"NOT_A_CONSTANT">>)).

named_constants() ->
    ?assertEqual(weida_zmq:constant(<<"DEFAULT_CLOSE_BUDGET_MS">>), ?WEIDA_ZMQ_DEFAULT_CLOSE_BUDGET_MS),
    ?assertEqual(weida_zmq:constant(<<"DEFAULT_MAX_MESSAGE_SIZE">>), ?WEIDA_ZMQ_DEFAULT_MAX_MESSAGE_SIZE),
    ?assertEqual(weida_zmq:constant(<<"DEFAULT_MAX_SOCKETS">>), ?WEIDA_ZMQ_DEFAULT_MAX_SOCKETS),
    ?assertEqual(weida_zmq:constant(<<"EVENTS_ALL">>), ?WEIDA_ZMQ_EVENTS_ALL),
    ?assertEqual(weida_zmq:zap_endpoint(), ?WEIDA_ZMQ_ZAP_ENDPOINT),
    ?assertEqual(weida_zmq:steer_command(pause), ?WEIDA_ZMQ_CONTROL_PAUSE),
    ?assertEqual(weida_zmq:steer_command(resume), ?WEIDA_ZMQ_CONTROL_RESUME),
    ?assertEqual(weida_zmq:steer_command(terminate), ?WEIDA_ZMQ_CONTROL_TERMINATE),
    ?assertEqual(weida_zmq:steer_command(statistics), ?WEIDA_ZMQ_CONTROL_STATISTICS),
    ?assertError(badarg, weida_zmq:steer_command(stop)).

message_forms() ->
    % Each form is taken by a send: without a peer, ZMQ_DONTWAIT answers
    % EAGAIN, which a refused message never reaches.
    {ok, Context} = weida_zmq:context_new(),
    {ok, Source} = weida_zmq:socket_new(Context, push),
    [
        ?assertMatch({error, #{kind := 'EAGAIN'}}, weida_zmq:send_nowait(Source, Message), Message)
     || Message <- [
            <<"a">>,
            <<>>,
            [<<"a">>, <<>>],
            [<<"a">>, [<<"b">>, "c"]],
            ["text"]
        ]
    ],
    [
        ?assertError(badarg, weida_zmq:send_nowait(Source, Message))
     || Message <- ["text", [<<"a">>, 42], 42, undefined, [<<"a">> | <<"b">>]]
    ],
    weida_zmq:drop(Context).

no_frames() ->
    % The smallest message is one empty frame, the envelope delimiter every
    % request-reply pattern prepends; one of no frames is the library's
    % refusal.
    {ok, Context} = weida_zmq:context_new(),
    {ok, Source} = weida_zmq:socket_new(Context, push),
    ?assertMatch({error, #{kind := 'EINVAL', zmq_errno := <<"EINVAL">>}}, weida_zmq:send_nowait(Source, [])),
    ?assertMatch({error, #{kind := 'EINVAL'}}, weida_zmq:send(Source, [], infinity)),
    ?assertMatch({error, #{kind := 'EAGAIN'}}, weida_zmq:send_nowait(Source, [<<>>])),
    weida_zmq:drop(Context).

nul() ->
    {ok, Context} = weida_zmq:context_new(),
    {ok, Socket} = weida_zmq:socket_new(Context, pair),
    ?assertError(badarg, weida_zmq:connect(Socket, <<"inproc://a", 0, "b">>, infinity)),
    ?assertError(badarg, weida_zmq:bind(Socket, <<"inproc://a", 0, "b">>, infinity)),
    ?assertError(badarg, weida_zmq:zap_reply_allowed(<<"1">>, <<"ad", 0, "min">>)),
    weida_zmq:drop(Context).

c_types() ->
    {ok, Context} = weida_zmq:context_new(),
    {ok, Socket} = weida_zmq:socket_new(Context, pair),
    ?assertError(badarg, weida_zmq:monitor(Socket, 65536, infinity)),
    ?assertError(badarg, weida_zmq:monitor(Socket, -1, infinity)),
    ?assertError(badarg, weida_zmq:zap_reply_refused(<<"1">>, 1 bsl 40, <<"no">>)),
    ?assertError(badarg, weida_zmq:context_owned(#{max_sockets => 1 bsl 64})),
    weida_zmq:drop(Context).

monitor_event() ->
    % The form the zguide's Espresso recipe reads: the event as a 16-bit and
    % its value as a 32-bit little-endian number, then the endpoint.
    Retried = weida_zmq:constant(<<"EVENT_CONNECT_RETRIED">>),
    {ok, Event} = weida_zmq:monitor_event_decode([
        <<Retried:16/little, 100:32/little>>, <<"tcp://127.0.0.1:5555">>
    ]),
    ?assertMatch(
        #{id := Retried, name := connect_retried, value := 100, endpoint := <<"tcp://127.0.0.1:5555">>},
        Event
    ),
    ?assertMatch({error, #{kind := _}}, weida_zmq:monitor_event_decode([<<"x">>])).

statistics() ->
    % The reply to STATISTICS: eight frames of a 64-bit little-endian
    % counter each.
    Frames = [<<N:64/little>> || N <- lists:seq(1, 8)],
    {ok, Statistics} = weida_zmq:proxy_statistics_decode(Frames),
    ?assertEqual(
        #{
            frontend_messages_in => 1,
            frontend_bytes_in => 2,
            frontend_messages_out => 3,
            frontend_bytes_out => 4,
            backend_messages_in => 5,
            backend_bytes_in => 6,
            backend_messages_out => 7,
            backend_bytes_out => 8,
            refused => 0
        },
        Statistics
    ),
    ?assertMatch({error, #{kind := _}}, weida_zmq:proxy_statistics_decode([<<"x">>])).
