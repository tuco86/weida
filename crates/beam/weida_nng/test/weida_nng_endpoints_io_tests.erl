%% One dialler or listener with options of its own: the receive limit of
%% that endpoint, "set before endpoint creation, ideally per listener". The
%% Python package's tests/integration/test_endpoints.py, as the JVM
%% package's EndpointsTest.
-module(weida_nng_endpoints_io_tests).

-include_lib("eunit/include/eunit.hrl").

endpoints_test_() ->
    weida_testing:tests([
        {"a listener with a receive limit of its own ends a connection that exceeds it", fun listener_limit/0},
        {"an unlimited endpoint is zero and options are checked by type", fun unlimited/0},
        {"a dialler takes endpoint options too", fun dialler_limit/0}
    ]).

listener_limit() ->
    Context = weida_nng_io:context(),
    % The socket allows a megabyte; this listener allows 64 bytes.
    Puller = weida_nng_io:socket(pull, Context, #{recv_timeout_ms => 1000}),
    {ok, Strict} = weida_nng:socket_listen(Puller, <<"tcp://127.0.0.1:0">>, #{recv_max_size => 64}, infinity),
    Pusher = weida_nng_io:socket(push, Context),
    {ok, _} = weida_nng:socket_dial(Pusher, Strict, infinity),
    ok = weida_nng:socket_send(Pusher, binary:copy(<<"x">>, 128), infinity),
    ?assertMatch({error, #{kind := 'ETIMEDOUT'}}, weida_nng:socket_recv(Puller, infinity)),
    % Another listener of the same socket has the socket's limit.
    {ok, Open} = weida_nng:socket_listen(Puller, <<"tcp://127.0.0.1:0">>, infinity),
    Other = weida_nng_io:socket(push, Context),
    {ok, _} = weida_nng:socket_dial(Other, Open, infinity),
    Long = binary:copy(<<"y">>, 128),
    ok = weida_nng:socket_send(Other, Long, infinity),
    ?assertEqual(Long, weida_nng_io:received(Puller, "the message within the socket's limit")),
    {ok, _} = weida_nng_io:shutdown(Context).

unlimited() ->
    Context = weida_nng_io:context(),
    Puller = weida_nng_io:socket(pull, Context, #{recv_max_size => 16, recv_timeout_ms => 1000}),
    {ok, Url} = weida_nng:socket_listen(Puller, <<"tcp://127.0.0.1:0">>, #{recv_max_size => 0}, infinity),
    Pusher = weida_nng_io:socket(push, Context),
    {ok, _} = weida_nng:socket_dial(Pusher, Url, infinity),
    Long = binary:copy(<<"z">>, 4096),
    ok = weida_nng:socket_send(Pusher, Long, infinity),
    ?assertEqual(Long, weida_nng_io:received(Puller, "the message no endpoint limit refuses")),
    ?assertError(badarg, weida_nng:socket_dial(Pusher, Url, [{recv_max_size, 1}], infinity)),
    ?assertError(badarg, weida_nng:socket_dial(Pusher, Url, #{recv_max_size => <<"1">>}, infinity)),
    {ok, _} = weida_nng_io:shutdown(Context).

dialler_limit() ->
    Context = weida_nng_io:context(),
    Pusher = weida_nng_io:socket(push, Context),
    {ok, Url} = weida_nng:socket_listen(Pusher, <<"tcp://127.0.0.1:0">>, infinity),
    Puller = weida_nng_io:socket(pull, Context, #{recv_timeout_ms => 1000}),
    {ok, _} = weida_nng:socket_dial(Puller, Url, #{recv_max_size => 8}, infinity),
    weida_nng_io:pipes(Pusher, 1),
    ok = weida_nng:socket_send(Pusher, <<"too long for this dialler">>, infinity),
    ?assertMatch({error, #{kind := 'ETIMEDOUT'}}, weida_nng:socket_recv(Puller, infinity)),
    {ok, _} = weida_nng_io:shutdown(Context).
