%% What a socket refuses when it is opened or told to dial: an option its
%% protocol has no use for, a subscription on a socket with none, a
%% transport the library does not speak, a TLS endpoint with no
%% configuration. The Python package's tests/integration/test_refusals.py,
%% as the JVM package's RefusalsTest.
-module(weida_nng_refusals_io_tests).

-include_lib("eunit/include/eunit.hrl").
-include("weida_nng.hrl").

refusals_test_() ->
    weida_testing:tests([
        {"a buffer a protocol does not have is refused when the socket opens", fun no_buffer/0},
        {"a refused socket does not hold a place in the context", fun no_place/0},
        {"a subscription on a socket without subscriptions is refused by name", fun no_subscriptions/0},
        {"an unknown transport is refused with what this library speaks", fun unknown_transport/0},
        {"a tls endpoint with no tls configured is refused", fun tls_unconfigured/0},
        {"a url past nng_maxaddrlen is refused before it is parsed", fun long_url/0},
        {"recv_max_size is settable per socket and bounds a peer's declaration", fun recv_max_size/0},
        {"a wrong protocol pairing is refused by the dial", fun wrong_pairing/0},
        {"nothing listening is a refused connection", fun nothing_listening/0},
        {"a second listener on one address is in use", fun in_use/0}
    ]).

contains(Failure, Text) ->
    ?assertNotEqual(nomatch, string:find(maps:get(message, Failure), Text), Failure).

no_buffer() ->
    % REQ holds one transaction per context, so there is nothing to queue.
    Context = weida_nng_io:context(),
    {error, Refused} = weida_nng:req_socket_new(Context, #{send_depth => 4}),
    ?assertMatch(#{kind := 'ENOTSUP'}, Refused),
    contains(Refused, "NNG_OPT_SENDBUF"),
    % The same options are fine on a socket type that has the buffer.
    {ok, Push} = weida_nng:push_socket_new(Context, #{send_depth => 4}),
    weida_nng_io:held(Push),
    {ok, _} = weida_nng_io:shutdown(Context).

no_place() ->
    Context = weida_nng_io:context(#{max_sockets => 1}),
    ?assertMatch({error, #{kind := 'ENOTSUP'}}, weida_nng:req_socket_new(Context, #{send_depth => 4})),
    ?assertMatch({error, #{kind := 'ENOTSUP'}}, weida_nng:push_socket_new(Context, #{subscribe => <<"x">>})),
    _Only = weida_nng_io:socket(pull, Context),
    ?assertEqual(1, weida_nng:context_socket_count(Context)),
    ?assertMatch({error, #{kind := 'ENOFILES'}}, weida_nng:pull_socket_new(Context)),
    {ok, _} = weida_nng_io:shutdown(Context).

no_subscriptions() ->
    Context = weida_nng_io:context(),
    {error, Refused} = weida_nng:push_socket_new(Context, #{subscribe => [<<"weather.">>]}),
    ?assertMatch(#{kind := 'ENOTSUP'}, Refused),
    contains(Refused, "NNG_OPT_SUB_SUBSCRIBE"),
    {ok, Sub} = weida_nng:sub_socket_new(Context, #{subscribe => [<<"weather.">>]}),
    weida_nng_io:held(Sub),
    {ok, _} = weida_nng_io:shutdown(Context).

unknown_transport() ->
    Context = weida_nng_io:context(),
    Socket = weida_nng_io:socket(pull, Context),
    {error, Refused} = weida_nng:socket_listen(Socket, <<"ws://127.0.0.1:0">>, infinity),
    ?assertMatch(#{kind := 'ENOTSUP'}, Refused),
    Message = string:lowercase(maps:get(message, Refused)),
    ?assertNotEqual(nomatch, string:find(Message, "websocket")),
    {ok, _} = weida_nng_io:shutdown(Context).

tls_unconfigured() ->
    % A TLS transport with no configuration would be a TCP transport with a
    % different name, so the library refuses it rather than dialling.
    Context = weida_nng_io:context(),
    Socket = weida_nng_io:socket(req, Context),
    {error, Refused} = weida_nng:socket_dial(Socket, <<"tls+tcp://127.0.0.1:9">>, infinity),
    ?assertMatch(#{kind := 'EINVAL'}, Refused),
    ?assertNotEqual(nomatch, string:find(string:lowercase(maps:get(message, Refused)), "tls")),
    ?assertMatch({error, #{kind := 'EINVAL'}}, weida_nng:socket_listen(Socket, <<"tls+tcp://127.0.0.1:0">>, infinity)),
    {ok, _} = weida_nng_io:shutdown(Context).

long_url() ->
    Context = weida_nng_io:context(),
    Socket = weida_nng_io:socket(pull, Context),
    Long = iolist_to_binary(["inproc://", binary:copy(<<"n">>, ?WEIDA_NNG_MAXADDRLEN)]),
    {error, Refused} = weida_nng:socket_listen(Socket, Long, infinity),
    ?assertMatch(#{kind := 'EADDRINVAL'}, Refused),
    contains(Refused, integer_to_list(?WEIDA_NNG_MAXADDRLEN)),
    {ok, _} = weida_nng_io:shutdown(Context).

recv_max_size() ->
    Context = weida_nng_io:context(),
    Puller = weida_nng_io:socket(pull, Context, #{recv_max_size => 64, recv_timeout_ms => 1000}),
    ?assertMatch({ok, #{recv_max_size := 64}}, weida_nng:socket_options(Puller)),
    {ok, Url} = weida_nng:socket_listen(Puller, <<"tcp://127.0.0.1:0">>, infinity),
    Pusher = weida_nng_io:socket(push, Context),
    {ok, _} = weida_nng:socket_dial(Pusher, Url, infinity),
    ok = weida_nng:socket_send(Pusher, binary:copy(<<"x">>, 128), infinity),
    % The oversize message is refused from its declared length and the
    % connection ends; nothing arrives.
    ?assertMatch({error, #{kind := 'ETIMEDOUT'}}, weida_nng:socket_recv(Puller, infinity)),
    {ok, _} = weida_nng_io:shutdown(Context).

wrong_pairing() ->
    Context = weida_nng_io:context(),
    Pull = weida_nng_io:socket(pull, Context),
    {ok, Url} = weida_nng:socket_listen(Pull, <<"tcp://127.0.0.1:0">>, infinity),
    Other = weida_nng_io:socket(pull, Context),
    ?assertMatch({error, #{kind := 'EPROTO'}}, weida_nng:socket_dial(Other, Url, infinity)),
    {ok, _} = weida_nng_io:shutdown(Context).

nothing_listening() ->
    First = weida_nng_io:context(),
    Listener = weida_nng_io:socket(pull, First),
    {ok, Url} = weida_nng:socket_listen(Listener, <<"tcp://127.0.0.1:0">>, infinity),
    ok = weida_nng:drop(Listener),
    {ok, _} = weida_nng:context_shutdown(First, infinity),
    Context = weida_nng_io:context(),
    Dialer = weida_nng_io:socket(push, Context),
    ?assertMatch({error, #{kind := 'ECONNREFUSED'}}, weida_nng:socket_dial(Dialer, Url, infinity)),
    {ok, _} = weida_nng_io:shutdown(Context).

in_use() ->
    Context = weida_nng_io:context(),
    First = weida_nng_io:socket(pull, Context),
    {ok, Url} = weida_nng:socket_listen(First, <<"tcp://127.0.0.1:0">>, infinity),
    Second = weida_nng_io:socket(pull, Context),
    ?assertMatch({error, #{kind := 'EADDRINUSE'}}, weida_nng:socket_listen(Second, Url, infinity)),
    {ok, _} = weida_nng_io:shutdown(Context).
