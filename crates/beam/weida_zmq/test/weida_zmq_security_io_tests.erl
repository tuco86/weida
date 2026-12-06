%% PLAIN, CURVE, and a ZAP handler written in Erlang. The Python package's
%% tests/integration/test_security.py, as the JavaScript package's
%% security.test.js and the JVM package's SecurityTest.
%%
%% The handler is the interesting part: 27/ZAP is an in-process
%% request-reply dialog over inproc://zeromq.zap.01, so a handler written in
%% Erlang is a REP socket of this package bound to that endpoint and nothing
%% else: no callback registration, and the library's handshake waits for an
%% answer from a socket rather than calling into Erlang. The refusal tests
%% assert that a refusal stops the connection before any message flows,
%% proved by the absence of the message rather than by the status code. The
%% integration tier.
-module(weida_zmq_security_io_tests).

-include_lib("eunit/include/eunit.hrl").
-include("../include/weida_zmq.hrl").

-import(weida_zmq_helpers, [socket/3, done/1]).

security_test_() ->
    weida_testing:tests(
        [
            {"an erlang zap handler answers 200 and the message flows", fun allowed/0}
        ] ++
            [
                {"a refusal " ++ integer_to_list(Status) ++ " stops the connection before any message flows",
                    fun() -> refused(Status, Text) end}
             || {Status, Text} <- [{400, <<"no">>}, {300, <<"try again later">>}, {500, <<"broken handler">>}]
            ] ++
            [
                {"curve authenticates both ends and zap sees the client's key", fun curve/0},
                {"a routing id set as an option is what the peer announces", fun routing_id/0},
                {"plain without a handler refuses rather than admits", fun no_handler/0},
                {"a handler that has the library read and write zap authorizes by credentials",
                    fun library_frames/0}
            ]
    ).

%% A ZAP handler in a process of its own answering what Decide(Request)
%% says, Request the frames a REP socket receives (version, request id,
%% domain, address, identity, mechanism, then the credentials): {Status,
%% Text, UserId}, or the reply's frames. close/1 on its socket ends it, with
%% the requests it was asked: {Handler, Done}.
handler(Context, Decide) ->
    Socket = weida_zmq_helpers:socket(Context, rep),
    {ok, ?WEIDA_ZMQ_ZAP_ENDPOINT} = weida_zmq:bind(Socket, ?WEIDA_ZMQ_ZAP_ENDPOINT, infinity),
    Done = weida_testing:async(fun() -> serve(Socket, Decide, []) end),
    {Socket, Done}.

serve(Socket, Decide, Asked) ->
    case weida_zmq:recv(Socket, infinity) of
        {ok, [_Version, RequestId | _] = Request} ->
            Reply =
                case Decide(Request) of
                    {Status, Text, UserId} ->
                        [<<"1.0">>, RequestId, integer_to_binary(Status), Text, UserId, <<>>];
                    Frames ->
                        Frames
                end,
            {ok, queued} = weida_zmq:send(Socket, Reply, infinity),
            serve(Socket, Decide, [Request | Asked]);
        {error, #{kind := 'ENOTSOCK'}} ->
            % close/1 ends the receive with ENOTSOCK.
            lists:reverse(Asked)
    end.

%% The requests the handler was asked, once it ended.
stop({Socket, Done}) ->
    ok = weida_zmq:close(Socket),
    weida_testing:await("the handler to end", Done).

plain_server() ->
    #{'ZMQ_PLAIN_SERVER' => true, 'ZMQ_ZAP_DOMAIN' => <<"test">>}.

plain_client(User, Password) ->
    #{'ZMQ_PLAIN_USERNAME' => User, 'ZMQ_PLAIN_PASSWORD' => Password}.

allowed() ->
    Context = weida_zmq_helpers:context(),
    Handler = handler(Context, fun(Request) ->
        [<<"1.0">>, _, <<"test">>, _, _, <<"PLAIN">>, <<"admin">>, <<"secret">>] = Request,
        {200, <<"welcome">>, <<"admin">>}
    end),
    Sink = socket(Context, pull, plain_server()),
    {ok, Endpoint} = weida_zmq:bind(Sink, <<"tcp://127.0.0.1:0">>, infinity),
    Source = socket(Context, push, plain_client(<<"admin">>, <<"secret">>)),
    ok = weida_zmq:connect(Source, Endpoint, infinity),
    ok = weida_zmq:send(Source, <<"authorized">>, infinity),
    ?assertEqual({ok, [<<"authorized">>]}, weida_zmq:recv(Sink, infinity)),
    % The user id the handler issued is readable on the peer, and it is not
    % the routing id.
    {ok, Peers} = weida_zmq:peers(Sink, infinity),
    [Authorized | _] = [Peer || #{user_id := UserId} = Peer <- Peers, UserId =/= undefined],
    ?assertMatch(#{user_id := <<"admin">>}, Authorized),
    ?assertNotEqual(maps:get(routing_id, Authorized), maps:get(user_id, Authorized)),
    ?assertNotEqual([], stop(Handler)),
    done(Context).

refused(Status, Text) ->
    % The assertion is the absence of the message, not the status code.
    Context = weida_zmq_helpers:context(),
    Handler = handler(Context, fun(_) -> {Status, Text, <<>>} end),
    Sink = socket(Context, pull, plain_server()),
    {ok, Endpoint} = weida_zmq:bind(Sink, <<"tcp://127.0.0.1:0">>, infinity),
    Source = socket(Context, push, plain_client(<<"admin">>, <<"secret">>)),
    ok = weida_zmq:connect(Source, Endpoint, infinity),
    % The send is a local queue operation; what must not happen is the
    % message arriving at a socket whose handler said no. Nowhere to send
    % it is also a refused connection.
    case weida_zmq:send(Source, <<"unauthorized">>, 500) of
        ok -> ok;
        {error, #{kind := 'EAGAIN'}} -> ok
    end,
    ?assertMatch({error, #{kind := 'EAGAIN'}}, weida_zmq:recv(Sink, 1000)),
    % And no peer of the server was ever authorized.
    {ok, Peers} = weida_zmq:peers(Sink, infinity),
    ?assertEqual([], [Peer || #{user_id := UserId} = Peer <- Peers, UserId =/= undefined]),
    ?assertNotEqual([], stop(Handler), "the handler was asked before anything flowed"),
    done(Context).

curve() ->
    {ok, {ServerPublic, ServerSecret}} = weida_zmq:curve_keypair(),
    {ok, {ClientPublic, ClientSecret}} = weida_zmq:curve_keypair(),
    Context = weida_zmq_helpers:context(),
    Handler = handler(Context, fun([_, _, _, _, _, <<"CURVE">>, _Key]) ->
        {200, <<>>, <<"curve-client">>}
    end),
    Sink = socket(Context, pull, #{
        'ZMQ_CURVE_SERVER' => true,
        'ZMQ_CURVE_SECRETKEY' => ServerSecret,
        'ZMQ_ZAP_DOMAIN' => <<"test">>
    }),
    {ok, Endpoint} = weida_zmq:bind(Sink, <<"tcp://127.0.0.1:0">>, infinity),
    % A key in either form: its 32 octets or its 40 characters of Z85.
    {ok, ClientPublicZ85} = weida_zmq:curve_public_key_to_z85(ClientPublic),
    Source = socket(Context, push, #{
        'ZMQ_CURVE_SERVERKEY' => ServerPublic,
        'ZMQ_CURVE_PUBLICKEY' => ClientPublicZ85,
        'ZMQ_CURVE_SECRETKEY' => ClientSecret
    }),
    ok = weida_zmq:connect(Source, Endpoint, infinity),
    ok = weida_zmq:send(Source, <<"encrypted">>, infinity),
    ?assertEqual({ok, [<<"encrypted">>]}, weida_zmq:recv(Sink, infinity)),
    {ok, [#{user_id := <<"curve-client">>}]} = weida_zmq:peers(Sink, infinity),
    % CURVE's credential is the peer's long-term public key, 32 octets.
    [[_, _, _, _, _, <<"CURVE">>, Seen] | _] = stop(Handler),
    ?assertEqual(ClientPublic, Seen),
    done(Context).

routing_id() ->
    Context = weida_zmq_helpers:context(),
    Router = weida_zmq_helpers:socket(Context, router),
    {ok, Endpoint} = weida_zmq:bind(Router, <<"inproc://routing-id">>, infinity),
    Dealer = socket(Context, dealer, #{'ZMQ_ROUTING_ID' => <<"worker-3">>}),
    ok = weida_zmq:connect(Dealer, Endpoint, infinity),
    ok = weida_zmq:send(Dealer, <<"hello">>, infinity),
    % ROUTER addresses the id the peer chose.
    ?assertMatch({ok, [<<"worker-3">>, <<"hello">>]}, weida_zmq:recv(Router, infinity)),
    {ok, Peers} = weida_zmq:peers(Router, infinity),
    ?assert(lists:member(<<"worker-3">>, [Id || #{routing_id := Id} <- Peers])),
    done(Context).

no_handler() ->
    % "The handler SHALL start before any server starts", and if it did
    % not.
    Context = weida_zmq_helpers:context(),
    Sink = socket(Context, pull, plain_server()),
    {ok, Endpoint} = weida_zmq:bind(Sink, <<"tcp://127.0.0.1:0">>, infinity),
    Source = socket(Context, push, plain_client(<<"admin">>, <<"secret">>)),
    ok = weida_zmq:connect(Source, Endpoint, infinity),
    case weida_zmq:send(Source, <<"never arrives">>, 500) of
        ok -> ok;
        {error, #{kind := 'EAGAIN'}} -> ok
    end,
    ?assertMatch({error, #{kind := 'EAGAIN'}}, weida_zmq:recv(Sink, 1000)),
    done(Context).

library_frames() ->
    % zap_request_decode/1 and the zap_reply functions in place of the
    % frames: the decision is the handler's, the wire form the library's.
    Context = weida_zmq_helpers:context(),
    Handler = handler(Context, fun(Frames) ->
        {ok, #{request_id := Id, mechanism := <<"PLAIN">>, plain := {User, Password}}} =
            weida_zmq:zap_request_decode(Frames),
        {ok, Reply} =
            case Password of
                <<"secret">> -> weida_zmq:zap_reply_allowed(Id, User);
                _ -> weida_zmq:zap_reply_refused(Id, weida_zmq:constant(<<"ZAP_STATUS_AUTHENTICATION_FAILURE">>), <<"no">>)
            end,
        Reply
    end),
    Sink = socket(Context, pull, plain_server()),
    {ok, Endpoint} = weida_zmq:bind(Sink, <<"tcp://127.0.0.1:0">>, infinity),
    Wrong = socket(Context, push, plain_client(<<"mallory">>, <<"guess">>)),
    ok = weida_zmq:connect(Wrong, Endpoint, infinity),
    case weida_zmq:send(Wrong, <<"refused">>, 500) of
        ok -> ok;
        {error, #{kind := 'EAGAIN'}} -> ok
    end,
    Right = socket(Context, push, plain_client(<<"admin">>, <<"secret">>)),
    ok = weida_zmq:connect(Right, Endpoint, infinity),
    ok = weida_zmq:send(Right, <<"admitted">>, infinity),
    ?assertEqual({ok, [<<"admitted">>]}, weida_zmq:recv(Sink, infinity)),
    % The refused one never arrives.
    ?assertMatch({error, #{kind := 'EAGAIN'}}, weida_zmq:recv(Sink, 500)),
    {ok, Peers} = weida_zmq:peers(Sink, infinity),
    ?assert(lists:member(<<"admin">>, [Id || #{user_id := Id} <- Peers])),
    Users = [User || [_, _, _, _, _, <<"PLAIN">>, User, _] <- stop(Handler)],
    ?assert(lists:member(<<"admin">>, Users)),
    ?assert(lists:member(<<"mallory">>, Users)),
    done(Context).
