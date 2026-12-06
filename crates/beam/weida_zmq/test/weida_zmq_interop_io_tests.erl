%% Interop: this package against libzmq through pyzmq (weida_zmq_pyzmq), in
%% both roles. The Python package's tests/integration/test_interop.py, as
%% the JavaScript package's interop.test.js and the JVM package's
%% InteropTest: every pairing both implementations support, each with this
%% package as the bound and as the connecting side and in either role of
%% the pattern (four runs per pattern), plus PLAIN and CURVE with the
%% security server on each side in turn. Left out, naming what to install,
%% where pyzmq is absent. The integration tier.
-module(weida_zmq_interop_io_tests).

-include_lib("eunit/include/eunit.hrl").
-include("../include/weida_zmq.hrl").

-import(weida_zmq_helpers, [socket/3, done/1]).

%% Every pairing both implementations support, as {Initiator, Responder}.
-define(PAIRINGS, [
    {req, rep},
    {dealer, router},
    {dealer, rep},
    {req, router},
    {push, pull},
    {pub, sub},
    {xpub, xsub},
    {pair, pair}
]).

interop_test_() ->
    weida_zmq_pyzmq:tests(
        ?MODULE,
        pyzmq,
        [
            {
                lists:flatten(
                    io_lib:format("~s/~s: this package the ~s, ~s", [
                        Initiator, Responder, Side, binding(Binds)
                    ])
                ),
                fun() -> pairing(Initiator, Responder, Side, Binds) end
            }
         || {Initiator, Responder} <- ?PAIRINGS, Side <- [initiator, responder], Binds <- [true, false]
        ] ++
            [
                {"plain with this package as the server", fun plain_here/0},
                {"plain with libzmq as the server", fun plain_there/0},
                {"a rep of this package answers a libzmq req", fun rep_answers/0}
            ]
    ) ++
        weida_zmq_pyzmq:tests(?MODULE, curve, [
            {"curve with this package as the server", fun curve_here/0},
            {"curve with libzmq as the server", fun curve_there/0}
        ]).

binding(true) -> "binding";
binding(false) -> "connecting".

%% ---- one end of an exchange, spoken by either side ----

kind(Type) -> string:uppercase(atom_to_binary(Type)).

hex(Frame) -> binary:encode_hex(iolist_to_binary(Frame), lowercase).

hex_message(Frames) -> lists:join($,, [hex(F) || F <- Frames]).

unhex(Text) -> [binary:decode_hex(F) || F <- binary:split(Text, <<",">>, [global])].

type({native, _, Type}) -> Type;
type({pyzmq, _, _, Kind}) -> binary_to_atom(string:lowercase(Kind)).

bind({native, Socket, _}) ->
    {ok, Endpoint} = weida_zmq:bind(Socket, <<"tcp://127.0.0.1:0">>, infinity),
    Endpoint;
bind({pyzmq, Port, Id, _}) ->
    [Endpoint] = weida_zmq_pyzmq:request(Port, [<<"bind">>, Id]),
    Endpoint.

connect({native, Socket, _}, Endpoint) ->
    ok = weida_zmq:connect(Socket, Endpoint, infinity);
connect({pyzmq, Port, Id, _}, Endpoint) ->
    [] = weida_zmq_pyzmq:request(Port, [<<"connect">>, Id, Endpoint]),
    ok.

subscribe({native, Socket, _}, Prefix) ->
    ok = weida_zmq:subscribe(Socket, Prefix, infinity);
subscribe({pyzmq, Port, Id, _}, Prefix) ->
    [] = weida_zmq_pyzmq:request(Port, [<<"subscribe">>, Id, hex(Prefix)]),
    ok.

send({native, Socket, _}, Frames) ->
    case weida_zmq:send(Socket, Frames, infinity) of
        ok -> ok;
        {ok, queued} -> ok;
        {ok, #{}} -> ok
    end;
send({pyzmq, Port, Id, _}, Frames) ->
    [] = weida_zmq_pyzmq:request(Port, [<<"send">>, Id, hex_message(Frames)]),
    ok.

recv({native, Socket, _}) ->
    {ok, Frames} = weida_zmq:recv(Socket, infinity),
    Frames;
recv({pyzmq, Port, Id, _}) ->
    [Frames] = weida_zmq_pyzmq:request(Port, [<<"recv">>, Id]),
    unhex(Frames).

%% The next message if one arrives within 50 ms, else `undefined`.
try_recv({native, Socket, _}) ->
    case weida_zmq:recv(Socket, 50) of
        {ok, Frames} -> Frames;
        {error, #{kind := 'EAGAIN'}} -> undefined
    end;
try_recv({pyzmq, Port, Id, _}) ->
    case weida_zmq_pyzmq:request(Port, [<<"try_recv">>, Id]) of
        [<<"-">>] -> undefined;
        [Frames] -> unhex(Frames)
    end.

%% One message each way, in whatever shape the pattern requires.
exchange(Initiator, Responder) ->
    exchange(type(Initiator), type(Responder), Initiator, Responder).

exchange(Publishing, Subscribing, Publisher, Subscriber) when
    {Publishing, Subscribing} =:= {pub, sub}; {Publishing, Subscribing} =:= {xpub, xsub}
->
    % A SUB's subscription travels with its session, so it is set once;
    % subscriptions are additive and not idempotent.
    Subscribing =:= sub andalso subscribe(Subscriber, <<"topic">>),
    % The slow joiner, which applies to the subscription too: an XSUB's
    % subscription is a message sent upstream, and a publisher with no peer
    % yet drops what it is given rather than blocking. So both the
    % subscription and the payload are retried until something crosses.
    published(Subscribing, Publisher, Subscriber);
exchange(push, pull, Initiator, Responder) ->
    ok = send(Initiator, [<<"task">>]),
    ?assertEqual([<<"task">>], recv(Responder));
exchange(pair, pair, Initiator, Responder) ->
    ok = send(Initiator, [<<"ping">>]),
    ?assertEqual([<<"ping">>], recv(Responder)),
    ok = send(Responder, [<<"pong">>]),
    ?assertEqual([<<"pong">>], recv(Initiator));
exchange(Asking, Answering, Initiator, Responder) ->
    % The request-reply family: the envelope is the pattern, so what a
    % ROUTER sees and what a REQ sends differ by exactly the frames the RFC
    % names.
    ok = send(
        Initiator,
        case Asking of
            dealer -> [<<>>, <<"question">>];
            req -> [<<"question">>]
        end
    ),
    Request = recv(Responder),
    ?assertEqual(<<"question">>, lists:last(Request)),
    ok = send(
        Responder,
        case Answering of
            router -> lists:droplast(Request) ++ [<<"answer">>];
            rep -> [<<"answer">>]
        end
    ),
    ?assertEqual(<<"answer">>, lists:last(recv(Initiator))).

published(Subscribing, Publisher, Subscriber) ->
    Subscribing =:= xsub andalso send(Subscriber, [<<1, "topic">>]),
    ok = send(Publisher, [<<"topic">>, <<"payload">>]),
    case try_recv(Subscriber) of
        undefined -> published(Subscribing, Publisher, Subscriber);
        Received -> ?assertEqual([<<"topic">>, <<"payload">>], Received)
    end.

pairing(Initiator, Responder, Side, NativeBinds) ->
    Context = weida_zmq_helpers:context(),
    Peer = weida_zmq_pyzmq:start(),
    Native = fun(Type) -> {native, weida_zmq_helpers:socket(Context, Type), Type} end,
    Foreign = fun(Type) -> weida_zmq_pyzmq:socket(Peer, kind(Type)) end,
    {First, Second} =
        case Side of
            initiator -> {Native(Initiator), Foreign(Responder)};
            responder -> {Foreign(Initiator), Native(Responder)}
        end,
    {Binder, Dialler} =
        case NativeBinds =:= (Side =:= initiator) of
            true -> {First, Second};
            false -> {Second, First}
        end,
    ok = connect(Dialler, bind(Binder)),
    exchange(First, Second),
    weida_zmq_pyzmq:close(Peer),
    done(Context).

%% A ZAP handler in Erlang answering one request with a 200 for UserId
%% after Check(Request): the reference its answer arrives with.
zap_once(Context, Check, UserId) ->
    Handler = weida_zmq_helpers:socket(Context, rep),
    {ok, _} = weida_zmq:bind(Handler, ?WEIDA_ZMQ_ZAP_ENDPOINT, infinity),
    weida_testing:async(fun() ->
        {ok, [_, RequestId | _] = Request} = weida_zmq:recv(Handler, infinity),
        Check(Request),
        {ok, queued} = weida_zmq:send(
            Handler, [<<"1.0">>, RequestId, <<"200">>, <<>>, UserId, <<>>], infinity
        ),
        answered
    end).

plain_here() ->
    % A ZAP handler written in Erlang authorizes a libzmq client.
    Context = weida_zmq_helpers:context(),
    Peer = weida_zmq_pyzmq:start(),
    Answered = zap_once(
        Context,
        fun([_, _, _, _, _, <<"PLAIN">>, <<"admin">>, <<"secret">>]) -> ok end,
        <<"admin">>
    ),
    Server = socket(Context, pull, #{'ZMQ_PLAIN_SERVER' => true, 'ZMQ_ZAP_DOMAIN' => <<"interop">>}),
    {ok, Endpoint} = weida_zmq:bind(Server, <<"tcp://127.0.0.1:0">>, infinity),
    Client = weida_zmq_pyzmq:socket(Peer, <<"PUSH">>),
    set(Client, <<"plain_username">>, hex(<<"admin">>)),
    set(Client, <<"plain_password">>, hex(<<"secret">>)),
    ok = connect(Client, Endpoint),
    ok = send(Client, [<<"plain from libzmq">>]),
    ?assertEqual({ok, [<<"plain from libzmq">>]}, weida_zmq:recv(Server, infinity)),
    answered = weida_testing:await("the handler's answer", Answered),
    weida_zmq_pyzmq:close(Peer),
    done(Context).

plain_there() ->
    % libzmq's own authenticator, and this package as the PLAIN client.
    Context = weida_zmq_helpers:context(),
    Peer = weida_zmq_pyzmq:start(),
    [] = weida_zmq_pyzmq:request(Peer, [<<"auth_plain">>, <<"admin">>, <<"secret">>]),
    Server = weida_zmq_pyzmq:socket(Peer, <<"PULL">>),
    set(Server, <<"plain_server">>, <<"1">>),
    Endpoint = bind(Server),
    Client = socket(Context, push, #{
        'ZMQ_PLAIN_USERNAME' => <<"admin">>, 'ZMQ_PLAIN_PASSWORD' => <<"secret">>
    }),
    ok = weida_zmq:connect(Client, Endpoint, infinity),
    ok = weida_zmq:send(Client, <<"plain from weida">>, infinity),
    ?assertEqual([<<"plain from weida">>], recv(Server)),
    weida_zmq_pyzmq:close(Peer),
    done(Context).

curve_here() ->
    % CURVE, with the boxes opened by libsodium on the other side.
    {ok, {ServerPublic, ServerSecret}} = weida_zmq:curve_keypair(),
    {ok, {ClientPublic, ClientSecret}} = weida_zmq:curve_keypair(),
    Context = weida_zmq_helpers:context(),
    Peer = weida_zmq_pyzmq:start(),
    Answered = zap_once(
        Context,
        fun([_, _, _, _, _, <<"CURVE">>, Key]) -> ?assertEqual(ClientPublic, Key) end,
        <<"curve-client">>
    ),
    Sink = socket(Context, pull, #{
        'ZMQ_CURVE_SERVER' => true,
        'ZMQ_CURVE_SECRETKEY' => ServerSecret,
        'ZMQ_ZAP_DOMAIN' => <<"interop">>
    }),
    {ok, Endpoint} = weida_zmq:bind(Sink, <<"tcp://127.0.0.1:0">>, infinity),
    Source = weida_zmq_pyzmq:socket(Peer, <<"PUSH">>),
    set(Source, <<"curve_serverkey">>, hex(z85(public, ServerPublic))),
    set(Source, <<"curve_publickey">>, hex(z85(public, ClientPublic))),
    set(Source, <<"curve_secretkey">>, hex(z85(secret, ClientSecret))),
    ok = connect(Source, Endpoint),
    ok = send(Source, [<<"curve from libzmq">>]),
    ?assertEqual({ok, [<<"curve from libzmq">>]}, weida_zmq:recv(Sink, infinity)),
    answered = weida_testing:await("the handler's answer", Answered),
    weida_zmq_pyzmq:close(Peer),
    done(Context).

curve_there() ->
    {ok, {ServerPublic, ServerSecret}} = weida_zmq:curve_keypair(),
    {ok, {ClientPublic, ClientSecret}} = weida_zmq:curve_keypair(),
    Context = weida_zmq_helpers:context(),
    Peer = weida_zmq_pyzmq:start(),
    [] = weida_zmq_pyzmq:request(Peer, [<<"auth_curve_any">>]),
    Sink = weida_zmq_pyzmq:socket(Peer, <<"PULL">>),
    set(Sink, <<"curve_server">>, <<"1">>),
    set(Sink, <<"curve_secretkey">>, hex(z85(secret, ServerSecret))),
    set(Sink, <<"curve_publickey">>, hex(z85(public, ServerPublic))),
    Endpoint = bind(Sink),
    Source = socket(Context, push, #{
        'ZMQ_CURVE_SERVERKEY' => ServerPublic,
        'ZMQ_CURVE_PUBLICKEY' => ClientPublic,
        'ZMQ_CURVE_SECRETKEY' => ClientSecret
    }),
    ok = weida_zmq:connect(Source, Endpoint, infinity),
    ok = weida_zmq:send(Source, <<"curve from weida">>, infinity),
    ?assertEqual([<<"curve from weida">>], recv(Sink)),
    weida_zmq_pyzmq:close(Peer),
    done(Context).

rep_answers() ->
    % The Python package's "the asyncio surface also speaks to libzmq":
    % here the one surface, a REP of this package answering a libzmq REQ.
    Context = weida_zmq_helpers:context(),
    Peer = weida_zmq_pyzmq:start(),
    Server = weida_zmq_helpers:socket(Context, rep),
    {ok, Endpoint} = weida_zmq:bind(Server, <<"tcp://127.0.0.1:0">>, infinity),
    Client = weida_zmq_pyzmq:socket(Peer, <<"REQ">>),
    ok = connect(Client, Endpoint),
    ok = send(Client, [<<"from libzmq">>]),
    ?assertEqual({ok, [<<"from libzmq">>]}, weida_zmq:recv(Server, infinity)),
    {ok, queued} = weida_zmq:send(Server, <<"from weida">>, infinity),
    ?assertEqual([<<"from weida">>], recv(Client)),
    weida_zmq_pyzmq:close(Peer),
    done(Context).

%% A pyzmq socket attribute (`plain_server`, `curve_secretkey`, ...): bytes
%% as hex, a number as its digits.
set({pyzmq, Port, Id, _}, Name, Value) ->
    [] = weida_zmq_pyzmq:request(Port, [<<"set">>, Id, Name, Value]),
    ok.

z85(public, Key) ->
    {ok, Text} = weida_zmq:curve_public_key_to_z85(Key),
    Text;
z85(secret, Key) ->
    {ok, Text} = weida_zmq:curve_secret_key_to_z85(Key),
    Text.
