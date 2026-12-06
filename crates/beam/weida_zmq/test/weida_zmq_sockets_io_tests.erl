%% The context and the eleven socket types over the three transports: a
%% REQ/REP round trip over each, the endpoint surface of every type, the
%% three context constructors, the REQ state machine, a peer snapshot, and
%% two option rows observed through what the socket does. The Python
%% package's tests/integration/test_sockets.py and test_options.py, as the
%% JavaScript package's sockets.test.js and options.test.js and the JVM
%% package's SocketsTest. The integration tier.
-module(weida_zmq_sockets_io_tests).

-include_lib("eunit/include/eunit.hrl").

-import(weida_zmq_helpers, [
    socket/2, socket/3, done/1, connected/4, published_once/2, parked/1, not_done/1
]).

-define(TYPES, [req, rep, dealer, router, pub, sub, xpub, xsub, push, pull, pair]).

sockets_test_() ->
    weida_testing:tests(
        [
            {"the round trip over " ++ atom_to_list(Transport), fun() -> round_trip(Transport) end}
         || Transport <- [tcp, ipc, inproc]
        ] ++
            [
                {"a bound tcp endpoint reports the port the kernel chose", fun bound_port/0},
                {"a multipart message crosses whole", fun multipart/0},
                {"every socket type binds, connects and disconnects", fun every_type/0},
                {"the context has the three constructors", fun constructors/0},
                {"the context may shut down twice and stays readable", fun shutdown_twice/0},
                {"the req state machine reports efsm", fun efsm/0},
                {"a req, a rep and a pair say where their pattern stands", fun pattern_state/0},
                {"an ipc endpoint is a path that exists", fun ipc_path/0},
                {"a peer snapshot says what the handshake and the kernel say", fun peer_snapshot/0},
                {"an honoured row changes what the socket does", fun honoured_row/0},
                {"a subscription set as an option is applied at construction", fun option_subscription/0}
            ]
    ).

endpoint(tcp) -> <<"tcp://127.0.0.1:0">>;
endpoint(ipc) -> iolist_to_binary(["ipc://", weida_zmq_helpers:tmp_dir(), "/rt.sock"]);
endpoint(inproc) -> <<"inproc://round-trip">>.

round_trip(Transport) ->
    Context = weida_zmq_helpers:context(),
    {Server, Client} = connected(Context, rep, req, endpoint(Transport)),
    ok = weida_zmq:send(Client, <<"Hello">>, infinity),
    ?assertEqual({ok, [<<"Hello">>]}, weida_zmq:recv(Server, infinity)),
    {ok, queued} = weida_zmq:send(Server, <<"World">>, infinity),
    ?assertEqual({ok, [<<"World">>]}, weida_zmq:recv(Client, infinity)),
    % A second exchange on the same pair: the REQ state machine is back in
    % step rather than stuck after the first.
    ok = weida_zmq:send(Client, <<"again">>, infinity),
    ?assertEqual({ok, [<<"again">>]}, weida_zmq:recv(Server, infinity)),
    {ok, queued} = weida_zmq:send(Server, <<"and again">>, infinity),
    ?assertEqual({ok, [<<"and again">>]}, weida_zmq:recv(Client, infinity)),
    ok = weida_zmq:close(Client),
    ok = weida_zmq:close(Server),
    % close/1 tears the connections down; the socket's slot under
    % ZMQ_MAX_SOCKETS is its handle's, and comes back when it is dropped. A
    % shutdown before that reports the sockets still held: a number, not a
    % failure.
    ?assertEqual({ok, 2}, weida_zmq:context_shutdown(Context, infinity)),
    ok = weida_zmq:drop(Client),
    ok = weida_zmq:drop(Server),
    ?assertEqual({ok, 0}, weida_zmq:context_shutdown(Context, infinity)),
    done(Context).

bound_port() ->
    Context = weida_zmq_helpers:context(),
    Socket = socket(Context, rep),
    {ok, Bound} = weida_zmq:bind(Socket, <<"tcp://127.0.0.1:0">>, infinity),
    ?assertMatch(<<"tcp://127.0.0.1:", _/binary>>, Bound),
    ?assertNotEqual(<<"tcp://127.0.0.1:0">>, Bound),
    ?assertEqual({ok, Bound}, weida_zmq:last_endpoint(Socket, infinity)),
    done(Context).

multipart() ->
    Context = weida_zmq_helpers:context(),
    {Server, Client} = connected(Context, rep, req, <<"inproc://multipart">>),
    ok = weida_zmq:send(Client, [<<"one">>, <<>>, <<"three">>], infinity),
    ?assertEqual({ok, [<<"one">>, <<>>, <<"three">>]}, weida_zmq:recv(Server, infinity)),
    {ok, queued} = weida_zmq:send(Server, [<<"a">>, <<"b">>], infinity),
    ?assertEqual({ok, [<<"a">>, <<"b">>]}, weida_zmq:recv(Client, infinity)),
    done(Context).

every_type() ->
    Dir = weida_zmq_helpers:tmp_dir(),
    lists:foreach(
        fun(Type) ->
            Context = weida_zmq_helpers:context(),
            Socket = socket(Context, Type),
            ?assertEqual(Type, weida_zmq:socket_type(Socket)),
            ?assertEqual({ok, undefined}, weida_zmq:last_endpoint(Socket, infinity)),
            {ok, Bound} = weida_zmq:bind(Socket, iolist_to_binary(["ipc://", Dir, "/", atom_to_list(Type)]), infinity),
            ?assertEqual({ok, Bound}, weida_zmq:last_endpoint(Socket, infinity)),
            ok = weida_zmq:unbind(Socket, Bound, infinity),
            Other = socket(Context, Type),
            % PAIR takes exactly one peer, so every type connects at most
            % once here.
            {ok, Second} = weida_zmq:bind(Other, <<"inproc://", (atom_to_binary(Type))/binary>>, infinity),
            ok = weida_zmq:connect(Socket, Second, infinity),
            ?assertEqual(
                {ok, #{outgoing => 0, incoming => 0}}, weida_zmq:disconnect(Socket, Second, infinity)
            ),
            ok = weida_zmq:close(Socket),
            ok = weida_zmq:close(Other),
            done(Context)
        end,
        ?TYPES
    ).

constructors() ->
    {ok, Owned} = weida_zmq:context_owned(#{max_sockets => 17, worker_threads => 2, close_budget_ms => 500}),
    ?assertEqual(
        {17, 2, 500},
        {
            weida_zmq:context_max_sockets(Owned),
            weida_zmq:context_worker_threads(Owned),
            weida_zmq:context_close_budget_ms(Owned)
        }
    ),
    % context_sharing/2 is a context of its own: its own ceiling and its own
    % inproc namespace.
    {ok, Shared} = weida_zmq:context_sharing(Owned, #{max_sockets => 3}),
    ?assertEqual(3, weida_zmq:context_max_sockets(Shared)),
    Socket = socket(Shared, pair),
    ?assertEqual({ok, <<"inproc://shared">>}, weida_zmq:bind(Socket, <<"inproc://shared">>, infinity)),
    % The same name is free in the other context: two contexts are two
    % ZeroMQ instances.
    Twin = socket(Owned, pair),
    ?assertEqual({ok, <<"inproc://shared">>}, weida_zmq:bind(Twin, <<"inproc://shared">>, infinity)),
    ?assertEqual({1, 1}, {weida_zmq:context_socket_count(Shared), weida_zmq:context_socket_count(Owned)}),
    % context_current/0 wants an ambient reactor, which an Erlang node has
    % not; it says so with libzmq's name for it.
    ?assertMatch({error, #{kind := 'EMTHREAD'}}, weida_zmq:context_current()),
    done(Shared),
    weida_zmq:drop(Owned).

shutdown_twice() ->
    Context = weida_zmq_helpers:context(),
    {Server, Client} = connected(Context, rep, req, <<"inproc://shutdown">>),
    ok = weida_zmq:close(Client),
    ok = weida_zmq:close(Server),
    ?assertEqual({ok, 2}, weida_zmq:context_shutdown(Context, infinity)),
    ?assert(weida_zmq:context_is_terminated(Context)),
    ?assertEqual(2, weida_zmq:context_socket_count(Context)),
    ?assertMatch({error, #{kind := 'ETERM'}}, weida_zmq:socket_new(Context, pair)),
    [weida_zmq:drop(S) || S <- [Server, Client]],
    ?assertEqual({ok, 0}, weida_zmq:context_shutdown(Context, infinity)),
    done(Context).

efsm() ->
    % EFSM is recoverable by discarding the socket, which Lazy Pirate needs.
    Context = weida_zmq_helpers:context(),
    {_Server, Client} = connected(Context, rep, req, <<"inproc://efsm">>),
    ?assertMatch({error, #{kind := 'EFSM', zmq_errno := <<"EFSM">>}}, weida_zmq:recv(Client, infinity)),
    ok = weida_zmq:send(Client, <<"request">>, infinity),
    ?assertMatch({error, #{kind := 'EFSM'}}, weida_zmq:send(Client, <<"a second request">>, infinity)),
    done(Context).

pattern_state() ->
    Context = weida_zmq_helpers:context(),
    {Server, Client} = connected(Context, rep, req, <<"inproc://state">>),
    ?assertEqual({ok, false}, weida_zmq:awaiting_reply(Client, infinity)),
    ok = weida_zmq:send(Client, <<"q">>, infinity),
    ?assertEqual({ok, true}, weida_zmq:awaiting_reply(Client, infinity)),
    ?assertEqual({ok, false}, weida_zmq:owes_reply(Server, infinity)),
    {ok, _} = weida_zmq:recv(Server, infinity),
    ?assertEqual({ok, true}, weida_zmq:owes_reply(Server, infinity)),
    {ok, queued} = weida_zmq:send(Server, <<"a">>, infinity),
    ?assertEqual({ok, false}, weida_zmq:owes_reply(Server, infinity)),
    Lonely = socket(Context, pair),
    ?assertEqual({ok, false}, weida_zmq:has_peer(Lonely, infinity)),
    {Left, Right} = connected(Context, pair, pair, <<"inproc://pair-state">>),
    weida_testing:until("the pair to have its peer", fun() ->
        weida_zmq:has_peer(Right, infinity) =:= {ok, true}
    end),
    ?assertEqual({ok, true}, weida_zmq:has_peer(Left, infinity)),
    ?assertError(badarg, weida_zmq:has_peer(Client, infinity)),
    done(Context).

ipc_path() ->
    Path = filename:join(weida_zmq_helpers:tmp_dir(), "socket"),
    Context = weida_zmq_helpers:context(),
    Socket = socket(Context, rep),
    Endpoint = iolist_to_binary(["ipc://", Path]),
    ?assertEqual({ok, Endpoint}, weida_zmq:bind(Socket, Endpoint, infinity)),
    ?assertMatch({ok, _}, file:read_link_info(Path)),
    done(Context).

peer_snapshot() ->
    Context = weida_zmq_helpers:context(),
    Router = socket(Context, router),
    {ok, Endpoint} = weida_zmq:bind(
        Router, iolist_to_binary(["ipc://", weida_zmq_helpers:tmp_dir(), "/peers.sock"]), infinity
    ),
    Dealer = socket(Context, dealer, #{'ZMQ_ROUTING_ID' => <<"worker-1">>}),
    ok = weida_zmq:connect(Dealer, Endpoint, infinity),
    ok = weida_zmq:send(Dealer, <<"hello">>, infinity),
    {ok, _} = weida_zmq:recv(Router, infinity),
    {ok, [Accepted]} = weida_zmq:peers(Router, infinity),
    ?assertMatch(
        #{connected := true, announced := true, routing_id := <<"worker-1">>, endpoint := undefined},
        Accepted
    ),
    % What the kernel says about a local peer: an observation, never a
    % reason to authorize. The peer is this OS process.
    {Uid, Gid, Pid} = maps:get(credentials, Accepted),
    ?assertEqual(list_to_integer(os:getpid()), Pid),
    ?assertEqual({ok, Uid}, os_id("-u")),
    ?assertEqual({ok, Gid}, os_id("-g")),
    {ok, [Dialled]} = weida_zmq:peers(Dealer, infinity),
    ?assertMatch(#{endpoint := Endpoint, user_id := undefined}, Dialled),
    % The routing table holds the id the peer announced.
    ?assertEqual(
        {ok, [#{key => <<"worker-1">>, generated => false}]}, weida_zmq:routing_keys(Router, infinity)
    ),
    done(Context).

os_id(Flag) ->
    {ok, list_to_integer(string:trim(os:cmd("id " ++ Flag)))}.

honoured_row() ->
    % ZMQ_RCVTIMEO set through the table, observed through a receive.
    Context = weida_zmq_helpers:context(),
    Sink = socket(Context, pull, #{'ZMQ_RCVTIMEO' => 50}),
    {ok, _} = weida_zmq:bind(Sink, <<"inproc://rcvtimeo">>, infinity),
    ?assertMatch({error, #{kind := 'EAGAIN', expired := false}}, weida_zmq:recv(Sink, infinity)),
    % And without it, the same receive waits, until it is given up on.
    Plain = socket(Context, pull),
    {ok, _} = weida_zmq:bind(Plain, <<"inproc://no-rcvtimeo">>, infinity),
    {Pid, Ref} = parked(fun() -> weida_zmq:recv(Plain, infinity) end),
    not_done(Ref),
    unlink(Pid),
    exit(Pid, kill),
    done(Context).

option_subscription() ->
    Context = weida_zmq_helpers:context(),
    Publisher = socket(Context, pub),
    Subscriber = socket(Context, sub, #{'ZMQ_SUBSCRIBE' => <<"weather.">>}),
    {ok, Bound} = weida_zmq:bind(Publisher, <<"inproc://option-subscribe">>, infinity),
    ok = weida_zmq:connect(Subscriber, Bound, infinity),
    ?assertEqual({ok, [<<"weather.">>]}, weida_zmq:subscriptions(Subscriber, infinity)),
    published_once(Publisher, [<<"weather.eu">>, <<"rain">>]),
    ?assertEqual({ok, [<<"weather.eu">>, <<"rain">>]}, weida_zmq:recv(Subscriber, infinity)),
    ?assertEqual({ok, 1}, weida_zmq:subscriber_count(Publisher, infinity)),
    ?assertEqual({ok, true}, weida_zmq:anybody_wants(Publisher, <<"weather.us">>, infinity)),
    ?assertEqual({ok, false}, weida_zmq:anybody_wants(Publisher, <<"sports">>, infinity)),
    % A socket type with no subscriptions refuses the same options where
    % they are used, which is what libzmq does too.
    {error, Refused} = weida_zmq:socket_new(Context, push, #{'ZMQ_SUBSCRIBE' => <<"weather.">>}),
    ?assertNotEqual(nomatch, binary:match(maps:get(message, Refused), <<"ZMQ_SUBSCRIBE">>)),
    done(Context).
