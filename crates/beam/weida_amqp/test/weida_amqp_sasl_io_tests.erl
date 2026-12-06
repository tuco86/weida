%% The SASL layer (Part 5 section 5.3) against the scripted peer offering
%% one mechanism and reporting what the client sent; EXTERNAL, which needs
%% TLS to mean anything, is in weida_amqp_tls_io_tests. The Python package's
%% tests/integration/test_sasl.py.
-module(weida_amqp_sasl_io_tests).

-include_lib("eunit/include/eunit.hrl").

sasl_test_() ->
    weida_testing:tests([
        {"plain sends the username and the password", fun plain/0},
        {"anonymous sends no credentials", fun anonymous/0},
        {"a peer that offers another mechanism is a named failure", fun another_mechanism/0}
    ]).

%% A peer offering Mechanism; the test receives {sasl, Seen}.
serving(Mechanism) ->
    Self = self(),
    weida_amqp_peer:start(fun(Link) ->
        Self ! {sasl, weida_amqp_peer:sasl(Link, Mechanism)},
        weida_amqp_peer:handshake(Link),
        weida_amqp_peer:expect_close(Link)
    end).

connect(Peer, Options) ->
    weida_amqp:connect("127.0.0.1", weida_amqp_peer:port(Peer), Options#{container_id => <<"test">>}, infinity).

seen() ->
    receive
        {sasl, Seen} -> Seen
    end.

plain() ->
    Peer = serving(<<"PLAIN">>),
    {ok, Connection} = connect(Peer, #{sasl_user => <<"guest">>, sasl_password => <<"s3cret">>}),
    ?assertMatch(
        #{sasl_mechanism := <<"PLAIN">>, sasl_username := <<"guest">>},
        weida_amqp:connection_get_options(Connection)
    ),
    ?assertNot(lists:member(<<"s3cret">>, maps:values(weida_amqp:connection_get_options(Connection))), "the password is never handed back"),
    ok = weida_amqp:connection_close(Connection, infinity),
    ?assertEqual({<<"PLAIN">>, <<0, "guest", 0, "s3cret">>}, seen()),
    weida_amqp_peer:close(Peer),
    ?assertEqual([], weida_amqp_peer:failures(Peer)).

anonymous() ->
    Peer = serving(<<"ANONYMOUS">>),
    {ok, Connection} = connect(Peer, #{sasl_anonymous => true}),
    ok = weida_amqp:connection_close(Connection, infinity),
    ?assertMatch({<<"ANONYMOUS">>, _}, seen()),
    weida_amqp_peer:close(Peer),
    ?assertEqual([], weida_amqp_peer:failures(Peer)).

another_mechanism() ->
    Peer = weida_amqp_peer:start(fun(Link) ->
        % The client refuses the mechanisms and goes: the rest of the
        % exchange never comes.
        try
            weida_amqp_peer:sasl(Link, <<"SCRAM-SHA-256">>)
        catch
            error:_ -> ok
        end
    end),
    ?assertMatch(
        {error, #{kind := 'NoSharedSaslMechanism', code := no_shared_sasl_mechanism}},
        connect(Peer, #{sasl_user => <<"guest">>, sasl_password => <<"x">>})
    ),
    weida_amqp_peer:close(Peer).
