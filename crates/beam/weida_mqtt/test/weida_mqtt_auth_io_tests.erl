%% Enhanced authentication (4.12): the server's AUTH rounds, each a message
%% to the authenticator process, answered by it. The peer is scripted: it
%% asks for the method the client named, sends one challenge, and accepts
%% the client's answer with a CONNACK that carries its own final data, then
%% runs a re-authentication on request. What the client sent back, and what
%% the authenticator saw, are the assertions. The Python package's
%% tests/integration/test_auth.py, as the JVM package's AuthTest, where a
%% handler is here a process, a coroutine handler one that waits for another
%% process, and a raising handler one that exits.
-module(weida_mqtt_auth_io_tests).

-include_lib("eunit/include/eunit.hrl").

-define(METHOD, <<"X-TEST">>).

auth_test_() ->
    weida_testing:tests([
        {"the rounds are answered by the authenticator", fun rounds_answered/0},
        {"a registered authenticator is found by its name", fun by_name/0},
        {"an authenticator may wait for an answer another process computes", fun waits/0},
        {"an authenticator may hand the request to another process", fun hands_on/0},
        {"a refused challenge fails the connect", fun refused/0},
        {"a request dropped unanswered is a refusal", fun dropped_request/0},
        {"a server that does not prove itself is refused", fun unproven_server/0},
        {"an authenticator that exits fails the connect with its exit reason as the cause",
            fun exits/0},
        {"an authenticator killed while it holds the request is the cause the same way",
            fun killed/0},
        {"without an authenticator the server's challenge fails the connect", fun without/0},
        {"a re-authentication asks the same authenticator again", fun reauthenticate/0},
        {"a re-authentication from another process with an authenticator that waits",
            fun reauthenticate_waiting/0},
        {"an authenticator gone before a re-authentication is its cause", fun gone_before/0},
        {"re-authenticating without a method is a configuration error", fun without_method/0},
        {"a dropped client ends the authenticator's requests", fun dropped_client/0}
    ]).

%% A peer for one connection: CONNECT, challenge, answer, CONNACK with final
%% data, then a re-authentication on request; it reports what it read to
%% the test process as {Ref, Key, Value}.
authenticating() ->
    Self = self(),
    Ref = make_ref(),
    Peer = weida_mqtt_peer:start(fun(Link) ->
        {1, _, Connect} = weida_mqtt_peer:read(Link),
        Self ! {Ref, connect, weida_mqtt_peer:parse_connect(Connect)},
        weida_mqtt_peer:send(Link, weida_mqtt_peer:auth(16#18, ?METHOD, <<"challenge-1">>)),
        {15, _, Answer} = weida_mqtt_peer:read(Link),
        Self ! {Ref, answer, weida_mqtt_peer:parse_auth(Answer)},
        weida_mqtt_peer:send(
            Link,
            weida_mqtt_peer:connack(
                false,
                0,
                weida_mqtt_peer:properties([
                    weida_mqtt_peer:property(16#15, weida_mqtt_peer:string(?METHOD)),
                    weida_mqtt_peer:property(16#16, weida_mqtt_peer:binary(<<"proof">>))
                ])
            )
        ),
        % A re-authentication, if the client asks for one.
        case weida_mqtt_peer:read(Link) of
            {15, _, Again} ->
                Self ! {Ref, reauthenticate, weida_mqtt_peer:parse_auth(Again)},
                weida_mqtt_peer:send(Link, weida_mqtt_peer:auth(16#18, ?METHOD, <<"challenge-2">>)),
                {15, _, Second} = weida_mqtt_peer:read(Link),
                Self ! {Ref, answer_2, weida_mqtt_peer:parse_auth(Second)},
                weida_mqtt_peer:send(Link, weida_mqtt_peer:auth(0, ?METHOD, <<"proof-2">>)),
                weida_mqtt_peer:drain(Link);
            _ ->
                ok
        end
    end),
    {Peer, Ref}.

logged(Ref, Key) ->
    receive
        {Ref, Key, Value} -> Value
    end.

options() ->
    #{
        client_id => <<"auth-1">>,
        authentication_method => ?METHOD,
        authentication_data => <<"hello">>,
        connect_timeout_ms => 5000
    }.

context() ->
    {ok, Context} = weida_mqtt:context_owned(1),
    Context.

connect(Peer, Authenticator) ->
    weida_mqtt:client_connect_with(
        context(), weida_mqtt_peer:address(Peer), options(), Authenticator, infinity
    ).

%% An authenticator that proves itself to the server's challenge (and, for
%% a re-authentication, speaks first) and accepts the server's final data;
%% it reports each request to Owner as {seen, Kind, Data}.
answers(Owner) ->
    spawn(fun() -> answer_loop(Owner, fun answer/2) end).

answer(challenge, undefined) -> <<"answer:first">>;
answer(challenge, Data) -> <<"answer:", Data/binary>>;
answer(finish, _Data) -> <<>>.

answer_loop(Owner, Decide) ->
    receive
        {weida_mqtt_auth, _Queue, {ok, Request}} ->
            Kind = weida_mqtt:auth_request_kind(Request),
            Data = weida_mqtt:auth_request_data(Request),
            Owner ! {seen, Kind, Data},
            ok =
                case Decide(Kind, Data) of
                    refuse -> weida_mqtt:auth_request_refuse(Request);
                    Answer -> weida_mqtt:auth_request_answer(Request, Answer)
                end,
            answer_loop(Owner, Decide);
        {weida_mqtt_auth, _Queue, {error, Ended}} ->
            Owner ! {ended, Ended}
    end.

seen(N) ->
    [
        receive
            {seen, Kind, Data} -> {Kind, Data}
        end
     || _ <- lists:seq(1, N)
    ].

disconnect({ok, {Client, Events}}) ->
    ok = weida_mqtt:client_disconnect(Client, infinity),
    weida_mqtt:drop(Events),
    weida_mqtt:drop(Client).

rounds_answered() ->
    {Peer, Ref} = authenticating(),
    Connected = connect(Peer, answers(self())),
    ?assertMatch({ok, _}, Connected),
    ?assertEqual([{challenge, <<"challenge-1">>}, {finish, <<"proof">>}], seen(2)),
    Connect = logged(Ref, connect),
    ?assertEqual(?METHOD, weida_mqtt_peer:text(Connect, 16#15)),
    ?assertEqual(<<"hello">>, weida_mqtt_peer:text(Connect, 16#16)),
    Answer = logged(Ref, answer),
    ?assertMatch(#{reason := 16#18}, Answer, "Continue authentication"),
    ?assertEqual(<<"answer:challenge-1">>, weida_mqtt_peer:text(Answer, 16#16)),
    disconnect(Connected),
    ?assertEqual([], weida_mqtt_peer:failures(Peer)),
    weida_mqtt_peer:close(Peer).

by_name() ->
    {Peer, Ref} = authenticating(),
    Name = list_to_atom("weida_mqtt_auth_" ++ integer_to_list(erlang:unique_integer([positive]))),
    true = register(Name, answers(self())),
    Connected = connect(Peer, Name),
    ?assertMatch({ok, _}, Connected),
    ?assertEqual([{challenge, <<"challenge-1">>}, {finish, <<"proof">>}], seen(2)),
    ?assertEqual(<<"answer:challenge-1">>, weida_mqtt_peer:text(logged(Ref, answer), 16#16)),
    disconnect(Connected),
    weida_mqtt_peer:close(Peer).

%% An authenticator that asks a process of its own for each answer and
%% waits for it, as the Python package's coroutine handler awaits.
waiting(Owner) ->
    spawn(fun() ->
        answer_loop(Owner, fun(Kind, Data) ->
            Ref = make_ref(),
            Self = self(),
            spawn(fun() -> Self ! {Ref, answer(Kind, Data)} end),
            receive
                {Ref, Answer} -> Answer
            end
        end)
    end).

waits() ->
    {Peer, Ref} = authenticating(),
    Connected = connect(Peer, waiting(self())),
    ?assertMatch({ok, _}, Connected),
    ?assertEqual([{challenge, <<"challenge-1">>}, {finish, <<"proof">>}], seen(2)),
    ?assertEqual(<<"answer:challenge-1">>, weida_mqtt_peer:text(logged(Ref, answer), 16#16)),
    disconnect(Connected),
    weida_mqtt_peer:close(Peer).

hands_on() ->
    {Peer, Ref} = authenticating(),
    Authenticator = spawn(fun Loop() ->
        receive
            {weida_mqtt_auth, _, {ok, Request}} ->
                spawn(fun() ->
                    Answer =
                        case weida_mqtt:auth_request_kind(Request) of
                            challenge -> <<"direct:", (weida_mqtt:auth_request_data(Request))/binary>>;
                            finish -> <<>>
                        end,
                    ok = weida_mqtt:auth_request_answer(Request, Answer)
                end),
                Loop();
            {weida_mqtt_auth, _, _End} ->
                ok
        end
    end),
    Connected = connect(Peer, Authenticator),
    ?assertMatch({ok, _}, Connected),
    ?assertEqual(<<"direct:challenge-1">>, weida_mqtt_peer:text(logged(Ref, answer), 16#16)),
    disconnect(Connected),
    weida_mqtt_peer:close(Peer).

failed(Peer, Authenticator) ->
    {error, Failure} = connect(Peer, Authenticator),
    Failure.

refused() ->
    {Peer, _} = authenticating(),
    Refusing = spawn(fun() -> answer_loop(self(), fun(_, _) -> refuse end) end),
    ?assertMatch(#{kind := 'AuthenticationFailed'}, failed(Peer, Refusing)),
    weida_mqtt_peer:close(Peer).

dropped_request() ->
    {Peer, _} = authenticating(),
    Dropping = spawn(fun() ->
        receive
            {weida_mqtt_auth, _, {ok, Request}} -> weida_mqtt:drop(Request)
        end
    end),
    ?assertMatch(#{kind := 'AuthenticationFailed'}, failed(Peer, Dropping)),
    weida_mqtt_peer:close(Peer).

unproven_server() ->
    {Peer, _} = authenticating(),
    Doubting = spawn(fun() ->
        answer_loop(self(), fun
            (challenge, _) -> <<"answer">>;
            (finish, _) -> refuse
        end)
    end),
    ?assertMatch(#{kind := 'AuthenticationFailed'}, failed(Peer, Doubting)),
    weida_mqtt_peer:close(Peer).

exits() ->
    {Peer, _} = authenticating(),
    Broken = spawn(fun() ->
        receive
            {weida_mqtt_auth, _, {ok, _Request}} -> exit({keyring, locked})
        end
    end),
    ?assertMatch(#{kind := 'AuthenticationFailed', cause := {keyring, locked}}, failed(Peer, Broken)),
    weida_mqtt_peer:close(Peer).

killed() ->
    {Peer, _} = authenticating(),
    Self = self(),
    Holding = spawn(fun() ->
        receive
            {weida_mqtt_auth, _, {ok, Request}} ->
                Self ! {holding, self()},
                receive
                    never -> Request
                end
        end
    end),
    Connecting = weida_testing:async(fun() -> failed(Peer, Holding) end),
    receive
        {holding, Holding} -> exit(Holding, kill)
    end,
    ?assertMatch(
        #{kind := 'AuthenticationFailed', cause := killed}, weida_testing:await("the connect", Connecting)
    ),
    weida_mqtt_peer:close(Peer).

without() ->
    {Peer, _} = authenticating(),
    ?assertMatch(
        {error, #{}},
        weida_mqtt:client_connect(context(), weida_mqtt_peer:address(Peer), options(), infinity)
    ),
    weida_mqtt_peer:close(Peer).

reauthenticate() ->
    {Peer, Ref} = authenticating(),
    {ok, {Client, _}} = Connected = connect(Peer, answers(self())),
    _ = seen(2),
    ok = weida_mqtt:client_reauthenticate(Client, infinity),
    ?assertEqual(
        [{challenge, undefined}, {challenge, <<"challenge-2">>}, {finish, <<"proof-2">>}], seen(3)
    ),
    Again = logged(Ref, reauthenticate),
    ?assertMatch(#{reason := 16#19}, Again, "Re-authenticate"),
    ?assertEqual(<<"answer:first">>, weida_mqtt_peer:text(Again, 16#16)),
    ?assertEqual(<<"answer:challenge-2">>, weida_mqtt_peer:text(logged(Ref, answer_2), 16#16)),
    disconnect(Connected),
    weida_mqtt_peer:close(Peer).

reauthenticate_waiting() ->
    {Peer, Ref} = authenticating(),
    {ok, {Client, _}} = Connected = connect(Peer, waiting(self())),
    _ = seen(2),
    Reauthenticating = weida_testing:async(fun() -> weida_mqtt:client_reauthenticate(Client, infinity) end),
    ?assertEqual(ok, weida_testing:await("the re-authentication", Reauthenticating)),
    ?assertEqual(
        [{challenge, undefined}, {challenge, <<"challenge-2">>}, {finish, <<"proof-2">>}], seen(3)
    ),
    ?assertEqual(<<"answer:challenge-2">>, weida_mqtt_peer:text(logged(Ref, answer_2), 16#16)),
    disconnect(Connected),
    weida_mqtt_peer:close(Peer).

gone_before() ->
    {Peer, _} = authenticating(),
    Self = self(),
    Once = spawn(fun() ->
        answer_loop(Self, fun answer/2),
        exit(unused)
    end),
    {ok, {Client, Events}} = connect(Peer, Once),
    _ = seen(2),
    Monitor = monitor(process, Once),
    exit(Once, {shutdown, rotated}),
    receive
        {'DOWN', Monitor, process, Once, _} -> ok
    end,
    {error, Failure} = weida_mqtt:client_reauthenticate(Client, infinity),
    ?assertMatch(#{kind := 'AuthenticationFailed', cause := {shutdown, rotated}}, Failure),
    [weida_mqtt:drop(H) || H <- [Client, Events]],
    weida_mqtt_peer:close(Peer).

without_method() ->
    Peer = weida_mqtt_peer:start(fun(Link) ->
        _ = weida_mqtt_peer:read(Link),
        weida_mqtt_peer:send(Link, weida_mqtt_peer:connack()),
        weida_mqtt_peer:drain(Link)
    end),
    {ok, {Client, _}} =
        Connected = weida_mqtt:client_connect(
            context(), weida_mqtt_peer:address(Peer), #{client_id => <<"plain">>, connect_timeout_ms => 5000}, infinity
        ),
    {error, Failure} = weida_mqtt:client_reauthenticate(Client, infinity),
    ?assertMatch(#{kind := 'Configuration'}, Failure),
    ?assertNotEqual(<<>>, maps:get(message, Failure)),
    disconnect(Connected),
    weida_mqtt_peer:close(Peer).

dropped_client() ->
    {Peer, _} = authenticating(),
    {ok, {Client, Events}} = connect(Peer, answers(self())),
    _ = seen(2),
    weida_mqtt:drop(Client),
    receive
        {ended, Ended} -> ?assertMatch(#{kind := 'Closed'}, Ended)
    end,
    weida_mqtt:drop(Events),
    weida_mqtt_peer:close(Peer).
