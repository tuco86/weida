%% A publish that is never acknowledged, and arguments refused before
%% anything starts. The scripted broker answers the CONNECT with a CONNACK
%% and then reads and ignores everything: it never acknowledges a PUBLISH,
%% which is the state a stalled publish is in. The Python package's
%% tests/integration/test_hardening.py, as the JVM package's HardeningTest.
-module(weida_mqtt_hardening_io_tests).

-include_lib("eunit/include/eunit.hrl").

hardening_test_() ->
    weida_testing:tests([
        {"getters and disconnect do not wait for a stalled publish", fun stalled_publish/0},
        {"bad arguments are refused before anything starts", fun bad_arguments/0}
    ]).

scripted() ->
    weida_mqtt_peer:start(fun(Link) ->
        {1, _, _} = weida_mqtt_peer:read(Link),
        weida_mqtt_peer:send(Link, weida_mqtt_peer:connack()),
        weida_mqtt_peer:drain(Link)
    end).

connected(Peer, ClientId) ->
    {ok, Context} = weida_mqtt:context_owned(1),
    {ok, {Client, Events}} = weida_mqtt:client_connect(
        Context, weida_mqtt_peer:address(Peer), #{client_id => ClientId}, infinity
    ),
    {Context, Client, Events}.

stalled_publish() ->
    Peer = scripted(),
    {Context, Client, Events} = connected(Peer, <<"blocked-1">>),
    {Publisher, Stalled} = weida_testing:spawn_async(fun() ->
        weida_mqtt:client_publish(Client, #{topic => <<"t">>, payload => <<"x">>, qos => 1}, infinity)
    end),
    weida_testing:until_waiting(Publisher),
    % If a getter or the disconnect waited for the stalled publish this
    % would hang, and the CI job's budget is the guard.
    ?assertEqual(<<"blocked-1">>, weida_mqtt:client_client_id(Client)),
    ?assertNot(weida_mqtt:client_session_present(Client)),
    ?assertNot(weida_mqtt:client_is_encrypted(Client)),
    {ok, Session} = weida_mqtt:client_session(Client),
    ?assertEqual(<<"blocked-1">>, weida_mqtt:session_client_id(Session)),
    ok = weida_mqtt:client_disconnect(Client, infinity),
    ?assertMatch({error, #{}}, weida_testing:await("the publish the disconnect ends", Stalled)),
    ?assertEqual(eof, weida_mqtt:events_recv(Events, infinity)),
    weida_mqtt_peer:close(Peer),
    [weida_mqtt:drop(H) || H <- [Session, Client, Events, Context]].

bad_arguments() ->
    Peer = scripted(),
    {Context, Client, Events} = connected(Peer, <<"seconds-1">>),
    ?assertError(badarg, weida_mqtt:client_disconnect_with(Client, 0, -1, infinity)),
    ?assertError(badarg, weida_mqtt:client_disconnect_with(Client, 0, 1.5, infinity)),
    % 0x05 is no DISCONNECT reason code (3.14.2.1).
    ?assertError(badarg, weida_mqtt:client_disconnect(Client, 16#05, infinity)),
    ?assertError(badarg, weida_mqtt:client_publish(Client, undefined, infinity)),
    ?assertError(badarg, weida_mqtt:client_subscribe(Client, [undefined], infinity)),
    ?assertError(badarg, weida_mqtt:client_subscribe_with(Client, [], -1, infinity)),
    ?assertError(badarg, weida_mqtt:client_unsubscribe(Client, [<<"a", 0, "b">>], infinity)),
    ?assertError(badarg, weida_mqtt:client_ping(Client, -5)),
    % Still connected: nothing was started.
    ok = weida_mqtt:client_disconnect(Client, infinity),
    ?assertEqual(eof, weida_mqtt:events_recv(Events, infinity)),
    weida_mqtt_peer:close(Peer),
    [weida_mqtt:drop(H) || H <- [Client, Events, Context]].
