%% What an acknowledgement, a delivery and the CONNACK carry, read back from
%% a scripted broker, so every platform's job checks them with no broker
%% installed: the codes of a SUBACK and an UNSUBACK, the packet identifier of
%% a QoS 1 delivery and the server's Maximum Packet Size. Each is a value
%% the NIF reads through an out-pointer; read in the same argument list as
%% the call that writes it, gcc on x86-64 reads it before the call, which
%% the JavaScript wave's addons showed only on linux-amd64 (the JavaScript
%% package's test/integration/acks.test.js, the JVM package's AcksTest).
-module(weida_mqtt_acks_io_tests).

-include_lib("eunit/include/eunit.hrl").

acks_test_() ->
    weida_testing:tests([
        {"the codes of an acknowledgement and the identifiers of a delivery reach Erlang",
            fun acks/0}
    ]).

acks() ->
    Self = self(),
    Ref = make_ref(),
    Peer = weida_mqtt_peer:start(fun(Link) ->
        try
            {1, _, _} = weida_mqtt_peer:read(Link),
            % Maximum Packet Size (3.2.2.3.6), 4096.
            weida_mqtt_peer:send(
                Link,
                weida_mqtt_peer:connack(
                    false, 0, weida_mqtt_peer:properties([weida_mqtt_peer:property(16#27, <<4096:32>>)])
                )
            ),
            script(Link, Self, Ref)
        after
            Self ! {Ref, finished}
        end
    end),
    {ok, Context} = weida_mqtt:context_owned(1),
    {ok, {Client, Events}} = weida_mqtt:client_connect(
        Context, weida_mqtt_peer:address(Peer), #{client_id => <<"acks-1">>}, infinity
    ),
    {ok, Server} = weida_mqtt:client_server_limits(Client),
    ?assertMatch(#{maximum_packet_size := 4096}, Server),
    ?assertEqual(
        {ok, [1, 16#87]},
        weida_mqtt:client_subscribe(
            Client, [#{filter => <<"a/+">>, qos => 1}, #{filter => <<"b">>, qos => 1}], infinity
        ),
        "one code per filter, a refusal among them"
    ),
    {ok, Delivery} = weida_mqtt:events_recv(Events, infinity),
    ?assertMatch(#{topic := <<"a/b">>, qos := 1, packet_id := 7, payload := <<"one">>}, Delivery),
    ?assertEqual({ok, [0, 16#11]}, weida_mqtt:client_unsubscribe(Client, [<<"a/+">>, <<"b">>], infinity)),
    ok = weida_mqtt:client_disconnect(Client, infinity),
    ?assertEqual(eof, weida_mqtt:events_recv(Events, infinity)),
    weida_testing:await("the peer to see the client go", Ref),
    receive
        {Ref, puback, PacketId} ->
            ?assertEqual(7, PacketId, "the delivery was acknowledged with its identifier")
    after 0 -> erlang:error(no_puback)
    end,
    ?assertEqual([], weida_mqtt_peer:failures(Peer)),
    weida_mqtt_peer:close(Peer),
    [weida_mqtt:drop(H) || H <- [Client, Events, Context]].

script(Link, Self, Ref) ->
    case weida_mqtt_peer:read(Link) of
        closed ->
            ok;
        {8, _, <<PacketId:16, _/binary>>} ->
            weida_mqtt_peer:send(Link, weida_mqtt_peer:suback(PacketId, [1, 16#87])),
            weida_mqtt_peer:send(Link, weida_mqtt_peer:publish(<<"a/b">>, <<"one">>, 1, 7)),
            script(Link, Self, Ref);
        {4, _, <<PacketId:16, _/binary>>} ->
            Self ! {Ref, puback, PacketId},
            script(Link, Self, Ref);
        {10, _, <<PacketId:16, _/binary>>} ->
            weida_mqtt_peer:send(Link, weida_mqtt_peer:unsuback(PacketId, [0, 16#11])),
            script(Link, Self, Ref);
        _ ->
            script(Link, Self, Ref)
    end.
