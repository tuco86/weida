%% The events of a connection against a scripted broker that publishes on
%% cue, so every platform's job runs them with no broker installed: events
%% delivered as messages and stopped without a loss, a receive whose
%% process dies leaving its take in the library, and an event a stopped
%% delivery took reaching the receive already waiting (the lost wakeup the
%% JVM wave found in its core: a result given back wakes a take that
%% watches the descriptor). The JVM package's InteropTest
%% (.theIteratorYieldsDeliveries, .aCancelledReceiveGivesTheDeliveryBack)
%% with the broker's part scripted; weida_mqtt_interop_io_tests runs the
%% same against rumqttd.
-module(weida_mqtt_events_io_tests).

-include_lib("eunit/include/eunit.hrl").

events_test_() ->
    weida_testing:tests([
        {"events arrive as messages, and a stop loses none", fun delivered_as_messages/0},
        {"a receive whose process died leaves the delivery to the next", fun dead_receiver/0},
        {"an event a stopped delivery took reaches the receive already waiting",
            fun given_back_to_waiting/0}
    ]).

%% A peer that publishes {publish, Topic, Payload} on cue, at QoS 1 with a
%% fresh packet identifier each, until `stop`; and the client connected to
%% it: #{peer, script, context, client, events}.
on_cue(ClientId) ->
    Self = self(),
    Ref = make_ref(),
    Peer = weida_mqtt_peer:start(fun(Link) ->
        {1, _, _} = weida_mqtt_peer:read(Link),
        weida_mqtt_peer:send(Link, weida_mqtt_peer:connack()),
        Self ! {Ref, self()},
        cue(Link, 1)
    end),
    {ok, Context} = weida_mqtt:context_owned(1),
    {ok, {Client, Events}} = weida_mqtt:client_connect(
        Context, weida_mqtt_peer:address(Peer), #{client_id => ClientId}, infinity
    ),
    Script = weida_testing:await("the peer's script", Ref),
    #{peer => Peer, script => Script, context => Context, client => Client, events => Events}.

cue(Link, Id) ->
    receive
        {publish, Topic, Payload} ->
            weida_mqtt_peer:send(Link, weida_mqtt_peer:publish(Topic, Payload, 1, Id)),
            cue(Link, Id + 1);
        stop ->
            weida_mqtt_peer:drain(Link)
    end.

publish(#{script := Script}, Payload) ->
    Script ! {publish, <<"e/", Payload/binary>>, Payload},
    ok.

%% Disconnects (a test may have done so already) and ends the peer.
close(#{peer := Peer, script := Script, context := Context, client := Client, events := Events}) ->
    _ = weida_mqtt:client_disconnect(Client, infinity),
    Script ! stop,
    ?assertEqual([], weida_mqtt_peer:failures(Peer)),
    weida_mqtt_peer:close(Peer),
    [weida_mqtt:drop(H) || H <- [Client, Events, Context]].

payload({weida_mqtt_event, _, {ok, #{kind := delivered, delivery := #{payload := P}}}}) -> P.

delivered_as_messages() ->
    #{events := Events} = C = on_cue(<<"events-1">>),
    {ok, Pump} = weida_mqtt:events_deliver(Events, self()),
    [publish(C, integer_to_binary(N)) || N <- lists:seq(0, 3)],
    Seen = [
        receive
            {weida_mqtt_event, Events, _} = M -> payload(M)
        end
     || _ <- lists:seq(1, 3)
    ],
    ok = weida_mqtt:events_stop(Pump),
    % The fourth: still in the library, or taken by the pump in the instant
    % of the stop and given back; never lost, never sent after the stop.
    Rest =
        receive
            {weida_mqtt_event, Events, _} = M -> [payload(M)]
        after 0 -> []
        end,
    Fourth =
        case Rest of
            [] ->
                {ok, #{payload := P}} = weida_mqtt:events_recv(Events, infinity),
                [P];
            _ ->
                Rest
        end,
    ?assertEqual([<<"0">>, <<"1">>, <<"2">>, <<"3">>], lists:sort(Seen ++ Fourth)),
    #{client := Client} = C,
    {ok, End} = weida_mqtt:events_deliver(Events, self()),
    ok = weida_mqtt:client_disconnect(Client, infinity),
    % The end of the stream is the last message, and the pump ends.
    {error, Ended} =
        receive
            {weida_mqtt_event, Events, Last} -> Last
        end,
    ?assertMatch(#{kind := 'NotConnected'}, Ended),
    weida_testing:until_dead(End),
    close(C).

dead_receiver() ->
    #{events := Events} = C = on_cue(<<"events-2">>),
    Receiver = spawn(fun() -> weida_mqtt:events_recv(Events, infinity) end),
    weida_testing:until_waiting(Receiver),
    exit(Receiver, kill),
    weida_testing:until_dead(Receiver),
    publish(C, <<"kept-for-the-next-receive">>),
    {ok, Delivery} = weida_mqtt:events_recv(Events, infinity),
    ?assertMatch(#{payload := <<"kept-for-the-next-receive">>}, Delivery),
    close(C).

given_back_to_waiting() ->
    #{events := Events} = C = on_cue(<<"events-3">>),
    Self = self(),
    StopRef = make_ref(),
    % A delivery that stops in the instant it took an event, as a stop
    % racing the take would, so the event goes back to the handle; it holds
    % the event until the receive waits, with nothing left in the library.
    Stopping = fun() ->
        case weida_mqtt_nif:events_next(Events) of
            {ok, _} = Taken ->
                Self ! {took, self()},
                receive
                    go -> ok
                end,
                self() ! {weida_stop, Self, StopRef},
                Taken;
            Other ->
                Other
        end
    end,
    {ok, _Pump} = weida_core:deliver(weida_mqtt_nif, Events, Stopping, Self, stopped_pump),
    publish(C, <<"given-back">>),
    Pump =
        receive
            {took, P} -> P
        end,
    {Receiver, Ref} = weida_testing:spawn_async(fun() -> weida_mqtt:events_recv(Events, infinity) end),
    weida_testing:until_waiting(Receiver),
    Pump ! go,
    receive
        {weida_stopped, StopRef} -> ok
    end,
    ?assertMatch({ok, #{payload := <<"given-back">>}}, weida_testing:await("the receive", Ref)),
    receive
        {stopped_pump, _, Sent} -> erlang:error({sent_after_the_stop, Sent})
    after 0 -> ok
    end,
    close(C).
