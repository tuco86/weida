%% Waiting on a link against the scripted peer (weida_amqp_peer), which
%% sends on cue: a receive that gives up or whose process dies loses
%% nothing, deliveries and events as messages lose none at a stop, a result
%% a stopped delivery process took reaches the receive already waiting, one
%% process reads a link while another waits on it, and a settled wait or a
%% send that gives up keeps the outcome for the next. The Python package's
%% tests/integration/test_sync.py (a timeout, Ctrl-C ending a wait, a second
%% thread running while one waits) and the cancelled receive of
%% test_asyncio.py, the JVM package's SyncTest.
-module(weida_amqp_waits_io_tests).

-include_lib("eunit/include/eunit.hrl").

-define(FLOW, 16#13).
-define(ACCEPTED, 16#24).

waits_test_() ->
    weida_testing:tests([
        {"the send to accepted runs unchanged from a process of its own", fun from_a_process/0},
        {"a receive that times out loses nothing and leaves the link usable", fun timed_out_receive/0},
        {"a timeout of zero tries once and does not wait", fun timeout_zero/0},
        {"a timeout that cannot be counted is badarg", fun bad_timeout/0},
        {"a receive whose process died leaves the delivery to the next", fun dead_receiver/0},
        {"a delivery a stopped delivery process took reaches the receive already waiting", fun given_back/0},
        {"a delivery given back is the next event too", fun given_back_is_an_event/0},
        {"the link events arrive as messages, and a stop loses none", fun events_as_messages/0},
        {"one process reads a link while another waits on it", fun read_while_waiting/0},
        {"a settled wait that times out loses nothing", fun settled_times_out/0},
        {"a send that times out on the wire carries its delivery id", fun send_times_out/0}
    ]).

%% ---- a receiver whose peer sends on cue ----

%% A peer that answers a receiver and then sends a data section of each
%% {send, Payload} it is cued with, settled, until `stop`; and the receiver
%% attached to it with Credit: #{peer, script, connection, link}.
on_cue(Credit) ->
    Self = self(),
    Ref = make_ref(),
    Peer = weida_amqp_peer:start(fun(Link) ->
        weida_amqp_peer:handshake(Link),
        weida_amqp_peer:answer_begin(Link),
        weida_amqp_peer:answer_attach(Link, true),
        weida_amqp_peer:expect(Link, ?FLOW),
        Self ! {Ref, self()},
        cue(Link)
    end),
    {ok, Connection} = weida_amqp:connect(
        "127.0.0.1", weida_amqp_peer:port(Peer), #{container_id => <<"test">>}, infinity
    ),
    {ok, Session} = weida_amqp:connection_begin(Connection, infinity),
    {ok, Receiver} = weida_amqp:session_attach(Session, <<"invoices">>, receiver, <<"/queues/invoices">>, infinity),
    ok = weida_amqp:link_grant_credit(Receiver, Credit, infinity),
    Script = weida_testing:await("the peer's script", Ref),
    #{peer => Peer, script => Script, connection => Connection, link => Receiver}.

cue(Link) ->
    receive
        {send, Payload} ->
            weida_amqp_peer:send_transfer(Link, weida_amqp_peer:data_section(Payload), true),
            cue(Link);
        stop ->
            weida_amqp_peer:expect_close(Link)
    end.

send(#{script := Script}, Payload) ->
    Script ! {send, Payload},
    ok.

close(#{peer := Peer, script := Script, connection := Connection}) ->
    Script ! stop,
    ok = weida_amqp:connection_close(Connection, infinity),
    weida_amqp_peer:close(Peer),
    ?assertEqual([], weida_amqp_peer:failures(Peer)).

body({ok, Delivery}) -> weida_amqp:delivery_body(Delivery).

%% ---- a sender whose peer settles on cue ----

%% A peer that answers a sender, grants 2 and settles the delivery it read
%% when cued with `settle`; and the sender: #{peer, script, connection,
%% link}.
settling() ->
    Self = self(),
    Ref = make_ref(),
    Peer = weida_amqp_peer:start(fun(Link) ->
        weida_amqp_peer:handshake(Link),
        weida_amqp_peer:answer_begin(Link),
        weida_amqp_peer:answer_attach(Link, false),
        weida_amqp_peer:grant_credit(Link, 2),
        Self ! {Ref, self()},
        weida_amqp_peer:read_transfer(Link),
        receive
            settle -> weida_amqp_peer:settle(Link, ?ACCEPTED)
        end,
        receive
            stop -> weida_amqp_peer:expect_close(Link)
        end
    end),
    {ok, Connection} = weida_amqp:connect(
        "127.0.0.1", weida_amqp_peer:port(Peer), #{container_id => <<"test">>}, infinity
    ),
    {ok, Session} = weida_amqp:connection_begin(Connection, infinity),
    {ok, Sender} = weida_amqp:session_attach(Session, <<"orders">>, sender, <<"/queues/orders">>, infinity),
    Script = weida_testing:await("the peer's script", Ref),
    #{peer => Peer, script => Script, connection => Connection, link => Sender}.

%% ---- the tests ----

from_a_process() ->
    % The same calls in a process of their own: the API is the same from
    % any process and adds no form of its own.
    #{script := Script, link := Sender} = C = settling(),
    Sending = weida_testing:async(fun() -> weida_amqp:link_send(Sender, <<"an order">>, infinity) end),
    Script ! settle,
    ?assertMatch({ok, #{name := accepted, may_be_redelivered := false}}, weida_testing:await("the send", Sending)),
    close(C).

timed_out_receive() ->
    #{link := Receiver} = C = on_cue(1),
    [
        ?assertMatch({error, #{kind := 'Timeout', code := again}}, weida_amqp:link_next_delivery(Receiver, 100))
     || _ <- [1, 2, 3]
    ],
    % A timeout is not a failure: the link and its credit are still there.
    ?assertMatch(#{link_credit := 1}, weida_amqp:link_credit(Receiver)),
    send(C, <<"after the timeouts">>),
    ?assertEqual(<<"after the timeouts">>, body(weida_amqp:link_next_delivery(Receiver, infinity))),
    close(C).

timeout_zero() ->
    #{link := Receiver} = C = on_cue(1),
    ?assertMatch({error, #{kind := 'Timeout'}}, weida_amqp:link_next_delivery(Receiver, 0)),
    send(C, <<"later">>),
    ?assertEqual(<<"later">>, body(weida_amqp:link_next_delivery(Receiver, infinity))),
    close(C).

bad_timeout() ->
    #{link := Receiver} = C = on_cue(1),
    ?assertError(badarg, weida_amqp:link_next_delivery(Receiver, -1)),
    ?assertError(badarg, weida_amqp:link_next_delivery(Receiver, 1.5)),
    ?assertError(badarg, weida_amqp:link_grant_credit(Receiver, 2, forever)),
    ?assertMatch(#{link_credit := 1}, weida_amqp:link_credit(Receiver), "nothing started"),
    close(C).

dead_receiver() ->
    % Python's Ctrl-C ending a wait: the process is killed while it waits,
    % and the delivery that arrives afterwards is the next receive's.
    #{link := Receiver} = C = on_cue(1),
    Waiting = spawn(fun() -> weida_amqp:link_next_delivery(Receiver, infinity) end),
    weida_testing:until_waiting(Waiting),
    exit(Waiting, kill),
    weida_testing:until_dead(Waiting),
    send(C, <<"after the kill">>),
    ?assertEqual(<<"after the kill">>, body(weida_amqp:link_next_delivery(Receiver, infinity))),
    close(C).

%% A delivery process that stops in the instant it took a delivery, as a
%% stop racing the take would, so the delivery goes back to the link: it
%% holds the delivery until told to stop. Returns its pid once it took one.
stopping_pump(Receiver, StopRef) ->
    Self = self(),
    Stopping = fun() ->
        case weida_amqp_nif:link_next_delivery(Receiver) of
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
    {ok, _} = weida_core:deliver(weida_amqp_deliveries, Receiver, Stopping, Self, stopped_pump),
    ok.

took() ->
    receive
        {took, Pump} -> Pump
    end.

stopped(Pump, StopRef) ->
    Pump ! go,
    receive
        {weida_stopped, StopRef} -> ok
    end,
    receive
        {stopped_pump, _, Sent} -> erlang:error({sent_after_the_stop, Sent})
    after 0 -> ok
    end.

given_back() ->
    #{link := Receiver} = C = on_cue(1),
    StopRef = make_ref(),
    ok = stopping_pump(Receiver, StopRef),
    send(C, <<"given back">>),
    Pump = took(),
    {Waiting, Ref} = weida_testing:spawn_async(fun() -> weida_amqp:link_next_delivery(Receiver, infinity) end),
    weida_testing:until_waiting(Waiting),
    stopped(Pump, StopRef),
    ?assertEqual(<<"given back">>, body(weida_testing:await("the receive", Ref))),
    close(C).

given_back_is_an_event() ->
    #{link := Receiver} = C = on_cue(1),
    StopRef = make_ref(),
    ok = stopping_pump(Receiver, StopRef),
    send(C, <<"an event too">>),
    stopped(took(), StopRef),
    {ok, Event} = weida_amqp:link_next_event(Receiver, infinity),
    ?assertMatch(#{kind := delivery, delivery := #{payload := _}}, Event),
    ?assertEqual(<<"an event too">>, weida_amqp:delivery_body(maps:get(delivery, Event))),
    close(C).

events_as_messages() ->
    #{link := Receiver} = C = on_cue(4),
    {ok, Pump} = weida_amqp:link_events_deliver(Receiver, self()),
    [send(C, integer_to_binary(N)) || N <- lists:seq(0, 3)],
    Seen = [
        receive
            {weida_amqp_link_event, Receiver, {ok, #{kind := delivery, delivery := D}}} -> weida_amqp:delivery_body(D)
        end
     || _ <- lists:seq(1, 3)
    ],
    ok = weida_amqp:deliver_stop(Pump),
    % The fourth: still in the library, or taken in the instant of the stop
    % and given back; never lost, never sent after the stop.
    Fourth =
        receive
            {weida_amqp_link_event, Receiver, {ok, #{delivery := D}}} -> weida_amqp:delivery_body(D)
        after 0 ->
            body(weida_amqp:link_next_delivery(Receiver, infinity))
        end,
    ?assertEqual([<<"0">>, <<"1">>, <<"2">>, <<"3">>], lists:sort([Fourth | Seen])),
    close(C).

read_while_waiting() ->
    #{link := Receiver} = C = on_cue(1),
    {Waiting, Ref} = weida_testing:spawn_async(fun() -> weida_amqp:link_next_delivery(Receiver, infinity) end),
    weida_testing:until_waiting(Waiting),
    % The reads answer while another process waits on the link.
    ?assertMatch(#{link_credit := 1}, weida_amqp:link_credit(Receiver)),
    ?assertMatch(#{kind := attached}, weida_amqp:link_get_state(Receiver)),
    ?assertEqual(11, weida_amqp:link_input_handle(Receiver)),
    send(C, <<"to the waiting one">>),
    ?assertEqual(<<"to the waiting one">>, body(weida_testing:await("the receive", Ref))),
    close(C).

settled_times_out() ->
    #{script := Script, link := Sender} = C = settling(),
    {ok, #{delivery_id := Id}} = weida_amqp:link_send_nowait(Sender, <<"x">>, infinity),
    ?assertMatch({error, #{kind := 'Timeout'}}, weida_amqp:link_settled(Sender, Id, 100)),
    Script ! settle,
    ?assertMatch({ok, #{name := accepted}}, weida_amqp:link_settled(Sender, Id, infinity)),
    close(C).

send_times_out() ->
    #{script := Script, link := Sender} = C = settling(),
    {error, Failure} = weida_amqp:link_send(Sender, <<"x">>, 200),
    ?assertMatch(#{kind := 'Timeout', delivery_id := 0}, Failure),
    Script ! settle,
    ?assertMatch({ok, #{name := accepted}}, weida_amqp:link_settled(Sender, maps:get(delivery_id, Failure), infinity)),
    close(C).
