%% Connections, sessions and links against the scripted peer
%% (weida_amqp_peer): what a send returns, who grants credit, what the
%% answering attach and begin say, how a close, an end and a detach are
%% reported and sent, and every settling call as the disposition it puts on
%% the wire. The Python package's tests/integration/test_asyncio.py, and the
%% JavaScript and JVM packages' link tests (link.test.js, LinkTest).
-module(weida_amqp_link_io_tests).

-include_lib("eunit/include/eunit.hrl").

-define(FLOW, 16#13).
-define(DISPOSITION, 16#15).
-define(DETACH, 16#16).
-define(END, 16#17).
-define(CLOSE, 16#18).
-define(ACCEPTED, 16#24).
-define(REJECTED, 16#25).
-define(RELEASED, 16#26).
-define(MODIFIED, 16#27).

link_test_() ->
    weida_testing:tests([
        {"a send returns the outcome the peer committed to", fun send_returns_the_outcome/0},
        {"a rejection arrives as an outcome", fun a_rejection/0},
        {"nothing arrives before credit is granted", fun nothing_before_credit/0},
        {"the deliveries arrive as messages, and a stop leaves the link usable", fun as_messages/0},
        {"the answering attach is data and is readable", fun the_answering_attach/0},
        {"the session windows are readable", fun the_session_windows/0},
        {"a condition is its own kind", fun a_condition_is_its_own_kind/0},
        {"a delivery is a value: its sections read the same on every access", fun a_delivery_is_a_value/0},
        {"the link events report the flow, the outcome and the detach", fun the_link_events/0},
        {"a session reports how it ended", fun a_session_reports_how_it_ended/0},
        {"the settling calls reach the peer as their dispositions", fun the_settling_calls/0},
        {"a drain and a stop go out as flows", fun a_drain_and_a_stop/0},
        {"detaching, ending and closing say why", fun detaching_ending_and_closing/0},
        {"dropping a link ends its pending receive with HandleClosed", fun dropping_a_link/0},
        {"a connect that is given up leaves nothing behind", fun a_connect_given_up/0}
    ]).

%% ---- helpers ----

connected(Peer) ->
    {ok, Connection} = weida_amqp:connect(
        "127.0.0.1", weida_amqp_peer:port(Peer), #{container_id => <<"test">>}, infinity
    ),
    Connection.

%% {Connection, Session, Link}: a link attached in Role.
attached(Peer, Name, Role, Address) ->
    attached(Peer, Name, Role, Address, #{}).

attached(Peer, Name, Role, Address, Options) ->
    Connection = connected(Peer),
    {ok, Session} = weida_amqp:connection_begin(Connection, infinity),
    {ok, Link} = weida_amqp:session_attach(Session, Name, Role, Address, Options, infinity),
    {Connection, Session, Link}.

%% Closes the connection and ends the peer, whose scripts must have raised
%% nothing.
done(Peer, Connection) ->
    ok = weida_amqp:connection_close(Connection, infinity),
    finished(Peer).

finished(Peer) ->
    weida_amqp_peer:close(Peer),
    ?assertEqual([], weida_amqp_peer:failures(Peer)).

%% A peer whose script runs Script(Link) and sends its process to the test
%% first, for a test that cues it.
cued(Script) ->
    Self = self(),
    Ref = make_ref(),
    Peer = weida_amqp_peer:start(fun(Link) ->
        Self ! {Ref, self()},
        Script(Link)
    end),
    {Peer, Ref}.

cue(Ref) ->
    weida_testing:await("the peer's script", Ref).

wait_for(What) ->
    receive
        What -> ok
    end.

%% A receiver's peer: the handshake, the begin, the answering attach as a
%% sender, the client's flow.
sending_peer(Link) ->
    weida_amqp_peer:handshake(Link),
    weida_amqp_peer:answer_begin(Link),
    weida_amqp_peer:answer_attach(Link, true),
    weida_amqp_peer:expect(Link, ?FLOW).

%% ---- the tests ----

send_returns_the_outcome() ->
    Peer = weida_amqp_peer:start(fun(Link) ->
        weida_amqp_peer:handshake(Link),
        weida_amqp_peer:answer_begin(Link),
        weida_amqp_peer:answer_attach(Link, false),
        weida_amqp_peer:grant_credit(Link, 1),
        Payload = weida_amqp_peer:read_transfer(Link),
        nomatch =/= binary:match(Payload, <<"an order">>) orelse erlang:error({payload, Payload}),
        weida_amqp_peer:settle(Link, ?ACCEPTED),
        weida_amqp_peer:expect_close(Link)
    end),
    {Connection, _, Sender} = attached(Peer, <<"orders">>, sender, <<"/queues/orders">>),
    % The whole point: an outcome, not a boolean.
    {ok, Outcome} = weida_amqp:link_send(Sender, <<"an order">>, infinity),
    ?assertMatch(#{name := accepted, may_be_redelivered := false, increments_delivery_count := false}, Outcome),
    done(Peer, Connection).

a_rejection() ->
    Peer = weida_amqp_peer:start(fun(Link) ->
        weida_amqp_peer:handshake(Link),
        weida_amqp_peer:answer_begin(Link),
        weida_amqp_peer:answer_attach(Link, false),
        weida_amqp_peer:grant_credit(Link, 1),
        weida_amqp_peer:read_transfer(Link),
        weida_amqp_peer:settle(Link, ?REJECTED),
        weida_amqp_peer:expect_close(Link)
    end),
    {Connection, _, Sender} = attached(Peer, <<"orders">>, sender, <<"/queues/orders">>),
    {ok, Outcome} = weida_amqp:link_send(Sender, <<"bad">>, infinity),
    % The message will not come back, and this attempt counts against a
    % redelivery limit.
    ?assertMatch(
        #{name := rejected, may_be_redelivered := false, increments_delivery_count := true, error := undefined},
        Outcome
    ),
    done(Peer, Connection).

nothing_before_credit() ->
    Self = self(),
    Peer = weida_amqp_peer:start(fun(Link) ->
        weida_amqp_peer:handshake(Link),
        weida_amqp_peer:answer_begin(Link),
        weida_amqp_peer:answer_attach(Link, true),
        % The client's flow granting credit: until it arrives this peer may
        % send nothing at all, the scheme's own starting point.
        weida_amqp_peer:expect(Link, ?FLOW),
        Self ! granted,
        weida_amqp_peer:send_transfer(Link, weida_amqp_peer:data_section(<<"an invoice">>)),
        weida_amqp_peer:expect_close(Link)
    end),
    {Connection, _, Receiver} = attached(Peer, <<"invoices">>, receiver, <<"/queues/invoices">>),
    ?assertMatch(#{link_credit := 0, role := receiver}, weida_amqp:link_credit(Receiver)),
    receive
        granted -> erlang:error(this_package_granted_credit_by_itself)
    after 0 -> ok
    end,
    ok = weida_amqp:link_grant_credit(Receiver, 5, infinity),
    {ok, Delivery} = weida_amqp:link_next_delivery(Receiver, infinity),
    ?assertEqual(<<"an invoice">>, weida_amqp:delivery_body(Delivery)),
    ?assertMatch(#{delivery_id := 0, settled := false}, Delivery),
    ?assertMatch(#{link_credit := 4}, weida_amqp:link_credit(Receiver), "one message, one unit of credit"),
    ok = weida_amqp:link_accept(Receiver, maps:get(delivery_id, Delivery), infinity),
    done(Peer, Connection).

as_messages() ->
    Peer = weida_amqp_peer:start(fun(Link) ->
        sending_peer(Link),
        [
            weida_amqp_peer:send_transfer(
                Link, weida_amqp_peer:value_section(<<"invoice-", (integer_to_binary(N))/binary>>), true
            )
         || N <- lists:seq(0, 3)
        ],
        weida_amqp_peer:expect_close(Link)
    end),
    {Connection, _, Receiver} = attached(Peer, <<"invoices">>, receiver, <<"/queues/invoices">>),
    ok = weida_amqp:link_grant_credit(Receiver, 4, infinity),
    {ok, Pump} = weida_amqp:link_deliver(Receiver, self()),
    Seen = [
        receive
            {weida_amqp_delivery, Receiver, {ok, #{settled := true} = D}} -> weida_amqp:delivery_body(D)
        end
     || _ <- lists:seq(1, 3)
    ],
    ?assertEqual([<<"invoice-0">>, <<"invoice-1">>, <<"invoice-2">>], Seen),
    ok = weida_amqp:deliver_stop(Pump),
    % The fourth: sent before the stop, or still the link's, never lost.
    Fourth =
        receive
            {weida_amqp_delivery, Receiver, {ok, D}} -> D
        after 0 ->
            {ok, D} = weida_amqp:link_next_delivery(Receiver, infinity),
            D
        end,
    ?assertEqual(<<"invoice-3">>, weida_amqp:delivery_body(Fourth)),
    done(Peer, Connection).

the_answering_attach() ->
    Peer = weida_amqp_peer:start(fun(Link) ->
        weida_amqp_peer:handshake(Link),
        weida_amqp_peer:answer_begin(Link),
        weida_amqp_peer:answer_attach(Link, false, <<"orders">>),
        weida_amqp_peer:expect_close(Link)
    end),
    {Connection, _, Sender} = attached(
        Peer, <<"orders">>, sender, <<"/queues/orders">>, #{rcv_settle_mode => second}
    ),
    Negotiated = weida_amqp:link_negotiated(Sender),
    % The peer answered `first`, so `second` is not in force however it was
    % asked for.
    ?assertMatch(#{rcv_settle_mode := first, snd_settle_mode := mixed, target_address := <<"q">>}, Negotiated),
    ?assertMatch(#{address := <<"q">>, durable := none}, maps:get(remote_target, Negotiated)),
    ?assertMatch(#{address := <<"q">>}, weida_amqp:link_remote_source(Sender)),
    % The two handle spaces are independent, and the numbers differ.
    ?assertEqual(0, weida_amqp:link_output_handle(Sender)),
    ?assertEqual(11, weida_amqp:link_input_handle(Sender)),
    ?assertEqual(<<"orders">>, weida_amqp:link_name(Sender)),
    ?assertEqual(sender, weida_amqp:link_role(Sender)),
    ?assertMatch(#{kind := attached, usable := true}, weida_amqp:link_get_state(Sender)),
    done(Peer, Connection).

the_session_windows() ->
    Peer = weida_amqp_peer:start(fun(Link) ->
        weida_amqp_peer:handshake(Link),
        weida_amqp_peer:answer_begin(Link, 1),
        weida_amqp_peer:expect_close(Link)
    end),
    Connection = connected(Peer),
    {ok, Session} = weida_amqp:connection_begin(Connection, infinity),
    % One frame of room: a sender that stalls with credit in hand is
    % diagnosed here.
    ?assertMatch(
        #{remote_incoming_window := 1, incoming_window := 400, seen_remote_begin := true},
        weida_amqp:session_windows(Session)
    ),
    ?assertEqual(0, weida_amqp:session_outgoing_channel(Session)),
    ?assertEqual(4, weida_amqp:session_incoming_channel(Session)),
    ?assertMatch(#{kind := begun, usable := true}, weida_amqp:session_get_state(Session)),
    ?assert(weida_amqp:session_may_send(Session)),
    done(Peer, Connection).

a_condition_is_its_own_kind() ->
    Peer = weida_amqp_peer:start(fun(Link) ->
        weida_amqp_peer:handshake(Link),
        % A close carrying a condition, before any session exists.
        weida_amqp_peer:send_close(
            Link, weida_amqp_peer:error(<<"amqp:resource-limit-exceeded">>, <<"too many connections">>)
        ),
        weida_amqp_peer:closed(Link)
    end),
    Connection = connected(Peer),
    {error, Failure} = weida_amqp:connection_begin(Connection, infinity),
    ?assertMatch(
        #{kind := 'ResourceLimitExceeded', condition := <<"amqp:resource-limit-exceeded">>}, Failure
    ),
    ?assertNotEqual(nomatch, binary:match(maps:get(message, Failure), <<"too many connections">>)),
    ?assertEqual(<<"amqp:resource-limit-exceeded">>, maps:get('ResourceLimitExceeded', weida_amqp:conditions())),
    {ok, State} = weida_amqp:connection_closed(Connection, infinity),
    ?assertMatch(
        #{
            kind := closed,
            usable := false,
            condition := #{
                condition := <<"amqp:resource-limit-exceeded">>, description := <<"too many connections">>
            }
        },
        State
    ),
    weida_amqp:drop(Connection),
    finished(Peer).

a_delivery_is_a_value() ->
    Peer = weida_amqp_peer:start(fun(Link) ->
        sending_peer(Link),
        weida_amqp_peer:send_transfer(Link, weida_amqp_peer:data_section(<<"once">>), true),
        weida_amqp_peer:expect_close(Link)
    end),
    {Connection, _, Receiver} = attached(Peer, <<"invoices">>, receiver, <<"/queues/invoices">>),
    ok = weida_amqp:link_grant_credit(Receiver, 1, infinity),
    {ok, Delivery} = weida_amqp:link_next_delivery(Receiver, infinity),
    ?assertEqual(weida_amqp:delivery_sections(Delivery), weida_amqp:delivery_sections(Delivery)),
    ?assertEqual(<<"once">>, weida_amqp:delivery_body(Delivery)),
    ?assertEqual(<<"t-0">>, maps:get(delivery_tag, Delivery)),
    done(Peer, Connection).

the_link_events() ->
    Peer = weida_amqp_peer:start(fun(Link) ->
        weida_amqp_peer:handshake(Link),
        weida_amqp_peer:answer_begin(Link),
        weida_amqp_peer:answer_attach(Link, false),
        weida_amqp_peer:grant_credit(Link, 2),
        weida_amqp_peer:read_transfer(Link),
        weida_amqp_peer:settle(Link, ?ACCEPTED),
        weida_amqp_peer:send_detach(Link, weida_amqp_peer:error(<<"amqp:link:stolen">>, <<"attached elsewhere">>)),
        weida_amqp_peer:expect_close(Link)
    end),
    {Connection, _, Sender} = attached(Peer, <<"orders">>, sender, <<"/queues/orders">>),
    {ok, Flow} = weida_amqp:link_next_event(Sender, infinity),
    ?assertMatch(#{kind := flow, credit := #{link_credit := 2, role := sender}}, Flow),
    {ok, #{delivery_id := Id}} = weida_amqp:link_send_nowait(Sender, <<"x">>, infinity),
    {ok, Answer} = weida_amqp:link_next_event(Sender, infinity),
    ?assertMatch(#{kind := outcome, delivery_id := Id, outcome := #{name := accepted}, settled := true}, Answer),
    {ok, Detached} = weida_amqp:link_next_event(Sender, infinity),
    ?assertEqual(
        #{kind => detached, error => #{condition => <<"amqp:link:stolen">>, description => <<"attached elsewhere">>}},
        Detached
    ),
    ?assertEqual(eof, weida_amqp:link_next_event(Sender, infinity)),
    done(Peer, Connection).

a_session_reports_how_it_ended() ->
    Self = self(),
    Peer = weida_amqp_peer:start(fun(Link) ->
        weida_amqp_peer:handshake(Link),
        weida_amqp_peer:answer_begin(Link),
        weida_amqp_peer:send_end(Link, weida_amqp_peer:error(<<"amqp:session:window-violation">>, <<"too much">>)),
        % Part 2 section 2.5.4: an end is answered with an end.
        Self ! {answered, answered(Link, [])}
    end),
    Connection = connected(Peer),
    {ok, Session} = weida_amqp:connection_begin(Connection, infinity),
    {ok, _Pump} = weida_amqp:session_events_deliver(Session, self()),
    Ended = receive {weida_amqp_session_event, Session, {ok, E}} -> E end,
    ?assertEqual(
        #{kind => ended, error => #{condition => <<"amqp:session:window-violation">>, description => <<"too much">>}},
        Ended
    ),
    ?assertEqual(eof, receive {weida_amqp_session_event, Session, End} -> End end),
    ?assertMatch(#{kind := ended}, weida_amqp:session_get_state(Session)),
    ok = weida_amqp:connection_close(Connection, infinity),
    ?assertEqual([?END, ?CLOSE], receive {answered, Codes} -> Codes end),
    finished(Peer).

answered(Link, Codes) ->
    case weida_amqp_peer:read_performative(Link) of
        {?CLOSE, _, _} ->
            weida_amqp_peer:write(Link, weida_amqp_peer:frame(0, weida_amqp_peer:described(?CLOSE, [weida_amqp_peer:null()]))),
            lists:reverse([?CLOSE | Codes]);
        {Code, _, _} ->
            answered(Link, [Code | Codes])
    end.

the_settling_calls() ->
    Self = self(),
    Peer = weida_amqp_peer:start(fun(Link) ->
        sending_peer(Link),
        [weida_amqp_peer:send_transfer(Link, weida_amqp_peer:data_section(<<"m">>)) || _ <- lists:seq(0, 4)],
        Self ! {seen, [weida_amqp_peer:expect(Link, ?DISPOSITION) || _ <- lists:seq(1, 4)]},
        weida_amqp_peer:expect_close(Link)
    end),
    {Connection, _, Receiver} = attached(Peer, <<"invoices">>, receiver, <<"/queues/invoices">>),
    ok = weida_amqp:link_grant_credit(Receiver, 5, infinity),
    Ids = [
        begin
            {ok, #{delivery_id := Id}} = weida_amqp:link_next_delivery(Receiver, infinity),
            Id
        end
     || _ <- lists:seq(0, 4)
    ],
    [Modified, Rejected, Released, First, Last] = Ids,
    ok = weida_amqp:link_modify(Receiver, Modified, true, undefined, infinity),
    ok = weida_amqp:link_reject(Receiver, Rejected, <<"amqp:decode-error">>, <<"not json">>, infinity),
    ok = weida_amqp:link_release(Receiver, Released, infinity),
    ok = weida_amqp:link_settle(Receiver, First, Last, accepted, infinity),
    ?assertEqual([], weida_amqp:link_unsettled(Receiver), "every delivery settled here"),
    Seen = receive {seen, S} -> S end,
    done(Peer, Connection),
    % role, first, last, settled, state
    ?assertMatch(
        [
            [true, 0, _, true, {described, ?MODIFIED, [true | _]}],
            [true, 1, _, true, {described, ?REJECTED, [{described, 16#1D, [{symbol, <<"amqp:decode-error">>}, <<"not json">> | _]}]}],
            [true, 2, _, true, {described, ?RELEASED, _}],
            [true, 3, 4, true, {described, ?ACCEPTED, _}]
        ],
        [lists:sublist(Fields, 5) || Fields <- Seen]
    ).

a_drain_and_a_stop() ->
    Self = self(),
    Peer = weida_amqp_peer:start(fun(Link) ->
        weida_amqp_peer:handshake(Link),
        weida_amqp_peer:answer_begin(Link),
        weida_amqp_peer:answer_attach(Link, true),
        Self ! {flows, [weida_amqp_peer:expect(Link, ?FLOW) || _ <- lists:seq(1, 3)]},
        weida_amqp_peer:expect_close(Link)
    end),
    {Connection, _, Receiver} = attached(Peer, <<"invoices">>, receiver, <<"/queues/invoices">>),
    ok = weida_amqp:link_grant_credit(Receiver, 3, infinity),
    ok = weida_amqp:link_drain(Receiver, infinity),
    ?assertMatch(#{drain := true}, weida_amqp:link_credit(Receiver)),
    ok = weida_amqp:link_stop(Receiver, infinity),
    Flows = receive {flows, F} -> F end,
    done(Peer, Connection),
    % link-credit, drain, echo
    ?assertEqual(
        [[3, false, false], [3, true, false], [0, false, true]],
        [[lists:nth(7, Flow), flag(Flow, 9), flag(Flow, 10)] || Flow <- Flows]
    ).

flag(Fields, N) when length(Fields) >= N -> lists:nth(N, Fields) =:= true;
flag(_Fields, _N) -> false.

detaching_ending_and_closing() ->
    Self = self(),
    Peer = weida_amqp_peer:start(fun(Link) ->
        weida_amqp_peer:handshake(Link),
        weida_amqp_peer:answer_begin(Link),
        weida_amqp_peer:answer_attach(Link, false),
        Detach = weida_amqp_peer:expect(Link, ?DETACH),
        End = weida_amqp_peer:expect(Link, ?END),
        Close = weida_amqp_peer:expect(Link, ?CLOSE),
        weida_amqp_peer:write(Link, weida_amqp_peer:frame(0, weida_amqp_peer:described(?CLOSE, [weida_amqp_peer:null()]))),
        Self ! {seen, Detach, End, Close}
    end),
    {Connection, Session, Link} = attached(Peer, <<"orders">>, sender, <<"/queues/orders">>),
    ok = weida_amqp:link_detach(Link, true, <<"amqp:link:detach-forced">>, <<"moving">>, infinity),
    ok = weida_amqp:session_end(Session, <<"amqp:internal-error">>, undefined, infinity),
    ok = weida_amqp:connection_close(Connection, <<"amqp:connection:forced">>, <<"maintenance">>, infinity),
    % The state keeps the peer's condition, and the peer closed without one;
    % the condition this end closed with is on the wire (below).
    {ok, State} = weida_amqp:connection_closed(Connection, infinity),
    ?assertMatch(#{kind := closed, usable := false, condition := undefined}, State),
    ?assertMatch(#{kind := closed, usable := false}, weida_amqp:connection_state(Connection)),
    {Detach, End, Close} = receive {seen, D, E, C} -> {D, E, C} end,
    finished(Peer),
    ?assertMatch([_, true, {described, 16#1D, [{symbol, <<"amqp:link:detach-forced">>}, <<"moving">> | _]} | _], Detach),
    ?assertMatch([{described, 16#1D, [{symbol, <<"amqp:internal-error">>} | _]} | _], End),
    ?assertMatch([{described, 16#1D, [{symbol, <<"amqp:connection:forced">>}, <<"maintenance">> | _]} | _], Close).

dropping_a_link() ->
    Peer = weida_amqp_peer:start(fun(Link) ->
        weida_amqp_peer:handshake(Link),
        weida_amqp_peer:answer_begin(Link),
        weida_amqp_peer:answer_attach(Link, true),
        weida_amqp_peer:expect_close(Link)
    end),
    {Connection, _, Receiver} = attached(Peer, <<"invoices">>, receiver, <<"/queues/invoices">>),
    {Pid, Ref} = weida_testing:spawn_async(fun() -> weida_amqp:link_next_delivery(Receiver, infinity) end),
    weida_testing:until_waiting(Pid),
    ok = weida_amqp:drop(Receiver),
    ?assertMatch({error, #{kind := 'HandleClosed', code := closed}}, weida_testing:await("the receive", Ref)),
    ?assertMatch({error, #{kind := 'HandleClosed'}}, weida_amqp:link_credit(Receiver)),
    done(Peer, Connection).

a_connect_given_up() ->
    % The peer never answers: the connect is still waiting when it gives up,
    % and giving up closes its socket, which is what ends this.
    {Peer, Ref} = cued(fun(Link) ->
        weida_amqp_peer:closed(Link),
        receive
            {check, From} -> From ! socket_closed
        end
    end),
    Connecting = weida_testing:async(fun() ->
        weida_amqp:connect("127.0.0.1", weida_amqp_peer:port(Peer), #{container_id => <<"test">>}, 200)
    end),
    Script = cue(Ref),
    ?assertMatch({error, #{kind := 'Timeout', code := again}}, weida_testing:await("the connect", Connecting)),
    Script ! {check, self()},
    wait_for(socket_closed),
    finished(Peer).
