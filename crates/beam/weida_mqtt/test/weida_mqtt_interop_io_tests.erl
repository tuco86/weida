%% The round trip from Erlang, through a real broker, and back: this client
%% on both sides of rumqttd 0.20.0 on 127.0.0.1:21884. The Python package's
%% tests/integration/test_interop.py and test_sync.py, the JVM package's
%% InteropTest. Left out, with the command that starts a broker, where none
%% answers (weida_mqtt_broker). Every publish a test must receive is at QoS
%% 1: rumqttd 0.20.0 can drop a QoS 0 one when concurrent runs share it
%% (B-401).
-module(weida_mqtt_interop_io_tests).

-include_lib("eunit/include/eunit.hrl").

interop_test_() ->
    weida_mqtt_broker:tests(?MODULE, [
        {"a qos 2 publish is awaited to its pubcomp", fun qos2_to_pubcomp/0},
        {"the qos 2 round trip runs unchanged from a process of its own", fun qos2_from_a_process/0},
        {"the whole round trip from erlang", fun whole_round_trip/0},
        {"subscribe, publish and receive from processes of their own", fun from_processes/0},
        {"empty bytes arrive as empty bytes and not as undefined", fun empty_bytes/0},
        {"deliveries arrive as messages, and stopping leaves the stream usable", fun as_messages/0},
        {"a subscription identifier names the filter that matched", fun subscription_identifier/0},
        {"a retained value is stored and then deleted", fun retained/0},
        {"the session of a plain connect resumes", fun plain_session_resumes/0},
        {"a session survives a reconnect", fun session_survives/0},
        {"the send quota is the server's receive maximum", fun send_quota/0},
        {"the connack reaches erlang", fun connack/0},
        {"a refusal carries the code the server would have sent", fun refusal/0},
        {"a refusal is the same from a process of its own", fun refusal_from_a_process/0},
        {"an unsubscribe length mismatch is reported and not guessed", fun unsubscribe_mismatch/0},
        {"a use after disconnect is not connected", fun use_after_disconnect/0},
        {"next event reports the end as an error", fun next_event_end/0},
        {"a publish given up leaves the client usable", fun given_up_publish/0},
        {"a receive whose process died leaves the delivery to the next", fun dead_receiver/0},
        {"a receive that times out loses nothing", fun timed_out_receive/0},
        {"a timeout of zero tries once and does not wait", fun timeout_zero/0},
        {"one process publishes while another consumes", fun publish_while_consuming/0},
        {"dropping the events ends their pending waits with closed", fun dropped_events/0}
    ]).

topic(Id, Suffix) -> <<"w3beam/", Id/binary, "/", Suffix/binary>>.

context() ->
    {ok, Context} = weida_mqtt:context_owned(1),
    Context.

options(Id) -> #{client_id => Id, keep_alive_ms => 30000}.

connected(Context, Id) ->
    connected(Context, Id, options(Id)).

connected(Context, _Id, Options) ->
    {ok, Connection} = weida_mqtt:client_connect(Context, weida_mqtt_broker:address(), Options, infinity),
    Connection.

done({Client, Events}) ->
    _ = weida_mqtt:client_disconnect(Client, infinity),
    [weida_mqtt:drop(H) || H <- [Client, Events]].

publish(Client, Topic, Payload) ->
    {ok, _} = weida_mqtt:client_publish(Client, #{topic => Topic, payload => Payload, qos => 1}, infinity).

subscribe(Client, Filter) ->
    {ok, [_]} = weida_mqtt:client_subscribe(Client, [#{filter => Filter, qos => 1}], infinity).

recv(Events) ->
    {ok, Delivery} = weida_mqtt:events_recv(Events, infinity),
    Delivery.

%% Nothing arrives within Ms: a negative window.
nothing_within(Events, Ms) ->
    {error, Failure} = weida_mqtt:events_recv(Events, Ms),
    ?assertMatch(#{kind := 'Timeout', code := again}, Failure),
    ?assertNot(is_map_key(reason_code, Failure), "a deadline is the caller's, not the protocol's").

qos2_to_pubcomp() ->
    % `complete` means the PUBCOMP arrived, the fourth packet of the
    % handshake; a binding that completed on the write would say `sent`,
    % one that completed on the PUBREC `acknowledged`.
    Id = weida_mqtt_broker:client_id(),
    {Client, _} = C = connected(context(), Id),
    {ok, Done} = weida_mqtt:client_publish(
        Client, #{topic => topic(Id, <<"two">>), payload => <<"exactly once">>, qos => 2}, infinity
    ),
    ?assertMatch(#{kind := complete}, Done),
    ?assert(weida_mqtt:completion_accepted(Done)),
    % The PUBCOMP's own code: 0x00, or 0x92 where the server had already
    % released the identifier.
    ?assert(lists:member(maps:get(reason_code, Done), [16#00, 16#92])),
    ?assertEqual(
        {ok, #{kind => sent, reason_code => undefined}},
        weida_mqtt:client_publish(Client, #{topic => topic(Id, <<"zero">>), payload => <<"0">>}, infinity),
        "QoS 0 has no acknowledgement at all"
    ),
    {ok, One} = weida_mqtt:client_publish(
        Client, #{topic => topic(Id, <<"one">>), payload => <<"1">>, qos => 1}, infinity
    ),
    ?assertMatch(#{kind := acknowledged, reason_code := R} when is_integer(R), One),
    done(C).

qos2_from_a_process() ->
    % The same calls in a process of their own: the API is the same from
    % any process, and adds no form of its own.
    Id = weida_mqtt_broker:client_id(),
    {Client, _} = C = connected(context(), Id),
    Done = weida_testing:within("the qos 2 publish", fun() ->
        weida_mqtt:client_publish(Client, #{topic => topic(Id, <<"two">>), payload => <<"x">>, qos => 2}, infinity)
    end),
    ?assertMatch({ok, #{kind := complete}}, Done),
    done(C).

whole_round_trip() ->
    % Subscribe, publish, receive: every PUBLISH property read back off the
    % delivery.
    Id = weida_mqtt_broker:client_id(),
    Context = context(),
    {SubClient, SubEvents} = Sub = connected(Context, <<Id/binary, "-sub">>),
    {PubClient, _} = Pub = connected(Context, <<Id/binary, "-pub">>),
    Topic = topic(Id, <<"room/12">>),
    ?assertEqual(
        {ok, [2]},
        weida_mqtt:client_subscribe(SubClient, [#{filter => topic(Id, <<"room/+">>), qos => 2}], infinity),
        "one code per filter, and 2 was granted"
    ),
    {ok, _} = weida_mqtt:client_publish(
        PubClient,
        #{
            topic => Topic,
            payload => <<"21.5">>,
            qos => 1,
            content_type => <<"text/plain">>,
            response_topic => topic(Id, <<"ack">>),
            correlation_data => <<"req-7">>,
            message_expiry_ms => 60000,
            payload_format_utf8 => true,
            user_properties => [{<<"unit">>, <<"celsius">>}]
        },
        infinity
    ),
    D = recv(SubEvents),
    ?assertMatch(
        #{
            topic := Topic,
            payload := <<"21.5">>,
            retain := false,
            origin := live,
            content_type := <<"text/plain">>,
            correlation_data := <<"req-7">>,
            user_properties := [{<<"unit">>, <<"celsius">>}],
            payload_format_utf8 := true,
            truncated := false
        },
        D
    ),
    ?assertEqual(topic(Id, <<"ack">>), maps:get(response_topic, D)),
    ?assert(lists:member(maps:get(qos, D), [1, 2]), "delivered at or below the publish's QoS"),
    ?assert(is_integer(maps:get(packet_id, D)), "QoS > 0 carries an identifier"),
    ?assert(maps:get(message_expiry_us, D) =< 60000000),
    done(Pub),
    done(Sub).

from_processes() ->
    Id = weida_mqtt_broker:client_id(),
    Context = context(),
    {SubClient, SubEvents} = Sub = connected(Context, <<Id/binary, "-sub">>),
    {PubClient, _} = Pub = connected(Context, <<Id/binary, "-pub">>),
    Topic = topic(Id, <<"room/12">>),
    subscribe(SubClient, topic(Id, <<"room/+">>)),
    Receiving = weida_testing:async(fun() -> weida_mqtt:events_recv(SubEvents, infinity) end),
    Publishing = weida_testing:async(fun() ->
        weida_mqtt:client_publish(PubClient, #{topic => Topic, payload => <<"21.5">>, qos => 1}, infinity)
    end),
    ?assertMatch({ok, #{kind := acknowledged}}, weida_testing:await("the publish", Publishing)),
    ?assertMatch({ok, #{topic := Topic, payload := <<"21.5">>}}, weida_testing:await("the receive", Receiving)),
    done(Pub),
    done(Sub).

empty_bytes() ->
    % R7: an empty value is a non-NULL pointer with length 0, none is NULL.
    Id = weida_mqtt_broker:client_id(),
    {Client, Events} = C = connected(context(), Id),
    subscribe(Client, topic(Id, <<"empty">>)),
    {ok, _} = weida_mqtt:client_publish(
        Client,
        #{topic => topic(Id, <<"empty">>), payload => <<>>, qos => 1, correlation_data => <<>>},
        infinity
    ),
    ?assertMatch(#{payload := <<>>, correlation_data := <<>>, content_type := undefined}, recv(Events)),
    done(C).

as_messages() ->
    % The shape a consumer process writes: deliveries as messages; leaving
    % early leaves the stream usable.
    Id = weida_mqtt_broker:client_id(),
    Context = context(),
    Prefix = topic(Id, <<"stream">>),
    {SubClient, SubEvents} = Sub = connected(Context, <<Id/binary, "-stream-sub">>),
    {PubClient, _} = Pub = connected(Context, <<Id/binary, "-stream-pub">>),
    subscribe(SubClient, <<Prefix/binary, "/+">>),
    [publish(PubClient, <<Prefix/binary, "/", (integer_to_binary(N))/binary>>, <<"x">>) || N <- lists:seq(0, 3)],
    {ok, Pump} = weida_mqtt:events_deliver(SubEvents, self()),
    Seen = [
        receive
            {weida_mqtt_event, SubEvents, {ok, #{kind := delivered, delivery := #{topic := T}}}} -> T
        end
     || _ <- lists:seq(1, 3)
    ],
    ok = weida_mqtt:events_stop(Pump),
    Last =
        receive
            {weida_mqtt_event, SubEvents, {ok, #{delivery := #{topic := T}}}} -> T
        after 0 -> maps:get(topic, recv(SubEvents))
        end,
    ?assertEqual(
        [<<Prefix/binary, "/", (integer_to_binary(N))/binary>> || N <- lists:seq(0, 3)],
        lists:sort([Last | Seen])
    ),
    done(Pub),
    ok = weida_mqtt:client_disconnect(SubClient, infinity),
    % The orderly end ends the stream.
    ?assertEqual(eof, weida_mqtt:events_recv(SubEvents, infinity)),
    done(Sub).

subscription_identifier() ->
    % The identifier comes back on every delivery it caused ([MQTT-3.3.4-4]).
    Id = weida_mqtt_broker:client_id(),
    Context = context(),
    Prefix = topic(Id, <<"ident">>),
    {SubClient, SubEvents} = Sub = connected(Context, <<Id/binary, "-ident-sub">>),
    {PubClient, _} = Pub = connected(Context, <<Id/binary, "-ident-pub">>),
    {ok, [_]} = weida_mqtt:client_subscribe_with(
        SubClient, [#{filter => <<Prefix/binary, "/+">>, qos => 1}], 42, infinity
    ),
    publish(PubClient, <<Prefix/binary, "/one">>, <<"x">>),
    D = recv(SubEvents),
    ?assertEqual([42], maps:get(subscription_ids, D)),
    ?assert(weida_mqtt:matches(<<Prefix/binary, "/+">>, maps:get(topic, D))),
    % The client's mirror knows the identifier too.
    {ok, [Mirrored]} = weida_mqtt:client_subscriptions(SubClient),
    ?assertMatch(#{filter := <<_/binary>>, subscription_id := 42}, Mirrored),
    ?assertEqual(<<Prefix/binary, "/+">>, maps:get(filter, Mirrored)),
    done(Pub),
    done(Sub).

retained() ->
    % The three states of a retained topic, and the delete that is itself
    % not stored ([MQTT-3.3.1-6]).
    Id = weida_mqtt_broker:client_id(),
    Context = context(),
    Topic = topic(Id, <<"state">>),
    {PubClient, _} = Pub = connected(Context, <<Id/binary, "-ret-pub">>),
    {ok, _} = weida_mqtt:client_publish(
        PubClient, #{topic => Topic, payload => <<"on">>, qos => 1, retain => true}, infinity
    ),
    % A subscriber arriving afterwards gets it from the cache, RETAIN 1.
    {LateClient, LateEvents} = Late = connected(Context, <<Id/binary, "-ret-late">>),
    subscribe(LateClient, Topic),
    Cached = recv(LateEvents),
    ?assertMatch(#{payload := <<"on">>, retain := true}, Cached),
    ?assertEqual(retained, weida_mqtt:delivery_origin(Cached), "RETAIN 1 under Retain As Published 0"),
    ?assertEqual(unknowable, weida_mqtt:delivery_origin(Cached, true)),
    % The delete is a message: the live subscriber sees an empty payload.
    {ok, _} = weida_mqtt:client_publish(PubClient, weida_mqtt:message_delete_retained(Topic, 1), infinity),
    ?assertMatch(#{payload := <<>>}, recv(LateEvents)),
    % And a subscriber arriving after it receives nothing.
    {AfterClient, AfterEvents} = After = connected(Context, <<Id/binary, "-ret-after">>),
    subscribe(AfterClient, Topic),
    nothing_within(AfterEvents, 700),
    done(After),
    done(Late),
    done(Pub).

resumable(Id) ->
    #{client_id => Id, clean_start => false, keep_alive_ms => 30000, session_expiry_ms => 300000}.

plain_session_resumes() ->
    % A plain connect runs on a session of its own, which client_session/1
    % hands out: given to client_connect_session/5, the reconnect resumes.
    Id = weida_mqtt_broker:client_id(),
    Context = context(),
    Options = resumable(Id),
    {First, FirstEvents} = connected(Context, Id, Options),
    subscribe(First, topic(Id, <<"own/+">>)),
    {ok, Session} = weida_mqtt:client_session(First),
    ?assertMatch({ok, [_]}, weida_mqtt:session_subscriptions(Session), "the mirror is the connection's"),
    ok = weida_mqtt:client_disconnect(First, infinity),
    [weida_mqtt:drop(H) || H <- [First, FirstEvents]],
    {ok, {Second, SecondEvents}} = weida_mqtt:client_connect_session(
        Context, weida_mqtt_broker:address(), Options, Session, infinity
    ),
    ?assert(weida_mqtt:client_session_present(Second)),
    ?assertEqual(resumed, weida_mqtt:client_resumption(Second)),
    ok = weida_mqtt:client_disconnect_with(Second, 0, 0, infinity),
    [weida_mqtt:drop(H) || H <- [Second, SecondEvents, Session]].

session_survives() ->
    % The session is the caller's and outlives every connection made on it.
    Id = weida_mqtt_broker:client_id(),
    Context = context(),
    Options = resumable(Id),
    {ok, Session} = weida_mqtt:session_new(Id, Options),
    ?assertEqual(Id, weida_mqtt:session_client_id(Session)),
    ?assertEqual(0, weida_mqtt:session_in_flight(Session)),
    Address = weida_mqtt_broker:address(),
    {ok, {First, FirstEvents}} = weida_mqtt:client_connect_session(Context, Address, Options, Session, infinity),
    ?assertNot(weida_mqtt:client_session_present(First), "a Client Identifier no run has used"),
    ?assertEqual(fresh, weida_mqtt:client_resumption(First)),
    subscribe(First, topic(Id, <<"resume/+">>)),
    ?assertMatch({ok, [_]}, weida_mqtt:session_subscriptions(Session)),
    ?assertEqual(
        {ok, [topic(Id, <<"resume/+">>)]}, weida_mqtt:session_matching(Session, topic(Id, <<"resume/a">>))
    ),
    ok = weida_mqtt:client_disconnect(First, infinity),
    [weida_mqtt:drop(H) || H <- [First, FirstEvents]],
    {ok, {Second, SecondEvents}} = weida_mqtt:client_connect_session(Context, Address, Options, Session, infinity),
    ?assert(weida_mqtt:client_session_present(Second), "the broker kept it across the reconnect"),
    ?assertEqual(resumed, weida_mqtt:client_resumption(Second)),
    {ok, Again} = weida_mqtt:client_session(Second),
    ?assertEqual(Id, weida_mqtt:session_client_id(Again), "the session is reachable from the client"),
    ok = weida_mqtt:client_disconnect_with(Second, 0, 0, infinity),
    [weida_mqtt:drop(H) || H <- [Second, SecondEvents, Session, Again]].

send_quota() ->
    % Two numbers one shared field would collapse: the server's Receive
    % Maximum bounds this client's publishes, this client's own what the
    % server may send it.
    Id = weida_mqtt_broker:client_id(),
    Context = context(),
    Options = #{client_id => Id, clean_start => false, keep_alive_ms => 30000, receive_maximum => 7},
    {ok, Session} = weida_mqtt:session_new(Id, Options),
    {ok, {Client, Events}} = weida_mqtt:client_connect_session(
        Context, weida_mqtt_broker:address(), Options, Session, infinity
    ),
    % max_inflight's default: the library holds the quota to its own ceiling.
    Ceiling = 1024,
    ?assertEqual(7, weida_mqtt:session_receive_maximum(Session), "this client's own declaration"),
    {ok, #{receive_maximum := ServerMaximum}} = weida_mqtt:client_server_limits(Client),
    ?assertEqual(min(ServerMaximum, Ceiling), weida_mqtt:session_send_quota(Session)),
    ok = weida_mqtt:client_disconnect_with(Client, 0, 0, infinity),
    [weida_mqtt:drop(H) || H <- [Client, Events, Session]].

connack() ->
    % What the server declared, with section 11's defaults applied to what
    % it left out.
    Id = weida_mqtt_broker:client_id(),
    {Client, _} = C = connected(context(), Id),
    {ok, Server} = weida_mqtt:client_server_limits(Client),
    #{maximum_qos := Qos, receive_maximum := Receive, topic_alias_maximum := Alias, send_packet_ceiling := Ceiling} =
        Server,
    ?assert(Qos >= 0 andalso Qos =< 2),
    ?assert(Receive >= 1),
    ?assert(Alias >= 0),
    ?assert(Ceiling > 0),
    ?assertEqual(Id, weida_mqtt:client_client_id(Client)),
    % The keep alive in force: ours, or the server's where it sent one.
    KeepAlive = weida_mqtt:client_keep_alive_us(Client),
    ?assert(KeepAlive =:= 30000000 orelse KeepAlive =:= maps:get(server_keep_alive_us, Server)),
    ?assertNot(weida_mqtt:client_is_encrypted(Client)),
    {ok, Session} = weida_mqtt:client_session(Client),
    ?assertEqual(Id, weida_mqtt:session_client_id(Session)),
    % No Response Information was asked for, so there is no namespace to
    % answer on, and `none` is the answer rather than an invented topic.
    ?assertEqual(undefined, weida_mqtt:client_response_information(Client)),
    ?assertEqual(none, weida_mqtt:client_response_topic(Client, <<"x">>)),
    ok = weida_mqtt:client_ping(Client, infinity),
    ?assertEqual(ok, weida_testing:within("a second ping", fun() -> weida_mqtt:client_ping(Client, infinity) end)),
    weida_mqtt:drop(Session),
    done(C).

refusal() ->
    Id = weida_mqtt_broker:client_id(),
    {Client, _} = C = connected(context(), Id),
    % A filter the grammar forbids: refused before the wire, naming the rule.
    {error, Invalid} = weida_mqtt:client_subscribe(Client, [#{filter => <<"a/#/b">>, qos => 1}], infinity),
    ?assertMatch(#{kind := 'InvalidTopic'}, Invalid),
    ?assertNot(is_map_key(reason_code, Invalid), "the grammar has no code"),
    ?assertNotEqual(nomatch, binary:match(maps:get(message, Invalid), <<"#">>)),
    % A Subscription Identifier of 0 is a Protocol Error ([MQTT-3.8.3-4]).
    {error, Zero} = weida_mqtt:client_subscribe_with(Client, [#{filter => <<"a/b">>, qos => 1}], 0, infinity),
    ?assertNotEqual(<<>>, maps:get(message, Zero)),
    % An empty SUBSCRIBE ([MQTT-3.8.3-2]).
    ?assertMatch({error, #{}}, weida_mqtt:client_subscribe(Client, [], infinity)),
    done(C).

refusal_from_a_process() ->
    % The same failure from the calling process and from a process of its
    % own: no behaviour is decided twice.
    Id = weida_mqtt_broker:client_id(),
    {Client, _} = C = connected(context(), Id),
    Here = weida_mqtt:client_subscribe(Client, [#{filter => <<"a/#/b">>, qos => 1}], infinity),
    There = weida_testing:within("the refused subscribe", fun() ->
        weida_mqtt:client_subscribe(Client, [#{filter => <<"a/#/b">>, qos => 1}], infinity)
    end),
    ?assertMatch({error, #{kind := 'InvalidTopic'}}, Here),
    ?assertEqual(Here, There),
    done(C).

unsubscribe_mismatch() ->
    % A measured disagreement: [MQTT-3.11.3-1] wants one UNSUBACK code per
    % filter, and rumqttd 0.20.0 answers two filters with one. This client
    % fails rather than zipping short; one filter at a time interoperates.
    Id = weida_mqtt_broker:client_id(),
    {Client, _} = C = connected(context(), Id),
    First = topic(Id, <<"a">>),
    Second = topic(Id, <<"b">>),
    {ok, _} = weida_mqtt:client_subscribe(
        Client, [#{filter => First, qos => 1}, #{filter => Second, qos => 1}], infinity
    ),
    {error, Failure} = weida_mqtt:client_unsubscribe(Client, [First, Second], infinity),
    ?assertMatch(#{kind := 'AcknowledgementLengthMismatch'}, Failure),
    ?assertNotEqual(nomatch, binary:match(maps:get(message, Failure), <<"1 reason codes for 2 filters">>)),
    Third = topic(Id, <<"c">>),
    subscribe(Client, Third),
    {ok, [Code]} = weida_mqtt:client_unsubscribe(Client, [Third], infinity),
    ?assert(Code < 16#80),
    done(C).

use_after_disconnect() ->
    % The kind a caller branches on once the connection is gone, and the
    % orderly end of the stream.
    Id = weida_mqtt_broker:client_id(),
    {Client, Events} = C = connected(context(), Id),
    ok = weida_mqtt:client_disconnect(Client, infinity),
    {error, Failure} = weida_mqtt:client_publish(Client, #{topic => <<"a/b">>, payload => <<"x">>, qos => 1}, infinity),
    ?assertMatch(#{kind := 'NotConnected'}, Failure),
    ?assertNot(is_map_key(reason_code, Failure)),
    ?assertEqual(eof, weida_mqtt:events_recv(Events, infinity), "the stream ends in order"),
    ?assertEqual(eof, weida_mqtt:events_recv(Events, infinity)),
    done(C).

next_event_end() ->
    Id = weida_mqtt_broker:client_id(),
    {Client, Events} = C = connected(context(), Id),
    subscribe(Client, topic(Id, <<"e">>)),
    publish(Client, topic(Id, <<"e">>), <<"x">>),
    {ok, Event} = weida_mqtt:events_next(Events, infinity),
    ?assertMatch(#{kind := delivered, delivery := #{payload := <<"x">>}}, Event),
    ok = weida_mqtt:client_disconnect(Client, infinity),
    {error, End} = weida_mqtt:events_next(Events, infinity),
    ?assertMatch(#{kind := 'NotConnected'}, End),
    ?assertEqual(eof, weida_mqtt:events_next(Events, infinity)),
    done(C).

given_up_publish() ->
    % A publish whose wait gives up at once drops its operation: the caller
    % stops waiting; the exchange, session state, is retransmitted on the
    % next connection or withdrawn when it was not on the wire yet. What the
    % package owes: the client is still usable afterwards.
    Id = weida_mqtt_broker:client_id(),
    {Client, _} = C = connected(context(), Id),
    Given = weida_mqtt:client_publish(Client, #{topic => topic(Id, <<"cancel">>), payload => <<"x">>, qos => 2}, 0),
    ?assert(element(1, Given) =:= ok orelse maps:get(kind, element(2, Given)) =:= 'Timeout'),
    {ok, Done} = weida_mqtt:client_publish(
        Client, #{topic => topic(Id, <<"after">>), payload => <<"y">>, qos => 1}, infinity
    ),
    ?assertMatch(#{kind := acknowledged}, Done),
    done(C).

dead_receiver() ->
    % A receive whose process dies while it waits loses nothing: the take
    % stays in the library, and the next receive gets the delivery.
    Id = weida_mqtt_broker:client_id(),
    Context = context(),
    Topic = <<"w3beam/restore/", Id/binary>>,
    {SubClient, SubEvents} = Sub = connected(Context, Id, #{client_id => <<Id/binary, "-sub">>}),
    subscribe(SubClient, Topic),
    Receiver = spawn(fun() -> weida_mqtt:events_recv(SubEvents, infinity) end),
    weida_testing:until_waiting(Receiver),
    exit(Receiver, kill),
    weida_testing:until_dead(Receiver),
    {PubClient, _} = Pub = connected(Context, Id, #{client_id => <<Id/binary, "-pub">>}),
    publish(PubClient, Topic, <<"kept-for-the-next-receive">>),
    done(Pub),
    ?assertMatch(#{payload := <<"kept-for-the-next-receive">>}, recv(SubEvents)),
    done(Sub).

timed_out_receive() ->
    % A deadline's expiry is a Timeout and leaves the connection alone: the
    % message published afterwards arrives.
    Id = weida_mqtt_broker:client_id(),
    Topic = topic(Id, <<"late">>),
    {Client, Events} = C = connected(context(), Id),
    subscribe(Client, Topic),
    [nothing_within(Events, 150) || _ <- [1, 2, 3]],
    publish(Client, Topic, <<"after the timeouts">>),
    ?assertMatch(#{payload := <<"after the timeouts">>}, recv(Events)),
    done(C).

timeout_zero() ->
    Id = weida_mqtt_broker:client_id(),
    Topic = topic(Id, <<"now">>),
    {Client, Events} = C = connected(context(), Id),
    subscribe(Client, Topic),
    nothing_within(Events, 0),
    publish(Client, Topic, <<"there">>),
    ?assertMatch(#{payload := <<"there">>}, recv(Events)),
    done(C).

publish_while_consuming() ->
    % The program shape an MQTT client has: a consumer waiting on
    % deliveries while publishes run elsewhere.
    Id = weida_mqtt_broker:client_id(),
    {ok, Context} = weida_mqtt:context_owned(2),
    Topic = topic(Id, <<"pair">>),
    {SubClient, SubEvents} = Sub = connected(Context, <<Id/binary, "-pair-sub">>),
    {PubClient, _} = Pub = connected(Context, <<Id/binary, "-pair-pub">>),
    subscribe(SubClient, Topic),
    Consumer = weida_testing:async(fun() ->
        [maps:get(payload, recv(SubEvents)) || _ <- [1, 2, 3]]
    end),
    Publishes = [
        weida_testing:async(fun() ->
            weida_mqtt:client_publish(PubClient, #{topic => Topic, payload => P, qos => 1}, infinity)
        end)
     || P <- [<<"0">>, <<"1">>, <<"2">>]
    ],
    [?assertMatch({ok, _}, weida_testing:await("a publish", R)) || R <- Publishes],
    ?assertEqual([<<"0">>, <<"1">>, <<"2">>], lists:sort(weida_testing:await("the consumer", Consumer))),
    done(Pub),
    done(Sub).

dropped_events() ->
    Id = weida_mqtt_broker:client_id(),
    {Client, Events} = connected(context(), Id),
    {Receiver, Pending} = weida_testing:spawn_async(fun() -> weida_mqtt:events_recv(Events, infinity) end),
    weida_testing:until_waiting(Receiver),
    ok = weida_mqtt:drop(Events),
    ?assertMatch({error, #{kind := 'Closed'}}, weida_testing:await("the ended receive", Pending)),
    ok = weida_mqtt:drop(Client),
    ?assertMatch({error, #{kind := 'Closed'}}, weida_mqtt:client_ping(Client, infinity)),
    ?assertMatch(
        {error, #{kind := 'Closed'}}, weida_mqtt:client_client_id(Client), "a getter of a dropped client calls no C"
    ).
