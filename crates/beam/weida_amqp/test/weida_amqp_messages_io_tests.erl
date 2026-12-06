%% What a send puts on the wire and what a delivery makes of what arrives,
%% against the scripted peer (weida_amqp_peer): the sections of a message
%% written from Erlang read by the library's decoder, and the sections the
%% peer wrote by hand read from Erlang, so a decoder that never saw the
%% package's encoder reads them. The Python package's
%% tests/integration/test_messages.py, and the JavaScript and JVM packages'
%% messages tests.
-module(weida_amqp_messages_io_tests).

-include_lib("eunit/include/eunit.hrl").

-define(ACCEPTED, 16#24).
-define(DATA, 16#75).

messages_test_() ->
    weida_testing:tests([
        {"every field of a send reaches the wire", fun every_field/0},
        {"a message built once is sent as it is", fun built_once/0},
        {"a send refused before anything starts leaves the link as it was", fun refused_send/0},
        {"send nowait returns the delivery and settled waits for its outcome", fun send_nowait/0},
        {"an encoded message is sent as its octets", fun sent_as_octets/0},
        {"a sender in settled mode has no outcome to wait for", fun settled_mode/0},
        {"the sections a peer wrote are read", fun the_sections_a_peer_wrote/0},
        {"sequence sections a peer wrote are read, each", fun sequence_a_peer_wrote/0},
        {"data and sequence sections a send writes reach the wire", fun sections_sent/0},
        {"a message that does not decode is a decode failure and stays settleable", fun not_decoding/0},
        {"the connection reports what the peer opened with", fun what_the_peer_opened_with/0},
        {"the connection reads back the options it was made with", fun the_options_read_back/0}
    ]).

%% A peer that answers a sender, grants 2, sends the test each transfer's
%% payload and accepts it, until the client closes.
receiving_peer() ->
    Self = self(),
    weida_amqp_peer:start(fun(Link) ->
        weida_amqp_peer:handshake(Link),
        weida_amqp_peer:answer_begin(Link),
        weida_amqp_peer:answer_attach(Link, false),
        weida_amqp_peer:grant_credit(Link, 2),
        Self ! {received, weida_amqp_peer:read_transfer(Link)},
        weida_amqp_peer:settle(Link, ?ACCEPTED),
        weida_amqp_peer:expect_close(Link)
    end).

attached_sender(Peer) -> attached_sender(Peer, #{}).

attached_sender(Peer, Options) ->
    {ok, Connection} = weida_amqp:connect(
        "127.0.0.1", weida_amqp_peer:port(Peer), #{container_id => <<"test">>}, infinity
    ),
    {ok, Session} = weida_amqp:connection_begin(Connection, infinity),
    {ok, Sender} = weida_amqp:session_attach(Session, <<"orders">>, sender, <<"/queues/orders">>, Options, infinity),
    {Connection, Sender}.

received() ->
    receive
        {received, Payload} -> Payload
    end.

done(Peer, Connection) ->
    ok = weida_amqp:connection_close(Connection, infinity),
    weida_amqp_peer:close(Peer),
    ?assertEqual([], weida_amqp_peer:failures(Peer)).

every_field() ->
    Peer = receiving_peer(),
    {Connection, Sender} = attached_sender(Peer),
    {ok, Outcome} = weida_amqp:link_send(
        Sender,
        #{
            body => <<"payload">>,
            durable => true,
            priority => 6,
            subject => <<"order">>,
            message_id => <<"m-1">>,
            correlation_id => 5,
            reply_to => <<"/queues/replies">>,
            to => <<"/queues/orders">>,
            content_type => <<"application/octet-stream">>,
            group_id => <<"g">>,
            group_sequence => 1,
            application_properties => [{<<"tenant">>, <<"a">>}, {<<"retries">>, 2}],
            message_annotations => #{<<"x-opt-route">> => <<"eu">>}
        },
        infinity
    ),
    ?assertMatch(#{name := accepted}, Outcome),
    {ok, Read} = weida_amqp:message_decode(received()),
    done(Peer, Connection),
    ?assertMatch(#{body := <<"payload">>, body_kind := data, header := #{durable := true, priority := 6}}, Read),
    ?assertMatch(
        #{
            subject := <<"order">>,
            message_id := <<"m-1">>,
            correlation_id := 5,
            reply_to := <<"/queues/replies">>,
            to := <<"/queues/orders">>,
            group_id := <<"g">>,
            group_sequence := 1
        },
        maps:get(properties, Read)
    ),
    ?assertEqual(#{<<"tenant">> => <<"a">>, <<"retries">> => 2}, maps:get(application_properties, Read)),
    ?assertEqual(#{<<"x-opt-route">> => <<"eu">>}, maps:get(message_annotations, Read)).

built_once() ->
    Peer = receiving_peer(),
    {Connection, Sender} = attached_sender(Peer),
    Message = #{body => <<"text">>, text => true, subject => <<"s">>},
    {ok, #{name := accepted}} = weida_amqp:link_send(Sender, Message, infinity),
    {ok, Read} = weida_amqp:message_decode(received()),
    done(Peer, Connection),
    ?assertMatch(#{body := <<"text">>, body_kind := value, properties := #{subject := <<"s">>}}, Read).

refused_send() ->
    Peer = receiving_peer(),
    {Connection, Sender} = attached_sender(Peer),
    ?assertError(badarg, weida_amqp:link_send(Sender, #{body => <<"x">>, value => 1}, infinity)),
    ?assertError(badarg, weida_amqp:link_send(Sender, #{subject => <<"no body">>}, infinity)),
    ?assertError(badarg, weida_amqp:link_send(Sender, #{body => <<"x">>, late => true}, infinity)),
    ?assertMatch(
        {error, #{kind := 'Configuration'}},
        weida_amqp:link_send(Sender, #{body => <<"x">>, application_properties => #{<<"k">> => [1]}}, infinity),
        "an application property is a simple value (Part 3 section 3.2.5)"
    ),
    % The refused sends left the link as it was.
    ?assertMatch({ok, #{name := accepted}}, weida_amqp:link_send(Sender, <<"fine">>, infinity)),
    ?assertMatch({ok, #{body := <<"fine">>}}, weida_amqp:message_decode(received())),
    done(Peer, Connection).

send_nowait() ->
    Peer = receiving_peer(),
    {Connection, Sender} = attached_sender(Peer),
    {ok, Sent} = weida_amqp:link_send_nowait(Sender, <<"x">>, infinity),
    ?assertMatch(#{delivery_id := 0, delivery_tag := <<_/binary>>, frames := 1, settled := false}, Sent),
    ?assertMatch({ok, #{name := accepted}}, weida_amqp:link_settled(Sender, 0, infinity)),
    ?assertEqual([], weida_amqp:link_unsettled(Sender)),
    % A delivery this end no longer holds has no outcome to wait for.
    ?assertMatch({error, #{kind := 'Configuration'}}, weida_amqp:link_settled(Sender, 0, infinity)),
    _ = received(),
    done(Peer, Connection).

sent_as_octets() ->
    Peer = receiving_peer(),
    {Connection, Sender} = attached_sender(Peer),
    {ok, Octets} = weida_amqp:message_encode(#{body => <<"forwarded">>, subject => <<"as it was">>}),
    ?assertMatch({ok, #{name := accepted}}, weida_amqp:link_send_payload(Sender, Octets, infinity)),
    ?assertEqual(Octets, received()),
    done(Peer, Connection).

settled_mode() ->
    Peer = weida_amqp_peer:start(fun(Link) ->
        weida_amqp_peer:handshake(Link),
        weida_amqp_peer:answer_begin(Link),
        weida_amqp_peer:answer_attach(Link, false),
        weida_amqp_peer:grant_credit(Link, 1),
        weida_amqp_peer:read_transfer(Link),
        weida_amqp_peer:expect_close(Link)
    end),
    % The peer answers `mixed`, under which a sender may settle on send;
    % asking for `settled` is what makes this send settle as it goes.
    {Connection, Sender} = attached_sender(Peer, #{snd_settle_mode => settled}),
    ?assertEqual({ok, undefined}, weida_amqp:link_send(Sender, <<"fire and forget">>, infinity)),
    done(Peer, Connection).

header_section(Durable) ->
    weida_amqp_peer:described(16#70, [weida_amqp_peer:bool(Durable)]).

properties_section(MessageId, Subject) ->
    weida_amqp_peer:described(16#73, [
        weida_amqp_peer:string(MessageId), weida_amqp_peer:null(), weida_amqp_peer:null(), weida_amqp_peer:string(Subject)
    ]).

application_properties_section() ->
    Entries = iolist_to_binary([
        weida_amqp_peer:string(<<"tenant">>),
        weida_amqp_peer:string(<<"a">>),
        weida_amqp_peer:string(<<"retries">>),
        weida_amqp_peer:uint(3)
    ]),
    <<0, 16#53, 16#74, 16#C1, (byte_size(Entries) + 1), 4, Entries/binary>>.

annotations_section(Code, Symbol, Value) ->
    Entries = iolist_to_binary([weida_amqp_peer:symbol(Symbol), weida_amqp_peer:string(Value)]),
    <<0, 16#53, Code, 16#C1, (byte_size(Entries) + 1), 2, Entries/binary>>.

the_sections_a_peer_wrote() ->
    Properties = properties_section(<<"id-7">>, <<"greeting">>),
    Application = application_properties_section(),
    Second = <<0, 16#53, ?DATA, (weida_amqp_peer:binary(<<"second">>))/binary>>,
    First = weida_amqp_peer:data_section(<<"first ">>),
    Payload = iolist_to_binary([
        header_section(true),
        annotations_section(16#71, <<"x-opt-hop">>, <<"one">>),
        annotations_section(16#72, <<"x-opt-msg">>, <<"two">>),
        Properties,
        Application,
        First,
        Second
    ]),
    Peer = weida_amqp_peer:start(fun(Link) ->
        weida_amqp_peer:handshake(Link),
        weida_amqp_peer:answer_begin(Link),
        weida_amqp_peer:answer_attach(Link, true),
        weida_amqp_peer:expect(Link, 16#13),
        weida_amqp_peer:send_transfer(Link, Payload, true),
        weida_amqp_peer:expect_close(Link)
    end),
    {ok, Connection} = weida_amqp:connect("127.0.0.1", weida_amqp_peer:port(Peer), #{container_id => <<"test">>}, infinity),
    {ok, Session} = weida_amqp:connection_begin(Connection, infinity),
    {ok, Receiver} = weida_amqp:session_attach(Session, <<"invoices">>, receiver, <<"/queues/invoices">>, infinity),
    ok = weida_amqp:link_grant_credit(Receiver, 1, infinity),
    {ok, Delivery} = weida_amqp:link_next_delivery(Receiver, infinity),
    ?assertMatch(#{payload := Payload, delivery_tag := <<"t-0">>, settled := true, message_format := 0}, Delivery),
    ?assertEqual(<<"first second">>, weida_amqp:delivery_body(Delivery), "data sections are joined"),
    ?assertMatch({ok, #{body_sections := [<<"first ">>, <<"second">>]}}, weida_amqp:delivery_sections(Delivery)),
    ?assertMatch(#{durable := true}, weida_amqp:delivery_header(Delivery)),
    ?assertEqual(#{message_id => <<"id-7">>, subject => <<"greeting">>}, weida_amqp:delivery_properties(Delivery)),
    ?assertEqual(#{<<"tenant">> => <<"a">>, <<"retries">> => 3}, weida_amqp:delivery_application_properties(Delivery)),
    ?assertEqual(#{<<"x-opt-hop">> => <<"one">>}, weida_amqp:delivery_delivery_annotations(Delivery)),
    ?assertEqual(#{<<"x-opt-msg">> => <<"two">>}, weida_amqp:delivery_message_annotations(Delivery)),
    ?assertEqual(undefined, weida_amqp:delivery_footer(Delivery)),
    % The bare message: the properties, the application properties and the
    % body, exactly as they arrived.
    ?assertEqual(iolist_to_binary([Properties, Application, First, Second]), weida_amqp:delivery_bare_message(Delivery)),
    done(Peer, Connection).

sequence_a_peer_wrote() ->
    % Two amqp-sequence sections (descriptor 0x76): [1, "x"] and [].
    Payload = <<0, 16#53, 16#76, 16#C0, 6, 2, 16#52, 1, 16#A1, 1, "x", 0, 16#53, 16#76, 16#45>>,
    Peer = weida_amqp_peer:start(fun(Link) ->
        weida_amqp_peer:handshake(Link),
        weida_amqp_peer:answer_begin(Link),
        weida_amqp_peer:answer_attach(Link, true),
        weida_amqp_peer:expect(Link, 16#13),
        weida_amqp_peer:send_transfer(Link, Payload, true),
        weida_amqp_peer:expect_close(Link)
    end),
    {ok, Connection} = weida_amqp:connect("127.0.0.1", weida_amqp_peer:port(Peer), #{container_id => <<"test">>}, infinity),
    {ok, Session} = weida_amqp:connection_begin(Connection, infinity),
    {ok, Receiver} = weida_amqp:session_attach(Session, <<"invoices">>, receiver, <<"/queues/invoices">>, infinity),
    ok = weida_amqp:link_grant_credit(Receiver, 1, infinity),
    {ok, Delivery} = weida_amqp:link_next_delivery(Receiver, infinity),
    ?assertMatch(
        {ok, #{body_kind := sequence, body := [[1, <<"x">>], []], body_sections := [[1, <<"x">>], []]}},
        weida_amqp:delivery_sections(Delivery)
    ),
    done(Peer, Connection).

sections_sent() ->
    [
        begin
            Peer = receiving_peer(),
            {Connection, Sender} = attached_sender(Peer),
            {ok, #{name := accepted}} = weida_amqp:link_send(Sender, Message, infinity),
            ?assertMatch({ok, #{body_sections := Sections}}, weida_amqp:message_decode(received())),
            done(Peer, Connection)
        end
     || {Message, Sections} <- [
            {#{data => [<<"a">>, <<"bc">>]}, [<<"a">>, <<"bc">>]},
            {#{sequence => [[1, <<"x">>], [true]]}, [[1, <<"x">>], [true]]}
        ]
    ].

not_decoding() ->
    Peer = weida_amqp_peer:start(fun(Link) ->
        weida_amqp_peer:handshake(Link),
        weida_amqp_peer:answer_begin(Link),
        weida_amqp_peer:answer_attach(Link, true),
        weida_amqp_peer:expect(Link, 16#13),
        % A data section cut short.
        weida_amqp_peer:send_transfer(Link, <<0, 16#53, ?DATA, 16#A0, 16#FF>>),
        weida_amqp_peer:expect(Link, 16#15),
        weida_amqp_peer:expect_close(Link)
    end),
    {ok, Connection} = weida_amqp:connect("127.0.0.1", weida_amqp_peer:port(Peer), #{container_id => <<"test">>}, infinity),
    {ok, Session} = weida_amqp:connection_begin(Connection, infinity),
    {ok, Receiver} = weida_amqp:session_attach(Session, <<"invoices">>, receiver, <<"/queues/invoices">>, infinity),
    ok = weida_amqp:link_grant_credit(Receiver, 1, infinity),
    {ok, Delivery} = weida_amqp:link_next_delivery(Receiver, infinity),
    ?assertMatch({error, #{kind := 'Decode', code := decode}}, weida_amqp:delivery_body(Delivery)),
    ?assertMatch({error, #{kind := 'Decode'}}, weida_amqp:delivery_properties(Delivery)),
    ok = weida_amqp:link_accept(Receiver, maps:get(delivery_id, Delivery), infinity),
    done(Peer, Connection).

what_the_peer_opened_with() ->
    Peer = weida_amqp_peer:start(fun(Link) ->
        weida_amqp_peer:handshake(Link),
        weida_amqp_peer:expect_close(Link)
    end),
    {ok, Connection} = weida_amqp:connect("127.0.0.1", weida_amqp_peer:port(Peer), #{container_id => <<"test">>}, infinity),
    ?assertMatch(
        #{
            container_id := <<"scripted-peer">>,
            max_frame_size := 65536,
            channel_max := 15,
            idle_time_out_ms := undefined,
            hostname := undefined,
            offered_capabilities := [],
            desired_capabilities := []
        },
        weida_amqp:connection_remote(Connection)
    ),
    ?assertMatch(#{kind := open, usable := true}, weida_amqp:connection_state(Connection)),
    ok = weida_amqp:connection_close(Connection, infinity),
    ?assertMatch({ok, #{kind := closed, condition := undefined}}, weida_amqp:connection_closed(Connection, infinity)),
    ?assertMatch(#{kind := closed, usable := false}, weida_amqp:connection_state(Connection)),
    weida_amqp_peer:close(Peer),
    ?assertEqual([], weida_amqp_peer:failures(Peer)).

the_options_read_back() ->
    Peer = weida_amqp_peer:start(fun(Link) ->
        weida_amqp_peer:handshake(Link),
        weida_amqp_peer:expect_close(Link)
    end),
    {ok, Connection} = weida_amqp:connect(
        "127.0.0.1",
        weida_amqp_peer:port(Peer),
        #{
            hostname => <<"broker.example">>,
            max_frame_size => 4096,
            channel_max => 7,
            idle_time_out_ms => 30000,
            offered_capabilities => [<<"a">>],
            desired_capabilities => [<<"b">>],
            handshake_timeout_ms => 5000,
            close_budget_ms => 2000,
            write_timeout_ms => 3000,
            max_resolved_addresses => 2
        },
        infinity
    ),
    ?assertMatch(
        #{
            container_id := <<"weida-amqp-beam">>,
            hostname := <<"broker.example">>,
            max_frame_size := 4096,
            channel_max := 7,
            idle_time_out_ms := 30000,
            advertised_idle_time_out_ms := 15000,
            offered_capabilities := [<<"a">>],
            desired_capabilities := [<<"b">>],
            handshake_timeout_ms := 5000,
            close_budget_ms := 2000,
            write_timeout_ms := 3000,
            max_resolved_addresses := 2,
            max_sessions := 8,
            tls_mode := none,
            has_tls := false,
            sasl_mechanism := undefined
        },
        weida_amqp:connection_get_options(Connection)
    ),
    done(Peer, Connection).
