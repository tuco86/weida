%% What the C ABI builds with constructors and questions of their own,
%% reached from the maps and arguments of this package, against the
%% scripted peer (weida_amqp_peer): a dynamic source (`source_new_dynamic`)
%% and the address the peer assigned, the anonymous target
%% (`target_anonymous`) and a relay send carrying its `to`, the
%% capabilities the peer's `open` offered (`remote_open_offers`), and why a
%% closed connection refuses (`state_refusal`).
-module(weida_amqp_termini_io_tests).

-include_lib("eunit/include/eunit.hrl").

-define(FLOW, 16#13).
-define(CLOSE, 16#18).
-define(ACCEPTED, 16#24).
-define(SOURCE, 16#28).
-define(TARGET, 16#29).

termini_test_() ->
    weida_testing:tests([
        {"a dynamic source asks the peer for a node and reads back its address", fun dynamic_source/0},
        {"an anonymous sender sends each message to its own to", fun anonymous_relay/0},
        {"the capabilities the peer offered are read back", fun offered_capabilities/0},
        {"a connection the peer closed says why a call is refused", fun refusal/0}
    ]).

connect(Peer) ->
    {ok, Connection} = weida_amqp:connect(
        "127.0.0.1", weida_amqp_peer:port(Peer), #{container_id => <<"test">>}, infinity
    ),
    Connection.

done(Peer, Connection) ->
    ok = weida_amqp:connection_close(Connection, infinity),
    weida_amqp_peer:close(Peer),
    ?assertEqual([], weida_amqp_peer:failures(Peer)).

%% The terminus of a client's `attach` fields: its source (6th) or target
%% (7th) as the list of its fields.
terminus(Fields, Index) ->
    {described, _, Terminus} = lists:nth(Index, Fields),
    Terminus.

dynamic_source() ->
    Self = self(),
    Peer = weida_amqp_peer:start(fun(Link) ->
        weida_amqp_peer:handshake(Link),
        weida_amqp_peer:answer_begin(Link),
        P = weida_amqp_peer,
        % The node this peer made: its address, and dynamic set.
        Source = P:described(?SOURCE, [P:string(<<"/temp/7">>), P:uint(0), P:symbol(<<"link-detach">>), P:uint(0), P:bool(true)]),
        Fields = P:answer_attach_with(Link, true, Source, P:described(?TARGET, [P:null()])),
        Self ! {asked, terminus(Fields, 6)},
        weida_amqp_peer:expect_close(Link)
    end),
    Connection = connect(Peer),
    {ok, Session} = weida_amqp:connection_begin(Connection, infinity),
    {ok, Inbox} = weida_amqp:session_attach(Session, <<"inbox">>, receiver, undefined, #{dynamic => true}, infinity),
    Asked =
        receive
            {asked, A} -> A
        end,
    % Part 3 section 3.5.3: a dynamic source has no address and asks for a
    % node; the address is the peer's to choose.
    ?assertMatch([null | _], Asked),
    ?assertEqual(true, lists:nth(5, Asked)),
    ?assertMatch(#{source_address := <<"/temp/7">>}, weida_amqp:link_negotiated(Inbox)),
    ?assertMatch(#{address := <<"/temp/7">>, dynamic := true}, weida_amqp:link_remote_source(Inbox)),
    done(Peer, Connection).

anonymous_relay() ->
    Self = self(),
    Peer = weida_amqp_peer:start(fun(Link) ->
        weida_amqp_peer:handshake(Link),
        weida_amqp_peer:answer_begin(Link),
        P = weida_amqp_peer,
        Fields = P:answer_attach_with(Link, false, P:described(?SOURCE, [P:null()]), P:described(?TARGET, [P:null()])),
        Self ! {asked, terminus(Fields, 7)},
        weida_amqp_peer:grant_credit(Link, 1),
        Self ! {received, weida_amqp_peer:read_transfer(Link)},
        weida_amqp_peer:settle(Link, ?ACCEPTED),
        weida_amqp_peer:expect_close(Link)
    end),
    Connection = connect(Peer),
    {ok, Session} = weida_amqp:connection_begin(Connection, infinity),
    % No address: the anonymous target of Part 2 section 2.7.3, where each
    % transfer carries its `to` instead.
    {ok, Relay} = weida_amqp:session_attach(Session, <<"relay">>, sender, undefined, infinity),
    Asked =
        receive
            {asked, A} -> A
        end,
    ?assert(Asked =:= [] orelse hd(Asked) =:= null, Asked),
    {ok, Outcome} = weida_amqp:link_send(Relay, #{body => <<"routed">>, to => <<"/queues/a">>}, infinity),
    ?assertMatch(#{name := accepted}, Outcome),
    Payload =
        receive
            {received, R} -> R
        end,
    ?assertMatch(
        {ok, #{properties := #{to := <<"/queues/a">>}, body := <<"routed">>}}, weida_amqp:message_decode(Payload)
    ),
    done(Peer, Connection).

offered_capabilities() ->
    Peer = weida_amqp_peer:start(fun(Link) ->
        weida_amqp_peer:handshake_offering(Link, [<<"ANONYMOUS-RELAY">>, <<"x-opt-a">>]),
        weida_amqp_peer:expect_close(Link)
    end),
    Connection = connect(Peer),
    #{offered_capabilities := Offered} = weida_amqp:connection_remote(Connection),
    ?assertEqual([<<"ANONYMOUS-RELAY">>, <<"x-opt-a">>], Offered),
    ?assert(lists:member(<<"ANONYMOUS-RELAY">>, Offered), "what remote_open_offers answers"),
    done(Peer, Connection).

refusal() ->
    Self = self(),
    Peer = weida_amqp_peer:start(fun(Link) ->
        weida_amqp_peer:handshake(Link),
        Self ! {script, self()},
        receive
            go -> ok
        end,
        weida_amqp_peer:send_close(Link, weida_amqp_peer:error(<<"amqp:not-found">>, <<"no such vhost">>)),
        weida_amqp_peer:expect(Link, ?CLOSE)
    end),
    Connection = connect(Peer),
    ?assertMatch(#{usable := true, refusal := undefined}, weida_amqp:connection_state(Connection)),
    receive
        {script, Script} -> Script ! go
    end,
    ?assertMatch({ok, #{kind := closed, refusal := #{kind := 'NotFound'}}}, weida_amqp:connection_closed(Connection, infinity)),
    #{refusal := Refusal} = weida_amqp:connection_state(Connection),
    ?assertMatch(#{kind := 'NotFound', code := connection_closed, condition := <<"amqp:not-found">>}, Refusal),
    % The refusal is the failure a call on the connection gets.
    {error, Failure} = weida_amqp:connection_begin(Connection, infinity),
    ?assertEqual(maps:with([kind, code, condition], Refusal), maps:with([kind, code, condition], Failure)),
    weida_amqp_peer:close(Peer),
    ?assertEqual([], weida_amqp_peer:failures(Peer)).
