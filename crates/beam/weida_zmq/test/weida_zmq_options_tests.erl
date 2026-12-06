%% The option table, and setting an option by libzmq's own name: no row is a
%% silence. An option the library implements is taken where a socket or a
%% context is made, one it does not is refused there, with the reason the
%% table names. The Python package's tests/unit/test_option_table.py, as the
%% JavaScript package's options.test.js and the JVM package's OptionsTest;
%% options are a map given where the socket or the context is made, so each
%% row is set by making one (docs/libraries/zmq-beam.md section 6). No socket
%% binds or connects. The unit tier.
-module(weida_zmq_options_tests).

-include_lib("eunit/include/eunit.hrl").
-include("../include/weida_zmq.hrl").

options_test_() ->
    weida_testing:tests([
        {"the whole table is reachable", fun whole_table/0},
        {"every row is honoured or refused and never ignored", fun every_row/0},
        {"one row of each refusal reason names its reason", fun one_of_each/0},
        {"the two deliberate default changes are readable as such", fun default_changes/0},
        {"a context option on a socket says where it lives", fun wrong_scope/0},
        {"a value the option cannot take is refused where it is given", fun wrong_values/0},
        {"the context options and the named options agree", fun named_win/0},
        {"a keepalive tuning option without the keepalive is refused at construction",
            fun keepalive/0},
        {"a subscription set as an option is refused by a socket without subscriptions",
            fun subscription_refused/0},
        {"the library's own options are set by their own names", fun own_options/0}
    ]).

%% Each honoured socket row: a value of the kind it takes, the socket type
%% it means something for, and the options it needs beside it.
honoured_socket(<<"ZMQ_SNDHWM">>) -> {500, dealer, #{}};
honoured_socket(<<"ZMQ_RCVHWM">>) -> {500, dealer, #{}};
honoured_socket(<<"ZMQ_MAXMSGSIZE">>) -> {4096, dealer, #{}};
honoured_socket(<<"ZMQ_SNDTIMEO">>) -> {250, dealer, #{}};
honoured_socket(<<"ZMQ_RCVTIMEO">>) -> {250, dealer, #{}};
honoured_socket(<<"ZMQ_RECONNECT_IVL">>) -> {100, dealer, #{}};
honoured_socket(<<"ZMQ_RECONNECT_IVL_MAX">>) -> {1000, dealer, #{}};
honoured_socket(<<"ZMQ_HANDSHAKE_IVL">>) -> {5000, dealer, #{}};
honoured_socket(<<"ZMQ_CONNECT_TIMEOUT">>) -> {2000, dealer, #{}};
honoured_socket(<<"ZMQ_HEARTBEAT_IVL">>) -> {1000, dealer, #{}};
honoured_socket(<<"ZMQ_HEARTBEAT_TIMEOUT">>) -> {3000, dealer, #{'ZMQ_HEARTBEAT_IVL' => 1000}};
honoured_socket(<<"ZMQ_HEARTBEAT_TTL">>) -> {4000, dealer, #{'ZMQ_HEARTBEAT_IVL' => 1000}};
honoured_socket(<<"ZMQ_TCP_KEEPALIVE">>) -> {true, dealer, #{}};
honoured_socket(<<"ZMQ_TCP_KEEPALIVE_IDLE">>) -> {60, dealer, #{'ZMQ_TCP_KEEPALIVE' => true}};
honoured_socket(<<"ZMQ_TCP_KEEPALIVE_INTVL">>) -> {10, dealer, #{'ZMQ_TCP_KEEPALIVE' => true}};
honoured_socket(<<"ZMQ_TCP_KEEPALIVE_CNT">>) -> {5, dealer, #{'ZMQ_TCP_KEEPALIVE' => true}};
honoured_socket(<<"ZMQ_IMMEDIATE">>) -> {true, dealer, #{}};
honoured_socket(<<"ZMQ_BACKLOG">>) -> {42, dealer, #{}};
honoured_socket(<<"ZMQ_ROUTING_ID">>) -> {<<"worker-3">>, dealer, #{}};
honoured_socket(<<"ZMQ_IDENTITY">>) -> {<<"worker-3">>, dealer, #{}};
honoured_socket(<<"ZMQ_ROUTER_MANDATORY">>) -> {true, router, #{}};
honoured_socket(<<"ZMQ_ROUTER_HANDOVER">>) -> {true, router, #{}};
honoured_socket(<<"ZMQ_PROBE_ROUTER">>) -> {true, router, #{}};
honoured_socket(<<"ZMQ_REQ_CORRELATE">>) -> {true, req, #{}};
honoured_socket(<<"ZMQ_REQ_RELAXED">>) -> {false, req, #{}};
honoured_socket(<<"ZMQ_SUBSCRIBE">>) -> {<<"topic">>, sub, #{}};
honoured_socket(<<"ZMQ_UNSUBSCRIBE">>) -> {<<"topic">>, sub, #{'ZMQ_SUBSCRIBE' => <<"topic">>}};
honoured_socket(<<"ZMQ_XPUB_VERBOSE">>) -> {true, xpub, #{}};
honoured_socket(<<"ZMQ_XPUB_VERBOSER">>) -> {true, xpub, #{}};
honoured_socket(<<"ZMQ_XPUB_MANUAL">>) -> {true, xpub, #{}};
honoured_socket(<<"ZMQ_XPUB_WELCOME_MSG">>) -> {<<"hello">>, xpub, #{}};
honoured_socket(<<"ZMQ_PLAIN_SERVER">>) -> {true, dealer, #{}};
honoured_socket(<<"ZMQ_PLAIN_USERNAME">>) -> {<<"admin">>, dealer, #{'ZMQ_PLAIN_PASSWORD' => <<"s">>}};
honoured_socket(<<"ZMQ_PLAIN_PASSWORD">>) -> {<<"secret">>, dealer, #{'ZMQ_PLAIN_USERNAME' => <<"a">>}};
honoured_socket(<<"ZMQ_CURVE_SERVER">>) -> {true, dealer, #{'ZMQ_CURVE_SECRETKEY' => key($1)}};
honoured_socket(<<"ZMQ_CURVE_PUBLICKEY">>) -> {public(key($1)), dealer, curve_client()};
honoured_socket(<<"ZMQ_CURVE_SECRETKEY">>) -> {key($1), dealer, curve_client()};
honoured_socket(<<"ZMQ_CURVE_SERVERKEY">>) -> {key($2), dealer, curve_client()};
honoured_socket(<<"ZMQ_ZAP_DOMAIN">>) -> {<<"global">>, dealer, #{}};
honoured_socket(<<"ZMQ_ZAP_ENFORCE_DOMAIN">>) -> {true, dealer, #{'ZMQ_ZAP_DOMAIN' => <<"global">>}};
honoured_socket(Name) -> erlang:error({honoured_but_no_value_here, Name}).

key(Octet) -> binary:copy(<<Octet>>, 32).

public(Secret) ->
    {ok, Public} = weida_zmq:curve_secret_key_public_key(Secret),
    Public.

curve_client() ->
    #{
        'ZMQ_CURVE_PUBLICKEY' => public(key($1)),
        'ZMQ_CURVE_SECRETKEY' => key($1),
        'ZMQ_CURVE_SERVERKEY' => key($2)
    }.

honoured_context(<<"ZMQ_MAX_SOCKETS">>) -> 64;
honoured_context(<<"ZMQ_LINGER">>) -> 500;
honoured_context(Name) -> erlang:error({honoured_but_no_value_here, Name}).

%% The words of each reason in the library's refusals.
reason_words(no_transport) -> <<"no transport">>;
reason_words(draft_only) -> <<"draft only">>;
reason_words(zap_instead) -> <<"ZAP">>;
reason_words(runtime_instead) -> <<"weida-runtime">>;
reason_words(absent) -> <<"absent">>.

-define(FIVE_REASONS, [absent, draft_only, no_transport, runtime_instead, zap_instead]).

whole_table() ->
    Rows = weida_zmq:options(),
    ?assertEqual(98, length(Rows)),
    lists:foreach(
        fun(#{name := Name, scope := Scope, honoured := Honoured} = Row) ->
            ?assertEqual(Row, weida_zmq:option(Name)),
            ?assertEqual(Row, weida_zmq:option(binary_to_atom(Name))),
            ?assert(lists:member(Scope, [socket, context])),
            case Honoured of
                true ->
                    ?assert(is_binary(maps:get(binding, Row))),
                    ?assertMatch(#{reason := undefined, refusal := undefined}, Row);
                false ->
                    ?assert(lists:member(maps:get(reason, Row), ?FIVE_REASONS)),
                    ?assert(is_binary(maps:get(refusal, Row)))
            end
        end,
        Rows
    ),
    ?assertEqual(undefined, weida_zmq:option(<<"ZMQ_NOT_AN_OPTION">>)),
    % A read-only libzmq option is not in the table, because it is not set.
    ?assertEqual(undefined, weida_zmq:option('ZMQ_LAST_ENDPOINT')).

every_row() ->
    {ok, Context} = weida_zmq:context_new(),
    Seen = lists:foldl(
        fun(#{name := Name, scope := Scope, honoured := Honoured} = Row, Reasons) ->
            % ZMQ_LINGER's home here is the context, whatever libzmq's scope
            % for it is; the binding says so.
            ContextScope = Scope =:= context orelse Name =:= <<"ZMQ_LINGER">>,
            case {Honoured, ContextScope} of
                {true, true} ->
                    {ok, Made} = weida_zmq:context_owned(#{Name => honoured_context(Name)}),
                    weida_zmq:drop(Made),
                    Reasons;
                {true, false} ->
                    {Value, Type, Beside} = honoured_socket(Name),
                    case weida_zmq:socket_new(Context, Type, Beside#{Name => Value}) of
                        {ok, Socket} -> weida_zmq:drop(Socket);
                        Refused -> erlang:error({refused, Name, Refused})
                    end,
                    Reasons;
                {false, _} ->
                    {error, Failure} =
                        case ContextScope of
                            true -> weida_zmq:context_owned(#{Name => 1});
                            false -> weida_zmq:socket_new(Context, dealer, #{Name => 1})
                        end,
                    #{kind := 'EINVAL', message := Message} = Failure,
                    Reason = maps:get(reason, Row),
                    ?assertNotEqual(nomatch, binary:match(Message, Name)),
                    ?assertNotEqual(nomatch, binary:match(Message, reason_words(Reason))),
                    [Reason | Reasons]
            end
        end,
        [],
        weida_zmq:options()
    ),
    % One row of each refusal reason, which the walk has now covered.
    ?assertEqual(?FIVE_REASONS, lists:usort(Seen)),
    ?assertEqual(0, weida_zmq:context_socket_count(Context)),
    weida_zmq:drop(Context).

one_of_each() ->
    {ok, Context} = weida_zmq:context_new(),
    lists:foreach(
        fun({Name, Reason}) ->
            #{reason := Reason, scope := Scope} = weida_zmq:option(Name),
            {error, Failure} =
                case Scope of
                    socket -> weida_zmq:socket_new(Context, dealer, #{Name => 1});
                    context -> weida_zmq:context_owned(#{Name => 1})
                end,
            ?assertMatch(#{kind := 'EINVAL', zmq_errno := <<"EINVAL">>}, Failure),
            ?assertNotEqual(nomatch, binary:match(maps:get(message, Failure), atom_to_binary(Name)))
        end,
        [
            {'ZMQ_TOS', absent},
            {'ZMQ_WSS_TRUST_SYSTEM', no_transport},
            {'ZMQ_ROUTER_NOTIFY', draft_only},
            {'ZMQ_IPC_FILTER_UID', zap_instead},
            {'ZMQ_IO_THREADS', runtime_instead}
        ]
    ),
    weida_zmq:drop(Context).

default_changes() ->
    % 1. ZMQ_LINGER: libzmq's default is -1, infinite. Here it is finite, and
    % the row says so in the binding it names.
    #{honoured := true, binding := Linger} = weida_zmq:option('ZMQ_LINGER'),
    ?assertNotEqual(nomatch, binary:match(Linger, <<"finite">>)),
    ?assertNotEqual(nomatch, binary:match(Linger, <<"close_budget">>)),
    ?assertEqual(1000, ?WEIDA_ZMQ_DEFAULT_CLOSE_BUDGET_MS),
    {ok, Default} = weida_zmq:context_new(),
    ?assertEqual(?WEIDA_ZMQ_DEFAULT_CLOSE_BUDGET_MS, weida_zmq:context_close_budget_ms(Default)),
    % 2. ZMQ_MAXMSGSIZE: libzmq's default is -1, no limit. Here it is a
    % number.
    #{honoured := true, binding := MaxMsgSize} = weida_zmq:option('ZMQ_MAXMSGSIZE'),
    ?assertNotEqual(nomatch, binary:match(MaxMsgSize, <<"bounded by default">>)),
    ?assertEqual(1024 * 1024, ?WEIDA_ZMQ_DEFAULT_MAX_MESSAGE_SIZE),
    % And neither is a silence: both are given back through the table.
    {ok, Socket} = weida_zmq:socket_new(Default, dealer, #{'ZMQ_MAXMSGSIZE' => 8 * 1024 * 1024}),
    weida_zmq:drop(Socket),
    {ok, Patient} = weida_zmq:context_owned(#{'ZMQ_LINGER' => 30000}),
    ?assertEqual(30000, weida_zmq:context_close_budget_ms(Patient)),
    % libzmq's "wait forever" is the value this library refuses to have.
    {error, Forever} = weida_zmq:context_owned(#{'ZMQ_LINGER' => none}),
    ?assertMatch(#{kind := 'EINVAL'}, Forever),
    ?assertNotEqual(nomatch, binary:match(maps:get(message, Forever), <<"finite">>)),
    [weida_zmq:drop(C) || C <- [Default, Patient]].

wrong_scope() ->
    {ok, Context} = weida_zmq:context_new(),
    {error, OnSocket} = weida_zmq:socket_new(Context, dealer, #{'ZMQ_MAX_SOCKETS' => 10}),
    ?assertMatch(#{kind := 'EINVAL'}, OnSocket),
    ?assertNotEqual(nomatch, binary:match(maps:get(message, OnSocket), <<"context_owned">>)),
    {error, OnContext} = weida_zmq:context_owned(#{'ZMQ_SNDHWM' => 10}),
    ?assertMatch(#{kind := 'EINVAL'}, OnContext),
    ?assertNotEqual(nomatch, binary:match(maps:get(message, OnContext), <<"socket_new">>)),
    weida_zmq:drop(Context).

wrong_values() ->
    {ok, Context} = weida_zmq:context_new(),
    [
        ?assertMatch(
            {error, #{kind := 'EINVAL'}}, weida_zmq:socket_new(Context, dealer, Options), Options
        )
     || Options <- [
            #{'ZMQ_SNDHWM' => <<"many">>},
            #{'ZMQ_IMMEDIATE' => <<"yes">>},
            #{'ZMQ_IMMEDIATE' => 1},
            #{'ZMQ_RCVTIMEO' => -1},
            #{'ZMQ_RCVTIMEO' => 0.5},
            #{'ZMQ_ROUTING_ID' => <<>>},
            #{'ZMQ_CURVE_PUBLICKEY' => <<"too short">>},
            #{'ZMQ_NOT_AN_OPTION' => 1},
            #{<<"ZMQ_NOT_AN_OPTION">> => 1}
        ]
    ],
    % A key that is no name is the caller's mistake.
    ?assertError(badarg, weida_zmq:socket_new(Context, dealer, #{42 => 1})),
    ?assertEqual(0, weida_zmq:context_socket_count(Context)),
    weida_zmq:drop(Context).

named_win() ->
    {ok, Seven} = weida_zmq:context_owned(#{'ZMQ_MAX_SOCKETS' => 7}),
    ?assertEqual(7, weida_zmq:context_max_sockets(Seven)),
    % The named setting is written at the call too, and it wins.
    {ok, Nine} = weida_zmq:context_owned(#{'ZMQ_MAX_SOCKETS' => 7, max_sockets => 9}),
    ?assertEqual(9, weida_zmq:context_max_sockets(Nine)),
    [weida_zmq:drop(C) || C <- [Seven, Nine]].

keepalive() ->
    % libzmq ignores _IDLE, _INTVL and _CNT unless ZMQ_TCP_KEEPALIVE is 1;
    % this library refuses the combination where the socket is made.
    {ok, Context} = weida_zmq:context_new(),
    {error, Refused} = weida_zmq:socket_new(Context, pull, #{'ZMQ_TCP_KEEPALIVE_IDLE' => 60}),
    ?assertMatch(#{kind := 'EINVAL'}, Refused),
    ?assertNotEqual(nomatch, binary:match(maps:get(message, Refused), <<"ZMQ_TCP_KEEPALIVE">>)),
    {ok, Kept} = weida_zmq:socket_new(
        Context, pull, #{'ZMQ_TCP_KEEPALIVE_IDLE' => 60, 'ZMQ_TCP_KEEPALIVE' => true}
    ),
    weida_zmq:drop(Kept),
    % The sentinels are libzmq's: -1 and none leave it to the OS, 0 is off.
    [
        begin
            {ok, S} = weida_zmq:socket_new(Context, pull, #{'ZMQ_TCP_KEEPALIVE' => Value}),
            weida_zmq:drop(S)
        end
     || Value <- [none, -1, 0, false, 1, true]
    ],
    ?assertMatch(
        {error, #{kind := 'EINVAL'}}, weida_zmq:socket_new(Context, pull, #{'ZMQ_TCP_KEEPALIVE' => 2})
    ),
    weida_zmq:drop(Context).

subscription_refused() ->
    {ok, Context} = weida_zmq:context_new(),
    {error, Refused} = weida_zmq:socket_new(Context, push, #{'ZMQ_SUBSCRIBE' => <<"weather.">>}),
    ?assertMatch(#{kind := 'EINVAL'}, Refused),
    ?assertNotEqual(nomatch, binary:match(maps:get(message, Refused), <<"ZMQ_SUBSCRIBE">>)),
    % A subscribing type takes one prefix or a list of them.
    {ok, Sub} = weida_zmq:socket_new(Context, sub, #{'ZMQ_SUBSCRIBE' => [<<"a">>, <<"b">>]}),
    ?assertEqual({ok, [<<"a">>, <<"b">>]}, sorted(weida_zmq:subscriptions(Sub, infinity))),
    ?assertEqual(1, weida_zmq:context_socket_count(Context)),
    weida_zmq:drop(Context).

sorted({ok, List}) -> {ok, lists:sort(List)}.

own_options() ->
    % Ceilings libzmq does not have, so they have no ZMQ_ name.
    {ok, Context} = weida_zmq:context_new(),
    Ceilings = [
        max_message_frames,
        max_subscriptions,
        max_subscription_bytes,
        max_peers,
        max_resolved_addresses,
        outgoing_max_bytes,
        incoming_max_bytes
    ],
    [
        begin
            {ok, S} = weida_zmq:socket_new(Context, dealer, #{Name => 8}),
            weida_zmq:drop(S),
            ?assertMatch(
                {error, #{kind := 'EINVAL'}}, weida_zmq:socket_new(Context, dealer, #{Name => -1}), Name
            )
        end
     || Name <- Ceilings
    ],
    [
        begin
            {ok, S} = weida_zmq:socket_new(Context, sub, #{subscription_form => Form}),
            weida_zmq:drop(S)
        end
     || Form <- [legacy_message, commands]
    ],
    ?assertMatch(
        {error, #{kind := 'EINVAL'}}, weida_zmq:socket_new(Context, sub, #{subscription_form => 1})
    ),
    ?assertMatch(
        {error, #{kind := 'EINVAL'}},
        weida_zmq:socket_new(Context, router, #{router_bind_identity_to_user => 1})
    ),
    % A name neither libzmq's nor the library's.
    ?assertMatch(
        {error, #{kind := 'EINVAL'}}, weida_zmq:socket_new(Context, dealer, #{max_sockets => 1})
    ),
    % Binding routing ids to the ZAP user needs a socket that asks a
    % handler: the library refuses the combination where the socket is made.
    ?assertMatch(
        {error, #{kind := 'EINVAL'}},
        weida_zmq:socket_new(Context, router, #{router_bind_identity_to_user => true})
    ),
    {ok, Router} = weida_zmq:socket_new(
        Context, router, #{router_bind_identity_to_user => true, 'ZMQ_ZAP_DOMAIN' => <<"global">>}
    ),
    weida_zmq:drop(Router),
    weida_zmq:drop(Context).
