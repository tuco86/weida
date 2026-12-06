%% What a connect and an attach refuse where they are configured, before any
%% socket is opened: every value of the options is checked by the library or
%% by this package, and the refusal names it; and what the options read back
%% as. The Python package's tests/unit/test_options.py and test_convert.py,
%% as the JVM package's OptionsTest. The unit tier: a connect to port 1 is
%% refused before it opens a socket.
-module(weida_amqp_options_tests).

-include_lib("eunit/include/eunit.hrl").

-include("weida_amqp.hrl").

options_test_() ->
    weida_testing:tests([
        {"a frame size below the minimum names it", fun frame_size/0},
        {"two SASL mechanisms are refused", fun two_mechanisms/0},
        {"PLAIN needs both a username and a password", fun plain_needs_both/0},
        {"a duration the clock cannot express is badarg", fun durations/0},
        {"the types are held", fun types/0},
        {"a TLS mode outside the set names the set", fun tls_mode_names/0},
        {"a mode without terms is refused", fun mode_without_terms/0},
        {"the defaults are the library's", fun defaults/0},
        {"the options read back, the password never", fun read_back/0},
        {"an idle time-out of zero is none", fun idle_zero/0},
        {"the session options read back, the defaults the library's", fun session_options/0},
        {"the link defaults are valid for both roles", fun link_defaults/0},
        {"a role outside the set is refused", fun role/0},
        {"a settle mode outside the set is refused with the names", fun settle_mode_names/0},
        {"every settle mode is accepted", fun every_settle_mode/0},
        {"the terminus of this end is not named twice", fun terminus_twice/0},
        {"a terminus of the wrong shape is badarg", fun terminus_shape/0},
        {"a whole terminus and the other end's", fun whole_terminus/0},
        {"the address goes in the terminus of the role", fun address_terminus/0},
        {"a message field is held to its type", fun message_fields/0}
    ]).

%% The refusal of a connect with Options, at the step that builds them.
refused(Options) ->
    {error, Failure} = weida_amqp:connect("127.0.0.1", 1, Options, infinity),
    ?assertMatch(#{kind := 'Configuration', code := configuration}, Failure),
    maps:get(message, Failure).

says(Text, Message) ->
    ?assertNotEqual(nomatch, binary:match(Message, Text), Message).

frame_size() ->
    % 511 is below the 512 both peers MUST accept.
    says(<<"MIN-MAX-FRAME-SIZE">>, refused(#{max_frame_size => 511})).

two_mechanisms() ->
    [
        says(<<"two different mechanisms">>, refused(Options))
     || Options <- [
            #{sasl_anonymous => true, sasl_user => <<"x">>},
            #{sasl_anonymous => true, sasl_external => true},
            #{sasl_external => <<"a">>, sasl_user => <<"x">>, sasl_password => <<"y">>}
        ]
    ].

plain_needs_both() ->
    says(<<"PLAIN needs both">>, refused(#{sasl_user => <<"x">>})),
    says(<<"PLAIN needs both">>, refused(#{sasl_password => <<"y">>})).

durations() ->
    [
        ?assertError(badarg, weida_amqp:connect("127.0.0.1", 1, #{Key => Bad}, infinity))
     || Key <- [handshake_timeout_ms, idle_time_out_ms, close_budget_ms, write_timeout_ms],
        Bad <- [-1, 1.5, 1 bsl 64, true]
    ],
    ?assertError(badarg, weida_amqp:connect("127.0.0.1", 1, #{}, -1)),
    ?assertError(badarg, weida_amqp:connect("127.0.0.1", 1, #{}, 1.5)).

types() ->
    [
        ?assertError(badarg, weida_amqp:connection_options_validate(Options))
     || Options <- [
            #{max_frame_size => <<"512">>},
            #{channel_max => 1 bsl 16},
            #{container_id => 42},
            #{container_id => <<"a", 0, "b">>},
            #{sasl_anonymous => yes},
            #{offered_capabilities => <<"one">>},
            #{offered_capabilities => [1]},
            #{worker_threads => 2},
            #{unknown => 1}
        ]
    ],
    ?assertError(badarg, weida_amqp:connect("127.0.0.1", 1, #{worker_threads => 0}, infinity)),
    ?assertError(badarg, weida_amqp:connect("127.0.0.1", 1, not_a_map, infinity)).

tls_mode_names() ->
    says(<<"layered">>, refused(#{tls => #{verify => false}, tls_mode => starttls})).

mode_without_terms() ->
    says(<<"TLS">>, refused(#{tls_mode => direct})).

defaults() ->
    C = fun weida_amqp:constant/1,
    ?assertEqual(?WEIDA_AMQP_PORT, C('PORT')),
    ?assertEqual(5672, ?WEIDA_AMQP_PORT),
    ?assertEqual(?WEIDA_AMQP_SECURE_PORT, C('SECURE_PORT')),
    ?assertEqual(5671, ?WEIDA_AMQP_SECURE_PORT),
    ?assertEqual(?WEIDA_AMQP_DEFAULT_MAX_FRAME_SIZE, C('DEFAULT_MAX_FRAME_SIZE')),
    ?assertEqual(131072, ?WEIDA_AMQP_DEFAULT_MAX_FRAME_SIZE),
    ?assertEqual(?WEIDA_AMQP_DEFAULT_IDLE_TIME_OUT_MS, C('DEFAULT_IDLE_TIME_OUT_MS')),
    ?assertEqual(?WEIDA_AMQP_DEFAULT_CHANNEL_MAX, C(<<"WEIDA_AMQP_DEFAULT_CHANNEL_MAX">>)),
    ?assertEqual(?WEIDA_AMQP_DEFAULT_HANDSHAKE_TIMEOUT_MS, C("DEFAULT_HANDSHAKE_TIMEOUT_MS")),
    ?assertEqual(?WEIDA_AMQP_DEFAULT_WINDOW, C('DEFAULT_WINDOW')),
    ?assertEqual(?WEIDA_AMQP_DEFAULT_HANDLE_MAX, C('DEFAULT_HANDLE_MAX')),
    {ok, Defaults} = weida_amqp:connection_options_validate(#{}),
    ?assertMatch(
        #{
            container_id := <<"weida-amqp-beam">>,
            max_frame_size := ?WEIDA_AMQP_DEFAULT_MAX_FRAME_SIZE,
            idle_time_out_ms := ?WEIDA_AMQP_DEFAULT_IDLE_TIME_OUT_MS,
            channel_max := ?WEIDA_AMQP_DEFAULT_CHANNEL_MAX,
            handshake_timeout_ms := ?WEIDA_AMQP_DEFAULT_HANDSHAKE_TIMEOUT_MS,
            has_tls := false,
            sasl_mechanism := undefined
        },
        Defaults
    ).

read_back() ->
    {ok, Read} = weida_amqp:connection_options_validate(#{
        container_id => <<"c">>,
        hostname => <<"vhost">>,
        max_frame_size => 4096,
        channel_max => 7,
        sasl_user => <<"guest">>,
        sasl_password => <<"s3cret">>,
        handshake_timeout_ms => 2500,
        offered_capabilities => [<<"a">>],
        desired_capabilities => [<<"b">>, "c"],
        tls => #{verify => false},
        tls_mode => layered,
        tls_server_name => <<"broker">>
    }),
    ?assertMatch(
        #{
            container_id := <<"c">>,
            hostname := <<"vhost">>,
            max_frame_size := 4096,
            channel_max := 7,
            sasl_mechanism := <<"PLAIN">>,
            sasl_username := <<"guest">>,
            handshake_timeout_ms := 2500,
            offered_capabilities := [<<"a">>],
            desired_capabilities := [<<"b">>, <<"c">>],
            has_tls := true,
            tls_mode := layered,
            tls_server_name := <<"broker">>
        },
        Read
    ),
    ?assertNot(lists:member(<<"s3cret">>, maps:values(Read)), "the password is never handed back"),
    {ok, Direct} = weida_amqp:connection_options_validate(#{tls => #{verify => false}}),
    ?assertMatch(#{has_tls := true, tls_mode := direct}, Direct, "terms alone are amqps").

idle_zero() ->
    {ok, Read} = weida_amqp:connection_options_validate(#{idle_time_out_ms => 0}),
    ?assertNotEqual(?WEIDA_AMQP_DEFAULT_IDLE_TIME_OUT_MS, maps:get(idle_time_out_ms, Read)),
    ?assertEqual(undefined, maps:get(idle_time_out_ms, Read)).

session_options() ->
    ?assertEqual(
        {ok, #{
            incoming_window => ?WEIDA_AMQP_DEFAULT_WINDOW,
            outgoing_window => ?WEIDA_AMQP_DEFAULT_WINDOW,
            handle_max => ?WEIDA_AMQP_DEFAULT_HANDLE_MAX,
            offered_capabilities => [],
            desired_capabilities => []
        }},
        weida_amqp:session_options_new(#{})
    ),
    ?assertEqual(
        {ok, #{
            incoming_window => 7,
            outgoing_window => 9,
            handle_max => 3,
            offered_capabilities => [<<"a">>],
            desired_capabilities => [<<"b">>, <<"c">>]
        }},
        weida_amqp:session_options_new(#{
            incoming_window => 7,
            outgoing_window => 9,
            handle_max => 3,
            offered_capabilities => [<<"a">>],
            desired_capabilities => [<<"b">>, "c"]
        })
    ),
    ?assertError(badarg, weida_amqp:session_options_new(#{incoming_window => -1})),
    ?assertError(badarg, weida_amqp:session_options_new(#{handle_max => 1 bsl 32})),
    ?assertError(badarg, weida_amqp:session_options_new(#{colour => blue})).

link(Role, Address, Options) ->
    weida_amqp:link_options_validate(<<"orders">>, Role, Address, Options).

link_defaults() ->
    ?assertMatch(
        {ok, #{
            name := <<"orders">>,
            role := sender,
            snd_settle_mode := mixed,
            rcv_settle_mode := first,
            target := #{address := <<"/queues/orders">>}
        }},
        link(sender, <<"/queues/orders">>, #{})
    ),
    ?assertMatch(
        {ok, #{role := receiver, source := #{address := <<"/queues/orders">>}}},
        link(receiver, <<"/queues/orders">>, #{})
    ).

role() ->
    {error, Failure} = link(both, <<"q">>, #{}),
    ?assertMatch(#{kind := 'Configuration'}, Failure),
    says(<<"sender, receiver">>, maps:get(message, Failure)).

settle_mode_names() ->
    {error, Snd} = link(sender, <<"q">>, #{snd_settle_mode => sometimes}),
    says(<<"unsettled, settled, mixed">>, maps:get(message, Snd)),
    {error, Rcv} = link(sender, <<"q">>, #{rcv_settle_mode => third}),
    says(<<"first, second">>, maps:get(message, Rcv)).

every_settle_mode() ->
    [
        ?assertMatch({ok, #{snd_settle_mode := Mode}}, link(sender, <<"q">>, #{snd_settle_mode => Mode}))
     || Mode <- [unsettled, settled, mixed]
    ],
    [
        ?assertMatch({ok, #{rcv_settle_mode := Mode}}, link(sender, <<"q">>, #{rcv_settle_mode => Mode}))
     || Mode <- [first, second]
    ].

terminus_twice() ->
    ?assertError(badarg, link(sender, <<"q">>, #{target => #{address => <<"x">>}})),
    ?assertError(badarg, link(receiver, undefined, #{dynamic => true, source => #{address => <<"x">>}})).

terminus_shape() ->
    ?assertError(badarg, link(sender, undefined, #{source => <<"q">>})),
    ?assertError(badarg, link(sender, undefined, #{target => <<"q">>})),
    ?assertError(badarg, link(sender, undefined, #{target => #{filter => #{}}})).

whole_terminus() ->
    ?assertMatch(
        {ok, #{target := #{address := <<"q">>, durable := configuration}, source := #{address := <<"other">>}}},
        link(
            sender,
            undefined,
            #{target => #{address => <<"q">>, durable => configuration}, source => #{address => <<"other">>}}
        )
    ),
    ?assertMatch(
        {ok, #{source := #{dynamic := true, address := undefined}}},
        link(receiver, undefined, #{source => #{dynamic => true}})
    ),
    ?assertMatch(
        {ok, #{source := #{dynamic := true, address := undefined}}},
        link(receiver, undefined, #{dynamic => true})
    ).

address_terminus() ->
    {ok, Sender} = link(sender, <<"to-here">>, #{}),
    ?assertNotMatch(#{source := #{address := <<"to-here">>}}, Sender),
    {ok, Receiver} = link(receiver, <<"from-here">>, #{}),
    ?assertNotMatch(#{target := #{address := <<"from-here">>}}, Receiver).

message_fields() ->
    % A send checks its message before anything starts; message_encode/1
    % builds it the same way.
    [
        ?assertError(badarg, weida_amqp:message_encode(Message))
     || Message <- [
            #{body => <<>>, ttl_ms => true},
            #{body => <<>>, ttl_ms => 1.5},
            #{body => <<>>, durable => 1},
            #{body => <<>>, subject => <<"a", 0, "b">>},
            #{body => <<>>, creation_time => 1.0},
            #{body => <<>>, group_sequence => 1 bsl 32},
            #{body => 42},
            #{body => <<>>, colour => blue}
        ]
    ],
    ?assertMatch({ok, <<_/binary>>}, weida_amqp:message_encode(#{body => <<>>})),
    ?assertMatch({ok, #{body := <<"text">>}}, sections(#{body => "text", text => true}), "text is chardata").

sections(Message) ->
    {ok, Octets} = weida_amqp:message_encode(Message),
    weida_amqp:message_decode(Octets).
