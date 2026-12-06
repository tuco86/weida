%% The values that cross the boundary without a connection: a header block
%% to publish, the subject helpers, the refusal kinds, the TLS terms as the
%% library judges them, and the constants. The Python package's
%% tests/unit/test_values.py and test_convert.py, the JVM package's
%% ValuesTest. The unit tier: no socket, no file.
-module(weida_nats_values_tests).

-include_lib("eunit/include/eunit.hrl").
-include_lib("weida_nats/include/weida_nats.hrl").

values_test_() ->
    weida_testing:tests([
        {"a list of pairs can repeat a name and keeps its order", fun pairs_in_order/0},
        {"a map is sent in its key order", fun map_order/0},
        {"a block is built from the pairs, its status and description", fun block_built/0},
        {"no headers, status or description is no block", fun no_block/0},
        {"other shapes are badarg, and a NUL is refused", fun other_shapes/0},
        {"matches follows the server's rule", fun matches/0},
        {"a publish subject has no wildcard and no empty token", fun publish_subject/0},
        {"a subscribe subject may have wildcards in their place", fun subscribe_subject/0},
        {"a queue group is a name", fun queue_group_name/0},
        {"every refusal kind of the header has an atom", fun refusal_kinds/0},
        {"anchors that are not PEM certificates are refused where the options are checked",
            fun bad_anchors/0},
        {"a server name that is neither a DNS name nor an address is refused", fun bad_server_name/0},
        {"verifying with no anchor is refused by the connect, not here", fun no_anchor/0},
        {"the constants are the header's", fun constants/0}
    ]).

block(Publish) -> weida_nats:publish_block(Publish).

pairs_in_order() ->
    Block = block(#{headers => [{<<"Link">>, <<"a">>}, {"Link", "b"}]}),
    ?assertEqual({[{<<"Link">>, <<"a">>}, {"Link", "b"}], -1, undefined}, Block),
    ?assertEqual(2, weida_nats_nif:headers_len(Block)).

map_order() ->
    ?assertEqual(
        {[{<<"Trace-Id">>, <<"abc">>}, {<<"X">>, <<"1">>}], -1, undefined},
        block(#{headers => #{<<"X">> => <<"1">>, <<"Trace-Id">> => <<"abc">>}})
    ).

block_built() ->
    Block = block(#{headers => [{<<"A">>, <<"1">>}], status => 404, description => <<"Not Found">>}),
    ?assertEqual({[{<<"A">>, <<"1">>}], 404, <<"Not Found">>}, Block),
    ?assertEqual(1, weida_nats_nif:headers_len(Block)),
    % A status alone is a block: NATS/1.0 503 carries no entries.
    ?assertEqual(0, weida_nats_nif:headers_len(block(#{status => 503}))).

no_block() ->
    ?assertEqual(undefined, block(#{})),
    ?assertEqual(undefined, block(#{reply_to => <<"r">>, payload => <<"p">>, headers => undefined})).

other_shapes() ->
    [
        ?assertError(badarg, block(P))
     || P <- [
            #{headers => 42},
            #{headers => [{<<"A">>}]},
            #{headers => [{<<"A">>, 1}]},
            #{status => -1},
            #{colour => blue},
            not_a_map
        ]
    ],
    ?assertError(badarg, weida_nats_nif:headers_len(block(#{headers => [{<<"a", 0, "b">>, <<"x">>}]}))),
    ?assertError(badarg, weida_nats_nif:headers_len(block(#{description => <<"a", 0>>}))).

matches() ->
    [
        ?assertEqual(Expected, weida_nats:subject_matches(Pattern, Subject), {Pattern, Subject})
     || {Pattern, Subject, Expected} <- [
            {<<"orders.*">>, <<"orders.created">>, true},
            {<<"orders.*">>, <<"orders.eu.created">>, false},
            {<<"orders.>">>, <<"orders.eu.created">>, true},
            {<<"orders.>">>, <<"orders">>, false},
            {<<"orders.created">>, <<"orders.created">>, true},
            {<<"orders.created">>, <<"orders.cancelled">>, false}
        ]
    ].

publish_subject() ->
    ?assertEqual(ok, weida_nats:check_publish_subject(<<"orders.created">>)),
    [
        ?assertMatch({error, #{kind := 'InvalidSubject', condition := _}}, weida_nats:check_publish_subject(Bad), Bad)
     || Bad <- [<<>>, <<"a..b">>, <<"orders.*">>, <<"orders.>.created">>]
    ].

subscribe_subject() ->
    [?assertEqual(ok, weida_nats:check_subscribe_subject(Good)) || Good <- [<<"orders.*">>, <<"orders.>">>, <<"*.created">>]],
    ?assertMatch({error, #{kind := 'InvalidSubject'}}, weida_nats:check_subscribe_subject(<<"orders.>.created">>)).

queue_group_name() ->
    ?assertEqual(ok, weida_nats:check_queue_group(<<"builders">>)),
    ?assertMatch({error, #{kind := 'InvalidSubject'}}, weida_nats:check_queue_group(<<>>)).

refusal_kinds() ->
    % The atoms of a refusal's `kind` (c_src/weida_nats_nif.c, refusal_value),
    % one per WEIDA_NATS_REFUSAL_* of the header.
    Kinds = lists:sort([
        binary_to_atom(string:lowercase(N))
     || {<<"WEIDA_NATS_REFUSAL_", N/binary>>, _} <- maps:to_list(weida_nats:constants())
    ]),
    ?assertEqual([invalid_subject, permission_violation, subscription_limit, unknown], Kinds),
    ?assertEqual(-1, weida_nats:constant(<<"REFUSAL_UNKNOWN">>)).

bad_anchors() ->
    [
        ?assertMatch(
            {error, #{kind := 'Configuration'}}, weida_nats:connection_options_validate(#{tls => #{ca => Bad}})
        )
     || Bad <- [
            <<"-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n">>,
            <<"-----BEGIN CERTIFICATE-----\n!!!!\n-----END CERTIFICATE-----\n">>
        ]
    ].

bad_server_name() ->
    ?assertMatch(
        {error, #{kind := 'Configuration'}},
        weida_nats:connection_options_validate(#{tls => #{verify => false, server_name => <<"not a name!">>}})
    ).

no_anchor() ->
    % The library builds the terms inside the connect op and refuses there
    % ('Configuration'); building them alone is legal.
    ?assertEqual(ok, weida_nats:connection_options_validate(#{tls => #{}})).

constants() ->
    ?assertEqual(?WEIDA_NATS_NO_RESPONDERS, weida_nats:constant(<<"NO_RESPONDERS_STATUS">>)),
    ?assertEqual(503, ?WEIDA_NATS_NO_RESPONDERS),
    ?assertEqual(?WEIDA_NATS_DEFAULT_PORT, weida_nats:constant('WEIDA_NATS_PORT')),
    ?assertEqual(4222, ?WEIDA_NATS_DEFAULT_PORT),
    ?assertEqual(?WEIDA_NATS_INBOX_PREFIX, weida_nats:inbox_prefix()),
    ?assertEqual(<<"_INBOX.">>, weida_nats:inbox_prefix()),
    ?assertEqual(120000, weida_nats:constant("DEFAULT_PING_INTERVAL_MS")),
    ?assertError(badarg, weida_nats:constant(<<"NO_SUCH_CONSTANT">>)),
    % Every #define WEIDA_NATS_* of weida_nats.h but its include guard.
    ?assertEqual(68, map_size(weida_nats:constants())).
