%% The values that cross the boundary, built and read back through the C
%% library in this process: a message encoded and decoded, a terminus
%% encoded and decoded, an outcome made and read. No socket is involved: the
%% library's builders are the ones a send uses, and a message's octets are
%% what a delivery's payload is. The Python package's
%% tests/unit/test_values.py, as the JVM package's ValuesTest. The unit
%% tier.
-module(weida_amqp_values_tests).

-include_lib("eunit/include/eunit.hrl").

values_test_() ->
    weida_testing:tests([
        {"bytes are one data section", fun bytes_are_data/0},
        {"a text body is an amqp-value string", fun text_body/0},
        {"a value body is any value", fun value_body/0},
        {"data sections keep their boundaries", fun data_sections/0},
        {"sequence sections are lists, each kept", fun sequence_sections/0},
        {"a body and a value are two bodies, and a message needs one", fun one_body/0},
        {"durable is a header, and the defaults send none", fun durable_header/0},
        {"every header field", fun every_header_field/0},
        {"every property", fun every_property/0},
        {"an identifier is one of four types", fun identifiers/0},
        {"application properties keep their types", fun application_properties/0},
        {"a property the section cannot hold is refused", fun property_refused/0},
        {"annotations and the footer are maps with symbol keys", fun annotations/0},
        {"a section that is not a map is refused", fun section_not_a_map/0},
        {"the bare message is the octets after the delivery annotations", fun bare_message/0},
        {"octets that are not a message are a decode failure", fun not_a_message/0},
        {"a source with everything set", fun source_everything/0},
        {"a dynamic target", fun dynamic_target/0},
        {"what is not set reads as the library's default", fun terminus_defaults/0},
        {"a name outside the set is refused with the names", fun terminus_names/0},
        {"the four outcomes answer their two questions", fun four_outcomes/0},
        {"a rejection carries its reason", fun rejection/0},
        {"a modification's flags are tri-state", fun modification_flags/0},
        {"a modification carries annotations", fun modification_annotations/0},
        {"received is not an outcome", fun received/0},
        {"a misspelled name is refused, not defaulted", fun misspelled/0}
    ]).

sections(Message) ->
    {ok, Octets} = weida_amqp:message_encode(Message),
    {ok, Sections} = weida_amqp:message_decode(Octets),
    Sections.

bytes_are_data() ->
    Read = sections(<<"an order">>),
    ?assertMatch(
        #{
            body := <<"an order">>,
            body_kind := data,
            header := undefined,
            properties := undefined,
            application_properties := undefined
        },
        Read
    ),
    ?assertEqual(Read, sections(#{body => [<<"an ">>, "order"]}), "iodata is its bytes").

text_body() ->
    ?assertMatch(#{body := <<"an order">>, body_kind := value}, sections(#{body => <<"an order">>, text => true})).

value_body() ->
    Value = #{<<"a">> => [1, 2.5, null], <<"b">> => {binary, <<"x">>}},
    ?assertMatch(#{body := Value, body_kind := value, body_sections := [Value]}, sections(#{value => Value})).

data_sections() ->
    % Part 3 section 3.2: the boundaries between data sections are part of
    % the message; `body` joins them, `body_sections` keeps them.
    ?assertMatch(
        #{body_kind := data, body := <<"abc">>, body_sections := [<<"a">>, <<"bc">>, <<>>]},
        sections(#{data => [<<"a">>, [<<"b">>, "c"], <<>>]})
    ),
    ?assertMatch(#{body_sections := [<<"one">>]}, sections(<<"one">>), "a body is one data section"),
    ?assertMatch({ok, _}, weida_amqp:message_encode(#{data => []}), "no section: the empty message"),
    ?assertError(badarg, weida_amqp:message_encode(#{data => <<"not a list">>})),
    ?assertError(badarg, weida_amqp:message_encode(#{data => [an_atom]})).

sequence_sections() ->
    Sections = [[1, <<"two">>, {symbol, <<"three">>}], [], [#{<<"k">> => null}]],
    ?assertMatch(
        #{body_kind := sequence, body := Sections, body_sections := Sections}, sections(#{sequence => Sections})
    ),
    ?assertError(badarg, weida_amqp:message_encode(#{sequence => [<<"not a list">>]})),
    ?assertError(badarg, weida_amqp:message_encode(#{sequence => [[self()]]})).

one_body() ->
    [
        ?assertError(badarg, weida_amqp:message_encode(Two))
     || Two <- [
            #{body => <<"x">>, value => 1},
            #{body => <<"x">>, data => [<<"y">>]},
            #{data => [<<"x">>], sequence => [[1]]},
            #{value => 1, sequence => [[1]]},
            #{data => [<<"x">>], text => true},
            #{sequence => [[1]], text => true}
        ]
    ],
    ?assertError(badarg, weida_amqp:message_encode(#{value => 1, text => true})),
    ?assertError(badarg, weida_amqp:message_encode(#{subject => <<"no body">>})),
    ?assertError(badarg, weida_amqp:message_encode(42)).

durable_header() ->
    #{header := Header} = sections(#{body => <<"x">>, durable => true}),
    ?assertMatch(#{durable := true, priority := 4, ttl_ms := undefined}, Header, "the specification's default"),
    ?assertMatch(#{header := undefined}, sections(#{body => <<"x">>, durable => false})).

every_header_field() ->
    ?assertEqual(
        #{durable => false, priority => 7, ttl_ms => 1500, first_acquirer => true, delivery_count => 2},
        maps:get(
            header,
            sections(#{body => <<"x">>, priority => 7, ttl_ms => 1500, first_acquirer => true, delivery_count => 2})
        )
    ),
    ?assertError(badarg, weida_amqp:message_encode(#{body => <<"x">>, priority => 256})),
    ?assertError(badarg, weida_amqp:message_encode(#{body => <<"x">>, ttl_ms => -1})).

every_property() ->
    Properties = #{
        message_id => <<"m-1">>,
        correlation_id => 7,
        user_id => <<"guest">>,
        to => <<"/queues/in">>,
        subject => <<"order">>,
        reply_to => <<"/queues/out">>,
        content_type => <<"text/plain">>,
        content_encoding => <<"gzip">>,
        group_id => <<"g">>,
        reply_to_group_id => <<"rg">>,
        group_sequence => 3,
        absolute_expiry_time => 2000,
        creation_time => 1000
    },
    Read = maps:get(properties, sections(Properties#{body => <<"x">>})),
    ?assertEqual(Properties, maps:with(maps:keys(Properties), Read)),
    ?assertEqual([], [K || K := V <- maps:without(maps:keys(Properties), Read), V =/= undefined]).

identifiers() ->
    Uuid = <<16#1234:128>>,
    [
        ?assertEqual(Read, maps:get(message_id, maps:get(properties, sections(#{body => <<>>, message_id => Given}))))
     || {Given, Read} <- [
            {<<"s">>, <<"s">>},
            {5, 5},
            {{binary, <<"b">>}, {binary, <<"b">>}},
            {{uuid, Uuid}, {uuid, Uuid}}
        ]
    ],
    ?assertError(badarg, weida_amqp:message_encode(#{body => <<>>, message_id => 1.5})),
    ?assertError(badarg, weida_amqp:message_encode(#{body => <<>>, correlation_id => true})),
    ?assertError(badarg, weida_amqp:message_encode(#{body => <<>>, correlation_id => -1})),
    ?assertError(badarg, weida_amqp:message_encode(#{body => <<>>, correlation_id => {uuid, <<1>>}})).

application_properties() ->
    Properties = #{
        <<"none">> => null,
        <<"flag">> => true,
        <<"count">> => -3,
        <<"big">> => (1 bsl 64) - 1,
        <<"ratio">> => 0.5,
        <<"text">> => <<"t">>,
        <<"sym">> => {symbol, <<"s">>},
        <<"bytes">> => {binary, <<"b">>},
        <<"id">> => {uuid, <<9:128>>}
    },
    ?assertEqual(
        Properties, maps:get(application_properties, sections(#{body => <<>>, application_properties => Properties}))
    ),
    % A list keeps the order a caller gave on the wire.
    ?assertEqual(
        #{<<"b">> => 2, <<"a">> => 1},
        maps:get(application_properties, sections(#{body => <<>>, application_properties => [{<<"b">>, 2}, {<<"a">>, 1}]}))
    ).

property_refused() ->
    % Part 3 section 3.2.5: simple values only; the library refuses.
    ?assertMatch(
        {error, #{kind := 'Configuration'}},
        weida_amqp:message_encode(#{body => <<>>, application_properties => #{<<"k">> => [1]}})
    ),
    ?assertError(badarg, weida_amqp:message_encode(#{body => <<>>, application_properties => #{1 => 1}})),
    ?assertError(badarg, weida_amqp:message_encode(#{body => <<>>, application_properties => [only_a_key]})).

annotations() ->
    Read = sections(#{
        body => <<>>,
        message_annotations => #{<<"x-opt-a">> => 1},
        delivery_annotations => #{<<"x-opt-b">> => <<"two">>},
        footer => #{<<"x-opt-c">> => {binary, <<"sig">>}}
    }),
    ?assertMatch(
        #{
            message_annotations := #{<<"x-opt-a">> := 1},
            delivery_annotations := #{<<"x-opt-b">> := <<"two">>},
            footer := #{<<"x-opt-c">> := {binary, <<"sig">>}}
        },
        Read
    ),
    {ok, Octets} = weida_amqp:message_encode(#{body => <<>>, message_annotations => #{<<"x-opt-a">> => 1}}),
    ?assertNotEqual(nomatch, binary:match(Octets, <<16#A3, 7, "x-opt-a">>), "the keys are symbols on the wire").

section_not_a_map() ->
    ?assertError(badarg, weida_amqp:message_encode(#{body => <<>>, footer => [1]})),
    ?assertError(badarg, weida_amqp:message_encode(#{body => <<>>, message_annotations => <<"x">>})).

bare_message() ->
    {ok, Octets} = weida_amqp:message_encode(#{
        body => <<"signed">>, durable => true, delivery_annotations => #{<<"x-hop">> => 1}, subject => <<"s">>
    }),
    #{bare_message := Bare} = sections_of(Octets),
    ?assertEqual(Bare, binary:part(Octets, byte_size(Octets) - byte_size(Bare), byte_size(Bare))),
    ?assertMatch(<<0, 16#53, 16#73, _/binary>>, Bare, "it starts at the properties").

sections_of(Octets) ->
    {ok, Sections} = weida_amqp:message_decode(Octets),
    Sections.

not_a_message() ->
    ?assertMatch({error, #{kind := 'Decode', code := decode}}, weida_amqp:message_decode(<<0, 16#53, 16#99, 1>>)).

source_everything() ->
    Selector = {described, {symbol, <<"apache.org:selector-filter:string">>}, <<"color = 'red'">>},
    Released = {described, {symbol, <<"amqp:released:list">>}, []},
    {ok, Octets} = weida_amqp:source_encode(#{
        address => <<"/queues/in">>,
        durable => unsettled_state,
        expiry_policy => never,
        timeout => 60,
        distribution_mode => copy,
        filter => #{<<"selector">> => Selector},
        default_outcome => Released,
        outcomes => [<<"amqp:accepted:list">>, <<"amqp:released:list">>],
        capabilities => [<<"queue">>]
    }),
    {ok, Back} = weida_amqp:source_decode(Octets),
    ?assertMatch(
        #{
            address := <<"/queues/in">>,
            durable := unsettled_state,
            expiry_policy := never,
            timeout := 60,
            distribution_mode := copy,
            filter := #{<<"selector">> := Selector},
            default_outcome := Released,
            outcomes := [<<"amqp:accepted:list">>, <<"amqp:released:list">>],
            capabilities := [<<"queue">>],
            dynamic := false
        },
        Back
    ).

dynamic_target() ->
    {ok, Octets} = weida_amqp:target_encode(#{
        dynamic => true, dynamic_node_properties => #{<<"lifetime-policy">> => 1}, capabilities => [<<"temporary-queue">>]
    }),
    {ok, Back} = weida_amqp:target_decode(Octets),
    ?assertMatch(
        #{
            dynamic := true,
            address := undefined,
            dynamic_node_properties := #{<<"lifetime-policy">> := 1},
            capabilities := [<<"temporary-queue">>]
        },
        Back
    ).

terminus_defaults() ->
    {ok, Octets} = weida_amqp:source_encode(#{address => <<"q">>}),
    {ok, Back} = weida_amqp:source_decode(Octets),
    ?assertMatch(
        #{durable := none, expiry_policy := session_end, distribution_mode := undefined, filter := undefined}, Back
    ).

terminus_names() ->
    [
        begin
            {error, Failure} = Refused,
            ?assertMatch(#{kind := 'Configuration'}, Failure),
            ?assertNotEqual(nomatch, binary:match(maps:get(message, Failure), <<"the names are">>))
        end
     || Refused <- [
            weida_amqp:source_encode(#{address => <<"q">>, durable => forever}),
            weida_amqp:target_encode(#{address => <<"q">>, expiry_policy => whenever}),
            weida_amqp:source_encode(#{address => <<"q">>, distribution_mode => split})
        ]
    ],
    ?assertError(badarg, weida_amqp:target_encode(#{address => <<"q">>, distribution_mode => copy})),
    ?assertError(badarg, weida_amqp:source_encode(#{address => <<"q">>, timeout => -1})).

outcome(Disposition) ->
    {ok, Outcome} = weida_amqp:outcome_new(Disposition),
    Outcome.

four_outcomes() ->
    [
        ?assertMatch(
            #{name := Name, may_be_redelivered := Redelivered, increments_delivery_count := Counts},
            outcome(Name)
        )
     || {Name, Redelivered, Counts} <- [
            {accepted, false, false},
            {rejected, false, true},
            {released, true, false},
            {modified, true, false}
        ]
    ].

rejection() ->
    ?assertEqual(
        #{condition => <<"amqp:not-allowed">>, description => <<"no">>},
        maps:get(error, outcome(#{name => rejected, condition => <<"amqp:not-allowed">>, description => <<"no">>}))
    ),
    ?assertEqual(
        #{condition => <<"amqp:not-allowed">>, description => undefined},
        maps:get(error, outcome(#{name => rejected, condition => <<"amqp:not-allowed">>}))
    ),
    ?assertEqual(undefined, maps:get(error, outcome(rejected))).

modification_flags() ->
    ?assertMatch(#{delivery_failed := undefined, undeliverable_here := undefined}, outcome(modified)),
    ?assertMatch(
        #{delivery_failed := true, undeliverable_here := false, increments_delivery_count := true},
        outcome(#{name => modified, delivery_failed => true, undeliverable_here => false}),
        "a failed delivery counts against a redelivery limit"
    ),
    ?assertError(badarg, weida_amqp:outcome_new(#{name => modified, delivery_failed => perhaps})).

modification_annotations() ->
    ?assertMatch(
        #{message_annotations := #{<<"x-opt">> := 1}},
        outcome(#{name => modified, message_annotations => #{<<"x-opt">> => 1}})
    ).

received() ->
    {error, Failure} = weida_amqp:outcome_new(received),
    ?assertMatch(#{kind := 'Configuration'}, Failure),
    ?assertNotEqual(nomatch, binary:match(maps:get(message, Failure), <<"non-terminal">>)).

misspelled() ->
    {error, Failure} = weida_amqp:outcome_new(acccepted),
    ?assertMatch(#{kind := 'Configuration'}, Failure),
    ?assertNotEqual(nomatch, binary:match(maps:get(message, Failure), <<"accepted, rejected, released, modified">>)),
    ?assertError(badarg, weida_amqp:outcome_new(#{name => accepted, colour => blue})).
