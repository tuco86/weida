%% The small AMQP codec of the values the library carries encoded
%% (weida_amqp_value): exact encodings, a round trip of every shape, the
%% compact encodings a peer sends, and what a term the codec cannot spell
%% does. The Python package's tests/unit/test_amqp_value.py, with the
%% JavaScript and JVM packages' additions (a uuid, a map of integer keys, a
%% ulong past the longs). The unit tier.
-module(weida_amqp_value_tests).

-include_lib("eunit/include/eunit.hrl").

value_test_() ->
    weida_testing:tests([
        {"the scalars encode as the specification has them", fun scalars/0},
        {"a long string takes the four octet length", fun long_string/0},
        {"a map of annotations has symbol keys", fun annotation_keys/0},
        {"a value survives a round trip", fun round_trips/0},
        {"the compact encodings a peer sends are read", fun compact/0},
        {"an array is a list", fun arrays/0},
        {"a symbol key reads as its text, unless two keys would read alike", fun symbol_keys/0},
        {"octets that are not one value are refused", fun not_one_value/0},
        {"what has no encoding is refused", fun no_encoding/0},
        {"a symbol is ASCII and a uuid is sixteen octets", fun symbol_and_uuid/0},
        {"a string is UTF-8", fun utf8/0}
    ]).

enc(Value) -> weida_amqp_value:encode(Value).
dec(Octets) -> weida_amqp_value:decode(Octets).

scalars() ->
    ?assertEqual(<<16#40>>, enc(null)),
    ?assertEqual(<<16#41>>, enc(true)),
    ?assertEqual(<<16#42>>, enc(false)),
    ?assertEqual(<<16#81, -2:64/signed>>, enc(-2)),
    ?assertEqual(<<16#80, (1 bsl 63):64>>, enc(1 bsl 63), "above the longs: a ulong"),
    ?assertEqual(<<16#82, 1.5:64/float>>, enc(1.5)),
    ?assertEqual(<<16#A1, 1, "a">>, enc(<<"a">>)),
    ?assertEqual(<<16#A3, 1, "a">>, enc({symbol, <<"a">>})),
    ?assertEqual(<<16#A0, 2, "ab">>, enc({binary, <<"ab">>})),
    ?assertEqual(<<16#98, 0:120, 1>>, enc({uuid, <<0:120, 1>>})),
    ?assertEqual(<<16#45>>, enc([])).

long_string() ->
    Text = binary:copy(<<"x">>, 300),
    ?assertEqual(<<16#B1, 300:32, Text/binary>>, enc(Text)),
    ?assertEqual(Text, dec(enc(Text))).

annotation_keys() ->
    % A binary key is a symbol in an annotation-like section, a string
    % elsewhere.
    Annotations = weida_amqp_value:encode(#{<<"x-opt">> => 1}, true),
    ?assertMatch(<<16#D1, _/binary>>, Annotations),
    ?assertNotEqual(nomatch, binary:match(Annotations, <<16#A3, 5, "x-opt">>)),
    ?assertNotEqual(nomatch, binary:match(enc(#{<<"x-opt">> => 1}), <<16#A1, 5, "x-opt">>)).

round_trips() ->
    [
        ?assertEqual(Value, dec(weida_amqp_value:encode(Value, true)), Value)
     || Value <- [
            null,
            true,
            false,
            0,
            -(1 bsl 63),
            (1 bsl 64) - 1,
            3.25,
            <<"text">>,
            <<"ünïcode"/utf8>>,
            {symbol, <<"sym">>},
            {binary, <<0, 255>>},
            {uuid, <<16#12345678123456781234567812345678:128>>},
            [1, <<"two">>, [3.0, null]],
            #{<<"a">> => 1, <<"b">> => [true]},
            #{<<"k">> => {described, {symbol, <<"d">>}, [1, 2]}},
            #{1 => <<"one">>, 2 => <<"two">>},
            {described, 7, <<"x">>}
        ]
    ].

compact() ->
    ?assertEqual(0, dec(<<16#43>>)),
    ?assertEqual(0, dec(<<16#44>>)),
    ?assertEqual(5, dec(<<16#52, 5>>)),
    ?assertEqual(-2, dec(<<16#55, 16#FE>>)),
    ?assertEqual(true, dec(<<16#56, 1>>)),
    ?assertEqual(16#24, dec(<<16#53, 16#24>>)),
    ?assertEqual([7], dec(<<16#C0, 3, 1, 16#52, 7>>)),
    ?assertEqual(#{1 => 2}, dec(<<16#C1, 5, 2, 16#52, 1, 16#52, 2>>)),
    ?assertEqual(1700000000000, dec(<<16#83, 1700000000000:64/signed>>), "a timestamp is its milliseconds"),
    ?assertEqual(<<"☺"/utf8>>, dec(<<16#73, 16#263A:32>>), "a char is its one-character text"),
    ?assertEqual(1.5, dec(<<16#72, 1.5:32/float>>)),
    ?assertEqual({binary, <<1, 2, 3, 4>>}, dec(<<16#74, 1, 2, 3, 4>>), "a decimal is its octets").

arrays() ->
    % array8 of three smalluints: size 5 (count, constructor, three elements).
    ?assertEqual([1, 2, 3], dec(<<16#E0, 5, 3, 16#52, 1, 2, 3>>)),
    ?assertEqual(
        [{symbol, <<"a">>}, {symbol, <<"bc">>}],
        dec(<<16#E0, 7, 2, 16#A3, 1, "a", 2, "bc">>)
    ),
    ?assertEqual([], dec(<<16#E0, 1, 0>>)).

symbol_keys() ->
    ?assertEqual(#{<<"x">> => 1}, dec(enc(#{{symbol, <<"x">>} => 1}))),
    ?assertEqual(
        #{{symbol, <<"x">>} => 1, <<"x">> => 2},
        dec(enc(#{{symbol, <<"x">>} => 1, <<"x">> => 2})),
        "a string and a symbol of one text keep their types"
    ),
    ?assertEqual({symbol, <<"v">>}, dec(enc({symbol, <<"v">>})), "a symbol value stays one").

not_one_value() ->
    [
        ?assertError(badarg, dec(Bad))
     || Bad <- [
            <<>>,
            <<16#A1, 5, "ab">>,
            <<16#81, 0>>,
            <<16#D0, 16#10:32, 1:32>>,
            <<16#40, 16#40>>,
            <<16#01>>,
            <<16#C1, 3, 1, 16#52, 1>>
        ]
    ].

no_encoding() ->
    ?assertError(badarg, enc(self())),
    ?assertError(badarg, enc(an_atom)),
    ?assertError(badarg, enc(1 bsl 64)),
    ?assertError(badarg, enc(-(1 bsl 63) - 1)),
    ?assertError(badarg, enc({a, tuple, 'of', three})).

symbol_and_uuid() ->
    ?assertError(badarg, enc({symbol, <<"ü"/utf8>>})),
    ?assertError(badarg, enc({uuid, <<1, 2, 3>>})).

utf8() ->
    ?assertError(badarg, enc(<<255, 254>>)),
    ?assertError(badarg, dec(<<16#A1, 2, 255, 254>>)),
    ?assertEqual({binary, <<255, 254>>}, dec(enc({binary, <<255, 254>>})), "binary is any octets").
