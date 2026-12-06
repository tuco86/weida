%% AMQP values at the C ABI's boundary (docs/libraries/amqp-beam.md): Erlang
%% terms to the canonical encoding libweida_amqp takes, and the encoding it
%% returns back to terms; the Python package's weida_amqp._amqp_value.
%%
%% The library carries every value that is not a scalar of the message
%% builder (annotations, the footer, application property values, terminus
%% filters and node properties, a default outcome, a body that is not data)
%% as encoded bytes and interprets none of them (docs/c/amqp.md,
%% "Decisions"). This module is the small codec the Erlang side needs for
%% those bytes: the shapes a program writes and reads, not the type system
%% of weida-amqp-codec.
%%
%% | Erlang                              | AMQP                                   |
%% | ----------------------------------- | -------------------------------------- |
%% | `null`                              | null                                   |
%% | `true`, `false`                     | boolean                                |
%% | an integer                          | long (ulong above the long range)      |
%% | a float                             | double                                 |
%% | a binary (UTF-8)                    | string (a map key of an annotation-like section: symbol) |
%% | {symbol, Text}                      | symbol (ASCII)                         |
%% | {binary, Bytes}                     | binary                                 |
%% | {uuid, <<_:16/binary>>}             | uuid                                   |
%% | a list                              | list                                   |
%% | a map                               | map                                    |
%% | {described, Descriptor, Value}      | a described value                      |
%%
%% Decoding returns the same shapes: every integer type and a timestamp (its
%% milliseconds) as an integer, a float or a double as a float, a char as
%% the one-character binary, a decimal as {binary, Octets}, an array as a
%% list, and a map whose symbol keys are their text (a binary), unless two
%% keys would then read alike, when the symbols stay {symbol, Text}. An
%% Erlang map keeps no order, so a decoded map does not keep the encoding's.
%% A term that has no encoding, and octets that are not exactly one value
%% (cut short, followed by more, an unknown constructor, a map of an odd
%% count, a string that is not UTF-8), are badarg.
-module(weida_amqp_value).

-export([encode/1, encode/2, decode/1]).

-export_type([value/0]).

-type value() ::
    null
    | boolean()
    | integer()
    | float()
    | binary()
    | {symbol, binary()}
    | {binary, binary()}
    | {uuid, binary()}
    | [value()]
    | #{value() => value()}
    | {described, value(), value()}.

-define(I64_MIN, -16#8000000000000000).
-define(I64_MAX, 16#7FFFFFFFFFFFFFFF).
-define(U64_MAX, 16#FFFFFFFFFFFFFFFF).

%% The encoding of Value.
-spec encode(value()) -> binary().
encode(Value) -> encode(Value, false).

%% The encoding of Value; with SymbolKeys the binary keys of every map are
%% symbols, which is what annotations, footers and filters have.
-spec encode(value(), boolean()) -> binary().
encode(Value, SymbolKeys) when is_boolean(SymbolKeys) ->
    iolist_to_binary(enc(Value, SymbolKeys)).

enc(null, _) ->
    <<16#40>>;
enc(true, _) ->
    <<16#41>>;
enc(false, _) ->
    <<16#42>>;
enc(N, _) when is_integer(N), N >= ?I64_MIN, N =< ?I64_MAX ->
    <<16#81, N:64/signed>>;
enc(N, _) when is_integer(N), N > ?I64_MAX, N =< ?U64_MAX ->
    <<16#80, N:64/unsigned>>;
enc(F, _) when is_float(F) ->
    <<16#82, F:64/float>>;
enc(Text, _) when is_binary(Text) ->
    variable(16#A1, 16#B1, utf8(Text));
enc({symbol, Text} = Symbol, _) when is_binary(Text) ->
    ascii(Text) orelse erlang:error(badarg, [Symbol]),
    variable(16#A3, 16#B3, Text);
enc({binary, Bytes}, _) when is_binary(Bytes) ->
    variable(16#A0, 16#B0, Bytes);
enc({uuid, <<_:16/binary>> = Octets}, _) ->
    <<16#98, Octets/binary>>;
enc([], _) ->
    <<16#45>>;
enc(List, SymbolKeys) when is_list(List) ->
    Items = iolist_to_binary([enc(Item, SymbolKeys) || Item <- List]),
    <<16#D0, (byte_size(Items) + 4):32, (length(List)):32, Items/binary>>;
enc(Map, SymbolKeys) when is_map(Map) ->
    Pairs = [[enc(key(K, SymbolKeys), SymbolKeys), enc(V, SymbolKeys)] || {K, V} <- maps:to_list(Map)],
    Body = iolist_to_binary(Pairs),
    <<16#D1, (byte_size(Body) + 4):32, (2 * map_size(Map)):32, Body/binary>>;
enc({described, Descriptor, Value}, SymbolKeys) ->
    [<<16#00>>, enc(Descriptor, SymbolKeys), enc(Value, SymbolKeys)];
enc(Other, _) ->
    erlang:error(badarg, [Other]).

key(Text, true) when is_binary(Text) -> {symbol, Text};
key(Key, _) -> Key.

variable(Small, _Large, Octets) when byte_size(Octets) < 256 ->
    <<Small, (byte_size(Octets)), Octets/binary>>;
variable(_Small, Large, Octets) ->
    <<Large, (byte_size(Octets)):32, Octets/binary>>.

%% Text as AMQP strings hold it: UTF-8, else badarg.
utf8(Text) ->
    case unicode:characters_to_binary(Text, utf8, utf8) of
        Text -> Text;
        _ -> erlang:error(badarg, [Text])
    end.

ascii(<<C, Rest/binary>>) when C < 128 -> ascii(Rest);
ascii(<<>>) -> true;
ascii(_) -> false.

%% The one value Octets encode.
-spec decode(iodata()) -> value().
decode(Octets) ->
    Data = iolist_to_binary(Octets),
    try value(Data) of
        {Value, <<>>} -> Value;
        {_Value, _More} -> erlang:error(badarg, [{octets_follow_the_value, Data}])
    catch
        throw:{amqp_value, Why} -> erlang:error(badarg, [{Why, Data}])
    end.

%% A value and what follows it.
value(<<16#00, Rest/binary>>) ->
    {Descriptor, AfterDescriptor} = value(Rest),
    {Value, After} = value(AfterDescriptor),
    {{described, Descriptor, Value}, After};
value(<<Code, Rest/binary>>) ->
    body(Code, Rest);
value(<<>>) ->
    throw({amqp_value, cut_short}).

%% The value of constructor Code whose octets start Data, and what follows.
body(16#40, Data) -> {null, Data};
body(16#41, Data) -> {true, Data};
body(16#42, Data) -> {false, Data};
body(16#43, Data) -> {0, Data};
body(16#44, Data) -> {0, Data};
body(16#45, Data) -> {[], Data};
body(16#56, <<B, Rest/binary>>) -> {B =/= 0, Rest};
body(16#50, <<N, Rest/binary>>) -> {N, Rest};
body(16#52, <<N, Rest/binary>>) -> {N, Rest};
body(16#53, <<N, Rest/binary>>) -> {N, Rest};
body(16#51, <<N:8/signed, Rest/binary>>) -> {N, Rest};
body(16#54, <<N:8/signed, Rest/binary>>) -> {N, Rest};
body(16#55, <<N:8/signed, Rest/binary>>) -> {N, Rest};
body(16#60, <<N:16, Rest/binary>>) -> {N, Rest};
body(16#61, <<N:16/signed, Rest/binary>>) -> {N, Rest};
body(16#70, <<N:32, Rest/binary>>) -> {N, Rest};
body(16#71, <<N:32/signed, Rest/binary>>) -> {N, Rest};
body(16#72, <<F:32/float, Rest/binary>>) -> {F, Rest};
body(16#73, <<C:32, Rest/binary>>) -> {char(C), Rest};
body(16#74, <<D:4/binary, Rest/binary>>) -> {{binary, D}, Rest};
body(16#80, <<N:64, Rest/binary>>) -> {N, Rest};
body(16#81, <<N:64/signed, Rest/binary>>) -> {N, Rest};
body(16#82, <<F:64/float, Rest/binary>>) -> {F, Rest};
body(16#83, <<N:64/signed, Rest/binary>>) -> {N, Rest};
body(16#84, <<D:8/binary, Rest/binary>>) -> {{binary, D}, Rest};
body(16#94, <<D:16/binary, Rest/binary>>) -> {{binary, D}, Rest};
body(16#98, <<U:16/binary, Rest/binary>>) -> {{uuid, U}, Rest};
body(16#A0, <<Size, B:Size/binary, Rest/binary>>) -> {{binary, B}, Rest};
body(16#B0, <<Size:32, B:Size/binary, Rest/binary>>) -> {{binary, B}, Rest};
body(16#A1, <<Size, S:Size/binary, Rest/binary>>) -> {text(S), Rest};
body(16#B1, <<Size:32, S:Size/binary, Rest/binary>>) -> {text(S), Rest};
body(16#A3, <<Size, S:Size/binary, Rest/binary>>) -> {{symbol, S}, Rest};
body(16#B3, <<Size:32, S:Size/binary, Rest/binary>>) -> {{symbol, S}, Rest};
body(16#C0, <<Size, Count, Items:(Size - 1)/binary, Rest/binary>>) when Size >= 1 ->
    {items(Count, Items), Rest};
body(16#D0, <<Size:32, Count:32, Items:(Size - 4)/binary, Rest/binary>>) when Size >= 4 ->
    {items(Count, Items), Rest};
body(16#C1, <<Size, Count, Items:(Size - 1)/binary, Rest/binary>>) when Size >= 1 ->
    {pairs(Count, Items), Rest};
body(16#D1, <<Size:32, Count:32, Items:(Size - 4)/binary, Rest/binary>>) when Size >= 4 ->
    {pairs(Count, Items), Rest};
body(16#E0, <<Size, Count, Items:(Size - 1)/binary, Rest/binary>>) when Size >= 1 ->
    {array(Count, Items), Rest};
body(16#F0, <<Size:32, Count:32, Items:(Size - 4)/binary, Rest/binary>>) when Size >= 4 ->
    {array(Count, Items), Rest};
body(Code, _Data) when
    Code =:= 16#40;
    Code =:= 16#41;
    Code =:= 16#42;
    Code =:= 16#43;
    Code =:= 16#44;
    Code =:= 16#45;
    (Code >= 16#50 andalso Code =< 16#56);
    Code =:= 16#60;
    Code =:= 16#61;
    (Code >= 16#70 andalso Code =< 16#74);
    (Code >= 16#80 andalso Code =< 16#84);
    Code =:= 16#94;
    Code =:= 16#98;
    Code =:= 16#A0;
    Code =:= 16#A1;
    Code =:= 16#A3;
    Code =:= 16#B0;
    Code =:= 16#B1;
    Code =:= 16#B3;
    Code =:= 16#C0;
    Code =:= 16#C1;
    Code =:= 16#D0;
    Code =:= 16#D1;
    Code =:= 16#E0;
    Code =:= 16#F0
->
    throw({amqp_value, cut_short});
body(Code, _Data) ->
    throw({amqp_value, {not_an_amqp_type, Code}}).

text(Octets) ->
    case unicode:characters_to_binary(Octets, utf8, utf8) of
        Octets -> Octets;
        _ -> throw({amqp_value, not_utf8})
    end.

char(C) ->
    case unicode:characters_to_binary([C], unicode, utf8) of
        Text when is_binary(Text) -> Text;
        _ -> throw({amqp_value, {not_a_char, C}})
    end.

%% Count values, which fill Items exactly.
items(Count, Items) ->
    case items(Count, Items, []) of
        {Values, <<>>} -> Values;
        _ -> throw({amqp_value, compound_size})
    end.

items(0, Rest, Acc) ->
    {lists:reverse(Acc), Rest};
items(N, Data, Acc) ->
    {Value, Rest} = value(Data),
    items(N - 1, Rest, [Value | Acc]).

pairs(Count, _Items) when Count rem 2 =/= 0 ->
    throw({amqp_value, odd_map});
pairs(Count, Items) ->
    keyed(pair_up(items(Count, Items))).

pair_up([K, V | Rest]) -> [{K, V} | pair_up(Rest)];
pair_up([]) -> [].

%% A map whose symbol keys are their text, unless two keys would then read
%% alike.
keyed(Pairs) ->
    Texts = [text_key(K) || {K, _} <- Pairs],
    case length(lists:usort(Texts)) =:= length(lists:usort([K || {K, _} <- Pairs])) of
        true -> maps:from_list([{text_key(K), V} || {K, V} <- Pairs]);
        false -> maps:from_list(Pairs)
    end.

text_key({symbol, Text}) -> Text;
text_key(Key) -> Key.

%% An array: one constructor (after a descriptor for a described array) for
%% Count elements, which fill Items exactly.
array(0, <<>>) ->
    [];
array(Count, <<16#00, Rest/binary>>) ->
    {Descriptor, <<Code, Elements/binary>>} = described_constructor(Rest),
    [{described, Descriptor, V} || V <- elements(Count, Code, Elements)];
array(Count, <<Code, Elements/binary>>) ->
    elements(Count, Code, Elements);
array(_Count, <<>>) ->
    throw({amqp_value, cut_short}).

described_constructor(Data) ->
    case value(Data) of
        {Descriptor, <<_, _/binary>> = Rest} -> {Descriptor, Rest};
        _ -> throw({amqp_value, cut_short})
    end.

elements(Count, Code, Data) ->
    case elements(Count, Code, Data, []) of
        {Values, <<>>} -> Values;
        _ -> throw({amqp_value, compound_size})
    end.

elements(0, _Code, Rest, Acc) ->
    {lists:reverse(Acc), Rest};
elements(N, Code, Data, Acc) ->
    {Value, Rest} = body(Code, Data),
    elements(N - 1, Code, Rest, [Value | Acc]).
