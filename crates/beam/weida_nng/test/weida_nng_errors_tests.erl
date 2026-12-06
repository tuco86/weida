%% NNG's errno vocabulary as the kinds of one error map: the family, the
%% mapping from what the library recorded, and the fields every failure
%% carries. The Python package's tests/unit/test_errors.py, where a class
%% there is a `kind` here (docs/libraries/nng-beam.md section 3), as the JVM
%% package's ErrorsTest. The unit tier: no socket does I/O.
-module(weida_nng_errors_tests).

-include_lib("eunit/include/eunit.hrl").

errors_test_() ->
    weida_testing:tests([
        {"the family is the 23 kinds and the abi codes", fun family/0},
        {"a kind is named for its errno", fun named/0},
        {"a failure carries kind, code, message and condition", fun fields/0},
        {"the four names that read like an abi code are the nng names", fun four_names/0},
        {"the abi's own codes are not those four", fun abi_codes/0},
        {"a caller's own wait giving up is a timeout", fun own_wait/0},
        {"every variant of the library has its own kind", fun every_variant/0},
        {"a code this package does not know is the base and says so", fun unknown_code/0},
        {"the library's message loses its condition prefix", fun prefix/0},
        {"nothing is stripped that is not the prefix", fun not_the_prefix/0},
        {"a receive that would block is nng's eagain", fun would_block/0},
        {"a refused transport carries the reason and its nng name", fun refused_transport/0},
        {"the abi codes are not confused with an earlier failure", fun not_confused/0},
        {"every status code carries its r9 name and description", fun status_codes/0},
        {"a caller's mistake is badarg, an abi refusal InvalidArgument", fun mistakes/0}
    ]).

%% The 23 names of the library's variants, as NNG spells its errnos.
nng() ->
    [
        'ESTATE',
        'ETIMEDOUT',
        'ECLOSED',
        'EMSGSIZE',
        'ECONNREFUSED',
        'ECONNABORTED',
        'ECONNRESET',
        'EUNREACHABLE',
        'EADDRINUSE',
        'EADDRINVAL',
        'ENOTSUP',
        'EINVAL',
        'EAGAIN',
        'EPROTO',
        'EPEERAUTH',
        'EPERM',
        'ENOENT',
        'EREADONLY',
        'EWRITEONLY',
        'ECANCELED',
        'EINTR',
        'ENOFILES',
        'ESYSERR'
    ].

%% The ABI's own codes by their atom.
abi() -> #{again => 'ETIMEDOUT', intr => 'EINTR', inval => 'InvalidArgument', closed => 'Closed', panic => 'Panic'}.

%% Every WEIDA_NNG_E* status constant of the header as {Atom, Value}: the
%% code atom is the name after WEIDA_NNG_E in lower case (the NIF's R9
%% table), the ABI's five their shared atoms.
codes() ->
    Abi = #{
        <<"AGAIN">> => again, <<"INTR">> => intr, <<"INVAL">> => inval, <<"CLOSED">> => closed, <<"PANIC">> => panic
    },
    [
        {maps:get(Suffix, Abi, binary_to_atom(string:lowercase(Suffix))), Value}
     || {<<"WEIDA_NNG_E", Suffix/binary>>, Value} <- maps:to_list(weida_nng:constants())
    ].

kind(Code) -> maps:get(kind, weida_nng:failure(#{code => Code, message => <<"why">>})).

family() ->
    Codes = codes(),
    ?assertEqual(23 + 5, length(Codes)),
    % Each atom is the NIF's own name of its value: strerror takes both.
    [?assertEqual(weida_nng:strerror(Value), weida_nng:strerror(Atom)) || {Atom, Value} <- Codes],
    Kinds = lists:usort([kind(Atom) || {Atom, _} <- Codes]),
    ?assertEqual(lists:usort(nng() ++ ['InvalidArgument', 'Closed', 'Panic']), Kinds),
    ?assertNot(lists:member('NngError', Kinds)).

named() ->
    Library = [kind(Atom) || {Atom, Value} <- codes(), Value < 100],
    ?assertEqual(lists:sort(nng()), lists:sort(Library)).

fields() ->
    Context = weida_nng_io:context(),
    Rep = weida_nng_io:socket(rep, Context),
    {error, Failure} = weida_nng:socket_send(Rep, <<"unasked">>, infinity),
    ?assertMatch(#{kind := 'ESTATE', code := state, condition := <<"NNG_ESTATE">>}, Failure),
    ?assert(byte_size(maps:get(message, Failure)) > 0),
    weida_nng_io:done(Context).

four_names() ->
    ?assertEqual('ECLOSED', kind(object_closed)),
    ?assertEqual('EINVAL', kind(invalid_value)),
    ?assertEqual('EAGAIN', kind(would_block)),
    ?assertEqual('EINTR', kind(interrupted)).

abi_codes() ->
    maps:foreach(fun(Code, Kind) -> ?assertEqual(Kind, kind(Code)) end, abi()),
    ?assertNotEqual(kind(closed), kind(object_closed)),
    ?assertNotEqual(kind(inval), kind(invalid_value)).

own_wait() ->
    % The ABI's EAGAIN is not the library's ETIMEDOUT (a bound the library
    % kept) but means the same to the caller of a receive with a deadline;
    % the code tells the two apart.
    ?assertEqual('ETIMEDOUT', kind(again)),
    ?assertEqual('ETIMEDOUT', kind(timedout)).

every_variant() ->
    Kinds = [kind(Atom) || {Atom, Value} <- codes(), Value < 100],
    ?assertEqual(23, length(lists:usort(Kinds))).

unknown_code() ->
    Failure = weida_nng:failure(#{code => 4242, message => <<"from a newer library">>}),
    ?assertEqual(#{code => 4242, kind => 'NngError', message => <<"from a newer library">>}, Failure).

prefix() ->
    Failure = weida_nng:failure(#{
        code => state, message => <<"NNG_ESTATE: no request is outstanding">>, condition => <<"NNG_ESTATE">>
    }),
    ?assertMatch(
        #{kind := 'ESTATE', message := <<"no request is outstanding">>, condition := <<"NNG_ESTATE">>}, Failure
    ).

not_the_prefix() ->
    Failure = weida_nng:failure(#{code => invalid_value, message => <<"max_ttl is zero">>, condition => <<"NNG_EINVAL">>}),
    ?assertEqual(<<"max_ttl is zero">>, maps:get(message, Failure)).

would_block() ->
    Context = weida_nng_io:context(),
    Pull = weida_nng_io:socket(pull, Context),
    {error, Failure} = weida_nng:socket_recv_nowait(Pull),
    ?assertMatch(#{kind := 'EAGAIN', code := would_block, condition := <<"NNG_EAGAIN">>}, Failure),
    % The caller's own wait giving up is another failure of another call.
    ?assertMatch({error, #{kind := 'ETIMEDOUT', code := again}}, weida_nng:socket_recv(Pull, 0)),
    weida_nng_io:done(Context).

refused_transport() ->
    Context = weida_nng_io:context(),
    Pull = weida_nng_io:socket(pull, Context),
    {error, Failure} = weida_nng:socket_dial_nonblocking(Pull, <<"ws://127.0.0.1:1">>),
    #{condition := Condition, message := Message} = Failure,
    ?assertMatch(<<"NNG_E", _/binary>>, Condition),
    ?assertEqual(nomatch, string:prefix(Message, Condition)),
    ?assert(byte_size(Message) > 0),
    weida_nng_io:done(Context).

not_confused() ->
    Context = weida_nng_io:context(),
    Pull = weida_nng_io:socket(pull, Context),
    {error, _} = weida_nng:socket_dial_nonblocking(Pull, <<"ws://127.0.0.1:1">>),
    % A wait that gave up and a dropped handle record nothing of their own:
    % neither shows the earlier failure of this scheduler thread.
    {error, Gave} = weida_nng:socket_recv(Pull, 0),
    ?assertEqual(#{kind => 'ETIMEDOUT', code => again, message => weida_nng:strerror(again)}, Gave),
    ok = weida_nng:drop(Pull),
    {error, Dropped} = weida_nng:socket_pipe_count(Pull),
    ?assertEqual(#{kind => 'Closed', code => closed, message => weida_nng:strerror(closed)}, Dropped),
    weida_nng_io:done(Context).

status_codes() ->
    [
        begin
            Text = weida_nng:strerror(Atom),
            ?assert(is_binary(Text) andalso byte_size(Text) > 0),
            ?assertNotEqual(<<"unknown error">>, Text),
            ?assertEqual(Text, weida_nng:strerror(-Value))
        end
     || {Atom, Value} <- codes()
    ],
    ?assertEqual(<<"unknown error">>, weida_nng:strerror(4242)),
    ?assertError(badarg, weida_nng:strerror(no_such_code)).

mistakes() ->
    Context = weida_nng_io:context(),
    Pull = weida_nng_io:socket(pull, Context),
    % A term of the wrong shape never reaches C.
    ?assertError(badarg, weida_nng:socket_dial(make_ref(), <<"inproc://x">>, infinity)),
    ?assertError(badarg, weida_nng:socket_dial(Pull, not_a_url, infinity)),
    ?assertError(badarg, weida_nng:socket_options_validate(#{max_ttl => -1})),
    ?assertError(badarg, weida_nng:socket_options_validate(#{no_such_option => 1})),
    % A string the C ABI refuses before the library sees it: not UTF-8.
    ?assertMatch(
        {error, #{kind := 'InvalidArgument', code := inval}},
        weida_nng:socket_dial_nonblocking(Pull, <<"inproc://", 255, 254>>)
    ),
    weida_nng_io:done(Context).
