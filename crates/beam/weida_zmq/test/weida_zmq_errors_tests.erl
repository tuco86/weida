%% libzmq's errno vocabulary as the `kind` of a failure: the family, the
%% mapping from what the library recorded, and what every failure carries.
%% The Python package's tests/unit/test_errors.py, as the JavaScript
%% package's errors.test.js and the JVM package's ErrorsTest. No socket
%% binds or connects. The unit tier.
-module(weida_zmq_errors_tests).

-include_lib("eunit/include/eunit.hrl").

%% The library's codes by the snake_case atom of their constant, with the
%% Python package's class of each.
-define(LIBRARY, [
    {efsm, 'EFSM'},
    {eterm, 'ETERM'},
    {ehostunreach, 'EHOSTUNREACH'},
    {emfile, 'EMFILE'},
    {einvalid_value, 'EINVAL'},
    {eprotonosupport, 'EPROTONOSUPPORT'},
    {enocompatproto, 'ENOCOMPATPROTO'},
    {eacces, 'EACCES'},
    {eaddrinuse, 'EADDRINUSE'},
    {eaddrnotavail, 'EADDRNOTAVAIL'},
    {enotsock, 'ENOTSOCK'},
    {einterrupted, 'EINTR'},
    {emthread, 'EMTHREAD'},
    {emsgsize, 'EMSGSIZE'},
    {enotsup, 'ENOTSUP'},
    {etimedout, 'ETIMEDOUT'},
    {enoent, 'ENOENT'},
    {eio, 'EIO'}
]).

%% The C ABI's own codes, with theirs.
-define(ABI, [
    {again, 'EAGAIN'},
    {intr, 'Interrupted'},
    {inval, 'InvalidArgument'},
    {closed, 'Closed'},
    {panic, 'Panic'}
]).

errors_test_() ->
    weida_testing:tests([
        {"the family is the 19 errnos and the abi codes", fun family/0},
        {"every code of the library has its kind", fun every_code/0},
        {"the library's names that the abi renamed map back", fun renamed/0},
        {"a failure carries its kind, its record and its words", fun carries/0},
        {"a caller's own wait giving up is an eagain that says so", fun callers_own/0},
        {"a code this package does not know is the base and says so", fun unknown_code/0},
        {"every status code has a description, either sign", fun descriptions/0},
        {"a malformed endpoint is the library's einval with its words", fun malformed_endpoint/0},
        {"an unsupported transport is named", fun unsupported_transport/0},
        {"the library's eagain under zmq_rcvtimeo is not the caller's own", fun library_eagain/0},
        {"a caller's mistake is badarg, an abi refusal invalidargument", fun badarg_or_abi/0}
    ]).

kind(Code) ->
    maps:get(kind, weida_zmq:failure(#{code => Code, message => <<"why">>})).

family() ->
    Kinds = lists:usort([kind(Code) || {Code, _} <- ?LIBRARY ++ ?ABI]),
    Errnos = lists:usort([Kind || {_, Kind} <- ?LIBRARY] ++ ['EAGAIN']),
    ?assertEqual(19, length(Errnos)),
    ?assertEqual(lists:usort(Errnos ++ ['Interrupted', 'InvalidArgument', 'Closed', 'Panic']), Kinds),
    [?assertEqual(Kind, kind(Code)) || {Code, Kind} <- ?LIBRARY ++ ?ABI].

every_code() ->
    % Every WEIDA_ZMQ_E* constant below the ABI's codes is one of the
    % library's, named here and classified: none arrives as the base.
    Abi = weida_zmq:constant(<<"EAGAIN">>),
    Named = lists:sort([
        Suffix
     || {<<"WEIDA_ZMQ_E", Suffix/binary>>, Value} <- maps:to_list(weida_zmq:constants()),
        binary:match(Suffix, <<"VENT">>) =:= nomatch,
        Value < Abi
    ]),
    Codes = lists:sort([string:uppercase(atom_to_binary(Code)) || {Code, _} <- ?LIBRARY]),
    ?assertEqual(Codes, [<<"E", Suffix/binary>> || Suffix <- Named]),
    [?assertNotEqual('ZmqError', kind(Code)) || {Code, _} <- ?LIBRARY].

renamed() ->
    % EINVAL and EINTR are the library's; the ABI's codes of those names are
    % the caller's mistake and a signal.
    ?assertEqual('EINVAL', kind(einvalid_value)),
    ?assertEqual('EINTR', kind(einterrupted)),
    ?assertEqual('InvalidArgument', kind(inval)),
    ?assertEqual('Interrupted', kind(intr)).

carries() ->
    {ok, Context} = weida_zmq:context_new(),
    {ok, Socket} = weida_zmq:socket_new(Context, dealer),
    {error, Failure} = weida_zmq:connect(Socket, <<"tcp://">>, infinity),
    #{kind := Kind, code := Code, message := Message, zmq_errno := Errno} = Failure,
    ?assertEqual({'EINVAL', einvalid_value, <<"EINVAL">>}, {Kind, Code, Errno}),
    % The words, without the errno name the map carries already.
    ?assertNotEqual(<<>>, Message),
    ?assertEqual(nomatch, binary:match(Message, <<"EINVAL:">>)),
    ?assertNot(is_map_key(expired, Failure)),
    weida_zmq:drop(Context).

callers_own() ->
    {ok, Context} = weida_zmq:context_new(),
    {ok, Sink} = weida_zmq:socket_new(Context, pull),
    {error, Failure} = weida_zmq:recv(Sink, 0),
    ?assertMatch(#{kind := 'EAGAIN', code := again, expired := true}, Failure),
    ?assertNot(is_map_key(zmq_errno, Failure)),
    weida_zmq:drop(Context).

unknown_code() ->
    Failure = weida_zmq:failure(#{code => 4242, message => <<"from a newer library">>}),
    ?assertEqual(
        #{kind => 'ZmqError', code => 4242, message => <<"from a newer library">>}, Failure
    ).

descriptions() ->
    Efsm = weida_zmq:constant(<<"EFSM">>),
    ?assertEqual(weida_zmq:strerror(Efsm), weida_zmq:strerror(-Efsm)),
    ?assertEqual(weida_zmq:strerror(Efsm), weida_zmq:strerror(efsm)),
    [
        ?assert(is_binary(weida_zmq:strerror(Code)) andalso weida_zmq:strerror(Code) =/= <<>>)
     || {Code, _} <- ?LIBRARY ++ ?ABI
    ],
    ?assert(is_binary(weida_zmq:strerror(4242))),
    ?assertError(badarg, weida_zmq:strerror(not_a_code)).

malformed_endpoint() ->
    {ok, Context} = weida_zmq:context_new(),
    {ok, Socket} = weida_zmq:socket_new(Context, req),
    {error, Failure} = weida_zmq:connect(Socket, <<"tcp://">>, infinity),
    ?assertMatch(#{kind := 'EINVAL', zmq_errno := <<"EINVAL">>}, Failure),
    ?assertNotEqual(<<>>, maps:get(message, Failure)),
    weida_zmq:drop(Context).

unsupported_transport() ->
    {ok, Context} = weida_zmq:context_new(),
    {ok, Socket} = weida_zmq:socket_new(Context, req),
    ?assertMatch(
        {error, #{kind := 'EPROTONOSUPPORT', code := eprotonosupport}},
        weida_zmq:connect(Socket, <<"udp://127.0.0.1:5555">>, infinity)
    ),
    weida_zmq:drop(Context).

library_eagain() ->
    % ZMQ_RCVTIMEO running out is an answer; the call's own Timeout running
    % out is the caller giving up.
    {ok, Context} = weida_zmq:context_new(),
    {ok, Bounded} = weida_zmq:socket_new(Context, pull, #{'ZMQ_RCVTIMEO' => 0}),
    {error, Library} = weida_zmq:recv(Bounded, infinity),
    ?assertMatch(#{kind := 'EAGAIN', expired := false, zmq_errno := <<"EAGAIN">>}, Library),
    {ok, Plain} = weida_zmq:socket_new(Context, pull),
    ?assertMatch({error, #{kind := 'EAGAIN', expired := true}}, weida_zmq:recv(Plain, 0)),
    weida_zmq:drop(Context).

badarg_or_abi() ->
    {ok, Context} = weida_zmq:context_new(),
    {ok, Dealer} = weida_zmq:socket_new(Context, dealer),
    % A term of the wrong shape never reaches C.
    ?assertError(badarg, weida_zmq:connect(Dealer, <<"inproc://a", 0, "b">>, infinity)),
    ?assertError(badarg, weida_zmq:connect(Dealer, 42, infinity)),
    ?assertError(badarg, weida_zmq:connect(not_a_socket, <<"inproc://a">>, infinity)),
    % A refusal of the C ABI's own check: one socket as two ends of a device.
    ?assertMatch(
        {error, #{kind := 'InvalidArgument', code := inval}},
        weida_zmq:proxy(Dealer, Dealer, 0)
    ),
    weida_zmq:drop(Context).
