%% The ZeroMQ identities: a CURVE key in its two forms, and a routing id
%% held to libzmq's rules where it is configured. The Python package's
%% tests/unit/test_identity.py, as the JavaScript package's
%% identity.test.js and the JVM package's IdentityTest, for what has an
%% Erlang meaning: a key is a binary here, so the tests of Python's
%% CurveKey type (its repr, its keyed hash, its comparison) have no
%% counterpart (docs/libraries/zmq-beam.md section 7). The unit tier.
-module(weida_zmq_identity_tests).

-include_lib("eunit/include/eunit.hrl").

identity_test_() ->
    weida_testing:tests([
        {"curve keys are taken as 32 bytes or 40 characters of z85", fun curve_keys/0},
        {"a secret key reads and writes in both forms and derives its public key", fun secret_keys/0},
        {"keys compare by every octet", fun every_octet/0},
        {"a routing id is checked where it is configured", fun routing_ids/0}
    ]).

curve_keys() ->
    {ok, {Public, Secret}} = weida_zmq:curve_keypair(),
    ?assertEqual(32, byte_size(Public)),
    ?assertEqual(32, byte_size(Secret)),
    {ok, Z85} = weida_zmq:curve_public_key_to_z85(Public),
    ?assertEqual(40, byte_size(Z85)),
    % Both forms name the same key.
    ?assertEqual({ok, Public}, weida_zmq:curve_public_key_parse(Public)),
    ?assertEqual({ok, Public}, weida_zmq:curve_public_key_parse(Z85)),
    ?assertEqual({ok, Z85}, weida_zmq:curve_public_key_to_z85(Z85)),
    % X25519 derives the public key from the secret one, which is why a CURVE
    % server need not be told its own.
    ?assertEqual({ok, Public}, weida_zmq:curve_secret_key_public_key(Secret)),
    ?assertNotEqual(Public, Secret),
    [
        ?assertMatch({error, #{kind := 'EINVAL'}}, weida_zmq:curve_public_key_parse(Wrong))
     || Wrong <- [<<>>, <<"too short">>, binary:copy(<<"x">>, 31), binary:copy(<<"Z">>, 39)]
    ].

secret_keys() ->
    {ok, {Public, Secret}} = weida_zmq:curve_keypair(),
    {ok, Z85} = weida_zmq:curve_secret_key_to_z85(Secret),
    ?assertEqual(40, byte_size(Z85)),
    ?assertEqual({ok, Secret}, weida_zmq:curve_secret_key_parse(Z85)),
    ?assertEqual({ok, Secret}, weida_zmq:curve_secret_key_parse(Secret)),
    ?assertEqual({ok, Public}, weida_zmq:curve_secret_key_public_key(Z85)),
    ?assertMatch({error, #{kind := 'EINVAL'}}, weida_zmq:curve_secret_key_to_z85(<<"short">>)),
    ?assertError(badarg, weida_zmq:curve_secret_key_parse(not_bytes)).

every_octet() ->
    % A key differing from another in any one octet is another key, in
    % either form.
    Key = list_to_binary(lists:seq(0, 31)),
    {ok, Z85} = weida_zmq:curve_public_key_to_z85(Key),
    [
        begin
            <<Before:Position/binary, Octet, After/binary>> = Key,
            Other = <<Before/binary, (Octet bxor 1), After/binary>>,
            {ok, OtherZ85} = weida_zmq:curve_public_key_to_z85(Other),
            ?assertNotEqual(Z85, OtherZ85),
            ?assertEqual({ok, Other}, weida_zmq:curve_public_key_parse(OtherZ85))
        end
     || Position <- lists:seq(0, 31)
    ].

routing_ids() ->
    % A routing id is 1 to 255 octets a peer asserts about itself, the first
    % not zero (libzmq generates those): refused where the socket is made.
    {ok, Context} = weida_zmq:context_new(),
    {ok, Dealer} = weida_zmq:socket_new(Context, dealer, #{'ZMQ_ROUTING_ID' => <<"worker-3">>}),
    weida_zmq:drop(Dealer),
    [
        ?assertMatch(
            {error, #{kind := 'EINVAL'}},
            weida_zmq:socket_new(Context, dealer, #{'ZMQ_ROUTING_ID' => Wrong})
        )
     || Wrong <- [<<>>, <<0, "leading-zero">>, binary:copy(<<"x">>, 256)]
    ],
    ?assertEqual(0, weida_zmq:context_socket_count(Context)),
    weida_zmq:drop(Context).
