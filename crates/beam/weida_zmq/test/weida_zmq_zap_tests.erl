%% ZAP's two messages read and written by the library (27/ZAP): a handler
%% may read the request's frames itself, as the Python package's do, or have
%% the library read and write them. Not in the Python package; additions
%% from the C ABI, as the JavaScript package's zap.test.js and the JVM
%% package's ZapRequest and ZapReply (docs/libraries/zmq-beam.md section 2).
%% The unit tier.
-module(weida_zmq_zap_tests).

-include_lib("eunit/include/eunit.hrl").

zap_test_() ->
    weida_testing:tests([
        {"a plain request is read with its credentials", fun plain_request/0},
        {"a message that is not a zap request is the library's refusal", fun not_a_request/0},
        {"a 200 carries the user id and is written as 27/zap's frames", fun allowed/0},
        {"a refusal says why, and only 300, 400 and 500 refuse", fun refused/0}
    ]).

plain_request() ->
    % The frames a handler's REP socket receives: version, request id,
    % domain, address, identity, mechanism, then the credentials.
    {ok, Request} = weida_zmq:zap_request_decode([
        <<"1.0">>, <<"7">>, <<"test">>, <<"127.0.0.1">>, <<>>, <<"PLAIN">>, <<"admin">>, <<"secret">>
    ]),
    ?assertEqual(
        #{
            request_id => <<"7">>,
            domain => <<"test">>,
            address => <<"127.0.0.1">>,
            identity => <<>>,
            mechanism => <<"PLAIN">>,
            credentials => [<<"admin">>, <<"secret">>],
            plain => {<<"admin">>, <<"secret">>},
            local_principal => undefined
        },
        Request
    ).

not_a_request() ->
    ?assertMatch(
        {error, #{kind := 'ENOCOMPATPROTO'}}, weida_zmq:zap_request_decode([<<"hello">>])
    ),
    ?assertError(badarg, weida_zmq:zap_request_decode(not_a_message)).

allowed() ->
    {ok, Frames} = weida_zmq:zap_reply_allowed(<<"7">>, <<"admin">>),
    ?assertMatch([<<"1.0">>, <<"7">>, <<"200">>, <<>>, <<"admin">> | _], Frames),
    % And the frames read back as the same reply.
    {ok, Reply} = weida_zmq:zap_reply_decode(Frames),
    ?assertMatch(
        #{request_id := <<"7">>, status := 200, user_id := <<"admin">>, allowed := true}, Reply
    ),
    {ok, WithMetadata} = weida_zmq:zap_reply_allowed(<<"8">>, <<"admin">>, <<"meta">>),
    {ok, #{metadata := <<"meta">>}} = weida_zmq:zap_reply_decode(WithMetadata).

refused() ->
    Statuses = [
        weida_zmq:constant(Name)
     || Name <- [
            <<"ZAP_STATUS_TEMPORARY_ERROR">>,
            <<"ZAP_STATUS_AUTHENTICATION_FAILURE">>,
            <<"ZAP_STATUS_INTERNAL_ERROR">>
        ]
    ],
    ?assertEqual([300, 400, 500], Statuses),
    lists:foreach(
        fun(Status) ->
            {ok, Frames} = weida_zmq:zap_reply_refused(<<"9">>, Status, <<"no">>),
            ?assertEqual(integer_to_binary(Status), lists:nth(3, Frames)),
            {ok, Reply} = weida_zmq:zap_reply_decode(Frames),
            ?assertMatch(#{status := Status, text := <<"no">>, allowed := false}, Reply)
        end,
        Statuses
    ),
    ?assertMatch({error, #{kind := _}}, weida_zmq:zap_reply_refused(<<"9">>, 201, <<"no">>)),
    ?assertMatch({error, #{kind := 'ENOCOMPATPROTO'}}, weida_zmq:zap_reply_decode([<<"x">>])).
