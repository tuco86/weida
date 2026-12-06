%% Options: honoured, or refused where they are checked. The claim is that a
%% refusal happens at configuration time (socket_options_validate/1, a
%% socket's constructor), not at the first send. The Python package's
%% tests/unit/test_options.py, as the JVM package's OptionsTest; what a
%% socket type refuses when it opens is weida_nng_refusals_io_tests. The unit
%% tier: no socket.
-module(weida_nng_options_tests).

-include_lib("eunit/include/eunit.hrl").
-include("weida_nng.hrl").

options_test_() ->
    weida_testing:tests([
        {"the option table answers for every name it carries", fun table/0},
        {"the table is the library's fifty rows, honoured and refused", fun fifty_rows/0},
        {"a name nng does not have is not in the table", fun lookup/0},
        {"a refused option says why", fun refused_row/0},
        {"an impossible configuration is refused at configuration time", fun impossible/0},
        {"a negative duration is not a duration", fun negative_duration/0},
        {"the connection bounds default to the library's own and are settable", fun bounds/0},
        {"the defaults are the library's own numbers", fun defaults/0},
        {"every option is read back as written", fun read_back/0},
        {"one prefix or a list of them is a subscription", fun prefixes/0},
        {"tls must be a map", fun tls_map/0},
        {"a timeout no duration can hold is refused, not a panic", fun huge_timeout/0},
        {"a duration that is not a number is badarg", fun not_a_number/0},
        {"a negative close budget is badarg, not a panic", fun negative_budget/0},
        {"a context of no worker threads is refused by the library", fun no_workers/0},
        {"an endpoint option is a receive limit or nothing", fun endpoint_option/0},
        {"what only the protocol can judge is refused by the option's name", fun validate_for/0}
    ]).

table() ->
    Rows = weida_nng:options(),
    ?assert(length(Rows) >= 50),
    [
        begin
            ?assertMatch(<<"NNG_OPT_", _/binary>>, Name),
            ?assert(byte_size(Note) > 0),
            ?assert(lists:member(Scope, [socket, dialer, listener, pipe, transport])),
            case Honoured of
                true ->
                    ?assertEqual(undefined, Refusal),
                    ?assert(is_binary(By));
                false ->
                    ?assert(is_binary(Refusal) andalso byte_size(Refusal) > 0),
                    ?assertEqual(undefined, By)
            end
        end
     || #{name := Name, note := Note, scope := Scope, honoured := Honoured, refusal := Refusal, honoured_by := By} <-
            Rows
    ].

fifty_rows() ->
    Rows = weida_nng:options(),
    Honoured = [R || #{honoured := true} = R <- Rows],
    ?assertEqual({34, 16}, {length(Honoured), length(Rows) - length(Honoured)}).

lookup() ->
    ?assertMatch(#{honoured := true}, weida_nng:option(<<"NNG_OPT_RECVMAXSZ">>)),
    ?assertMatch(#{honoured := true}, weida_nng:option("NNG_OPT_RECVMAXSZ")),
    ?assertEqual(undefined, weida_nng:option(<<"NNG_OPT_INVENTED">>)).

refused_row() ->
    #{honoured := false, refusal := ZeroTier} = weida_nng:option(<<"NNG_OPT_ZT_HOME">>),
    ?assertNotEqual(nomatch, string:find(ZeroTier, "experimental")),
    #{honoured := false, refusal := WebSocket} = weida_nng:option(<<"NNG_OPT_WS_PROTOCOL">>),
    ?assertNotEqual(nomatch, string:find(WebSocket, "transport")).

impossible() ->
    [
        ?assertMatch(
            {error, #{kind := 'EINVAL', code := invalid_value}},
            weida_nng:socket_options_validate(Options),
            Options
        )
     || Options <- [
            #{max_ttl => 0},
            #{max_ttl => 256},
            #{max_pipes => 0},
            #{send_depth => ?WEIDA_NNG_MAX_QUEUE_DEPTH + 1},
            #{recv_depth => ?WEIDA_NNG_MAX_QUEUE_DEPTH + 1},
            #{handshake_timeout_ms => 0},
            #{max_addresses => 0},
            #{max_pipes_per_peer => 0},
            #{max_tls_handshakes => 0},
            #{message_timeout_ms => 0},
            #{idle_timeout_ms => 0}
        ]
    ].

negative_duration() ->
    % A caller's mistake, refused before C (Python's EINVAL, §7 of the
    % parity document).
    ?assertError(badarg, weida_nng:socket_options_validate(#{recv_timeout_ms => -1})).

bounds() ->
    {ok, Defaults} = weida_nng:socket_options_validate(#{}),
    ?assertMatch(#{max_pipes_per_peer := 256, message_timeout_us := undefined, idle_timeout_us := undefined}, Defaults),
    {ok, Tuned} = weida_nng:socket_options_validate(#{
        max_pipes_per_peer => 8, max_tls_handshakes => 4, message_timeout_ms => 2500, idle_timeout_ms => 30000
    }),
    ?assertMatch(
        #{
            max_pipes_per_peer := 8,
            max_tls_handshakes := 4,
            message_timeout_us := 2500000,
            idle_timeout_us := 30000000
        },
        Tuned
    ).

defaults() ->
    {ok, Defaults} = weida_nng:socket_options_validate(#{}),
    ?assertMatch(
        #{
            recv_max_size := ?WEIDA_NNG_DEFAULT_RECV_MAX_SIZE,
            max_pipes := ?WEIDA_NNG_DEFAULT_MAX_PIPES,
            sub_prefer_new := true,
            tls := undefined,
            subscribe := []
        },
        Defaults
    ),
    ?assertEqual(?WEIDA_NNG_DEFAULT_SURVEY_TIME_MS * 1000, maps:get(survey_time_us, Defaults)),
    ?assertEqual(?WEIDA_NNG_DEFAULT_RESEND_TIME_MS * 1000, maps:get(resend_time_us, Defaults)),
    ?assertEqual(undefined, maps:get(send_timeout_us, Defaults), "NNG's default is to wait for ever"),
    ?assertEqual({15, 255}, {?WEIDA_NNG_NNG_MAX_TTL, ?WEIDA_NNG_SPEC_MAX_TTL}).

read_back() ->
    {ok, Read} = weida_nng:socket_options_validate(#{
        recv_max_size => 4096,
        send_depth => 16,
        recv_depth => 32,
        send_timeout_ms => 1500,
        recv_timeout_ms => 2500,
        reconnect_min_ms => 250,
        reconnect_max_ms => 4000,
        max_pipes => 64,
        handshake_timeout_ms => 3000,
        max_addresses => 4,
        max_pipes_per_peer => 8,
        max_tls_handshakes => 2,
        message_timeout_ms => 5000,
        idle_timeout_ms => 60000,
        sub_prefer_new => false,
        resend_time_ms => 7000,
        max_ttl => 4,
        survey_time_ms => 500,
        subscribe => [<<"a">>, <<"b">>]
    }),
    ?assertEqual(
        #{
            recv_max_size => 4096,
            send_depth => 16,
            recv_depth => 32,
            send_timeout_us => 1500000,
            recv_timeout_us => 2500000,
            reconnect_min_us => 250000,
            reconnect_max_us => 4000000,
            max_pipes => 64,
            handshake_timeout_us => 3000000,
            max_addresses => 4,
            max_pipes_per_peer => 8,
            max_tls_handshakes => 2,
            message_timeout_us => 5000000,
            idle_timeout_us => 60000000,
            sub_prefer_new => false,
            resend_time_us => 7000000,
            max_ttl => 4,
            survey_time_us => 500000,
            subscribe => [<<"a">>, <<"b">>],
            tls => undefined
        },
        Read
    ).

prefixes() ->
    ?assertMatch({ok, #{subscribe := [<<"weather.">>]}}, weida_nng:socket_options_validate(#{subscribe => <<"weather.">>})),
    ?assertMatch({ok, #{subscribe := [<<"a">>, <<"b">>]}}, weida_nng:socket_options_validate(#{subscribe => [<<"a">>, <<"b">>]})),
    ?assertMatch({ok, #{subscribe := []}}, weida_nng:socket_options_validate(#{})),
    % A prefix is bytes; a list of characters is no list of prefixes.
    ?assertError(badarg, weida_nng:socket_options_validate(#{subscribe => "weather."})).

tls_map() ->
    ?assertError(badarg, weida_nng:socket_options_validate(#{tls => "ca.pem"})),
    ?assertError(badarg, weida_nng:socket_options_validate(#{tls => #{no_such_key => 1}})).

huge_timeout() ->
    % Past what the C type holds is a caller's mistake; what it holds the
    % library takes or refuses, and nothing panics.
    ?assertError(badarg, weida_nng:socket_options_validate(#{recv_timeout_ms => 1 bsl 64})),
    ?assertError(badarg, weida_nng:socket_options_validate(#{recv_timeout_ms => 1 bsl 63})),
    case weida_nng:socket_options_validate(#{recv_timeout_ms => (1 bsl 63) - 1}) of
        {ok, #{recv_timeout_us := Us}} -> ?assert(is_integer(Us));
        Refused -> ?assertMatch({error, #{kind := 'EINVAL'}}, Refused)
    end.

not_a_number() ->
    ?assertError(badarg, weida_nng:socket_options_validate(#{recv_timeout_ms => soon})),
    ?assertError(badarg, weida_nng:socket_options_validate(#{recv_timeout_ms => true})),
    ?assertError(badarg, weida_nng:socket_options_validate(#{recv_timeout_ms => 1.5})).

negative_budget() ->
    ?assertError(badarg, weida_nng:context_new(#{close_budget_ms => -1})).

no_workers() ->
    ?assertMatch({error, #{kind := 'EINVAL'}}, weida_nng:context_new(#{worker_threads => 0})),
    ?assertMatch({error, #{kind := 'EINVAL'}}, weida_nng:context_owned(0)).

endpoint_option() ->
    Context = weida_nng_io:context(),
    Pull = weida_nng_io:socket(pull, Context),
    ?assertError(badarg, weida_nng:socket_listen(Pull, <<"inproc://endpoint-option">>, #{recv_max_size => -1}, 0)),
    ?assertError(badarg, weida_nng:socket_listen(Pull, <<"inproc://endpoint-option">>, #{no_such_option => 1}, 0)),
    ?assertError(badarg, weida_nng:socket_listen(Pull, <<"inproc://endpoint-option">>, [{recv_max_size, 1}], 0)),
    weida_nng_io:done(Context).

validate_for() ->
    {error, SendBuf} = weida_nng:socket_options_validate_for(#{send_depth => 4}, req),
    ?assertMatch(#{kind := 'ENOTSUP'}, SendBuf),
    ?assertNotEqual(nomatch, string:find(maps:get(message, SendBuf), "NNG_OPT_SENDBUF")),
    ?assertEqual(ok, weida_nng:socket_options_validate_for(#{send_depth => 4}, push)),
    {error, Subscribe} = weida_nng:socket_options_validate_for(#{subscribe => <<"x">>}, push),
    ?assertNotEqual(nomatch, string:find(maps:get(message, Subscribe), "NNG_OPT_SUB_SUBSCRIBE")),
    ?assertEqual(ok, weida_nng:socket_options_validate_for(#{subscribe => <<"x">>}, sub)),
    ?assertError(badarg, weida_nng:socket_options_validate_for(#{}, no_such_protocol)).
