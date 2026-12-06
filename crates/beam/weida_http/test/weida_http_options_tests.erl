%% The client and server options, their limits and the TLS terms: every
%% refusal where the options are given. The Python package's
%% tests/unit/test_options.py (docs/libraries/http-beam.md section 5), as
%% the JVM package's OptionsTest. The unit tier: no socket and no file
%% (an anchor file is weida_http_tls_io_tests').
-module(weida_http_options_tests).

-include_lib("eunit/include/eunit.hrl").

options_test_() ->
    weida_testing:tests([
        {"the defaults are the library's", fun defaults/0},
        {"every client setting is one the library takes", fun every_client_setting/0},
        {"the library refuses client options that cannot work, naming the option",
            fun client_refusals/0},
        {"the limits are validated with the options", fun limits_validated/0},
        {"a value of the wrong kind or range is badarg where it is given", fun wrong_kind/0},
        {"verifying with no anchor is refused where the options are built", fun no_anchor/0},
        {"no verification needs no anchor", fun no_verification/0},
        {"every server setting is one the library takes", fun every_server_setting/0},
        {"the library refuses server options that cannot work, naming the option",
            fun server_refusals/0},
        {"a server takes only its own options", fun own_options/0},
        {"a bound is a count", fun bound_is_a_count/0},
        {"client terms check their kinds", fun client_terms/0},
        {"anchors that are not PEM are refused when the options are built", fun not_pem/0},
        {"server terms check their kinds", fun server_terms/0},
        {"terms have no server name", fun no_server_name/0}
    ]).

defaults() ->
    ?assertEqual(ok, weida_http:client_options_validate(#{})),
    ?assertEqual(ok, weida_http:server_options_validate(#{})),
    % `undefined` is the library's default too.
    ?assertEqual(ok, weida_http:client_options_validate(#{protocol => undefined, tls => undefined})).

every_client_setting() ->
    ?assertEqual(
        ok,
        weida_http:client_options_validate(#{
            protocol => http2,
            connect_timeout_ms => 2500,
            idle_timeout_ms => 30000,
            max_idle_per_origin => 2,
            max_resolved_addresses => 4,
            stream_window => 65535,
            connection_window => 131070,
            limits => #{max_fields => 16}
        })
    ),
    {ok, Client} = weida_http:client_new(#{protocol => http1, limits => #{max_head_bytes => 4096}}),
    weida_http:drop(Client).

client_refusals() ->
    [
        begin
            {error, Failure} = weida_http:client_options_validate(Setting),
            ?assertMatch(#{kind := 'Configuration', code := configuration}, Failure),
            ?assertNotEqual(nomatch, binary:match(maps:get(message, Failure), atom_to_binary(Name))),
            % A client refuses them the same way.
            ?assertMatch({error, #{kind := 'Configuration'}}, weida_http:client_new(Setting))
        end
     || {Name, _} = Pair <- [
            {max_resolved_addresses, 0},
            {stream_window, 0},
            {connection_window, 0},
            {stream_window, 1 bsl 31}
        ],
        Setting <- [maps:from_list([Pair])]
    ].

limits_validated() ->
    ?assertMatch(
        {error, #{kind := 'Configuration'}},
        weida_http:client_options_validate(#{limits => #{max_frame_size => 100}})
    ),
    ?assertMatch(
        {error, #{kind := 'Configuration'}},
        weida_http:server_options_validate(#{limits => #{max_frame_size => 1 bsl 24}})
    ),
    ?assertEqual(ok, weida_http:client_options_validate(#{limits => #{max_frame_size => 16384}})),
    ?assertEqual(ok, weida_http:client_options_validate(#{limits => #{max_frame_size => (1 bsl 24) - 1}})).

wrong_kind() ->
    [
        ?assertError(badarg, weida_http:client_options_validate(Setting), Setting)
     || Setting <- [
            #{protocol => 2},
            #{protocol => "http2"},
            #{tls => "ca.pem"},
            #{limits => [{max_fields, 1}]},
            #{connect_timeout_ms => soon},
            #{connect_timeout_ms => -1},
            #{connect_timeout_ms => 1.5},
            #{max_idle_per_origin => -1},
            #{max_idle_per_origin => 1.5},
            #{stream_window => 1 bsl 32},
            #{connect_timeout_ms => 1 bsl 64},
            #{colour => blue}
        ]
    ],
    ?assertError(badarg, weida_http:client_options_validate(not_a_map)),
    ?assertError(badarg, weida_http:client_new(not_a_map)).

no_anchor() ->
    {error, Failure} = weida_http:client_options_validate(#{tls => #{}}),
    ?assertMatch(#{kind := 'Tls', code := tls}, Failure),
    ?assertNotEqual(<<>>, maps:get(message, Failure)),
    ?assertMatch({error, #{kind := 'Tls'}}, weida_http:client_new(#{tls => #{verify => true}})).

no_verification() ->
    ?assertEqual(ok, weida_http:client_options_validate(#{tls => #{verify => false}})).

every_server_setting() ->
    ?assertEqual(
        ok,
        weida_http:server_options_validate(#{
            max_connections => 10,
            accept_queue => 2,
            max_concurrent_streams => 50,
            header_timeout_ms => 1500,
            idle_timeout_ms => 20000,
            close_timeout_ms => 500,
            stream_window => 65535,
            connection_window => 131070,
            limits => #{max_head_bytes => 512}
        })
    ).

server_refusals() ->
    [
        begin
            {error, Failure} = weida_http:server_options_validate(#{Name => 0}),
            ?assertMatch(#{kind := 'Configuration'}, Failure),
            Message = maps:get(message, Failure),
            Spaced = binary:replace(atom_to_binary(Name), <<"_">>, <<" ">>, [global]),
            ?assert(
                binary:match(Message, atom_to_binary(Name)) =/= nomatch orelse
                    binary:match(Message, Spaced) =/= nomatch,
                Message
            ),
            ?assertMatch({error, #{kind := 'Configuration'}}, weida_http:server_new(#{Name => 0}))
        end
     || Name <- [max_connections, accept_queue, max_concurrent_streams, stream_window]
    ].

own_options() ->
    ?assertError(badarg, weida_http:server_new(#{protocol => http2})),
    ?assertError(badarg, weida_http:client_new(#{max_connections => 1})),
    ?assertError(badarg, weida_http:server_options_validate(#{tls => #{verify => false}})).

bound_is_a_count() ->
    ?assertEqual(ok, weida_http:client_options_validate(#{limits => #{max_head_bytes => 1024}})),
    ?assertError(badarg, weida_http:client_options_validate(#{limits => #{max_fields => -1}})),
    ?assertError(badarg, weida_http:client_options_validate(#{limits => #{max_fields => many}})),
    ?assertError(badarg, weida_http:client_options_validate(#{limits => #{max_frame_size => 1 bsl 32}})),
    ?assertError(badarg, weida_http:client_options_validate(#{limits => #{max_lines => 1}})).

client_terms() ->
    [
        ?assertError(badarg, weida_http:client_options_validate(#{tls => Tls}), Tls)
     || Tls <- [
            #{ca => 1},
            #{ca => [1]},
            #{identity => <<"chain">>},
            #{identity => {chain, <<"key">>}},
            #{verify => yes},
            #{colour => blue}
        ]
    ].

not_pem() ->
    ?assertMatch(
        {error, #{kind := 'Tls'}},
        weida_http:client_options_validate(#{tls => #{ca => <<"this is not PEM">>}})
    ).

server_terms() ->
    {ok, Server} = weida_http:server_new(),
    [
        ?assertError(badarg, weida_http:server_bind_tls(Server, <<"127.0.0.1:0">>, Tls, infinity), Tls)
     || Tls <- [
            "identity",
            #{},
            #{identity => "identity"},
            #{identity => {<<"chain">>, key}},
            #{identity => {<<"chain">>, <<"key">>}, client_auth => "required"},
            #{identity => {<<"chain">>, <<"key">>}, client_ca => [1]},
            #{identity => {<<"chain">>, <<"key">>}, verify => false}
        ]
    ],
    weida_http:drop(Server).

no_server_name() ->
    % The name the certificate must carry is the host of each URL.
    ?assertError(
        badarg,
        weida_http:client_options_validate(#{tls => #{verify => false, server_name => <<"example.test">>}})
    ).
