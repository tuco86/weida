%% The connection options: Python's 32 keywords as the keys of one map, read
%% by the library's own setters and validated by it before anything is
%% dialled. The Python package's tests/unit/test_options.py, the JVM
%% package's OptionsTest. The unit tier: options are built and checked, no
%% socket is opened.
-module(weida_nats_options_tests).

-include_lib("eunit/include/eunit.hrl").

options_test_() ->
    weida_testing:tests([
        {"there are 32 options, every one taken with a valid value", fun thirty_two/0},
        {"an unknown option names itself and the real ones", fun unknown_option/0},
        {"no_responders needs headers", fun no_responders_needs_headers/0},
        {"the library's validation has the last word", fun library_validates/0},
        {"a duration is whole milliseconds, a negative one a configuration error", fun durations/0},
        {"an unbounded queue is a configuration error", fun unbounded_queue/0},
        {"an integer is held to its C type", fun c_types/0},
        {"a flag is a boolean, and undefined is no option", fun flags/0},
        {"a string with a NUL is refused, not truncated", fun nul/0},
        {"a token", fun token/0},
        {"a user and a password", fun user_password/0},
        {"a jwt without a signer signs nothing, with one signs the nonce", fun jwt/0},
        {"an nkey always signs", fun nkey/0},
        {"two forms are a contradiction, not an order of options", fun two_forms/0},
        {"a user without a password is refused, and the other way round", fun user_without_password/0},
        {"a signer without a jwt is refused", fun signer_without_jwt/0},
        {"a signer is a process", fun signer_is_process/0},
        {"tls and worker_threads are options of a connect besides the 32", fun extras/0}
    ]).

%% The 32 options with a valid value each.
every_option() ->
    #{
        name => <<"unit">>,
        verbose => true,
        pedantic => false,
        headers => true,
        no_responders => true,
        echo => false,
        require_tls => false,
        tls_server_name => <<"localhost">>,
        ping_interval_ms => 30000,
        max_pings_out => 3,
        inbox_prefix => <<"_INBOX.unit.">>,
        max_subscriptions => 10,
        max_pending_requests => 11,
        subscription_queue => 8,
        max_queued_bytes => 1024,
        outgoing_queue => 9,
        refusal_queue => 4,
        max_connect_urls => 5,
        max_header_entries => 6,
        max_control_line => 4096,
        max_inbound_control_line => 4097,
        max_info_line => 4098,
        max_inbound_payload => 4099,
        handshake_timeout_ms => 5000,
        write_timeout_ms => 6000,
        max_resolved_addresses => 2,
        jwt => <<"eyJ">>,
        signer => self()
    }.

validate(Options) -> weida_nats:connection_options_validate(Options).

refused(Options) ->
    {error, Failure} = validate(Options),
    ?assertMatch(#{kind := 'Configuration', code := configuration}, Failure),
    maps:get(message, Failure).

kind(Options) -> weida_nats:connection_options_credentials_kind(Options).

thirty_two() ->
    ?assertEqual(ok, validate(every_option())),
    % The forms that are alternatives to the jwt's.
    ?assertEqual(ok, validate(#{token => <<"t">>})),
    ?assertEqual(ok, validate(#{user => <<"u">>, password => <<"p">>})),
    ?assertEqual(ok, validate(#{nkey_signer => self()})),
    Names = maps:keys(every_option()) ++ [token, user, password, nkey_signer],
    ?assertEqual(32, length(Names)),
    % The refusal of an unknown one lists exactly these.
    Message = refused(#{colour => blue}),
    [_, Listed] = binary:split(Message, <<"The options are: ">>),
    ?assertEqual(lists:sort([atom_to_binary(N) || N <- Names]), lists:sort(binary:split(Listed, <<", ">>, [global]))).

unknown_option() ->
    Message = refused(#{ping_intervall_ms => 5}),
    ?assertMatch(<<"ping_intervall_ms is not a connection option", _/binary>>, Message),
    ?assertNotEqual(nomatch, binary:match(Message, <<"ping_interval_ms">>)).

no_responders_needs_headers() ->
    ?assertNotEqual(nomatch, binary:match(refused(#{headers => false, no_responders => true}), <<"no_responders">>)).

library_validates() ->
    [
        refused(O)
     || O <- [
            #{ping_interval_ms => 0},
            #{max_pings_out => 0},
            #{handshake_timeout_ms => 0},
            #{max_subscriptions => 0},
            #{subscription_queue => 0},
            #{refusal_queue => 0},
            #{refusal_queue => weida_nats:constant(<<"MAX_REFUSAL_QUEUE">>) + 1},
            #{max_inbound_payload => 0}
        ]
    ].

durations() ->
    refused(#{ping_interval_ms => -1}),
    refused(#{handshake_timeout_ms => -1}),
    refused(#{write_timeout_ms => -1}),
    ?assertError(badarg, validate(#{ping_interval_ms => 1.5})),
    ?assertEqual(ok, validate(#{ping_interval_ms => 1})).

unbounded_queue() ->
    Max = (1 bsl 61) - 1,
    ?assertMatch(<<"subscription_queue is 0 to ", _/binary>>, refused(#{subscription_queue => 1 bsl 62})),
    refused(#{outgoing_queue => 1 bsl 62}),
    ?assertEqual(ok, validate(#{subscription_queue => Max, outgoing_queue => Max})).

c_types() ->
    refused(#{max_pings_out => 1 bsl 32}),
    refused(#{max_connect_urls => -1}),
    refused(#{max_header_entries => 1 bsl 32}),
    refused(#{max_subscriptions => -1}),
    refused(#{max_inbound_payload => 1 bsl 64}),
    ?assertEqual(ok, validate(#{max_pings_out => 16#FFFFFFFF})).

flags() ->
    ?assertError(badarg, validate(#{verbose => yes})),
    ?assertError(badarg, validate(#{echo => 1})),
    % The Python package's None: the option is not given at all.
    ?assertEqual(ok, validate(#{echo => undefined, name => undefined})).

nul() ->
    ?assertError(badarg, validate(#{name => <<"a", 0, "b">>})),
    ?assertError(badarg, validate(#{token => <<"a", 0, "b">>})),
    ?assertError(badarg, validate(#{inbox_prefix => 42})),
    ?assertError(badarg, validate(not_a_map)).

token() ->
    ?assertEqual(token, kind(#{token => <<"s3cret">>})),
    ?assertEqual(none, kind(#{})).

user_password() ->
    ?assertEqual(user_password, kind(#{user => <<"u">>, password => <<"p">>})).

jwt() ->
    ?assertEqual(jwt, kind(#{jwt => <<"eyJ">>})),
    ?assertEqual(jwt, kind(#{jwt => <<"eyJ">>, signer => self()})).

nkey() ->
    ?assertEqual(nkey, kind(#{nkey_signer => self()})).

two_forms() ->
    refused(#{token => <<"t">>, user => <<"u">>, password => <<"p">>}),
    refused(#{token => <<"t">>, jwt => <<"eyJ">>}),
    ?assertMatch(<<"a CONNECT carries one credential form", _/binary>>, refused(#{jwt => <<"eyJ">>, nkey_signer => self()})),
    % `undefined` is no form.
    ?assertEqual(token, kind(#{token => <<"t">>, jwt => undefined})).

user_without_password() ->
    ?assertNotEqual(nomatch, binary:match(refused(#{user => <<"u">>}), <<"together">>)),
    refused(#{password => <<"p">>}).

signer_without_jwt() ->
    ?assertNotEqual(nomatch, binary:match(refused(#{signer => self()}), <<"jwt">>)).

signer_is_process() ->
    ?assertError(badarg, validate(#{nkey_signer => "a name"})),
    ?assertError(badarg, validate(#{jwt => <<"eyJ">>, signer => fun(_) -> ok end})),
    ?assertEqual(ok, validate(#{nkey_signer => some_registered_name})).

extras() ->
    ?assertEqual(ok, validate(#{tls => #{verify => false}, worker_threads => 2})),
    ?assertError(badarg, validate(#{tls => not_a_map})),
    ?assertError(badarg, validate(#{worker_threads => two})),
    refused(#{worker_threads => -1}).
