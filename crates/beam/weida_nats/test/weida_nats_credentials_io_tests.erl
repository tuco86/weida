%% Credentials on the CONNECT line, and the signers that answer the
%% server's nonce. The Python package's tests/integration/test_credentials.py,
%% the JVM package's CredentialsTest, where a signer is a process: a
%% coroutine signer one that waits for another process, a raising one one
%% that exits.
%%
%% The scripted server's INFO carries a nonce, and the CONNECT it records is
%% what the client wrote. A signer is the caller's: it receives the nonce as
%% bytes, unchanged, and answers with the signature, which the library puts
%% on the line. The connect is bounded by the nonce queue being served while
%% it runs: a connect that only waited on its own descriptor would hang
%% until the queue's bound refused the request, and every test here that
%% connects is the proof that it does not.
-module(weida_nats_credentials_io_tests).

-include_lib("eunit/include/eunit.hrl").

-define(S, weida_nats_server).
-define(NONCE, <<"bm9uY2UtMTIz">>).

credentials_test_() ->
    weida_testing:tests([
        {"a token", fun token/0},
        {"a user and a password", fun user_password/0},
        {"a jwt without a signer signs nothing", fun jwt_unsigned/0},
        {"an nkey signer gets the nonce unchanged and answers a pair", fun nkey_signer/0},
        {"a jwt signer answers a bare signature", fun jwt_signer/0},
        {"a registered signer is found by its name", fun by_name/0},
        {"a signer may wait for an answer another process computes", fun waits/0},
        {"a signer may hand the request to another process", fun hands_on/0},
        {"a signer learns the end of its queue once the connect finished", fun queue_ends/0},
        {"a refused nonce fails the connect with Signature", fun refused/0},
        {"a signer that exits fails the connect with its exit reason as the cause", fun exits/0},
        {"a signer killed while it holds the request is the cause the same way", fun killed/0},
        {"an answer of the wrong shape fails the connect, its badarg the cause", fun wrong_shape/0},
        {"an nkey answer without a public key fails the connect", fun nkey_without_key/0},
        {"a nonce queue answers again with nothing waiting and closed once dropped", fun queue/0}
    ]).

%% A scripted server whose INFO asks for authentication and carries a nonce.
challenging() ->
    ?S:start([{<<"auth_required">>, <<"true">>}, {<<"nonce">>, <<"\"", ?NONCE/binary, "\"">>}]).

connect(Server, Options) ->
    weida_nats:connect(<<"127.0.0.1">>, ?S:port(Server), Options, infinity).

connect_and_close(Server, Options) ->
    {ok, C} = connect(Server, Options),
    ok = weida_nats:connection_close(C, infinity),
    weida_nats:drop(C).

%% A signer answering each request with Answer(Nonce): `{Signature}`,
%% `{Signature, PublicKey}` or `refuse`; it reports each nonce and the end
%% of its queue to Owner.
signer(Owner, Answer) ->
    spawn(fun() -> sign_loop(Owner, Answer) end).

sign_loop(Owner, Answer) ->
    receive
        {weida_nats_nonce, _Queue, {ok, Request}} ->
            Nonce = weida_nats:nonce_request_nonce(Request),
            Owner ! {nonce, self(), Nonce},
            ok =
                case Answer(Nonce) of
                    refuse -> weida_nats:nonce_request_refuse(Request);
                    {Signature} -> weida_nats:nonce_request_answer(Request, Signature);
                    {Signature, PublicKey} -> weida_nats:nonce_request_answer(Request, Signature, PublicKey)
                end,
            sign_loop(Owner, Answer);
        {weida_nats_nonce, _Queue, {error, Ended}} ->
            Owner ! {ended, self(), Ended}
    end.

nonce_seen(Signer) ->
    receive
        {nonce, Signer, Nonce} -> Nonce
    end.

%% ---- plain credentials ----

token() ->
    S = ?S:start(),
    connect_and_close(S, #{token => <<"s3cret">>}),
    ?assertMatch(#{<<"auth_token">> := <<"s3cret">>}, ?S:connect_line(S)),
    ?S:close(S).

user_password() ->
    S = ?S:start(),
    connect_and_close(S, #{user => <<"alice">>, password => <<"hunter2">>}),
    ?assertMatch(#{<<"user">> := <<"alice">>, <<"pass">> := <<"hunter2">>}, ?S:connect_line(S)),
    ?S:close(S).

jwt_unsigned() ->
    S = ?S:start(),
    connect_and_close(S, #{jwt => <<"eyJ.payload.sig">>}),
    Connect = ?S:connect_line(S),
    ?assertMatch(#{<<"jwt">> := <<"eyJ.payload.sig">>}, Connect),
    ?assertNot(is_map_key(<<"sig">>, Connect)),
    ?S:close(S).

%% ---- signers ----

nkey_signer() ->
    S = challenging(),
    Signer = signer(self(), fun(_) -> {<<"SIGNATURE">>, <<"UPUBLICKEY">>} end),
    connect_and_close(S, #{nkey_signer => Signer}),
    ?assertEqual(?NONCE, nonce_seen(Signer)),
    ?assertMatch(#{<<"sig">> := <<"SIGNATURE">>, <<"nkey">> := <<"UPUBLICKEY">>}, ?S:connect_line(S)),
    ?S:close(S).

jwt_signer() ->
    S = challenging(),
    Signer = signer(self(), fun(_) -> {<<"SIGNATURE">>} end),
    connect_and_close(S, #{jwt => <<"eyJ.payload.sig">>, signer => Signer}),
    ?assertMatch(#{<<"jwt">> := <<"eyJ.payload.sig">>, <<"sig">> := <<"SIGNATURE">>}, ?S:connect_line(S)),
    ?assertNot(is_map_key(<<"nkey">>, ?S:connect_line(S))),
    ?S:close(S).

by_name() ->
    S = challenging(),
    Signer = signer(self(), fun(_) -> {<<"SIGNATURE">>, <<"UKEY">>} end),
    true = register(weida_nats_test_signer, Signer),
    connect_and_close(S, #{nkey_signer => weida_nats_test_signer}),
    ?assertMatch(#{<<"nkey">> := <<"UKEY">>}, ?S:connect_line(S)),
    % The queue ended with the connect, and the signer with it: its name is
    % free again.
    weida_testing:until_dead(Signer),
    ?S:close(S).

waits() ->
    % The Python package's coroutine signer: here a signer may wait for
    % another process, as it is a process and not a callback.
    S = challenging(),
    Signer = signer(self(), fun(Nonce) ->
        Ref = weida_testing:async(fun() -> {<<"SIG:", Nonce/binary>>, <<"UKEY">>} end),
        weida_testing:await("the signature", Ref)
    end),
    connect_and_close(S, #{nkey_signer => Signer}),
    ?assertMatch(#{<<"sig">> := <<"SIG:", _/binary>>}, ?S:connect_line(S)),
    ?S:close(S).

hands_on() ->
    S = challenging(),
    Self = self(),
    Signer = spawn(fun() ->
        receive
            {weida_nats_nonce, _Queue, {ok, Request}} ->
                % Answered from a process that is not the signer.
                Helper = spawn(fun() ->
                    Self ! {answered, weida_nats:nonce_request_answer(Request, <<"FROM-HELPER">>, <<"UKEY">>)}
                end),
                weida_testing:until_dead(Helper),
                receive
                    {weida_nats_nonce, _, {error, _}} -> ok
                end
        end
    end),
    connect_and_close(S, #{nkey_signer => Signer}),
    receive
        {answered, Answered} -> ?assertEqual(ok, Answered)
    end,
    ?assertMatch(#{<<"sig">> := <<"FROM-HELPER">>}, ?S:connect_line(S)),
    ?S:close(S).

queue_ends() ->
    S = challenging(),
    Signer = signer(self(), fun(_) -> {<<"SIGNATURE">>, <<"UKEY">>} end),
    connect_and_close(S, #{nkey_signer => Signer}),
    receive
        {ended, Signer, Ended} -> ?assertMatch(#{kind := 'Closed'}, Ended)
    end,
    ?S:close(S).

refused() ->
    S = challenging(),
    Signer = signer(self(), fun(_) -> refuse end),
    {error, Failure} = connect(S, #{nkey_signer => Signer}),
    ?assertMatch(#{kind := 'Signature', code := signature}, Failure),
    % Refused, not exited: there is no cause.
    ?assertNot(is_map_key(cause, Failure)),
    ?S:close(S).

exits() ->
    S = challenging(),
    Signer = spawn(fun() ->
        receive
            {weida_nats_nonce, _, {ok, _Request}} -> exit(the_key_is_locked)
        end
    end),
    {error, Failure} = connect(S, #{nkey_signer => Signer}),
    ?assertMatch(#{kind := 'Signature', cause := the_key_is_locked}, Failure),
    ?S:close(S).

killed() ->
    S = challenging(),
    Self = self(),
    Signer = spawn(fun() ->
        receive
            {weida_nats_nonce, _, {ok, Request}} ->
                Self ! {holding, self(), Request},
                receive
                after infinity -> ok
                end
        end
    end),
    Ref = weida_testing:async(fun() -> connect(S, #{nkey_signer => Signer}) end),
    receive
        {holding, Signer, _Request} -> exit(Signer, kill)
    end,
    ?assertMatch({error, #{kind := 'Signature', cause := killed}}, weida_testing:await("the connect", Ref)),
    ?S:close(S).

wrong_shape() ->
    S = challenging(),
    Signer = spawn(fun() ->
        receive
            {weida_nats_nonce, _, {ok, Request}} -> weida_nats:nonce_request_answer(Request, 42)
        end
    end),
    {error, Failure} = connect(S, #{nkey_signer => Signer}),
    ?assertMatch(#{kind := 'Signature', cause := {badarg, _}}, Failure),
    ?S:close(S).

nkey_without_key() ->
    S = challenging(),
    Signer = signer(self(), fun(_) -> {<<"SIGNATURE">>} end),
    ?assertMatch({error, #{kind := 'Signature'}}, connect(S, #{nkey_signer => Signer})),
    ?S:close(S).

queue() ->
    % Its descriptor is a socket pair, which is why this is not a unit test.
    {ok, Queue} = weida_nats_nif:nonce_queue_new(30000),
    ?assertEqual(again, weida_nats_nif:nonce_queue_recv(Queue)),
    ok = weida_nats:drop(Queue),
    ?assertMatch({error, #{code := closed}}, weida_nats_nif:nonce_queue_recv(Queue)).
