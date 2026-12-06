%% Client TLS terms as the weida applications take them (mqtt, amqp, nats,
%% http): the Erlang side of the shared C builder
%% (crates/beam/shared/c_src/tls.h), which takes the map terms/1 returns.
%% Not API: for the weida applications built on weida_core, each of which
%% documents the map its callers give.
%%
%% The map a caller gives has the keys `ca` (what the server's certificate
%% must chain to: a PEM binary, {cacertfile, Path}, {cacerts, [Der]} as ssl
%% takes it, or a list of those, added in order), `identity` (the client's
%% own certificate chain and key: {ChainPem, KeyPem}, or ssl's #{cert => Der
%% | [Der], key => {Type, Der}}), `server_name` (the name the certificate
%% must carry) and `verify` (`false` skips the check), every key optional;
%% `undefined` values are left out. A key it does not know, or a value of
%% the wrong shape, is badarg. The library judges the material itself (PEM
%% that holds no certificate, a key that is no key, a name that is neither a
%% DNS name nor an address) when the C call builds the terms.
-module(weida_core_tls).

-export([terms/1, anchors/1, identity/1, cert_pem/1, key_pem/1]).

-export_type([anchor/0, identity/0, terms/0]).

-type anchor() :: binary() | {cacertfile, iodata()} | {cacerts, [binary()]}.
-type identity() :: {iodata(), iodata()} | #{cert := binary() | [binary()], key := {atom(), binary()}}.
%% The map the shared C builder takes (tls.h, tls_client_build).
-type terms() :: #{
    ca => [{pem, binary()} | {path, iodata()}],
    identity => {iodata(), iodata()},
    server_name => iodata(),
    verify => boolean()
}.

%% The terms the shared C builder takes from a caller's TLS map: `ca` as a
%% list of {pem, Bytes} and {path, File}, `identity` as {ChainPem, KeyPem}.
-spec terms(#{atom() => term()}) -> terms().
terms(Tls) when is_map(Tls) ->
    maps:fold(
        fun
            (_Key, undefined, Acc) -> Acc;
            (ca, Anchors, Acc) -> Acc#{ca => anchors(Anchors)};
            (identity, Identity, Acc) -> Acc#{identity => identity(Identity)};
            (server_name, Name, Acc) -> Acc#{server_name => Name};
            (verify, Verify, Acc) when is_boolean(Verify) -> Acc#{verify => Verify};
            (Key, Value, _Acc) -> erlang:error(badarg, [{Key, Value}])
        end,
        #{},
        Tls
    );
terms(Other) ->
    erlang:error(badarg, [Other]).

%% Trust anchors in order, each {pem, Bytes} or {path, File}: from one
%% anchor() or a list of them.
-spec anchors(anchor() | [anchor()]) -> [{pem, binary()} | {path, iodata()}].
anchors(Anchors) when is_list(Anchors) -> [anchor(A) || A <- Anchors];
anchors(Anchor) -> [anchor(Anchor)].

anchor(Pem) when is_binary(Pem) -> {pem, Pem};
anchor({cacertfile, Path}) -> {path, Path};
anchor({cacerts, [_ | _] = Ders}) -> {pem, cert_pem(Ders)};
anchor(Other) -> erlang:error(badarg, [Other]).

%% A client identity as {ChainPem, KeyPem}.
-spec identity(identity() | [{cert | key, term()}]) -> {iodata(), iodata()}.
identity({Chain, Key}) ->
    {Chain, Key};
identity(#{cert := Cert, key := Key} = Identity) when map_size(Identity) =:= 2 ->
    {cert_pem(Cert), key_pem(Key)};
identity(Identity) when is_list(Identity) ->
    identity(maps:from_list(Identity));
identity(Other) ->
    erlang:error(badarg, [Other]).

%% ssl's `cert` (a DER certificate or a chain of them, leaf first) as PEM.
-spec cert_pem(binary() | [binary()]) -> binary().
cert_pem(Der) when is_binary(Der) ->
    cert_pem([Der]);
cert_pem(Ders) when is_list(Ders), Ders =/= [] ->
    case lists:all(fun is_binary/1, Ders) of
        true -> public_key:pem_encode([{'Certificate', D, not_encrypted} || D <- Ders]);
        false -> erlang:error(badarg, [Ders])
    end;
cert_pem(Other) ->
    erlang:error(badarg, [Other]).

%% ssl's `key` ({Type, Der}) as PEM in its own encoding: the libraries read
%% PKCS#1, SEC1 and PKCS#8.
-spec key_pem({'RSAPrivateKey' | 'ECPrivateKey' | 'PrivateKeyInfo', binary()}) -> binary().
key_pem({Type, Der}) when
    (Type =:= 'RSAPrivateKey' orelse Type =:= 'ECPrivateKey' orelse Type =:= 'PrivateKeyInfo'),
    is_binary(Der)
->
    public_key:pem_encode([{Type, Der, not_encrypted}]);
key_pem(Other) ->
    erlang:error(badarg, [Other]).
