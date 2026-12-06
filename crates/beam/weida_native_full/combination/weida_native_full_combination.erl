%% weida_native_full in the node of every application of crates/beam
%% (crates/beam/shared/combine.sh): its libweida_full, opened by its path as
%% a NIF's loader stub opens it (weida_consumer), reports the workspace
%% version for weida and for every protocol, whose functions it all exports.
-module(weida_native_full_combination).

-export([main/0]).

-define(PREFIXES, [
    "weida", "weida_mqtt", "weida_amqp", "weida_nats", "weida_nng", "weida_zmq", "weida_http"
]).

main() ->
    Expected = list_to_binary(os:getenv("WEIDA_WORKSPACE_VERSION")),
    Path = weida_native_full:library_path(),
    ok = weida_consumer:open(Path),
    [
        check(Reported =:= Expected, "~s: ~s_version() is ~p, not ~s", [Path, Prefix, Reported, Expected])
     || Prefix <- ?PREFIXES,
        Reported <- [weida_consumer:call_text(Prefix ++ "_version")]
    ],
    io:format("combination: ok ~s reports ~s for ~s~n", [Path, Expected, lists:join(" ", ?PREFIXES)]).

check(true, _Format, _Args) ->
    ok;
check(false, Format, Args) ->
    erlang:error({combination, iolist_to_binary(io_lib:format(Format, Args))}).
