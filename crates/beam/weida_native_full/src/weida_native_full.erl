%% libweida_full, weida and every protocol library (mqtt, amqp, nats, nng,
%% zmq, http) in one native library, and no Erlang but its version and where
%% it is. The NIF of each weida application opens it in place of the
%% application's own library when this application is present at exactly
%% that application's version (weida_core_loader), so every NIF of a node
%% opens the one library and shares its instance
%% (crates/beam/shared/README.md, "The loader rule").
-module(weida_native_full).

-export([version/0, library_path/0]).

%% The version this application was built at, the workspace version: the
%% version of its libweida_full.
-spec version() -> binary().
version() ->
    weida_core_loader:app_vsn(weida_native_full).

%% The absolute path of libweida_full for this platform,
%% priv/<platform>/libweida_full.<so|dylib>, the same on every call. Raises
%% {weida_native_full, Reason} when the application carries none for this
%% platform.
-spec library_path() -> binary().
library_path() ->
    Platform = weida_core_loader:platform(),
    Path = filename:join([
        weida_core_loader:priv_dir(weida_native_full),
        Platform,
        weida_core_loader:library_file("weida_full")
    ]),
    case filelib:is_regular(Path) of
        true ->
            list_to_binary(Path);
        false ->
            erlang:error(
                {weida_native_full,
                    iolist_to_binary([
                        "weida_native_full carries no libweida_full for ",
                        Platform,
                        "; it carries the platforms it was built on (linux-amd64 and linux-arm64 when published)"
                    ])}
            )
    end.
