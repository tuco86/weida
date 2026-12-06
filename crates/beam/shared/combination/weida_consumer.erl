%% A second consumer of a weida library, for the combination programs
%% (crates/beam/shared/combine.sh): weida_consumer_nif.c opens a library by
%% path as a NIF's loader stub does and calls its text functions by name.
%% mapped/0 lists the weida libraries the node maps, run/1 runs a program.
%% Test code: combine.sh builds it beside the combination programs; never in
%% a package.
-module(weida_consumer).

-export([run/1, open/1, call_text/1, real_path/1, images/0, mapped/0]).

-nifs([open/1, call_text/1, real_path/1, images/0]).

-on_load(init/0).

init() ->
    erlang:load_nif(filename:join(filename:dirname(code:which(?MODULE)), "weida_consumer_nif"), 0).

%% `erl -run weida_consumer run <module>`: runs <module>:main() and halts,
%% with status 1 and the exception printed when it raised.
-spec run([string()]) -> no_return().
run([Module]) ->
    try list_to_atom(Module):main() of
        _ -> halt(0)
    catch
        Class:Reason:Stack ->
            io:format(standard_error, "~s: ~p:~p~n~p~n", [Module, Class, Reason, Stack]),
            halt(1)
    end.

%% Opens the library at Path (dlopen, RTLD_LOCAL): the instance there is
%% when another consumer opened that file. Once per node.
-spec open(binary()) -> ok | {error, binary()}.
open(_Path) -> erlang:nif_error(nif_not_loaded).

%% Calls the library's `const char *Name(void)` on this scheduler thread.
-spec call_text(iodata()) -> binary() | undefined.
call_text(_Name) -> erlang:nif_error(nif_not_loaded).

-spec real_path(iodata()) -> binary() | undefined.
real_path(_Path) -> erlang:nif_error(nif_not_loaded).

%% The images dyld loaded, on darwin; `undefined` elsewhere.
-spec images() -> [binary()] | undefined.
images() -> erlang:nif_error(nif_not_loaded).

%% The real paths of the weida libraries the node maps (libweida and
%% libweida_<x>; the NIFs, <name>_nif.so, are not among them), sorted:
%% /proc/self/maps on Linux, dyld's image list on darwin.
-spec mapped() -> [binary()].
mapped() ->
    Files =
        case os:type() of
            {unix, linux} ->
                {ok, Maps} = file:read_file("/proc/self/maps"),
                [
                    lists:last(Fields)
                 || Line <- binary:split(Maps, <<"\n">>, [global]),
                    Fields <- [binary:split(Line, <<" ">>, [global, trim_all])],
                    length(Fields) >= 6,
                    binary:first(lists:last(Fields)) =:= $/
                ];
            {unix, darwin} ->
                images()
        end,
    lists:usort([
        real(File)
     || File <- Files,
        re:run(filename:basename(File), "^libweida(_\\w+)?\\.(so|dylib)$") =/= nomatch
    ]).

real(File) ->
    case real_path(File) of
        undefined -> File;
        Real -> Real
    end.
