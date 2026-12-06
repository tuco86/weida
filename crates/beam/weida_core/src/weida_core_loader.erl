%% The loader rule (plans/protocol-libraries/README.md section 1,
%% crates/beam/shared/README.md "The loader rule"): an application's NIF
%% opens libweida_full when the application weida_native_full is present at
%% exactly the application's own version, and the application's own C
%% library otherwise; a weida_native_full of another version is ignored, not
%% an error. Both live in priv/<platform>/ of their application.
%%
%% A NIF module loads itself, because erlang:load_nif/2 loads the NIF of the
%% module that calls it:
%%
%%   -on_load(init/0).
%%   init() ->
%%       {Nif, Library} = weida_core_loader:paths(weida, "weida_nif", "weida"),
%%       weida_core_loader:loaded(erlang:load_nif(Nif, Library), fun load_error/0).
%%
%% The library's path is the load_info of erlang:load_nif/2; the NIF's load
%% callback opens it through its loader stub, which refuses a library that
%% reports another version than the NIF was built for, naming both. That
%% refusal, kept by the NIF for load_error/0, is what on_load returns.
-module(weida_core_loader).

-export([
    paths/3,
    loaded/2,
    choose/3,
    app_vsn/1,
    priv_dir/1,
    platform/0,
    platform/2,
    library_file/1,
    library_file/2
]).

%% {NifPath, LibraryPath}: App's NIF `Nif` (without .so) in
%% priv/<platform>/, and the C library the loader rule picks for it, whose
%% own copy is lib<Library> in the same directory.
-spec paths(atom(), string(), string()) -> {file:filename(), binary()}.
paths(App, Nif, Library) ->
    Dir = filename:join(priv_dir(App), platform()),
    Own = filename:join(Dir, library_file(Library)),
    {filename:join(Dir, Nif), iolist_to_binary(choose(app_vsn(App), full(), Own))}.

%% What a NIF module's on_load returns for erlang:load_nif/2's result:
%% `ok`, or the load's failure, or the library's refusal the NIF kept
%% (LoadError, its load_error/0) as {error, {weida_library, Message}}. A
%% failure is also logged whole, because the code server's own report of a
%% failed on_load prints only the start of it.
-spec loaded(ok | {error, term()}, fun(() -> undefined | binary())) -> ok | {error, term()}.
loaded(ok, LoadError) ->
    case LoadError() of
        undefined -> ok;
        Message -> failed({error, {weida_library, Message}})
    end;
loaded(Failure, _LoadError) ->
    failed(Failure).

failed({error, {weida_library, Message}} = Failure) ->
    logger:error("a weida NIF did not open its C library: ~ts", [Message]),
    Failure;
failed(Failure) ->
    logger:error("a weida NIF did not load: ~tp", [Failure]),
    Failure.

%% The rule itself: Full is `absent` or {Version, LibraryPath} of
%% weida_native_full (LibraryPath a fun, asked only when it is used, whose
%% failure is not hidden); Vsn the application's version.
-spec choose(binary(), absent | {binary(), fun(() -> file:filename_all())}, file:filename_all()) ->
    file:filename_all().
choose(Vsn, {Vsn, LibraryPath}, _Own) ->
    LibraryPath();
choose(_Vsn, _Full, Own) ->
    Own.

full() ->
    case code:which(weida_native_full) of
        non_existing -> absent;
        _ -> {weida_native_full:version(), fun weida_native_full:library_path/0}
    end.

%% The version of the application App, as its .app file says (loading the
%% application when it is not loaded).
-spec app_vsn(atom()) -> binary().
app_vsn(App) ->
    case application:get_key(App, vsn) of
        {ok, Vsn} ->
            list_to_binary(Vsn);
        undefined ->
            case application:load(App) of
                ok -> ok;
                {error, {already_loaded, App}} -> ok;
                {error, Reason} -> erlang:error({weida_application, App, Reason})
            end,
            {ok, Vsn} = application:get_key(App, vsn),
            list_to_binary(Vsn)
    end.

%% App's priv directory, absolute: the paths the NIFs open and report do not
%% depend on the working directory.
-spec priv_dir(atom()) -> file:filename().
priv_dir(App) ->
    case code:priv_dir(App) of
        {error, bad_name} -> erlang:error({weida_application, App, not_in_code_path});
        Dir -> filename:absname(Dir)
    end.

%% This host's platform as priv/ names it: linux-amd64, linux-arm64,
%% darwin-arm64 (and darwin-amd64, which no job builds).
-spec platform() -> string().
platform() ->
    platform(os:type(), erlang:system_info(system_architecture)).

%% platform/0 for an os:type() and a system_architecture.
-spec platform({atom(), atom()}, string()) -> string().
platform({_, Os}, Architecture) ->
    atom_to_list(Os) ++ "-" ++ arch(Architecture).

arch("x86_64" ++ _) -> "amd64";
arch("amd64" ++ _) -> "amd64";
arch("aarch64" ++ _) -> "arm64";
arch("arm64" ++ _) -> "arm64";
arch(Other) -> hd(string:split(Other, "-")).

%% The file name of the C library Library ("weida", "weida_full") here.
-spec library_file(string()) -> string().
library_file(Library) ->
    library_file(os:type(), Library).

-spec library_file({atom(), atom()}, string()) -> string().
library_file({unix, darwin}, Library) -> "lib" ++ Library ++ ".dylib";
library_file(_, Library) -> "lib" ++ Library ++ ".so".
