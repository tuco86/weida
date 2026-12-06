%% The Hex packages of the applications of crates/beam (crates/beam/shared/
%% README.md, "Publishing"), over hex_core, Hex's own library: rebar3_hex
%% takes a package's dependencies from its lock, where a checkout dependency
%% is refused and none can be optional, so it cannot express what the loader
%% rule needs (weida_native_full optional) nor build a package whose
%% dependencies are not on Hex yet (every dry run before the first release).
%%
%% Run by publish-hex.sh as `erl -noshell -pa <ebin dirs> -run weida_hex main
%% <command> <args>`; it halts with status 0, or 1 and a message:
%%
%%   build <staged-dir> <apps-dir> <out-dir>
%%       The package of the application stage.sh wrote into <staged-dir>:
%%       <out-dir>/<name>-<version>.tar, every file of <staged-dir>. Its
%%       metadata comes from the .app.src there: name, version (the
%%       workspace version stage.sh wrote in), description, licenses, links;
%%       its requirements are the applications of `applications` that are
%%       applications of crates/beam (directories of <apps-dir>), each at
%%       exactly this version, optional where `optional_applications` names
%%       it. The tarball is unpacked again and checked (checksum, metadata,
%%       files), and its files are listed with their sizes.
%%   unpack <tarball> <dir>
%%       The contents of a package into <dir>, as Hex installs it.
%%   exists <name> <version>
%%       Prints `yes` when hex.pm has that release, `no` when it has not.
%%   publish <tarball>
%%       Publishes it to hex.pm with the API key in HEX_API_KEY.
-module(weida_hex).

-export([main/1]).

main(Args) ->
    try run(Args) of
        _ -> halt(0)
    catch
        throw:{fail, Format, FormatArgs} ->
            io:format(standard_error, "weida_hex: " ++ Format ++ "~n", FormatArgs),
            halt(1)
    end.

run(["build", Staged, Apps, Out]) ->
    build(Staged, Apps, Out);
run(["unpack", Tarball, Dir]) ->
    case hex_tarball:unpack(read(Tarball), Dir) of
        {ok, _} -> ok;
        {error, Reason} -> fail("~s: ~ts", [Tarball, hex_tarball:format_error(Reason)])
    end;
run(["exists", Name, Version]) ->
    started(),
    case hex_api_release:get(hex_core:default_config(), list_to_binary(Name), list_to_binary(Version)) of
        {ok, {200, _, _}} -> io:format("yes~n");
        {ok, {404, _, _}} -> io:format("no~n");
        Other -> fail("hex.pm answered ~p for ~s ~s", [Other, Name, Version])
    end;
run(["publish", Tarball]) ->
    Key =
        case os:getenv("HEX_API_KEY") of
            false -> fail("HEX_API_KEY is not set", []);
            "" -> fail("HEX_API_KEY is empty", []);
            K -> list_to_binary(K)
        end,
    started(),
    Config = maps:put(api_key, Key, hex_core:default_config()),
    case hex_api_release:publish(Config, read(Tarball)) of
        {ok, {201, _, _}} -> io:format("published ~s~n", [filename:basename(Tarball)]);
        {ok, {Status, _, Body}} -> fail("hex.pm refused ~s: ~b ~p", [Tarball, Status, Body]);
        {error, Reason} -> fail("publishing ~s failed: ~p", [Tarball, Reason])
    end;
run(Args) ->
    fail("usage: build <staged-dir> <apps-dir> <out-dir> | unpack <tarball> <dir> | "
        "exists <name> <version> | publish <tarball> (got ~p)", [Args]).

build(Staged, Apps, Out) ->
    [AppSrc] = filelib:wildcard(filename:join([Staged, "src", "*.app.src"])),
    {ok, [{application, App, Props}]} = file:consult(AppSrc),
    Name = atom_to_binary(App),
    Version =
        case proplists:get_value(vsn, Props) of
            V when is_list(V) -> list_to_binary(V);
            Other -> fail("~s: vsn is ~p, not the version stage.sh writes in", [AppSrc, Other])
        end,
    Ours = [list_to_atom(filename:basename(D)) || D <- filelib:wildcard(filename:join(Apps, "*")),
        filelib:is_regular(filename:join([D, "src", filename:basename(D) ++ ".app.src"]))],
    Optional = proplists:get_value(optional_applications, Props, []),
    Requirements = maps:from_list([
        {atom_to_binary(Dep), #{
            <<"app">> => atom_to_binary(Dep),
            <<"optional">> => lists:member(Dep, Optional),
            <<"requirement">> => Version,
            <<"repository">> => <<"hexpm">>
        }}
     || Dep <- proplists:get_value(applications, Props, []), lists:member(Dep, Ours)
    ]),
    Files = files(Staged),
    Metadata = #{
        <<"name">> => Name,
        <<"app">> => Name,
        <<"version">> => Version,
        <<"description">> => list_to_binary(proplists:get_value(description, Props, "")),
        <<"licenses">> => [list_to_binary(L) || L <- proplists:get_value(licenses, Props, [])],
        <<"links">> => maps:from_list([
            {list_to_binary(K), list_to_binary(U)}
         || {K, U} <- proplists:get_value(links, Props, [])
        ]),
        <<"requirements">> => Requirements,
        <<"build_tools">> => [<<"rebar3">>],
        <<"files">> => [list_to_binary(F) || {F, _} <- Files]
    },
    check(Name, Metadata),
    {ok, #{tarball := Tarball}} =
        case hex_tarball:create(Metadata, Files) of
            {ok, _} = Created -> Created;
            {error, Reason} -> fail("~s: ~ts", [Name, hex_tarball:format_error(Reason)])
        end,
    Path = filename:join(Out, binary_to_list(<<Name/binary, "-", Version/binary, ".tar">>)),
    ok = filelib:ensure_dir(Path),
    ok = file:write_file(Path, Tarball),
    verify(Path, Metadata, Files),
    report(Path, Metadata, Files, byte_size(Tarball)).

%% Every regular file below Dir, relative, sorted.
files(Dir) ->
    Relative = [F || F <- filelib:wildcard("**", Dir), filelib:is_regular(filename:join(Dir, F))],
    [{F, filename:join(Dir, F)} || F <- lists:sort(Relative)].

%% What hex.pm refuses, refused here first.
check(Name, #{<<"description">> := Description, <<"licenses">> := Licenses}) ->
    Description =:= <<>> andalso fail("~s has no description", [Name]),
    Licenses =:= [] andalso fail("~s has no license", [Name]),
    [fail("~s: ~s is no SPDX license identifier", [Name, L]) || L <- Licenses, not hex_licenses:valid(L)],
    ok.

%% Unpacks the written tarball and compares it with what went in.
verify(Path, Metadata, Files) ->
    case hex_tarball:unpack(read(Path), memory) of
        {ok, #{metadata := Unpacked, contents := Contents}} ->
            [
                maps:get(K, Unpacked, missing) =:= V orelse
                    fail("~s: metadata ~s reads back as ~p, not ~p", [Path, K, maps:get(K, Unpacked, missing), V])
             || {K, V} <- maps:to_list(maps:with([<<"name">>, <<"version">>, <<"requirements">>, <<"licenses">>], Metadata))
            ],
            [
                maps:get(F, maps:from_list(Contents), missing) =:= read(Source) orelse
                    fail("~s: ~s differs in the tarball", [Path, F])
             || {F, Source} <- Files
            ],
            length(Contents) =:= length(Files) orelse fail("~s holds ~b files, not ~b", [Path, length(Contents), length(Files)]),
            ok;
        {error, Reason} ->
            fail("~s does not unpack: ~ts", [Path, hex_tarball:format_error(Reason)])
    end.

report(Path, #{<<"requirements">> := Requirements} = Metadata, Files, Size) ->
    io:format("~s: ~s ~s, ~.2f MiB of the 16 MiB hex.pm takes~n", [
        filename:basename(Path), maps:get(<<"name">>, Metadata), maps:get(<<"version">>, Metadata),
        Size / 1048576
    ]),
    io:format("  description: ~ts~n  licenses: ~s~n", [
        maps:get(<<"description">>, Metadata), lists:join(" ", maps:get(<<"licenses">>, Metadata))
    ]),
    [io:format("  link ~ts: ~ts~n", [K, U]) || {K, U} <- lists:sort(maps:to_list(maps:get(<<"links">>, Metadata)))],
    [
        io:format("  requires ~s ~s~s~n", [Dep, R, case Optional of true -> " (optional)"; false -> "" end])
     || {Dep, #{<<"requirement">> := R, <<"optional">> := Optional}} <- lists:sort(maps:to_list(Requirements))
    ],
    [io:format("  ~10b  ~s~n", [filelib:file_size(Source), F]) || {F, Source} <- Files],
    ok.

started() ->
    {ok, _} = application:ensure_all_started([inets, ssl]),
    ok.

read(Path) ->
    case file:read_file(Path) of
        {ok, Bin} -> Bin;
        {error, Reason} -> fail("~s: ~s", [Path, file:format_error(Reason)])
    end.

fail(Format, Args) ->
    throw({fail, Format, Args}).
