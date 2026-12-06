#!/usr/bin/env escript
%% -*- erlang -*-
%%
%% The rebar.config of an application's package (crates/beam/shared/stage.sh,
%% README.md "Publishing"): the application's own, with every dependency
%% that is an application of crates/beam pinned to <version> (the package's
%% own version: the loader rule needs weida_native_full, and the shared code
%% weida_core, at exactly it) and the test profile, which names the
%% repository's shared test code, left out.
%%
%% Usage: escript package_config.escript <rebar.config> <out> <version> <apps-dir>
-mode(compile).

main([In, Out, Version, Apps]) ->
    {ok, Terms} = file:consult(In),
    Ours = [list_to_atom(filename:basename(filename:dirname(D))) || D <- filelib:wildcard(filename:join(Apps, "*/src"))],
    Pin = fun
        (Dep) when is_atom(Dep) ->
            case lists:member(Dep, Ours) of
                true -> {Dep, Version};
                false -> Dep
            end;
        (Dep) ->
            Dep
    end,
    Package = [
        case Term of
            {deps, Deps} -> {deps, [Pin(D) || D <- Deps]};
            _ -> Term
        end
     || Term <- Terms, element(1, Term) =/= profiles
    ],
    ok = file:write_file(Out, [
        "%% The rebar.config of this package, written by crates/beam/shared/stage.sh.\n",
        [io_lib:format("~tp.~n", [T]) || T <- Package]
    ]);
main(_) ->
    io:format(standard_error, "usage: escript package_config.escript <rebar.config> <out> <version> <apps-dir>~n", []),
    halt(2).
