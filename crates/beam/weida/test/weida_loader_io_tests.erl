%% The integration tier of the loader rule (weida_core_loader), each test in
%% a peer node of its own, where weida_nif is not loaded yet, beside a
%% stand-in weida_native_full compiled here: one of another version is
%% ignored, and a library the NIF's stub refuses fails the NIF's load with
%% the stub's message, logged whole. The combination (crates/beam/shared/
%% combine.sh) runs the rule with the real weida_native_full.
-module(weida_loader_io_tests).

-include_lib("eunit/include/eunit.hrl").

%% Run in the peer node.
-export([load_logging/0]).

weida_loader_io_test_() ->
    weida_testing:tests([
        {"a weida_native_full of another version is ignored", fun other_version/0},
        {"a library the stub refuses fails the load, naming why", fun refused/0}
    ]).

other_version() ->
    with_peer(<<"0.0.0-another">>, <<"/nonexistent/libweida_full">>, fun(Peer) ->
        ?assertEqual(weida_core_loader:app_vsn(weida), peer:call(Peer, weida, version, [])),
        % weida's own libweida, in priv/<platform>/ of weida as the peer finds it.
        Own = filename:join([
            peer:call(Peer, weida_core_loader, priv_dir, [weida]),
            weida_core_loader:platform(),
            weida_core_loader:library_file("weida")
        ]),
        ?assertEqual(list_to_binary(Own), peer:call(Peer, weida, library_path, []))
    end).

refused() ->
    % weida_native_full at weida's version, naming a file that is no library.
    NotALibrary = list_to_binary(code:which(weida_nif)),
    with_peer(weida_core_loader:app_vsn(weida), NotALibrary, fun(Peer) ->
        {Loaded, Logged} = peer:call(Peer, ?MODULE, load_logging, []),
        ?assertEqual({error, on_load_failure}, Loaded),
        ?assertNotEqual(nomatch, string:find(Logged, "did not open its C library")),
        ?assertNotEqual(nomatch, string:find(Logged, NotALibrary))
    end).

%% In the peer: loads weida_nif and returns the result with the text of
%% what the load logged about its C library.
load_logging() ->
    Self = self(),
    ok = logger:add_primary_filter(weida_test_capture, {
        fun(#{msg := Msg} = Event, To) ->
            To ! {logged, Msg},
            Event
        end,
        Self
    }),
    Loaded = code:ensure_loaded(weida_nif),
    {Loaded, logged()}.

logged() ->
    receive
        {logged, {Format, Args}} when is_list(Format) ->
            Text = lists:flatten(io_lib:format(Format, Args)),
            case string:find(Text, "weida NIF") of
                nomatch -> logged();
                _ -> Text
            end;
        {logged, _} ->
            logged()
    end.

%% Runs Test with a peer node holding this node's code path and a
%% weida_native_full that reports Version and LibraryPath.
with_peer(Version, LibraryPath, Test) ->
    {ok, Peer, _} = peer:start_link(#{
        connection => standard_io, args => ["-pa" | code:get_path()]
    }),
    try
        {ok, Module, Binary} = compile:forms(native_full(Version, LibraryPath)),
        {module, Module} =
            peer:call(Peer, code, load_binary, [Module, "weida_native_full.erl", Binary]),
        Test(Peer)
    after
        peer:stop(Peer)
    end.

native_full(Version, LibraryPath) ->
    Source = io_lib:format(
        "-module(weida_native_full).~n"
        "-export([version/0, library_path/0]).~n"
        "version() -> ~p.~n"
        "library_path() -> ~p.~n",
        [Version, LibraryPath]
    ),
    {ok, Tokens, _} = erl_scan:string(lists:flatten(Source)),
    [Form || Part <- split_forms(Tokens, []), {ok, Form} <- [erl_parse:parse_form(Part)]].

split_forms([], []) ->
    [];
split_forms([{dot, _} = Dot | Rest], Acc) ->
    [lists:reverse([Dot | Acc]) | split_forms(Rest, [])];
split_forms([Token | Rest], Acc) ->
    split_forms(Rest, [Token | Acc]).
