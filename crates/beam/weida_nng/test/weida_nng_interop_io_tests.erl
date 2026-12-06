%% Interop: this application against the NNG C library, in both roles. The
%% peer is pynng, which bundles and builds the NNG C library itself, run as
%% a subprocess through `uv run --offline --no-project --with pynng
%% python`: the reference implementation on the wire, the same peer the
%% Python package's tests/integration/test_interop.py and the JavaScript and
%% JVM packages' interop tests measure against. Its version is asserted
%% rather than assumed.
%%
%% `--offline` keeps the suite off the network: pynng comes from uv's cache,
%% which `uv run --no-project --with pynng python -c "import pynng"` fills.
%% Where uv or a cached pynng is absent, every test here is skipped with a
%% line naming that command.
-module(weida_nng_interop_io_tests).

-include_lib("eunit/include/eunit.hrl").

%% The C library's side of each scenario, the JavaScript package's
%% test/integration/pynng-peer.py: one scenario per run, named by the first
%% argument, the URL second. It prints `ready` once its socket listens,
%% then what it received, one line each; where this side has to finish
%% reading first, it waits for its standard input to end before it closes
%% the socket. Every pynng call blocks and nothing has a timeout: the CI
%% job's budget is the hang guard.
-define(PEER, <<
    "import sys\n"
    "import time\n"
    "\n"
    "import pynng\n"
    "\n"
    "\n"
    "def wait_for_pipe(sock):\n"
    "    while not sock.pipes:\n"
    "        time.sleep(0.005)\n"
    "\n"
    "\n"
    "def say(line):\n"
    "    print(line, flush=True)\n"
    "\n"
    "\n"
    "scenario = sys.argv[1]\n"
    "url = sys.argv[2] if len(sys.argv) > 2 else None\n"
    "if scenario == 'version':\n"
    "    say(f'{pynng.__version__} {pynng.ffi.string(pynng.lib.nng_version()).decode()}')\n"
    "elif scenario == 'req-dial':\n"
    "    with pynng.Req0(dial=url) as peer:\n"
    "        peer.send(b'from C')\n"
    "        say(peer.recv().decode())\n"
    "elif scenario == 'rep-listen':\n"
    "    with pynng.Rep0(listen=url) as peer:\n"
    "        say('ready')\n"
    "        peer.send(b're:' + peer.recv())\n"
    "        sys.stdin.read()\n"
    "elif scenario == 'pub-listen':\n"
    "    with pynng.Pub0(listen=url) as peer:\n"
    "        say('ready')\n"
    "        wait_for_pipe(peer)\n"
    "        peer.send(b'sports.result')\n"
    "        peer.send(b'weather.rain')\n"
    "        sys.stdin.read()\n"
    "elif scenario == 'pull-listen':\n"
    "    with pynng.Pull0(listen=url) as peer:\n"
    "        say('ready')\n"
    "        say(peer.recv().decode())\n"
    "elif scenario == 'surveyor-listen':\n"
    "    with pynng.Surveyor0(listen=url, survey_time=30000) as peer:\n"
    "        say('ready')\n"
    "        wait_for_pipe(peer)\n"
    "        peer.send(b'who is there')\n"
    "        say(peer.recv().decode())\n"
    "else:\n"
    "    raise SystemExit(f'no scenario {scenario}')\n"
>>).

-define(FILL_IT,
    "pynng is absent from uv's cache (or uv is): fill it with "
    "uv run --no-project --with pynng python -c \"import pynng\""
).

interop_test_() ->
    Tests = [
        {"the c library is the one this test claims", fun version/0},
        {"a request from the c library is answered by this binding", fun answered_here/0},
        {"a request from this binding is answered by the c library", fun answered_there/0},
        {"a publication from the c library is filtered by this subscriber", fun filtered/0},
        {"work pushed by this binding is pulled by the c library", fun pulled/0},
        {"a survey from the c library is answered by this respondent", fun surveyed/0}
    ],
    case versions() of
        undefined ->
            io:format(user, "~s: ~b tests skipped: ~s~n", [?MODULE, length(Tests), ?FILL_IT]),
            [];
        _ ->
            weida_testing:tests(Tests)
    end.

%% The peer script, written once per node to a file of its own.
script() ->
    case persistent_term:get({?MODULE, script}, none) of
        none ->
            Path = filename:join(
                os:getenv("TMPDIR", "/tmp"),
                "weida-nng-pynng-peer-" ++ integer_to_list(erlang:unique_integer([positive])) ++ "-" ++
                    os:getpid() ++ ".py"
            ),
            ok = file:write_file(Path, ?PEER),
            persistent_term:put({?MODULE, script}, Path),
            Path;
        Path ->
            Path
    end.

%% pynng's version and its C library's, or `undefined` where the peer does
%% not run: probed once per node.
versions() ->
    case persistent_term:get({?MODULE, versions}, none) of
        none ->
            Versions = probe(),
            persistent_term:put({?MODULE, versions}, Versions),
            Versions;
        Versions ->
            Versions
    end.

probe() ->
    case os:find_executable("uv") of
        false ->
            undefined;
        _ ->
            case lines(peer(["version"]), []) of
                {0, [Line | _]} -> Line;
                _ -> undefined
            end
    end.

%% The C library's side of one scenario, as a port: its standard output
%% line by line, its exit status at the end; standard error joins the
%% output, so a failure shows it.
peer(Args) ->
    open_port({spawn_executable, os:find_executable("uv")}, [
        {args, ["run", "--offline", "--no-project", "--with", "pynng", "python", script() | Args]},
        {line, 4096},
        exit_status,
        stderr_to_stdout,
        use_stdio,
        binary
    ]).

%% Every line Port prints until it exits, and its status.
lines(Port, Acc) ->
    receive
        {Port, {data, {eol, Line}}} -> lines(Port, [Line | Acc]);
        {Port, {data, {noeol, Part}}} -> lines(Port, [Part | Acc]);
        {Port, {exit_status, Status}} -> {Status, lists:reverse(Acc)}
    end.

%% The next line Port prints that is not uv's own (a warning goes to the
%% shared output too); a peer that exits first fails the test with what it
%% printed.
line(Port) ->
    line(Port, []).

line(Port, Seen) ->
    receive
        {Port, {data, {eol, <<"warning: ", _/binary>> = Line}}} -> line(Port, [Line | Seen]);
        {Port, {data, {eol, Line}}} -> Line;
        {Port, {exit_status, Status}} -> erlang:error({peer_exited, Status, lists:reverse(Seen)})
    end.

%% Waits for the peer to end by itself, successfully.
ended(Port) ->
    ?assertMatch({0, _}, lines(Port, [])).

%% A loopback address nobody is listening on, released before it is
%% dialled: pynng's listeners take a concrete port.
free_url() ->
    {ok, Probe} = gen_tcp:listen(0, [{ip, {127, 0, 0, 1}}]),
    {ok, Port} = inet:port(Probe),
    ok = gen_tcp:close(Probe),
    iolist_to_binary(io_lib:format("tcp://127.0.0.1:~b", [Port])).

version() ->
    [_Pynng, Nng] = string:split(versions(), " "),
    ?assertMatch(<<"1.", _/binary>>, Nng).

answered_here() ->
    % This binding bound, NNG dialling.
    Context = weida_nng_io:context(),
    Server = weida_nng_io:socket(rep, Context),
    {ok, Url} = weida_nng:socket_listen(Server, <<"tcp://127.0.0.1:0">>, infinity),
    Peer = peer(["req-dial", binary_to_list(Url)]),
    ?assertEqual(<<"from C">>, weida_nng_io:received(Server, "the request from C")),
    ok = weida_nng:socket_send(Server, <<"from Erlang">>, infinity),
    ?assertEqual(<<"from Erlang">>, line(Peer)),
    ended(Peer),
    {ok, _} = weida_nng_io:shutdown(Context).

answered_there() ->
    % NNG bound, this binding dialling.
    Context = weida_nng_io:context(),
    Url = free_url(),
    Peer = peer(["rep-listen", binary_to_list(Url)]),
    ?assertEqual(<<"ready">>, line(Peer)),
    Client = weida_nng_io:socket(req, Context),
    {ok, _} = weida_nng:socket_dial(Client, Url, infinity),
    ok = weida_nng:socket_send(Client, <<"ping">>, infinity),
    ?assertEqual(<<"re:ping">>, weida_nng_io:received(Client, "the answer from C")),
    port_close(Peer),
    {ok, _} = weida_nng_io:shutdown(Context).

filtered() ->
    Context = weida_nng_io:context(),
    Url = free_url(),
    Peer = peer(["pub-listen", binary_to_list(Url)]),
    ?assertEqual(<<"ready">>, line(Peer)),
    Subscriber = weida_nng_io:socket(sub, Context, #{subscribe => <<"weather.">>}),
    {ok, _} = weida_nng:socket_dial(Subscriber, Url, infinity),
    ?assertEqual(<<"weather.rain">>, weida_nng_io:received(Subscriber, "the publication from C")),
    ?assertEqual(1, weida_nng:sub_socket_discarded(Subscriber)),
    port_close(Peer),
    {ok, _} = weida_nng_io:shutdown(Context).

pulled() ->
    Context = weida_nng_io:context(),
    Url = free_url(),
    Peer = peer(["pull-listen", binary_to_list(Url)]),
    ?assertEqual(<<"ready">>, line(Peer)),
    Pusher = weida_nng_io:socket(push, Context),
    {ok, _} = weida_nng:socket_dial(Pusher, Url, infinity),
    ok = weida_nng:socket_send(Pusher, <<"task">>, infinity),
    ?assertEqual(<<"task">>, line(Peer)),
    ended(Peer),
    {ok, _} = weida_nng_io:shutdown(Context).

surveyed() ->
    Context = weida_nng_io:context(),
    Url = free_url(),
    Peer = peer(["surveyor-listen", binary_to_list(Url)]),
    ?assertEqual(<<"ready">>, line(Peer)),
    Respondent = weida_nng_io:socket(respondent, Context),
    {ok, _} = weida_nng:socket_dial(Respondent, Url, infinity),
    ?assertEqual(<<"who is there">>, weida_nng_io:received(Respondent, "the survey from C")),
    ok = weida_nng:socket_send(Respondent, <<"here">>, infinity),
    ?assertEqual(<<"here">>, line(Peer)),
    ended(Peer),
    {ok, _} = weida_nng_io:shutdown(Context).
