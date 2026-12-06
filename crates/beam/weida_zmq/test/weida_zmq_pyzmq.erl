%% libzmq as the interop peer, through pyzmq in a Python subprocess: the
%% reference the Python package's interop suite runs against, as the
%% JavaScript package's pyzmq.js and the JVM package's Pyzmq are. Which
%% Python: the one WEIDA_ZMQ_PYTHON names (a command line, words split on
%% spaces), else `uv run --offline --no-project --with pyzmq python`, which
%% answers only from uv's cache, so a test run never downloads. Where
%% neither imports zmq, the interop tests are left out with the command that
%% makes one available.
%%
%% The peer reads one request per line on stdin and answers one line on
%% stdout, words separated by tabs, frames as hex joined by commas (the JVM
%% package's line protocol); a blocking receive blocks the peer only.
-module(weida_zmq_pyzmq).

-export([tests/3, start/0, request/2, socket/2, close/1]).

-define(PEER, <<
    "import sys\n"
    "import zmq\n"
    "import zmq.auth\n"
    "from zmq.auth.thread import ThreadAuthenticator\n"
    "\n"
    "BYTES = {'curve_serverkey', 'curve_publickey', 'curve_secretkey', 'plain_username', 'plain_password'}\n"
    "\n"
    "def frames(text):\n"
    "    return [bytes.fromhex(f) for f in text.split(',')]\n"
    "\n"
    "def main():\n"
    "    context = zmq.Context()\n"
    "    sockets = {}\n"
    "    auth = None\n"
    "    try:\n"
    "        for line in sys.stdin:\n"
    "            op, *args = line.rstrip('\\n').split('\\t')\n"
    "            try:\n"
    "                answer = []\n"
    "                if op == 'socket':\n"
    "                    socket = context.socket(getattr(zmq, args[0]))\n"
    "                    # libzmq's own blocking calls wait without a limit, as the tests' do.\n"
    "                    socket.setsockopt(zmq.RCVTIMEO, -1)\n"
    "                    socket.setsockopt(zmq.SNDTIMEO, -1)\n"
    "                    socket.setsockopt(zmq.LINGER, 0)\n"
    "                    sockets[len(sockets) + 1] = socket\n"
    "                    answer = [str(len(sockets))]\n"
    "                elif op == 'auth_plain':\n"
    "                    auth = ThreadAuthenticator(context)\n"
    "                    auth.start()\n"
    "                    auth.configure_plain(domain='*', passwords={args[0]: args[1]})\n"
    "                elif op == 'auth_curve_any':\n"
    "                    auth = ThreadAuthenticator(context)\n"
    "                    auth.start()\n"
    "                    auth.configure_curve(domain='*', location=zmq.auth.CURVE_ALLOW_ANY)\n"
    "                elif op == 'close':\n"
    "                    pass\n"
    "                else:\n"
    "                    socket = sockets[int(args[0])]\n"
    "                    if op == 'bind':\n"
    "                        socket.bind('tcp://127.0.0.1:0')\n"
    "                        answer = [socket.getsockopt(zmq.LAST_ENDPOINT).decode()]\n"
    "                    elif op == 'connect':\n"
    "                        socket.connect(args[1])\n"
    "                    elif op == 'subscribe':\n"
    "                        socket.setsockopt(zmq.SUBSCRIBE, bytes.fromhex(args[1]))\n"
    "                    elif op == 'set':\n"
    "                        name, value = args[1], args[2]\n"
    "                        setattr(socket, name, bytes.fromhex(value) if name in BYTES else int(value))\n"
    "                    elif op == 'send':\n"
    "                        socket.send_multipart(frames(args[1]))\n"
    "                    elif op == 'try_recv':\n"
    "                        ready = socket.poll(50)\n"
    "                        answer = [','.join(f.hex() for f in socket.recv_multipart()) if ready else '-']\n"
    "                    elif op == 'recv':\n"
    "                        answer = [','.join(f.hex() for f in socket.recv_multipart())]\n"
    "                    else:\n"
    "                        raise ValueError('unknown request ' + op)\n"
    "                sys.stdout.write('\\t'.join(['ok'] + answer) + '\\n')\n"
    "            except Exception as error:  # reported to the test\n"
    "                sys.stdout.write('error\\t' + type(error).__name__ + ': ' + str(error) + '\\n')\n"
    "            sys.stdout.flush()\n"
    "            if op == 'close':\n"
    "                break\n"
    "    finally:\n"
    "        if auth is not None:\n"
    "            auth.stop()\n"
    "        context.destroy(linger=0)\n"
    "\n"
    "main()\n"
>>).

-define(ABSENT,
    "pyzmq is absent: set WEIDA_ZMQ_PYTHON to a Python that imports zmq, or put pyzmq in uv's "
    "cache once with: uv run --no-project --with pyzmq python -c 'import zmq'"
).

command() ->
    case os:getenv("WEIDA_ZMQ_PYTHON", "") of
        "" -> ["uv", "run", "--offline", "--no-project", "--with", "pyzmq", "python"];
        Named -> string:lexemes(Named, " ")
    end.

%% Tests, the list of weida_testing:tests/1, where pyzmq imports (and
%% libzmq has CURVE, for Needs `curve`); otherwise none, and a line saying
%% why and what makes it present.
tests(Module, Needs, Tests) ->
    Reason =
        case {probe(), Needs} of
            {undefined, _} -> ?ABSENT;
            {{_, _, false}, curve} -> "the installed libzmq has no CURVE; it needs libsodium";
            _ -> undefined
        end,
    case Reason of
        undefined ->
            weida_testing:tests(Tests);
        _ ->
            io:format(user, "~s: ~b tests skipped: ~s~n", [Module, length(Tests), Reason]),
            []
    end.

%% {Pyzmq, Libzmq, Curve} of the peer's Python, or `undefined` where none
%% imports zmq; asked once per node.
probe() ->
    case persistent_term:get({?MODULE, probe}, none) of
        none ->
            Probe = ask(),
            persistent_term:put({?MODULE, probe}, Probe),
            Probe;
        Probe ->
            Probe
    end.

ask() ->
    case spawn_peer(["-c", "import zmq; print(zmq.__version__, zmq.zmq_version(), int(zmq.has('curve')))"]) of
        undefined ->
            undefined;
        Port ->
            case drain(Port, []) of
                {0, Output} ->
                    case string:lexemes(lists:last(string:split(string:trim(Output), "\n", all)), " ") of
                        [Pyzmq, Libzmq, Curve] -> {Pyzmq, Libzmq, Curve =:= "1"};
                        _ -> undefined
                    end;
                _ ->
                    undefined
            end
    end.

drain(Port, Output) ->
    receive
        {Port, {data, {_, Line}}} -> drain(Port, [Output, Line, "\n"]);
        {Port, {exit_status, Status}} -> {Status, unicode:characters_to_list(Output)}
    end.

spawn_peer(Args) ->
    [Program | Words] = command(),
    case os:find_executable(Program) of
        false ->
            undefined;
        Executable ->
            open_port({spawn_executable, Executable}, [
                {args, Words ++ Args}, {line, 1 bsl 16}, binary, exit_status, use_stdio
            ])
    end.

%% One pyzmq process, owned by the calling process.
start() ->
    spawn_peer(["-c", ?PEER]).

%% Sends one request and returns the words of its answer; a failure in the
%% peer fails the test.
request(Port, Words) ->
    true = port_command(Port, [lists:join($\t, Words), $\n]),
    case answer(Port, []) of
        [<<"ok">> | Answer] -> Answer;
        Other -> erlang:error({pyzmq, Words, Other})
    end.

answer(Port, Parts) ->
    receive
        {Port, {data, {noeol, Part}}} ->
            answer(Port, [Parts, Part]);
        {Port, {data, {eol, Part}}} ->
            binary:split(iolist_to_binary([Parts, Part]), <<"\t">>, [global]);
        {Port, {exit_status, Status}} ->
            erlang:error({pyzmq_ended, Status})
    end.

%% A socket of the peer, {pyzmq, Port, Id, Kind}.
socket(Port, Kind) ->
    [Id] = request(Port, [<<"socket">>, Kind]),
    {pyzmq, Port, Id, Kind}.

close(Port) ->
    [] = request(Port, [<<"close">>]),
    receive
        {Port, {exit_status, _}} -> ok
    end.
