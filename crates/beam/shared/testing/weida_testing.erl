%% Test code for the EUnit tests of every application of crates/beam, as
%% crates/jvm/shared/testing and crates/js/shared/testing are for theirs:
%% compiled into each application's test profile (its rebar.config's
%% extra_src_dirs), never into a package.
%%
%% Waits that report instead of killing (AGENTS.md): a test has no hard time
%% limit on a real clock, because a limit that fires on a loaded machine
%% turns a healthy test red. Every wait here takes an expected time; past
%% it, and at every further multiple of it, it prints what it is still
%% waiting for and goes on waiting. The hang guard is the CI job's budget.
%% tests/1 gives each test the longest time limit EUnit takes and reports a
%% test that runs past its expected time the same way.
%%
%% TLS material (tls_material/0) is made with the `openssl` command line, as
%% the JVM's TlsMaterial and the JavaScript tls-material.js make it.
-module(weida_testing).

-export([
    tests/1,
    expected_seconds/0,
    within/2,
    await/2,
    until/2,
    until_waiting/1,
    until_dead/1,
    async/1,
    spawn_async/1,
    tls_material/0,
    client_subject/0
]).

%% The expected time of a wait, in seconds.
-define(EXPECTED, 10).

%% EUnit takes only a number of seconds and caps it at 2^32 - 1 ms: the
%% longest limit it knows, about 49 days, which only the CI job's budget
%% ever reaches.
-define(NO_LIMIT, 4294967).

-spec expected_seconds() -> pos_integer().
expected_seconds() -> ?EXPECTED.

%% EUnit tests of [{Title, Fun}]: each without a limit of its own, and
%% reported as still running at every multiple of the expected time.
-spec tests([{string(), fun(() -> term())}]) -> list().
tests(Tests) ->
    [{Title, {timeout, ?NO_LIMIT, fun() -> reporting(Title, Test) end}} || {Title, Test} <- Tests].

reporting(Title, Test) ->
    Self = self(),
    Reporter = spawn_link(fun() -> report_loop(Self, "the test \"" ++ Title ++ "\"", 1) end),
    try
        Test()
    after
        unlink(Reporter),
        exit(Reporter, kill)
    end.

report_loop(Watched, What, N) ->
    Monitor = monitor(process, Watched),
    receive
        {'DOWN', Monitor, process, Watched, _} -> ok
    after ?EXPECTED * 1000 ->
        demonitor(Monitor, [flush]),
        report(What, N),
        report_loop(Watched, What, N + 1)
    end.

report(What, N) ->
    io:format(user, "still waiting for ~s: past ~b x its expected ~b s~n", [What, N, ?EXPECTED]).

%% Fun's value, computed in a process of its own, reporting at every
%% multiple of the expected time; its exception is raised here.
-spec within(string(), fun(() -> T)) -> T.
within(What, Fun) ->
    Ref = make_ref(),
    Self = self(),
    {Pid, Monitor} = spawn_monitor(fun() ->
        Self !
            {Ref,
                try
                    {value, Fun()}
                catch
                    Class:Reason:Stack -> {raised, Class, Reason, Stack}
                end}
    end),
    Result = await_value(What, Ref, 1),
    receive
        {'DOWN', Monitor, process, Pid, _} -> ok
    end,
    case Result of
        {value, Value} -> Value;
        {raised, Class, Reason, Stack} -> erlang:raise(Class, Reason, Stack)
    end.

%% The value a spawn_async/1 process sent with Ref, reporting at every
%% multiple of the expected time.
-spec await(string(), reference()) -> term().
await(What, Ref) ->
    await_value(What, Ref, 1).

await_value(What, Ref, N) ->
    receive
        {Ref, Value} -> Value
    after ?EXPECTED * 1000 ->
        report(What, N),
        await_value(What, Ref, N + 1)
    end.

%% Returns once Condition() is true, asking it every 10 ms, reporting at
%% every multiple of the expected time: for a state nothing signals.
-spec until(string(), fun(() -> boolean())) -> ok.
until(What, Condition) ->
    until(What, Condition, erlang:monotonic_time(millisecond), 0).

until(What, Condition, Start, Reported) ->
    case Condition() of
        true ->
            ok;
        false ->
            N = (erlang:monotonic_time(millisecond) - Start) div (?EXPECTED * 1000),
            N > Reported andalso report(What, N),
            receive
            after 10 -> ok
            end,
            until(What, Condition, Start, max(N, Reported))
    end.

%% Until Pid waits in weida_core's `receive` for a descriptor.
-spec until_waiting(pid()) -> ok.
until_waiting(Pid) ->
    until_waiting(Pid, erlang:monotonic_time(millisecond), 0).

until_waiting(Pid, Start, Reported) ->
    case erlang:process_info(Pid, [current_function, status]) of
        [{current_function, {weida_core, F, _}}, {status, waiting}] when
            F =:= wait_ready; F =:= pump_watch
        ->
            ok;
        _ ->
            N = (erlang:monotonic_time(millisecond) - Start) div (?EXPECTED * 1000),
            N > Reported andalso report(io_lib:format("~p to wait", [Pid]), N),
            erlang:yield(),
            until_waiting(Pid, Start, max(N, Reported))
    end.

%% Until Pid has exited, reporting at every multiple of the expected time.
-spec until_dead(pid()) -> ok.
until_dead(Pid) ->
    Monitor = monitor(process, Pid),
    until_down(Pid, Monitor, 1).

until_down(Pid, Monitor, N) ->
    receive
        {'DOWN', Monitor, process, Pid, _} -> ok
    after ?EXPECTED * 1000 ->
        report(io_lib:format("~p to exit", [Pid]), N),
        until_down(Pid, Monitor, N + 1)
    end.

%% Runs Fun in a linked process that sends its value as {Ref, Value}; Ref,
%% for await/2.
-spec async(fun(() -> term())) -> reference().
async(Fun) ->
    {_, Ref} = spawn_async(Fun),
    Ref.

-spec spawn_async(fun(() -> term())) -> {pid(), reference()}.
spawn_async(Fun) ->
    Parent = self(),
    Ref = make_ref(),
    Pid = spawn_link(fun() -> Parent ! {Ref, Fun()} end),
    {Pid, Ref}.

%% ---- TLS material ----

%% The subject CN of client.pem.
-spec client_subject() -> string().
client_subject() -> "weida-beam-test-client".

%% Throwaway certificates in a fresh directory, by file name: two
%% authorities (ca, other), a server certificate for localhost and
%% 127.0.0.1, one for elsewhere.test only, and a client certificate, all
%% signed by ca, each as <name>.pem with its key <name>.key; `undefined`
%% where no `openssl` command line runs (a test then skips).
-spec tls_material() -> #{string() => file:filename()} | undefined.
tls_material() ->
    case os:find_executable("openssl") of
        false ->
            undefined;
        _ ->
            Dir = filename:join(
                os:getenv("TMPDIR", "/tmp"),
                "weida-beam-tls-" ++ integer_to_list(erlang:unique_integer([positive])) ++ "-" ++
                    os:getpid()
            ),
            ok = file:make_dir(Dir),
            authority(Dir, "ca"),
            authority(Dir, "other"),
            leaf(Dir, "server", "localhost",
                "basicConstraints=CA:FALSE\nsubjectAltName=DNS:localhost,IP:127.0.0.1\n"
                "extendedKeyUsage=serverAuth\n"),
            leaf(Dir, "elsewhere", "elsewhere.test",
                "basicConstraints=CA:FALSE\nsubjectAltName=DNS:elsewhere.test\n"
                "extendedKeyUsage=serverAuth\n"),
            leaf(Dir, "client", client_subject(),
                "basicConstraints=CA:FALSE\nextendedKeyUsage=clientAuth\n"),
            maps:from_list([
                {File, filename:join(Dir, File)}
             || File <- filelib:wildcard("*.{pem,key}", Dir)
            ])
    end.

authority(Dir, Name) ->
    openssl(Dir, [
        "req", "-x509", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1", "-nodes",
        "-keyout", Name ++ ".key", "-out", Name ++ ".pem", "-days", "30",
        "-subj", "/CN=weida test " ++ Name,
        "-addext", "basicConstraints=critical,CA:TRUE",
        "-addext", "keyUsage=critical,keyCertSign"
    ]).

leaf(Dir, Name, Subject, Extensions) ->
    ok = file:write_file(filename:join(Dir, Name ++ ".ext"), Extensions),
    openssl(Dir, [
        "req", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1", "-nodes",
        "-keyout", Name ++ ".key", "-out", Name ++ ".csr", "-subj", "/CN=" ++ Subject
    ]),
    openssl(Dir, [
        "x509", "-req", "-in", Name ++ ".csr", "-CA", "ca.pem", "-CAkey", "ca.key",
        "-CAcreateserial", "-out", Name ++ ".pem", "-days", "30", "-extfile", Name ++ ".ext"
    ]).

openssl(Dir, Args) ->
    Port = open_port({spawn_executable, os:find_executable("openssl")}, [
        {args, Args}, {cd, Dir}, exit_status, stderr_to_stdout, binary
    ]),
    case collect(Port, []) of
        {0, _} -> ok;
        {Status, Output} -> erlang:error({openssl, Args, Status, Output})
    end.

collect(Port, Acc) ->
    receive
        {Port, {data, Data}} -> collect(Port, [Acc, Data]);
        {Port, {exit_status, Status}} -> {Status, iolist_to_binary(Acc)}
    end.
