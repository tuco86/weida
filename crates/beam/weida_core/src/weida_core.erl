%% What every weida application for Erlang and Elixir shares
%% (crates/beam/shared/README.md): waiting on a C library from a process
%% (docs/c/README.md R3, R4, R11), the results a process gives back, and a
%% handle's results delivered as messages. The loader rule is
%% weida_core_loader. Not API: for the weida applications built on it.
%%
%% Every function here takes the NIF module of the handle (`weida_nif`,
%% `weida_mqtt_nif`): the functions every NIF of crates/beam has
%% (crates/beam/shared/c_src/shared.h, SHARED_FUNCS) are its select/3,
%% select_cancel/2, keep/2, take_kept/1 and drop/1.
%%
%% No NIF call blocks a scheduler: a NIF only tries, with timeout 0, and
%% answers `again` when it would block. An Attempt is such a call, a fun
%% returning `again` or its result; the waiting functions run it in the
%% calling process until it returns anything else, and in between the
%% process waits in a `receive` for the handle's readiness descriptor, which
%% the VM's poller watches. Several processes waiting on one handle are
%% served in the order they waited. A notification may be stale; the next
%% attempt then answers `again` and the process waits again.
%%
%% A wait that times out tries once more before it returns {error,
%% timeout}: a result that arrived in the instant of the timeout is returned
%% instead, and nothing a library produced is dropped because a wait ended.
%% A result a process took but cannot hand on goes back to the handle
%% (give_back/3) for the next take (take/4), which is woken for it although
%% no descriptor turns readable: what deliver/5 uses when it stops.
-module(weida_core).

-export([wait/4, take/4, op/4, give_back/3, deliver/5, stop/1, deadline/1, remaining/1]).

-export_type([handle/0, error/0, failure/0, wait_failure/0, attempt/0, deadline/0]).

-type handle() :: reference().
%% A failure of a C call: the R9 code of the library as a snake_case atom
%% (an integer for a code the NIF does not name) under `code`, its text
%% under `message`, and the fields of the library's thread-local record.
-type error() :: #{code := atom() | integer(), message := binary(), atom() => term()}.
-type failure() :: {error, error()}.
-type wait_failure() :: {error, error() | timeout}.
-type attempt() :: fun(() -> term()).
-opaque deadline() :: infinity | {at, integer()}.

%% ---- waiting ----

%% Runs Attempt, a NIF try or op wait on H, until it returns anything but
%% `again`, waiting for H's descriptor in between, up to Timeout
%% (milliseconds, `infinity`, or a deadline/1). Returns what Attempt
%% returned, or {error, timeout}.
-spec wait(module(), handle(), attempt(), timeout() | deadline()) -> term() | {error, timeout}.
wait(Nif, H, Attempt, Timeout) ->
    loop(Nif, H, false, Attempt, deadline(Timeout)).

%% wait/4 for a take from H that results given back to H (give_back/3)
%% come first for: the most recently given back first, then Attempt.
-spec take(module(), handle(), attempt(), timeout() | deadline()) -> term() | {error, timeout}.
take(Nif, H, Attempt, Timeout) ->
    loop(Nif, H, true, kept_first(Nif, H, Attempt), deadline(Timeout)).

%% Waits for the op a NIF start function returned ({ok, Op}, or its
%% failure, returned as it is) with Wait, its op wait (a fun of the op), and
%% drops the op on every path, which cancels it when it did not finish (R3b).
-spec op(module(), {ok, handle()} | term(), fun((handle()) -> term()), timeout() | deadline()) ->
    term() | {error, timeout}.
op(Nif, {ok, Op}, Wait, Timeout) ->
    try
        wait(Nif, Op, fun() -> Wait(Op) end, Timeout)
    after
        Nif:drop(Op)
    end;
op(_Nif, Failure, _Wait, _Timeout) ->
    Failure.

%% Gives Result, a result of a take from H the process could not hand on,
%% back to H: the next take/4 returns it before asking the library, and a
%% take waiting on H now is woken for it. {error, closed} once H was dropped
%% or consumed, which keeps nothing.
-spec give_back(module(), handle(), term()) -> ok | failure().
give_back(Nif, H, Result) ->
    Nif:keep(H, Result).

%% A deadline for a Timeout in milliseconds or `infinity`; one deadline
%% stays one, so a loop of waits can share it.
-spec deadline(timeout() | deadline()) -> deadline().
deadline(infinity) ->
    infinity;
deadline({at, _} = Deadline) ->
    Deadline;
deadline(Ms) when is_integer(Ms), Ms >= 0 ->
    {at, erlang:monotonic_time(millisecond) + Ms}.

%% The milliseconds left until Deadline, 0 once it passed.
-spec remaining(deadline()) -> timeout().
remaining(infinity) ->
    infinity;
remaining({at, At}) ->
    max(0, At - erlang:monotonic_time(millisecond)).

loop(Nif, H, Kept, Attempt, Deadline) ->
    case Attempt() of
        again ->
            case watch(Nif, H, Kept, Deadline) of
                ready -> loop(Nif, H, Kept, Attempt, Deadline);
                expired -> {error, timeout};
                timeout -> last(Attempt());
                Failure -> Failure
            end;
        Result ->
            Result
    end.

%% The attempt at the deadline: an outcome of that instant wins.
last(again) -> {error, timeout};
last(Result) -> Result.

kept_first(Nif, H, Attempt) ->
    fun() ->
        case Nif:take_kept(H) of
            {ok, Result} -> Result;
            none -> Attempt()
        end
    end.

%% Waits until H's descriptor is readable (or H was dropped, or with Kept a
%% result was given back): `ready`; `timeout` once the deadline passed while
%% waiting, `expired` when it had passed before; or select/3's failure.
watch(Nif, H, Kept, Deadline) ->
    case remaining(Deadline) of
        0 ->
            expired;
        Remaining ->
            Ref = make_ref(),
            case Nif:select(H, Ref, Kept) of
                ok -> wait_ready(Nif, H, Ref, Remaining);
                ready -> ready;
                Failure -> Failure
            end
    end.

wait_ready(Nif, H, Ref, Remaining) ->
    receive
        {select, H, Ref, ready_input} ->
            leave(Nif, H, Ref),
            ready;
        {weida_closed, Ref} ->
            leave(Nif, H, Ref),
            ready
    after Remaining ->
        leave(Nif, H, Ref),
        timeout
    end.

%% Leaves H's queue of waiters, which hands H's readiness to the next one,
%% and flushes the notifications that raced with leaving.
leave(Nif, H, Ref) ->
    ok = Nif:select_cancel(H, Ref),
    flush(H, Ref).

flush(H, Ref) ->
    receive
        {select, H, Ref, _} -> flush(H, Ref);
        {weida_closed, Ref} -> flush(H, Ref)
    after 0 -> ok
    end.

%% ---- delivering as messages ----

-record(pump, {nif, h, attempt, to, monitor, tag}).

%% Takes from H (as take/4 does, with Attempt) in a process of its own,
%% linked to the caller, and sends To each result as {Tag, H, Result}: every
%% {ok, Item}, then the first result of another form (the end of the take,
%% such as {error, #{code := closed}} once H was dropped), after which it
%% ends. It ends without a message when To exits. A library's request queue
%% (mqtt AUTH, nats nonce signing, nng pipe events) is served so: each
%% request a message to the process that answers it.
-spec deliver(module(), handle(), attempt(), pid(), term()) -> {ok, pid()}.
deliver(Nif, H, Attempt, To, Tag) when is_pid(To) ->
    Pump = #pump{nif = Nif, h = H, attempt = kept_first(Nif, H, Attempt), to = To, tag = Tag},
    {ok, spawn_link(fun() -> pump(Pump#pump{monitor = monitor(process, To)}) end)}.

%% Stops a deliver/5 process: once stop/1 returned, it sends nothing more,
%% and a result it took but had not sent goes back to its handle, for the
%% next take/4 or deliver/5 (give_back/3).
-spec stop(pid()) -> ok.
stop(Pump) ->
    Monitor = monitor(process, Pump),
    Ref = make_ref(),
    Pump ! {weida_stop, self(), Ref},
    receive
        {weida_stopped, Ref} ->
            demonitor(Monitor, [flush]),
            ok;
        {'DOWN', Monitor, process, Pump, _} ->
            ok
    end.

pump(#pump{attempt = Attempt} = P) ->
    case Attempt() of
        again -> pump_watch(P);
        {ok, _} = Result -> hand_on(P, Result);
        End -> send(P, End)
    end.

%% Sends Result, unless a stop or To's exit came first: then it goes back.
hand_on(#pump{nif = Nif, h = H, to = To, monitor = Monitor} = P, Result) ->
    receive
        {weida_stop, From, Ref} ->
            _ = give_back(Nif, H, Result),
            From ! {weida_stopped, Ref};
        {'DOWN', Monitor, process, To, _} ->
            _ = give_back(Nif, H, Result),
            ok
    after 0 ->
        send(P, Result),
        pump(P)
    end.

pump_watch(#pump{nif = Nif, h = H, to = To, monitor = Monitor} = P) ->
    Ref = make_ref(),
    case Nif:select(H, Ref, true) of
        ok ->
            receive
                {select, H, Ref, ready_input} ->
                    leave(Nif, H, Ref),
                    pump(P);
                {weida_closed, Ref} ->
                    leave(Nif, H, Ref),
                    pump(P);
                {weida_stop, From, StopRef} ->
                    leave(Nif, H, Ref),
                    From ! {weida_stopped, StopRef};
                {'DOWN', Monitor, process, To, _} ->
                    leave(Nif, H, Ref)
            end;
        ready ->
            pump(P);
        Failure ->
            send(P, Failure)
    end.

send(#pump{to = To, tag = Tag, h = H}, Result) ->
    To ! {Tag, H, Result},
    ok.
