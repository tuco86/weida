%% A stand-in for a NIF module of crates/beam, for weida_core's tests: the
%% shared functions weida_core calls (select/3, select_cancel/2, keep/2,
%% take_kept/1, drop/1, attach/2, attached/1) over handles that are
%% processes of their own, no descriptors, no C. fire/1 plays a descriptor
%% turning readable.
-module(weida_core_fake).

-export([new/0, fire/1, kept/1, waiters/1, dropped/1]).
-export([select/3, select_cancel/2, keep/2, take_kept/1, drop/1, attach/2, attached/1]).

%% A handle: {fake, Pid} of the process holding its state.
new() ->
    {fake,
        spawn_link(fun() ->
            loop(#{kept => [], waiters => [], dropped => false, attached => none})
        end)}.

%% The descriptor turns readable: every waiter is notified.
fire(H) -> call(H, fire).

%% The kept results, the next one first.
kept(H) -> call(H, kept).

%% How many processes wait.
waiters(H) -> call(H, waiters).

dropped(H) -> call(H, dropped).

select(H, Ref, Kept) -> call(H, {select, self(), Ref, Kept}).
select_cancel(H, Ref) -> call(H, {select_cancel, Ref}).
keep(H, Result) -> call(H, {keep, Result}).
take_kept(H) -> call(H, take_kept).
drop(H) -> call(H, drop).
attach(H, Term) -> call(H, {attach, Term}).
attached(H) -> call(H, attached).

call({fake, Pid} = H, Request) ->
    Ref = make_ref(),
    Pid ! {call, self(), Ref, H, Request},
    receive
        {Ref, Reply} -> Reply
    end.

loop(State) ->
    receive
        {call, From, Ref, H, Request} ->
            {Reply, Next} = handle(H, Request, State),
            From ! {Ref, Reply},
            loop(Next)
    end.

handle(_H, {select, _, _, _}, #{dropped := true} = S) ->
    {{error, #{code => closed, message => <<"closed">>}}, S};
handle(_H, {select, _, _, true}, #{kept := [_ | _]} = S) ->
    {ready, S};
handle(_H, {select, Pid, Ref, Kept}, #{waiters := Ws} = S) ->
    {ok, S#{waiters := Ws ++ [{Pid, Ref, Kept}]}};
handle(_H, {select_cancel, Ref}, #{waiters := Ws} = S) ->
    {ok, S#{waiters := [W || {_, R, _} = W <- Ws, R =/= Ref]}};
handle(H, fire, #{waiters := Ws} = S) ->
    [Pid ! {select, H, Ref, ready_input} || {Pid, Ref, _} <- Ws],
    {ok, S#{waiters := []}};
handle(_H, {keep, _}, #{dropped := true} = S) ->
    {{error, #{code => closed, message => <<"closed">>}}, S};
handle(H, {keep, Result}, #{kept := Kept, waiters := Ws} = S) ->
    {Woken, Rest} = lists:partition(fun({_, _, K}) -> K end, Ws),
    [Pid ! {select, H, Ref, ready_input} || {Pid, Ref, _} <- Woken],
    {ok, S#{kept := [Result | Kept], waiters := Rest}};
handle(_H, take_kept, #{kept := [Result | Rest]} = S) ->
    {{ok, Result}, S#{kept := Rest}};
handle(_H, take_kept, S) ->
    {none, S};
handle(_H, kept, #{kept := Kept} = S) ->
    {Kept, S};
handle(_H, waiters, #{waiters := Ws} = S) ->
    {length(Ws), S};
handle(_H, dropped, #{dropped := Dropped} = S) ->
    {Dropped, S};
handle(_H, drop, #{waiters := Ws} = S) ->
    [Pid ! {weida_closed, Ref} || {Pid, Ref, _} <- Ws],
    {ok, S#{dropped := true, waiters := [], kept := [], attached := none}};
handle(_H, {attach, _}, #{dropped := true} = S) ->
    {{error, #{code => closed, message => <<"closed">>}}, S};
handle(_H, {attach, Term}, S) ->
    {ok, S#{attached := {ok, Term}}};
handle(_H, attached, #{attached := Attached} = S) ->
    {Attached, S}.
