%% The test application of the integration tier: a server loop written the
%% way a program writes it, answering every exchange its server takes, each
%% in a process of its own, until the server closes. The Python package's
%% tests/integration/apps.py.
%%
%%   /three     `abc`, naming the method, path, version and scheme it saw
%%              in fields;
%%   /echo      the request body collected under 8 MiB, with the request's
%%              x-in field answered as x-out;
%%   /stream    `one`, `two`, `three` as three writes with no length, then
%%              the trailer x-end: done;
%%   /trailers  the request body read by chunks, and its x-in trailer
%%              answered as the body;
%%   /forget    an exchange nobody answers (the 500 of a dropped one);
%%   /refuse    a status the library refuses, which fails the respond;
%%   else       404.
%%
%% It takes the exchanges with server_accept/2 in a loop (`accept`) or as
%% the messages of server_deliver/2 (`deliver`). What a handler saw that it
%% should not have (an unexpected failure) is what stop/1 returns, which
%% every test asserts empty.
-module(weida_http_app).

-export([start/0, start/1, start/2, start_on/2, stop/1, refused/1, pattern/1, base/1]).

-include_lib("eunit/include/eunit.hrl").

%% Every position distinct enough that a reordered or truncated echo cannot
%% compare equal.
pattern(N) -> list_to_binary([I rem 251 || I <- lists:seq(0, N - 1)]).

start() -> start(#{}, accept).

start(Options) -> start(Options, accept).

%% A plain server on loopback with the application running:
%% {Server, App, Port}.
start(Options, Mode) ->
    {ok, Server} = weida_http:server_new(Options),
    {ok, {_, Port}} = weida_http:server_bind_tcp(Server, <<"127.0.0.1:0">>, infinity),
    {Server, start_on(Server, Mode), Port}.

%% The application on a server bound already.
start_on(Server, Mode) ->
    Pid = spawn_link(fun() -> coordinate(Server, Mode) end),
    #{pid => Pid, server => Server}.

base(Port) -> iolist_to_binary(["http://127.0.0.1:", integer_to_list(Port)]).

%% Closes the server and returns, once the application left its loop and
%% every handler ended, what went wrong in them.
stop(#{pid := Pid, server := Server}) ->
    ?assertEqual(ok, weida_http:server_close(Server, infinity)),
    Ref = make_ref(),
    Pid ! {stop, self(), Ref},
    weida_testing:await("the application to leave its loop", Ref).

%% The failures of the respond of /refuse, once there is one: the library
%% answers the client 500 before the failed respond returns to the
%% handler, so the client can see its response first.
refused(#{pid := Pid}) ->
    Ref = make_ref(),
    Pid ! {refused, self(), Ref},
    weida_testing:await("the handler to record the refusal", Ref).

coordinate(Server, accept) ->
    Self = self(),
    spawn_link(fun() -> accept_loop(Server, Self) end),
    loop(#{server => Server, running => 0, ended => false, errors => [], refused => [], stoppers => [], waiters => []});
coordinate(Server, deliver) ->
    {ok, _Pump} = weida_http:server_deliver(Server, self()),
    loop(#{server => Server, running => 0, ended => false, errors => [], refused => [], stoppers => [], waiters => []}).

%% server_accept/2 in a loop, each exchange handed on as server_deliver/2
%% sends it.
accept_loop(Server, To) ->
    case weida_http:server_accept(Server, infinity) of
        {ok, _} = Taken ->
            To ! {weida_http_exchange, Server, Taken},
            accept_loop(Server, To);
        End ->
            To ! {weida_http_exchange, Server, End}
    end.

loop(#{server := Server} = S) ->
    receive
        {weida_http_exchange, Server, {ok, Exchange}} ->
            Self = self(),
            spawn_link(fun() -> Self ! {handled, handled(Exchange)} end),
            loop(S#{running := maps:get(running, S) + 1});
        {weida_http_exchange, Server, {error, #{kind := 'ConnectionClosed'}}} ->
            check(S#{ended := true});
        {weida_http_exchange, Server, Other} ->
            check(S#{ended := true, errors := [{accept, Other} | maps:get(errors, S)]});
        {handled, ok} ->
            check(S#{running := maps:get(running, S) - 1});
        {handled, {refused, Failure}} ->
            Refused = [Failure | maps:get(refused, S)],
            [From ! {Ref, Refused} || {From, Ref} <- maps:get(waiters, S)],
            check(S#{running := maps:get(running, S) - 1, refused := Refused, waiters := []});
        {handled, Failed} ->
            check(S#{running := maps:get(running, S) - 1, errors := [Failed | maps:get(errors, S)]});
        {refused, From, Ref} ->
            case maps:get(refused, S) of
                [] ->
                    loop(S#{waiters := [{From, Ref} | maps:get(waiters, S)]});
                Refused ->
                    From ! {Ref, Refused},
                    loop(S)
            end;
        {stop, From, Ref} ->
            check(S#{stoppers := [{From, Ref} | maps:get(stoppers, S)]})
    end.

check(#{ended := true, running := 0, stoppers := [_ | _] = Stoppers, errors := Errors}) ->
    [From ! {Ref, lists:reverse(Errors)} || {From, Ref} <- Stoppers],
    ok;
check(S) ->
    loop(S).

handled(Exchange) ->
    try handle(Exchange) of
        Result -> Result
    catch
        Class:Reason:Stack -> {failed, maps:get(path, Exchange), Class, Reason, Stack}
    after
        weida_http:drop(Exchange)
    end.

handle(#{path := <<"/three">>} = E) ->
    ok = weida_http:responder_respond_bytes(E, 200, three_fields(E), <<"abc">>, infinity);
handle(#{path := <<"/echo">>, headers := Headers} = E) ->
    {ok, Body} = weida_http:body_reader_collect(E, 8 bsl 20, infinity),
    Out =
        case weida_http:fields_get(Headers, <<"x-in">>) of
            undefined -> [];
            In -> [{<<"x-out">>, In}]
        end,
    ok = weida_http:responder_respond_bytes(E, 200, Out, Body, infinity);
handle(#{path := <<"/stream">>} = E) ->
    {ok, Writer} = weida_http:responder_respond(E, 200, undefined, infinity),
    [ok = weida_http:body_writer_write(Writer, Part, infinity) || Part <- [<<"one">>, <<"two">>, <<"three">>]],
    ok = weida_http:body_writer_finish_with_trailers(Writer, [{<<"x-end">>, <<"done">>}], infinity);
handle(#{path := <<"/trailers">>} = E) ->
    ok = drain(E),
    Answer =
        case weida_http:body_reader_trailers(E) of
            undefined -> <<"none">>;
            Trailers -> weida_http:fields_get(Trailers, <<"x-in">>, <<>>)
        end,
    ok = weida_http:responder_respond_bytes(E, 200, undefined, Answer, infinity);
handle(#{path := <<"/forget">>}) ->
    ok;
handle(#{path := <<"/refuse">>} = E) ->
    case weida_http:responder_respond_bytes(E, 1000, undefined, undefined, infinity) of
        {error, Failure} -> {refused, Failure};
        Other -> {failed, <<"/refuse">>, answered, Other, []}
    end;
handle(E) ->
    ok = weida_http:responder_respond_bytes(E, 404, undefined, <<>>, infinity).

three_fields(#{method := Method, path := Path, version := Version, scheme := Scheme}) ->
    [
        {<<"x-method">>, Method},
        {<<"x-path">>, Path},
        {<<"x-version">>, atom_to_binary(Version)},
        {<<"x-scheme">>, atom_to_binary(Scheme)}
    ].

drain(E) ->
    case weida_http:body_reader_chunk(E, infinity) of
        {ok, _} -> drain(E);
        eof -> ok
    end.
