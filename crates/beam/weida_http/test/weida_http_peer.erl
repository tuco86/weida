%% A scripted peer over gen_tcp: a listening socket that reads one request
%% head per connection and answers with the bytes a test wrote, for what the
%% application's own server would never send (a close-delimited body, a
%% malformed head, a connection that drops mid-body), and a raw client for
%% what its own client would never send. The Python package's
%% tests/integration/peer.py.
-module(weida_http_peer).

-export([start/1, url/1, port/1, close/1, raw_exchange/2, header/2]).

%% Accepts connections one after another; for each, reads a request head
%% (up to the blank line), records it, sends the next script entry and
%% closes. An entry is a binary, or a list of binaries sent one after the
%% other. The listener is the caller's, so close/1 ends a script a client
%% never came for.
start(Script) ->
    {ok, Listener} = gen_tcp:listen(0, [binary, {active, false}, {ip, {127, 0, 0, 1}}, {reuseaddr, true}]),
    {ok, Port} = inet:port(Listener),
    Pid = spawn_link(fun() -> serve(Listener, Script, []) end),
    #{pid => Pid, listener => Listener, port => Port}.

url(#{port := Port}) -> iolist_to_binary(["http://127.0.0.1:", integer_to_list(Port), "/"]).

port(#{port := Port}) -> Port.

%% Closes the listener and returns the request heads the peer read, in
%% order.
close(#{pid := Pid, listener := Listener}) ->
    ok = gen_tcp:close(Listener),
    Ref = make_ref(),
    Pid ! {heads, self(), Ref},
    weida_testing:await("the scripted peer to end", Ref).

serve(Listener, [Entry | Rest], Heads) ->
    case gen_tcp:accept(Listener) of
        {ok, Socket} ->
            Head = read_head(Socket, <<>>),
            _ = [gen_tcp:send(Socket, Part) || Part <- parts(Entry)],
            _ = gen_tcp:shutdown(Socket, write),
            ok = gen_tcp:close(Socket),
            serve(Listener, Rest, [Head | Heads]);
        {error, _} ->
            serve(Listener, [], Heads)
    end;
serve(_Listener, [], Heads) ->
    receive
        {heads, From, Ref} -> From ! {Ref, lists:reverse(Heads)}
    end.

parts(Entry) when is_binary(Entry) -> [Entry];
parts(Entry) when is_list(Entry) -> Entry.

read_head(Socket, Acc) ->
    case binary:match(Acc, <<"\r\n\r\n">>) of
        nomatch ->
            case gen_tcp:recv(Socket, 0) of
                {ok, Data} -> read_head(Socket, <<Acc/binary, Data/binary>>);
                {error, _} -> Acc
            end;
        _ ->
            Acc
    end.

%% Sends Request on a fresh connection and returns everything the server
%% answered until it closed.
raw_exchange(Port, Request) ->
    {ok, Socket} = gen_tcp:connect({127, 0, 0, 1}, Port, [binary, {active, false}]),
    ok = gen_tcp:send(Socket, Request),
    Answer = read_all(Socket, <<>>),
    gen_tcp:close(Socket),
    Answer.

read_all(Socket, Acc) ->
    case gen_tcp:recv(Socket, 0) of
        {ok, Data} -> read_all(Socket, <<Acc/binary, Data/binary>>);
        {error, _} -> Acc
    end.

%% The value of the field Name (lowercase) in the head of Answer, or
%% `undefined`.
header(Answer, Name) ->
    [Head | _] = binary:split(Answer, <<"\r\n\r\n">>),
    [_StartLine | Lines] = binary:split(Head, <<"\r\n">>, [global]),
    Values = [
        string:trim(Value)
     || Line <- Lines,
        [Key, Value] <- [binary:split(Line, <<":">>)],
        string:lowercase(string:trim(Key)) =:= Name
    ],
    case Values of
        [V | _] -> V;
        [] -> undefined
    end.
