%% The NATS server the integration tests play against, scripted in Erlang
%% (the Python package's tests/integration/scripted.py, the JVM package's
%% Scripted.java): a listener on a loopback port the kernel chose with the
%% server half written by hand, because that is the only way to assert what
%% the client put on the wire and in what order. A real nats-server proves
%% interoperability (weida_nats_interop_io_tests); this proves the sequence.
%%
%% It routes: SUB is recorded, a publication is delivered to every matching
%% subscription by the sid that subscription chose (one copy per queue
%% group), a request whose subject nobody is subscribed to gets the NATS/1.0
%% 503 answer where the client negotiated it, and UNSUB <sid> <max> stops
%% delivery at the count. None of it is client behaviour. One client at a
%% time: the owner process holds the state, a reader process per accepted
%% connection parses what the client wrote and hands each operation to the
%% owner in order, which routes it and answers PING, so a PONG follows what
%% the client wrote before its PING.
-module(weida_nats_server).

-export([start/0, start/1, port/1, close/1]).
-export([op/1, ops_until/2, rendered_until/2, render/1, connect_line/1]).
-export([respond_to/3, send/2, send_msg/4, send_info/2]).
-export([msg/4, matches/2]).

%% An INFO that offers everything this client can claim: headers, so
%% no_responders is negotiable. Each member as its raw JSON value.
-define(FULL_INFO, [
    {<<"server_id">>, <<"\"SCRIPTED\"">>},
    {<<"server_name">>, <<"\"scripted\"">>},
    {<<"version">>, <<"\"2.14.0\"">>},
    {<<"proto">>, <<"1">>},
    {<<"max_payload">>, <<"1048576">>},
    {<<"headers">>, <<"true">>}
]).

%% A server whose INFO is FULL_INFO.
start() -> start([]).

%% A server whose INFO is FULL_INFO with Members ({Name, RawJson}) added or
%% replacing the same name.
start(Members) ->
    Fields = lists:foldl(fun({K, V}, Acc) -> lists:keystore(K, 1, Acc, {K, V}) end, ?FULL_INFO, Members),
    Info = iolist_to_binary([
        <<"INFO {">>,
        lists:join(<<",">>, [[$", K, $", $:, V] || {K, V} <- Fields]),
        <<"}\r\n">>
    ]),
    {ok, Listener} = gen_tcp:listen(0, [binary, {active, false}, {ip, {127, 0, 0, 1}}, {reuseaddr, true}]),
    {ok, Port} = inet:port(Listener),
    Owner = spawn(fun() -> owner(#{listener => Listener, info => Info}) end),
    ok = gen_tcp:controlling_process(Listener, Owner),
    Owner ! accept,
    #{port => Port, owner => Owner}.

port(#{port := Port}) -> Port.

%% Ends every connection and the listener: NATS has no CLOSE verb, so a
%% server going away is the transport ending.
close(Server) -> call(Server, close).

%% The next operation the client sent, as a map with `verb` and its fields;
%% reports, never gives up.
op(#{owner := Owner}) ->
    Ref = make_ref(),
    Owner ! {next_op, self(), Ref},
    weida_testing:await("an operation of the client", Ref).

%% Operations up to and including the first with Verb. The handshake writes
%% a CONNECT and a PING before anything a test asked for, and a test that
%% cares about neither says so with this.
ops_until(Server, Verb) ->
    Op = op(Server),
    case Op of
        #{verb := Verb} -> [Op];
        _ -> [Op | ops_until(Server, Verb)]
    end.

rendered_until(Server, Verb) -> [render(Op) || Op <- ops_until(Server, Verb)].

%% The operation as one assertable line; `-` stands for an absent optional
%% argument.
render(#{verb := <<"PUB">>} = Op) ->
    iolist_to_binary([<<"PUB ">>, t(Op, subject), " ", t(Op, reply_to), " ", t(Op, payload)]);
render(#{verb := <<"HPUB">>, status := Status} = Op) ->
    S =
        case Status of
            undefined -> <<"-">>;
            _ -> integer_to_binary(Status)
        end,
    iolist_to_binary([<<"HPUB ">>, t(Op, subject), " ", t(Op, reply_to), " ", S, " ", t(Op, payload)]);
render(#{verb := <<"SUB">>, sid := Sid} = Op) ->
    iolist_to_binary([<<"SUB ">>, t(Op, subject), " ", t(Op, queue_group), " ", integer_to_binary(Sid)]);
render(#{verb := <<"UNSUB">>, sid := Sid, max_msgs := Max}) ->
    M =
        case Max of
            undefined -> <<"-">>;
            _ -> integer_to_binary(Max)
        end,
    iolist_to_binary([<<"UNSUB ">>, integer_to_binary(Sid), " ", M]);
render(#{verb := Verb}) ->
    Verb.

t(Op, Key) ->
    case maps:get(Key, Op, undefined) of
        undefined -> <<"-">>;
        Value -> Value
    end.

%% The CONNECT the client wrote, decoded, or `undefined` before one.
connect_line(Server) -> call(Server, connect).

%% Answers every request published to Subject with Payload.
respond_to(Server, Subject, Payload) -> call(Server, {respond_to, Subject, Payload}).

%% Raw octets to the client.
send(Server, Data) -> call(Server, {send, Data}).

send_msg(Server, Subject, Sid, Payload) -> send(Server, msg(Subject, Sid, Payload, undefined)).

%% An asynchronous INFO of Fields alone.
send_info(Server, Fields) -> send(Server, [<<"INFO {">>, Fields, <<"}\r\n">>]).

call(#{owner := Owner}, Request) ->
    Ref = make_ref(),
    Owner ! {call, self(), Ref, Request},
    weida_testing:await("the scripted server", Ref).

%% ---- the owner ----

owner(#{listener := Listener} = S0) ->
    receive
        accept ->
            Self = self(),
            spawn(fun() -> accept(Listener, Self) end),
            loop(S0#{
                socket => undefined,
                sockets => [],
                subscriptions => [],
                responders => [],
                ops => queue:new(),
                readers => queue:new(),
                connect => undefined
            })
    end.

accept(Listener, Owner) ->
    case gen_tcp:accept(Listener) of
        {ok, Socket} ->
            Reader = spawn(fun() ->
                receive
                    {go, S} -> read_loop(S, Owner)
                end
            end),
            ok = gen_tcp:controlling_process(Socket, Reader),
            Owner ! {accepted, Socket, Reader},
            accept(Listener, Owner);
        {error, _} ->
            ok
    end.

loop(S) ->
    receive
        {accepted, Socket, Reader} ->
            % The server speaks first: INFO before anything the client may
            % send.
            ok = gen_tcp:send(Socket, maps:get(info, S)),
            Reader ! {go, Socket},
            loop(S#{socket := Socket, sockets := [Socket | maps:get(sockets, S)], subscriptions := []});
        {op, Socket, Op} ->
            S1 = route(Socket, Op, S),
            loop(serve_readers(S1#{ops := queue:in(Op, maps:get(ops, S1))}));
        {next_op, From, Ref} ->
            loop(serve_readers(S#{readers := queue:in({From, Ref}, maps:get(readers, S))}));
        {call, From, Ref, close} ->
            gen_tcp:close(maps:get(listener, S)),
            [gen_tcp:close(Sock) || Sock <- maps:get(sockets, S)],
            From ! {Ref, ok},
            loop(S);
        {call, From, Ref, connect} ->
            From ! {Ref, maps:get(connect, S)},
            loop(S);
        {call, From, Ref, {respond_to, Subject, Payload}} ->
            From ! {Ref, ok},
            loop(S#{responders := maps:get(responders, S) ++ [{bin(Subject), bin(Payload)}]});
        {call, From, Ref, {send, Data}} ->
            From ! {Ref, gen_tcp:send(maps:get(socket, S), Data)},
            loop(S)
    end.

serve_readers(#{ops := Ops, readers := Readers} = S) ->
    case {queue:out(Ops), queue:out(Readers)} of
        {{{value, Op}, RestOps}, {{value, {From, Ref}}, RestReaders}} ->
            From ! {Ref, Op},
            serve_readers(S#{ops := RestOps, readers := RestReaders});
        _ ->
            S
    end.

bin(X) -> iolist_to_binary(X).

%% ---- reading what the client wrote ----

%% Reads until the client goes.
read_loop(Socket, Owner) ->
    case inet:setopts(Socket, [{packet, line}]) =:= ok andalso gen_tcp:recv(Socket, 0) of
        {ok, Line} ->
            try parse(Socket, strip(Line)) of
                skip ->
                    read_loop(Socket, Owner);
                Op ->
                    Owner ! {op, Socket, Op},
                    read_loop(Socket, Owner)
            catch
                throw:gone -> ok
            end;
        _ ->
            ok
    end.

%% A line without its CRLF.
strip(<<>>) ->
    <<>>;
strip(Line) ->
    case binary:last(Line) of
        $\n -> strip(binary:part(Line, 0, byte_size(Line) - 1));
        $\r -> binary:part(Line, 0, byte_size(Line) - 1);
        _ -> Line
    end.

%% `Count` octets and the CRLF after them; throws `gone` when the client
%% went.
payload(Socket, Count) ->
    case inet:setopts(Socket, [{packet, raw}]) =:= ok andalso gen_tcp:recv(Socket, Count + 2) of
        {ok, <<Data:Count/binary, "\r\n">>} -> Data;
        _ -> throw(gone)
    end.

parse(Socket, Line) ->
    case binary:split(Line, [<<" ">>, <<"\t">>], [global, trim_all]) of
        [] ->
            skip;
        [Verb0 | Args] ->
            case string:uppercase(Verb0) of
                <<"PING">> ->
                    #{verb => <<"PING">>};
                <<"PONG">> ->
                    #{verb => <<"PONG">>};
                <<"CONNECT">> ->
                    <<_:8/binary, Json/binary>> = Line,
                    #{verb => <<"CONNECT">>, connect => json:decode(Json)};
                <<"SUB">> ->
                    % SUB <subject> [queue group] <sid>
                    {Subject, Group, Sid} =
                        case Args of
                            [Sb, Sd] -> {Sb, undefined, Sd};
                            [Sb, G, Sd] -> {Sb, G, Sd}
                        end,
                    #{verb => <<"SUB">>, subject => Subject, queue_group => Group, sid => binary_to_integer(Sid)};
                <<"UNSUB">> ->
                    {Sid, Max} =
                        case Args of
                            [Sd] -> {Sd, undefined};
                            [Sd, M] -> {Sd, binary_to_integer(M)}
                        end,
                    #{verb => <<"UNSUB">>, sid => binary_to_integer(Sid), max_msgs => Max};
                <<"PUB">> ->
                    % PUB <subject> [reply-to] <#bytes>
                    {Subject, Reply, Count} =
                        case Args of
                            [Sb, C] -> {Sb, undefined, C};
                            [Sb, R, C] -> {Sb, R, C}
                        end,
                    #{
                        verb => <<"PUB">>,
                        subject => Subject,
                        reply_to => Reply,
                        payload => payload(Socket, binary_to_integer(Count))
                    };
                <<"HPUB">> ->
                    % HPUB <subject> [reply-to] <#header bytes> <#total bytes>
                    {Subject, Reply, HeaderLength, Total} =
                        case Args of
                            [Sb, H, T] -> {Sb, undefined, H, T};
                            [Sb, R, H, T] -> {Sb, R, H, T}
                        end,
                    HLen = binary_to_integer(HeaderLength),
                    <<Head:HLen/binary, Body/binary>> = payload(Socket, binary_to_integer(Total)),
                    [First | Lines] = binary:split(Head, <<"\r\n">>, [global, trim_all]),
                    <<"NATS/1.0", Tail/binary>> = First,
                    {Status, Description} =
                        case binary:split(string:trim(Tail), <<" ">>) of
                            [<<>>] -> {undefined, undefined};
                            [Code] -> {binary_to_integer(Code), undefined};
                            [Code, Text] -> {binary_to_integer(Code), Text}
                        end,
                    Headers = [
                        begin
                            [Name, Value] = binary:split(L, <<":">>),
                            {Name, string:trim(Value)}
                        end
                     || L <- Lines
                    ],
                    #{
                        verb => <<"HPUB">>,
                        subject => Subject,
                        reply_to => Reply,
                        payload => Body,
                        headers => Headers,
                        status => Status,
                        description => Description
                    };
                Other ->
                    erlang:error({unknown_operation, Other, Line})
            end
    end.

%% ---- routing, the server's side ----

route(_Socket, #{verb := <<"CONNECT">>, connect := Connect}, S) ->
    S#{connect := Connect};
route(Socket, #{verb := <<"PING">>}, S) ->
    _ = gen_tcp:send(Socket, <<"PONG\r\n">>),
    S;
route(_Socket, #{verb := <<"SUB">>, subject := Subject, queue_group := Group, sid := Sid}, S) ->
    S#{subscriptions := maps:get(subscriptions, S) ++ [#{pattern => Subject, group => Group, sid => Sid, delivered => 0, max => undefined}]};
route(_Socket, #{verb := <<"UNSUB">>, sid := Sid, max_msgs := Max}, S) ->
    Subs = lists:filtermap(
        fun
            (#{sid := Id} = Sub) when Id =:= Sid ->
                case Max =:= undefined orelse maps:get(delivered, Sub) >= Max of
                    true -> false;
                    false -> {true, Sub#{max := Max}}
                end;
            (Sub) ->
                {true, Sub}
        end,
        maps:get(subscriptions, S)
    ),
    S#{subscriptions := Subs};
route(Socket, #{verb := Verb, subject := Subject, reply_to := Reply, payload := Payload} = Op, S) when
    Verb =:= <<"PUB">>; Verb =:= <<"HPUB">>
->
    {Answered, S1} =
        lists:foldl(
            fun({Pattern, Answer}, {A, Acc}) ->
                case matches(Pattern, Subject) andalso Reply =/= undefined of
                    true ->
                        {_, Acc1} = deliver(Socket, Reply, Answer, undefined, undefined, Acc),
                        {true, Acc1};
                    false ->
                        {A, Acc}
                end
            end,
            {false, S},
            maps:get(responders, S)
        ),
    % The reply subject and the header block travel with the publication:
    % the reply subject is what a responder answers to.
    Block =
        case Op of
            #{headers := Headers, status := Status, description := Description} ->
                {Headers, Status, Description};
            #{} ->
                undefined
        end,
    {Delivered, S2} = deliver(Socket, Subject, Payload, Block, Reply, S1),
    case Delivered orelse Answered orelse Reply =:= undefined of
        true ->
            S2;
        false ->
            % No interest in the request's subject: the fast no-responder
            % answer, sent only where the client negotiated it.
            case maps:get(connect, S2) of
                #{<<"no_responders">> := true, <<"headers">> := true} ->
                    {_, S3} = deliver(Socket, Reply, <<>>, {[], 503, undefined}, undefined, S2),
                    S3;
                _ ->
                    S2
            end
    end;
route(_Socket, _Op, S) ->
    S.

%% One copy per matching subscription, one per queue group: MSG, or HMSG
%% with Block ({Headers, Status, Description}).
deliver(Socket, Subject, Payload, Block, Reply, S) ->
    {Chosen, _Groups} = lists:foldl(
        fun(#{pattern := P, group := G} = Sub, {Acc, Groups}) ->
            case matches(P, Subject) of
                false ->
                    {Acc, Groups};
                true when G =/= undefined ->
                    case lists:member(G, Groups) of
                        true -> {Acc, Groups};
                        false -> {[Sub | Acc], [G | Groups]}
                    end;
                true ->
                    {[Sub | Acc], Groups}
            end
        end,
        {[], []},
        maps:get(subscriptions, S)
    ),
    Sids = [Sid || #{sid := Sid} <- Chosen],
    [
        _ = gen_tcp:send(
            Socket,
            case Block of
                undefined -> msg(Subject, Sid, Payload, Reply);
                _ -> hmsg(Subject, Sid, Payload, Block, Reply)
            end
        )
     || Sid <- lists:reverse(Sids)
    ],
    Subs = lists:filtermap(
        fun(#{sid := Sid, delivered := D, max := Max} = Sub) ->
            case lists:member(Sid, Sids) of
                false ->
                    {true, Sub};
                true when Max =/= undefined, D + 1 >= Max ->
                    false;
                true ->
                    {true, Sub#{delivered := D + 1}}
            end
        end,
        maps:get(subscriptions, S)
    ),
    {Chosen =/= [], S#{subscriptions := Subs}}.

%% Subject matching: `*` is exactly one token, `>` one or more. The
%% server's rule, because this is the server.
matches(Pattern, Subject) ->
    tokens(binary:split(Pattern, <<".">>, [global]), binary:split(Subject, <<".">>, [global])).

tokens([<<">">>], [_ | _]) -> true;
tokens([<<"*">> | P], [_ | S]) -> tokens(P, S);
tokens([T | P], [T | S]) -> tokens(P, S);
tokens([], []) -> true;
tokens(_, _) -> false.

%% MSG <subject> <sid> [reply-to] <#bytes>
msg(Subject, Sid, Payload, Reply) ->
    P = iolist_to_binary(Payload),
    iolist_to_binary([
        <<"MSG ">>, Subject, " ", integer_to_binary(Sid), reply(Reply), " ",
        integer_to_binary(byte_size(P)), <<"\r\n">>, P, <<"\r\n">>
    ]).

%% HMSG <subject> <sid> [reply-to] <#header bytes> <#total bytes>
hmsg(Subject, Sid, Payload, {Headers, Status, Description}, Reply) ->
    Head = iolist_to_binary([
        <<"NATS/1.0">>,
        case Status of
            undefined -> <<>>;
            _ -> [" ", integer_to_binary(Status)]
        end,
        case Description of
            undefined -> <<>>;
            _ -> [" ", Description]
        end,
        <<"\r\n">>,
        [[Name, <<": ">>, Value, <<"\r\n">>] || {Name, Value} <- Headers],
        <<"\r\n">>
    ]),
    P = iolist_to_binary(Payload),
    iolist_to_binary([
        <<"HMSG ">>, Subject, " ", integer_to_binary(Sid), reply(Reply), " ",
        integer_to_binary(byte_size(Head)), " ", integer_to_binary(byte_size(Head) + byte_size(P)),
        <<"\r\n">>, Head, P, <<"\r\n">>
    ]).

reply(undefined) -> <<>>;
reply(Reply) -> [" ", Reply].
