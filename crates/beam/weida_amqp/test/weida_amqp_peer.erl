%% A scripted AMQP 1.0 peer for the integration tier: the other end of a few
%% exchanges over a loopback socket, plain (gen_tcp), TLS from the first
%% octet (ssl) or TLS layered after the TLS protocol header, as the Python
%% package's tests/integration/peer.py and the JVM package's Peer.java. Not
%% a broker: it holds no nodes and remembers nothing beyond one link, and it
%% is written by hand so the assertions are about what this package put on
%% the wire; its encoder and its reader are its own, independent of
%% weida_amqp_value. Each accepted connection runs the script in a process of
%% its own; what a script raises is collected (failures/1).
-module(weida_amqp_peer).

-export([start/1, start_tls/3, port/1, failures/1, connections/1, close/1]).
-export([
    handshake/1,
    handshake_offering/2,
    sasl/2,
    answer_begin/1,
    answer_begin/2,
    answer_attach/2,
    answer_attach/3,
    answer_attach_with/4,
    grant_credit/2,
    read_transfer/1,
    settle/2,
    send_transfer/2,
    send_transfer/3,
    send_detach/2,
    send_end/2,
    send_close/2,
    expect/2,
    expect_close/1,
    read_performative/1,
    closed/1,
    write/2
]).
-export([
    frame/2,
    described/2,
    frame/3,
    error/2,
    string/1,
    symbol/1,
    symbols/1,
    binary/1,
    uint/1,
    ushort/1,
    bool/1,
    null/0,
    data_section/1,
    value_section/1,
    fields/1
]).

-define(OPEN, 16#10).
-define(BEGIN, 16#11).
-define(ATTACH, 16#12).
-define(FLOW, 16#13).
-define(TRANSFER, 16#14).
-define(DISPOSITION, 16#15).
-define(DETACH, 16#16).
-define(END, 16#17).
-define(CLOSE, 16#18).
-define(ERROR, 16#1D).
-define(SASL_MECHANISMS, 16#40).
-define(SASL_INIT, 16#41).
-define(SASL_OUTCOME, 16#44).
-define(ACCEPTED, 16#24).
-define(DATA, 16#75).
-define(AMQP_VALUE, 16#77).

-define(HEADER, <<"AMQP", 0, 1, 0, 0>>).
-define(SASL_HEADER, <<"AMQP", 3, 1, 0, 0>>).
-define(TLS_HEADER, <<"AMQP", 2, 1, 0, 0>>).

%% A plain peer on a free loopback port; Script(Link) runs per connection.
start(Script) ->
    start(gen_tcp, [], plain, Script).

%% A TLS peer: Mode `direct` (an ssl listener, `amqps`) or `layered` (the TLS
%% protocol header in the clear, then TLS on the same socket), with the ssl
%% options Options (certfile, keyfile, and for a client certificate verify,
%% fail_if_no_peer_cert and cacertfile). Script(Link) runs on the TLS
%% socket; `tls` of the peer's notes (failures/1) holds what TLS saw.
start_tls(Script, Options, Mode) ->
    {ok, _} = application:ensure_all_started(ssl),
    case Mode of
        direct -> start(ssl, Options, direct, Script);
        layered -> start(gen_tcp, Options, layered, Script)
    end.

start(Transport, Options, Mode, Script) ->
    Parent = self(),
    Ref = make_ref(),
    Owner = spawn(fun() -> owner([], 0) end),
    ListenOptions =
        case Mode of
            layered -> [];
            _ -> Options
        end,
    Acceptor = spawn(fun() ->
        {ok, Listener} = Transport:listen(0, [
            binary, {active, false}, {ip, {127, 0, 0, 1}}, {reuseaddr, true} | ListenOptions
        ]),
        {ok, {_, Port}} = sockname(Transport, Listener),
        Parent ! {Ref, Port},
        accept(Transport, Listener, {Mode, Options}, Script, Owner)
    end),
    Port =
        receive
            {Ref, P} -> P
        end,
    #{port => Port, owner => Owner, acceptor => Acceptor}.

sockname(gen_tcp, Listener) -> inet:sockname(Listener);
sockname(ssl, Listener) -> ssl:sockname(Listener).

port(#{port := Port}) -> Port.

%% What the scripts raised so far, each {Class, Reason, Stack}.
failures(Peer) -> ask(Peer, failures).

%% How many connections were accepted.
connections(Peer) -> ask(Peer, connections).

ask(#{owner := Owner}, What) ->
    Ref = make_ref(),
    Owner ! {What, self(), Ref},
    receive
        {Ref, Value} -> Value
    end.

%% Stops accepting; a connection still running ends when its client goes.
close(#{acceptor := Acceptor}) ->
    exit(Acceptor, kill),
    ok.

owner(Failures, Connections) ->
    receive
        {failure, Failure} -> owner(Failures ++ [Failure], Connections);
        accepted -> owner(Failures, Connections + 1);
        {failures, From, Ref} -> From ! {Ref, Failures}, owner(Failures, Connections);
        {connections, From, Ref} -> From ! {Ref, Connections}, owner(Failures, Connections)
    end.

accept(Transport, Listener, Tls, Script, Owner) ->
    case transport_accept(Transport, Listener) of
        {ok, Socket} ->
            Owner ! accepted,
            Connection = spawn(fun() ->
                receive
                    go -> connection(Transport, Socket, Tls, Script, Owner)
                end
            end),
            ok = Transport:controlling_process(Socket, Connection),
            Connection ! go,
            accept(Transport, Listener, Tls, Script, Owner);
        {error, _} ->
            ok
    end.

transport_accept(gen_tcp, Listener) -> gen_tcp:accept(Listener);
transport_accept(ssl, Listener) -> ssl:transport_accept(Listener).

connection(Transport, Socket, Tls, Script, Owner) ->
    try
        Script(tls(Transport, Socket, Tls))
    catch
        Class:Reason:Stack -> Owner ! {failure, {Class, Reason, Stack}}
    after
        _ = Transport:close(Socket)
    end.

tls(gen_tcp, Socket, {plain, _}) ->
    #{transport => gen_tcp, socket => Socket};
tls(ssl, Socket, {direct, _}) ->
    {ok, Tls} = ssl:handshake(Socket),
    #{transport => ssl, socket => Tls};
tls(gen_tcp, Socket, {layered, Options}) ->
    {ok, ?TLS_HEADER} = gen_tcp:recv(Socket, 8),
    ok = gen_tcp:send(Socket, ?TLS_HEADER),
    {ok, Tls} = ssl:handshake(Socket, Options),
    #{transport => ssl, socket => Tls}.

%% ---- the exchanges ----

write(#{transport := T, socket := S}, Data) ->
    ok = T:send(S, Data).

recv(#{transport := T, socket := S}, N) ->
    {ok, Data} = T:recv(S, N),
    Data.

%% The next frame: {Channel, Type, Body}.
read_frame(Link) ->
    <<Size:32, _Doff, Type, Channel:16>> = recv(Link, 8),
    Body =
        case Size - 8 of
            0 -> <<>>;
            N -> recv(Link, N)
        end,
    {Channel, Type, Body}.

%% The next performative, past the empty frames of a keep-alive: {Code,
%% Fields, Body}, Body the whole frame body (a transfer's payload follows its
%% list).
read_performative(Link) ->
    case read_frame(Link) of
        {_, _, <<>>} ->
            read_performative(Link);
        {_, _, <<0, 16#53, Code, _/binary>> = Body} ->
            {{described, Code, Fields}, _Payload} = value(Body),
            {Code, Fields, Body}
    end.

%% Reads performatives until one of Code, and returns its fields.
expect(Link, Code) ->
    case read_performative(Link) of
        {Code, Fields, _} -> Fields;
        _ -> expect(Link, Code)
    end.

%% The SASL layer of a server that offers Mechanism and accepts the client's
%% init: returns what the client sent, {Mechanism, InitialResponse |
%% undefined}. Before handshake/1.
sasl(Link, Mechanism) ->
    ?SASL_HEADER = recv(Link, 8),
    write(Link, ?SASL_HEADER),
    Array = <<16#E0, (byte_size(Mechanism) + 3), 1, 16#A3, (byte_size(Mechanism)), Mechanism/binary>>,
    write(Link, sasl_frame(described(?SASL_MECHANISMS, [Array]))),
    {0, 1, Init} = read_frame(Link),
    {{described, ?SASL_INIT, [{symbol, Chosen} | Rest]}, <<>>} = value(Init),
    Response =
        case Rest of
            [{binary, R} | _] -> R;
            _ -> undefined
        end,
    write(Link, sasl_frame(described(?SASL_OUTCOME, [<<16#50, 0>>]))),
    {Chosen, Response}.

%% The protocol header and the `open` of a peer called "scripted-peer" with
%% max-frame-size 65536 and channel-max 15.
handshake(Link) -> handshake_offering(Link, []).

%% handshake/1 whose `open` offers Capabilities (symbols, as an array).
handshake_offering(Link, Capabilities) ->
    ?HEADER = recv(Link, 8),
    write(Link, ?HEADER),
    expect_code(Link, ?OPEN),
    Offered =
        case Capabilities of
            [] -> [];
            _ -> [null(), null(), null(), symbols(Capabilities)]
        end,
    write(Link, frame(0, described(?OPEN, [string(<<"scripted-peer">>), null(), uint(65536), ushort(15) | Offered]))).

expect_code(Link, Code) ->
    case read_performative(Link) of
        {Code, Fields, _} -> Fields;
        {Other, _, _} -> erlang:error({expected, Code, got, Other})
    end.

answer_begin(Link) -> answer_begin(Link, 400).

%% The answering `begin` on channel 4: remote-channel 0 (the client's),
%% next-outgoing-id 0, IncomingWindow, outgoing-window 400, handle-max 255.
answer_begin(Link, IncomingWindow) ->
    expect_code(Link, ?BEGIN),
    write(
        Link,
        frame(4, described(?BEGIN, [ushort(0), uint(0), uint(IncomingWindow), uint(400), uint(255)]))
    ).

answer_attach(Link, PeerIsSender) -> answer_attach(Link, PeerIsSender, undefined).

%% The answering `attach` on handle 11, in the role opposite the client's:
%% PeerIsSender is this peer's role. The name is echoed, because the answer
%% is correlated by it; `role` is a boolean where true means receiver
%% (Part 2 section 2.7.3). Settle modes mixed and first, source and target
%% "q".
answer_attach(Link, PeerIsSender, Name) ->
    answer_attach_with(
        Link, PeerIsSender, described(16#28, [string(<<"q">>)]), described(16#29, [string(<<"q">>)]), Name
    ),
    ok.

%% answer_attach/2 with the encoded Source and Target this peer answers
%% with; returns the fields of the client's `attach`.
answer_attach_with(Link, PeerIsSender, Source, Target) ->
    answer_attach_with(Link, PeerIsSender, Source, Target, undefined).

answer_attach_with(Link, PeerIsSender, Source, Target, Name) ->
    [ClientName | _] = Fields = expect_code(Link, ?ATTACH),
    Items = [
        string(
            case Name of
                undefined -> ClientName;
                _ -> Name
            end
        ),
        uint(11),
        bool(not PeerIsSender),
        <<16#50, 2>>,
        <<16#50, 0>>,
        Source,
        Target,
        null(),
        bool(false),
        case PeerIsSender of
            true -> uint(0);
            false -> null()
        end
    ],
    write(Link, frame(4, described(?ATTACH, Items))),
    Fields.

%% A `flow` carrying Credit for handle 11, for a client that is the sender.
grant_credit(Link, Credit) ->
    write(
        Link,
        frame(
            4,
            described(?FLOW, [
                uint(0), uint(400), uint(0), uint(400), uint(11), uint(0), uint(Credit), uint(0), bool(false), bool(false)
            ])
        )
    ).

%% The next `transfer`'s payload.
read_transfer(Link) ->
    {?TRANSFER, _Fields, Body} = read_performative(Link),
    {_, Payload} = value(Body),
    Payload.

%% A settled `disposition` of delivery 0 from the receiver, with the
%% outcome of descriptor Outcome.
settle(Link, Outcome) ->
    Items = [bool(true), uint(0), null(), bool(true), described(Outcome, [])],
    write(Link, frame(4, described(?DISPOSITION, Items))).

send_transfer(Link, Payload) -> send_transfer(Link, Payload, false).

%% A `transfer` on handle 11 with the next delivery-id and the tag t-<id>.
send_transfer(Link, Payload, Settled) ->
    Id =
        case get(delivery_id) of
            undefined -> 0;
            N -> N
        end,
    put(delivery_id, Id + 1),
    Items = [
        uint(11),
        uint(Id),
        binary(<<"t-", (integer_to_binary(Id))/binary>>),
        uint(0),
        bool(Settled),
        bool(false)
    ],
    write(Link, frame(4, described(?TRANSFER, Items), Payload)).

%% A closing `detach` of handle 11 with Error (error/2, or null()).
send_detach(Link, Error) ->
    write(Link, frame(4, described(?DETACH, [uint(11), bool(true), Error]))).

send_end(Link, Error) ->
    write(Link, frame(4, described(?END, [Error]))).

send_close(Link, Error) ->
    write(Link, frame(0, described(?CLOSE, [Error]))).

%% Reads until the client's `close` and answers it.
expect_close(Link) ->
    expect(Link, ?CLOSE),
    write(Link, frame(0, described(?CLOSE, [null()]))).

%% Returns once the client closed the socket.
closed(#{transport := T, socket := S} = Link) ->
    case T:recv(S, 0) of
        {ok, _} -> closed(Link);
        {error, _} -> ok
    end.

%% ---- encoding ----

frame(Channel, Body) -> frame(Channel, Body, <<>>).

%% One AMQP frame (type 0, Part 2 section 2.3.1); a payload follows its
%% performative.
frame(Channel, Body, Payload) ->
    B = iolist_to_binary([Body, Payload]),
    <<(8 + byte_size(B)):32, 2, 0, Channel:16, B/binary>>.

%% One SASL frame (type 1), on channel 0.
sasl_frame(Body) ->
    B = iolist_to_binary(Body),
    <<(8 + byte_size(B)):32, 2, 1, 0:16, B/binary>>.

%% A described list with a smallulong descriptor, always list32: these
%% tests care about correctness, not compactness.
described(Code, Items) ->
    Body = iolist_to_binary(Items),
    <<0, 16#53, Code, 16#D0, (byte_size(Body) + 4):32, (length(Items)):32, Body/binary>>.

%% An `error`: a condition symbol and a description.
error(Condition, Description) ->
    described(?ERROR, [symbol(Condition), string(Description)]).

string(Text) -> variable(16#A1, 16#B1, Text).
symbol(Text) -> variable(16#A3, 16#B3, Text).

%% An array8 of symbols (sym8 elements).
symbols(Texts) ->
    Elements = iolist_to_binary([<<(byte_size(T)), T/binary>> || T <- Texts]),
    <<16#E0, (byte_size(Elements) + 2), (length(Texts)), 16#A3, Elements/binary>>.

binary(Octets) -> variable(16#A0, 16#B0, Octets).

variable(Small, _Large, Octets) when byte_size(Octets) < 256 -> <<Small, (byte_size(Octets)), Octets/binary>>;
variable(_Small, Large, Octets) -> <<Large, (byte_size(Octets)):32, Octets/binary>>.

uint(0) -> <<16#43>>;
uint(N) when N < 256 -> <<16#52, N>>;
uint(N) -> <<16#70, N:32>>.

ushort(N) -> <<16#60, N:16>>.

bool(true) -> <<16#41>>;
bool(false) -> <<16#42>>.

null() -> <<16#40>>.

%% One data section, as a message body.
data_section(Octets) -> <<0, 16#53, ?DATA, (binary(Octets))/binary>>.

%% One amqp-value section holding a string.
value_section(Text) -> <<0, 16#53, ?AMQP_VALUE, (string(Text))/binary>>.

%% ---- reading ----

%% The fields of a described list (a performative, an error, an outcome).
fields({described, _Code, Fields}) -> Fields.

%% The value at the start of Data and what follows it: enough of AMQP's
%% types for what a client sends. A described value is {described, Code,
%% Value} with a numeric descriptor or {described, Symbol, Value}; a symbol
%% {symbol, Text}, binary {binary, Bytes}, a string a binary.
value(<<0, Rest/binary>>) ->
    {Descriptor, After} = value(Rest),
    {Value, Tail} = value(After),
    {{described, descriptor(Descriptor), Value}, Tail};
value(<<16#40, R/binary>>) -> {null, R};
value(<<16#41, R/binary>>) -> {true, R};
value(<<16#42, R/binary>>) -> {false, R};
value(<<16#56, B, R/binary>>) -> {B =/= 0, R};
value(<<16#43, R/binary>>) -> {0, R};
value(<<16#44, R/binary>>) -> {0, R};
value(<<16#45, R/binary>>) -> {[], R};
value(<<16#50, N, R/binary>>) -> {N, R};
value(<<16#52, N, R/binary>>) -> {N, R};
value(<<16#53, N, R/binary>>) -> {N, R};
value(<<16#60, N:16, R/binary>>) -> {N, R};
value(<<16#70, N:32, R/binary>>) -> {N, R};
value(<<16#80, N:64, R/binary>>) -> {N, R};
value(<<16#81, N:64/signed, R/binary>>) -> {N, R};
value(<<16#83, N:64/signed, R/binary>>) -> {N, R};
value(<<16#A0, S, B:S/binary, R/binary>>) -> {{binary, B}, R};
value(<<16#B0, S:32, B:S/binary, R/binary>>) -> {{binary, B}, R};
value(<<16#A1, S, B:S/binary, R/binary>>) -> {B, R};
value(<<16#B1, S:32, B:S/binary, R/binary>>) -> {B, R};
value(<<16#A3, S, B:S/binary, R/binary>>) -> {{symbol, B}, R};
value(<<16#B3, S:32, B:S/binary, R/binary>>) -> {{symbol, B}, R};
value(<<16#C0, S, C, R/binary>>) -> compound(list, C, S - 1, R);
value(<<16#D0, S:32, C:32, R/binary>>) -> compound(list, C, S - 4, R);
value(<<16#C1, S, C, R/binary>>) -> compound(map, C, S - 1, R);
value(<<16#D1, S:32, C:32, R/binary>>) -> compound(map, C, S - 4, R);
value(<<16#E0, S, C, R/binary>>) -> array(C, S - 1, R);
value(<<16#F0, S:32, C:32, R/binary>>) -> array(C, S - 4, R).

descriptor({symbol, _} = Symbol) -> Symbol;
descriptor(Code) -> Code.

compound(Kind, Count, Size, Data) ->
    <<Items:Size/binary, Rest/binary>> = Data,
    Values = items(Count, Items),
    {
        case Kind of
            list -> Values;
            map -> maps:from_list(pairs(Values))
        end,
        Rest
    }.

items(0, <<>>) ->
    [];
items(N, Data) ->
    {V, Rest} = value(Data),
    [V | items(N - 1, Rest)].

pairs([K, V | Rest]) -> [{K, V} | pairs(Rest)];
pairs([]) -> [].

array(Count, Size, Data) ->
    <<Items:Size/binary, Rest/binary>> = Data,
    <<Code, Elements/binary>> = Items,
    {[element(1, value(<<Code, E/binary>>)) || E <- split(Count, Code, Elements)], Rest}.

%% The elements of an array of symbols or strings (sym8 and str8 bodies).
split(0, _Code, <<>>) -> [];
split(N, Code, <<S, E:S/binary, Rest/binary>>) -> [<<S, E/binary>> | split(N - 1, Code, Rest)].
