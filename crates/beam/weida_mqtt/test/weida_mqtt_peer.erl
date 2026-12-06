%% A scripted MQTT 5.0 peer for the integration tier: the broker side of a
%% few packets over a loopback socket, plain (gen_tcp) or TLS (ssl), as the
%% Python package's tests/integration/peer.py and the JVM package's
%% Peer.java. No broker is needed for what these tests are about (a TLS
%% handshake, the AUTH rounds of enhanced authentication, a publish that is
%% never acknowledged, the codes of an acknowledgement), and none could be
%% made to misbehave on cue. Each accepted connection runs the script in a
%% process of its own; what a script raises is collected (failures/1).
-module(weida_mqtt_peer).

-export([start/1, start_tls/2, address/1, failures/1, connections/1, close/1]).
-export([read/1, send/2, drain/1, socket/1]).
-export([
    connack/0,
    connack/3,
    auth/3,
    suback/2,
    unsuback/2,
    publish/4,
    properties/1,
    property/2,
    string/1,
    binary/1,
    u16/1,
    parse_connect/1,
    parse_auth/1,
    text/2
]).

-define(CONNECT, 1).
-define(CONNACK, 2).
-define(PUBLISH, 3).
-define(SUBACK, 9).
-define(UNSUBACK, 11).
-define(AUTH, 15).

%% A plain peer on a free loopback port; Script(Link) runs per connection.
start(Script) ->
    start(gen_tcp, [], Script).

%% A TLS peer with the ssl options Options (certfile, keyfile, and for a
%% client certificate verify, fail_if_no_peer_cert and cacertfile).
start_tls(Script, Options) ->
    {ok, _} = application:ensure_all_started(ssl),
    start(ssl, Options, Script).

start(Transport, Options, Script) ->
    Parent = self(),
    Ref = make_ref(),
    Owner = spawn(fun() -> owner([], 0) end),
    Acceptor = spawn(fun() ->
        {ok, Listener} = Transport:listen(0, [
            binary, {active, false}, {ip, {127, 0, 0, 1}}, {reuseaddr, true} | Options
        ]),
        {ok, {_, Port}} = sockname(Transport, Listener),
        Parent ! {Ref, Port},
        accept(Transport, Listener, Script, Owner)
    end),
    Port =
        receive
            {Ref, P} -> P
        end,
    #{
        address => iolist_to_binary(["127.0.0.1:", integer_to_list(Port)]),
        owner => Owner,
        acceptor => Acceptor
    }.

sockname(gen_tcp, Listener) -> inet:sockname(Listener);
sockname(ssl, Listener) -> ssl:sockname(Listener).

address(#{address := Address}) -> Address.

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

accept(Transport, Listener, Script, Owner) ->
    case transport_accept(Transport, Listener) of
        {ok, Socket} ->
            Owner ! accepted,
            Connection = spawn(fun() ->
                receive
                    go -> connection(Transport, Socket, Script, Owner)
                end
            end),
            ok = Transport:controlling_process(Socket, Connection),
            Connection ! go,
            accept(Transport, Listener, Script, Owner);
        {error, _} ->
            ok
    end.

transport_accept(gen_tcp, Listener) -> gen_tcp:accept(Listener);
transport_accept(ssl, Listener) -> ssl:transport_accept(Listener).

connection(Transport, Socket, Script, Owner) ->
    try
        Link = #{transport => Transport, socket => handshake(Transport, Socket)},
        Script(Link)
    catch
        Class:Reason:Stack -> Owner ! {failure, {Class, Reason, Stack}}
    after
        _ = Transport:close(Socket)
    end.

handshake(gen_tcp, Socket) ->
    Socket;
handshake(ssl, Socket) ->
    {ok, Tls} = ssl:handshake(Socket),
    Tls.

socket(#{socket := Socket}) -> Socket.

%% The next packet, {Kind, Flags, Body}, or `closed` once the client went.
read(#{transport := T, socket := S}) ->
    case T:recv(S, 1) of
        {ok, <<Kind:4, Flags:4>>} ->
            Length = varint_in(T, S, 0, 0),
            Body =
                case Length of
                    0 ->
                        <<>>;
                    _ ->
                        {ok, B} = T:recv(S, Length),
                        B
                end,
            {Kind, Flags, Body};
        {error, _} ->
            closed
    end.

varint_in(T, S, Shift, Acc) ->
    {ok, <<More:1, Value:7>>} = T:recv(S, 1),
    Next = Acc bor (Value bsl Shift),
    case More of
        1 -> varint_in(T, S, Shift + 7, Next);
        0 -> Next
    end.

send(#{transport := T, socket := S}, Data) ->
    ok = T:send(S, Data).

%% Reads and ignores everything until the client closes.
drain(Link) ->
    case read(Link) of
        closed -> ok;
        _ -> drain(Link)
    end.

%% ---- encoding ----

varint(N) when N < 128 -> <<N>>;
varint(N) -> <<1:1, (N band 127):7, (varint(N bsr 7))/binary>>.

u16(N) -> <<N:16>>.

string(Text) -> binary(iolist_to_binary(Text)).

binary(Data) -> <<(byte_size(Data)):16, Data/binary>>.

packet(Kind, Flags, Body) ->
    B = iolist_to_binary(Body),
    <<Kind:4, Flags:4, (varint(byte_size(B)))/binary, B/binary>>.

%% One property: its identifier and its encoded value.
property(Id, Value) -> <<Id, (iolist_to_binary(Value))/binary>>.

%% A property block of property/2 items.
properties(Items) ->
    Body = iolist_to_binary(Items),
    <<(varint(byte_size(Body)))/binary, Body/binary>>.

connack() -> connack(false, 0, properties([])).

connack(SessionPresent, Reason, Properties) ->
    Flag =
        case SessionPresent of
            true -> 1;
            false -> 0
        end,
    packet(?CONNACK, 0, [<<Flag, Reason>>, Properties]).

%% An AUTH with Method and, unless `undefined`, Data.
auth(Reason, Method, undefined) ->
    packet(?AUTH, 0, [<<Reason>>, properties([property(16#15, string(Method))])]);
auth(Reason, Method, Data) ->
    packet(?AUTH, 0, [
        <<Reason>>, properties([property(16#15, string(Method)), property(16#16, binary(Data))])
    ]).

suback(PacketId, Codes) -> packet(?SUBACK, 0, [u16(PacketId), <<0>>, list_to_binary(Codes)]).

unsuback(PacketId, Codes) -> packet(?UNSUBACK, 0, [u16(PacketId), <<0>>, list_to_binary(Codes)]).

%% A PUBLISH; at QoS 1 and 2 it carries PacketId.
publish(Topic, Payload, Qos, PacketId) ->
    Id =
        case Qos of
            0 -> <<>>;
            _ -> u16(PacketId)
        end,
    packet(?PUBLISH, Qos bsl 1, [string(Topic), Id, <<0>>, Payload]).

%% ---- decoding ----

%% The value kind of each property a CONNECT or AUTH carries (3.1.2.11).
type(16#01) -> byte;
type(16#02) -> u32;
type(16#03) -> str;
type(16#08) -> str;
type(16#09) -> bin;
type(16#0b) -> varint;
type(16#11) -> u32;
type(16#12) -> str;
type(16#13) -> u16;
type(16#15) -> str;
type(16#16) -> bin;
type(16#17) -> byte;
type(16#18) -> u32;
type(16#19) -> byte;
type(16#1a) -> str;
type(16#1c) -> str;
type(16#1f) -> str;
type(16#21) -> u16;
type(16#22) -> u16;
type(16#23) -> u16;
type(16#24) -> byte;
type(16#25) -> byte;
type(16#26) -> pair;
type(16#27) -> u32;
type(16#28) -> byte;
type(16#29) -> byte;
type(16#2a) -> byte.

%% The properties at the start of Bin by identifier, each the list of its
%% values, and what follows them.
read_properties(Bin) ->
    {Length, Rest} = varint_of(Bin, 0, 0),
    <<Block:Length/binary, After/binary>> = Rest,
    {props(Block, #{}), After}.

varint_of(<<More:1, Value:7, Rest/binary>>, Shift, Acc) ->
    Next = Acc bor (Value bsl Shift),
    case More of
        1 -> varint_of(Rest, Shift + 7, Next);
        0 -> {Next, Rest}
    end.

props(<<>>, Acc) ->
    Acc;
props(<<Id, Rest/binary>>, Acc) ->
    {Value, After} = value(type(Id), Rest),
    props(After, maps:update_with(Id, fun(Vs) -> Vs ++ [Value] end, [Value], Acc)).

value(byte, <<V, Rest/binary>>) -> {V, Rest};
value(u16, <<V:16, Rest/binary>>) -> {V, Rest};
value(u32, <<V:32, Rest/binary>>) -> {V, Rest};
value(varint, Bin) -> varint_of(Bin, 0, 0);
value(Text, <<Size:16, V:Size/binary, Rest/binary>>) when Text =:= str; Text =:= bin -> {V, Rest};
value(pair, <<KS:16, K:KS/binary, VS:16, V:VS/binary, Rest/binary>>) -> {{K, V}, Rest}.

%% A CONNECT's client identifier, flags and properties.
parse_connect(Body) ->
    <<NameSize:16, _Name:NameSize/binary, _Version, Flags, _KeepAlive:16, Rest/binary>> = Body,
    {Properties, <<IdSize:16, Id:IdSize/binary, _/binary>>} = read_properties(Rest),
    #{client_id => Id, flags => Flags, properties => Properties}.

%% An AUTH's reason code and properties.
parse_auth(<<>>) -> #{reason => 0, properties => #{}};
parse_auth(<<Reason, Rest/binary>>) -> #{reason => Reason, properties => element(1, read_properties(Rest))}.

%% The first value of property Id, `undefined` without one.
text(#{properties := Properties}, Id) ->
    case Properties of
        #{Id := [Value | _]} -> Value;
        #{} -> undefined
    end.
