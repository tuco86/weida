%% weida_nats, weida and weida_native_full in one node with every
%% application of crates/beam (crates/beam/shared/combine.sh): both NIFs open
%% the one libweida_full of weida_native_full (the loader rule,
%% plans/protocol-libraries/README.md section 1) and work over it at once:
%% weida's in-process round trip runs while a NATS connect waits on its
%% descriptor, against a scripted server that sends its INFO only once
%% weida's round trip is done. They share one instance, not two copies of
%% the file: a failing call of weida_nats leaves its thread-local error
%% record (docs/c/README.md R9) on this scheduler thread (the node runs one),
%% and weida_consumer, opening the same path, reads that record. Last, the
%% node maps exactly one weida library: /proc/self/maps on Linux, dyld's
%% image list on darwin.
-module(weida_nats_combination).

-export([main/0]).

main() ->
    Expected = list_to_binary(os:getenv("WEIDA_WORKSPACE_VERSION")),
    check(
        weida_native_full:version() =:= Expected,
        "weida_native_full is ~s, the workspace ~s",
        [weida_native_full:version(), Expected]
    ),
    Path = weida_native_full:library_path(),
    check(
        weida_nats:library_path() =:= Path andalso weida_nats:version() =:= Expected,
        "weida_nats opened ~s at ~s, not ~s at ~s",
        [weida_nats:library_path(), weida_nats:version(), Path, Expected]
    ),
    check(
        weida:library_path() =:= Path,
        "weida opened ~s, not ~s",
        [weida:library_path(), Path]
    ),

    both_at_once(),

    Subject = <<"a..", (integer_to_binary(erlang:unique_integer([positive])))/binary>>,
    {error, #{kind := 'InvalidSubject', message := Recorded}} = weida_nats:check_publish_subject(Subject),
    ok = weida_consumer:open(Path),
    Seen = weida_consumer:call_text("weida_nats_last_error_message"),
    check(
        Seen =:= Recorded,
        "~s opened a second time is another instance: its record on this thread is ~p, "
        "the one weida_nats's failing call left is ~p",
        [Path, Seen, Recorded]
    ),

    Real = weida_consumer:real_path(Path),
    Mapped = weida_consumer:mapped(),
    check(Mapped =:= [Real], "the node maps the weida libraries ~p, not only ~s", [Mapped, Real]),
    io:format(
        "combination: ok weida_nats and weida opened ~s and share its one instance, "
        "the one weida library mapped~n",
        [Path]
    ).

%% A NATS connect waits on its descriptor while weida's round trip runs.
both_at_once() ->
    Self = self(),
    Ref = make_ref(),
    {ok, Listener} = gen_tcp:listen(0, [binary, {active, false}, {ip, {127, 0, 0, 1}}]),
    {ok, Port} = inet:port(Listener),
    Server = spawn_link(fun() -> serve(Listener) end),
    ok = gen_tcp:controlling_process(Listener, Server),
    spawn_link(fun() ->
        Self ! {Ref, weida_nats:connect(<<"127.0.0.1">>, Port, #{name => <<"combination">>}, infinity)}
    end),
    weida_round_trip(),
    receive
        {Ref, Early} -> erlang:error({combination, {connected_before_the_server_answered, Early}})
    after 0 -> ok
    end,
    Server ! release,
    {ok, Connection} =
        receive
            {Ref, Connected} -> Connected
        end,
    ok = weida_nats:connection_flush(Connection, infinity),
    ok = weida_nats:connection_close(Connection, infinity),
    weida_nats:drop(Connection).

%% weida's request and reply over an in-process bus.
weida_round_trip() ->
    Bus = <<"combination-nats-", (integer_to_binary(erlang:unique_integer([positive])))/binary>>,
    {ok, Runtime} = weida:runtime_owned(#{}),
    {ok, Listener} = weida:runtime_listener(Runtime),
    {ok, Binding} = weida:listener_bind_inproc(Listener, Bus),
    {ok, Replier} = weida:listener_replier(Listener, <<"/echo">>),
    {ok, Trust} = weida:trust_new(),
    {ok, Tls} = weida:client_tls_new(Trust),
    {ok, Requester} = weida:runtime_requester(Runtime, Tls),
    ok = weida:requester_connect(Requester, <<"weida+inproc://", Bus/binary, "/echo">>, infinity),
    Parent = self(),
    Ref = make_ref(),
    spawn_link(fun() ->
        {ok, Request} = weida:replier_accept(Replier, infinity),
        {ok, Body} = weida:incoming_request_take_body(Request),
        {ok, #{payload := Payload}} = weida:incoming_transfer_collect(Body, 1024, infinity),
        {ok, Reply} = weida:incoming_request_reply(Request, #{}, infinity),
        ok = weida:outgoing_transfer_write_all(Reply, Payload, infinity),
        {ok, Delivery} = weida:outgoing_transfer_finish(Reply),
        ok = weida:delivery_delivered(Delivery, infinity),
        Parent ! {Ref, served}
    end),
    {ok, Reply} = weida:requester_request(Requester, <<"ping">>, infinity),
    {ok, #{payload := Payload}} = weida:incoming_transfer_collect(Reply, 1024, infinity),
    receive
        {Ref, served} -> ok
    end,
    check(Payload =:= <<"ping">>, "unexpected reply ~p", [Payload]),
    [weida:drop(H) || H <- [Requester, Replier, Binding, Listener]],
    ok = weida:runtime_shutdown(Runtime, infinity).

%% One NATS connection: its INFO once released, then a PONG for every PING
%% until the client goes.
serve(Listener) ->
    {ok, Socket} = gen_tcp:accept(Listener),
    receive
        release -> ok
    end,
    ok = gen_tcp:send(
        Socket, <<"INFO {\"server_id\":\"COMBINATION\",\"proto\":1,\"max_payload\":1048576,\"headers\":true}\r\n">>
    ),
    ok = inet:setopts(Socket, [{packet, line}]),
    pong(Socket).

pong(Socket) ->
    case gen_tcp:recv(Socket, 0) of
        {ok, <<"PING", _/binary>>} ->
            ok = gen_tcp:send(Socket, <<"PONG\r\n">>),
            pong(Socket);
        {ok, _} ->
            pong(Socket);
        {error, _} ->
            ok
    end.

check(true, _Format, _Args) ->
    ok;
check(false, Format, Args) ->
    erlang:error({combination, iolist_to_binary(io_lib:format(Format, Args))}).
