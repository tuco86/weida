%% weida_zmq, weida and weida_native_full in one node with every
%% application of crates/beam (crates/beam/shared/combine.sh): both NIFs open
%% the one libweida_full of weida_native_full (the loader rule,
%% plans/protocol-libraries/README.md section 1) and work over it at once:
%% weida's in-process round trip runs while a ZeroMQ receive waits on its
%% descriptor, for a request sent only once weida's round trip is done. They
%% share one instance, not two copies of the file: a failing call of
%% weida_zmq leaves its thread-local error record (docs/c/README.md R9) on
%% this scheduler thread (the node runs one), and weida_consumer, opening the
%% same path, reads that record. Last, the node maps exactly one weida
%% library: /proc/self/maps on Linux, dyld's image list on darwin.
-module(weida_zmq_combination).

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
        weida_zmq:library_path() =:= Path andalso weida_zmq:version() =:= Expected,
        "weida_zmq opened ~s at ~s, not ~s at ~s",
        [weida_zmq:library_path(), weida_zmq:version(), Path, Expected]
    ),
    check(
        weida:library_path() =:= Path,
        "weida opened ~s, not ~s",
        [weida:library_path(), Path]
    ),

    both_at_once(),

    % The library's record carries the errno name the error map has as
    % `zmq_errno`, ahead of the words of `message`.
    {ok, Context} = weida_zmq:context_owned(#{worker_threads => 1}),
    {ok, Socket} = weida_zmq:socket_new(Context, dealer),
    Endpoint = <<"inproc://combination-", (integer_to_binary(erlang:unique_integer([positive])))/binary>>,
    {error, #{kind := 'ENOENT', zmq_errno := Errno, message := Words}} =
        weida_zmq:unbind(Socket, Endpoint, infinity),
    Recorded = <<Errno/binary, ": ", Words/binary>>,
    ok = weida_consumer:open(Path),
    Seen = weida_consumer:call_text("weida_zmq_last_error_message"),
    check(
        Seen =:= Recorded,
        "~s opened a second time is another instance: its record on this thread is ~p, "
        "the one weida_zmq's failing call left is ~p",
        [Path, Seen, Recorded]
    ),
    [weida_zmq:drop(H) || H <- [Socket, Context]],

    Real = weida_consumer:real_path(Path),
    Mapped = weida_consumer:mapped(),
    check(Mapped =:= [Real], "the node maps the weida libraries ~p, not only ~s", [Mapped, Real]),
    io:format(
        "combination: ok weida_zmq and weida opened ~s and share its one instance, "
        "the one weida library mapped~n",
        [Path]
    ).

%% A ZeroMQ receive waits on its descriptor while weida's round trip runs.
both_at_once() ->
    Self = self(),
    Ref = make_ref(),
    {ok, Context} = weida_zmq:context_owned(#{worker_threads => 1}),
    {ok, Server} = weida_zmq:socket_new(Context, rep),
    {ok, Client} = weida_zmq:socket_new(Context, req),
    {ok, Endpoint} = weida_zmq:bind(Server, <<"tcp://127.0.0.1:0">>, infinity),
    ok = weida_zmq:connect(Client, Endpoint, infinity),
    spawn_link(fun() -> Self ! {Ref, weida_zmq:recv(Server, infinity)} end),
    weida_round_trip(),
    receive
        {Ref, Early} -> erlang:error({combination, {received_before_the_request, Early}})
    after 0 -> ok
    end,
    ok = weida_zmq:send(Client, <<"both">>, infinity),
    {ok, Request} =
        receive
            {Ref, Received} -> Received
        end,
    check(Request =:= [<<"both">>], "unexpected ZeroMQ request ~p", [Request]),
    {ok, queued} = weida_zmq:send(Server, <<"at once">>, infinity),
    {ok, Reply} = weida_zmq:recv(Client, infinity),
    check(Reply =:= [<<"at once">>], "unexpected ZeroMQ reply ~p", [Reply]),
    [weida_zmq:drop(H) || H <- [Client, Server]],
    {ok, 0} = weida_zmq:context_shutdown(Context, infinity),
    weida_zmq:drop(Context).

%% weida's request and reply over an in-process bus.
weida_round_trip() ->
    Bus = <<"combination-zmq-", (integer_to_binary(erlang:unique_integer([positive])))/binary>>,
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

check(true, _Format, _Args) ->
    ok;
check(false, Format, Args) ->
    erlang:error({combination, iolist_to_binary(io_lib:format(Format, Args))}).
