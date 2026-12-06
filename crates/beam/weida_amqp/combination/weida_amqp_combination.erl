%% weida_amqp, weida and weida_native_full in one node with every
%% application of crates/beam (crates/beam/shared/combine.sh): both NIFs open
%% the one libweida_full of weida_native_full (the loader rule,
%% plans/protocol-libraries/README.md section 1) and work over it at once:
%% weida's in-process round trip runs while an AMQP connect waits on its
%% descriptor, against a scripted peer that answers the protocol header only
%% once weida's round trip is done. They share one instance, not two copies
%% of the file: a failing call of weida_amqp leaves its thread-local error
%% record (docs/c/README.md R9) on this scheduler thread (the node runs one),
%% and weida_consumer, opening the same path, reads that record. Last, the
%% node maps exactly one weida library: /proc/self/maps on Linux, dyld's
%% image list on darwin.
-module(weida_amqp_combination).

-export([main/0]).

-define(HEADER, <<"AMQP", 0, 1, 0, 0>>).
-define(OPEN, 16#10).
-define(CLOSE, 16#18).

main() ->
    Expected = list_to_binary(os:getenv("WEIDA_WORKSPACE_VERSION")),
    check(
        weida_native_full:version() =:= Expected,
        "weida_native_full is ~s, the workspace ~s",
        [weida_native_full:version(), Expected]
    ),
    Path = weida_native_full:library_path(),
    check(
        weida_amqp:library_path() =:= Path andalso weida_amqp:version() =:= Expected,
        "weida_amqp opened ~s at ~s, not ~s at ~s",
        [weida_amqp:library_path(), weida_amqp:version(), Path, Expected]
    ),
    check(
        weida:library_path() =:= Path,
        "weida opened ~s, not ~s",
        [weida:library_path(), Path]
    ),

    both_at_once(),

    % A frame size below the 512 both peers MUST accept, a new one each run,
    % which the library's refusal names.
    FrameSize = erlang:unique_integer([positive]) rem 512,
    {error, #{kind := 'Configuration', message := Recorded}} =
        weida_amqp:connection_options_validate(#{max_frame_size => FrameSize}),
    ok = weida_consumer:open(Path),
    Seen = weida_consumer:call_text("weida_amqp_last_error_message"),
    check(
        Seen =:= Recorded,
        "~s opened a second time is another instance: its record on this thread is ~p, "
        "the one weida_amqp's failing call left is ~p",
        [Path, Seen, Recorded]
    ),

    Real = weida_consumer:real_path(Path),
    Mapped = weida_consumer:mapped(),
    check(Mapped =:= [Real], "the node maps the weida libraries ~p, not only ~s", [Mapped, Real]),
    io:format(
        "combination: ok weida_amqp and weida opened ~s and share its one instance, "
        "the one weida library mapped~n",
        [Path]
    ).

%% An AMQP connect waits on its descriptor while weida's round trip runs.
both_at_once() ->
    Self = self(),
    Ref = make_ref(),
    {ok, Listener} = gen_tcp:listen(0, [binary, {active, false}, {ip, {127, 0, 0, 1}}]),
    {ok, Port} = inet:port(Listener),
    Peer = spawn_link(fun() -> serve(Listener) end),
    ok = gen_tcp:controlling_process(Listener, Peer),
    {ok, Context} = weida_amqp:context_owned(1),
    spawn_link(fun() ->
        Self !
            {Ref,
                weida_amqp:connection_connect(Context, "127.0.0.1", Port, #{container_id => <<"combination">>}, infinity)}
    end),
    weida_round_trip(),
    receive
        {Ref, Early} -> erlang:error({combination, {connected_before_the_peer_answered, Early}})
    after 0 -> ok
    end,
    Peer ! release,
    {ok, Connection} =
        receive
            {Ref, Connected} -> Connected
        end,
    ok = weida_amqp:connection_close(Connection, infinity),
    [weida_amqp:drop(H) || H <- [Connection, Context]].

%% weida's request and reply over an in-process bus.
weida_round_trip() ->
    Bus = <<"combination-amqp-", (integer_to_binary(erlang:unique_integer([positive])))/binary>>,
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

%% One AMQP connection: the protocol header and an `open` once released,
%% the answer to the client's `close`, then reads until the client goes.
serve(Listener) ->
    {ok, Socket} = gen_tcp:accept(Listener),
    {ok, ?HEADER} = gen_tcp:recv(Socket, 8),
    receive
        release -> ok
    end,
    ok = gen_tcp:send(Socket, [?HEADER, frame(described(?OPEN, [<<16#A1, 4, "peer">>]))]),
    serve_frames(Socket).

serve_frames(Socket) ->
    case gen_tcp:recv(Socket, 4) of
        {ok, <<Size:32>>} ->
            {ok, <<_Doff, _Type, _Channel:16, Body/binary>>} = gen_tcp:recv(Socket, Size - 4),
            case Body of
                <<0, 16#53, ?CLOSE, _/binary>> -> ok = gen_tcp:send(Socket, frame(described(?CLOSE, [])));
                _ -> ok
            end,
            serve_frames(Socket);
        {error, _} ->
            ok
    end.

frame(Body) -> <<(8 + byte_size(Body)):32, 2, 0, 0:16, Body/binary>>.

described(Code, Items) ->
    Body = iolist_to_binary(Items),
    <<0, 16#53, Code, 16#D0, (byte_size(Body) + 4):32, (length(Items)):32, Body/binary>>.

check(true, _Format, _Args) ->
    ok;
check(false, Format, Args) ->
    erlang:error({combination, iolist_to_binary(io_lib:format(Format, Args))}).
