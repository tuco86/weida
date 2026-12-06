%% weida_mqtt, weida and weida_native_full in one node with every
%% application of crates/beam (crates/beam/shared/combine.sh): both NIFs open
%% the one libweida_full of weida_native_full (the loader rule,
%% plans/protocol-libraries/README.md section 1) and work over it at once:
%% weida's in-process round trip runs while an MQTT connect waits on its
%% descriptor, against a scripted broker that answers only once weida's
%% round trip is done. They share one instance, not two copies of the file:
%% a failing call of weida_mqtt leaves its thread-local error record
%% (docs/c/README.md R9) on this scheduler thread (the node runs one), and
%% weida_consumer, opening the same path, reads that record. Last, the node
%% maps exactly one weida library: /proc/self/maps on Linux, dyld's image
%% list on darwin.
-module(weida_mqtt_combination).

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
        weida_mqtt:library_path() =:= Path andalso weida_mqtt:version() =:= Expected,
        "weida_mqtt opened ~s at ~s, not ~s at ~s",
        [weida_mqtt:library_path(), weida_mqtt:version(), Path, Expected]
    ),
    check(
        weida:library_path() =:= Path,
        "weida opened ~s, not ~s",
        [weida:library_path(), Path]
    ),

    both_at_once(),

    Filter = <<"a/#/", (integer_to_binary(erlang:unique_integer([positive])))/binary>>,
    {error, #{kind := 'InvalidTopic', message := Recorded}} = weida_mqtt:check_topic_filter(Filter),
    ok = weida_consumer:open(Path),
    Seen = weida_consumer:call_text("weida_mqtt_last_error_message"),
    check(
        Seen =:= Recorded,
        "~s opened a second time is another instance: its record on this thread is ~p, "
        "the one weida_mqtt's failing call left is ~p",
        [Path, Seen, Recorded]
    ),

    Real = weida_consumer:real_path(Path),
    Mapped = weida_consumer:mapped(),
    check(Mapped =:= [Real], "the node maps the weida libraries ~p, not only ~s", [Mapped, Real]),
    io:format(
        "combination: ok weida_mqtt and weida opened ~s and share its one instance, "
        "the one weida library mapped~n",
        [Path]
    ).

%% An MQTT connect waits on its descriptor while weida's round trip runs.
both_at_once() ->
    Self = self(),
    Ref = make_ref(),
    {ok, Listener} = gen_tcp:listen(0, [binary, {active, false}, {ip, {127, 0, 0, 1}}]),
    {ok, Port} = inet:port(Listener),
    Broker = spawn_link(fun() -> serve(Listener) end),
    ok = gen_tcp:controlling_process(Listener, Broker),
    {ok, Context} = weida_mqtt:context_owned(1),
    Address = iolist_to_binary(["127.0.0.1:", integer_to_list(Port)]),
    spawn_link(fun() ->
        Self ! {Ref, weida_mqtt:client_connect(Context, Address, #{client_id => <<"combination">>}, infinity)}
    end),
    weida_round_trip(),
    receive
        {Ref, Early} -> erlang:error({combination, {connected_before_the_broker_answered, Early}})
    after 0 -> ok
    end,
    Broker ! release,
    {ok, {Client, Events}} =
        receive
            {Ref, Connected} -> Connected
        end,
    ok = weida_mqtt:client_disconnect(Client, infinity),
    [weida_mqtt:drop(H) || H <- [Client, Events, Context]].

%% weida's request and reply over an in-process bus.
weida_round_trip() ->
    Bus = <<"combination-mqtt-", (integer_to_binary(erlang:unique_integer([positive])))/binary>>,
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

%% One MQTT connection: its CONNACK once released, then reads until the
%% client goes.
serve(Listener) ->
    {ok, Socket} = gen_tcp:accept(Listener),
    serve_packets(Socket).

serve_packets(Socket) ->
    case gen_tcp:recv(Socket, 2) of
        {ok, <<Kind:4, _:4, More:1, Length:7>>} ->
            % The packets of this client here are under 128 bytes.
            More =:= 0 orelse erlang:error({combination, long_packet}),
            Length > 0 andalso ({ok, _} = gen_tcp:recv(Socket, Length)),
            Kind =:= 1 andalso
                receive
                    release -> ok = gen_tcp:send(Socket, <<16#20, 3, 0, 0, 0>>)
                end,
            serve_packets(Socket);
        {error, _} ->
            ok
    end.

check(true, _Format, _Args) ->
    ok;
check(false, Format, Args) ->
    erlang:error({combination, iolist_to_binary(io_lib:format(Format, Args))}).
