%% weida_nng, weida and weida_native_full in one node with every
%% application of crates/beam (crates/beam/shared/combine.sh): both NIFs open
%% the one libweida_full of weida_native_full (the loader rule,
%% plans/protocol-libraries/README.md section 1) and work over it at once:
%% weida's in-process round trip runs while an NNG receive waits on its
%% descriptor for a request that is sent only once weida's round trip is
%% done. They share one instance, not two copies of the file: a failing call
%% of weida_nng leaves its thread-local error record (docs/c/README.md R9)
%% on this scheduler thread (the node runs one), and weida_consumer, opening
%% the same path, reads that record. Last, the node maps exactly one weida
%% library: /proc/self/maps on Linux, dyld's image list on darwin.
-module(weida_nng_combination).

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
        weida_nng:library_path() =:= Path andalso weida_nng:version() =:= Expected,
        "weida_nng opened ~s at ~s, not ~s at ~s",
        [weida_nng:library_path(), weida_nng:version(), Path, Expected]
    ),
    check(
        weida:library_path() =:= Path,
        "weida opened ~s, not ~s",
        [weida:library_path(), Path]
    ),

    both_at_once(),

    {error, #{kind := 'EINVAL', message := Message, condition := Condition}} =
        weida_nng:socket_options_validate(#{max_ttl => 0}),
    ok = weida_consumer:open(Path),
    Seen = weida_consumer:call_text("weida_nng_last_error_message"),
    % weida_nng's failure leaves out the condition the record starts with.
    check(
        Seen =:= Message orelse Seen =:= <<Condition/binary, ": ", Message/binary>>,
        "~s opened a second time is another instance: its record on this thread is ~p, "
        "the one weida_nng's failing call left is ~p",
        [Path, Seen, Message]
    ),

    Real = weida_consumer:real_path(Path),
    Mapped = weida_consumer:mapped(),
    check(Mapped =:= [Real], "the node maps the weida libraries ~p, not only ~s", [Mapped, Real]),
    io:format(
        "combination: ok weida_nng and weida opened ~s and share its one instance, "
        "the one weida library mapped~n",
        [Path]
    ).

%% An NNG receive waits on its descriptor while weida's round trip runs.
both_at_once() ->
    Self = self(),
    Ref = make_ref(),
    {ok, Context} = weida_nng:context_new(#{close_budget_ms => 0}),
    {ok, Server} = weida_nng:rep_socket_new(Context),
    {ok, Client} = weida_nng:req_socket_new(Context),
    {ok, Url} = weida_nng:socket_listen(Server, <<"tcp://127.0.0.1:0">>, infinity),
    {ok, _} = weida_nng:socket_dial(Client, Url, infinity),
    spawn_link(fun() -> Self ! {Ref, weida_nng:socket_recv(Server, infinity)} end),
    weida_round_trip(),
    receive
        {Ref, Early} -> erlang:error({combination, {received_before_the_request, Early}})
    after 0 -> ok
    end,
    ok = weida_nng:socket_send(Client, <<"after weida">>, infinity),
    Received =
        receive
            {Ref, Answer} -> Answer
        end,
    check(Received =:= {ok, <<"after weida">>}, "the waiting receive answered ~p", [Received]),
    {ok, _} = weida_nng:context_shutdown(Context, infinity),
    [weida_nng:drop(H) || H <- [Server, Client]].

%% weida's request and reply over an in-process bus.
weida_round_trip() ->
    Bus = <<"combination-nng-", (integer_to_binary(erlang:unique_integer([positive])))/binary>>,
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
