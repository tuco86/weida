%% weida_http, weida and weida_native_full in one node with every
%% application of crates/beam (crates/beam/shared/combine.sh): both NIFs open
%% the one libweida_full of weida_native_full (the loader rule,
%% plans/protocol-libraries/README.md section 1) and work over it at once:
%% weida's in-process round trip runs while an HTTP request waits on its
%% descriptor, which the application's own server accepts only once weida's
%% round trip is done. They share one instance, not two copies of the file:
%% a failing call of weida_http leaves its thread-local error record
%% (docs/c/README.md R9) on this scheduler thread (the node runs one), and
%% weida_consumer, opening the same path, reads that record. Last, the node
%% maps exactly one weida library: /proc/self/maps on Linux, dyld's image
%% list on darwin.
-module(weida_http_combination).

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
        weida_http:library_path() =:= Path andalso weida_http:version() =:= Expected,
        "weida_http opened ~s at ~s, not ~s at ~s",
        [weida_http:library_path(), weida_http:version(), Path, Expected]
    ),
    check(
        weida:library_path() =:= Path,
        "weida opened ~s, not ~s",
        [weida:library_path(), Path]
    ),

    both_at_once(),

    Url = <<"ftp://combination-", (integer_to_binary(erlang:unique_integer([positive])))/binary, ".test/">>,
    {error, #{kind := 'InvalidUrl', message := Recorded}} = weida_http:url_parse(Url),
    ok = weida_consumer:open(Path),
    Seen = weida_consumer:call_text("weida_http_last_error_message"),
    check(
        Seen =:= Recorded,
        "~s opened a second time is another instance: its record on this thread is ~p, "
        "the one weida_http's failing call left is ~p",
        [Path, Seen, Recorded]
    ),

    Real = weida_consumer:real_path(Path),
    Mapped = weida_consumer:mapped(),
    check(Mapped =:= [Real], "the node maps the weida libraries ~p, not only ~s", [Mapped, Real]),
    io:format(
        "combination: ok weida_http and weida opened ~s and share its one instance, "
        "the one weida library mapped~n",
        [Path]
    ).

%% An HTTP request waits on its descriptor while weida's round trip runs.
both_at_once() ->
    Self = self(),
    Ref = make_ref(),
    {ok, Context} = weida_http:context_owned(1),
    {ok, Server} = weida_http:server_new(Context, #{}),
    {ok, Client} = weida_http:client_new(Context, #{}),
    {ok, {_, Port}} = weida_http:server_bind_tcp(Server, <<"127.0.0.1:0">>, infinity),
    Url = iolist_to_binary(["http://127.0.0.1:", integer_to_list(Port), "/combination"]),
    spawn_link(fun() ->
        Self ! {Ref, weida_http:client_request(Client, <<"GET">>, Url, infinity)}
    end),
    weida_round_trip(),
    receive
        {Ref, Early} -> erlang:error({combination, {answered_before_the_server_accepted, Early}})
    after 0 -> ok
    end,
    {ok, Exchange} = weida_http:server_accept(Server, infinity),
    ok = weida_http:responder_respond_bytes(Exchange, 200, undefined, <<"both">>, infinity),
    {ok, Response} =
        receive
            {Ref, Answered} -> Answered
        end,
    {ok, Body} = weida_http:body_reader_collect(Response, 100, infinity),
    check(Body =:= <<"both">>, "unexpected HTTP body ~p", [Body]),
    weida_http:drop(Exchange),
    weida_http:drop(Response),
    ok = weida_http:server_close(Server, infinity),
    [weida_http:drop(H) || H <- [Client, Server, Context]].

%% weida's request and reply over an in-process bus.
weida_round_trip() ->
    Bus = <<"combination-http-", (integer_to_binary(erlang:unique_integer([positive])))/binary>>,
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
