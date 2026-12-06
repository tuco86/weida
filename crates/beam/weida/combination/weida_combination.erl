%% weida and weida_native_full in one node with every application of
%% crates/beam (crates/beam/shared/combine.sh): weida's NIF opens the
%% libweida_full of weida_native_full (the loader rule,
%% plans/protocol-libraries/README.md section 1) and works over it, a round
%% trip over an in-process bus.
%%
%% A second consumer of that file shares its one instance: weida_consumer
%% opens the same path, as a protocol application's NIF does through its
%% loader stub, and reads on this scheduler thread (the node runs one) the
%% thread-local error record a failing call of weida just left there
%% (docs/c/README.md R9: a failing call stores it, success does not clear
%% it), which a second instance of the library would not hold. Each protocol
%% application's combination program proves the same with its own NIF beside
%% weida's. Last, the node maps exactly one weida library, libweida_full:
%% /proc/self/maps on Linux, dyld's image list on darwin.
-module(weida_combination).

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
        weida:library_path() =:= Path andalso weida:version() =:= Expected,
        "weida opened ~s at ~s, not ~s at ~s",
        [weida:library_path(), weida:version(), Path, Expected]
    ),

    round_trip(),

    {ok, Trust} = weida:trust_new(),
    Pin = <<"not a fingerprint ", (integer_to_binary(erlang:unique_integer([positive])))/binary>>,
    {error, #{code := invalid_fingerprint, message := Recorded}} = weida:trust_add_pin(Trust, Pin),
    ok = weida_consumer:open(Path),
    Seen = weida_consumer:call_text("weida_last_error_message"),
    check(
        Seen =:= Recorded,
        "~s opened a second time is another instance: its record on this thread is ~p, "
        "the one weida's failing call left is ~p",
        [Path, Seen, Recorded]
    ),

    Real = weida_consumer:real_path(Path),
    Mapped = weida_consumer:mapped(),
    check(Mapped =:= [Real], "the node maps the weida libraries ~p, not only ~s", [Mapped, Real]),
    io:format("combination: ok weida opened ~s and shares its one instance, the one weida library mapped~n", [
        Path
    ]).

round_trip() ->
    Bus = <<"combination-", (integer_to_binary(erlang:unique_integer([positive])))/binary>>,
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
        {ok, Reply} = weida:incoming_request_reply(Request, #{content_type => <<"text/plain">>}, infinity),
        ok = weida:outgoing_transfer_write_all(Reply, string:reverse(Payload), infinity),
        {ok, Delivery} = weida:outgoing_transfer_finish(Reply),
        ok = weida:delivery_delivered(Delivery, infinity),
        Parent ! {Ref, served}
    end),
    {ok, Reply} = weida:requester_request(Requester, <<"ping">>, infinity),
    {ok, #{payload := Payload}} = weida:incoming_transfer_collect(Reply, 1024, infinity),
    receive
        {Ref, served} -> ok
    end,
    check(Payload =:= <<"gnip">>, "unexpected reply ~p", [Payload]),
    [weida:drop(H) || H <- [Requester, Replier, Binding, Listener]],
    ok = weida:runtime_shutdown(Runtime, infinity).

check(true, _Format, _Args) ->
    ok;
check(false, Format, Args) ->
    erlang:error({combination, iolist_to_binary(io_lib:format(Format, Args))}).
