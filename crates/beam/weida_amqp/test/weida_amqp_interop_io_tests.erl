%% The client against fe2o3-amqp 0.18.4, a foreign AMQP 1.0 implementation
%% and not a script: a send awaited to `accepted` and a delivery settled
%% from Erlang, checked against that peer, because a client checked only
%% against a peer written by the same hand is checked against one opinion
%% twice. The peer is the Rust example
%% crates/amqp/weida-amqp/examples/fe2o3_peer.rs, run as a child process for
%% one connection; it needs no broker. Where it has not been built the tests
%% are left out with the command that builds it, as the Python, JavaScript
%% and JVM packages skip theirs. The Python package's
%% tests/integration/test_interop.py.
-module(weida_amqp_interop_io_tests).

-include_lib("eunit/include/eunit.hrl").

-define(BUILD, "cargo build -p weida-amqp --example fe2o3_peer").

interop_test_() ->
    Tests = [
        {"a send is accepted by a fe2o3 receiver", fun accepted_by_a_receiver/0},
        {"a delivery from a fe2o3 sender is settled from erlang", fun settled_from_erlang/0},
        {"a pipelined send is settled by the same peer", fun pipelined/0}
    ],
    case peer_binary() of
        undefined ->
            io:format(
                user,
                "~s: ~b tests skipped: the fe2o3-amqp peer has not been built: ~s~n",
                [?MODULE, length(Tests), ?BUILD]
            ),
            [];
        Binary ->
            io:format(user, "~s: against ~s~n", [?MODULE, Binary]),
            weida_testing:tests(Tests)
    end.

%% The built example under $CARGO_TARGET_DIR, else the workspace's target/,
%% in the debug or the release profile; `undefined` where there is none.
peer_binary() ->
    Roots =
        case os:getenv("CARGO_TARGET_DIR") of
            Dir when is_list(Dir), Dir =/= "" -> [Dir];
            _ -> []
        end ++ [filename:join(workspace(), "target")],
    Candidates = [filename:join([Root, Profile, "examples", "fe2o3_peer"]) || Root <- Roots, Profile <- ["debug", "release"]],
    case [C || C <- Candidates, filelib:is_regular(C)] of
        [Found | _] -> Found;
        [] -> undefined
    end.

%% The workspace root: the directory above this module that holds the
%% workspace's Cargo.lock.
workspace() ->
    workspace(filename:dirname(filename:absname(code:which(?MODULE)))).

workspace("/") ->
    "/";
workspace(Dir) ->
    case filelib:is_regular(filename:join(Dir, "Cargo.lock")) of
        true -> Dir;
        false -> workspace(filename:dirname(Dir))
    end.

%% One fe2o3-amqp connection in Role, as a child process: the port it
%% announced on its first line.
peer(Role) ->
    Port = open_port({spawn_executable, peer_binary()}, [
        {args, [Role]}, {line, 4096}, exit_status, stderr_to_stdout, binary
    ]),
    receive
        {Port, {data, {eol, <<"PORT ", Number/binary>>}}} -> {Port, binary_to_integer(Number)}
    end.

%% Waits for the peer to exit, satisfied: its own assertions passed.
finish(Port) ->
    finish(Port, []).

finish(Port, Output) ->
    receive
        {Port, {data, {_, Line}}} ->
            finish(Port, [Line | Output]);
        {Port, {exit_status, Status}} ->
            ?assertEqual({0, []}, {Status, [L || Status =/= 0, L <- lists:reverse(Output)]})
    end.

connect(Port) ->
    {ok, Connection} = weida_amqp:connect(
        "127.0.0.1", Port, #{container_id => <<"weida-amqp-beam">>}, infinity
    ),
    Connection.

accepted_by_a_receiver() ->
    % A foreign implementation's disposition, as an outcome map.
    {Peer, Port} = peer("receiver"),
    Connection = connect(Port),
    {ok, Session} = weida_amqp:connection_begin(Connection, infinity),
    {ok, Sender} = weida_amqp:session_attach(Session, <<"beam-sender">>, sender, <<"q1">>, infinity),
    {ok, Outcome} = weida_amqp:link_send(Sender, <<"from weida-amqp-beam">>, infinity),
    ?assertMatch(#{name := accepted, may_be_redelivered := false}, Outcome),
    ok = weida_amqp:connection_close(Connection, infinity),
    finish(Peer).

settled_from_erlang() ->
    % Credit granted from Erlang, the peer's message arriving with its
    % sections, and the accept reaching it as a disposition: the peer's own
    % send returns only once that outcome has landed.
    {Peer, Port} = peer("sender"),
    Connection = connect(Port),
    {ok, Session} = weida_amqp:connection_begin(Connection, infinity),
    {ok, Receiver} = weida_amqp:session_attach(Session, <<"beam-receiver">>, receiver, <<"q1">>, infinity),
    ok = weida_amqp:link_grant_credit(Receiver, 1, infinity),
    {ok, Delivery} = weida_amqp:link_next_delivery(Receiver, infinity),
    ?assertEqual(<<"from fe2o3-amqp">>, weida_amqp:delivery_body(Delivery)),
    ok = weida_amqp:link_accept(Receiver, maps:get(delivery_id, Delivery), infinity),
    ok = weida_amqp:connection_close(Connection, infinity),
    finish(Peer).

pipelined() ->
    % Python's third case runs the first on its synchronous surface; here
    % the delivery is handed back at once and its outcome waited for apart.
    {Peer, Port} = peer("receiver"),
    Connection = connect(Port),
    {ok, Session} = weida_amqp:connection_begin(Connection, infinity),
    {ok, Sender} = weida_amqp:session_attach(Session, <<"beam-sender">>, sender, <<"q1">>, infinity),
    {ok, #{delivery_id := Id}} = weida_amqp:link_send_nowait(Sender, <<"from weida-amqp-beam">>, infinity),
    ?assertMatch({ok, #{name := accepted}}, weida_amqp:link_settled(Sender, Id, infinity)),
    ok = weida_amqp:connection_close(Connection, infinity),
    finish(Peer).
