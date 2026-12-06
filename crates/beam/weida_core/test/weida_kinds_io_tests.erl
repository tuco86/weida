%% The integration tier of the kind tables' generator
%% (crates/beam/shared/tools/kinds.escript) over the header of every C
%% library a NIF of crates/beam maps or will map: a list of every handle type
%% the header drops generates, and each type's readiness descriptor is the
%% one its library waits on: `<type>_fd`, else libweida_nng's
%% `<type>_recv_fd`, else libweida_amqp's `<type>_events_fd`, never another
%% type's function of a matching name.
-module(weida_kinds_io_tests).

-include_lib("eunit/include/eunit.hrl").

weida_kinds_io_test_() ->
    weida_testing:tests([
        {"every handle type of every library generates, with its readiness", fun every_library/0},
        {"a type the header does not drop does not generate", fun unknown_type/0}
    ]).

-define(LIBRARIES, [
    {"weida", "crates/weida-c"},
    {"weida_mqtt", "crates/mqtt/weida-mqtt-c"},
    {"weida_amqp", "crates/amqp/weida-amqp-c"},
    {"weida_nats", "crates/nats/weida-nats-c"},
    {"weida_nng", "crates/nng/weida-nng-c"},
    {"weida_zmq", "crates/zmq/weida-zmq-c"},
    {"weida_http", "crates/http/weida-http-c"}
]).

every_library() ->
    Fds = maps:from_list(lists:append([generate(Library, Crate) || {Library, Crate} <- ?LIBRARIES])),
    % A sample of each rule.
    ?assertEqual(<<"weida_replier_fd">>, maps:get(<<"weida_replier">>, Fds)),
    ?assertEqual(none, maps:get(<<"weida_identity">>, Fds)),
    ?assertEqual(<<"weida_identity_events_fd">>, maps:get(<<"weida_identity_events">>, Fds)),
    ?assertEqual(<<"weida_mqtt_auth_queue_fd">>, maps:get(<<"weida_mqtt_auth_queue">>, Fds)),
    ?assertEqual(<<"weida_nats_nonce_queue_fd">>, maps:get(<<"weida_nats_nonce_queue">>, Fds)),
    ?assertEqual(<<"weida_nng_pipe_queue_fd">>, maps:get(<<"weida_nng_pipe_queue">>, Fds)),
    ?assertEqual(<<"weida_nng_rep_ctx_recv_fd">>, maps:get(<<"weida_nng_rep_ctx">>, Fds)),
    ?assertEqual(<<"weida_nng_bus_socket_recv_fd">>, maps:get(<<"weida_nng_bus_socket">>, Fds)),
    ?assertEqual(<<"weida_amqp_link_events_fd">>, maps:get(<<"weida_amqp_link">>, Fds)),
    ?assertEqual(<<"weida_amqp_session_events_fd">>, maps:get(<<"weida_amqp_session">>, Fds)),
    ?assertEqual(<<"weida_zmq_dealer_socket_fd">>, maps:get(<<"weida_zmq_dealer_socket">>, Fds)),
    ?assertEqual(<<"weida_http_body_reader_fd">>, maps:get(<<"weida_http_body_reader">>, Fds)).

unknown_type() ->
    Dir = temp_dir(),
    ok = file:write_file(filename:join(Dir, "kinds.txt"), <<"runtime\nno_such_type\n">>),
    {Status, Output} = kinds(filename:join(Dir, "kinds.txt"), header("weida", "crates/weida-c"), Dir),
    ?assertEqual(1, Status),
    ?assertNotEqual(nomatch, binary:match(Output, <<"has no `void weida_no_such_type_drop">>)).

%% Generates the kind tables of every type Library's header drops and
%% returns [{Type, Readiness | none}] read back from kinds.c.
generate(Library, Crate) ->
    Header = header(Library, Crate),
    {ok, Raw} = file:read_file(Header),
    % cbindgen breaks long prototypes over lines, as the generator knows.
    Text = re:replace(Raw, "\\s+", " ", [global, {return, binary}]),
    {match, Dropped} = re:run(
        Text,
        "\\bvoid " ++ Library ++ "_(\\w+)_drop\\(" ++ Library ++ "_\\1 \\*\\w+\\);",
        [global, {capture, [1], binary}]
    ),
    Types = lists:usort([Type || [Type] <- Dropped]),
    Dir = temp_dir(),
    ok = file:write_file(filename:join(Dir, "kinds.txt"), [[T, "\n"] || T <- Types]),
    ?assertEqual({0, <<>>}, kinds(filename:join(Dir, "kinds.txt"), Header, Dir)),
    {ok, Source} = file:read_file(filename:join(Dir, "kinds.c")),
    {ok, Kinds} = file:read_file(filename:join(Dir, "kinds.h")),
    % One constant per type, and K_COUNT.
    ?assertEqual(length(Types) + 1, length(binary:matches(Kinds, <<"    K_">>))),
    {match, Readiness} = re:run(
        Source, "case K_(\\w+):\\n        \\*rc = (\\w+)\\(", [global, {capture, [1, 2], binary}]
    ),
    Fds = maps:from_list([
        {<<(list_to_binary(Library))/binary, "_", Type/binary>>, Fd}
     || [Type, Fd] <- Readiness
    ]),
    [
        {Full, maps:get(Full, Fds, none)}
     || Type <- Types, Full <- [<<(list_to_binary(Library))/binary, "_", Type/binary>>]
    ].

header(Library, Crate) ->
    filename:join([root(), Crate, "include", Library ++ ".h"]).

root() ->
    filename:join(lists:sublist(filename:split(filename:absname(?FILE)), length(filename:split(filename:absname(?FILE))) - 5)).

temp_dir() ->
    Dir = filename:join(
        os:getenv("TMPDIR", "/tmp"),
        "weida-kinds-" ++ integer_to_list(erlang:unique_integer([positive])) ++ "-" ++ os:getpid()
    ),
    ok = file:make_dir(Dir),
    Dir.

%% Runs the generator: {ExitStatus, Output}.
kinds(List, Header, Out) ->
    Script = filename:join([root(), "crates", "beam", "shared", "tools", "kinds.escript"]),
    Port = open_port({spawn_executable, os:find_executable("escript")}, [
        {args, [Script, List, Header, Out]}, exit_status, stderr_to_stdout, binary
    ]),
    collect(Port, []).

collect(Port, Acc) ->
    receive
        {Port, {data, Data}} -> collect(Port, [Acc, Data]);
        {Port, {exit_status, Status}} -> {Status, iolist_to_binary(Acc)}
    end.
