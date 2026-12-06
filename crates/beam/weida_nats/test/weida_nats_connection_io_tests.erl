%% The connection against the scripted server of weida_nats_server: the
%% Python package's tests/integration/test_asyncio.py and test_sync.py (here
%% one surface: every waiting function with a trailing timeout, concurrency
%% by processes), the two cases of test_proactor.py about what a cancelled
%% wait leaves behind, and the JVM package's ConnectionTest.
%%
%% What is asserted beyond "a message crossed": the two wildcards reach the
%% subscription that asked for them, delivered by a server that routes; a
%% queue group's name is on the wire, in the SUB line; a request has three
%% outcomes and they are three kinds (a reply, 'NoResponders' for the 503
%% that says nobody was listening now, 'RequestTimeout' for a window that
%% closed on a subject somebody was listening to); an unsubscribe after one
%% ends the subscription; headers cross in both directions, names and order
%% kept; a receive given up or killed leaves the subscription usable and
%% loses nothing.
-module(weida_nats_connection_io_tests).

-include_lib("eunit/include/eunit.hrl").

-define(S, weida_nats_server).
%% The window of a request that is expected to be answered: an hour, so the
%% CI job's budget ends a hang.
-define(PATIENT, 3600000).

connection_test_() ->
    weida_testing:tests([
        {"a publish reaches a subscription", fun publish_reaches/0},
        {"the two wildcards reach the right subscription", fun wildcards/0},
        {"a queue group travels in the SUB line", fun queue_group/0},
        {"a subscription ends with eof after its unsubscribe", fun ends_with_eof/0},
        {"unsubscribe after one ends the subscription", fun unsubscribe_after_one/0},
        {"an unsubscribe does not wait behind a pending receive", fun unsubscribe_not_behind/0},
        {"a request is answered", fun request_answered/0},
        {"a request answered by the server's own responder", fun request_by_responder/0},
        {"a request without a responder times out", fun request_times_out/0},
        {"a 503 is NoResponders and not the timeout kind", fun no_responders/0},
        {"request many collects what arrived in the window", fun request_many/0},
        {"request many collects the server's responders' replies", fun request_many_responders/0},
        {"headers cross in both directions", fun headers_cross/0},
        {"a block's status and description reach the wire and come back", fun status_and_description/0},
        {"a message taken as a receive gave up is not lost", fun taken_not_lost/0},
        {"a receive whose process was killed leaves the subscription usable", fun killed_receive/0},
        {"a receive with a timeout fails rather than blocking forever", fun receive_times_out/0},
        {"a receive that times out loses nothing", fun timeouts_lose_nothing/0},
        {"a timeout of zero tries once and does not wait", fun zero_timeout/0},
        {"a request given up leaves the connection usable", fun request_given_up/0},
        {"closing a connection ends its pending waits, and a dropped one is Closed", fun dropped_connection/0},
        {"a wait that began before the connection was dropped runs to its own end, as Python's",
            fun dropped_while_waiting/0},
        {"a payload above max payload is refused before the wire", fun payload_too_large/0},
        {"a subject this client will not send is refused", fun subject_refused/0},
        {"a connection option reaches the CONNECT line, and an unset echo sends nothing",
            fun connect_line/0},
        {"a later INFO carries the lame duck notice", fun lame_duck/0},
        {"a bad window or timeout is a configuration error", fun bad_window/0},
        {"an unbounded scatter-gather is a configuration error", fun unbounded/0},
        {"a second connection can share the first one's reactor", fun shared_reactor/0},
        {"the connection ends when the server goes away", fun server_goes_away/0},
        {"a failed connection keeps the reason in its state", fun failed_state/0},
        {"closing twice is not a failure", fun close_twice/0},
        {"info is a snapshot of every field the server sent", fun info_snapshot/0},
        {"a subscription outlives the caller's connection term", fun outlives_connection/0},
        {"empty bytes arrive as empty bytes", fun empty_bytes/0},
        {"a publish with a reply subject carries it", fun reply_subject/0},
        {"a subject that is not UTF-8 reads back unchanged", fun not_utf8/0},
        {"messages arrive as messages, and a stop loses none", fun delivered/0},
        {"requests from processes of their own are each answered", fun concurrent_requests/0},
        {"a connect to a closed port fails with a named kind", fun closed_port/0}
    ]).

%% ---- helpers ----

connected(Server) -> connected(Server, #{}).

connected(Server, Options) ->
    {ok, C} = weida_nats:connect(<<"127.0.0.1">>, ?S:port(Server), Options, infinity),
    C.

subscribe(C, Subject) ->
    {ok, Sub} = weida_nats:connection_subscribe(C, Subject, infinity),
    Sub.

publish(C, Subject, Payload) ->
    ok = weida_nats:connection_publish(C, Subject, Payload, infinity).

next_payload(Sub) ->
    {ok, #{payload := Payload}} = weida_nats:subscription_next(Sub, infinity),
    Payload.

flush(C) -> ok = weida_nats:connection_flush(C, infinity).

close(C) -> ok = weida_nats:connection_close(C, infinity).

nothing_queued(Sub) ->
    ?assertMatch(
        {error, #{kind := 'RequestTimeout', code := again}}, weida_nats:subscription_next(Sub, 0)
    ).

%% Answers the first request on Responder with Answer, from a process of its
%% own; the reference to await.
answering(C, Responder, Answer) ->
    weida_testing:async(fun() ->
        {ok, #{reply_to := ReplyTo, payload := Asked}} = weida_nats:subscription_next(Responder, infinity),
        ok = weida_nats:connection_publish(C, ReplyTo, Answer(Asked), infinity)
    end).

starts_with(Prefix, Binary) ->
    binary:longest_common_prefix([Prefix, Binary]) =:= byte_size(Prefix).

%% ---- publish and subscribe ----

publish_reaches() ->
    S = ?S:start(),
    C = connected(S),
    ?assertMatch({ok, #{name := connected, is_usable := true, why := undefined}}, weida_nats:connection_state(C)),
    ?assert(weida_nats:connection_headers_supported(C)),
    ?assertEqual(1048576, weida_nats:connection_max_payload(C)),
    ?assertMatch({ok, #{server_name := <<"scripted">>}}, weida_nats:connection_info(C)),
    Orders = subscribe(C, <<"orders.created">>),
    publish(C, <<"orders.created">>, <<"one">>),
    Sid = weida_nats:subscription_sid(Orders),
    ?assertMatch(
        {ok, #{
            subject := <<"orders.created">>,
            payload := <<"one">>,
            sid := Sid,
            reply_to := undefined,
            headers := undefined,
            status := undefined,
            description := undefined,
            is_no_responders := false
        }},
        weida_nats:subscription_next(Orders, infinity)
    ),
    close(C),
    ?assertMatch({ok, #{name := closed, is_usable := false}}, weida_nats:connection_state(C)),
    ?assertEqual(
        [<<"CONNECT">>, <<"PING">>, <<"SUB orders.created - 1">>, <<"PUB orders.created - one">>],
        ?S:rendered_until(S, <<"PUB">>)
    ),
    ?S:close(S).

wildcards() ->
    S = ?S:start(),
    C = connected(S),
    OneToken = subscribe(C, <<"orders.*">>),
    TheRest = subscribe(C, <<"orders.>">>),
    Exact = subscribe(C, <<"orders.created">>),
    publish(C, <<"orders.created">>, <<"shallow">>),
    publish(C, <<"orders.eu.created">>, <<"deep">>),
    % `*` is exactly one token, so only the shallow subject reaches it.
    ?assertEqual(<<"shallow">>, next_payload(OneToken)),
    % `>` is one or more, so both do, in the order they were published.
    ?assertEqual(<<"shallow">>, next_payload(TheRest)),
    ?assertEqual(<<"deep">>, next_payload(TheRest)),
    % A literal subject is not a pattern at all.
    ?assertEqual(<<"shallow">>, next_payload(Exact)),
    flush(C),
    nothing_queued(OneToken),
    nothing_queued(Exact),
    close(C),
    ?assertEqual(<<"SUB orders.* - 1">>, lists:last(?S:rendered_until(S, <<"SUB">>))),
    ?S:close(S).

queue_group() ->
    S = ?S:start(),
    C = connected(S),
    {ok, Workers} = weida_nats:connection_subscribe_with_queue_group(C, <<"work.>">>, <<"builders">>, infinity),
    ?assertEqual(<<"builders">>, weida_nats:subscription_queue_group(Workers)),
    ?assertEqual(<<"work.>">>, weida_nats:subscription_subject(Workers)),
    % A second member of the same group: the server sends one copy between
    % them, which is what a queue group is.
    {ok, Second} = weida_nats:connection_subscribe_with_queue_group(C, <<"work.>">>, <<"builders">>, infinity),
    Loner = subscribe(C, <<"work.>">>),
    ?assertEqual(undefined, weida_nats:subscription_queue_group(Loner)),
    publish(C, <<"work.item">>, <<"job">>),
    ?assertEqual(<<"job">>, next_payload(Workers)),
    % An ordinary subscription beside a group still gets its own copy.
    ?assertEqual(<<"job">>, next_payload(Loner)),
    flush(C),
    nothing_queued(Second),
    close(C),
    ?assertEqual(
        [<<"SUB work.> builders 1">>, <<"SUB work.> builders 2">>, <<"SUB work.> - 3">>],
        [?S:render(Op) || #{verb := <<"SUB">>} = Op <- ?S:ops_until(S, <<"PUB">>)]
    ),
    ?S:close(S).

ends_with_eof() ->
    S = ?S:start(),
    C = connected(S),
    Orders = subscribe(C, <<"orders.>">>),
    publish(C, <<"orders.a">>, <<"1">>),
    publish(C, <<"orders.b">>, <<"2">>),
    flush(C),
    ?assertEqual(<<"1">>, next_payload(Orders)),
    ?assertEqual(<<"2">>, next_payload(Orders)),
    ok = weida_nats:subscription_unsubscribe(Orders, infinity),
    % The end of a subscription is a value, not a failure.
    ?assertEqual(eof, weida_nats:subscription_next(Orders, infinity)),
    close(C),
    ?S:close(S).

unsubscribe_after_one() ->
    S = ?S:start(),
    C = connected(S),
    Orders = subscribe(C, <<"orders.>">>),
    ok = weida_nats:subscription_unsubscribe_after(Orders, 1, infinity),
    % The flush makes the UNSUB a fact on the server before anything is
    % published: PING/PONG is the protocol's only round trip.
    flush(C),
    publish(C, <<"orders.a">>, <<"1">>),
    ?assertEqual(<<"1">>, next_payload(Orders)),
    % The count is the client's too, so the subscription is over whether or
    % not the server sends more; the end is a value, not the timeout.
    ?assertEqual(eof, weida_nats:subscription_next(Orders, infinity)),
    close(C),
    ?assert(lists:member(<<"UNSUB 1 1">>, ?S:rendered_until(S, <<"PUB">>))),
    ?S:close(S).

unsubscribe_not_behind() ->
    S = ?S:start(),
    C = connected(S),
    Orders = subscribe(C, <<"orders.>">>),
    {Waiting, Ref} = weida_testing:spawn_async(fun() -> weida_nats:subscription_next(Orders, infinity) end),
    weida_testing:until_waiting(Waiting),
    ok = weida_nats:subscription_unsubscribe(Orders, infinity),
    % The pending receive is the end of the stream, not a failure.
    ?assertEqual(eof, weida_testing:await("the end of the subscription", Ref)),
    close(C),
    ?S:close(S).

%% ---- request and reply ----

request_answered() ->
    S = ?S:start(),
    C = connected(S),
    Echo = subscribe(C, <<"service.echo">>),
    Answered = answering(C, Echo, fun(Asked) -> <<"pong:", Asked/binary>> end),
    {ok, Reply} = weida_nats:connection_request(C, <<"service.echo">>, <<"ping">>, ?PATIENT, infinity),
    ok = weida_testing:await("the answer", Answered),
    ?assertMatch(#{payload := <<"pong:ping">>}, Reply),
    ?assert(starts_with(<<"_INBOX.">>, maps:get(subject, Reply))),
    close(C),
    ?S:close(S).

request_by_responder() ->
    S = ?S:start(),
    ok = ?S:respond_to(S, <<"service.echo">>, <<"pong">>),
    C = connected(S),
    {ok, Reply} = weida_nats:connection_request(C, <<"service.echo">>, <<"ping">>, ?PATIENT, infinity),
    ?assertMatch(#{payload := <<"pong">>}, Reply),
    ?assert(starts_with(weida_nats:inbox_prefix(), maps:get(subject, Reply))),
    close(C),
    ?S:close(S).

request_times_out() ->
    S = ?S:start(),
    C = connected(S),
    % Somebody is subscribed, so there is no 503: the window simply closes,
    % which is the other fact entirely.
    Listening = subscribe(C, <<"service.slow">>),
    flush(C),
    {error, Failure} = weida_nats:connection_request(C, <<"service.slow">>, <<"ping">>, 200, infinity),
    ?assertMatch(#{kind := 'RequestTimeout', code := request_timeout}, Failure),
    ?assertEqual(1, weida_nats:subscription_sid(Listening)),
    close(C),
    ?S:close(S).

no_responders() ->
    S = ?S:start(),
    C = connected(S),
    % A window nobody reaches: the answer does not wait for it. 503 means
    % "nobody was listening, now".
    {error, Failure} = weida_nats:connection_request(C, <<"nobody.listening">>, <<"ping">>, ?PATIENT, infinity),
    ?assertMatch(#{kind := 'NoResponders', code := no_responders}, Failure),
    close(C),
    ?S:close(S).

request_many() ->
    S = ?S:start(),
    C = connected(S),
    Fan = subscribe(C, <<"service.fan">>),
    Answered = weida_testing:async(fun() ->
        {ok, #{reply_to := ReplyTo}} = weida_nats:subscription_next(Fan, infinity),
        publish(C, ReplyTo, <<"first">>),
        publish(C, ReplyTo, <<"second">>)
    end),
    {ok, Replies} = weida_nats:connection_request_many(C, <<"service.fan">>, <<"ping">>, ?PATIENT, 2, infinity),
    ok = weida_testing:await("the answers", Answered),
    ?assertEqual([<<"first">>, <<"second">>], [P || #{payload := P} <- Replies]),
    close(C),
    ?S:close(S).

request_many_responders() ->
    S = ?S:start(),
    ok = ?S:respond_to(S, <<"service.fan">>, <<"one">>),
    ok = ?S:respond_to(S, <<"service.fan">>, <<"two">>),
    C = connected(S),
    {ok, Replies} = weida_nats:connection_request_many(C, <<"service.fan">>, <<"ping">>, ?PATIENT, 2, infinity),
    ?assertEqual([<<"one">>, <<"two">>], [P || #{payload := P} <- Replies]),
    close(C),
    ?S:close(S).

%% ---- headers ----

headers_cross() ->
    S = ?S:start(),
    C = connected(S),
    Traced = subscribe(C, <<"orders.>">>),
    Pairs = [{<<"Trace-Id">>, <<"abc">>}, {<<"Link">>, <<"a">>}, {<<"Link">>, <<"b">>}],
    ok = weida_nats:connection_publish_with(
        C, <<"orders.created">>, #{headers => [{"Trace-Id", "abc"}, {"Link", "a"}, {"Link", "b"}], payload => <<"body">>}, infinity
    ),
    % Order and duplicates survive, because the block is a list of pairs and
    % not a mapping: names may repeat with different values.
    ?assertMatch(
        {ok, #{headers := Pairs, payload := <<"body">>, status := undefined}},
        weida_nats:subscription_next(Traced, infinity)
    ),
    % A map is the convenience spelling of the same thing, in its key order.
    ok = weida_nats:connection_publish_with(C, <<"orders.created">>, #{headers => #{<<"X">> => <<"1">>}}, infinity),
    ?assertMatch({ok, #{headers := [{<<"X">>, <<"1">>}], payload := <<>>}}, weida_nats:subscription_next(Traced, infinity)),
    close(C),
    [Written | _] = [Op || #{verb := <<"HPUB">>} = Op <- ?S:ops_until(S, <<"HPUB">>)],
    ?assertMatch(#{headers := Pairs, payload := <<"body">>}, Written),
    ?S:close(S).

status_and_description() ->
    S = ?S:start(),
    C = connected(S),
    Traced = subscribe(C, <<"orders.>">>),
    ok = weida_nats:connection_publish_with(
        C, <<"orders.created">>, #{status => 404, description => <<"Not Found">>, headers => [{<<"A">>, <<"1">>}]}, infinity
    ),
    ?assertMatch(
        {ok, #{status := 404, description := <<"Not Found">>, headers := [{<<"A">>, <<"1">>}]}},
        weida_nats:subscription_next(Traced, infinity)
    ),
    close(C),
    [Written | _] = [Op || #{verb := <<"HPUB">>} = Op <- ?S:ops_until(S, <<"HPUB">>)],
    ?assertMatch(#{status := 404, description := <<"Not Found">>}, Written),
    ?S:close(S).

%% ---- a receive given up gives the subscription back ----

taken_not_lost() ->
    S = ?S:start(),
    C = connected(S),
    Orders = subscribe(C, <<"orders.created">>),
    % The take stays in flight in the library: the message that arrives
    % after the receive gave up is taken by it and kept for the next one.
    nothing_queued(Orders),
    ok = ?S:send_msg(S, <<"orders.created">>, weida_nats:subscription_sid(Orders), <<"kept">>),
    ?assertEqual(<<"kept">>, next_payload(Orders)),
    close(C),
    ?S:close(S).

killed_receive() ->
    S = ?S:start(),
    C = connected(S),
    Orders = subscribe(C, <<"orders.>">>),
    Receiver = spawn(fun() -> weida_nats:subscription_next(Orders, infinity) end),
    weida_testing:until_waiting(Receiver),
    exit(Receiver, kill),
    weida_testing:until_dead(Receiver),
    % The subscription came back: the next receive gets the message that
    % arrives afterwards.
    publish(C, <<"orders.a">>, <<"after">>),
    ?assertEqual(<<"after">>, next_payload(Orders)),
    close(C),
    ?S:close(S).

receive_times_out() ->
    S = ?S:start(),
    C = connected(S),
    Quiet = subscribe(C, <<"orders.>">>),
    % The caller's own wait giving up: the kind a blocking receive that ran
    % out has always had in the Python package.
    ?assertMatch(
        {error, #{kind := 'RequestTimeout', code := again}}, weida_nats:subscription_next(Quiet, 250)
    ),
    close(C),
    ?S:close(S).

timeouts_lose_nothing() ->
    S = ?S:start(),
    C = connected(S),
    Orders = subscribe(C, <<"orders.created">>),
    [?assertMatch({error, #{code := again}}, weida_nats:subscription_next(Orders, 150)) || _ <- [1, 2, 3]],
    publish(C, <<"orders.created">>, <<"after the timeouts">>),
    ?assertEqual(<<"after the timeouts">>, next_payload(Orders)),
    close(C),
    ?S:close(S).

zero_timeout() ->
    S = ?S:start(),
    C = connected(S),
    Orders = subscribe(C, <<"orders.created">>),
    nothing_queued(Orders),
    publish(C, <<"orders.created">>, <<"now">>),
    flush(C),
    ?assertEqual(<<"now">>, next_payload(Orders)),
    close(C),
    ?S:close(S).

request_given_up() ->
    S = ?S:start(),
    C = connected(S),
    Listening = subscribe(C, <<"service.slow">>),
    Asking = spawn(fun() -> weida_nats:connection_request(C, <<"service.slow">>, <<"x">>, ?PATIENT, infinity) end),
    % Withdrawn after its PUB reached the server, so the listener has it.
    #{subject := <<"service.slow">>, reply_to := ReplyTo} = lists:last(?S:ops_until(S, <<"PUB">>)),
    ?assert(starts_with(<<"_INBOX.">>, ReplyTo)),
    exit(Asking, kill),
    weida_testing:until_dead(Asking),
    flush(C),
    publish(C, <<"service.slow">>, <<"y">>),
    ?assertEqual(<<"x">>, next_payload(Listening)),
    ?assertEqual(<<"y">>, next_payload(Listening)),
    close(C),
    ?S:close(S).

dropped_connection() ->
    S = ?S:start(),
    C = connected(S),
    {Waiting, Ref} = weida_testing:spawn_async(fun() -> weida_nats:connection_lame_duck_notice(C, infinity) end),
    weida_testing:until_waiting(Waiting),
    % An operation holds its connection until it finishes (R3b): the end of
    % the connection is what ends a wait for a notice that never comes, and
    % its answer is that the connection ended first.
    close(C),
    ?assertEqual({ok, false}, weida_testing:await("the end of the wait", Ref)),
    ok = weida_nats:drop(C),
    ok = weida_nats:drop(C),
    ?assertMatch({error, #{kind := 'Closed', code := closed}}, weida_nats:connection_state(C)),
    ?assertMatch(
        {error, #{kind := 'Closed'}}, weida_nats:connection_publish(C, <<"orders.a">>, <<"late">>, infinity)
    ),
    ?S:close(S).

dropped_while_waiting() ->
    S = ?S:start(),
    C = connected(S),
    {Waiting, Ref} = weida_testing:spawn_async(fun() -> weida_nats:connection_lame_duck_notice(C, infinity) end),
    weida_testing:until_waiting(Waiting),
    % The wait is on the lame duck op, a handle of its own that holds the
    % connection in the library until it finishes (R3b), as the Python
    % package's Op does: dropping the connection term refuses every later
    % call, and the op keeps the connection running for the wait it serves.
    ok = weida_nats:drop(C),
    ?assertMatch({error, #{kind := 'Closed', code := closed}}, weida_nats:connection_state(C)),
    weida_testing:until_waiting(Waiting),
    ok = ?S:send_info(S, <<"\"ldm\":true">>),
    ?assertEqual({ok, true}, weida_testing:await("the lame duck notice after the drop", Ref)),
    ?S:close(S).

%% ---- bounds and refusals, all of them the library's ----

payload_too_large() ->
    S = ?S:start([{<<"max_payload">>, <<"16">>}]),
    C = connected(S),
    ?assertEqual(16, weida_nats:connection_max_payload(C)),
    {error, Failure} = weida_nats:connection_publish(C, <<"orders.created">>, binary:copy(<<0>>, 17), infinity),
    ?assertMatch(#{kind := 'PayloadTooLarge', max := 16}, Failure),
    ?assertNotEqual(nomatch, binary:match(maps:get(message, Failure), <<"17">>)),
    % The connection is still usable, which is the point of checking
    % locally: the server would have answered -ERR and closed.
    publish(C, <<"orders.created">>, binary:copy(<<0>>, 16)),
    close(C),
    ?S:close(S).

subject_refused() ->
    S = ?S:start(),
    C = connected(S),
    [
        ?assertMatch(
            {error, #{kind := 'InvalidSubject'}},
            weida_nats:connection_publish(C, Subject, <<"x">>, infinity),
            Subject
        )
     || Subject <- [<<>>, <<"a..b">>, <<"orders.*">>, <<"orders.>.created">>]
    ],
    ?assertMatch(
        {error, #{kind := 'InvalidSubject'}}, weida_nats:connection_subscribe(C, <<"orders.>.created">>, infinity)
    ),
    ?assertError(badarg, weida_nats:connection_publish(C, <<"a", 0, "b">>, <<"x">>, infinity)),
    ?assertError(badarg, weida_nats:connection_publish(C, undefined, <<"x">>, infinity)),
    % Octets that are not UTF-8 are the ABI's refusal.
    ?assertMatch(
        {error, #{kind := 'InvalidArgument'}}, weida_nats:connection_publish(C, <<"a.", 255>>, <<"x">>, infinity)
    ),
    close(C),
    ?S:close(S).

connect_line() ->
    S = ?S:start(),
    C = connected(S, #{name => <<"erlang">>, echo => false, verbose => false}),
    flush(C),
    close(C),
    ?assertMatch(#{<<"name">> := <<"erlang">>, <<"echo">> := false}, ?S:connect_line(S)),
    ?S:close(S),
    Plain = ?S:start(),
    D = connected(Plain, #{echo => undefined}),
    flush(D),
    close(D),
    ?assertNot(is_map_key(<<"echo">>, ?S:connect_line(Plain))),
    ?S:close(Plain).

lame_duck() ->
    S = ?S:start(),
    C = connected(S),
    ?assertNot(weida_nats:connection_is_lame_duck(C)),
    {Waiting, Ref} = weida_testing:spawn_async(fun() -> weida_nats:connection_lame_duck_notice(C, infinity) end),
    weida_testing:until_waiting(Waiting),
    % An asynchronous INFO, which is how a draining server says so. It
    % mentions nothing else, and nothing else changes: a notice that omitted
    % `headers` must not revoke header support.
    ok = ?S:send_info(S, <<"\"ldm\":true">>),
    ?assertEqual({ok, true}, weida_testing:await("the lame duck notice", Ref)),
    ?assert(weida_nats:connection_is_lame_duck(C)),
    ?assert(weida_nats:connection_headers_supported(C)),
    ?assertEqual(1048576, weida_nats:connection_max_payload(C)),
    ?assertMatch({ok, #{lame_duck := true}}, weida_nats:connection_info(C)),
    close(C),
    ?S:close(S).

bad_window() ->
    S = ?S:start(),
    C = connected(S),
    ?assertMatch(
        {error, #{kind := 'Configuration'}},
        weida_nats:connection_request(C, <<"service.echo">>, <<>>, -1, infinity)
    ),
    ?assertMatch(
        {error, #{kind := 'Configuration'}},
        weida_nats:connection_request_many(C, <<"service.echo">>, <<>>, -1, 2, infinity)
    ),
    ?assertError(badarg, weida_nats:connection_request(C, <<"service.echo">>, <<>>, 1.5, infinity)),
    Quiet = subscribe(C, <<"orders.>">>),
    ?assertMatch({error, #{kind := 'Configuration'}}, weida_nats:subscription_next(Quiet, -1)),
    close(C),
    ?S:close(S).

unbounded() ->
    S = ?S:start(),
    C = connected(S),
    ?assertMatch(
        {error, #{kind := 'Configuration'}},
        weida_nats:connection_request_many(C, <<"service.echo">>, <<>>, 100, 1 bsl 62, infinity)
    ),
    % Zero replies is the library's refusal.
    ?assertMatch(
        {error, #{kind := 'Configuration'}},
        weida_nats:connection_request_many(C, <<"service.echo">>, <<>>, 100, 0, infinity)
    ),
    close(C),
    ?S:close(S).

%% ---- the reactor ----

shared_reactor() ->
    S = ?S:start(),
    Other = ?S:start(),
    First = connected(S),
    {ok, Second} = weida_nats:connect_sharing(First, <<"127.0.0.1">>, ?S:port(Other), #{}, infinity),
    Sub = subscribe(Second, <<"orders.>">>),
    publish(Second, <<"orders.a">>, <<"shared">>),
    ?assertEqual(<<"shared">>, next_payload(Sub)),
    close(Second),
    % A shared reactor has the threads it was made with.
    ?assertMatch(
        {error, #{kind := 'Configuration'}},
        weida_nats:connect_sharing(First, <<"127.0.0.1">>, ?S:port(Other), #{worker_threads => 2}, infinity)
    ),
    % The C function itself: a connection on a context the caller holds.
    {ok, Context} = weida_nats:context_owned(1),
    {ok, Third} = weida_nats:connection_connect(Context, <<"127.0.0.1">>, ?S:port(Other), #{}, infinity),
    flush(Third),
    close(Third),
    close(First),
    % Released, a connection no longer names a reactor to share.
    [weida_nats:drop(H) || H <- [Sub, Second, First, Third, Context]],
    ?assertMatch(
        {error, #{kind := 'Closed'}},
        weida_nats:connect_sharing(First, <<"127.0.0.1">>, ?S:port(Other), #{}, infinity)
    ),
    ?S:close(S),
    ?S:close(Other).

%% ---- the end of a connection ----

server_goes_away() ->
    S = ?S:start(),
    C = connected(S),
    {Waiting, Ref} = weida_testing:spawn_async(fun() -> weida_nats:connection_closed(C, infinity) end),
    weida_testing:until_waiting(Waiting),
    ?S:close(S),
    {ok, #{name := Name, is_usable := false}} = weida_testing:await("the end of the connection", Ref),
    ?assert(lists:member(Name, [closed, failed]), Name),
    % Nothing further can be sent on it, and saying so is not a hang.
    ?assertMatch({error, _}, weida_nats:connection_publish(C, <<"orders.a">>, <<"late">>, infinity)).

failed_state() ->
    S = ?S:start(),
    C = connected(S),
    {Waiting, Ref} = weida_testing:spawn_async(fun() -> weida_nats:connection_closed(C, infinity) end),
    weida_testing:until_waiting(Waiting),
    flush(C),
    ok = ?S:send(S, <<"-ERR 'Authorization Violation'\r\n">>),
    {ok, #{name := failed, why := Why, is_usable := false}} = weida_testing:await("the failure", Ref),
    ?assert(is_binary(Why)),
    ?assertMatch({ok, #{why := Why}}, weida_nats:connection_state(C)),
    ?S:close(S).

close_twice() ->
    S = ?S:start(),
    C = connected(S),
    close(C),
    close(C),
    ?assertMatch({ok, #{name := closed}}, weida_nats:connection_state(C)),
    ?assertMatch({error, _}, weida_nats:connection_publish(C, <<"orders.a">>, <<"late">>, infinity)),
    ?S:close(S).

%% ---- what the connection reads off the server, and how long things live ----

info_snapshot() ->
    S = ?S:start([
        {<<"host">>, <<"\"0.0.0.0\"">>},
        {<<"port">>, <<"4222">>},
        {<<"auth_required">>, <<"true">>},
        {<<"tls_available">>, <<"true">>},
        {<<"connect_urls">>, <<"[\"10.0.0.2:4222\",\"10.0.0.3:4222\"]">>}
    ]),
    C = connected(S, #{token => <<"t">>}),
    {ok, Info} = weida_nats:connection_info(C),
    ?assertMatch(
        #{
            server_id := <<"SCRIPTED">>,
            server_name := <<"scripted">>,
            version := <<"2.14.0">>,
            proto := 1,
            host := <<"0.0.0.0">>,
            port := 4222,
            max_payload := 1048576,
            headers := true,
            auth_required := true,
            tls_available := true,
            tls_required := false,
            tls_verify := false,
            nonce := undefined,
            connect_urls := [<<"10.0.0.2:4222">>, <<"10.0.0.3:4222">>],
            lame_duck := false
        },
        Info
    ),
    ?assertEqual(15, map_size(Info)),
    % A later INFO merges into what the connection holds: the snapshot taken
    % before does not move.
    ok = ?S:send_info(S, <<"\"connect_urls\":[\"10.0.0.4:4222\"]">>),
    flush(C),
    ?assertMatch(#{connect_urls := [<<"10.0.0.2:4222">>, <<"10.0.0.3:4222">>]}, Info),
    ?assertMatch({ok, #{connect_urls := [<<"10.0.0.4:4222">>], max_payload := 1048576}}, weida_nats:connection_info(C)),
    close(C),
    ?S:close(S).

outlives_connection() ->
    S = ?S:start(),
    % The connection term lives in a process that exits: its last term is
    % gone, and the subscription keeps the connection in the library.
    Orders = weida_testing:within("a subscription made and left", fun() ->
        subscribe(connected(S), <<"orders.>">>)
    end),
    erlang:garbage_collect(),
    ok = ?S:send_msg(S, <<"orders.a">>, weida_nats:subscription_sid(Orders), <<"still here">>),
    ?assertEqual(<<"still here">>, next_payload(Orders)),
    weida_nats:drop(Orders),
    ?S:close(S).

empty_bytes() ->
    S = ?S:start(),
    C = connected(S),
    Orders = subscribe(C, <<"orders.created">>),
    publish(C, <<"orders.created">>, <<>>),
    ?assertMatch({ok, #{payload := <<>>}}, weida_nats:subscription_next(Orders, infinity)),
    close(C),
    ?assertEqual(<<"PUB orders.created - ">>, lists:last(?S:rendered_until(S, <<"PUB">>))),
    ?S:close(S).

reply_subject() ->
    S = ?S:start(),
    C = connected(S),
    Listening = subscribe(C, <<"service.echo">>),
    ok = weida_nats:connection_publish_with(
        C, <<"service.echo">>, #{reply_to => <<"replies.here">>, payload => <<"ask">>}, infinity
    ),
    ?assertMatch(
        {ok, #{reply_to := <<"replies.here">>, payload := <<"ask">>, headers := undefined}},
        weida_nats:subscription_next(Listening, infinity)
    ),
    close(C),
    ?S:close(S).

not_utf8() ->
    S = ?S:start(),
    C = connected(S),
    Orders = subscribe(C, <<"orders.>">>),
    Subject = <<"orders.", 255>>,
    Sid = integer_to_binary(weida_nats:subscription_sid(Orders)),
    ok = ?S:send(S, <<"MSG ", Subject/binary, " ", Sid/binary, " 1\r\nx\r\n">>),
    ?assertMatch({ok, #{subject := Subject, payload := <<"x">>}}, weida_nats:subscription_next(Orders, infinity)),
    close(C),
    ?S:close(S).

delivered() ->
    S = ?S:start(),
    C = connected(S),
    Orders = subscribe(C, <<"orders.>">>),
    {ok, Pump} = weida_nats:subscription_deliver(Orders, self()),
    publish(C, <<"orders.a">>, <<"1">>),
    publish(C, <<"orders.b">>, <<"2">>),
    [
        receive
            {weida_nats_message, Orders, {ok, #{payload := Payload}}} -> ok
        end
     || Payload <- [<<"1">>, <<"2">>]
    ],
    ok = weida_nats:subscription_stop(Pump),
    % Stopped, the stream is the caller's again and nothing was lost.
    publish(C, <<"orders.c">>, <<"3">>),
    ?assertEqual(<<"3">>, next_payload(Orders)),
    {ok, _} = weida_nats:subscription_deliver(Orders, self()),
    ok = weida_nats:subscription_unsubscribe(Orders, infinity),
    receive
        {weida_nats_message, Orders, End} -> ?assertEqual(eof, End)
    end,
    close(C),
    ?S:close(S).

concurrent_requests() ->
    S = ?S:start(),
    ok = ?S:respond_to(S, <<"service.echo">>, <<"pong">>),
    C = connected(S),
    Refs = [
        weida_testing:async(fun() ->
            weida_nats:connection_request(C, <<"service.echo">>, integer_to_binary(N), ?PATIENT, infinity)
        end)
     || N <- lists:seq(1, 8)
    ],
    [?assertMatch({ok, #{payload := <<"pong">>}}, weida_testing:await("a reply", Ref)) || Ref <- Refs],
    close(C),
    ?S:close(S).

closed_port() ->
    {ok, Probe} = gen_tcp:listen(0, [{ip, {127, 0, 0, 1}}]),
    {ok, Port} = inet:port(Probe),
    ok = gen_tcp:close(Probe),
    ?assertMatch({error, #{kind := 'Io'}}, weida_nats:connect(<<"127.0.0.1">>, Port, #{}, infinity)).
