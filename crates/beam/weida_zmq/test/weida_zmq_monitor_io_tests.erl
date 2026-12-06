%% The monitor and the devices. Three renderings of one event stream (typed
%% events taken with monitor_recv/2, the same as messages to a process, and
%% libzmq's two-frame inproc:// PAIR form) and the devices over the socket
%% types the patterns use. The Python package's
%% tests/integration/test_monitor.py, as the JavaScript package's
%% monitor.test.js and the JVM package's MonitorTest; the proxy test is the
%% central one: an XSUB/XPUB proxy with a capture socket, a message crossing
%% in each direction, and one captured copy. The integration tier.
-module(weida_zmq_monitor_io_tests).

-include_lib("eunit/include/eunit.hrl").
-include("../include/weida_zmq.hrl").

-import(weida_zmq_helpers, [socket/2, done/1, connected/4, parked/1, not_done/1]).

monitor_test_() ->
    weida_testing:tests([
        {"the monitor gives typed events", fun typed_events/0},
        {"the monitor ends with eof when its socket is gone", fun ends/0},
        {"a second receiver of the same stream sees what follows", fun resubscribed/0},
        {"the events arrive as messages to a process", fun delivered/0},
        {"the same events arrive over the inproc pair form", fun pair_form/0},
        {"an xsub xpub proxy with a capture socket", fun xsub_xpub_proxy/0},
        {"a steerable proxy pauses, resumes, reports and terminates", fun steerable/0},
        {"a streamer device forwards and a plain call waits for it", fun streamer/0},
        {"a device given up on gives its sockets back", fun device_timeout/0},
        {"closing the end a device reads ends it with enotsock", fun close_read_end/0},
        {"closing the end a device only writes to ends it with enotsock", fun close_write_end/0}
    ]).

%% Events of Monitor until one named Last, as their names.
names_until(Monitor, Last) ->
    names_until(Monitor, Last, []).

names_until(Monitor, Last, Seen) ->
    {ok, #{name := Name} = Event} = weida_zmq:monitor_recv(Monitor, infinity),
    ?assert(is_atom(Name)),
    ?assertMatch(#{id := Id, endpoint := _, value := _} when is_integer(Id), Event),
    case Name of
        Last -> lists:reverse([Name | Seen]);
        _ -> names_until(Monitor, Last, [Name | Seen])
    end.

typed_events() ->
    Context = weida_zmq_helpers:context(),
    Server = socket(Context, pull),
    {ok, Events} = weida_zmq:monitor(Server, infinity),
    {ok, Endpoint} = weida_zmq:bind(Server, <<"tcp://127.0.0.1:0">>, infinity),
    Client = socket(Context, push),
    ok = weida_zmq:connect(Client, Endpoint, infinity),
    ok = weida_zmq:send(Client, <<"hello">>, infinity),
    ?assertEqual({ok, [<<"hello">>]}, weida_zmq:recv(Server, infinity)),
    Seen = names_until(Events, handshake_succeeded),
    % The typed event carries the words, where libzmq's wire form carries a
    % number a caller has to look up.
    ?assert(lists:member(listening, Seen)),
    ?assert(lists:member(accepted, Seen)),
    {ok, #{endpoint := Endpoint}} = weida_zmq:monitor_event_decode(
        [<<(weida_zmq:constant(<<"EVENT_LISTENING">>)):16/little, 0:32>>, Endpoint]
    ),
    done(Context).

ends() ->
    Context = weida_zmq_helpers:context(),
    Socket = socket(Context, pull),
    {ok, Events} = weida_zmq:monitor(Socket, infinity),
    {ok, _} = weida_zmq:bind(Socket, <<"inproc://monitor-end">>, infinity),
    % Dropping the socket ends the stream, which is its end rather than a
    % failure.
    ok = weida_zmq:drop(Socket),
    Names = collect(Events, []),
    ?assert(lists:member(listening, Names)),
    ?assertEqual(eof, weida_zmq:monitor_recv(Events, infinity)),
    ?assertEqual(eof, weida_zmq:monitor_recv_nowait(Events)),
    done(Context).

collect(Events, Names) ->
    case weida_zmq:monitor_recv(Events, infinity) of
        {ok, #{name := Name}} -> collect(Events, [Name | Names]);
        eof -> lists:reverse(Names)
    end.

resubscribed() ->
    Context = weida_zmq_helpers:context(),
    Socket = socket(Context, pull),
    {ok, Events} = weida_zmq:monitor(Socket, infinity),
    {ok, Again} = weida_zmq:monitor_resubscribe(Events),
    {ok, _} = weida_zmq:bind(Socket, <<"inproc://monitor-twice">>, infinity),
    ?assertMatch({ok, #{name := listening}}, weida_zmq:monitor_recv(Events, infinity)),
    ?assertMatch({ok, #{name := listening}}, weida_zmq:monitor_recv(Again, infinity)),
    done(Context).

delivered() ->
    Context = weida_zmq_helpers:context(),
    Socket = socket(Context, pull),
    {ok, Events} = weida_zmq:monitor(Socket, infinity),
    {ok, Pump} = weida_zmq:monitor_deliver(Events, self()),
    {ok, _} = weida_zmq:bind(Socket, <<"inproc://monitor-delivered">>, infinity),
    receive
        {weida_zmq_monitor, Events, {ok, #{name := listening}}} -> ok
    end,
    ok = weida_zmq:drop(Socket),
    % Then the end, the last message the pump sends.
    Ended = fun Await() ->
        receive
            {weida_zmq_monitor, Events, {ok, _}} -> Await();
            {weida_zmq_monitor, Events, End} -> End
        end
    end,
    ?assertEqual(eof, Ended()),
    weida_testing:until_dead(Pump),
    % And a stopped pump sends nothing more.
    Other = socket(Context, pull),
    {ok, More} = weida_zmq:monitor(Other, infinity),
    {ok, Stopped} = weida_zmq:monitor_deliver(More, self()),
    ok = weida_zmq:monitor_stop(Stopped),
    {ok, _} = weida_zmq:bind(Other, <<"inproc://monitor-stopped">>, infinity),
    % The event the pump did not send is the next one received.
    ?assertMatch({ok, #{name := listening}}, weida_zmq:monitor_recv(More, infinity)),
    receive
        {weida_zmq_monitor, More, Late} -> erlang:error({sent_after_stop, Late})
    after 0 -> ok
    end,
    done(Context).

pair_form() ->
    % What the zguide's Espresso recipe reads: two frames, event and
    % endpoint.
    Context = weida_zmq_helpers:context(),
    Watched = socket(Context, pull),
    {ok, Events} = weida_zmq:monitor(Watched, infinity),
    {Reader, Writer} = connected(Context, pair, pair, <<"inproc://monitor.pair">>),
    {_, Serving} = parked(fun() -> weida_zmq:monitor_serve_pair(Events, Writer, infinity) end),
    {ok, Endpoint} = weida_zmq:bind(Watched, <<"tcp://127.0.0.1:0">>, infinity),
    Source = socket(Context, push),
    ok = weida_zmq:connect(Source, Endpoint, infinity),
    ok = weida_zmq:send(Source, <<"brew">>, infinity),
    ?assertEqual({ok, [<<"brew">>]}, weida_zmq:recv(Watched, infinity)),
    {ok, [<<Id:16/little, _Value:32/little>>, Named] = Message} = weida_zmq:recv(Reader, infinity),
    ?assertNotEqual(0, Id),
    {ok, Decoded} = weida_zmq:monitor_event_decode(Message),
    ?assertMatch(#{id := Id, endpoint := Named}, Decoded),
    ?assertMatch(<<"tcp://", _/binary>>, Named),
    % The pair is held while it serves: a plain call on it waits.
    {_, Held} = parked(fun() -> weida_zmq:last_endpoint(Writer, infinity) end),
    not_done(Held),
    % The monitored socket gone, the serving ends and gives the pair back.
    ok = weida_zmq:drop(Watched),
    ?assertEqual(ok, weida_testing:await("the serving to end", Serving)),
    ?assertEqual(
        {ok, <<"inproc://monitor.pair">>}, weida_testing:await("the call behind the serving", Held)
    ),
    done(Context).

xsub_xpub_proxy() ->
    % Both directions cross, and the capture gets a copy.
    Context = weida_zmq_helpers:context(),
    % The proxy's two ends, plus a capture socket for the trace.
    Frontend = socket(Context, xsub),
    Backend = socket(Context, xpub),
    {ok, _} = weida_zmq:bind(Frontend, <<"inproc://proxy.in">>, infinity),
    {ok, _} = weida_zmq:bind(Backend, <<"inproc://proxy.out">>, infinity),
    {Capture, Trace} = connected(Context, pub, sub, <<"inproc://proxy.capture">>),
    ok = weida_zmq:subscribe(Trace, <<>>, infinity),
    % The capture is a PUB: what it is given before the trace's subscription
    % arrived is dropped (the slow joiner), and the subscription crosses the
    % proxy first. So the trace receives a probe before the proxy runs.
    weida_zmq_helpers:published_once(Capture, [<<"probe">>]),
    ?assertEqual({ok, [<<"probe">>]}, weida_zmq:recv(Trace, infinity)),
    {Device, Running} = parked(fun() -> weida_zmq:proxy(Frontend, Backend, Capture, infinity) end),
    Publisher = socket(Context, pub),
    ok = weida_zmq:connect(Publisher, <<"inproc://proxy.in">>, infinity),
    Subscriber = socket(Context, sub),
    ok = weida_zmq:connect(Subscriber, <<"inproc://proxy.out">>, infinity),
    ok = weida_zmq:subscribe(Subscriber, <<"weather.">>, infinity),
    % Direction one: the subscription travels from the subscriber, through
    % the XPUB, through the proxy, to the XSUB and upstream to the
    % publisher. It has arrived when the publisher's send reaches someone.
    weida_zmq_helpers:published_once(Publisher, [<<"weather.eu">>, <<"rain">>]),
    % Direction two: the message itself, all the way to the subscriber.
    ?assertEqual({ok, [<<"weather.eu">>, <<"rain">>]}, weida_zmq:recv(Subscriber, infinity)),
    % And the capture socket got a copy of what crossed, in both
    % directions: the subscription travelling upstream is a message too, and
    % it crossed first.
    Captured = captured(Trace, [<<"weather.eu">>, <<"rain">>], []),
    ?assert(lists:member([<<1, "weather.">>], Captured)),
    not_done(Running),
    unlink(Device),
    exit(Device, kill),
    done(Context).

captured(Trace, Until, Seen) ->
    {ok, Message} = weida_zmq:recv(Trace, infinity),
    case Message of
        Until -> lists:reverse([Message | Seen]);
        _ -> captured(Trace, Until, [Message | Seen])
    end.

steerable() ->
    Context = weida_zmq_helpers:context(),
    % DEALER on both ends, so both directions of the steering are
    % observable; the streamer's one-way ends are the next test's.
    Frontend = socket(Context, dealer),
    Backend = socket(Context, dealer),
    {ok, _} = weida_zmq:bind(Frontend, <<"inproc://steer.in">>, infinity),
    {ok, _} = weida_zmq:bind(Backend, <<"inproc://steer.out">>, infinity),
    % The control socket is a PAIR: libzmq allows PAIR or REP, and REP is
    % not a device end here (its alternation is the application's).
    {Control, Steering} = connected(Context, pair, pair, <<"inproc://steer.control">>),
    {_, Running} = parked(fun() -> weida_zmq:proxy_steerable(Frontend, Backend, Control, infinity) end),
    Source = socket(Context, dealer),
    ok = weida_zmq:connect(Source, <<"inproc://steer.in">>, infinity),
    Sink = socket(Context, dealer),
    ok = weida_zmq:connect(Sink, <<"inproc://steer.out">>, infinity),
    ok = weida_zmq:send(Source, <<"one">>, infinity),
    ?assertEqual({ok, [<<"one">>]}, weida_zmq:recv(Sink, infinity)),
    % STATISTICS answers on the control socket with the eight counters.
    ok = weida_zmq:send(Steering, ?WEIDA_ZMQ_CONTROL_STATISTICS, infinity),
    {ok, Counters} = weida_zmq:recv(Steering, infinity),
    ?assertEqual(8, length(Counters)),
    <<FrontendIn:64/little>> = hd(Counters),
    ?assert(FrontendIn >= 1),
    {ok, #{frontend_messages_in := Decoded}} = weida_zmq:proxy_statistics_decode(Counters),
    ?assertEqual(FrontendIn, Decoded),
    % PAUSE stops reading; RESUME starts again and the paused message
    % arrives rather than being lost. Only STATISTICS answers: the other
    % three commands are told, not asked, which is libzmq's shape. A command
    % and a message on another socket have no order between them, so the
    % test asks for the counters after PAUSE: their answer says the PAUSE
    % before it was read, and only then does it send the message the pause
    % must hold.
    ok = weida_zmq:send(Steering, ?WEIDA_ZMQ_CONTROL_PAUSE, infinity),
    ok = weida_zmq:send(Steering, ?WEIDA_ZMQ_CONTROL_STATISTICS, infinity),
    {ok, Paused} = weida_zmq:recv(Steering, infinity),
    ?assertEqual(8, length(Paused)),
    ok = weida_zmq:send(Source, <<"two">>, infinity),
    ?assertMatch({error, #{kind := 'EAGAIN'}}, weida_zmq:recv(Sink, 200)),
    ok = weida_zmq:send(Steering, ?WEIDA_ZMQ_CONTROL_RESUME, infinity),
    ?assertEqual({ok, [<<"two">>]}, weida_zmq:recv(Sink, infinity)),
    % TERMINATE ends the proxy and hands back the counters.
    ok = weida_zmq:send(Steering, ?WEIDA_ZMQ_CONTROL_TERMINATE, infinity),
    {ok, Statistics} = weida_testing:await("the proxy to end", Running),
    #{
        frontend_messages_in := MessagesIn,
        backend_messages_out := MessagesOut,
        frontend_bytes_in := BytesIn
    } = Statistics,
    ?assert(MessagesIn >= 2),
    ?assert(MessagesOut >= 2),
    ?assert(BytesIn >= 6),
    % The sockets are given back: the frontend works on its own again.
    ok = weida_zmq:send(Frontend, <<"after the proxy">>, infinity),
    ?assertEqual({ok, [<<"after the proxy">>]}, weida_zmq:recv(Source, infinity)),
    done(Context).

streamer() ->
    % The zguide's streamer: PULL in, PUSH out. A PUSH end cannot be read,
    % and the device does not try: it is a side that never delivers rather
    % than an ENOTSUP at the first poll. The capture socket is a PUSH too,
    % so nothing on this device receives but the frontend.
    Context = weida_zmq_helpers:context(),
    Frontend = socket(Context, pull),
    Backend = socket(Context, push),
    Capture = socket(Context, push),
    {ok, _} = weida_zmq:bind(Frontend, <<"inproc://streamer.in">>, infinity),
    {ok, _} = weida_zmq:bind(Backend, <<"inproc://streamer.out">>, infinity),
    {ok, _} = weida_zmq:bind(Capture, <<"inproc://streamer.capture">>, infinity),
    Producer = socket(Context, push),
    ok = weida_zmq:connect(Producer, <<"inproc://streamer.in">>, infinity),
    Consumer = socket(Context, pull),
    ok = weida_zmq:connect(Consumer, <<"inproc://streamer.out">>, infinity),
    Trace = socket(Context, pull),
    ok = weida_zmq:connect(Trace, <<"inproc://streamer.capture">>, infinity),
    {Device, Running} = parked(fun() -> weida_zmq:proxy(Frontend, Backend, Capture, infinity) end),
    ok = weida_zmq:send(Producer, <<"job 1">>, infinity),
    ?assertEqual({ok, [<<"job 1">>]}, weida_zmq:recv(Consumer, infinity)),
    ?assertEqual({ok, [<<"job 1">>]}, weida_zmq:recv(Trace, infinity)),
    % A streamer does not die at its first poll.
    not_done(Running),
    % The device holds its sockets: a plain call on one waits for it.
    {_, Last} = parked(fun() -> weida_zmq:last_endpoint(Frontend, infinity) end),
    unlink(Device),
    exit(Device, kill),
    ?assertEqual({ok, <<"inproc://streamer.in">>}, weida_testing:await("the call behind the device", Last)),
    done(Context).

device_timeout() ->
    Context = weida_zmq_helpers:context(),
    Frontend = socket(Context, pull),
    Backend = socket(Context, push),
    {ok, _} = weida_zmq:bind(Frontend, <<"inproc://timeout.in">>, infinity),
    {ok, _} = weida_zmq:bind(Backend, <<"inproc://timeout.out">>, infinity),
    ?assertMatch({error, #{kind := 'EAGAIN', expired := true}}, weida_zmq:proxy(Frontend, Backend, 100)),
    % Given back: the frontend receives on its own.
    Producer = socket(Context, push),
    ok = weida_zmq:connect(Producer, <<"inproc://timeout.in">>, infinity),
    ok = weida_zmq:send(Producer, <<"mine">>, infinity),
    ?assertEqual({ok, [<<"mine">>]}, weida_zmq:recv(Frontend, infinity)),
    done(Context).

close_read_end() ->
    Context = weida_zmq_helpers:context(),
    Frontend = socket(Context, pull),
    Backend = socket(Context, push),
    {ok, _} = weida_zmq:bind(Frontend, <<"inproc://closed-device.in">>, infinity),
    {ok, _} = weida_zmq:bind(Backend, <<"inproc://closed-device.out">>, infinity),
    {_, Running} = parked(fun() -> weida_zmq:proxy(Frontend, Backend, infinity) end),
    ok = weida_zmq:close(Frontend),
    ?assertMatch({error, #{kind := 'ENOTSOCK'}}, weida_testing:await("the device to end", Running)),
    ok = weida_zmq:drop(Frontend),
    weida_testing:until("the frontend's slot to come back", fun() ->
        weida_zmq:context_socket_count(Context) =:= 1
    end),
    done(Context).

close_write_end() ->
    % docs/c/zmq.md, "Sockets and threads": a close ends an op holding the
    % socket, a proxy included, whichever way the proxy uses it.
    Context = weida_zmq_helpers:context(),
    Frontend = socket(Context, pull),
    Backend = socket(Context, push),
    {ok, _} = weida_zmq:bind(Frontend, <<"inproc://closed-write-end.in">>, infinity),
    {ok, _} = weida_zmq:bind(Backend, <<"inproc://closed-write-end.out">>, infinity),
    {_, Running} = parked(fun() -> weida_zmq:proxy(Frontend, Backend, infinity) end),
    ok = weida_zmq:close(Backend),
    ?assertMatch({error, #{kind := 'ENOTSOCK'}}, weida_testing:await("the device to end", Running)),
    ok = weida_zmq:drop(Backend),
    weida_testing:until("the backend's slot to come back", fun() ->
        weida_zmq:context_socket_count(Context) =:= 1
    end),
    done(Context).
