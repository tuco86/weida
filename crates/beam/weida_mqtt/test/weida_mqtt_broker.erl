%% The broker the interop tests run against: rumqttd 0.20.0 on
%% 127.0.0.1:21884, the listener of crates/mqtt/weida-mqtt/tests/interop/
%% rumqttd.toml, probed once per node. Where nothing answers, the tests that
%% need it are left out with the command that starts one (as the Python,
%% JavaScript and JVM packages skip them). Not 1883: that is where a
%% developer's own broker lives.
-module(weida_mqtt_broker).

-export([address/0, tests/2, client_id/0]).

address() -> <<"127.0.0.1:21884">>.

%% Tests, the list of weida_testing:tests/1, where the broker answers;
%% otherwise none, and a line saying why and how to start one.
tests(Module, Tests) ->
    case available() of
        true ->
            weida_testing:tests(Tests);
        false ->
            io:format(
                user,
                "~s: ~b tests skipped: no MQTT broker on ~s. Start one with:~n"
                "  cargo +1.99.1 install rumqttd --version 0.20.0~n"
                "  rumqttd -c crates/mqtt/weida-mqtt/tests/interop/rumqttd.toml -q~n",
                [Module, length(Tests), address()]
            ),
            []
    end.

available() ->
    case persistent_term:get({?MODULE, available}, undefined) of
        undefined ->
            Answers =
                case gen_tcp:connect({127, 0, 0, 1}, 21884, [binary, {active, false}], 1000) of
                    {ok, Socket} ->
                        gen_tcp:close(Socket),
                        true;
                    {error, _} ->
                        false
                end,
            persistent_term:put({?MODULE, available}, Answers),
            Answers;
        Answers ->
            Answers
    end.

%% A Client Identifier no other run has used: sessions outlive a test run
%% by design, so a fixed one makes a second run of a session test start
%% against the state the first one left.
client_id() ->
    iolist_to_binary(
        io_lib:format("w3beam-~.16b-~b", [
            erlang:system_time(microsecond), erlang:unique_integer([positive])
        ])
    ).
