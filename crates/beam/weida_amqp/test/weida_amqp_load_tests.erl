%% Which C library this application opened. The loader rule itself is
%% weida_core_loader's (weida's weida_loader_io_tests, the combination);
%% this is what this application adds: its own library, of its own version.
%% The Python package's tests/unit/test_load.py, as the JVM package's
%% LoadTest. The unit tier.
-module(weida_amqp_load_tests).

-include_lib("eunit/include/eunit.hrl").

load_test_() ->
    weida_testing:tests([
        {"this node follows the loader rule", fun loader_rule/0},
        {"the library is of this application's version", fun version/0}
    ]).

loader_rule() ->
    % The test profile has no weida_native_full, so the library is the
    % application's own, in its priv/<platform>/.
    Path = weida_amqp:library_path(),
    ?assertEqual(
        weida_core_loader:library_file("weida_amqp"), filename:basename(binary_to_list(Path))
    ),
    ?assertEqual(
        filename:join(weida_core_loader:priv_dir(weida_amqp), weida_core_loader:platform()),
        filename:dirname(binary_to_list(Path))
    ).

version() ->
    % The version the NIF was built for, the workspace's: the loader stub
    % refuses a library of another.
    ?assertEqual(weida_core_loader:app_vsn(weida_amqp), weida_amqp:version()),
    ?assertMatch({match, _}, re:run(weida_amqp:version(), "^\\d+\\.\\d+\\.\\d+")).
