%% The named constants of weida_zmq for Erlang callers
%% (-include_lib("weida_zmq/include/weida_zmq.hrl")): the Python package's
%% DEFAULT_*, ZAP_ENDPOINT and CONTROL_*. Every constant of the header is
%% weida_zmq:constants/0 and weida_zmq:constant/1 (from Elixir too), the
%% control words weida_zmq:steer_command/1; weida_zmq_values_tests holds
%% these to them.
-ifndef(WEIDA_ZMQ_HRL).
-define(WEIDA_ZMQ_HRL, true).

%% ZMQ_LINGER as a finite budget, where libzmq's is infinite.
-define(WEIDA_ZMQ_DEFAULT_CLOSE_BUDGET_MS, 1000).
%% ZMQ_MAXMSGSIZE's default, where libzmq's is "no limit".
-define(WEIDA_ZMQ_DEFAULT_MAX_MESSAGE_SIZE, 1048576).
%% ZMQ_MAX_SOCKETS's default.
-define(WEIDA_ZMQ_DEFAULT_MAX_SOCKETS, 1023).
%% Where a ZAP handler binds its REP socket (27/ZAP).
-define(WEIDA_ZMQ_ZAP_ENDPOINT, <<"inproc://zeromq.zap.01">>).
%% The control words of a steerable proxy.
-define(WEIDA_ZMQ_CONTROL_PAUSE, <<"PAUSE">>).
-define(WEIDA_ZMQ_CONTROL_RESUME, <<"RESUME">>).
-define(WEIDA_ZMQ_CONTROL_TERMINATE, <<"TERMINATE">>).
-define(WEIDA_ZMQ_CONTROL_STATISTICS, <<"STATISTICS">>).
%% Every monitor event: libzmq's ZMQ_EVENT_ALL.
-define(WEIDA_ZMQ_EVENTS_ALL, 16#FFFF).

-endif.
