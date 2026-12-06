%% The constants of weida_nng for Erlang callers
%% (-include_lib("weida_nng/include/weida_nng.hrl")): the numbers the Python
%% package exports to compare a configuration against, and the handshake
%% timeout's default and the pipe-event queue's capacity, all from
%% weida_nng.h. Every constant of the header is weida_nng:constants/0 and
%% weida_nng:constant/1 (from Elixir too); weida_nng_values_tests holds these
%% to it.
-ifndef(WEIDA_NNG_HRL).
-define(WEIDA_NNG_HRL, true).

%% Sockets one context holds, pipes one socket admits.
-define(WEIDA_NNG_DEFAULT_MAX_SOCKETS, 1023).
-define(WEIDA_NNG_DEFAULT_MAX_PIPES, 1024).
%% NNG_OPT_RECVMAXSZ's default, 1 MiB (0 is no limit).
-define(WEIDA_NNG_DEFAULT_RECV_MAX_SIZE, 1048576).
%% The largest send or receive depth.
-define(WEIDA_NNG_MAX_QUEUE_DEPTH, 8192).
%% The largest hop ceiling NNG's own source accepts, and the manual's.
-define(WEIDA_NNG_NNG_MAX_TTL, 15).
-define(WEIDA_NNG_SPEC_MAX_TTL, 255).
%% NNG_MAXADDRLEN: the longest endpoint URL in bytes.
-define(WEIDA_NNG_MAXADDRLEN, 128).
%% Durations in milliseconds: a context's close budget, a surveyor's
%% window, a REQ context's resend time, a connection's handshake.
-define(WEIDA_NNG_DEFAULT_CLOSE_BUDGET_MS, 1000).
-define(WEIDA_NNG_DEFAULT_SURVEY_TIME_MS, 1000).
-define(WEIDA_NNG_DEFAULT_RESEND_TIME_MS, 60000).
-define(WEIDA_NNG_DEFAULT_HANDSHAKE_TIMEOUT_MS, 10000).
%% The pipe events a queue holds unread.
-define(WEIDA_NNG_PIPE_QUEUE_CAPACITY, 1024).

-endif.
