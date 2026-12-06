%% The constants of weida_amqp for Erlang callers
%% (-include_lib("weida_amqp/include/weida_amqp.hrl")): the Python package's
%% eight, durations in milliseconds. Every constant of the header is
%% weida_amqp:constants/0 and weida_amqp:constant/1 (from Elixir too);
%% weida_amqp_options_tests holds these to it.
-ifndef(WEIDA_AMQP_HRL).
-define(WEIDA_AMQP_HRL, true).

%% The IANA ports: plain, and TLS from the first octet (Part 5 section 5.2).
-define(WEIDA_AMQP_PORT, 5672).
-define(WEIDA_AMQP_SECURE_PORT, 5671).
%% What a connection offers where the options name nothing.
-define(WEIDA_AMQP_DEFAULT_MAX_FRAME_SIZE, 131072).
-define(WEIDA_AMQP_DEFAULT_IDLE_TIME_OUT_MS, 60000).
-define(WEIDA_AMQP_DEFAULT_CHANNEL_MAX, 255).
-define(WEIDA_AMQP_DEFAULT_HANDSHAKE_TIMEOUT_MS, 15000).
%% What a session offers where the options name nothing.
-define(WEIDA_AMQP_DEFAULT_WINDOW, 400).
-define(WEIDA_AMQP_DEFAULT_HANDLE_MAX, 255).

-endif.
