%% The constants of weida_nats for Erlang callers
%% (-include_lib("weida_nats/include/weida_nats.hrl")): the Python package's
%% three. Every constant of weida_nats.h is weida_nats:constants/0 and
%% weida_nats:constant/1, the inbox prefix weida_nats:inbox_prefix/0 (from
%% Elixir too); weida_nats_values_tests holds these to them.
-ifndef(WEIDA_NATS_HRL).
-define(WEIDA_NATS_HRL, true).

%% The status of the fast no-responder answer, a message's `status`.
-define(WEIDA_NATS_NO_RESPONDERS, 503).
%% The default port of a NATS server.
-define(WEIDA_NATS_DEFAULT_PORT, 4222).
%% What an inbox subject starts with unless the `inbox_prefix` option says
%% otherwise.
-define(WEIDA_NATS_INBOX_PREFIX, <<"_INBOX.">>).

-endif.
