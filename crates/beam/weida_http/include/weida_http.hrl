%% The constants of weida_http for Erlang callers
%% (-include_lib("weida_http/include/weida_http.hrl")): the Python package's
%% Method and Status constants and its DEFAULT_MAX_*. Every constant of the
%% header is weida_http:constants/0 and weida_http:constant/1 (from Elixir
%% too); weida_http_values_tests holds these to it.
-ifndef(WEIDA_HTTP_HRL).
-define(WEIDA_HTTP_HRL, true).

%% The nine methods of RFC 9110 section 9; any other token is a method too.
-define(WEIDA_HTTP_GET, <<"GET">>).
-define(WEIDA_HTTP_HEAD, <<"HEAD">>).
-define(WEIDA_HTTP_POST, <<"POST">>).
-define(WEIDA_HTTP_PUT, <<"PUT">>).
-define(WEIDA_HTTP_DELETE, <<"DELETE">>).
-define(WEIDA_HTTP_OPTIONS, <<"OPTIONS">>).
-define(WEIDA_HTTP_PATCH, <<"PATCH">>).
-define(WEIDA_HTTP_TRACE, <<"TRACE">>).
-define(WEIDA_HTTP_CONNECT, <<"CONNECT">>).

%% The six statuses the library names; any three digits are a status.
-define(WEIDA_HTTP_STATUS_OK, 200).
-define(WEIDA_HTTP_STATUS_NO_CONTENT, 204).
-define(WEIDA_HTTP_STATUS_BAD_REQUEST, 400).
-define(WEIDA_HTTP_STATUS_NOT_FOUND, 404).
-define(WEIDA_HTTP_STATUS_INTERNAL_SERVER_ERROR, 500).
-define(WEIDA_HTTP_STATUS_NOT_IMPLEMENTED, 501).

%% What a limit left out of the options is (Limits::DEFAULT).
-define(WEIDA_HTTP_DEFAULT_MAX_HEAD_BYTES, 65536).
-define(WEIDA_HTTP_DEFAULT_MAX_FIELDS, 128).
-define(WEIDA_HTTP_DEFAULT_MAX_CHUNK_LINE, 1024).
-define(WEIDA_HTTP_DEFAULT_MAX_FRAME_SIZE, 16384).

-endif.
