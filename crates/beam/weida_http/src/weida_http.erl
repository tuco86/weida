%% HTTP/1.1, HTTP/2 and HTTP/3 for Erlang and Elixir
%% (docs/libraries/http-beam.md): the HTTP client and server of weida over
%% its C ABI libweida_http, one function per function of the C ABI it maps
%% (docs/c/http.md), named like it without the `weida_http_` prefix. From
%% Elixir it is `:weida_http`.
%%
%% A handle (a context, a client, a server, an open request, a body reader,
%% a responder, a body writer) is an opaque term. drop/1 releases it at
%% once; one that is never dropped is released when the garbage collector
%% frees its last term. A dropped handle answers every call with the
%% `closed` error. A response and an exchange are maps: their heads copied
%% out when they arrived, their body (and an exchange's responder) handles
%% taken then; drop/1 of the map drops those. Fields are lists of
%% {Name, Value} pairs in order, names lowercased, values binaries; the
%% values a caller builds (fields, options, TLS terms) are terms checked
%% here and built by the C call that needs them.
%%
%% Every waiting function takes a trailing Timeout (milliseconds or
%% `infinity`; 0 tries once and does not wait). No call blocks a scheduler:
%% the NIF only ever tries, and the calling process waits in a `receive`
%% for the handle's readiness descriptor (weida_core). An operation (a
%% request, a write, a bind, ...) is started once and dropped on every
%% return path, which abandons it when it did not finish: a request is
%% gone, and a body read or written in the middle of a timeout is unusable.
%% A receive (body_reader_chunk/2, server_accept/2) that times out loses
%% nothing.
%%
%% Every failure is {error, Error}: Error is a map with `kind`, the name of
%% the Python package's exception class for it as an atom ('Io', 'Timeout',
%% 'TooLarge', 'ConnectionClosed', ...; 'HttpError' for a code this package
%% does not know), `code`, the R9 code as a snake_case atom (`io`,
%% `too_large`, `closed`, `again` for a wait that gave up, ...; an integer
%% for a code this package does not know), `message`, the library's text,
%% and where they apply `condition`, the step or feature the library names,
%% `os_code`, the OS error of an 'Io' failure, `reason_code`, the stream
%% reset code of a 'Reset', and `max`, the cap of a 'TooLarge'. A caller's
%% mistake (a term of the wrong shape, an unknown key, a value the C type
%% cannot hold, a string with a NUL) is an error of class `error`: `badarg`.
-module(weida_http).

-export([
    version/0,
    library_path/0,
    strerror/1,
    constants/0,
    constant/1,
    drop/1,
    context_new/0,
    context_owned/1,
    context_current/0,
    client_new/0,
    client_new/1,
    client_new/2,
    client_options_validate/1,
    client_request/4,
    client_request/6,
    client_open/4,
    client_open/5,
    open_request_write/3,
    open_request_finish/2,
    open_request_finish_with_trailers/3,
    body_reader_chunk/2,
    body_reader_collect/3,
    body_reader_content_length/1,
    body_reader_trailers/1,
    body_reader_deliver/2,
    body_reader_deliver_stop/1,
    server_new/0,
    server_new/1,
    server_new/2,
    server_options_validate/1,
    server_bind_tcp/3,
    server_bind_tls/4,
    server_bind_quic/4,
    server_accept/2,
    server_deliver/2,
    server_deliver_stop/1,
    server_close/2,
    responder_respond/4,
    responder_respond_bytes/5,
    body_writer_write/3,
    body_writer_finish/2,
    body_writer_finish_with_trailers/3,
    fields_new/1,
    fields_append/3,
    fields_append_sensitive/3,
    fields_insert/3,
    fields_remove/2,
    fields_get/2,
    fields_get/3,
    fields_get_all/2,
    method_check/1,
    status_check/1,
    status_is_informational/1,
    status_is_success/1,
    status_is_redirection/1,
    url_parse/1,
    url_text/1
]).

-ifdef(TEST).
%% The classification of a failure and the reading of a bound address, for
%% the unit tests.
-export([failure/1, bound/1]).
-endif.

-export_type([
    handle/0,
    error/0,
    failure/0,
    fields/0,
    headers/0,
    version/0,
    response/0,
    exchange/0,
    url/0,
    address/0,
    limits/0,
    client_tls/0,
    client_options/0,
    server_options/0,
    server_tls/0
]).

-define(NIF, weida_http_nif).

-define(U64, 16#FFFFFFFFFFFFFFFF).

-type handle() :: reference().
-type error() :: #{
    kind := atom(),
    code := atom() | integer(),
    message := binary(),
    condition => binary(),
    os_code => integer(),
    reason_code => integer(),
    max => non_neg_integer()
}.
-type failure() :: {error, error()}.
%% A sensitive value: never indexed by HTTP/2 or HTTP/3 header compression,
%% and kept in a fun so a printed term or a crash report does not show it.
-type sensitive() :: {sensitive, fun(() -> binary())}.
%% Fields as this package holds them: names lowercased, values binaries,
%% in order, a name repeated as often as it came.
-type fields() :: [{binary(), binary() | sensitive()}].
%% Fields as a call takes them: fields(), pairs of iodata, or a map.
-type headers() :: fields() | [{iodata(), iodata()}] | #{iodata() => iodata()} | undefined.
-type version() :: 'HTTP/1.1' | 'HTTP/2' | 'HTTP/3'.
-type response() :: #{
    status := 100..999,
    version := version(),
    headers := fields(),
    body := handle()
}.
-type exchange() :: #{
    method := binary(),
    scheme := http | https,
    authority := binary(),
    path := binary(),
    version := version(),
    peer := binary(),
    headers := fields(),
    body := handle(),
    responder := handle()
}.
-type url() :: #{
    scheme := http | https,
    host := binary(),
    port := 0..65535,
    path_and_query := binary(),
    authority := binary()
}.
-type address() :: iodata() | {inet:ip_address() | iodata(), inet:port_number()}.
-type limits() :: #{
    max_head_bytes => non_neg_integer(),
    max_fields => non_neg_integer(),
    max_chunk_line => non_neg_integer(),
    max_frame_size => non_neg_integer()
}.
%% A client's TLS terms (weida_core_tls): what the server's certificate must
%% chain to, a client certificate, whether to verify at all. There is no
%% server name: the name checked is the host of each URL.
-type client_tls() :: #{
    ca => weida_core_tls:anchor() | [weida_core_tls:anchor()],
    identity => weida_core_tls:identity(),
    verify => boolean()
}.
-type client_options() :: #{
    tls => client_tls(),
    protocol => auto | http1 | http2 | http3,
    connect_timeout_ms => non_neg_integer(),
    idle_timeout_ms => non_neg_integer(),
    max_idle_per_origin => non_neg_integer(),
    max_resolved_addresses => non_neg_integer(),
    stream_window => non_neg_integer(),
    connection_window => non_neg_integer(),
    limits => limits()
}.
-type server_options() :: #{
    max_connections => non_neg_integer(),
    accept_queue => non_neg_integer(),
    max_concurrent_streams => non_neg_integer(),
    header_timeout_ms => non_neg_integer(),
    idle_timeout_ms => non_neg_integer(),
    close_timeout_ms => non_neg_integer(),
    stream_window => non_neg_integer(),
    connection_window => non_neg_integer(),
    limits => limits()
}.
-type server_tls() :: #{
    identity := weida_core_tls:identity(),
    client_ca => weida_core_tls:anchor() | [weida_core_tls:anchor()],
    client_auth => none | optional | required
}.

%% ---- the library ----

%% The library's version, e.g. <<"0.1.0-alpha.18-dev">>.
-spec version() -> binary().
version() -> ?NIF:version().

%% The file of the C library the NIF opened: weida_native_full's
%% libweida_full when that application is present at weida_http's version,
%% else weida_http's own libweida_http (the loader rule, weida_core_loader).
-spec library_path() -> binary().
library_path() -> ?NIF:library_path().

%% The description of a status code: an R9 atom or an integer of either
%% sign; <<"unknown error">> for an integer the library does not define.
-spec strerror(atom() | integer()) -> binary().
strerror(Code) -> ?NIF:strerror(Code).

%% Every WEIDA_HTTP_* constant of weida_http.h (R7) by name, e.g.
%% <<"WEIDA_HTTP_DEFAULT_MAX_FIELDS">> => 128. include/weida_http.hrl has
%% the methods, statuses and default limits as macros.
-spec constants() -> #{binary() => integer()}.
constants() ->
    case persistent_term:get({?MODULE, constants}, undefined) of
        undefined ->
            Constants = maps:from_list(?NIF:constants()),
            persistent_term:put({?MODULE, constants}, Constants),
            Constants;
        Constants ->
            Constants
    end.

%% One constant by name (a binary, a string or an atom, with or without the
%% WEIDA_HTTP_ prefix); badarg for a name the header has not.
-spec constant(iodata() | atom()) -> integer().
constant(Name) when is_atom(Name) ->
    constant(atom_to_binary(Name));
constant(Name) ->
    Text = iolist_to_binary(Name),
    Full =
        case Text of
            <<"WEIDA_HTTP_", _/binary>> -> Text;
            _ -> <<"WEIDA_HTTP_", Text/binary>>
        end,
    case constants() of
        #{Full := Value} -> Value;
        #{} -> erlang:error(badarg, [Name])
    end.

%% Releases a handle of any kind at once (R1); its pending waits end with
%% the `closed` error. A response or an exchange releases the handles it
%% holds: its body, and an exchange's responder, which answers 500 where it
%% has not answered yet. Dropping twice does nothing.
-spec drop(handle() | response() | exchange()) -> ok.
drop(#{body := Body, responder := Responder}) ->
    ok = ?NIF:drop(Body),
    ?NIF:drop(Responder);
drop(#{body := Body}) ->
    ?NIF:drop(Body);
drop(H) ->
    ?NIF:drop(H).

%% ---- context ----

%% A context with one worker thread per logical processor.
-spec context_new() -> {ok, handle()} | failure().
context_new() ->
    context_owned(
        case erlang:system_info(logical_processors_available) of
            N when is_integer(N) -> N;
            unknown -> erlang:system_info(schedulers_online)
        end
    ).

%% A context owning a reactor of WorkerThreads (at least one) threads, on
%% which every client and server made from it runs. It shuts down in the
%% background once the context and everything made from it are gone, so
%% dropping it first is fine; a copy of the term is the same context.
-spec context_owned(pos_integer()) -> {ok, handle()} | failure().
context_owned(WorkerThreads) when is_integer(WorkerThreads), WorkerThreads >= 1 ->
    result(?NIF:context_owned(WorkerThreads));
context_owned(WorkerThreads) ->
    erlang:error(badarg, [WorkerThreads]).

%% Always 'Runtime': libweida_http owns its reactor and joins no ambient
%% one (Python's Context.current()), kept so a caller who tries learns why.
-spec context_current() -> failure().
context_current() ->
    {error, #{
        kind => 'Runtime',
        code => runtime,
        message => <<"there is no ambient reactor: a context owns its own">>
    }}.

%% ---- the client ----

-spec client_new() -> {ok, handle()} | failure().
client_new() -> client_new(undefined, #{}).

-spec client_new(client_options()) -> {ok, handle()} | failure().
client_new(Options) -> client_new(undefined, Options).

%% A client on Context's reactor (`undefined`: a context of its own, which
%% lives as long as the client), with Options validated: 'Configuration'
%% naming an option that cannot work. It follows no redirects and stores no
%% cookies: a 3xx is a response. Any process may use it at once.
-spec client_new(handle() | undefined, client_options()) -> {ok, handle()} | failure().
client_new(undefined, Options) ->
    Normalized = client_options(Options),
    with_context(fun(Context) -> result(?NIF:client_new(Context, Normalized)) end);
client_new(Context, Options) ->
    result(?NIF:client_new(Context, client_options(Options))).

%% Refuses unusable client options before a client is made, as
%% client_new/2 does: 'Configuration' naming the option.
-spec client_options_validate(client_options()) -> ok | failure().
client_options_validate(Options) ->
    result(?NIF:client_options_validate(client_options(Options))).

-spec client_request(handle(), iodata(), iodata() | url(), timeout()) ->
    {ok, response()} | failure().
client_request(Client, Method, Url, Timeout) ->
    client_request(Client, Method, Url, undefined, undefined, Timeout).

%% Sends a request with a complete Body (iodata, `undefined` for none) and
%% returns the response once its head arrived. Method is a token (<<"GET">>
%% or any other), Url an absolute http or https URL (text or url_parse/1's
%% map), Headers fields, pairs or a map. A 3xx or 4xx is a response. A
%% method that is not a token is 'EncodeError', a URL the client cannot
%% request 'InvalidUrl', https without TLS terms 'Configuration', CONNECT
%% 'Unsupported', and a connection that cannot be made 'Io' or 'Timeout'.
%% A timeout abandons the request.
-spec client_request(handle(), iodata(), iodata() | url(), headers(), iodata() | undefined, timeout()) ->
    {ok, response()} | failure().
client_request(Client, Method, Url, Headers, Body, Timeout) ->
    Deadline = deadline(Timeout),
    op(
        ?NIF:client_request(Client, Method, url_arg(Url), native_fields(Headers), body_arg(Body)),
        fun ?NIF:client_request_op_wait/1,
        Deadline
    ).

-spec client_open(handle(), iodata(), iodata() | url(), timeout()) -> {ok, handle()} | failure().
client_open(Client, Method, Url, Timeout) ->
    client_open(Client, Method, Url, undefined, Timeout).

%% Starts a request whose body the caller writes (open_request_write/3,
%% then open_request_finish/2): returns the open request once the
%% connection is there. Without a content-length field the body is chunked
%% on HTTP/1.1. Never sent twice.
-spec client_open(handle(), iodata(), iodata() | url(), headers(), timeout()) ->
    {ok, handle()} | failure().
client_open(Client, Method, Url, Headers, Timeout) ->
    Deadline = deadline(Timeout),
    op(
        ?NIF:client_open(Client, Method, url_arg(Url), native_fields(Headers)),
        fun ?NIF:client_open_op_wait/1,
        Deadline
    ).

%% Sends Data as the next part of the request body, returning once it
%% reached the connection (the backpressure). 'ProtocolError' past a
%% declared content-length; after a failure or a timeout the request is
%% unusable.
-spec open_request_write(handle(), iodata(), timeout()) -> ok | failure().
open_request_write(Request, Data, Timeout) ->
    Deadline = deadline(Timeout),
    op(?NIF:open_request_write(Request, Data), fun ?NIF:open_request_write_op_wait/1, Deadline).

%% Ends the request body and returns the response. The request is spent: a
%% later write or finish is 'ConnectionClosed'.
-spec open_request_finish(handle(), timeout()) -> {ok, response()} | failure().
open_request_finish(Request, Timeout) ->
    Deadline = deadline(Timeout),
    op(?NIF:open_request_finish(Request), fun ?NIF:open_request_finish_op_wait/1, Deadline).

%% open_request_finish/2 ending the body with trailer fields; on HTTP/1.1
%% only a chunked body carries them ('Unsupported' otherwise).
-spec open_request_finish_with_trailers(handle(), headers(), timeout()) ->
    {ok, response()} | failure().
open_request_finish_with_trailers(Request, Trailers, Timeout) ->
    Deadline = deadline(Timeout),
    op(
        ?NIF:open_request_finish_with_trailers(Request, native_fields(Trailers)),
        fun ?NIF:open_request_finish_op_wait/1,
        Deadline
    ).

%% ---- bodies that arrive ----

%% The next chunk of a body (a body reader, or a response or an exchange
%% for its body): `eof` once it ended. A timeout leaves the body alone:
%% nothing was consumed, and the next call waits again. A failure of the
%% transport or the peer leaves the body unusable.
-spec body_reader_chunk(handle() | response() | exchange(), timeout()) ->
    {ok, binary()} | eof | failure().
body_reader_chunk(Body0, Timeout) ->
    Body = body_of(Body0),
    Deadline = deadline(Timeout),
    result(weida_core:take(?NIF, Body, fun() -> ?NIF:body_reader_chunk(Body) end, Deadline)).

%% The rest of the body, collected under the cap Max bytes (`infinity`
%% asks for no cap by name). A body that is, or turns out to be, longer is
%% 'TooLarge' with `max` the cap, from a declared length before anything is
%% read; the chunks taken before count against the cap and no byte is lost.
%% A timeout abandons the read: the body is unusable afterwards.
-spec body_reader_collect(handle() | response() | exchange(), non_neg_integer() | infinity, timeout()) ->
    {ok, binary()} | failure().
body_reader_collect(Body0, Max, Timeout) ->
    Body = body_of(Body0),
    Cap = cap(Max),
    Deadline = deadline(Timeout),
    Kept = kept_chunks(Body, []),
    Size = iolist_size(Kept),
    Collected =
        case Size > Cap of
            true ->
                {error,
                    failure(#{
                        code => too_large,
                        message => iolist_to_binary(io_lib:format("the body is longer than ~b bytes", [Cap])),
                        max => Cap
                    })};
            false ->
                op(?NIF:body_reader_collect(Body, Cap - Size), fun ?NIF:body_reader_collect_op_wait/1, Deadline)
        end,
    case Collected of
        {ok, Data} ->
            {ok, iolist_to_binary([Kept, Data])};
        {error, #{kind := Kind} = Failure} ->
            give_back_chunks(Body, Kept),
            {error,
                case Kind of
                    'TooLarge' -> Failure#{max => Cap};
                    _ -> Failure
                end}
    end.

%% The chunks a stopped delivery gave back (weida_core:give_back/3), in the
%% order a take returns them.
kept_chunks(Body, Acc) ->
    case ?NIF:take_kept(Body) of
        {ok, {ok, Chunk}} when is_binary(Chunk) ->
            kept_chunks(Body, [Acc, Chunk]);
        {ok, Other} ->
            _ = weida_core:give_back(?NIF, Body, Other),
            Acc;
        none ->
            Acc
    end.

give_back_chunks(Body, Kept) ->
    [_ = weida_core:give_back(?NIF, Body, {ok, C}) || C <- lists:reverse(lists:flatten(Kept)), C =/= <<>>],
    ok.

%% The length the sender declared, `undefined` where it declared none.
-spec body_reader_content_length(handle() | response() | exchange()) ->
    non_neg_integer() | undefined | failure().
body_reader_content_length(Body) -> result(?NIF:body_reader_content_length(body_of(Body))).

%% The trailer fields once the body ended with some; `undefined` before the
%% end, and for a body that ended with none.
-spec body_reader_trailers(handle() | response() | exchange()) -> fields() | undefined | failure().
body_reader_trailers(Body) -> result(?NIF:body_reader_trailers(body_of(Body))).

%% The chunks of a body as messages to To (a pid or a registered name), from
%% a process of its own: {weida_http_chunk, Body, {ok, Chunk}} for each, then
%% {weida_http_chunk, Body, End} with what body_reader_chunk/2 ends with
%% (`eof` or the failure). It ends then, or when To exits.
-spec body_reader_deliver(handle() | response() | exchange(), pid() | atom()) -> {ok, pid()}.
body_reader_deliver(Body0, To) ->
    Body = body_of(Body0),
    weida_core:deliver(?NIF, Body, fun() -> result(?NIF:body_reader_chunk(Body)) end, pid_of(To), weida_http_chunk).

%% Stops a body_reader_deliver/2 process: once this returned it sends
%% nothing more, and a chunk it took but had not sent is the next one
%% taken (or collected).
-spec body_reader_deliver_stop(pid()) -> ok.
body_reader_deliver_stop(Pump) -> weida_core:stop(Pump).

%% ---- the server ----

-spec server_new() -> {ok, handle()} | failure().
server_new() -> server_new(undefined, #{}).

-spec server_new(server_options()) -> {ok, handle()} | failure().
server_new(Options) -> server_new(undefined, Options).

%% A server on Context's reactor (`undefined`: a context of its own),
%% bound to nothing yet, with Options validated.
-spec server_new(handle() | undefined, server_options()) -> {ok, handle()} | failure().
server_new(undefined, Options) ->
    Normalized = server_options(Options),
    with_context(fun(Context) -> result(?NIF:server_new(Context, Normalized)) end);
server_new(Context, Options) ->
    result(?NIF:server_new(Context, server_options(Options))).

%% Refuses unusable server options before a server is made.
-spec server_options_validate(server_options()) -> ok | failure().
server_options_validate(Options) ->
    result(?NIF:server_options_validate(server_options(Options))).

%% Serves plain HTTP/1.1 on Address (<<"ip:port">>, <<"[v6]:port">>, or
%% {Ip, Port} with Ip an inet address or its text; port 0 picks one) and
%% returns where it bound, as inet:sockname/1 does. An address that is not
%% an IP address and a port is 'InvalidArgument'; one that cannot be bound
%% 'Io'.
-spec server_bind_tcp(handle(), address(), timeout()) ->
    {ok, {inet:ip_address(), inet:port_number()}} | failure().
server_bind_tcp(Server, Address, Timeout) ->
    Deadline = deadline(Timeout),
    bound(op(?NIF:server_bind_tcp(Server, bind_address(Address)), fun ?NIF:server_bind_tcp_op_wait/1, Deadline)).

%% Serves HTTPS on Address: HTTP/1.1 and HTTP/2 by ALPN, with the server's
%% TLS terms (an identity the library cannot use is 'Tls').
-spec server_bind_tls(handle(), address(), server_tls(), timeout()) ->
    {ok, {inet:ip_address(), inet:port_number()}} | failure().
server_bind_tls(Server, Address, Tls, Timeout) ->
    bind_secure(Server, Address, Tls, Timeout, fun ?NIF:server_bind_tls/3, fun ?NIF:server_bind_tls_op_wait/1).

%% Serves HTTP/3 on UDP Address (TLS 1.3 only).
-spec server_bind_quic(handle(), address(), server_tls(), timeout()) ->
    {ok, {inet:ip_address(), inet:port_number()}} | failure().
server_bind_quic(Server, Address, Tls, Timeout) ->
    bind_secure(Server, Address, Tls, Timeout, fun ?NIF:server_bind_quic/3, fun ?NIF:server_bind_quic_op_wait/1).

bind_secure(Server, Address, Tls, Timeout, Bind, Wait) ->
    Deadline = deadline(Timeout),
    Text = bind_address(Address),
    case server_tls(Tls) of
        {ok, Terms} -> bound(op(Bind(Server, Text, Terms), Wait, Deadline));
        Failure -> Failure
    end.

%% The next exchange: a map of its request head (`method`, `scheme`,
%% `authority`, `path` with the query, `version`, `peer` as ip:port text,
%% `headers` without pseudo-fields or host), its `body` and its
%% `responder`. 'ConnectionClosed' once server_close/2 began. A timeout
%% leaves the server alone: nothing was consumed. Answer it with
%% responder_respond_bytes/5 or responder_respond/4, then drop/1 it; one
%% dropped unanswered is answered 500.
-spec server_accept(handle(), timeout()) -> {ok, exchange()} | failure().
server_accept(Server, Timeout) ->
    Deadline = deadline(Timeout),
    result(weida_core:take(?NIF, Server, fun() -> ?NIF:server_accept(Server) end, Deadline)).

%% The exchanges of a server as messages to To (a pid or a registered
%% name), from a process of its own: {weida_http_exchange, Server,
%% {ok, Exchange}} for each, then {weida_http_exchange, Server, End} with
%% what server_accept/2 ends with ('ConnectionClosed' once server_close/2
%% began). It ends then, or when To exits.
-spec server_deliver(handle(), pid() | atom()) -> {ok, pid()}.
server_deliver(Server, To) ->
    weida_core:deliver(?NIF, Server, fun() -> result(?NIF:server_accept(Server)) end, pid_of(To), weida_http_exchange).

%% Stops a server_deliver/2 process: once this returned it sends nothing
%% more, and an exchange it took but had not sent is the next one taken.
-spec server_deliver_stop(pid()) -> ok.
server_deliver_stop(Pump) -> weida_core:stop(Pump).

%% Stops accepting, lets the exchanges in flight finish within the options'
%% close_timeout_ms, then drops the rest.
-spec server_close(handle(), timeout()) -> ok | failure().
server_close(Server, Timeout) ->
    Deadline = deadline(Timeout),
    op(?NIF:server_close(Server), fun ?NIF:server_close_op_wait/1, Deadline).

%% ---- answering ----

%% Sends the response head (Status 100 to 999 and not 1xx) and returns the
%% body writer. With a content-length field the body must be exactly that
%% long; without one it is chunked and may end with trailers. A status or
%% fields the library refuses fail the call, and the responder (or the
%% exchange's) is spent either way: a second answer is 'Closed'.
-spec responder_respond(handle() | exchange(), 0..65535, headers(), timeout()) ->
    {ok, handle()} | failure().
responder_respond(Responder, Status, Headers, Timeout) ->
    Deadline = deadline(Timeout),
    op(
        ?NIF:responder_respond(responder_of(Responder), status_arg(Status), native_fields(Headers)),
        fun ?NIF:responder_respond_op_wait/1,
        Deadline
    ).

%% Answers with a whole response, content-length set from Body (iodata,
%% `undefined` for none), returning once it reached the connection. A body
%% on a 204 or 304, or a status the library refuses, is 'ProtocolError';
%% the responder is spent either way.
-spec responder_respond_bytes(handle() | exchange(), 0..65535, headers(), iodata() | undefined, timeout()) ->
    ok | failure().
responder_respond_bytes(Responder, Status, Headers, Body, Timeout) ->
    Deadline = deadline(Timeout),
    op(
        ?NIF:responder_respond_bytes(
            responder_of(Responder), status_arg(Status), native_fields(Headers), body_arg(Body)
        ),
        fun ?NIF:responder_respond_bytes_op_wait/1,
        Deadline
    ).

%% Sends Data as the next part of a response body, returning once it
%% reached the connection (waiting while there is no room or, on HTTP/2
%% and HTTP/3, no flow-control credit). Writing past a declared length
%% aborts the message; so does dropping the writer unfinished.
-spec body_writer_write(handle(), iodata(), timeout()) -> ok | failure().
body_writer_write(Writer, Data, Timeout) ->
    Deadline = deadline(Timeout),
    op(?NIF:body_writer_write(Writer, Data), fun ?NIF:body_writer_write_op_wait/1, Deadline).

%% Ends the body; the writer is spent ('ConnectionClosed' after).
-spec body_writer_finish(handle(), timeout()) -> ok | failure().
body_writer_finish(Writer, Timeout) ->
    Deadline = deadline(Timeout),
    op(?NIF:body_writer_finish(Writer), fun ?NIF:body_writer_finish_op_wait/1, Deadline).

%% Ends the body with trailer fields (on HTTP/1.1 a chunked body only).
-spec body_writer_finish_with_trailers(handle(), headers(), timeout()) -> ok | failure().
body_writer_finish_with_trailers(Writer, Trailers, Timeout) ->
    Deadline = deadline(Timeout),
    op(
        ?NIF:body_writer_finish_with_trailers(Writer, native_fields(Trailers)),
        fun ?NIF:body_writer_finish_op_wait/1,
        Deadline
    ).

%% ---- fields ----

%% Fields from a map or from {Name, Value} pairs (a name may repeat),
%% each judged as fields_append/3 judges it.
-spec fields_new(headers()) -> {ok, fields()} | failure().
fields_new(Init) when is_map(Init) ->
    fields_new(maps:to_list(Init));
fields_new(Init) when is_list(Init) ->
    lists:foldl(
        fun
            ({Name, {sensitive, Value}}, {ok, Fields}) when is_function(Value, 0) ->
                fields_append_sensitive(Fields, Name, Value());
            ({Name, Value}, {ok, Fields}) ->
                fields_append(Fields, Name, Value);
            (Other, {ok, _}) ->
                erlang:error(badarg, [Other]);
            (_Entry, Failure) ->
                Failure
        end,
        {ok, []},
        Init
    );
fields_new(Init) ->
    erlang:error(badarg, [Init]).

%% Adds a field after the others: its name lowercased, its value a binary.
%% The library judges it here ('EncodeError' for a name that is not a
%% token or a value the wire cannot carry: CR, LF, NUL, whitespace at
%% either end), and a refused field is not added.
-spec fields_append(fields(), iodata(), iodata()) -> {ok, fields()} | failure().
fields_append(Fields, Name, Value) ->
    case judged(Name, Value) of
        {ok, Key, Data} -> {ok, Fields ++ [{Key, Data}]};
        Failure -> Failure
    end.

%% fields_append/3 for a credential: never indexed by HTTP/2 or HTTP/3
%% header compression, and kept as {sensitive, Fun}, so a printed term does
%% not show it; fields_get/2 reads it.
-spec fields_append_sensitive(fields(), iodata(), iodata()) -> {ok, fields()} | failure().
fields_append_sensitive(Fields, Name, Value) ->
    case judged(Name, Value) of
        {ok, Key, Data} -> {ok, Fields ++ [{Key, {sensitive, fun() -> Data end}}]};
        Failure -> Failure
    end.

%% Replaces every field named Name with one holding Value, after the rest.
-spec fields_insert(fields(), iodata(), iodata()) -> {ok, fields()} | failure().
fields_insert(Fields, Name, Value) ->
    case judged(Name, Value) of
        {ok, Key, Data} -> {ok, [F || {N, _} = F <- Fields, N =/= Key] ++ [{Key, Data}]};
        Failure -> Failure
    end.

%% Removes every field named Name, ignoring case: whether there was one.
-spec fields_remove(fields(), iodata()) -> {boolean(), fields()}.
fields_remove(Fields, Name) ->
    Key = key(Name),
    Kept = [F || {N, _} = F <- Fields, N =/= Key],
    {length(Kept) =/= length(Fields), Kept}.

%% The first value of Name, ignoring case; `undefined` where it has none.
-spec fields_get(fields(), iodata()) -> binary() | undefined.
fields_get(Fields, Name) -> fields_get(Fields, Name, undefined).

-spec fields_get(fields(), iodata(), Default) -> binary() | Default.
fields_get(Fields, Name, Default) ->
    case fields_get_all(Fields, Name) of
        [Value | _] -> Value;
        [] -> Default
    end.

%% Every value of Name, ignoring case, in order.
-spec fields_get_all(fields(), iodata()) -> [binary()].
fields_get_all(Fields, Name) when is_list(Fields) ->
    Key = key(Name),
    [value(V) || {N, V} <- Fields, N =:= Key];
fields_get_all(Fields, _Name) ->
    erlang:error(badarg, [Fields]).

judged(Name, Value) ->
    case ?NIF:fields_check(Name, Value) of
        ok -> {ok, key(Name), iolist_to_binary(Value)};
        Failure -> result(Failure)
    end.

%% A name as fields hold it; a name with a NUL is badarg, as everywhere.
key(Name) ->
    Bin =
        try iolist_to_binary(Name) of
            B -> B
        catch
            error:badarg -> erlang:error(badarg, [Name])
        end,
    binary:match(Bin, <<0>>) =:= nomatch orelse erlang:error(badarg, [Name]),
    string:lowercase(Bin).

value({sensitive, Fun}) -> Fun();
value(Value) -> Value.

%% Fields as the NIF takes them: [{Name, Value, Sensitive}], or `undefined`.
native_fields(undefined) ->
    undefined;
native_fields(Map) when is_map(Map) ->
    [{N, V, false} || {N, V} <- maps:to_list(Map)];
native_fields(List) when is_list(List) ->
    [native_field(F) || F <- List];
native_fields(Other) ->
    erlang:error(badarg, [Other]).

native_field({Name, {sensitive, Fun}}) when is_function(Fun, 0) -> {Name, Fun(), true};
native_field({Name, Value}) -> {Name, Value, false};
native_field(Other) -> erlang:error(badarg, [Other]).

%% ---- methods, statuses, URLs ----

%% `ok` for a request method: a token (RFC 9110 section 9.1), case-sensitive,
%% any token being a method; 'EncodeError' as the library refuses one.
-spec method_check(iodata()) -> ok | failure().
method_check(Method) ->
    Token =
        try iolist_to_binary(Method) of
            B -> B
        catch
            error:badarg -> erlang:error(badarg, [Method])
        end,
    case Token =/= <<>> andalso lists:all(fun tchar/1, binary_to_list(Token)) of
        true -> ok;
        false -> {error, failure(#{code => encode, message => <<"method is not a token">>})}
    end.

tchar(C) when C >= $a, C =< $z; C >= $A, C =< $Z; C >= $0, C =< $9 -> true;
tchar(C) -> lists:member(C, "!#$%&'*+-.^_`|~").

%% `ok` for a status: three digits, 100 to 999, as Status::new takes it;
%% 'ProtocolError' for another integer.
-spec status_check(integer()) -> ok | failure().
status_check(Code) ->
    case status_is_success(Code) of
        Bool when is_boolean(Bool) -> ok;
        Failure -> Failure
    end.

%% Whether a status is 1xx; 'ProtocolError' outside 100 to 999.
-spec status_is_informational(integer()) -> boolean() | failure().
status_is_informational(Code) -> status_is(fun ?NIF:status_is_informational/1, Code).

%% Whether a status is 2xx.
-spec status_is_success(integer()) -> boolean() | failure().
status_is_success(Code) -> status_is(fun ?NIF:status_is_success/1, Code).

%% Whether a status is 3xx.
-spec status_is_redirection(integer()) -> boolean() | failure().
status_is_redirection(Code) -> status_is(fun ?NIF:status_is_redirection/1, Code).

status_is(Nif, Code) when is_integer(Code), Code >= 0, Code =< 16#FFFF ->
    result(Nif(Code));
status_is(_Nif, Code) when is_integer(Code) ->
    {error,
        failure(#{
            code => protocol,
            message => iolist_to_binary(io_lib:format("status ~b is not three digits", [Code]))
        })};
status_is(_Nif, Code) ->
    erlang:error(badarg, [Code]).

%% An absolute http or https URL parsed by the library, as the request
%% reads it: userinfo is refused, a fragment dropped, every octet must be
%% visible ASCII ('InvalidUrl' naming the rule). `host` is a name or an IP
%% address (IPv6 without brackets), `port` the URL's or the scheme's
%% default, `authority` what a request sends as host or :authority.
-spec url_parse(iodata()) -> {ok, url()} | failure().
url_parse(Text) -> result(?NIF:url_parse(Text)).

%% The text of a parsed URL: scheme, authority, path and query.
-spec url_text(url()) -> binary().
url_text(#{scheme := Scheme, authority := Authority, path_and_query := Path}) ->
    iolist_to_binary([atom_to_binary(Scheme), "://", Authority, Path]);
url_text(Other) ->
    erlang:error(badarg, [Other]).

%% ---- values: checked and normalized for the NIF ----

url_arg(#{} = Url) -> url_text(Url);
url_arg(Text) -> Text.

body_arg(undefined) -> undefined;
body_arg(Body) when is_binary(Body); is_list(Body) -> Body;
body_arg(Other) -> erlang:error(badarg, [Other]).

status_arg(Status) when is_integer(Status), Status >= 0, Status =< 16#FFFF -> Status;
status_arg(Status) -> erlang:error(badarg, [Status]).

body_of(#{body := Body}) -> Body;
body_of(Body) -> Body.

responder_of(#{responder := Responder}) -> Responder;
responder_of(Responder) -> Responder.

cap(infinity) -> ?U64;
cap(Max) when is_integer(Max), Max >= 0, Max =< ?U64 -> Max;
cap(Max) -> erlang:error(badarg, [Max]).

pid_of(Name) when is_atom(Name), Name =/= undefined ->
    case whereis(Name) of
        undefined -> erlang:error(badarg, [Name]);
        Pid -> Pid
    end;
pid_of(Pid) when is_pid(Pid) ->
    Pid;
pid_of(Other) ->
    erlang:error(badarg, [Other]).

%% Runs Fun with a context of its own, which the made handle holds (R13).
with_context(Fun) ->
    case context_new() of
        {ok, Context} ->
            try
                Fun(Context)
            after
                ?NIF:drop(Context)
            end;
        Failure ->
            Failure
    end.

client_options(Options) ->
    options(Options, fun client_option/2).

server_options(Options) ->
    options(Options, fun server_option/2).

options(Options, Check) when is_map(Options) ->
    maps:fold(
        fun
            (_Key, undefined, Acc) -> Acc;
            (Key, Value, Acc) -> Acc#{Key => Check(Key, Value)}
        end,
        #{},
        Options
    );
options(Options, _Check) ->
    erlang:error(badarg, [Options]).

client_option(protocol, auto) -> constant(<<"PROTOCOL_AUTO">>);
client_option(protocol, http1) -> constant(<<"PROTOCOL_HTTP1">>);
client_option(protocol, http2) -> constant(<<"PROTOCOL_HTTP2">>);
client_option(protocol, http3) -> constant(<<"PROTOCOL_HTTP3">>);
client_option(limits, Limits) -> limits(Limits);
client_option(tls, Tls) ->
    % The name the certificate must carry is the host of each URL.
    Terms = weida_core_tls:terms(Tls),
    is_map_key(server_name, Terms) andalso erlang:error(badarg, [{tls, Tls}]),
    Terms;
client_option(Key, N) when
    Key =:= connect_timeout_ms;
    Key =:= idle_timeout_ms;
    Key =:= max_idle_per_origin;
    Key =:= max_resolved_addresses;
    Key =:= stream_window;
    Key =:= connection_window
->
    non_neg(Key, N);
client_option(Key, Value) ->
    erlang:error(badarg, [{Key, Value}]).

server_option(limits, Limits) -> limits(Limits);
server_option(Key, N) when
    Key =:= max_connections;
    Key =:= accept_queue;
    Key =:= max_concurrent_streams;
    Key =:= header_timeout_ms;
    Key =:= idle_timeout_ms;
    Key =:= close_timeout_ms;
    Key =:= stream_window;
    Key =:= connection_window
->
    non_neg(Key, N);
server_option(Key, Value) ->
    erlang:error(badarg, [{Key, Value}]).

limits(Limits) ->
    options(Limits, fun
        (Key, N) when
            Key =:= max_head_bytes; Key =:= max_fields; Key =:= max_chunk_line; Key =:= max_frame_size
        ->
            non_neg(Key, N);
        (Key, Value) ->
            erlang:error(badarg, [{Key, Value}])
    end).

non_neg(_Key, N) when is_integer(N), N >= 0 -> N;
non_neg(Key, Value) -> erlang:error(badarg, [{Key, Value}]).

%% A server's TLS terms as the NIF takes them: `identity` {ChainPem,
%% KeyPem} (weida_core_tls:identity/1: also ssl's #{cert, key}),
%% `client_ca` a list of PEM texts (the library takes no path for them, so
%% a {cacertfile, Path} is read here, where the terms are given; one that
%% cannot be read is 'Tls' naming it), `client_auth` the library's
%% constant.
server_tls(#{identity := Identity} = Tls) ->
    maps:size(maps:without([identity, client_ca, client_auth], Tls)) =:= 0 orelse
        erlang:error(badarg, [Tls]),
    Pair = weida_core_tls:identity(Identity),
    Auth = client_auth(maps:get(client_auth, Tls, none)),
    Anchors =
        case maps:get(client_ca, Tls, []) of
            [] -> [];
            Ca -> weida_core_tls:anchors(Ca)
        end,
    case client_anchors(Anchors, []) of
        {ok, Pems} -> {ok, #{identity => Pair, client_ca => Pems, client_auth => Auth}};
        Failure -> Failure
    end;
server_tls(Other) ->
    erlang:error(badarg, [Other]).

client_auth(none) -> constant(<<"CLIENT_AUTH_NONE">>);
client_auth(optional) -> constant(<<"CLIENT_AUTH_OPTIONAL">>);
client_auth(required) -> constant(<<"CLIENT_AUTH_REQUIRED">>);
client_auth(Other) -> erlang:error(badarg, [Other]).

client_anchors([], Acc) ->
    {ok, lists:reverse(Acc)};
client_anchors([{pem, Pem} | Rest], Acc) ->
    client_anchors(Rest, [Pem | Acc]);
client_anchors([{path, Path} | Rest], Acc) ->
    case file:read_file(Path) of
        {ok, Pem} ->
            client_anchors(Rest, [Pem | Acc]);
        {error, Reason} ->
            {error,
                failure(#{
                    code => tls,
                    message => iolist_to_binary(
                        io_lib:format("cannot read the client anchors ~ts: ~ts", [Path, file:format_error(Reason)])
                    )
                })}
    end.

%% Address as the `ip:port` text a bind takes.
bind_address({Host, Port}) when is_integer(Port), Port >= 0, Port =< 16#FFFF ->
    Text =
        case Host of
            Ip when is_tuple(Ip) ->
                case inet:ntoa(Ip) of
                    {error, _} -> erlang:error(badarg, [{Host, Port}]);
                    T -> list_to_binary(T)
                end;
            _ ->
                try iolist_to_binary(Host) of
                    T -> T
                catch
                    error:badarg -> erlang:error(badarg, [{Host, Port}])
                end
        end,
    case binary:match(Text, <<":">>) of
        nomatch -> iolist_to_binary([Text, $:, integer_to_binary(Port)]);
        _ -> iolist_to_binary([$[, Text, "]:", integer_to_binary(Port)])
    end;
bind_address(Text) when is_binary(Text) ->
    Text;
bind_address(Text) when is_list(Text) ->
    try iolist_to_binary(Text) of
        T -> T
    catch
        error:badarg -> erlang:error(badarg, [Text])
    end;
bind_address(Other) ->
    erlang:error(badarg, [Other]).

%% A bind's {Port, Text} as inet:sockname/1 says it: {Ip, Port}.
bound({ok, {Port, Text}}) ->
    [Host | _] = string:split(Text, ":", trailing),
    Bare = string:trim(Host, both, "[]"),
    case inet:parse_address(binary_to_list(Bare)) of
        {ok, Ip} -> {ok, {Ip, Port}};
        {error, _} -> {ok, {Bare, Port}}
    end;
bound(Other) ->
    Other.

%% ---- errors and waiting ----

%% A NIF's or a wait's outcome with its failure classified, once: a failure
%% classified already is left as it is.
result({error, timeout}) ->
    {error, failure(#{code => again, message => ?NIF:strerror(again)})};
result({error, #{kind := _}} = Classified) ->
    Classified;
result({error, #{code := _} = Raw}) ->
    {error, failure(Raw)};
result(Other) ->
    Other.

%% The error map of a failure the NIF recorded (`code`, `message`, and the
%% record's `condition`, `os_code`, `reason`, `max`): its `kind`, and each
%% field of the record on the kind that carries it, the Python package's
%% _errors.build.
-spec failure(#{code := atom() | integer(), message := binary(), atom() => term()}) -> error().
failure(#{code := Code} = Raw) ->
    Kind = kind(Code),
    Error = (maps:without([reason, os_code, max], Raw))#{kind => Kind},
    keep_if(
        Kind =:= 'TooLarge',
        max,
        Raw,
        max,
        keep_if(Kind =:= 'Reset', reason, Raw, reason_code, keep_if(Kind =:= 'Io', os_code, Raw, os_code, Error))
    ).

keep_if(true, From, Raw, To, Error) when is_map_key(From, Raw) -> Error#{To => maps:get(From, Raw)};
keep_if(_, _From, _Raw, _To, Error) -> Error.

kind(io) -> 'Io';
kind(runtime) -> 'Runtime';
kind(decode) -> 'DecodeError';
kind(encode) -> 'EncodeError';
kind(tls) -> 'Tls';
kind(timeout) -> 'Timeout';
kind(protocol) -> 'ProtocolError';
kind(reset) -> 'Reset';
kind(going_away) -> 'GoingAway';
kind(connection_closed) -> 'ConnectionClosed';
kind(too_large) -> 'TooLarge';
kind(unsupported) -> 'Unsupported';
kind(configuration) -> 'Configuration';
kind(invalid_url) -> 'InvalidUrl';
% The caller's own wait giving up is what Timeout means to the caller of a
% call with a deadline.
kind(again) -> 'Timeout';
kind(intr) -> 'Interrupted';
kind(inval) -> 'InvalidArgument';
kind(closed) -> 'Closed';
kind(panic) -> 'Panic';
kind(_Unknown) -> 'HttpError'.

op(Started, Wait, Deadline) ->
    result(weida_core:op(?NIF, Started, Wait, Deadline)).

deadline(Timeout) when Timeout =:= infinity; is_integer(Timeout), Timeout >= 0 ->
    weida_core:deadline(Timeout);
deadline(Timeout) ->
    erlang:error(badarg, [Timeout]).
