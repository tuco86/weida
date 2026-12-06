%% The NIF over libweida_http (c_src/weida_http_nif.c): one function per
%% weida_http.h function the package maps, called by the module
%% `weida_http`, which is the API, after the functions every NIF of
%% crates/beam has (version/0 to attached/1, crates/beam/shared/c_src/
%% shared.h), which weida_core calls. Every function returns at once: a try
%% or an op wait that would block returns `again`, and weida_core waits for
%% the handle in a `receive`. A value the caller builds arrives as the term
%% weida_http checked and normalized.
%%
%% Loading it opens the C library weida_core_loader's rule picks: the
%% libweida_full of weida_native_full at weida_http's version, else
%% weida_http's own libweida_http, both in priv/<platform>/.
-module(weida_http_nif).

-export([
    version/0,
    strerror/1,
    library_path/0,
    load_error/0,
    drop/1,
    select/3,
    select_cancel/2,
    keep/2,
    take_kept/1,
    attach/2,
    attached/1,
    constants/0,
    fields_check/2,
    url_parse/1,
    status_is_informational/1,
    status_is_success/1,
    status_is_redirection/1,
    client_options_validate/1,
    server_options_validate/1,
    context_owned/1,
    client_new/2,
    client_request/5,
    client_request_op_wait/1,
    client_open/4,
    client_open_op_wait/1,
    open_request_write/2,
    open_request_write_op_wait/1,
    open_request_finish/1,
    open_request_finish_with_trailers/2,
    open_request_finish_op_wait/1,
    body_reader_chunk/1,
    body_reader_content_length/1,
    body_reader_trailers/1,
    body_reader_collect/2,
    body_reader_collect_op_wait/1,
    server_new/2,
    server_bind_tcp/2,
    server_bind_tcp_op_wait/1,
    server_bind_tls/3,
    server_bind_tls_op_wait/1,
    server_bind_quic/3,
    server_bind_quic_op_wait/1,
    server_accept/1,
    server_close/1,
    server_close_op_wait/1,
    responder_respond/3,
    responder_respond_op_wait/1,
    responder_respond_bytes/4,
    responder_respond_bytes_op_wait/1,
    body_writer_write/2,
    body_writer_write_op_wait/1,
    body_writer_finish/1,
    body_writer_finish_with_trailers/2,
    body_writer_finish_op_wait/1
]).

-nifs([
    version/0,
    strerror/1,
    library_path/0,
    load_error/0,
    drop/1,
    select/3,
    select_cancel/2,
    keep/2,
    take_kept/1,
    attach/2,
    attached/1,
    constants/0,
    fields_check/2,
    url_parse/1,
    status_is_informational/1,
    status_is_success/1,
    status_is_redirection/1,
    client_options_validate/1,
    server_options_validate/1,
    context_owned/1,
    client_new/2,
    client_request/5,
    client_request_op_wait/1,
    client_open/4,
    client_open_op_wait/1,
    open_request_write/2,
    open_request_write_op_wait/1,
    open_request_finish/1,
    open_request_finish_with_trailers/2,
    open_request_finish_op_wait/1,
    body_reader_chunk/1,
    body_reader_content_length/1,
    body_reader_trailers/1,
    body_reader_collect/2,
    body_reader_collect_op_wait/1,
    server_new/2,
    server_bind_tcp/2,
    server_bind_tcp_op_wait/1,
    server_bind_tls/3,
    server_bind_tls_op_wait/1,
    server_bind_quic/3,
    server_bind_quic_op_wait/1,
    server_accept/1,
    server_close/1,
    server_close_op_wait/1,
    responder_respond/3,
    responder_respond_op_wait/1,
    responder_respond_bytes/4,
    responder_respond_bytes_op_wait/1,
    body_writer_write/2,
    body_writer_write_op_wait/1,
    body_writer_finish/1,
    body_writer_finish_with_trailers/2,
    body_writer_finish_op_wait/1
]).

-on_load(init/0).

init() ->
    {Nif, Library} = weida_core_loader:paths(weida_http, "weida_http_nif", "weida_http"),
    weida_core_loader:loaded(erlang:load_nif(Nif, Library), fun load_error/0).

version() -> erlang:nif_error(nif_not_loaded).
strerror(_Code) -> erlang:nif_error(nif_not_loaded).
library_path() -> erlang:nif_error(nif_not_loaded).
load_error() -> erlang:nif_error(nif_not_loaded).
drop(_H) -> erlang:nif_error(nif_not_loaded).
select(_H, _Ref, _TakesKept) -> erlang:nif_error(nif_not_loaded).
select_cancel(_H, _Ref) -> erlang:nif_error(nif_not_loaded).
keep(_H, _Result) -> erlang:nif_error(nif_not_loaded).
take_kept(_H) -> erlang:nif_error(nif_not_loaded).
attach(_H, _Term) -> erlang:nif_error(nif_not_loaded).
attached(_H) -> erlang:nif_error(nif_not_loaded).
constants() -> erlang:nif_error(nif_not_loaded).
fields_check(_Name, _Value) -> erlang:nif_error(nif_not_loaded).
url_parse(_Text) -> erlang:nif_error(nif_not_loaded).
status_is_informational(_Code) -> erlang:nif_error(nif_not_loaded).
status_is_success(_Code) -> erlang:nif_error(nif_not_loaded).
status_is_redirection(_Code) -> erlang:nif_error(nif_not_loaded).
client_options_validate(_Options) -> erlang:nif_error(nif_not_loaded).
server_options_validate(_Options) -> erlang:nif_error(nif_not_loaded).
context_owned(_Threads) -> erlang:nif_error(nif_not_loaded).
client_new(_Ctx, _Options) -> erlang:nif_error(nif_not_loaded).
client_request(_C, _Method, _Url, _Fields, _Body) -> erlang:nif_error(nif_not_loaded).
client_request_op_wait(_Op) -> erlang:nif_error(nif_not_loaded).
client_open(_C, _Method, _Url, _Fields) -> erlang:nif_error(nif_not_loaded).
client_open_op_wait(_Op) -> erlang:nif_error(nif_not_loaded).
open_request_write(_O, _Data) -> erlang:nif_error(nif_not_loaded).
open_request_write_op_wait(_Op) -> erlang:nif_error(nif_not_loaded).
open_request_finish(_O) -> erlang:nif_error(nif_not_loaded).
open_request_finish_with_trailers(_O, _Trailers) -> erlang:nif_error(nif_not_loaded).
open_request_finish_op_wait(_Op) -> erlang:nif_error(nif_not_loaded).
body_reader_chunk(_B) -> erlang:nif_error(nif_not_loaded).
body_reader_content_length(_B) -> erlang:nif_error(nif_not_loaded).
body_reader_trailers(_B) -> erlang:nif_error(nif_not_loaded).
body_reader_collect(_B, _Max) -> erlang:nif_error(nif_not_loaded).
body_reader_collect_op_wait(_Op) -> erlang:nif_error(nif_not_loaded).
server_new(_Ctx, _Options) -> erlang:nif_error(nif_not_loaded).
server_bind_tcp(_S, _Address) -> erlang:nif_error(nif_not_loaded).
server_bind_tcp_op_wait(_Op) -> erlang:nif_error(nif_not_loaded).
server_bind_tls(_S, _Address, _Tls) -> erlang:nif_error(nif_not_loaded).
server_bind_tls_op_wait(_Op) -> erlang:nif_error(nif_not_loaded).
server_bind_quic(_S, _Address, _Tls) -> erlang:nif_error(nif_not_loaded).
server_bind_quic_op_wait(_Op) -> erlang:nif_error(nif_not_loaded).
server_accept(_S) -> erlang:nif_error(nif_not_loaded).
server_close(_S) -> erlang:nif_error(nif_not_loaded).
server_close_op_wait(_Op) -> erlang:nif_error(nif_not_loaded).
responder_respond(_R, _Status, _Fields) -> erlang:nif_error(nif_not_loaded).
responder_respond_op_wait(_Op) -> erlang:nif_error(nif_not_loaded).
responder_respond_bytes(_R, _Status, _Fields, _Body) -> erlang:nif_error(nif_not_loaded).
responder_respond_bytes_op_wait(_Op) -> erlang:nif_error(nif_not_loaded).
body_writer_write(_W, _Data) -> erlang:nif_error(nif_not_loaded).
body_writer_write_op_wait(_Op) -> erlang:nif_error(nif_not_loaded).
body_writer_finish(_W) -> erlang:nif_error(nif_not_loaded).
body_writer_finish_with_trailers(_W, _Trailers) -> erlang:nif_error(nif_not_loaded).
body_writer_finish_op_wait(_Op) -> erlang:nif_error(nif_not_loaded).
