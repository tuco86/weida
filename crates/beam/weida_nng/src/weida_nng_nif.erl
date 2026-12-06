%% The NIF over libweida_nng (c_src/weida_nng_nif.c): one function per
%% weida_nng.h function the package maps, called by the module `weida_nng`,
%% which is the API, after the functions every NIF of crates/beam has
%% (version/0 to attached/1, crates/beam/shared/c_src/shared.h), which
%% weida_core calls. Every function returns at once: a try or an op wait
%% that would block returns `again`, and weida_core waits for the handle in
%% a `receive`. A function of the surface every socket type shares takes a
%% socket of any type that has it (the handle carries its type). A value the
%% caller builds arrives as the map weida_nng checked and normalized.
%%
%% Loading it opens the C library weida_core_loader's rule picks: the
%% libweida_full of weida_native_full at weida_nng's version, else
%% weida_nng's own libweida_nng, both in priv/<platform>/.
-module(weida_nng_nif).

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
    protocols/0,
    option_count/0,
    option_row/1,
    context_owned/1,
    context_owned_with/1,
    context_socket_count/1,
    context_is_closed/1,
    context_max_sockets/1,
    context_worker_threads/1,
    context_close_budget_us/1,
    context_max_inproc_name_bytes/1,
    context_shutdown/1,
    context_shutdown_op_wait/1,
    socket_options_validate/1,
    socket_options_validate_for/2,
    tls_config_validate/2,
    socket_new/3,
    raw_socket_open/3,
    socket_dial/3,
    socket_dial_op_wait/1,
    socket_listen/3,
    socket_listen_op_wait/1,
    socket_dial_nonblocking/2,
    socket_notify/2,
    socket_pipe_count/1,
    socket_pipe_infos/1,
    socket_protocol/1,
    socket_options/1,
    socket_close/1,
    socket_recv/1,
    socket_send/2,
    socket_send_op_wait/1,
    socket_try_send/2,
    socket_context/2,
    socket_dropped/1,
    req_socket_resend_time_us/1,
    surveyor_socket_survey_time_us/1,
    surveyor_socket_discarded_late/1,
    pair1_socket_dropped_over_ttl/1,
    pair1_socket_max_ttl/1,
    sub_socket_subscribe/2,
    sub_socket_unsubscribe/2,
    sub_socket_subscriptions/1,
    sub_socket_discarded/1,
    ctx_id/1,
    ctx_send/2,
    ctx_send_op_wait/1,
    ctx_recv/1,
    raw_socket_send/3,
    raw_socket_send_to/4,
    raw_socket_send_to_op_wait/1,
    raw_socket_send_to_all/5,
    device/2,
    device_op_wait/1,
    pipe_queue_new/1,
    pipe_queue_set_bound_ms/2,
    pipe_queue_recv/1,
    pipe_queue_dropped/1,
    pipe_event_kind/1,
    pipe_event_accept/1,
    pipe_event_reject/2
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
    protocols/0,
    option_count/0,
    option_row/1,
    context_owned/1,
    context_owned_with/1,
    context_socket_count/1,
    context_is_closed/1,
    context_max_sockets/1,
    context_worker_threads/1,
    context_close_budget_us/1,
    context_max_inproc_name_bytes/1,
    context_shutdown/1,
    context_shutdown_op_wait/1,
    socket_options_validate/1,
    socket_options_validate_for/2,
    tls_config_validate/2,
    socket_new/3,
    raw_socket_open/3,
    socket_dial/3,
    socket_dial_op_wait/1,
    socket_listen/3,
    socket_listen_op_wait/1,
    socket_dial_nonblocking/2,
    socket_notify/2,
    socket_pipe_count/1,
    socket_pipe_infos/1,
    socket_protocol/1,
    socket_options/1,
    socket_close/1,
    socket_recv/1,
    socket_send/2,
    socket_send_op_wait/1,
    socket_try_send/2,
    socket_context/2,
    socket_dropped/1,
    req_socket_resend_time_us/1,
    surveyor_socket_survey_time_us/1,
    surveyor_socket_discarded_late/1,
    pair1_socket_dropped_over_ttl/1,
    pair1_socket_max_ttl/1,
    sub_socket_subscribe/2,
    sub_socket_unsubscribe/2,
    sub_socket_subscriptions/1,
    sub_socket_discarded/1,
    ctx_id/1,
    ctx_send/2,
    ctx_send_op_wait/1,
    ctx_recv/1,
    raw_socket_send/3,
    raw_socket_send_to/4,
    raw_socket_send_to_op_wait/1,
    raw_socket_send_to_all/5,
    device/2,
    device_op_wait/1,
    pipe_queue_new/1,
    pipe_queue_set_bound_ms/2,
    pipe_queue_recv/1,
    pipe_queue_dropped/1,
    pipe_event_kind/1,
    pipe_event_accept/1,
    pipe_event_reject/2
]).

-on_load(init/0).

init() ->
    {Nif, Library} = weida_core_loader:paths(weida_nng, "weida_nng_nif", "weida_nng"),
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
protocols() -> erlang:nif_error(nif_not_loaded).
option_count() -> erlang:nif_error(nif_not_loaded).
option_row(_I) -> erlang:nif_error(nif_not_loaded).
context_owned(_Threads) -> erlang:nif_error(nif_not_loaded).
context_owned_with(_Config) -> erlang:nif_error(nif_not_loaded).
context_socket_count(_Ctx) -> erlang:nif_error(nif_not_loaded).
context_is_closed(_Ctx) -> erlang:nif_error(nif_not_loaded).
context_max_sockets(_Ctx) -> erlang:nif_error(nif_not_loaded).
context_worker_threads(_Ctx) -> erlang:nif_error(nif_not_loaded).
context_close_budget_us(_Ctx) -> erlang:nif_error(nif_not_loaded).
context_max_inproc_name_bytes(_Ctx) -> erlang:nif_error(nif_not_loaded).
context_shutdown(_Ctx) -> erlang:nif_error(nif_not_loaded).
context_shutdown_op_wait(_Op) -> erlang:nif_error(nif_not_loaded).
socket_options_validate(_Options) -> erlang:nif_error(nif_not_loaded).
socket_options_validate_for(_Options, _Protocol) -> erlang:nif_error(nif_not_loaded).
tls_config_validate(_Tls, _Listening) -> erlang:nif_error(nif_not_loaded).
socket_new(_Protocol, _Ctx, _Options) -> erlang:nif_error(nif_not_loaded).
raw_socket_open(_Ctx, _Protocol, _Options) -> erlang:nif_error(nif_not_loaded).
socket_dial(_S, _Url, _Options) -> erlang:nif_error(nif_not_loaded).
socket_dial_op_wait(_Op) -> erlang:nif_error(nif_not_loaded).
socket_listen(_S, _Url, _Options) -> erlang:nif_error(nif_not_loaded).
socket_listen_op_wait(_Op) -> erlang:nif_error(nif_not_loaded).
socket_dial_nonblocking(_S, _Url) -> erlang:nif_error(nif_not_loaded).
socket_notify(_S, _Queue) -> erlang:nif_error(nif_not_loaded).
socket_pipe_count(_S) -> erlang:nif_error(nif_not_loaded).
socket_pipe_infos(_S) -> erlang:nif_error(nif_not_loaded).
socket_protocol(_S) -> erlang:nif_error(nif_not_loaded).
socket_options(_S) -> erlang:nif_error(nif_not_loaded).
socket_close(_S) -> erlang:nif_error(nif_not_loaded).
socket_recv(_S) -> erlang:nif_error(nif_not_loaded).
socket_send(_S, _Body) -> erlang:nif_error(nif_not_loaded).
socket_send_op_wait(_Op) -> erlang:nif_error(nif_not_loaded).
socket_try_send(_S, _Body) -> erlang:nif_error(nif_not_loaded).
socket_context(_S, _Implicit) -> erlang:nif_error(nif_not_loaded).
socket_dropped(_S) -> erlang:nif_error(nif_not_loaded).
req_socket_resend_time_us(_S) -> erlang:nif_error(nif_not_loaded).
surveyor_socket_survey_time_us(_S) -> erlang:nif_error(nif_not_loaded).
surveyor_socket_discarded_late(_S) -> erlang:nif_error(nif_not_loaded).
pair1_socket_dropped_over_ttl(_S) -> erlang:nif_error(nif_not_loaded).
pair1_socket_max_ttl(_S) -> erlang:nif_error(nif_not_loaded).
sub_socket_subscribe(_S, _Prefix) -> erlang:nif_error(nif_not_loaded).
sub_socket_unsubscribe(_S, _Prefix) -> erlang:nif_error(nif_not_loaded).
sub_socket_subscriptions(_S) -> erlang:nif_error(nif_not_loaded).
sub_socket_discarded(_S) -> erlang:nif_error(nif_not_loaded).
ctx_id(_C) -> erlang:nif_error(nif_not_loaded).
ctx_send(_C, _Body) -> erlang:nif_error(nif_not_loaded).
ctx_send_op_wait(_Op) -> erlang:nif_error(nif_not_loaded).
ctx_recv(_C) -> erlang:nif_error(nif_not_loaded).
raw_socket_send(_R, _Header, _Body) -> erlang:nif_error(nif_not_loaded).
raw_socket_send_to(_R, _Pipe, _Header, _Body) -> erlang:nif_error(nif_not_loaded).
raw_socket_send_to_op_wait(_Op) -> erlang:nif_error(nif_not_loaded).
raw_socket_send_to_all(_R, _Excluding, _Pipe, _Header, _Body) -> erlang:nif_error(nif_not_loaded).
device(_First, _Second) -> erlang:nif_error(nif_not_loaded).
device_op_wait(_Op) -> erlang:nif_error(nif_not_loaded).
pipe_queue_new(_BoundMs) -> erlang:nif_error(nif_not_loaded).
pipe_queue_set_bound_ms(_Q, _BoundMs) -> erlang:nif_error(nif_not_loaded).
pipe_queue_recv(_Q) -> erlang:nif_error(nif_not_loaded).
pipe_queue_dropped(_Q) -> erlang:nif_error(nif_not_loaded).
pipe_event_kind(_E) -> erlang:nif_error(nif_not_loaded).
pipe_event_accept(_E) -> erlang:nif_error(nif_not_loaded).
pipe_event_reject(_E, _Cause) -> erlang:nif_error(nif_not_loaded).
