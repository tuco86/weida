%% The NIF over libweida_zmq (c_src/weida_zmq_nif.c): one function per
%% weida_zmq.h function the package maps, or per shape the socket types
%% share, called by the module `weida_zmq`, which is the API, after the
%% functions every NIF of crates/beam has (version/0 to attached/1,
%% crates/beam/shared/c_src/shared.h), which weida_core calls. Every
%% function returns at once but split/2, which waits for an op in flight on
%% the socket it consumes on a dirty I/O scheduler: a try or an op wait that
%% would block returns `again`, and so does a plain call while an op holds
%% its socket. state_* are the state the module keeps beside a socket's
%% handle (weida_zmq, "Ops that hold a socket").
%%
%% Loading it opens the C library weida_core_loader's rule picks: the
%% libweida_full of weida_native_full at weida_zmq's version, else
%% weida_zmq's own libweida_zmq, both in priv/<platform>/.
-module(weida_zmq_nif).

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
    zap_endpoint/0,
    steer_command/1,
    options/0,
    option_refusal/1,
    context_owned/3,
    context_max_sockets/1,
    context_worker_threads/1,
    context_close_budget_ms/1,
    context_socket_count/1,
    context_is_terminated/1,
    context_shutdown/1,
    context_shutdown_op_wait/1,
    socket_new/4,
    bind/2,
    bind_op_wait/1,
    connect/2,
    unbind/2,
    disconnect/2,
    last_endpoint/1,
    peer_count/1,
    connections/1,
    socket_monitor/2,
    close/1,
    recv/1,
    recv_forwarded/1,
    send/2,
    send_op_wait/1,
    try_send/2,
    publish/2,
    subscribe/2,
    unsubscribe/2,
    subscriptions/1,
    subscriber_count/1,
    anybody_wants/2,
    routing_keys/1,
    refuse/2,
    awaiting_reply/1,
    owes_reply/1,
    has_peer/1,
    split/2,
    state_new/0,
    state_hold/1,
    state_release/2,
    state_watch/2,
    state_unwatch/2,
    state_wake/1,
    state_retired/1,
    monitor_recv/1,
    monitor_resubscribe/1,
    monitor_serve_pair/2,
    monitor_serve_pair_op_wait/1,
    monitor_event_decode/1,
    proxy/4,
    proxy_op_wait/1,
    proxy_statistics_decode/1,
    curve_keypair/0,
    curve_public_key_parse/1,
    curve_public_key_to_z85/1,
    curve_secret_key_parse/1,
    curve_secret_key_to_z85/1,
    curve_secret_key_public_key/1,
    zap_request_decode/1,
    zap_reply_allowed/3,
    zap_reply_refused/3,
    zap_reply_decode/1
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
    zap_endpoint/0,
    steer_command/1,
    options/0,
    option_refusal/1,
    context_owned/3,
    context_max_sockets/1,
    context_worker_threads/1,
    context_close_budget_ms/1,
    context_socket_count/1,
    context_is_terminated/1,
    context_shutdown/1,
    context_shutdown_op_wait/1,
    socket_new/4,
    bind/2,
    bind_op_wait/1,
    connect/2,
    unbind/2,
    disconnect/2,
    last_endpoint/1,
    peer_count/1,
    connections/1,
    socket_monitor/2,
    close/1,
    recv/1,
    recv_forwarded/1,
    send/2,
    send_op_wait/1,
    try_send/2,
    publish/2,
    subscribe/2,
    unsubscribe/2,
    subscriptions/1,
    subscriber_count/1,
    anybody_wants/2,
    routing_keys/1,
    refuse/2,
    awaiting_reply/1,
    owes_reply/1,
    has_peer/1,
    split/2,
    state_new/0,
    state_hold/1,
    state_release/2,
    state_watch/2,
    state_unwatch/2,
    state_wake/1,
    state_retired/1,
    monitor_recv/1,
    monitor_resubscribe/1,
    monitor_serve_pair/2,
    monitor_serve_pair_op_wait/1,
    monitor_event_decode/1,
    proxy/4,
    proxy_op_wait/1,
    proxy_statistics_decode/1,
    curve_keypair/0,
    curve_public_key_parse/1,
    curve_public_key_to_z85/1,
    curve_secret_key_parse/1,
    curve_secret_key_to_z85/1,
    curve_secret_key_public_key/1,
    zap_request_decode/1,
    zap_reply_allowed/3,
    zap_reply_refused/3,
    zap_reply_decode/1
]).

-on_load(init/0).

init() ->
    {Nif, Library} = weida_core_loader:paths(weida_zmq, "weida_zmq_nif", "weida_zmq"),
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
zap_endpoint() -> erlang:nif_error(nif_not_loaded).
steer_command(_Steer) -> erlang:nif_error(nif_not_loaded).
options() -> erlang:nif_error(nif_not_loaded).
option_refusal(_Name) -> erlang:nif_error(nif_not_loaded).
context_owned(_MaxSockets, _WorkerThreads, _CloseBudgetMs) -> erlang:nif_error(nif_not_loaded).
context_max_sockets(_Ctx) -> erlang:nif_error(nif_not_loaded).
context_worker_threads(_Ctx) -> erlang:nif_error(nif_not_loaded).
context_close_budget_ms(_Ctx) -> erlang:nif_error(nif_not_loaded).
context_socket_count(_Ctx) -> erlang:nif_error(nif_not_loaded).
context_is_terminated(_Ctx) -> erlang:nif_error(nif_not_loaded).
context_shutdown(_Ctx) -> erlang:nif_error(nif_not_loaded).
context_shutdown_op_wait(_Op) -> erlang:nif_error(nif_not_loaded).
socket_new(_Ctx, _Type, _Rows, _Own) -> erlang:nif_error(nif_not_loaded).
bind(_S, _Endpoint) -> erlang:nif_error(nif_not_loaded).
bind_op_wait(_Op) -> erlang:nif_error(nif_not_loaded).
connect(_S, _Endpoint) -> erlang:nif_error(nif_not_loaded).
unbind(_S, _Endpoint) -> erlang:nif_error(nif_not_loaded).
disconnect(_S, _Endpoint) -> erlang:nif_error(nif_not_loaded).
last_endpoint(_S) -> erlang:nif_error(nif_not_loaded).
peer_count(_S) -> erlang:nif_error(nif_not_loaded).
connections(_S) -> erlang:nif_error(nif_not_loaded).
socket_monitor(_S, _Events) -> erlang:nif_error(nif_not_loaded).
close(_S) -> erlang:nif_error(nif_not_loaded).
recv(_S) -> erlang:nif_error(nif_not_loaded).
recv_forwarded(_S) -> erlang:nif_error(nif_not_loaded).
send(_S, _Message) -> erlang:nif_error(nif_not_loaded).
send_op_wait(_Op) -> erlang:nif_error(nif_not_loaded).
try_send(_S, _Message) -> erlang:nif_error(nif_not_loaded).
publish(_S, _Message) -> erlang:nif_error(nif_not_loaded).
subscribe(_S, _Prefix) -> erlang:nif_error(nif_not_loaded).
unsubscribe(_S, _Prefix) -> erlang:nif_error(nif_not_loaded).
subscriptions(_S) -> erlang:nif_error(nif_not_loaded).
subscriber_count(_S) -> erlang:nif_error(nif_not_loaded).
anybody_wants(_S, _Topic) -> erlang:nif_error(nif_not_loaded).
routing_keys(_S) -> erlang:nif_error(nif_not_loaded).
refuse(_S, _Reason) -> erlang:nif_error(nif_not_loaded).
awaiting_reply(_S) -> erlang:nif_error(nif_not_loaded).
owes_reply(_S) -> erlang:nif_error(nif_not_loaded).
has_peer(_S) -> erlang:nif_error(nif_not_loaded).
split(_S, _State) -> erlang:nif_error(nif_not_loaded).
state_new() -> erlang:nif_error(nif_not_loaded).
state_hold(_State) -> erlang:nif_error(nif_not_loaded).
state_release(_State, _Id) -> erlang:nif_error(nif_not_loaded).
state_watch(_State, _Ref) -> erlang:nif_error(nif_not_loaded).
state_unwatch(_State, _Ref) -> erlang:nif_error(nif_not_loaded).
state_wake(_State) -> erlang:nif_error(nif_not_loaded).
state_retired(_State) -> erlang:nif_error(nif_not_loaded).
monitor_recv(_M) -> erlang:nif_error(nif_not_loaded).
monitor_resubscribe(_M) -> erlang:nif_error(nif_not_loaded).
monitor_serve_pair(_M, _Pair) -> erlang:nif_error(nif_not_loaded).
monitor_serve_pair_op_wait(_Op) -> erlang:nif_error(nif_not_loaded).
monitor_event_decode(_Message) -> erlang:nif_error(nif_not_loaded).
proxy(_Frontend, _Backend, _Capture, _Control) -> erlang:nif_error(nif_not_loaded).
proxy_op_wait(_Op) -> erlang:nif_error(nif_not_loaded).
proxy_statistics_decode(_Message) -> erlang:nif_error(nif_not_loaded).
curve_keypair() -> erlang:nif_error(nif_not_loaded).
curve_public_key_parse(_Key) -> erlang:nif_error(nif_not_loaded).
curve_public_key_to_z85(_Key) -> erlang:nif_error(nif_not_loaded).
curve_secret_key_parse(_Key) -> erlang:nif_error(nif_not_loaded).
curve_secret_key_to_z85(_Key) -> erlang:nif_error(nif_not_loaded).
curve_secret_key_public_key(_Key) -> erlang:nif_error(nif_not_loaded).
zap_request_decode(_Message) -> erlang:nif_error(nif_not_loaded).
zap_reply_allowed(_RequestId, _UserId, _Metadata) -> erlang:nif_error(nif_not_loaded).
zap_reply_refused(_RequestId, _Status, _Text) -> erlang:nif_error(nif_not_loaded).
zap_reply_decode(_Message) -> erlang:nif_error(nif_not_loaded).
