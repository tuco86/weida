%% The NIF over libweida_nats (c_src/weida_nats_nif.c): one function per
%% weida_nats.h function the package maps, called by the module
%% `weida_nats`, which is the API, after the functions every NIF of
%% crates/beam has (version/0 to attached/1, crates/beam/shared/c_src/
%% shared.h), which weida_core calls. Every function returns at once: a try
%% or an op wait that would block returns `again`, and weida_core waits for
%% the handle in a `receive`. A value the caller builds arrives as the term
%% weida_nats checked and normalized.
%%
%% Loading it opens the C library weida_core_loader's rule picks: the
%% libweida_full of weida_native_full at weida_nats's version, else
%% weida_nats's own libweida_nats, both in priv/<platform>/.
-module(weida_nats_nif).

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
    context_owned/1,
    nonce_queue_new/1,
    nonce_queue_recv/1,
    nonce_request_nonce/1,
    nonce_request_answer/3,
    nonce_request_refuse/1,
    connection_connect/6,
    connection_connect_op_wait/1,
    connection_options_validate/2,
    connection_options_credentials_kind/1,
    connection_info/1,
    connection_state/1,
    connection_refusals/1,
    connection_max_payload/1,
    connection_headers_supported/1,
    connection_is_lame_duck/1,
    connection_publish/3,
    connection_publish_with/5,
    connection_publish_op_wait/1,
    headers_len/1,
    connection_subscribe/2,
    connection_subscribe_with_queue_group/3,
    connection_subscribe_op_wait/1,
    connection_request/4,
    connection_request_op_wait/1,
    connection_request_many/5,
    connection_request_many_op_wait/1,
    connection_flush/1,
    connection_flush_op_wait/1,
    connection_close/1,
    connection_close_op_wait/1,
    connection_lame_duck_notice/1,
    connection_lame_duck_notice_op_wait/1,
    connection_closed/1,
    connection_closed_op_wait/1,
    subscription_next/1,
    subscription_unsubscribe/1,
    subscription_unsubscribe_after/2,
    subscription_sid/1,
    subscription_subject/1,
    subscription_queue_group/1,
    subscription_dropped/1,
    subscription_refusal/1,
    refusals_next/1,
    refusals_lost/1,
    subject_matches/2,
    check_publish_subject/1,
    check_subscribe_subject/1,
    check_queue_group/1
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
    context_owned/1,
    nonce_queue_new/1,
    nonce_queue_recv/1,
    nonce_request_nonce/1,
    nonce_request_answer/3,
    nonce_request_refuse/1,
    connection_connect/6,
    connection_connect_op_wait/1,
    connection_options_validate/2,
    connection_options_credentials_kind/1,
    connection_info/1,
    connection_state/1,
    connection_refusals/1,
    connection_max_payload/1,
    connection_headers_supported/1,
    connection_is_lame_duck/1,
    connection_publish/3,
    connection_publish_with/5,
    connection_publish_op_wait/1,
    headers_len/1,
    connection_subscribe/2,
    connection_subscribe_with_queue_group/3,
    connection_subscribe_op_wait/1,
    connection_request/4,
    connection_request_op_wait/1,
    connection_request_many/5,
    connection_request_many_op_wait/1,
    connection_flush/1,
    connection_flush_op_wait/1,
    connection_close/1,
    connection_close_op_wait/1,
    connection_lame_duck_notice/1,
    connection_lame_duck_notice_op_wait/1,
    connection_closed/1,
    connection_closed_op_wait/1,
    subscription_next/1,
    subscription_unsubscribe/1,
    subscription_unsubscribe_after/2,
    subscription_sid/1,
    subscription_subject/1,
    subscription_queue_group/1,
    subscription_dropped/1,
    subscription_refusal/1,
    refusals_next/1,
    refusals_lost/1,
    subject_matches/2,
    check_publish_subject/1,
    check_subscribe_subject/1,
    check_queue_group/1
]).

-on_load(init/0).

init() ->
    {Nif, Library} = weida_core_loader:paths(weida_nats, "weida_nats_nif", "weida_nats"),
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
context_owned(_Threads) -> erlang:nif_error(nif_not_loaded).
nonce_queue_new(_BoundMs) -> erlang:nif_error(nif_not_loaded).
nonce_queue_recv(_Q) -> erlang:nif_error(nif_not_loaded).
nonce_request_nonce(_R) -> erlang:nif_error(nif_not_loaded).
nonce_request_answer(_R, _Signature, _PublicKey) -> erlang:nif_error(nif_not_loaded).
nonce_request_refuse(_R) -> erlang:nif_error(nif_not_loaded).
connection_connect(_Ctx, _Host, _Port, _Options, _Tls, _Queue) -> erlang:nif_error(nif_not_loaded).
connection_connect_op_wait(_Op) -> erlang:nif_error(nif_not_loaded).
connection_options_validate(_Options, _Tls) -> erlang:nif_error(nif_not_loaded).
connection_options_credentials_kind(_Options) -> erlang:nif_error(nif_not_loaded).
connection_info(_C) -> erlang:nif_error(nif_not_loaded).
connection_state(_C) -> erlang:nif_error(nif_not_loaded).
connection_refusals(_C) -> erlang:nif_error(nif_not_loaded).
connection_max_payload(_C) -> erlang:nif_error(nif_not_loaded).
connection_headers_supported(_C) -> erlang:nif_error(nif_not_loaded).
connection_is_lame_duck(_C) -> erlang:nif_error(nif_not_loaded).
connection_publish(_C, _Subject, _Payload) -> erlang:nif_error(nif_not_loaded).
connection_publish_with(_C, _Subject, _ReplyTo, _Block, _Payload) -> erlang:nif_error(nif_not_loaded).
connection_publish_op_wait(_Op) -> erlang:nif_error(nif_not_loaded).
headers_len(_Block) -> erlang:nif_error(nif_not_loaded).
connection_subscribe(_C, _Subject) -> erlang:nif_error(nif_not_loaded).
connection_subscribe_with_queue_group(_C, _Subject, _Group) -> erlang:nif_error(nif_not_loaded).
connection_subscribe_op_wait(_Op) -> erlang:nif_error(nif_not_loaded).
connection_request(_C, _Subject, _Payload, _WindowMs) -> erlang:nif_error(nif_not_loaded).
connection_request_op_wait(_Op) -> erlang:nif_error(nif_not_loaded).
connection_request_many(_C, _Subject, _Payload, _WindowMs, _Max) -> erlang:nif_error(nif_not_loaded).
connection_request_many_op_wait(_Op) -> erlang:nif_error(nif_not_loaded).
connection_flush(_C) -> erlang:nif_error(nif_not_loaded).
connection_flush_op_wait(_Op) -> erlang:nif_error(nif_not_loaded).
connection_close(_C) -> erlang:nif_error(nif_not_loaded).
connection_close_op_wait(_Op) -> erlang:nif_error(nif_not_loaded).
connection_lame_duck_notice(_C) -> erlang:nif_error(nif_not_loaded).
connection_lame_duck_notice_op_wait(_Op) -> erlang:nif_error(nif_not_loaded).
connection_closed(_C) -> erlang:nif_error(nif_not_loaded).
connection_closed_op_wait(_Op) -> erlang:nif_error(nif_not_loaded).
subscription_next(_S) -> erlang:nif_error(nif_not_loaded).
subscription_unsubscribe(_S) -> erlang:nif_error(nif_not_loaded).
subscription_unsubscribe_after(_S, _MaxMsgs) -> erlang:nif_error(nif_not_loaded).
subscription_sid(_S) -> erlang:nif_error(nif_not_loaded).
subscription_subject(_S) -> erlang:nif_error(nif_not_loaded).
subscription_queue_group(_S) -> erlang:nif_error(nif_not_loaded).
subscription_dropped(_S) -> erlang:nif_error(nif_not_loaded).
subscription_refusal(_S) -> erlang:nif_error(nif_not_loaded).
refusals_next(_R) -> erlang:nif_error(nif_not_loaded).
refusals_lost(_R) -> erlang:nif_error(nif_not_loaded).
subject_matches(_Pattern, _Subject) -> erlang:nif_error(nif_not_loaded).
check_publish_subject(_Subject) -> erlang:nif_error(nif_not_loaded).
check_subscribe_subject(_Subject) -> erlang:nif_error(nif_not_loaded).
check_queue_group(_Group) -> erlang:nif_error(nif_not_loaded).
