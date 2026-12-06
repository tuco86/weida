%% The NIF over libweida_mqtt (c_src/weida_mqtt_nif.c): one function per
%% weida_mqtt.h function the package maps, called by the module
%% `weida_mqtt`, which is the API, after the functions every NIF of
%% crates/beam has (version/0 to attached/1, crates/beam/shared/c_src/
%% shared.h), which weida_core calls. Every function returns at once: a try
%% or an op wait that would block returns `again`, and weida_core waits for
%% the handle in a `receive`. A value the caller builds arrives as the map
%% weida_mqtt checked and normalized.
%%
%% Loading it opens the C library weida_core_loader's rule picks: the
%% libweida_full of weida_native_full at weida_mqtt's version, else
%% weida_mqtt's own libweida_mqtt, both in priv/<platform>/.
-module(weida_mqtt_nif).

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
    auth_queue_new/1,
    auth_queue_recv/1,
    auth_request_kind/1,
    auth_request_data/1,
    auth_request_answer/2,
    auth_request_refuse/1,
    client_connect_full/6,
    client_connect_op_wait/1,
    client_client_id/1,
    client_response_information/1,
    client_response_topic/2,
    client_session_present/1,
    client_is_encrypted/1,
    client_keep_alive_us/1,
    client_resumption/1,
    client_session/1,
    client_subscriptions/1,
    client_server_limits/1,
    client_publish/2,
    client_publish_op_wait/1,
    completion_is_error/1,
    client_subscribe_with/3,
    client_subscribe_op_wait/1,
    client_unsubscribe/2,
    client_unsubscribe_op_wait/1,
    client_ping/1,
    client_ping_op_wait/1,
    client_disconnect_with/3,
    client_disconnect_op_wait/1,
    client_reauthenticate/1,
    client_reauthenticate_op_wait/1,
    events_next/1,
    connect_options_validate/2,
    subscription_is_shared/1,
    session_new/2,
    session_client_id/1,
    session_is_empty/1,
    session_in_flight/1,
    session_awaiting_pubrel/1,
    session_send_quota/1,
    session_receive_maximum/1,
    session_clear/1,
    session_subscriptions/1,
    check_topic_filter/1,
    check_topic_name/2,
    matches/2,
    split_shared/1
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
    auth_queue_new/1,
    auth_queue_recv/1,
    auth_request_kind/1,
    auth_request_data/1,
    auth_request_answer/2,
    auth_request_refuse/1,
    client_connect_full/6,
    client_connect_op_wait/1,
    client_client_id/1,
    client_response_information/1,
    client_response_topic/2,
    client_session_present/1,
    client_is_encrypted/1,
    client_keep_alive_us/1,
    client_resumption/1,
    client_session/1,
    client_subscriptions/1,
    client_server_limits/1,
    client_publish/2,
    client_publish_op_wait/1,
    completion_is_error/1,
    client_subscribe_with/3,
    client_subscribe_op_wait/1,
    client_unsubscribe/2,
    client_unsubscribe_op_wait/1,
    client_ping/1,
    client_ping_op_wait/1,
    client_disconnect_with/3,
    client_disconnect_op_wait/1,
    client_reauthenticate/1,
    client_reauthenticate_op_wait/1,
    events_next/1,
    connect_options_validate/2,
    subscription_is_shared/1,
    session_new/2,
    session_client_id/1,
    session_is_empty/1,
    session_in_flight/1,
    session_awaiting_pubrel/1,
    session_send_quota/1,
    session_receive_maximum/1,
    session_clear/1,
    session_subscriptions/1,
    check_topic_filter/1,
    check_topic_name/2,
    matches/2,
    split_shared/1
]).

-on_load(init/0).

init() ->
    {Nif, Library} = weida_core_loader:paths(weida_mqtt, "weida_mqtt_nif", "weida_mqtt"),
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
auth_queue_new(_BoundMs) -> erlang:nif_error(nif_not_loaded).
auth_queue_recv(_Q) -> erlang:nif_error(nif_not_loaded).
auth_request_kind(_R) -> erlang:nif_error(nif_not_loaded).
auth_request_data(_R) -> erlang:nif_error(nif_not_loaded).
auth_request_answer(_R, _Data) -> erlang:nif_error(nif_not_loaded).
auth_request_refuse(_R) -> erlang:nif_error(nif_not_loaded).
client_connect_full(_Ctx, _Address, _Options, _Limits, _Session, _Queue) ->
    erlang:nif_error(nif_not_loaded).
client_connect_op_wait(_Op) -> erlang:nif_error(nif_not_loaded).
client_client_id(_C) -> erlang:nif_error(nif_not_loaded).
client_response_information(_C) -> erlang:nif_error(nif_not_loaded).
client_response_topic(_C, _Suffix) -> erlang:nif_error(nif_not_loaded).
client_session_present(_C) -> erlang:nif_error(nif_not_loaded).
client_is_encrypted(_C) -> erlang:nif_error(nif_not_loaded).
client_keep_alive_us(_C) -> erlang:nif_error(nif_not_loaded).
client_resumption(_C) -> erlang:nif_error(nif_not_loaded).
client_session(_C) -> erlang:nif_error(nif_not_loaded).
client_subscriptions(_C) -> erlang:nif_error(nif_not_loaded).
client_server_limits(_C) -> erlang:nif_error(nif_not_loaded).
client_publish(_C, _Message) -> erlang:nif_error(nif_not_loaded).
client_publish_op_wait(_Op) -> erlang:nif_error(nif_not_loaded).
completion_is_error(_Reason) -> erlang:nif_error(nif_not_loaded).
client_subscribe_with(_C, _Subscriptions, _Identifier) -> erlang:nif_error(nif_not_loaded).
client_subscribe_op_wait(_Op) -> erlang:nif_error(nif_not_loaded).
client_unsubscribe(_C, _Filters) -> erlang:nif_error(nif_not_loaded).
client_unsubscribe_op_wait(_Op) -> erlang:nif_error(nif_not_loaded).
client_ping(_C) -> erlang:nif_error(nif_not_loaded).
client_ping_op_wait(_Op) -> erlang:nif_error(nif_not_loaded).
client_disconnect_with(_C, _Reason, _SessionExpiryMs) -> erlang:nif_error(nif_not_loaded).
client_disconnect_op_wait(_Op) -> erlang:nif_error(nif_not_loaded).
client_reauthenticate(_C) -> erlang:nif_error(nif_not_loaded).
client_reauthenticate_op_wait(_Op) -> erlang:nif_error(nif_not_loaded).
events_next(_E) -> erlang:nif_error(nif_not_loaded).
connect_options_validate(_Options, _Limits) -> erlang:nif_error(nif_not_loaded).
subscription_is_shared(_Subscription) -> erlang:nif_error(nif_not_loaded).
session_new(_ClientId, _Limits) -> erlang:nif_error(nif_not_loaded).
session_client_id(_S) -> erlang:nif_error(nif_not_loaded).
session_is_empty(_S) -> erlang:nif_error(nif_not_loaded).
session_in_flight(_S) -> erlang:nif_error(nif_not_loaded).
session_awaiting_pubrel(_S) -> erlang:nif_error(nif_not_loaded).
session_send_quota(_S) -> erlang:nif_error(nif_not_loaded).
session_receive_maximum(_S) -> erlang:nif_error(nif_not_loaded).
session_clear(_S) -> erlang:nif_error(nif_not_loaded).
session_subscriptions(_S) -> erlang:nif_error(nif_not_loaded).
check_topic_filter(_Filter) -> erlang:nif_error(nif_not_loaded).
check_topic_name(_Topic, _AllowEmpty) -> erlang:nif_error(nif_not_loaded).
matches(_Filter, _Topic) -> erlang:nif_error(nif_not_loaded).
split_shared(_Filter) -> erlang:nif_error(nif_not_loaded).
