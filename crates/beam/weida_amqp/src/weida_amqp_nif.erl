%% The NIF over libweida_amqp (c_src/weida_amqp_nif.c): one function per
%% weida_amqp.h function the package maps, called by the module
%% `weida_amqp`, which is the API, after the functions every NIF of
%% crates/beam has (version/0 to attached/1, crates/beam/shared/c_src/
%% shared.h), which weida_core calls. Every function returns at once: a take
%% or an op wait that would block, and an accessor of a link or a session
%% while an operation of it runs, return `again`, and weida_core waits for
%% the handle in a `receive` (weida_amqp asks an accessor again). A value the
%% caller builds arrives as the map weida_amqp checked and normalized; a
%% value read is a map of the header's integers and encoded AMQP values,
%% which weida_amqp names and decodes.
%%
%% Loading it opens the C library weida_core_loader's rule picks: the
%% libweida_full of weida_native_full at weida_amqp's version, else
%% weida_amqp's own libweida_amqp, both in priv/<platform>/.
-module(weida_amqp_nif).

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
    unmapped_channel_condition/0,
    context_owned/1,
    connection_connect/4,
    connection_connect_op_wait/1,
    connection_options_validate/1,
    connection_begin/2,
    connection_begin_op_wait/1,
    connection_close/3,
    connection_close_op_wait/1,
    connection_closed/1,
    connection_closed_op_wait/1,
    connection_state/1,
    connection_remote/1,
    connection_get_options/1,
    session_attach/2,
    session_attach_op_wait/1,
    link_options_validate/1,
    session_options_new/1,
    session_flow/2,
    session_flow_op_wait/1,
    session_end/3,
    session_end_op_wait/1,
    session_outgoing_channel/1,
    session_incoming_channel/1,
    session_get_state/1,
    session_windows/1,
    session_may_send/1,
    session_next_event/1,
    link_grant_credit/2,
    link_grant_credit_op_wait/1,
    link_drain/1,
    link_drain_op_wait/1,
    link_stop/1,
    link_stop_op_wait/1,
    link_replenish_session_window/1,
    link_replenish_session_window_op_wait/1,
    link_accept/2,
    link_accept_op_wait/1,
    link_reject/4,
    link_reject_op_wait/1,
    link_release/2,
    link_release_op_wait/1,
    link_modify/4,
    link_modify_op_wait/1,
    link_settle/4,
    link_settle_op_wait/1,
    link_settled/2,
    link_settled_op_wait/1,
    link_send/2,
    link_send_op_wait/1,
    link_send_payload/2,
    link_send_payload_op_wait/1,
    link_detach/4,
    link_detach_op_wait/1,
    link_name/1,
    link_role/1,
    link_output_handle/1,
    link_input_handle/1,
    link_get_state/1,
    link_negotiated/1,
    link_remote_source/1,
    link_remote_target/1,
    link_credit/1,
    link_may_send/1,
    link_unsettled/1,
    link_next_event/1,
    link_next_delivery/1,
    message_encode/1,
    message_decode/1,
    source_encode/1,
    source_decode/1,
    target_encode/1,
    target_decode/1,
    outcome_new/1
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
    unmapped_channel_condition/0,
    context_owned/1,
    connection_connect/4,
    connection_connect_op_wait/1,
    connection_options_validate/1,
    connection_begin/2,
    connection_begin_op_wait/1,
    connection_close/3,
    connection_close_op_wait/1,
    connection_closed/1,
    connection_closed_op_wait/1,
    connection_state/1,
    connection_remote/1,
    connection_get_options/1,
    session_attach/2,
    session_attach_op_wait/1,
    link_options_validate/1,
    session_options_new/1,
    session_flow/2,
    session_flow_op_wait/1,
    session_end/3,
    session_end_op_wait/1,
    session_outgoing_channel/1,
    session_incoming_channel/1,
    session_get_state/1,
    session_windows/1,
    session_may_send/1,
    session_next_event/1,
    link_grant_credit/2,
    link_grant_credit_op_wait/1,
    link_drain/1,
    link_drain_op_wait/1,
    link_stop/1,
    link_stop_op_wait/1,
    link_replenish_session_window/1,
    link_replenish_session_window_op_wait/1,
    link_accept/2,
    link_accept_op_wait/1,
    link_reject/4,
    link_reject_op_wait/1,
    link_release/2,
    link_release_op_wait/1,
    link_modify/4,
    link_modify_op_wait/1,
    link_settle/4,
    link_settle_op_wait/1,
    link_settled/2,
    link_settled_op_wait/1,
    link_send/2,
    link_send_op_wait/1,
    link_send_payload/2,
    link_send_payload_op_wait/1,
    link_detach/4,
    link_detach_op_wait/1,
    link_name/1,
    link_role/1,
    link_output_handle/1,
    link_input_handle/1,
    link_get_state/1,
    link_negotiated/1,
    link_remote_source/1,
    link_remote_target/1,
    link_credit/1,
    link_may_send/1,
    link_unsettled/1,
    link_next_event/1,
    link_next_delivery/1,
    message_encode/1,
    message_decode/1,
    source_encode/1,
    source_decode/1,
    target_encode/1,
    target_decode/1,
    outcome_new/1
]).

-on_load(init/0).

init() ->
    {Nif, Library} = weida_core_loader:paths(weida_amqp, "weida_amqp_nif", "weida_amqp"),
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
unmapped_channel_condition() -> erlang:nif_error(nif_not_loaded).
context_owned(_Threads) -> erlang:nif_error(nif_not_loaded).
connection_connect(_Ctx, _Host, _Port, _Options) -> erlang:nif_error(nif_not_loaded).
connection_connect_op_wait(_Op) -> erlang:nif_error(nif_not_loaded).
connection_options_validate(_Options) -> erlang:nif_error(nif_not_loaded).
connection_begin(_Conn, _Options) -> erlang:nif_error(nif_not_loaded).
connection_begin_op_wait(_Op) -> erlang:nif_error(nif_not_loaded).
connection_close(_Conn, _Condition, _Description) -> erlang:nif_error(nif_not_loaded).
connection_close_op_wait(_Op) -> erlang:nif_error(nif_not_loaded).
connection_closed(_Conn) -> erlang:nif_error(nif_not_loaded).
connection_closed_op_wait(_Op) -> erlang:nif_error(nif_not_loaded).
connection_state(_Conn) -> erlang:nif_error(nif_not_loaded).
connection_remote(_Conn) -> erlang:nif_error(nif_not_loaded).
connection_get_options(_Conn) -> erlang:nif_error(nif_not_loaded).
session_attach(_Session, _Options) -> erlang:nif_error(nif_not_loaded).
session_attach_op_wait(_Op) -> erlang:nif_error(nif_not_loaded).
link_options_validate(_Options) -> erlang:nif_error(nif_not_loaded).
session_options_new(_Options) -> erlang:nif_error(nif_not_loaded).
session_flow(_Session, _Echo) -> erlang:nif_error(nif_not_loaded).
session_flow_op_wait(_Op) -> erlang:nif_error(nif_not_loaded).
session_end(_Session, _Condition, _Description) -> erlang:nif_error(nif_not_loaded).
session_end_op_wait(_Op) -> erlang:nif_error(nif_not_loaded).
session_outgoing_channel(_Session) -> erlang:nif_error(nif_not_loaded).
session_incoming_channel(_Session) -> erlang:nif_error(nif_not_loaded).
session_get_state(_Session) -> erlang:nif_error(nif_not_loaded).
session_windows(_Session) -> erlang:nif_error(nif_not_loaded).
session_may_send(_Session) -> erlang:nif_error(nif_not_loaded).
session_next_event(_Session) -> erlang:nif_error(nif_not_loaded).
link_grant_credit(_Link, _Credit) -> erlang:nif_error(nif_not_loaded).
link_grant_credit_op_wait(_Op) -> erlang:nif_error(nif_not_loaded).
link_drain(_Link) -> erlang:nif_error(nif_not_loaded).
link_drain_op_wait(_Op) -> erlang:nif_error(nif_not_loaded).
link_stop(_Link) -> erlang:nif_error(nif_not_loaded).
link_stop_op_wait(_Op) -> erlang:nif_error(nif_not_loaded).
link_replenish_session_window(_Link) -> erlang:nif_error(nif_not_loaded).
link_replenish_session_window_op_wait(_Op) -> erlang:nif_error(nif_not_loaded).
link_accept(_Link, _Id) -> erlang:nif_error(nif_not_loaded).
link_accept_op_wait(_Op) -> erlang:nif_error(nif_not_loaded).
link_reject(_Link, _Id, _Condition, _Description) -> erlang:nif_error(nif_not_loaded).
link_reject_op_wait(_Op) -> erlang:nif_error(nif_not_loaded).
link_release(_Link, _Id) -> erlang:nif_error(nif_not_loaded).
link_release_op_wait(_Op) -> erlang:nif_error(nif_not_loaded).
link_modify(_Link, _Id, _Failed, _Undeliverable) -> erlang:nif_error(nif_not_loaded).
link_modify_op_wait(_Op) -> erlang:nif_error(nif_not_loaded).
link_settle(_Link, _First, _Last, _Outcome) -> erlang:nif_error(nif_not_loaded).
link_settle_op_wait(_Op) -> erlang:nif_error(nif_not_loaded).
link_settled(_Link, _Id) -> erlang:nif_error(nif_not_loaded).
link_settled_op_wait(_Op) -> erlang:nif_error(nif_not_loaded).
link_send(_Link, _Message) -> erlang:nif_error(nif_not_loaded).
link_send_op_wait(_Op) -> erlang:nif_error(nif_not_loaded).
link_send_payload(_Link, _Octets) -> erlang:nif_error(nif_not_loaded).
link_send_payload_op_wait(_Op) -> erlang:nif_error(nif_not_loaded).
link_detach(_Link, _Closed, _Condition, _Description) -> erlang:nif_error(nif_not_loaded).
link_detach_op_wait(_Op) -> erlang:nif_error(nif_not_loaded).
link_name(_Link) -> erlang:nif_error(nif_not_loaded).
link_role(_Link) -> erlang:nif_error(nif_not_loaded).
link_output_handle(_Link) -> erlang:nif_error(nif_not_loaded).
link_input_handle(_Link) -> erlang:nif_error(nif_not_loaded).
link_get_state(_Link) -> erlang:nif_error(nif_not_loaded).
link_negotiated(_Link) -> erlang:nif_error(nif_not_loaded).
link_remote_source(_Link) -> erlang:nif_error(nif_not_loaded).
link_remote_target(_Link) -> erlang:nif_error(nif_not_loaded).
link_credit(_Link) -> erlang:nif_error(nif_not_loaded).
link_may_send(_Link) -> erlang:nif_error(nif_not_loaded).
link_unsettled(_Link) -> erlang:nif_error(nif_not_loaded).
link_next_event(_Link) -> erlang:nif_error(nif_not_loaded).
link_next_delivery(_Link) -> erlang:nif_error(nif_not_loaded).
message_encode(_Message) -> erlang:nif_error(nif_not_loaded).
message_decode(_Octets) -> erlang:nif_error(nif_not_loaded).
source_encode(_Source) -> erlang:nif_error(nif_not_loaded).
source_decode(_Octets) -> erlang:nif_error(nif_not_loaded).
target_encode(_Target) -> erlang:nif_error(nif_not_loaded).
target_decode(_Octets) -> erlang:nif_error(nif_not_loaded).
outcome_new(_Outcome) -> erlang:nif_error(nif_not_loaded).
