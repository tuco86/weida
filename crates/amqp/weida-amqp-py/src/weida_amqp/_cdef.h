#define WEIDA_AMQP_EIO 1

#define WEIDA_AMQP_ERUNTIME 2

#define WEIDA_AMQP_EDECODE 3

#define WEIDA_AMQP_EENCODE 4

#define WEIDA_AMQP_EBAD_PROTOCOL_HEADER 5

#define WEIDA_AMQP_ESECURITY_LAYER_REQUIRED 6

#define WEIDA_AMQP_EVERSION_MISMATCH 7

#define WEIDA_AMQP_ESASL 8

#define WEIDA_AMQP_ENO_SHARED_SASL_MECHANISM 9

#define WEIDA_AMQP_ETLS 10

#define WEIDA_AMQP_ECONNECTION_CLOSED 11

#define WEIDA_AMQP_ELOCAL 12

#define WEIDA_AMQP_EIDLE_TIMEOUT 13

#define WEIDA_AMQP_EWRITE_TIMEOUT 14

#define WEIDA_AMQP_EHANDSHAKE_TIMEOUT 15

#define WEIDA_AMQP_ECONNECTION_GONE 16

#define WEIDA_AMQP_ECONFIGURATION 17

#define WEIDA_AMQP_EAGAIN 100

#define WEIDA_AMQP_EINTR 101

#define WEIDA_AMQP_EINVAL 102

#define WEIDA_AMQP_ECLOSED 103

#define WEIDA_AMQP_EPANIC 104

#define WEIDA_AMQP_POLLIN 1

#define WEIDA_AMQP_SOURCE_DESCRIPTOR 40

#define WEIDA_AMQP_TARGET_DESCRIPTOR 41

#define WEIDA_AMQP_TLS_VERIFY_PEER 0

#define WEIDA_AMQP_TLS_VERIFY_NONE 1

#define WEIDA_AMQP_TLS_MODE_NONE 0

#define WEIDA_AMQP_TLS_MODE_LAYERED 1

#define WEIDA_AMQP_TLS_MODE_DIRECT 2

#define WEIDA_AMQP_ROLE_SENDER 0

#define WEIDA_AMQP_ROLE_RECEIVER 1

#define WEIDA_AMQP_SND_SETTLE_MODE_UNSETTLED 0

#define WEIDA_AMQP_SND_SETTLE_MODE_SETTLED 1

#define WEIDA_AMQP_SND_SETTLE_MODE_MIXED 2

#define WEIDA_AMQP_RCV_SETTLE_MODE_FIRST 0

#define WEIDA_AMQP_RCV_SETTLE_MODE_SECOND 1

#define WEIDA_AMQP_DURABILITY_NONE 0

#define WEIDA_AMQP_DURABILITY_CONFIGURATION 1

#define WEIDA_AMQP_DURABILITY_UNSETTLED_STATE 2

#define WEIDA_AMQP_EXPIRY_POLICY_LINK_DETACH 0

#define WEIDA_AMQP_EXPIRY_POLICY_SESSION_END 1

#define WEIDA_AMQP_EXPIRY_POLICY_CONNECTION_CLOSE 2

#define WEIDA_AMQP_EXPIRY_POLICY_NEVER 3

#define WEIDA_AMQP_DISTRIBUTION_MODE_MOVE 0

#define WEIDA_AMQP_DISTRIBUTION_MODE_COPY 1

#define WEIDA_AMQP_SASL_CODE_OK 0

#define WEIDA_AMQP_SASL_CODE_AUTH 1

#define WEIDA_AMQP_SASL_CODE_SYS 2

#define WEIDA_AMQP_SASL_CODE_SYS_PERM 3

#define WEIDA_AMQP_SASL_CODE_SYS_TEMP 4

#define WEIDA_AMQP_OUTCOME_ACCEPTED 36

#define WEIDA_AMQP_OUTCOME_REJECTED 37

#define WEIDA_AMQP_OUTCOME_RELEASED 38

#define WEIDA_AMQP_OUTCOME_MODIFIED 39

#define WEIDA_AMQP_SETTLEMENT_NOTHING 0

#define WEIDA_AMQP_SETTLEMENT_SETTLED 1

#define WEIDA_AMQP_SETTLEMENT_PROVISIONAL 2

#define WEIDA_AMQP_SETTLEMENT_PROGRESS 3

#define WEIDA_AMQP_CONNECTION_STATE_OPEN 0

#define WEIDA_AMQP_CONNECTION_STATE_CLOSING 1

#define WEIDA_AMQP_CONNECTION_STATE_CLOSED 2

#define WEIDA_AMQP_CONNECTION_STATE_FAILED 3

#define WEIDA_AMQP_SESSION_STATE_BEGINNING 0

#define WEIDA_AMQP_SESSION_STATE_BEGUN 1

#define WEIDA_AMQP_SESSION_STATE_ENDING 2

#define WEIDA_AMQP_SESSION_STATE_DISCARDING 3

#define WEIDA_AMQP_SESSION_STATE_ENDED 4

#define WEIDA_AMQP_LINK_STATE_ATTACHING 0

#define WEIDA_AMQP_LINK_STATE_ATTACHED 1

#define WEIDA_AMQP_LINK_STATE_DETACHING 2

#define WEIDA_AMQP_LINK_STATE_DETACHED 3

#define WEIDA_AMQP_LINK_EVENT_DELIVERY 0

#define WEIDA_AMQP_LINK_EVENT_OUTCOME 1

#define WEIDA_AMQP_LINK_EVENT_FLOW 2

#define WEIDA_AMQP_LINK_EVENT_DETACHED 3

#define WEIDA_AMQP_SESSION_EVENT_ENDED 0

#define WEIDA_AMQP_VALUE_NULL 0

#define WEIDA_AMQP_VALUE_BOOLEAN 1

#define WEIDA_AMQP_VALUE_UBYTE 2

#define WEIDA_AMQP_VALUE_USHORT 3

#define WEIDA_AMQP_VALUE_UINT 4

#define WEIDA_AMQP_VALUE_ULONG 5

#define WEIDA_AMQP_VALUE_BYTE 6

#define WEIDA_AMQP_VALUE_SHORT 7

#define WEIDA_AMQP_VALUE_INT 8

#define WEIDA_AMQP_VALUE_LONG 9

#define WEIDA_AMQP_VALUE_FLOAT 10

#define WEIDA_AMQP_VALUE_DOUBLE 11

#define WEIDA_AMQP_VALUE_DECIMAL32 12

#define WEIDA_AMQP_VALUE_DECIMAL64 13

#define WEIDA_AMQP_VALUE_DECIMAL128 14

#define WEIDA_AMQP_VALUE_CHAR 15

#define WEIDA_AMQP_VALUE_TIMESTAMP 16

#define WEIDA_AMQP_VALUE_UUID 17

#define WEIDA_AMQP_VALUE_BINARY 18

#define WEIDA_AMQP_VALUE_STRING 19

#define WEIDA_AMQP_VALUE_SYMBOL 20

#define WEIDA_AMQP_VALUE_LIST 21

#define WEIDA_AMQP_VALUE_MAP 22

#define WEIDA_AMQP_VALUE_ARRAY 23

#define WEIDA_AMQP_VALUE_DESCRIBED 24

#define WEIDA_AMQP_MESSAGE_ID_ULONG 0

#define WEIDA_AMQP_MESSAGE_ID_UUID 1

#define WEIDA_AMQP_MESSAGE_ID_BINARY 2

#define WEIDA_AMQP_MESSAGE_ID_STRING 3

#define WEIDA_AMQP_BODY_EMPTY 0

#define WEIDA_AMQP_BODY_DATA 1

#define WEIDA_AMQP_BODY_SEQUENCE 2

#define WEIDA_AMQP_BODY_VALUE 3

#define WEIDA_AMQP_DEFAULT_MAX_FRAME_SIZE (128 * 1024)

#define WEIDA_AMQP_DEFAULT_IDLE_TIME_OUT_MS 60000

#define WEIDA_AMQP_DEFAULT_CHANNEL_MAX 255

#define WEIDA_AMQP_DEFAULT_HANDSHAKE_TIMEOUT_MS 15000

#define WEIDA_AMQP_DEFAULT_CLOSE_BUDGET_MS 5000

#define WEIDA_AMQP_DEFAULT_WRITE_TIMEOUT_MS 10000

#define WEIDA_AMQP_DEFAULT_MAX_RESOLVED_ADDRESSES 8

#define WEIDA_AMQP_MAX_TIMEOUT_MS ((((365 * 24) * 60) * 60) * 1000)

#define WEIDA_AMQP_PORT 5672

#define WEIDA_AMQP_SECURE_PORT 5671

#define WEIDA_AMQP_DEFAULT_HANDLE_MAX 255

#define WEIDA_AMQP_DEFAULT_WINDOW 400

#define WEIDA_AMQP_DEFAULT_MAX_MESSAGE_SIZE ((16 * 1024) * 1024)

#define WEIDA_AMQP_MAX_QUEUED_REPORTS 1024

#define WEIDA_AMQP_DEFAULT_MAX_UNSETTLED 2048

#define WEIDA_AMQP_OUTGOING_QUEUE 64

#define WEIDA_AMQP_MIN_KEEPALIVE_MS 50

#define WEIDA_AMQP_SASL_MAX_ROUNDS 16

typedef struct weida_amqp_bytes weida_amqp_bytes;

typedef struct weida_amqp_condition weida_amqp_condition;

typedef struct weida_amqp_connection weida_amqp_connection;

typedef struct weida_amqp_connection_begin_op weida_amqp_connection_begin_op;

typedef struct weida_amqp_connection_close_op weida_amqp_connection_close_op;

typedef struct weida_amqp_connection_closed_op weida_amqp_connection_closed_op;

typedef struct weida_amqp_connection_connect_op weida_amqp_connection_connect_op;

typedef struct weida_amqp_connection_options weida_amqp_connection_options;

typedef struct weida_amqp_context weida_amqp_context;

typedef struct weida_amqp_credit weida_amqp_credit;

typedef struct weida_amqp_delivery weida_amqp_delivery;

typedef struct weida_amqp_link weida_amqp_link;

typedef struct weida_amqp_link_accept_op weida_amqp_link_accept_op;

typedef struct weida_amqp_link_detach_op weida_amqp_link_detach_op;

typedef struct weida_amqp_link_drain_op weida_amqp_link_drain_op;

typedef struct weida_amqp_link_event weida_amqp_link_event;

typedef struct weida_amqp_link_grant_credit_op weida_amqp_link_grant_credit_op;

typedef struct weida_amqp_link_modify_op weida_amqp_link_modify_op;

typedef struct weida_amqp_link_options weida_amqp_link_options;

typedef struct weida_amqp_link_reject_op weida_amqp_link_reject_op;

typedef struct weida_amqp_link_release_op weida_amqp_link_release_op;

typedef struct weida_amqp_link_replenish_session_window_op weida_amqp_link_replenish_session_window_op;

typedef struct weida_amqp_link_send_op weida_amqp_link_send_op;

typedef struct weida_amqp_link_send_payload_op weida_amqp_link_send_payload_op;

typedef struct weida_amqp_link_settle_op weida_amqp_link_settle_op;

typedef struct weida_amqp_link_settled_op weida_amqp_link_settled_op;

typedef struct weida_amqp_link_state weida_amqp_link_state;

typedef struct weida_amqp_link_stop_op weida_amqp_link_stop_op;

typedef struct weida_amqp_message weida_amqp_message;

typedef struct weida_amqp_negotiated weida_amqp_negotiated;

typedef struct weida_amqp_outcome weida_amqp_outcome;

typedef struct weida_amqp_pending weida_amqp_pending;

typedef struct weida_amqp_remote_open weida_amqp_remote_open;

typedef struct weida_amqp_sent weida_amqp_sent;

typedef struct weida_amqp_session weida_amqp_session;

typedef struct weida_amqp_session_attach_op weida_amqp_session_attach_op;

typedef struct weida_amqp_session_end_op weida_amqp_session_end_op;

typedef struct weida_amqp_session_event weida_amqp_session_event;

typedef struct weida_amqp_session_flow_op weida_amqp_session_flow_op;

typedef struct weida_amqp_session_options weida_amqp_session_options;

typedef struct weida_amqp_session_state weida_amqp_session_state;

typedef struct weida_amqp_source weida_amqp_source;

typedef struct weida_amqp_state weida_amqp_state;

typedef struct weida_amqp_target weida_amqp_target;

typedef struct weida_amqp_tls_client weida_amqp_tls_client;

typedef struct weida_amqp_unsettled weida_amqp_unsettled;

typedef struct weida_amqp_windows weida_amqp_windows;

typedef struct {
  int64_t fd;
  int16_t events;
  int16_t revents;
} weida_amqp_poll_item;

int weida_amqp_condition_new(const char *name, const char *description, weida_amqp_condition **out);

const char *weida_amqp_condition_name(const weida_amqp_condition *h, size_t *len_out);

const char *weida_amqp_condition_description(const weida_amqp_condition *h, size_t *len_out);

int weida_amqp_condition_has_description(const weida_amqp_condition *h);

void weida_amqp_condition_drop(weida_amqp_condition *h);

int weida_amqp_connection_connect(const weida_amqp_context *ctx,
                                  const char *host,
                                  uint16_t port,
                                  const weida_amqp_connection_options *options,
                                  weida_amqp_connection_connect_op **out);

int weida_amqp_connection_connect_op_fd(const weida_amqp_connection_connect_op *op, int64_t *out);

int weida_amqp_connection_connect_op_wait(const weida_amqp_connection_connect_op *op,
                                          int64_t timeout_ms,
                                          weida_amqp_connection **out_connection);

void weida_amqp_connection_connect_op_drop(weida_amqp_connection_connect_op *op);

int weida_amqp_connection_begin(const weida_amqp_connection *conn,
                                const weida_amqp_session_options *options,
                                weida_amqp_connection_begin_op **out);

int weida_amqp_connection_begin_op_fd(const weida_amqp_connection_begin_op *op, int64_t *out);

int weida_amqp_connection_begin_op_wait(const weida_amqp_connection_begin_op *op,
                                        int64_t timeout_ms,
                                        weida_amqp_session **out_session);

void weida_amqp_connection_begin_op_drop(weida_amqp_connection_begin_op *op);

int weida_amqp_connection_close(const weida_amqp_connection *conn,
                                const char *condition,
                                const char *description,
                                weida_amqp_connection_close_op **out);

int weida_amqp_connection_close_op_fd(const weida_amqp_connection_close_op *op, int64_t *out);

int weida_amqp_connection_close_op_wait(const weida_amqp_connection_close_op *op,
                                        int64_t timeout_ms);

void weida_amqp_connection_close_op_drop(weida_amqp_connection_close_op *op);

int weida_amqp_connection_closed(const weida_amqp_connection *conn,
                                 weida_amqp_connection_closed_op **out);

int weida_amqp_connection_closed_op_fd(const weida_amqp_connection_closed_op *op, int64_t *out);

int weida_amqp_connection_closed_op_wait(const weida_amqp_connection_closed_op *op,
                                         int64_t timeout_ms,
                                         weida_amqp_state **out_state);

void weida_amqp_connection_closed_op_drop(weida_amqp_connection_closed_op *op);

int weida_amqp_connection_state(const weida_amqp_connection *c, weida_amqp_state **out);

int weida_amqp_connection_remote(const weida_amqp_connection *c, weida_amqp_remote_open **out);

int weida_amqp_connection_get_options(const weida_amqp_connection *c,
                                      weida_amqp_connection_options **out);

void weida_amqp_connection_drop(weida_amqp_connection *h);

const char *weida_amqp_remote_open_container_id(const weida_amqp_remote_open *h, size_t *len_out);

const char *weida_amqp_remote_open_hostname(const weida_amqp_remote_open *h, size_t *len_out);

uint32_t weida_amqp_remote_open_max_frame_size(const weida_amqp_remote_open *h);

uint16_t weida_amqp_remote_open_channel_max(const weida_amqp_remote_open *h);

int64_t weida_amqp_remote_open_idle_time_out_ms(const weida_amqp_remote_open *h);

uint32_t weida_amqp_remote_open_outgoing_frame_size(const weida_amqp_remote_open *h);

size_t weida_amqp_remote_open_offered_capability_count(const weida_amqp_remote_open *h);

const char *weida_amqp_remote_open_offered_capability_at(const weida_amqp_remote_open *h,
                                                         size_t index,
                                                         size_t *len_out);

size_t weida_amqp_remote_open_desired_capability_count(const weida_amqp_remote_open *h);

const char *weida_amqp_remote_open_desired_capability_at(const weida_amqp_remote_open *h,
                                                         size_t index,
                                                         size_t *len_out);

int weida_amqp_remote_open_offers(const weida_amqp_remote_open *h, const char *capability);

void weida_amqp_remote_open_drop(weida_amqp_remote_open *h);

int weida_amqp_state_kind(const weida_amqp_state *h);

int weida_amqp_state_is_usable(const weida_amqp_state *h);

int weida_amqp_state_condition(const weida_amqp_state *h, weida_amqp_condition **out);

const char *weida_amqp_state_failure(const weida_amqp_state *h, size_t *len_out);

int weida_amqp_state_refusal(const weida_amqp_state *h);

void weida_amqp_state_drop(weida_amqp_state *h);

int weida_amqp_context_owned(uint64_t worker_threads, weida_amqp_context **out);

void weida_amqp_context_drop(weida_amqp_context *ctx);

int weida_amqp_credit_role(const weida_amqp_credit *h);

uint32_t weida_amqp_credit_delivery_count(const weida_amqp_credit *h);

uint32_t weida_amqp_credit_link_credit(const weida_amqp_credit *h);

uint32_t weida_amqp_credit_available(const weida_amqp_credit *h);

int weida_amqp_credit_drain(const weida_amqp_credit *h);

uint32_t weida_amqp_credit_delivery_limit(const weida_amqp_credit *h);

int weida_amqp_credit_may_send(const weida_amqp_credit *h);

void weida_amqp_credit_drop(weida_amqp_credit *h);

int weida_amqp_link_grant_credit(const weida_amqp_link *link,
                                 uint32_t credit,
                                 weida_amqp_link_grant_credit_op **out);

int weida_amqp_link_grant_credit_op_fd(const weida_amqp_link_grant_credit_op *op, int64_t *out);

int weida_amqp_link_grant_credit_op_wait(const weida_amqp_link_grant_credit_op *op,
                                         int64_t timeout_ms);

void weida_amqp_link_grant_credit_op_drop(weida_amqp_link_grant_credit_op *op);

int weida_amqp_link_drain(const weida_amqp_link *link, weida_amqp_link_drain_op **out);

int weida_amqp_link_drain_op_fd(const weida_amqp_link_drain_op *op, int64_t *out);

int weida_amqp_link_drain_op_wait(const weida_amqp_link_drain_op *op, int64_t timeout_ms);

void weida_amqp_link_drain_op_drop(weida_amqp_link_drain_op *op);

int weida_amqp_link_stop(const weida_amqp_link *link, weida_amqp_link_stop_op **out);

int weida_amqp_link_stop_op_fd(const weida_amqp_link_stop_op *op, int64_t *out);

int weida_amqp_link_stop_op_wait(const weida_amqp_link_stop_op *op, int64_t timeout_ms);

void weida_amqp_link_stop_op_drop(weida_amqp_link_stop_op *op);

int weida_amqp_link_replenish_session_window(const weida_amqp_link *link,
                                             weida_amqp_link_replenish_session_window_op **out);

int weida_amqp_link_replenish_session_window_op_fd(const weida_amqp_link_replenish_session_window_op *op,
                                                   int64_t *out);

int weida_amqp_link_replenish_session_window_op_wait(const weida_amqp_link_replenish_session_window_op *op,
                                                     int64_t timeout_ms);

void weida_amqp_link_replenish_session_window_op_drop(weida_amqp_link_replenish_session_window_op *op);

int weida_amqp_link_accept(const weida_amqp_link *link,
                           uint32_t delivery_id,
                           weida_amqp_link_accept_op **out);

int weida_amqp_link_accept_op_fd(const weida_amqp_link_accept_op *op, int64_t *out);

int weida_amqp_link_accept_op_wait(const weida_amqp_link_accept_op *op, int64_t timeout_ms);

void weida_amqp_link_accept_op_drop(weida_amqp_link_accept_op *op);

int weida_amqp_link_reject(const weida_amqp_link *link,
                           uint32_t delivery_id,
                           const char *condition,
                           const char *description,
                           weida_amqp_link_reject_op **out);

int weida_amqp_link_reject_op_fd(const weida_amqp_link_reject_op *op, int64_t *out);

int weida_amqp_link_reject_op_wait(const weida_amqp_link_reject_op *op, int64_t timeout_ms);

void weida_amqp_link_reject_op_drop(weida_amqp_link_reject_op *op);

int weida_amqp_link_release(const weida_amqp_link *link,
                            uint32_t delivery_id,
                            weida_amqp_link_release_op **out);

int weida_amqp_link_release_op_fd(const weida_amqp_link_release_op *op, int64_t *out);

int weida_amqp_link_release_op_wait(const weida_amqp_link_release_op *op, int64_t timeout_ms);

void weida_amqp_link_release_op_drop(weida_amqp_link_release_op *op);

int weida_amqp_link_modify(const weida_amqp_link *link,
                           uint32_t delivery_id,
                           int delivery_failed,
                           int undeliverable_here,
                           weida_amqp_link_modify_op **out);

int weida_amqp_link_modify_op_fd(const weida_amqp_link_modify_op *op, int64_t *out);

int weida_amqp_link_modify_op_wait(const weida_amqp_link_modify_op *op, int64_t timeout_ms);

void weida_amqp_link_modify_op_drop(weida_amqp_link_modify_op *op);

int weida_amqp_link_settle(const weida_amqp_link *link,
                           uint32_t first,
                           uint32_t last,
                           const weida_amqp_outcome *outcome,
                           weida_amqp_link_settle_op **out);

int weida_amqp_link_settle_op_fd(const weida_amqp_link_settle_op *op, int64_t *out);

int weida_amqp_link_settle_op_wait(const weida_amqp_link_settle_op *op, int64_t timeout_ms);

void weida_amqp_link_settle_op_drop(weida_amqp_link_settle_op *op);

int weida_amqp_link_settled(const weida_amqp_link *link,
                            uint32_t delivery_id,
                            weida_amqp_link_settled_op **out);

int weida_amqp_link_settled_op_fd(const weida_amqp_link_settled_op *op, int64_t *out);

int weida_amqp_link_settled_op_wait(const weida_amqp_link_settled_op *op,
                                    int64_t timeout_ms,
                                    weida_amqp_outcome **out_outcome);

void weida_amqp_link_settled_op_drop(weida_amqp_link_settled_op *op);

int weida_amqp_link_send(const weida_amqp_link *link,
                         const weida_amqp_message *message,
                         weida_amqp_link_send_op **out);

int weida_amqp_link_send_op_fd(const weida_amqp_link_send_op *op, int64_t *out);

int weida_amqp_link_send_op_wait(const weida_amqp_link_send_op *op,
                                 int64_t timeout_ms,
                                 weida_amqp_sent **out_sent);

void weida_amqp_link_send_op_drop(weida_amqp_link_send_op *op);

int weida_amqp_link_send_payload(const weida_amqp_link *link,
                                 const uint8_t *payload,
                                 size_t len,
                                 weida_amqp_link_send_payload_op **out);

int weida_amqp_link_send_payload_op_fd(const weida_amqp_link_send_payload_op *op, int64_t *out);

int weida_amqp_link_send_payload_op_wait(const weida_amqp_link_send_payload_op *op,
                                         int64_t timeout_ms,
                                         weida_amqp_sent **out_sent);

void weida_amqp_link_send_payload_op_drop(weida_amqp_link_send_payload_op *op);

int weida_amqp_link_detach(const weida_amqp_link *link,
                           int closed,
                           const char *condition,
                           const char *description,
                           weida_amqp_link_detach_op **out);

int weida_amqp_link_detach_op_fd(const weida_amqp_link_detach_op *op, int64_t *out);

int weida_amqp_link_detach_op_wait(const weida_amqp_link_detach_op *op, int64_t timeout_ms);

void weida_amqp_link_detach_op_drop(weida_amqp_link_detach_op *op);

const char *weida_amqp_link_name(const weida_amqp_link *h, size_t *len_out);

int weida_amqp_link_role(const weida_amqp_link *h);

uint32_t weida_amqp_link_output_handle(const weida_amqp_link *h);

int weida_amqp_link_input_handle(const weida_amqp_link *h, uint32_t *out);

int weida_amqp_link_get_state(const weida_amqp_link *h, weida_amqp_link_state **out);

int weida_amqp_link_negotiated(const weida_amqp_link *h, weida_amqp_negotiated **out);

int weida_amqp_link_remote_source(const weida_amqp_link *h, weida_amqp_source **out);

int weida_amqp_link_remote_target(const weida_amqp_link *h, weida_amqp_target **out);

int weida_amqp_link_credit(const weida_amqp_link *h, weida_amqp_credit **out);

int weida_amqp_link_may_send(const weida_amqp_link *h);

int weida_amqp_link_unsettled(const weida_amqp_link *h, weida_amqp_unsettled **out);

int weida_amqp_link_events_fd(const weida_amqp_link *h, int64_t *out);

int weida_amqp_link_next_event(const weida_amqp_link *h,
                               int64_t timeout_ms,
                               weida_amqp_link_event **out);

int weida_amqp_link_next_delivery(const weida_amqp_link *h,
                                  int64_t timeout_ms,
                                  weida_amqp_delivery **out);

void weida_amqp_link_drop(weida_amqp_link *h);

int weida_amqp_link_state_kind(const weida_amqp_link_state *h);

int weida_amqp_link_state_is_usable(const weida_amqp_link_state *h);

int weida_amqp_link_state_condition(const weida_amqp_link_state *h, weida_amqp_condition **out);

void weida_amqp_link_state_drop(weida_amqp_link_state *h);

int weida_amqp_negotiated_snd_settle_mode(const weida_amqp_negotiated *h);

int weida_amqp_negotiated_rcv_settle_mode(const weida_amqp_negotiated *h);

int weida_amqp_negotiated_remote_source(const weida_amqp_negotiated *h, weida_amqp_source **out);

int weida_amqp_negotiated_remote_target(const weida_amqp_negotiated *h, weida_amqp_target **out);

int64_t weida_amqp_negotiated_remote_max_message_size(const weida_amqp_negotiated *h);

size_t weida_amqp_negotiated_remote_offered_capability_count(const weida_amqp_negotiated *h);

const char *weida_amqp_negotiated_remote_offered_capability_at(const weida_amqp_negotiated *h,
                                                               size_t index,
                                                               size_t *len_out);

void weida_amqp_negotiated_drop(weida_amqp_negotiated *h);

int weida_amqp_link_event_kind(const weida_amqp_link_event *h);

int weida_amqp_link_event_delivery(const weida_amqp_link_event *h, weida_amqp_delivery **out);

int weida_amqp_link_event_outcome(const weida_amqp_link_event *h,
                                  uint32_t *delivery_id_out,
                                  weida_amqp_outcome **outcome_out,
                                  int *settled_out);

int weida_amqp_link_event_credit(const weida_amqp_link_event *h, weida_amqp_credit **out);

int weida_amqp_link_event_condition(const weida_amqp_link_event *h, weida_amqp_condition **out);

void weida_amqp_link_event_drop(weida_amqp_link_event *h);

const char *weida_amqp_version(void);

const char *weida_amqp_strerror(int code);

const char *weida_amqp_last_error_message(void);

int weida_amqp_last_error_os_code(void);

int weida_amqp_last_error_reason(void);

const char *weida_amqp_last_error_condition(void);

int weida_amqp_poll(weida_amqp_poll_item *items, size_t n, int64_t timeout_ms);

int weida_amqp_message_new(weida_amqp_message **out);

int weida_amqp_message_new_data(const uint8_t *data, size_t len, weida_amqp_message **out);

int weida_amqp_message_new_value(const uint8_t *encoded, size_t len, weida_amqp_message **out);

int weida_amqp_message_decode(const uint8_t *data,
                              size_t len,
                              weida_amqp_message **out,
                              size_t *bare_offset_out,
                              size_t *bare_len_out,
                              size_t *used_out);

int weida_amqp_message_copy(const weida_amqp_message *m, weida_amqp_message **out);

int weida_amqp_message_encode(const weida_amqp_message *m, weida_amqp_bytes **out);

void weida_amqp_message_drop(weida_amqp_message *m);

const uint8_t *weida_amqp_bytes_data(const weida_amqp_bytes *b, size_t *len_out);

void weida_amqp_bytes_drop(weida_amqp_bytes *b);

int weida_amqp_message_has_header(const weida_amqp_message *m);

int weida_amqp_message_clear_header(const weida_amqp_message *m);

int weida_amqp_message_set_durable(const weida_amqp_message *m, int v);

int weida_amqp_message_durable(const weida_amqp_message *m);

int weida_amqp_message_set_priority(const weida_amqp_message *m, uint8_t v);

int weida_amqp_message_priority(const weida_amqp_message *m);

int weida_amqp_message_set_first_acquirer(const weida_amqp_message *m, int v);

int weida_amqp_message_first_acquirer(const weida_amqp_message *m);

int weida_amqp_message_set_delivery_count(const weida_amqp_message *m, uint32_t v);

uint32_t weida_amqp_message_delivery_count(const weida_amqp_message *m);

int weida_amqp_message_set_ttl_ms(const weida_amqp_message *m, int64_t v);

int64_t weida_amqp_message_ttl_ms(const weida_amqp_message *m);

int weida_amqp_message_set_to(const weida_amqp_message *m, const char *v);

const char *weida_amqp_message_to(const weida_amqp_message *m, size_t *len_out);

int weida_amqp_message_set_subject(const weida_amqp_message *m, const char *v);

const char *weida_amqp_message_subject(const weida_amqp_message *m, size_t *len_out);

int weida_amqp_message_set_reply_to(const weida_amqp_message *m, const char *v);

const char *weida_amqp_message_reply_to(const weida_amqp_message *m, size_t *len_out);

int weida_amqp_message_set_content_type(const weida_amqp_message *m, const char *v);

const char *weida_amqp_message_content_type(const weida_amqp_message *m, size_t *len_out);

int weida_amqp_message_set_content_encoding(const weida_amqp_message *m, const char *v);

const char *weida_amqp_message_content_encoding(const weida_amqp_message *m, size_t *len_out);

int weida_amqp_message_set_group_id(const weida_amqp_message *m, const char *v);

const char *weida_amqp_message_group_id(const weida_amqp_message *m, size_t *len_out);

int weida_amqp_message_set_reply_to_group_id(const weida_amqp_message *m, const char *v);

const char *weida_amqp_message_reply_to_group_id(const weida_amqp_message *m, size_t *len_out);

int weida_amqp_message_set_user_id(const weida_amqp_message *m, const uint8_t *data, size_t len);

const uint8_t *weida_amqp_message_user_id(const weida_amqp_message *m, size_t *len_out);

int weida_amqp_message_set_absolute_expiry_time(const weida_amqp_message *m, int64_t v);

int weida_amqp_message_clear_absolute_expiry_time(const weida_amqp_message *m);

int weida_amqp_message_absolute_expiry_time(const weida_amqp_message *m, int64_t *out);

int weida_amqp_message_set_creation_time(const weida_amqp_message *m, int64_t v);

int weida_amqp_message_clear_creation_time(const weida_amqp_message *m);

int weida_amqp_message_creation_time(const weida_amqp_message *m, int64_t *out);

int weida_amqp_message_set_group_sequence(const weida_amqp_message *m, uint32_t v);

int weida_amqp_message_clear_group_sequence(const weida_amqp_message *m);

int weida_amqp_message_group_sequence(const weida_amqp_message *m, uint32_t *out);

int weida_amqp_message_set_message_id_ulong(const weida_amqp_message *m, uint64_t v);

int weida_amqp_message_set_message_id_uuid(const weida_amqp_message *m, const uint8_t *v);

int weida_amqp_message_set_message_id_binary(const weida_amqp_message *m,
                                             const uint8_t *data,
                                             size_t len);

int weida_amqp_message_set_message_id_string(const weida_amqp_message *m, const char *v);

int weida_amqp_message_clear_message_id(const weida_amqp_message *m);

int weida_amqp_message_message_id_kind(const weida_amqp_message *m);

int weida_amqp_message_message_id_ulong(const weida_amqp_message *m, uint64_t *out);

int weida_amqp_message_message_id_uuid(const weida_amqp_message *m, uint8_t *out);

const uint8_t *weida_amqp_message_message_id_binary(const weida_amqp_message *m, size_t *len_out);

const char *weida_amqp_message_message_id_string(const weida_amqp_message *m, size_t *len_out);

int weida_amqp_message_set_correlation_id_ulong(const weida_amqp_message *m, uint64_t v);

int weida_amqp_message_set_correlation_id_uuid(const weida_amqp_message *m, const uint8_t *v);

int weida_amqp_message_set_correlation_id_binary(const weida_amqp_message *m,
                                                 const uint8_t *data,
                                                 size_t len);

int weida_amqp_message_set_correlation_id_string(const weida_amqp_message *m, const char *v);

int weida_amqp_message_clear_correlation_id(const weida_amqp_message *m);

int weida_amqp_message_correlation_id_kind(const weida_amqp_message *m);

int weida_amqp_message_correlation_id_ulong(const weida_amqp_message *m, uint64_t *out);

int weida_amqp_message_correlation_id_uuid(const weida_amqp_message *m, uint8_t *out);

const uint8_t *weida_amqp_message_correlation_id_binary(const weida_amqp_message *m,
                                                        size_t *len_out);

const char *weida_amqp_message_correlation_id_string(const weida_amqp_message *m, size_t *len_out);

int weida_amqp_message_set_delivery_annotations(const weida_amqp_message *m,
                                                const uint8_t *encoded,
                                                size_t len);

const uint8_t *weida_amqp_message_delivery_annotations(const weida_amqp_message *m,
                                                       size_t *len_out);

int weida_amqp_message_set_message_annotations(const weida_amqp_message *m,
                                               const uint8_t *encoded,
                                               size_t len);

const uint8_t *weida_amqp_message_message_annotations(const weida_amqp_message *m, size_t *len_out);

int weida_amqp_message_set_footer(const weida_amqp_message *m, const uint8_t *encoded, size_t len);

const uint8_t *weida_amqp_message_footer(const weida_amqp_message *m, size_t *len_out);

int weida_amqp_message_set_property_encoded(const weida_amqp_message *m,
                                            const char *key,
                                            const uint8_t *encoded,
                                            size_t len);

int weida_amqp_message_set_property_null(const weida_amqp_message *m, const char *key);

int weida_amqp_message_set_property_boolean(const weida_amqp_message *m, const char *key, int v);

int weida_amqp_message_set_property_long(const weida_amqp_message *m, const char *key, int64_t v);

int weida_amqp_message_set_property_ulong(const weida_amqp_message *m, const char *key, uint64_t v);

int weida_amqp_message_set_property_double(const weida_amqp_message *m, const char *key, double v);

int weida_amqp_message_set_property_string(const weida_amqp_message *m,
                                           const char *key,
                                           const char *v);

int weida_amqp_message_set_property_symbol(const weida_amqp_message *m,
                                           const char *key,
                                           const char *v);

int weida_amqp_message_set_property_binary(const weida_amqp_message *m,
                                           const char *key,
                                           const uint8_t *data,
                                           size_t len);

int weida_amqp_message_remove_property(const weida_amqp_message *m, const char *key);

int weida_amqp_message_clear_properties_section(const weida_amqp_message *m);

int weida_amqp_message_has_application_properties(const weida_amqp_message *m);

size_t weida_amqp_message_property_count(const weida_amqp_message *m);

const char *weida_amqp_message_property_key(const weida_amqp_message *m,
                                            size_t index,
                                            size_t *len_out);

int weida_amqp_message_property_kind(const weida_amqp_message *m, size_t index);

const uint8_t *weida_amqp_message_property_encoded(const weida_amqp_message *m,
                                                   size_t index,
                                                   size_t *len_out);

int weida_amqp_message_property_boolean(const weida_amqp_message *m, size_t index, int *out);

int weida_amqp_message_property_long(const weida_amqp_message *m, size_t index, int64_t *out);

int weida_amqp_message_property_ulong(const weida_amqp_message *m, size_t index, uint64_t *out);

int weida_amqp_message_property_double(const weida_amqp_message *m, size_t index, double *out);

const char *weida_amqp_message_property_string(const weida_amqp_message *m,
                                               size_t index,
                                               size_t *len_out);

const uint8_t *weida_amqp_message_property_binary(const weida_amqp_message *m,
                                                  size_t index,
                                                  size_t *len_out);

int weida_amqp_message_body_kind(const weida_amqp_message *m);

int weida_amqp_message_clear_body(const weida_amqp_message *m);

int weida_amqp_message_set_body_data(const weida_amqp_message *m, const uint8_t *data, size_t len);

int weida_amqp_message_add_body_data(const weida_amqp_message *m, const uint8_t *data, size_t len);

int weida_amqp_message_set_body_value(const weida_amqp_message *m,
                                      const uint8_t *encoded,
                                      size_t len);

int weida_amqp_message_add_body_sequence(const weida_amqp_message *m,
                                         const uint8_t *encoded,
                                         size_t len);

size_t weida_amqp_message_body_count(const weida_amqp_message *m);

const uint8_t *weida_amqp_message_body_data(const weida_amqp_message *m,
                                            size_t index,
                                            size_t *len_out);

const uint8_t *weida_amqp_message_body_encoded(const weida_amqp_message *m,
                                               size_t index,
                                               size_t *len_out);

int weida_amqp_message_body_value_kind(const weida_amqp_message *m);

const char *weida_amqp_message_body_value_string(const weida_amqp_message *m, size_t *len_out);

uint32_t weida_amqp_delivery_id(const weida_amqp_delivery *d);

const uint8_t *weida_amqp_delivery_tag(const weida_amqp_delivery *d, size_t *len_out);

uint32_t weida_amqp_delivery_message_format(const weida_amqp_delivery *d);

int weida_amqp_delivery_settled(const weida_amqp_delivery *d);

uint32_t weida_amqp_delivery_handle(const weida_amqp_delivery *d);

const uint8_t *weida_amqp_delivery_payload(const weida_amqp_delivery *d, size_t *len_out);

int weida_amqp_delivery_message(const weida_amqp_delivery *d,
                                weida_amqp_message **out,
                                size_t *bare_offset_out,
                                size_t *bare_len_out,
                                size_t *used_out);

void weida_amqp_delivery_drop(weida_amqp_delivery *d);

uint32_t weida_amqp_sent_delivery_id(const weida_amqp_sent *s);

const uint8_t *weida_amqp_sent_delivery_tag(const weida_amqp_sent *s, size_t *len_out);

size_t weida_amqp_sent_frames(const weida_amqp_sent *s);

int weida_amqp_sent_settled(const weida_amqp_sent *s);

void weida_amqp_sent_drop(weida_amqp_sent *s);

int weida_amqp_connection_options_new(const char *container_id,
                                      weida_amqp_connection_options **out);

int weida_amqp_connection_options_set_sasl_none(const weida_amqp_connection_options *h);

int weida_amqp_connection_options_set_sasl_anonymous(const weida_amqp_connection_options *h);

int weida_amqp_connection_options_set_sasl_plain(const weida_amqp_connection_options *h,
                                                 const char *username,
                                                 const char *password);

int weida_amqp_connection_options_set_sasl_external(const weida_amqp_connection_options *h,
                                                    const char *authzid);

const char *weida_amqp_connection_options_sasl_mechanism(const weida_amqp_connection_options *h);

const char *weida_amqp_connection_options_sasl_username(const weida_amqp_connection_options *h,
                                                        size_t *len_out);

const char *weida_amqp_connection_options_sasl_authzid(const weida_amqp_connection_options *h,
                                                       size_t *len_out);

int weida_amqp_connection_options_set_tls(const weida_amqp_connection_options *h,
                                          const weida_amqp_tls_client *tls);

int weida_amqp_connection_options_has_tls(const weida_amqp_connection_options *h);

int weida_amqp_connection_options_validate(const weida_amqp_connection_options *h);

int weida_amqp_connection_options_advertised_idle_time_out_ms(const weida_amqp_connection_options *h,
                                                              uint32_t *out);

uint32_t weida_amqp_connection_options_max_sessions(const weida_amqp_connection_options *h);

int weida_amqp_connection_options_set_container_id(const weida_amqp_connection_options *h,
                                                   const char *v);

const char *weida_amqp_connection_options_container_id(const weida_amqp_connection_options *h,
                                                       size_t *len_out);

int weida_amqp_connection_options_set_hostname(const weida_amqp_connection_options *h,
                                               const char *v);

const char *weida_amqp_connection_options_hostname(const weida_amqp_connection_options *h,
                                                   size_t *len_out);

int weida_amqp_connection_options_set_max_frame_size(const weida_amqp_connection_options *h,
                                                     uint32_t v);

uint32_t weida_amqp_connection_options_max_frame_size(const weida_amqp_connection_options *h);

int weida_amqp_connection_options_set_channel_max(const weida_amqp_connection_options *h,
                                                  uint16_t v);

uint16_t weida_amqp_connection_options_channel_max(const weida_amqp_connection_options *h);

int weida_amqp_connection_options_set_idle_time_out_ms(const weida_amqp_connection_options *h,
                                                       int64_t v);

int64_t weida_amqp_connection_options_idle_time_out_ms(const weida_amqp_connection_options *h);

int weida_amqp_connection_options_add_offered_capability(const weida_amqp_connection_options *h,
                                                         const char *v);

int weida_amqp_connection_options_clear_offered_capabilities(const weida_amqp_connection_options *h);

size_t weida_amqp_connection_options_offered_capability_count(const weida_amqp_connection_options *h);

const char *weida_amqp_connection_options_offered_capability_at(const weida_amqp_connection_options *h,
                                                                size_t index,
                                                                size_t *len_out);

int weida_amqp_connection_options_add_desired_capability(const weida_amqp_connection_options *h,
                                                         const char *v);

int weida_amqp_connection_options_clear_desired_capabilities(const weida_amqp_connection_options *h);

size_t weida_amqp_connection_options_desired_capability_count(const weida_amqp_connection_options *h);

const char *weida_amqp_connection_options_desired_capability_at(const weida_amqp_connection_options *h,
                                                                size_t index,
                                                                size_t *len_out);

int weida_amqp_connection_options_set_tls_mode(const weida_amqp_connection_options *h, int v);

int weida_amqp_connection_options_tls_mode(const weida_amqp_connection_options *h);

int weida_amqp_connection_options_set_tls_server_name(const weida_amqp_connection_options *h,
                                                      const char *v);

const char *weida_amqp_connection_options_tls_server_name(const weida_amqp_connection_options *h,
                                                          size_t *len_out);

int weida_amqp_connection_options_set_handshake_timeout_ms(const weida_amqp_connection_options *h,
                                                           uint64_t v);

uint64_t weida_amqp_connection_options_handshake_timeout_ms(const weida_amqp_connection_options *h);

int weida_amqp_connection_options_set_close_budget_ms(const weida_amqp_connection_options *h,
                                                      uint64_t v);

uint64_t weida_amqp_connection_options_close_budget_ms(const weida_amqp_connection_options *h);

int weida_amqp_connection_options_set_write_timeout_ms(const weida_amqp_connection_options *h,
                                                       uint64_t v);

uint64_t weida_amqp_connection_options_write_timeout_ms(const weida_amqp_connection_options *h);

int weida_amqp_connection_options_set_max_resolved_addresses(const weida_amqp_connection_options *h,
                                                             uint64_t v);

uint64_t weida_amqp_connection_options_max_resolved_addresses(const weida_amqp_connection_options *h);

void weida_amqp_connection_options_drop(weida_amqp_connection_options *h);

int weida_amqp_session_options_set_incoming_window(const weida_amqp_session_options *h, uint32_t v);

uint32_t weida_amqp_session_options_incoming_window(const weida_amqp_session_options *h);

int weida_amqp_session_options_set_outgoing_window(const weida_amqp_session_options *h, uint32_t v);

uint32_t weida_amqp_session_options_outgoing_window(const weida_amqp_session_options *h);

int weida_amqp_session_options_set_handle_max(const weida_amqp_session_options *h, uint32_t v);

uint32_t weida_amqp_session_options_handle_max(const weida_amqp_session_options *h);

int weida_amqp_session_options_add_offered_capability(const weida_amqp_session_options *h,
                                                      const char *v);

int weida_amqp_session_options_clear_offered_capabilities(const weida_amqp_session_options *h);

size_t weida_amqp_session_options_offered_capability_count(const weida_amqp_session_options *h);

const char *weida_amqp_session_options_offered_capability_at(const weida_amqp_session_options *h,
                                                             size_t index,
                                                             size_t *len_out);

int weida_amqp_session_options_add_desired_capability(const weida_amqp_session_options *h,
                                                      const char *v);

int weida_amqp_session_options_clear_desired_capabilities(const weida_amqp_session_options *h);

size_t weida_amqp_session_options_desired_capability_count(const weida_amqp_session_options *h);

const char *weida_amqp_session_options_desired_capability_at(const weida_amqp_session_options *h,
                                                             size_t index,
                                                             size_t *len_out);

int weida_amqp_session_options_new(weida_amqp_session_options **out);

void weida_amqp_session_options_drop(weida_amqp_session_options *h);

int weida_amqp_link_options_set_name(const weida_amqp_link_options *h, const char *v);

const char *weida_amqp_link_options_name(const weida_amqp_link_options *h, size_t *len_out);

int weida_amqp_link_options_set_role(const weida_amqp_link_options *h, int v);

int weida_amqp_link_options_role(const weida_amqp_link_options *h);

int weida_amqp_link_options_set_snd_settle_mode(const weida_amqp_link_options *h, int v);

int weida_amqp_link_options_snd_settle_mode(const weida_amqp_link_options *h);

int weida_amqp_link_options_set_rcv_settle_mode(const weida_amqp_link_options *h, int v);

int weida_amqp_link_options_rcv_settle_mode(const weida_amqp_link_options *h);

int weida_amqp_link_options_set_initial_delivery_count(const weida_amqp_link_options *h,
                                                       uint32_t v);

uint32_t weida_amqp_link_options_initial_delivery_count(const weida_amqp_link_options *h);

int weida_amqp_link_options_add_offered_capability(const weida_amqp_link_options *h, const char *v);

int weida_amqp_link_options_clear_offered_capabilities(const weida_amqp_link_options *h);

size_t weida_amqp_link_options_offered_capability_count(const weida_amqp_link_options *h);

const char *weida_amqp_link_options_offered_capability_at(const weida_amqp_link_options *h,
                                                          size_t index,
                                                          size_t *len_out);

int weida_amqp_link_options_add_desired_capability(const weida_amqp_link_options *h, const char *v);

int weida_amqp_link_options_clear_desired_capabilities(const weida_amqp_link_options *h);

size_t weida_amqp_link_options_desired_capability_count(const weida_amqp_link_options *h);

const char *weida_amqp_link_options_desired_capability_at(const weida_amqp_link_options *h,
                                                          size_t index,
                                                          size_t *len_out);

int weida_amqp_link_options_sender(const char *name,
                                   const weida_amqp_target *target,
                                   weida_amqp_link_options **out);

int weida_amqp_link_options_receiver(const char *name,
                                     const weida_amqp_source *source,
                                     weida_amqp_link_options **out);

int weida_amqp_link_options_set_source(const weida_amqp_link_options *h,
                                       const weida_amqp_source *source);

int weida_amqp_link_options_set_target(const weida_amqp_link_options *h,
                                       const weida_amqp_target *target);

int weida_amqp_link_options_source(const weida_amqp_link_options *h, weida_amqp_source **out);

int weida_amqp_link_options_target(const weida_amqp_link_options *h, weida_amqp_target **out);

int weida_amqp_link_options_set_max_message_size(const weida_amqp_link_options *h, int64_t v);

int64_t weida_amqp_link_options_max_message_size(const weida_amqp_link_options *h);

int weida_amqp_link_options_validate(const weida_amqp_link_options *h);

void weida_amqp_link_options_drop(weida_amqp_link_options *h);

int weida_amqp_session_attach(const weida_amqp_session *session,
                              const weida_amqp_link_options *options,
                              weida_amqp_session_attach_op **out);

int weida_amqp_session_attach_op_fd(const weida_amqp_session_attach_op *op, int64_t *out);

int weida_amqp_session_attach_op_wait(const weida_amqp_session_attach_op *op,
                                      int64_t timeout_ms,
                                      weida_amqp_link **out_link);

void weida_amqp_session_attach_op_drop(weida_amqp_session_attach_op *op);

int weida_amqp_session_flow(const weida_amqp_session *session,
                            int echo,
                            weida_amqp_session_flow_op **out);

int weida_amqp_session_flow_op_fd(const weida_amqp_session_flow_op *op, int64_t *out);

int weida_amqp_session_flow_op_wait(const weida_amqp_session_flow_op *op, int64_t timeout_ms);

void weida_amqp_session_flow_op_drop(weida_amqp_session_flow_op *op);

int weida_amqp_session_end(const weida_amqp_session *session,
                           const char *condition,
                           const char *description,
                           weida_amqp_session_end_op **out);

int weida_amqp_session_end_op_fd(const weida_amqp_session_end_op *op, int64_t *out);

int weida_amqp_session_end_op_wait(const weida_amqp_session_end_op *op, int64_t timeout_ms);

void weida_amqp_session_end_op_drop(weida_amqp_session_end_op *op);

uint16_t weida_amqp_session_outgoing_channel(const weida_amqp_session *h);

int weida_amqp_session_incoming_channel(const weida_amqp_session *h, uint16_t *out);

int weida_amqp_session_get_state(const weida_amqp_session *h, weida_amqp_session_state **out);

int weida_amqp_session_windows(const weida_amqp_session *h, weida_amqp_windows **out);

int weida_amqp_session_may_send(const weida_amqp_session *h);

int weida_amqp_session_events_fd(const weida_amqp_session *h, int64_t *out);

int weida_amqp_session_next_event(const weida_amqp_session *h,
                                  int64_t timeout_ms,
                                  weida_amqp_session_event **out);

int weida_amqp_session_state_is_usable(const weida_amqp_session_state *h);

int weida_amqp_session_state_is_discarding(const weida_amqp_session_state *h);

int weida_amqp_session_state_kind(const weida_amqp_session_state *h);

int weida_amqp_session_state_condition(const weida_amqp_session_state *h,
                                       weida_amqp_condition **out);

void weida_amqp_session_state_drop(weida_amqp_session_state *h);

int weida_amqp_session_event_kind(const weida_amqp_session_event *h);

int weida_amqp_session_event_condition(const weida_amqp_session_event *h,
                                       weida_amqp_condition **out);

void weida_amqp_session_event_drop(weida_amqp_session_event *h);

void weida_amqp_session_drop(weida_amqp_session *h);

const char *weida_amqp_unmapped_channel_condition(void);

int weida_amqp_outcome_new(int kind, weida_amqp_outcome **out);

int weida_amqp_outcome_kind(const weida_amqp_outcome *h);

const char *weida_amqp_outcome_name(const weida_amqp_outcome *h);

int weida_amqp_outcome_increments_delivery_count(const weida_amqp_outcome *h);

int weida_amqp_outcome_may_be_redelivered(const weida_amqp_outcome *h);

int weida_amqp_outcome_set_error(const weida_amqp_outcome *h,
                                 const char *name,
                                 const char *description);

int weida_amqp_outcome_error(const weida_amqp_outcome *h, weida_amqp_condition **out);

int weida_amqp_outcome_set_delivery_failed(const weida_amqp_outcome *h, int v);

int weida_amqp_outcome_set_undeliverable_here(const weida_amqp_outcome *h, int v);

int weida_amqp_outcome_set_message_annotations(const weida_amqp_outcome *h,
                                               const uint8_t *encoded,
                                               size_t len);

int weida_amqp_outcome_delivery_failed(const weida_amqp_outcome *h);

int weida_amqp_outcome_undeliverable_here(const weida_amqp_outcome *h);

const uint8_t *weida_amqp_outcome_message_annotations(const weida_amqp_outcome *h, size_t *len_out);

int weida_amqp_outcome_copy(const weida_amqp_outcome *h, weida_amqp_outcome **out);

void weida_amqp_outcome_drop(weida_amqp_outcome *h);

uint32_t weida_amqp_pending_delivery_id(const weida_amqp_pending *h);

const uint8_t *weida_amqp_pending_delivery_tag(const weida_amqp_pending *h, size_t *len_out);

int weida_amqp_pending_ours(const weida_amqp_pending *h, weida_amqp_outcome **out);

int weida_amqp_pending_theirs(const weida_amqp_pending *h, weida_amqp_outcome **out);

int weida_amqp_pending_settled_here(const weida_amqp_pending *h);

int weida_amqp_pending_settled_there(const weida_amqp_pending *h);

void weida_amqp_pending_drop(weida_amqp_pending *h);

size_t weida_amqp_unsettled_len(const weida_amqp_unsettled *h);

int weida_amqp_unsettled_at(const weida_amqp_unsettled *h, size_t index, weida_amqp_pending **out);

void weida_amqp_unsettled_drop(weida_amqp_unsettled *h);

int weida_amqp_source_set_address(const weida_amqp_source *h, const char *v);

const char *weida_amqp_source_address(const weida_amqp_source *h, size_t *len_out);

int weida_amqp_source_set_durable(const weida_amqp_source *h, int v);

int weida_amqp_source_durable(const weida_amqp_source *h);

int weida_amqp_source_set_expiry_policy(const weida_amqp_source *h, int v);

int weida_amqp_source_expiry_policy(const weida_amqp_source *h);

int weida_amqp_source_set_timeout(const weida_amqp_source *h, uint32_t v);

uint32_t weida_amqp_source_timeout(const weida_amqp_source *h);

int weida_amqp_source_set_dynamic(const weida_amqp_source *h, int v);

int weida_amqp_source_dynamic(const weida_amqp_source *h);

int weida_amqp_source_set_dynamic_node_properties(const weida_amqp_source *h,
                                                  const uint8_t *encoded,
                                                  size_t len);

const uint8_t *weida_amqp_source_dynamic_node_properties(const weida_amqp_source *h,
                                                         size_t *len_out);

int weida_amqp_source_set_distribution_mode(const weida_amqp_source *h, int v);

int weida_amqp_source_distribution_mode(const weida_amqp_source *h);

int weida_amqp_source_set_filter(const weida_amqp_source *h, const uint8_t *encoded, size_t len);

const uint8_t *weida_amqp_source_filter(const weida_amqp_source *h, size_t *len_out);

int weida_amqp_source_set_default_outcome(const weida_amqp_source *h,
                                          const uint8_t *encoded,
                                          size_t len);

const uint8_t *weida_amqp_source_default_outcome(const weida_amqp_source *h, size_t *len_out);

int weida_amqp_source_add_outcome(const weida_amqp_source *h, const char *v);

int weida_amqp_source_clear_outcomes(const weida_amqp_source *h);

size_t weida_amqp_source_outcome_count(const weida_amqp_source *h);

const char *weida_amqp_source_outcome_at(const weida_amqp_source *h, size_t index, size_t *len_out);

int weida_amqp_source_add_capability(const weida_amqp_source *h, const char *v);

int weida_amqp_source_clear_capabilities(const weida_amqp_source *h);

size_t weida_amqp_source_capability_count(const weida_amqp_source *h);

const char *weida_amqp_source_capability_at(const weida_amqp_source *h,
                                            size_t index,
                                            size_t *len_out);

int weida_amqp_source_new(weida_amqp_source **out);

int weida_amqp_source_at(const char *address, weida_amqp_source **out);

int weida_amqp_source_new_dynamic(weida_amqp_source **out);

int weida_amqp_source_encode(const weida_amqp_source *h, weida_amqp_bytes **out);

int weida_amqp_source_decode(const uint8_t *data, size_t len, weida_amqp_source **out);

void weida_amqp_source_drop(weida_amqp_source *h);

int weida_amqp_target_set_address(const weida_amqp_target *h, const char *v);

const char *weida_amqp_target_address(const weida_amqp_target *h, size_t *len_out);

int weida_amqp_target_set_durable(const weida_amqp_target *h, int v);

int weida_amqp_target_durable(const weida_amqp_target *h);

int weida_amqp_target_set_expiry_policy(const weida_amqp_target *h, int v);

int weida_amqp_target_expiry_policy(const weida_amqp_target *h);

int weida_amqp_target_set_timeout(const weida_amqp_target *h, uint32_t v);

uint32_t weida_amqp_target_timeout(const weida_amqp_target *h);

int weida_amqp_target_set_dynamic(const weida_amqp_target *h, int v);

int weida_amqp_target_dynamic(const weida_amqp_target *h);

int weida_amqp_target_set_dynamic_node_properties(const weida_amqp_target *h,
                                                  const uint8_t *encoded,
                                                  size_t len);

const uint8_t *weida_amqp_target_dynamic_node_properties(const weida_amqp_target *h,
                                                         size_t *len_out);

int weida_amqp_target_add_capability(const weida_amqp_target *h, const char *v);

int weida_amqp_target_clear_capabilities(const weida_amqp_target *h);

size_t weida_amqp_target_capability_count(const weida_amqp_target *h);

const char *weida_amqp_target_capability_at(const weida_amqp_target *h,
                                            size_t index,
                                            size_t *len_out);

int weida_amqp_target_new(weida_amqp_target **out);

int weida_amqp_target_at(const char *address, weida_amqp_target **out);

int weida_amqp_target_anonymous(weida_amqp_target **out);

int weida_amqp_target_encode(const weida_amqp_target *h, weida_amqp_bytes **out);

int weida_amqp_target_decode(const uint8_t *data, size_t len, weida_amqp_target **out);

void weida_amqp_target_drop(weida_amqp_target *h);

int weida_amqp_tls_client_new(weida_amqp_tls_client **out);

int weida_amqp_tls_client_add_anchors_pem(const weida_amqp_tls_client *b,
                                          const uint8_t *pem,
                                          size_t len);

int weida_amqp_tls_client_add_anchors_path(const weida_amqp_tls_client *b, const char *path);

int weida_amqp_tls_client_set_identity_pem(const weida_amqp_tls_client *b,
                                           const uint8_t *chain,
                                           size_t chain_len,
                                           const uint8_t *key,
                                           size_t key_len);

int weida_amqp_tls_client_set_server_name(const weida_amqp_tls_client *b, const char *name);

int weida_amqp_tls_client_set_verify(const weida_amqp_tls_client *b, int verify);

void weida_amqp_tls_client_drop(weida_amqp_tls_client *b);

uint32_t weida_amqp_windows_next_incoming_id(const weida_amqp_windows *h);

uint32_t weida_amqp_windows_incoming_window(const weida_amqp_windows *h);

uint32_t weida_amqp_windows_next_outgoing_id(const weida_amqp_windows *h);

uint32_t weida_amqp_windows_outgoing_window(const weida_amqp_windows *h);

uint32_t weida_amqp_windows_remote_incoming_window(const weida_amqp_windows *h);

uint32_t weida_amqp_windows_remote_outgoing_window(const weida_amqp_windows *h);

int weida_amqp_windows_seen_remote_begin(const weida_amqp_windows *h);

int weida_amqp_windows_may_send(const weida_amqp_windows *h);

int weida_amqp_windows_wire_next_incoming_id(const weida_amqp_windows *h, uint32_t *out);

void weida_amqp_windows_drop(weida_amqp_windows *h);
