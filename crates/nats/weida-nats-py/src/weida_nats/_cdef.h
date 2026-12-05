#define WEIDA_NATS_EIO 1

#define WEIDA_NATS_ERUNTIME 2

#define WEIDA_NATS_EDECODE 3

#define WEIDA_NATS_EENCODE 4

#define WEIDA_NATS_EPROTOCOL 5

#define WEIDA_NATS_ESERVER 6

#define WEIDA_NATS_EAUTHENTICATION_REQUIRED 7

#define WEIDA_NATS_ENONCE_MISSING 8

#define WEIDA_NATS_ESIGNATURE 9

#define WEIDA_NATS_ETLS_REQUIRED 10

#define WEIDA_NATS_ETLS_UNSUPPORTED 11

#define WEIDA_NATS_ETLS 12

#define WEIDA_NATS_EPAYLOAD_TOO_LARGE 13

#define WEIDA_NATS_ECONTROL_LINE_TOO_LONG 14

#define WEIDA_NATS_EHEADERS_UNSUPPORTED 15

#define WEIDA_NATS_ENO_RESPONDERS 16

#define WEIDA_NATS_EREQUEST_TIMEOUT 17

#define WEIDA_NATS_ESTALE_CONNECTION 18

#define WEIDA_NATS_EHANDSHAKE_TIMEOUT 19

#define WEIDA_NATS_EWRITE_TIMEOUT 20

#define WEIDA_NATS_ECONNECTION_GONE 21

#define WEIDA_NATS_ETOO_MANY_SUBSCRIPTIONS 22

#define WEIDA_NATS_ETOO_MANY_PENDING_REQUESTS 23

#define WEIDA_NATS_EINVALID_SUBJECT 24

#define WEIDA_NATS_ECONFIGURATION 25

#define WEIDA_NATS_EAGAIN 100

#define WEIDA_NATS_EINTR 101

#define WEIDA_NATS_EINVAL 102

#define WEIDA_NATS_ECLOSED 103

#define WEIDA_NATS_EPANIC 104

#define WEIDA_NATS_POLLIN 1

#define WEIDA_NATS_SUBJECT_SEPARATOR 46

#define WEIDA_NATS_SUBJECT_MATCH_ONE 42

#define WEIDA_NATS_SUBJECT_MATCH_MANY 62

#define WEIDA_NATS_TLS_VERIFY_PEER 0

#define WEIDA_NATS_TLS_VERIFY_NONE 1

#define WEIDA_NATS_PORT 4222

#define WEIDA_NATS_NO_RESPONDERS_STATUS 503

#define WEIDA_NATS_DEFAULT_PING_INTERVAL_MS 120000

#define WEIDA_NATS_DEFAULT_MAX_PINGS_OUT 2

#define WEIDA_NATS_DEFAULT_MAX_SUBSCRIPTIONS 4096

#define WEIDA_NATS_DEFAULT_MAX_PENDING_REQUESTS 1024

#define WEIDA_NATS_DEFAULT_SUBSCRIPTION_QUEUE 512

#define WEIDA_NATS_DEFAULT_MAX_QUEUED_BYTES 67108864

#define WEIDA_NATS_DEFAULT_OUTGOING_QUEUE 256

#define WEIDA_NATS_DEFAULT_REFUSAL_QUEUE 16

#define WEIDA_NATS_MAX_REFUSAL_QUEUE 65536

#define WEIDA_NATS_DEFAULT_HANDSHAKE_TIMEOUT_MS 15000

#define WEIDA_NATS_DEFAULT_WRITE_TIMEOUT_MS 10000

#define WEIDA_NATS_DEFAULT_MAX_RESOLVED_ADDRESSES 8

#define WEIDA_NATS_DEFAULT_MAX_CONNECT_URLS 256

#define WEIDA_NATS_DEFAULT_MAX_HEADER_ENTRIES 128

#define WEIDA_NATS_DEFAULT_MAX_INBOUND_PAYLOAD 8388608

#define WEIDA_NATS_DEFAULT_MAX_INFO_LINE 65536

#define WEIDA_NATS_DEFAULT_MAX_INBOUND_CONTROL_LINE 4160

#define WEIDA_NATS_DEFAULT_MAX_CONTROL_LINE 4096

#define WEIDA_NATS_STATE_CONNECTED 0

#define WEIDA_NATS_STATE_CLOSED 1

#define WEIDA_NATS_STATE_FAILED 2

#define WEIDA_NATS_REFUSAL_PERMISSION_VIOLATION 0

#define WEIDA_NATS_REFUSAL_INVALID_SUBJECT 1

#define WEIDA_NATS_REFUSAL_SUBSCRIPTION_LIMIT 2

#define WEIDA_NATS_REFUSAL_UNKNOWN -1

#define WEIDA_NATS_CREDENTIALS_NONE 0

#define WEIDA_NATS_CREDENTIALS_TOKEN 1

#define WEIDA_NATS_CREDENTIALS_USER_PASSWORD 2

#define WEIDA_NATS_CREDENTIALS_JWT 3

#define WEIDA_NATS_CREDENTIALS_NKEY 4

typedef struct weida_nats_connection weida_nats_connection;

typedef struct weida_nats_connection_close_op weida_nats_connection_close_op;

typedef struct weida_nats_connection_closed_op weida_nats_connection_closed_op;

typedef struct weida_nats_connection_connect_op weida_nats_connection_connect_op;

typedef struct weida_nats_connection_flush_op weida_nats_connection_flush_op;

typedef struct weida_nats_connection_lame_duck_notice_op weida_nats_connection_lame_duck_notice_op;

typedef struct weida_nats_connection_options weida_nats_connection_options;

typedef struct weida_nats_connection_publish_op weida_nats_connection_publish_op;

typedef struct weida_nats_connection_request_many_op weida_nats_connection_request_many_op;

typedef struct weida_nats_connection_request_op weida_nats_connection_request_op;

typedef struct weida_nats_connection_subscribe_op weida_nats_connection_subscribe_op;

typedef struct weida_nats_context weida_nats_context;

typedef struct weida_nats_header_block weida_nats_header_block;

typedef struct weida_nats_headers weida_nats_headers;

typedef struct weida_nats_info weida_nats_info;

typedef struct weida_nats_message weida_nats_message;

typedef struct weida_nats_nonce_queue weida_nats_nonce_queue;

typedef struct weida_nats_nonce_request weida_nats_nonce_request;

typedef struct weida_nats_refusal weida_nats_refusal;

typedef struct weida_nats_refusals weida_nats_refusals;

typedef struct weida_nats_replies weida_nats_replies;

typedef struct weida_nats_state weida_nats_state;

typedef struct weida_nats_subscription weida_nats_subscription;

typedef struct weida_nats_tls_client weida_nats_tls_client;

typedef struct {
  int64_t fd;
  int16_t events;
  int16_t revents;
} weida_nats_poll_item;

int weida_nats_connection_connect(const weida_nats_context *ctx,
                                  const char *host,
                                  uint16_t port,
                                  const weida_nats_connection_options *options,
                                  const weida_nats_nonce_queue *nonce,
                                  weida_nats_connection_connect_op **out);

int weida_nats_connection_connect_tls(const weida_nats_context *ctx,
                                      const char *host,
                                      uint16_t port,
                                      const weida_nats_connection_options *options,
                                      const weida_nats_tls_client *tls,
                                      const weida_nats_nonce_queue *nonce,
                                      weida_nats_connection_connect_op **out);

int weida_nats_connection_connect_op_fd(const weida_nats_connection_connect_op *op, int64_t *out);

int weida_nats_connection_connect_op_wait(const weida_nats_connection_connect_op *op,
                                          int64_t timeout_ms,
                                          weida_nats_connection **out);

void weida_nats_connection_connect_op_drop(weida_nats_connection_connect_op *op);

int weida_nats_connection_info(const weida_nats_connection *c, weida_nats_info **out);

int weida_nats_connection_refusals(const weida_nats_connection *c, weida_nats_refusals **out);

int weida_nats_connection_max_payload(const weida_nats_connection *c, uint64_t *out);

int weida_nats_connection_headers_supported(const weida_nats_connection *c);

int weida_nats_connection_is_lame_duck(const weida_nats_connection *c);

int weida_nats_connection_state(const weida_nats_connection *c, weida_nats_state **out);

void weida_nats_connection_drop(weida_nats_connection *c);

int weida_nats_connection_publish(const weida_nats_connection *c,
                                  const char *subject,
                                  const uint8_t *data,
                                  size_t len,
                                  weida_nats_connection_publish_op **out);

int weida_nats_connection_publish_with(const weida_nats_connection *c,
                                       const char *subject,
                                       const char *reply_to,
                                       const weida_nats_headers *headers,
                                       const uint8_t *data,
                                       size_t len,
                                       weida_nats_connection_publish_op **out);

int weida_nats_connection_publish_op_fd(const weida_nats_connection_publish_op *op, int64_t *out);

int weida_nats_connection_publish_op_wait(const weida_nats_connection_publish_op *op,
                                          int64_t timeout_ms);

void weida_nats_connection_publish_op_drop(weida_nats_connection_publish_op *op);

int weida_nats_connection_subscribe(const weida_nats_connection *c,
                                    const char *subject,
                                    weida_nats_connection_subscribe_op **out);

int weida_nats_connection_subscribe_with_queue_group(const weida_nats_connection *c,
                                                     const char *subject,
                                                     const char *queue_group,
                                                     weida_nats_connection_subscribe_op **out);

int weida_nats_connection_subscribe_op_fd(const weida_nats_connection_subscribe_op *op,
                                          int64_t *out);

int weida_nats_connection_subscribe_op_wait(const weida_nats_connection_subscribe_op *op,
                                            int64_t timeout_ms,
                                            weida_nats_subscription **out);

void weida_nats_connection_subscribe_op_drop(weida_nats_connection_subscribe_op *op);

int weida_nats_connection_request(const weida_nats_connection *c,
                                  const char *subject,
                                  const uint8_t *data,
                                  size_t len,
                                  uint64_t window_ms,
                                  weida_nats_connection_request_op **out);

int weida_nats_connection_request_op_fd(const weida_nats_connection_request_op *op, int64_t *out);

int weida_nats_connection_request_op_wait(const weida_nats_connection_request_op *op,
                                          int64_t timeout_ms,
                                          weida_nats_message **out);

void weida_nats_connection_request_op_drop(weida_nats_connection_request_op *op);

int weida_nats_connection_request_many(const weida_nats_connection *c,
                                       const char *subject,
                                       const uint8_t *data,
                                       size_t len,
                                       uint64_t window_ms,
                                       uint64_t max_responses,
                                       weida_nats_connection_request_many_op **out);

int weida_nats_connection_request_many_op_fd(const weida_nats_connection_request_many_op *op,
                                             int64_t *out);

int weida_nats_connection_request_many_op_wait(const weida_nats_connection_request_many_op *op,
                                               int64_t timeout_ms,
                                               weida_nats_replies **out);

void weida_nats_connection_request_many_op_drop(weida_nats_connection_request_many_op *op);

int weida_nats_connection_flush(const weida_nats_connection *c,
                                weida_nats_connection_flush_op **out);

int weida_nats_connection_flush_op_fd(const weida_nats_connection_flush_op *op, int64_t *out);

int weida_nats_connection_flush_op_wait(const weida_nats_connection_flush_op *op,
                                        int64_t timeout_ms);

void weida_nats_connection_flush_op_drop(weida_nats_connection_flush_op *op);

int weida_nats_connection_close(const weida_nats_connection *c,
                                weida_nats_connection_close_op **out);

int weida_nats_connection_close_op_fd(const weida_nats_connection_close_op *op, int64_t *out);

int weida_nats_connection_close_op_wait(const weida_nats_connection_close_op *op,
                                        int64_t timeout_ms);

void weida_nats_connection_close_op_drop(weida_nats_connection_close_op *op);

int weida_nats_connection_lame_duck_notice(const weida_nats_connection *c,
                                           weida_nats_connection_lame_duck_notice_op **out);

int weida_nats_connection_lame_duck_notice_op_fd(const weida_nats_connection_lame_duck_notice_op *op,
                                                 int64_t *out);

int weida_nats_connection_lame_duck_notice_op_wait(const weida_nats_connection_lame_duck_notice_op *op,
                                                   int64_t timeout_ms,
                                                   int *out);

void weida_nats_connection_lame_duck_notice_op_drop(weida_nats_connection_lame_duck_notice_op *op);

int weida_nats_connection_closed(const weida_nats_connection *c,
                                 weida_nats_connection_closed_op **out);

int weida_nats_connection_closed_op_fd(const weida_nats_connection_closed_op *op, int64_t *out);

int weida_nats_connection_closed_op_wait(const weida_nats_connection_closed_op *op,
                                         int64_t timeout_ms,
                                         weida_nats_state **out);

void weida_nats_connection_closed_op_drop(weida_nats_connection_closed_op *op);

int weida_nats_context_owned(uint64_t worker_threads, weida_nats_context **out);

void weida_nats_context_drop(weida_nats_context *ctx);

const char *weida_nats_info_server_id(const weida_nats_info *i, size_t *len_out);

const char *weida_nats_info_server_name(const weida_nats_info *i, size_t *len_out);

const char *weida_nats_info_version(const weida_nats_info *i, size_t *len_out);

const char *weida_nats_info_host(const weida_nats_info *i, size_t *len_out);

const char *weida_nats_info_nonce(const weida_nats_info *i, size_t *len_out);

uint64_t weida_nats_info_proto(const weida_nats_info *i);

int weida_nats_info_port(const weida_nats_info *i, uint64_t *out);

uint64_t weida_nats_info_max_payload(const weida_nats_info *i);

int weida_nats_info_headers(const weida_nats_info *i);

int weida_nats_info_auth_required(const weida_nats_info *i);

int weida_nats_info_tls_required(const weida_nats_info *i);

int weida_nats_info_tls_available(const weida_nats_info *i);

int weida_nats_info_tls_verify(const weida_nats_info *i);

int weida_nats_info_lame_duck(const weida_nats_info *i);

size_t weida_nats_info_connect_url_count(const weida_nats_info *i);

const char *weida_nats_info_connect_url_at(const weida_nats_info *i, size_t index, size_t *len_out);

void weida_nats_info_drop(weida_nats_info *i);

int weida_nats_state_kind(const weida_nats_state *s);

const char *weida_nats_state_message(const weida_nats_state *s, size_t *len_out);

void weida_nats_state_drop(weida_nats_state *s);

const char *weida_nats_version(void);

const char *weida_nats_strerror(int code);

const char *weida_nats_last_error_message(void);

int weida_nats_last_error_os_code(void);

const char *weida_nats_last_error_condition(void);

int64_t weida_nats_last_error_max(void);

int weida_nats_poll(weida_nats_poll_item *items, size_t n, int64_t timeout_ms);

const char *weida_nats_message_subject(const weida_nats_message *m, size_t *len_out);

int weida_nats_message_sid(const weida_nats_message *m, uint64_t *out);

const char *weida_nats_message_reply_to(const weida_nats_message *m, size_t *len_out);

const uint8_t *weida_nats_message_payload(const weida_nats_message *m, size_t *len_out);

int weida_nats_message_headers(const weida_nats_message *m, weida_nats_header_block **out);

int weida_nats_message_status(const weida_nats_message *m);

int weida_nats_message_is_no_responders(const weida_nats_message *m);

void weida_nats_message_drop(weida_nats_message *m);

int weida_nats_header_block_status(const weida_nats_header_block *h);

const char *weida_nats_header_block_description(const weida_nats_header_block *h, size_t *len_out);

size_t weida_nats_header_block_len(const weida_nats_header_block *h);

const char *weida_nats_header_block_name_at(const weida_nats_header_block *h,
                                            size_t index,
                                            size_t *len_out);

const char *weida_nats_header_block_value_at(const weida_nats_header_block *h,
                                             size_t index,
                                             size_t *len_out);

int weida_nats_header_block_find(const weida_nats_header_block *h,
                                 const char *name,
                                 int ignore_case,
                                 size_t *out);

void weida_nats_header_block_drop(weida_nats_header_block *h);

int weida_nats_headers_new(weida_nats_headers **out);

int weida_nats_headers_set_status(const weida_nats_headers *h, int64_t v);

int weida_nats_headers_set_description(const weida_nats_headers *h, const char *v);

int weida_nats_headers_push(const weida_nats_headers *h, const char *name, const char *value);

size_t weida_nats_headers_len(const weida_nats_headers *h);

void weida_nats_headers_drop(weida_nats_headers *h);

size_t weida_nats_replies_len(const weida_nats_replies *r);

int weida_nats_replies_at(const weida_nats_replies *r, size_t index, weida_nats_message **out);

void weida_nats_replies_drop(weida_nats_replies *r);

int weida_nats_nonce_queue_new(uint64_t bound_ms, weida_nats_nonce_queue **out);

int weida_nats_nonce_queue_set_bound_ms(const weida_nats_nonce_queue *q, uint64_t ms);

int weida_nats_nonce_queue_fd(const weida_nats_nonce_queue *q, int64_t *out);

int weida_nats_nonce_queue_recv(const weida_nats_nonce_queue *q,
                                int64_t timeout_ms,
                                weida_nats_nonce_request **out);

void weida_nats_nonce_queue_drop(weida_nats_nonce_queue *q);

const char *weida_nats_nonce_request_nonce(const weida_nats_nonce_request *r, size_t *len_out);

int weida_nats_nonce_request_answer(const weida_nats_nonce_request *r,
                                    const char *signature,
                                    const char *public_key);

int weida_nats_nonce_request_refuse(const weida_nats_nonce_request *r);

void weida_nats_nonce_request_drop(weida_nats_nonce_request *r);

int weida_nats_connection_options_new(weida_nats_connection_options **out);

int weida_nats_connection_options_set_name(const weida_nats_connection_options *o, const char *v);

int weida_nats_connection_options_set_echo(const weida_nats_connection_options *o, int v);

int weida_nats_connection_options_set_tls_server_name(const weida_nats_connection_options *o,
                                                      const char *v);

int weida_nats_connection_options_set_inbox_prefix(const weida_nats_connection_options *o,
                                                   const char *v);

int weida_nats_connection_options_set_credentials_none(const weida_nats_connection_options *o);

int weida_nats_connection_options_set_credentials_token(const weida_nats_connection_options *o,
                                                        const char *token);

int weida_nats_connection_options_set_credentials_user_password(const weida_nats_connection_options *o,
                                                                const char *user,
                                                                const char *password);

int weida_nats_connection_options_set_credentials_jwt(const weida_nats_connection_options *o,
                                                      const char *jwt,
                                                      int signed_nonce);

int weida_nats_connection_options_set_credentials_nkey(const weida_nats_connection_options *o);

int weida_nats_connection_options_credentials_kind(const weida_nats_connection_options *o);

int weida_nats_connection_options_set_verbose(const weida_nats_connection_options *o, int v);

int weida_nats_connection_options_set_pedantic(const weida_nats_connection_options *o, int v);

int weida_nats_connection_options_set_headers(const weida_nats_connection_options *o, int v);

int weida_nats_connection_options_set_no_responders(const weida_nats_connection_options *o, int v);

int weida_nats_connection_options_set_require_tls(const weida_nats_connection_options *o, int v);

int weida_nats_connection_options_set_ping_interval_ms(const weida_nats_connection_options *o,
                                                       uint64_t v);

int weida_nats_connection_options_set_max_pings_out(const weida_nats_connection_options *o,
                                                    uint32_t v);

int weida_nats_connection_options_set_max_subscriptions(const weida_nats_connection_options *o,
                                                        uint64_t v);

int weida_nats_connection_options_set_max_pending_requests(const weida_nats_connection_options *o,
                                                           uint64_t v);

int weida_nats_connection_options_set_subscription_queue(const weida_nats_connection_options *o,
                                                         uint64_t v);

int weida_nats_connection_options_set_max_queued_bytes(const weida_nats_connection_options *o,
                                                       uint64_t v);

int weida_nats_connection_options_set_outgoing_queue(const weida_nats_connection_options *o,
                                                     uint64_t v);

int weida_nats_connection_options_set_refusal_queue(const weida_nats_connection_options *o,
                                                    uint64_t v);

int weida_nats_connection_options_set_max_connect_urls(const weida_nats_connection_options *o,
                                                       uint32_t v);

int weida_nats_connection_options_set_max_header_entries(const weida_nats_connection_options *o,
                                                         uint32_t v);

int weida_nats_connection_options_set_max_control_line(const weida_nats_connection_options *o,
                                                       uint64_t v);

int weida_nats_connection_options_set_max_inbound_control_line(const weida_nats_connection_options *o,
                                                               uint64_t v);

int weida_nats_connection_options_set_max_info_line(const weida_nats_connection_options *o,
                                                    uint64_t v);

int weida_nats_connection_options_set_max_inbound_payload(const weida_nats_connection_options *o,
                                                          uint64_t v);

int weida_nats_connection_options_set_handshake_timeout_ms(const weida_nats_connection_options *o,
                                                           uint64_t v);

int weida_nats_connection_options_set_write_timeout_ms(const weida_nats_connection_options *o,
                                                       uint64_t v);

int weida_nats_connection_options_set_max_resolved_addresses(const weida_nats_connection_options *o,
                                                             uint64_t v);

int weida_nats_connection_options_validate(const weida_nats_connection_options *o);

void weida_nats_connection_options_drop(weida_nats_connection_options *o);

int weida_nats_refusal_kind(const weida_nats_refusal *r);

const char *weida_nats_refusal_subject(const weida_nats_refusal *r, size_t *len_out);

const char *weida_nats_refusal_reason(const weida_nats_refusal *r, size_t *len_out);

void weida_nats_refusal_drop(weida_nats_refusal *r);

int weida_nats_refusals_fd(const weida_nats_refusals *r, int64_t *out);

int weida_nats_refusals_next(const weida_nats_refusals *r,
                             int64_t timeout_ms,
                             weida_nats_refusal **out);

int weida_nats_refusals_lost(const weida_nats_refusals *r, uint64_t *out);

void weida_nats_refusals_drop(weida_nats_refusals *r);

int weida_nats_subject_matches(const char *pattern, const char *subject);

int weida_nats_check_publish_subject(const char *subject);

int weida_nats_check_subscribe_subject(const char *subject);

int weida_nats_check_queue_group(const char *group);

int weida_nats_subscription_fd(const weida_nats_subscription *s, int64_t *out);

int weida_nats_subscription_next(const weida_nats_subscription *s,
                                 int64_t timeout_ms,
                                 weida_nats_message **out);

int weida_nats_subscription_unsubscribe(const weida_nats_subscription *s, int64_t timeout_ms);

int weida_nats_subscription_unsubscribe_after(const weida_nats_subscription *s,
                                              uint64_t max_msgs,
                                              int64_t timeout_ms);

int weida_nats_subscription_sid(const weida_nats_subscription *s, uint64_t *out);

const char *weida_nats_subscription_subject(const weida_nats_subscription *s, size_t *len_out);

const char *weida_nats_subscription_queue_group(const weida_nats_subscription *s, size_t *len_out);

int weida_nats_subscription_dropped(const weida_nats_subscription *s, uint64_t *out);

int weida_nats_subscription_refusal(const weida_nats_subscription *s, weida_nats_refusal **out);

void weida_nats_subscription_drop(weida_nats_subscription *s);

int weida_nats_tls_client_new(weida_nats_tls_client **out);

int weida_nats_tls_client_add_anchors_pem(const weida_nats_tls_client *b,
                                          const uint8_t *pem,
                                          size_t len);

int weida_nats_tls_client_add_anchors_path(const weida_nats_tls_client *b, const char *path);

int weida_nats_tls_client_set_identity_pem(const weida_nats_tls_client *b,
                                           const uint8_t *chain,
                                           size_t chain_len,
                                           const uint8_t *key,
                                           size_t key_len);

int weida_nats_tls_client_set_server_name(const weida_nats_tls_client *b, const char *name);

int weida_nats_tls_client_set_verify(const weida_nats_tls_client *b, int verify);

void weida_nats_tls_client_drop(weida_nats_tls_client *b);
