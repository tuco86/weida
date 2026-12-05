#define WEIDA_NNG_ESTATE 1

#define WEIDA_NNG_ETIMEDOUT 2

#define WEIDA_NNG_EOBJECT_CLOSED 3

#define WEIDA_NNG_EMSGSIZE 4

#define WEIDA_NNG_ECONNREFUSED 5

#define WEIDA_NNG_ECONNABORTED 6

#define WEIDA_NNG_ECONNRESET 7

#define WEIDA_NNG_EUNREACHABLE 8

#define WEIDA_NNG_EADDRINUSE 9

#define WEIDA_NNG_EADDRINVAL 10

#define WEIDA_NNG_ENOTSUP 11

#define WEIDA_NNG_EINVALID_VALUE 12

#define WEIDA_NNG_EWOULD_BLOCK 13

#define WEIDA_NNG_EPROTO 14

#define WEIDA_NNG_EPEERAUTH 15

#define WEIDA_NNG_EPERM 16

#define WEIDA_NNG_ENOENT 17

#define WEIDA_NNG_EREADONLY 18

#define WEIDA_NNG_EWRITEONLY 19

#define WEIDA_NNG_ECANCELED 20

#define WEIDA_NNG_EINTERRUPTED 21

#define WEIDA_NNG_ENOFILES 22

#define WEIDA_NNG_ESYSERR 23

#define WEIDA_NNG_EAGAIN 100

#define WEIDA_NNG_EINTR 101

#define WEIDA_NNG_EINVAL 102

#define WEIDA_NNG_ECLOSED 103

#define WEIDA_NNG_EPANIC 104

#define WEIDA_NNG_POLLIN 1

#define WEIDA_NNG_PIPE_QUEUE_CAPACITY 1024

#define WEIDA_NNG_PROTOCOL_PAIR0 16

#define WEIDA_NNG_PROTOCOL_PAIR1 17

#define WEIDA_NNG_PROTOCOL_PUB 32

#define WEIDA_NNG_PROTOCOL_SUB 33

#define WEIDA_NNG_PROTOCOL_REQ 48

#define WEIDA_NNG_PROTOCOL_REP 49

#define WEIDA_NNG_PROTOCOL_PUSH 80

#define WEIDA_NNG_PROTOCOL_PULL 81

#define WEIDA_NNG_PROTOCOL_SURVEYOR 98

#define WEIDA_NNG_PROTOCOL_RESPONDENT 99

#define WEIDA_NNG_PROTOCOL_BUS 112

#define WEIDA_NNG_TLS_AUTH_MODE_NONE 0

#define WEIDA_NNG_TLS_AUTH_MODE_OPTIONAL 1

#define WEIDA_NNG_TLS_AUTH_MODE_REQUIRED 2

#define WEIDA_NNG_ROLE_DIAL 0

#define WEIDA_NNG_ROLE_LISTEN 1

#define WEIDA_NNG_PIPE_EV_ADD_PRE 0

#define WEIDA_NNG_PIPE_EV_ADD_POST 1

#define WEIDA_NNG_PIPE_EV_REM_POST 2

#define WEIDA_NNG_FULL_BLOCK 0

#define WEIDA_NNG_FULL_DROP 1

#define WEIDA_NNG_FULL_DROP_OLDEST 2

#define WEIDA_NNG_FULL_REJECT_NEWEST 3

#define WEIDA_NNG_TRANSPORT_TCP 0

#define WEIDA_NNG_TRANSPORT_TLS_TCP 1

#define WEIDA_NNG_TRANSPORT_IPC 2

#define WEIDA_NNG_TRANSPORT_INPROC 3

#define WEIDA_NNG_HOST_ANY 0

#define WEIDA_NNG_HOST_IP 1

#define WEIDA_NNG_HOST_NAME 2

#define WEIDA_NNG_SCOPE_SOCKET 0

#define WEIDA_NNG_SCOPE_DIALER 1

#define WEIDA_NNG_SCOPE_LISTENER 2

#define WEIDA_NNG_SCOPE_PIPE 3

#define WEIDA_NNG_SCOPE_TRANSPORT 4

#define WEIDA_NNG_REFUSAL_NO_SUCH_TRANSPORT 0

#define WEIDA_NNG_REFUSAL_NOT_THIS_PROTOCOL 1

#define WEIDA_NNG_REFUSAL_EXPERIMENTAL_UPSTREAM 2

#define WEIDA_NNG_REFUSAL_REPLACED_BY_RUNTIME 3

#define WEIDA_NNG_REFUSAL_ABSENT 4

#define WEIDA_NNG_MAXADDRLEN 128

#define WEIDA_NNG_MAX_LEGACY_IPC_PATH_BYTES 121

#define WEIDA_NNG_MAX_INPROC_NAME_BYTES 119

#define WEIDA_NNG_INPROC_BUFFER_BYTES 65536

#define WEIDA_NNG_DEFAULT_RECV_MAX_SIZE 1048576

#define WEIDA_NNG_RECV_MAX_SIZE_UNLIMITED 0

#define WEIDA_NNG_DEFAULT_RECONNECT_MIN_MS 100

#define WEIDA_NNG_DEFAULT_RECONNECT_MAX_MS 0

#define WEIDA_NNG_DEFAULT_MAX_PIPES 1024

#define WEIDA_NNG_DEFAULT_HANDSHAKE_TIMEOUT_MS 10000

#define WEIDA_NNG_DEFAULT_MAX_ADDRESSES 8

#define WEIDA_NNG_DEFAULT_MAX_PIPES_PER_PEER 256

#define WEIDA_NNG_DEFAULT_MAX_TLS_HANDSHAKES 64

#define WEIDA_NNG_DEFAULT_RESEND_TIME_MS 60000

#define WEIDA_NNG_DEFAULT_MAX_TTL 8

#define WEIDA_NNG_SPEC_MAX_TTL 255

#define WEIDA_NNG_NNG_MAX_TTL 15

#define WEIDA_NNG_DEFAULT_SURVEY_TIME_MS 1000

#define WEIDA_NNG_RESEND_GRANULARITY_MS 1000

#define WEIDA_NNG_MAX_QUEUE_DEPTH 8192

#define WEIDA_NNG_DEFAULT_SEND_DEPTH 0

#define WEIDA_NNG_DEFAULT_RECV_DEPTH 128

#define WEIDA_NNG_DEFAULT_BROADCAST_SEND_DEPTH 128

#define WEIDA_NNG_DEFAULT_QUEUE_BYTES 8388608

#define WEIDA_NNG_DEFAULT_MAX_SOCKETS 1023

#define WEIDA_NNG_DEFAULT_CLOSE_BUDGET_MS 1000

#define WEIDA_NNG_TCP_KEEPALIVE_IDLE_S 60

#define WEIDA_NNG_TCP_KEEPALIVE_INTERVAL_S 15

typedef struct weida_nng_bus_socket weida_nng_bus_socket;

typedef struct weida_nng_bus_socket_dial_op weida_nng_bus_socket_dial_op;

typedef struct weida_nng_bus_socket_listen_op weida_nng_bus_socket_listen_op;

typedef struct weida_nng_context weida_nng_context;

typedef struct weida_nng_context_config weida_nng_context_config;

typedef struct weida_nng_context_shutdown_op weida_nng_context_shutdown_op;

typedef struct weida_nng_device_op weida_nng_device_op;

typedef struct weida_nng_dialer weida_nng_dialer;

typedef struct weida_nng_endpoint weida_nng_endpoint;

typedef struct weida_nng_endpoint_options weida_nng_endpoint_options;

typedef struct weida_nng_listener weida_nng_listener;

typedef struct weida_nng_message weida_nng_message;

typedef struct weida_nng_pair0_socket weida_nng_pair0_socket;

typedef struct weida_nng_pair0_socket_dial_op weida_nng_pair0_socket_dial_op;

typedef struct weida_nng_pair0_socket_listen_op weida_nng_pair0_socket_listen_op;

typedef struct weida_nng_pair0_socket_send_op weida_nng_pair0_socket_send_op;

typedef struct weida_nng_pair1_socket weida_nng_pair1_socket;

typedef struct weida_nng_pair1_socket_dial_op weida_nng_pair1_socket_dial_op;

typedef struct weida_nng_pair1_socket_listen_op weida_nng_pair1_socket_listen_op;

typedef struct weida_nng_pair1_socket_send_op weida_nng_pair1_socket_send_op;

typedef struct weida_nng_pipe_config weida_nng_pipe_config;

typedef struct weida_nng_pipe_event weida_nng_pipe_event;

typedef struct weida_nng_pipe_info weida_nng_pipe_info;

typedef struct weida_nng_pipe_infos weida_nng_pipe_infos;

typedef struct weida_nng_pipe_queue weida_nng_pipe_queue;

typedef struct weida_nng_pub_socket weida_nng_pub_socket;

typedef struct weida_nng_pub_socket_dial_op weida_nng_pub_socket_dial_op;

typedef struct weida_nng_pub_socket_listen_op weida_nng_pub_socket_listen_op;

typedef struct weida_nng_pull_socket weida_nng_pull_socket;

typedef struct weida_nng_pull_socket_dial_op weida_nng_pull_socket_dial_op;

typedef struct weida_nng_pull_socket_listen_op weida_nng_pull_socket_listen_op;

typedef struct weida_nng_push_socket weida_nng_push_socket;

typedef struct weida_nng_push_socket_dial_op weida_nng_push_socket_dial_op;

typedef struct weida_nng_push_socket_listen_op weida_nng_push_socket_listen_op;

typedef struct weida_nng_push_socket_send_op weida_nng_push_socket_send_op;

typedef struct weida_nng_raw_socket weida_nng_raw_socket;

typedef struct weida_nng_raw_socket_dial_op weida_nng_raw_socket_dial_op;

typedef struct weida_nng_raw_socket_listen_op weida_nng_raw_socket_listen_op;

typedef struct weida_nng_raw_socket_send_op weida_nng_raw_socket_send_op;

typedef struct weida_nng_raw_socket_send_to_op weida_nng_raw_socket_send_to_op;

typedef struct weida_nng_rep_ctx weida_nng_rep_ctx;

typedef struct weida_nng_rep_ctx_send_op weida_nng_rep_ctx_send_op;

typedef struct weida_nng_rep_socket weida_nng_rep_socket;

typedef struct weida_nng_rep_socket_dial_op weida_nng_rep_socket_dial_op;

typedef struct weida_nng_rep_socket_listen_op weida_nng_rep_socket_listen_op;

typedef struct weida_nng_rep_socket_send_op weida_nng_rep_socket_send_op;

typedef struct weida_nng_req_ctx weida_nng_req_ctx;

typedef struct weida_nng_req_ctx_send_op weida_nng_req_ctx_send_op;

typedef struct weida_nng_req_socket weida_nng_req_socket;

typedef struct weida_nng_req_socket_dial_op weida_nng_req_socket_dial_op;

typedef struct weida_nng_req_socket_listen_op weida_nng_req_socket_listen_op;

typedef struct weida_nng_req_socket_send_op weida_nng_req_socket_send_op;

typedef struct weida_nng_respondent_ctx weida_nng_respondent_ctx;

typedef struct weida_nng_respondent_ctx_send_op weida_nng_respondent_ctx_send_op;

typedef struct weida_nng_respondent_socket weida_nng_respondent_socket;

typedef struct weida_nng_respondent_socket_dial_op weida_nng_respondent_socket_dial_op;

typedef struct weida_nng_respondent_socket_listen_op weida_nng_respondent_socket_listen_op;

typedef struct weida_nng_respondent_socket_send_op weida_nng_respondent_socket_send_op;

typedef struct weida_nng_socket_options weida_nng_socket_options;

typedef struct weida_nng_sub_socket weida_nng_sub_socket;

typedef struct weida_nng_sub_socket_dial_op weida_nng_sub_socket_dial_op;

typedef struct weida_nng_sub_socket_listen_op weida_nng_sub_socket_listen_op;

typedef struct weida_nng_subscriptions weida_nng_subscriptions;

typedef struct weida_nng_surveyor_ctx weida_nng_surveyor_ctx;

typedef struct weida_nng_surveyor_ctx_send_op weida_nng_surveyor_ctx_send_op;

typedef struct weida_nng_surveyor_socket weida_nng_surveyor_socket;

typedef struct weida_nng_surveyor_socket_dial_op weida_nng_surveyor_socket_dial_op;

typedef struct weida_nng_surveyor_socket_listen_op weida_nng_surveyor_socket_listen_op;

typedef struct weida_nng_surveyor_socket_send_op weida_nng_surveyor_socket_send_op;

typedef struct weida_nng_tls_config weida_nng_tls_config;

typedef struct {
  int64_t fd;
  int16_t events;
  int16_t revents;
} weida_nng_poll_item;

int weida_nng_bus_socket_new(const weida_nng_context *ctx,
                             const weida_nng_socket_options *options,
                             weida_nng_bus_socket **out);

int weida_nng_bus_socket_dial(const weida_nng_bus_socket *h,
                              const char *url,
                              weida_nng_bus_socket_dial_op **out);

int weida_nng_bus_socket_dial_with(const weida_nng_bus_socket *h,
                                   const char *url,
                                   const weida_nng_endpoint_options *options,
                                   weida_nng_bus_socket_dial_op **out);

int weida_nng_bus_socket_dial_op_fd(const weida_nng_bus_socket_dial_op *op, int64_t *out);

int weida_nng_bus_socket_dial_op_wait(const weida_nng_bus_socket_dial_op *op,
                                      int64_t timeout_ms,
                                      weida_nng_dialer **out);

void weida_nng_bus_socket_dial_op_drop(weida_nng_bus_socket_dial_op *op);

int weida_nng_bus_socket_listen(const weida_nng_bus_socket *h,
                                const char *url,
                                weida_nng_bus_socket_listen_op **out);

int weida_nng_bus_socket_listen_with(const weida_nng_bus_socket *h,
                                     const char *url,
                                     const weida_nng_endpoint_options *options,
                                     weida_nng_bus_socket_listen_op **out);

int weida_nng_bus_socket_listen_op_fd(const weida_nng_bus_socket_listen_op *op, int64_t *out);

int weida_nng_bus_socket_listen_op_wait(const weida_nng_bus_socket_listen_op *op,
                                        int64_t timeout_ms,
                                        weida_nng_listener **out);

void weida_nng_bus_socket_listen_op_drop(weida_nng_bus_socket_listen_op *op);

int weida_nng_bus_socket_dial_nonblocking(const weida_nng_bus_socket *h,
                                          const char *url,
                                          weida_nng_dialer **out);

int weida_nng_bus_socket_notify(const weida_nng_bus_socket *h, const weida_nng_pipe_queue *queue);

size_t weida_nng_bus_socket_pipe_count(const weida_nng_bus_socket *h);

int weida_nng_bus_socket_pipe_infos(const weida_nng_bus_socket *h, weida_nng_pipe_infos **out);

int weida_nng_bus_socket_protocol(const weida_nng_bus_socket *h);

int weida_nng_bus_socket_options(const weida_nng_bus_socket *h, weida_nng_socket_options **out);

int weida_nng_bus_socket_close(const weida_nng_bus_socket *h);

void weida_nng_bus_socket_drop(weida_nng_bus_socket *h);

int weida_nng_bus_socket_recv(const weida_nng_bus_socket *h,
                              int64_t timeout_ms,
                              weida_nng_message **out);

int weida_nng_bus_socket_recv_fd(const weida_nng_bus_socket *h, int64_t *out);

int weida_nng_bus_socket_send(const weida_nng_bus_socket *h,
                              const uint8_t *data,
                              size_t len,
                              size_t *out_queued,
                              size_t *out_dropped);

int weida_nng_bus_socket_send_excluding(const weida_nng_bus_socket *h,
                                        uint32_t pipe,
                                        const uint8_t *data,
                                        size_t len,
                                        size_t *out_queued,
                                        size_t *out_dropped);

int weida_nng_bus_socket_rebroadcast(const weida_nng_bus_socket *h,
                                     const weida_nng_message *m,
                                     size_t *out_queued,
                                     size_t *out_dropped);

int weida_nng_bus_ingress_of(const weida_nng_message *m, uint32_t *out);

int weida_nng_context_config_new(weida_nng_context_config **out);

int weida_nng_context_config_set_max_sockets(const weida_nng_context_config *c,
                                             uint64_t max_sockets);

int weida_nng_context_config_set_worker_threads(const weida_nng_context_config *c,
                                                uint64_t worker_threads);

int weida_nng_context_config_set_close_budget_ms(const weida_nng_context_config *c,
                                                 uint64_t close_budget_ms);

void weida_nng_context_config_drop(weida_nng_context_config *c);

int weida_nng_context_owned(uint64_t worker_threads, weida_nng_context **out);

int weida_nng_context_owned_with(const weida_nng_context_config *config, weida_nng_context **out);

size_t weida_nng_context_socket_count(const weida_nng_context *ctx);

int weida_nng_context_is_closed(const weida_nng_context *ctx);

size_t weida_nng_context_max_sockets(const weida_nng_context *ctx);

size_t weida_nng_context_worker_threads(const weida_nng_context *ctx);

uint64_t weida_nng_context_close_budget_us(const weida_nng_context *ctx);

size_t weida_nng_context_max_inproc_name_bytes(const weida_nng_context *ctx);

int weida_nng_context_shutdown(weida_nng_context *ctx, weida_nng_context_shutdown_op **out);

int weida_nng_context_shutdown_op_fd(const weida_nng_context_shutdown_op *op, int64_t *out);

int weida_nng_context_shutdown_op_wait(const weida_nng_context_shutdown_op *op,
                                       int64_t timeout_ms,
                                       size_t *out_outstanding);

void weida_nng_context_shutdown_op_drop(weida_nng_context_shutdown_op *op);

void weida_nng_context_drop(weida_nng_context *ctx);

int weida_nng_endpoint_parse(const char *url, weida_nng_endpoint **out);

const char *weida_nng_endpoint_url(const weida_nng_endpoint *e, size_t *len_out);

int weida_nng_endpoint_transport(const weida_nng_endpoint *e);

const char *weida_nng_endpoint_transport_name(const weida_nng_endpoint *e, size_t *len_out);

int weida_nng_endpoint_host_kind(const weida_nng_endpoint *e);

const char *weida_nng_endpoint_host(const weida_nng_endpoint *e, size_t *len_out);

int weida_nng_endpoint_port(const weida_nng_endpoint *e, uint16_t *out);

const char *weida_nng_endpoint_ipc_path(const weida_nng_endpoint *e, size_t *len_out);

const char *weida_nng_endpoint_inproc_name(const weida_nng_endpoint *e, size_t *len_out);

const char *weida_nng_endpoint_tls_server_name(const weida_nng_endpoint *e, size_t *len_out);

int weida_nng_endpoint_has_wildcard_port(const weida_nng_endpoint *e);

int weida_nng_endpoint_enforces_recv_max_size(const weida_nng_endpoint *e);

void weida_nng_endpoint_drop(weida_nng_endpoint *e);

uint32_t weida_nng_dialer_id(const weida_nng_dialer *d);

const char *weida_nng_dialer_url(const weida_nng_dialer *d, size_t *len_out);

int weida_nng_dialer_endpoint(const weida_nng_dialer *d, weida_nng_endpoint **out);

int weida_nng_dialer_close(const weida_nng_dialer *d);

void weida_nng_dialer_drop(weida_nng_dialer *d);

uint32_t weida_nng_listener_id(const weida_nng_listener *l);

const char *weida_nng_listener_url(const weida_nng_listener *l, size_t *len_out);

int weida_nng_listener_endpoint(const weida_nng_listener *l, weida_nng_endpoint **out);

int weida_nng_listener_close(const weida_nng_listener *l);

void weida_nng_listener_drop(weida_nng_listener *l);

const char *weida_nng_version(void);

const char *weida_nng_strerror(int code);

const char *weida_nng_last_error_message(void);

const char *weida_nng_last_error_condition(void);

int weida_nng_poll(weida_nng_poll_item *items, size_t n, int64_t timeout_ms);

int weida_nng_message_new(weida_nng_message **out);

int weida_nng_message_from_body(const uint8_t *data, size_t len, weida_nng_message **out);

int weida_nng_message_from_parts(const uint8_t *header,
                                 size_t header_len,
                                 const uint8_t *body,
                                 size_t body_len,
                                 weida_nng_message **out);

int weida_nng_message_clone(const weida_nng_message *m, weida_nng_message **out);

const uint8_t *weida_nng_message_header(const weida_nng_message *m, size_t *len_out);

const uint8_t *weida_nng_message_body(const weida_nng_message *m, size_t *len_out);

size_t weida_nng_message_len(const weida_nng_message *m);

int weida_nng_message_is_empty(const weida_nng_message *m);

size_t weida_nng_message_wire_len(const weida_nng_message *m);

int weida_nng_message_append_header_u32(const weida_nng_message *m, uint32_t word);

int weida_nng_message_insert_header_u32(const weida_nng_message *m, uint32_t word);

int weida_nng_message_trim_header_u32(const weida_nng_message *m, uint32_t *out);

int weida_nng_message_chop_header_u32(const weida_nng_message *m, uint32_t *out);

int weida_nng_message_split_header_off_body(const weida_nng_message *m, size_t len);

size_t weida_nng_message_encoded_len(const weida_nng_message *m);

int weida_nng_message_encode(const weida_nng_message *m, uint8_t *buf, size_t cap, size_t *out_len);

int weida_nng_message_equals(const weida_nng_message *a, const weida_nng_message *b);

void weida_nng_message_drop(weida_nng_message *m);

int weida_nng_declared_len(const uint8_t *size_field, uint64_t max_body_bytes, uint64_t *out);

int weida_nng_socket_options_new(weida_nng_socket_options **out);

int weida_nng_socket_options_clone(const weida_nng_socket_options *options,
                                   weida_nng_socket_options **out);

int weida_nng_socket_options_set_recv_max_size(const weida_nng_socket_options *o, uint64_t bytes);

int weida_nng_socket_options_set_send_depth(const weida_nng_socket_options *o, int64_t depth);

int weida_nng_socket_options_set_recv_depth(const weida_nng_socket_options *o, int64_t depth);

int weida_nng_socket_options_set_send_timeout_ms(const weida_nng_socket_options *o,
                                                 int64_t timeout_ms);

int weida_nng_socket_options_set_recv_timeout_ms(const weida_nng_socket_options *o,
                                                 int64_t timeout_ms);

int weida_nng_socket_options_set_reconnect_min_ms(const weida_nng_socket_options *o,
                                                  uint64_t reconnect_min_ms);

int weida_nng_socket_options_set_reconnect_max_ms(const weida_nng_socket_options *o,
                                                  uint64_t reconnect_max_ms);

int weida_nng_socket_options_set_max_pipes(const weida_nng_socket_options *o, uint64_t max_pipes);

int weida_nng_socket_options_set_handshake_timeout_ms(const weida_nng_socket_options *o,
                                                      uint64_t handshake_timeout_ms);

int weida_nng_socket_options_set_max_addresses(const weida_nng_socket_options *o,
                                               uint64_t max_addresses);

int weida_nng_socket_options_set_max_pipes_per_peer(const weida_nng_socket_options *o,
                                                    uint64_t max_pipes_per_peer);

int weida_nng_socket_options_set_max_tls_handshakes(const weida_nng_socket_options *o,
                                                    uint64_t max_tls_handshakes);

int weida_nng_socket_options_set_message_timeout_ms(const weida_nng_socket_options *o,
                                                    int64_t timeout_ms);

int weida_nng_socket_options_set_idle_timeout_ms(const weida_nng_socket_options *o,
                                                 int64_t timeout_ms);

int weida_nng_socket_options_set_sub_prefer_new(const weida_nng_socket_options *o, int prefer_new);

int weida_nng_socket_options_set_resend_time_ms(const weida_nng_socket_options *o,
                                                uint64_t resend_time_ms);

int weida_nng_socket_options_set_max_ttl(const weida_nng_socket_options *o, uint64_t max_ttl);

int weida_nng_socket_options_set_survey_time_ms(const weida_nng_socket_options *o,
                                                uint64_t survey_time_ms);

int weida_nng_socket_options_set_tls(const weida_nng_socket_options *o,
                                     const weida_nng_tls_config *tls);

int weida_nng_socket_options_validate(const weida_nng_socket_options *o);

int weida_nng_socket_options_validate_for(const weida_nng_socket_options *o, int protocol);

uint64_t weida_nng_socket_options_reconnect_delay_us(const weida_nng_socket_options *o,
                                                     uint32_t attempt);

uint64_t weida_nng_socket_options_recv_max_size(const weida_nng_socket_options *o);

int weida_nng_socket_options_send_depth(const weida_nng_socket_options *o, uint64_t *out);

int weida_nng_socket_options_recv_depth(const weida_nng_socket_options *o, uint64_t *out);

int weida_nng_socket_options_send_timeout_us(const weida_nng_socket_options *o, uint64_t *out);

int weida_nng_socket_options_recv_timeout_us(const weida_nng_socket_options *o, uint64_t *out);

uint64_t weida_nng_socket_options_reconnect_min_us(const weida_nng_socket_options *o);

uint64_t weida_nng_socket_options_reconnect_max_us(const weida_nng_socket_options *o);

size_t weida_nng_socket_options_max_pipes(const weida_nng_socket_options *o);

uint64_t weida_nng_socket_options_handshake_timeout_us(const weida_nng_socket_options *o);

size_t weida_nng_socket_options_max_addresses(const weida_nng_socket_options *o);

size_t weida_nng_socket_options_max_pipes_per_peer(const weida_nng_socket_options *o);

size_t weida_nng_socket_options_max_tls_handshakes(const weida_nng_socket_options *o);

int weida_nng_socket_options_message_timeout_us(const weida_nng_socket_options *o, uint64_t *out);

int weida_nng_socket_options_idle_timeout_us(const weida_nng_socket_options *o, uint64_t *out);

int weida_nng_socket_options_sub_prefer_new(const weida_nng_socket_options *o);

uint64_t weida_nng_socket_options_resend_time_us(const weida_nng_socket_options *o);

size_t weida_nng_socket_options_max_ttl(const weida_nng_socket_options *o);

uint64_t weida_nng_socket_options_survey_time_us(const weida_nng_socket_options *o);

int weida_nng_socket_options_tls(const weida_nng_socket_options *o, weida_nng_tls_config **out);

int weida_nng_socket_options_pipe_config(const weida_nng_socket_options *o,
                                         int protocol,
                                         weida_nng_pipe_config **out);

void weida_nng_socket_options_drop(weida_nng_socket_options *o);

int weida_nng_pipe_config_of(int protocol, weida_nng_pipe_config **out);

int weida_nng_pipe_config_receives(int protocol);

int64_t weida_nng_pipe_config_default_send_depth(int protocol);

size_t weida_nng_pipe_config_send_depth(const weida_nng_pipe_config *c);

uint64_t weida_nng_pipe_config_send_max_bytes(const weida_nng_pipe_config *c);

int weida_nng_pipe_config_send_full_action(const weida_nng_pipe_config *c);

size_t weida_nng_pipe_config_recv_depth(const weida_nng_pipe_config *c);

uint64_t weida_nng_pipe_config_recv_max_bytes(const weida_nng_pipe_config *c);

int weida_nng_pipe_config_recv_full_action(const weida_nng_pipe_config *c);

void weida_nng_pipe_config_drop(weida_nng_pipe_config *c);

int weida_nng_endpoint_options_new(weida_nng_endpoint_options **out);

int weida_nng_endpoint_options_with_recv_max_size(uint64_t bytes, weida_nng_endpoint_options **out);

int weida_nng_endpoint_options_set_recv_max_size(const weida_nng_endpoint_options *o,
                                                 int64_t bytes);

int weida_nng_endpoint_options_recv_max_size(const weida_nng_endpoint_options *o, uint64_t *out);

void weida_nng_endpoint_options_drop(weida_nng_endpoint_options *o);

int weida_nng_pair0_socket_new(const weida_nng_context *ctx,
                               const weida_nng_socket_options *options,
                               weida_nng_pair0_socket **out);

int weida_nng_pair0_socket_dial(const weida_nng_pair0_socket *h,
                                const char *url,
                                weida_nng_pair0_socket_dial_op **out);

int weida_nng_pair0_socket_dial_with(const weida_nng_pair0_socket *h,
                                     const char *url,
                                     const weida_nng_endpoint_options *options,
                                     weida_nng_pair0_socket_dial_op **out);

int weida_nng_pair0_socket_dial_op_fd(const weida_nng_pair0_socket_dial_op *op, int64_t *out);

int weida_nng_pair0_socket_dial_op_wait(const weida_nng_pair0_socket_dial_op *op,
                                        int64_t timeout_ms,
                                        weida_nng_dialer **out);

void weida_nng_pair0_socket_dial_op_drop(weida_nng_pair0_socket_dial_op *op);

int weida_nng_pair0_socket_listen(const weida_nng_pair0_socket *h,
                                  const char *url,
                                  weida_nng_pair0_socket_listen_op **out);

int weida_nng_pair0_socket_listen_with(const weida_nng_pair0_socket *h,
                                       const char *url,
                                       const weida_nng_endpoint_options *options,
                                       weida_nng_pair0_socket_listen_op **out);

int weida_nng_pair0_socket_listen_op_fd(const weida_nng_pair0_socket_listen_op *op, int64_t *out);

int weida_nng_pair0_socket_listen_op_wait(const weida_nng_pair0_socket_listen_op *op,
                                          int64_t timeout_ms,
                                          weida_nng_listener **out);

void weida_nng_pair0_socket_listen_op_drop(weida_nng_pair0_socket_listen_op *op);

int weida_nng_pair0_socket_dial_nonblocking(const weida_nng_pair0_socket *h,
                                            const char *url,
                                            weida_nng_dialer **out);

int weida_nng_pair0_socket_notify(const weida_nng_pair0_socket *h,
                                  const weida_nng_pipe_queue *queue);

size_t weida_nng_pair0_socket_pipe_count(const weida_nng_pair0_socket *h);

int weida_nng_pair0_socket_pipe_infos(const weida_nng_pair0_socket *h, weida_nng_pipe_infos **out);

int weida_nng_pair0_socket_protocol(const weida_nng_pair0_socket *h);

int weida_nng_pair0_socket_options(const weida_nng_pair0_socket *h, weida_nng_socket_options **out);

int weida_nng_pair0_socket_close(const weida_nng_pair0_socket *h);

void weida_nng_pair0_socket_drop(weida_nng_pair0_socket *h);

int weida_nng_pair0_socket_recv(const weida_nng_pair0_socket *h,
                                int64_t timeout_ms,
                                weida_nng_message **out);

int weida_nng_pair0_socket_recv_fd(const weida_nng_pair0_socket *h, int64_t *out);

int weida_nng_pair0_socket_send(const weida_nng_pair0_socket *h,
                                const uint8_t *data,
                                size_t len,
                                weida_nng_pair0_socket_send_op **out);

int weida_nng_pair0_socket_send_op_fd(const weida_nng_pair0_socket_send_op *op, int64_t *out);

int weida_nng_pair0_socket_send_op_wait(const weida_nng_pair0_socket_send_op *op,
                                        int64_t timeout_ms);

void weida_nng_pair0_socket_send_op_drop(weida_nng_pair0_socket_send_op *op);

int weida_nng_pair0_socket_try_send(const weida_nng_pair0_socket *h,
                                    const uint8_t *data,
                                    size_t len);

int weida_nng_pair1_socket_new(const weida_nng_context *ctx,
                               const weida_nng_socket_options *options,
                               weida_nng_pair1_socket **out);

int weida_nng_pair1_socket_dial(const weida_nng_pair1_socket *h,
                                const char *url,
                                weida_nng_pair1_socket_dial_op **out);

int weida_nng_pair1_socket_dial_with(const weida_nng_pair1_socket *h,
                                     const char *url,
                                     const weida_nng_endpoint_options *options,
                                     weida_nng_pair1_socket_dial_op **out);

int weida_nng_pair1_socket_dial_op_fd(const weida_nng_pair1_socket_dial_op *op, int64_t *out);

int weida_nng_pair1_socket_dial_op_wait(const weida_nng_pair1_socket_dial_op *op,
                                        int64_t timeout_ms,
                                        weida_nng_dialer **out);

void weida_nng_pair1_socket_dial_op_drop(weida_nng_pair1_socket_dial_op *op);

int weida_nng_pair1_socket_listen(const weida_nng_pair1_socket *h,
                                  const char *url,
                                  weida_nng_pair1_socket_listen_op **out);

int weida_nng_pair1_socket_listen_with(const weida_nng_pair1_socket *h,
                                       const char *url,
                                       const weida_nng_endpoint_options *options,
                                       weida_nng_pair1_socket_listen_op **out);

int weida_nng_pair1_socket_listen_op_fd(const weida_nng_pair1_socket_listen_op *op, int64_t *out);

int weida_nng_pair1_socket_listen_op_wait(const weida_nng_pair1_socket_listen_op *op,
                                          int64_t timeout_ms,
                                          weida_nng_listener **out);

void weida_nng_pair1_socket_listen_op_drop(weida_nng_pair1_socket_listen_op *op);

int weida_nng_pair1_socket_dial_nonblocking(const weida_nng_pair1_socket *h,
                                            const char *url,
                                            weida_nng_dialer **out);

int weida_nng_pair1_socket_notify(const weida_nng_pair1_socket *h,
                                  const weida_nng_pipe_queue *queue);

size_t weida_nng_pair1_socket_pipe_count(const weida_nng_pair1_socket *h);

int weida_nng_pair1_socket_pipe_infos(const weida_nng_pair1_socket *h, weida_nng_pipe_infos **out);

int weida_nng_pair1_socket_protocol(const weida_nng_pair1_socket *h);

int weida_nng_pair1_socket_options(const weida_nng_pair1_socket *h, weida_nng_socket_options **out);

int weida_nng_pair1_socket_close(const weida_nng_pair1_socket *h);

void weida_nng_pair1_socket_drop(weida_nng_pair1_socket *h);

int weida_nng_pair1_socket_recv(const weida_nng_pair1_socket *h,
                                int64_t timeout_ms,
                                weida_nng_message **out);

int weida_nng_pair1_socket_recv_fd(const weida_nng_pair1_socket *h, int64_t *out);

int weida_nng_pair1_socket_send(const weida_nng_pair1_socket *h,
                                const uint8_t *data,
                                size_t len,
                                weida_nng_pair1_socket_send_op **out);

int weida_nng_pair1_socket_send_op_fd(const weida_nng_pair1_socket_send_op *op, int64_t *out);

int weida_nng_pair1_socket_send_op_wait(const weida_nng_pair1_socket_send_op *op,
                                        int64_t timeout_ms);

void weida_nng_pair1_socket_send_op_drop(weida_nng_pair1_socket_send_op *op);

int weida_nng_pair1_socket_try_send(const weida_nng_pair1_socket *h,
                                    const uint8_t *data,
                                    size_t len);

uint64_t weida_nng_pair1_socket_dropped_over_ttl(const weida_nng_pair1_socket *h);

size_t weida_nng_pair1_socket_max_ttl(const weida_nng_pair1_socket *h);

uint32_t weida_nng_pipe_info_id(const weida_nng_pipe_info *p);

int weida_nng_pipe_info_role(const weida_nng_pipe_info *p);

int weida_nng_pipe_info_peer(const weida_nng_pipe_info *p, int *out);

int weida_nng_pipe_info_endpoint(const weida_nng_pipe_info *p, weida_nng_endpoint **out);

const char *weida_nng_pipe_info_local_addr(const weida_nng_pipe_info *p, size_t *len_out);

const char *weida_nng_pipe_info_remote_addr(const weida_nng_pipe_info *p, size_t *len_out);

int weida_nng_pipe_info_credentials(const weida_nng_pipe_info *p,
                                    uint32_t *out_uid,
                                    uint32_t *out_gid);

int weida_nng_pipe_info_credentials_pid(const weida_nng_pipe_info *p, uint32_t *out);

int weida_nng_pipe_info_tls_verified(const weida_nng_pipe_info *p, int *out_verified);

const char *weida_nng_pipe_info_tls_common_name(const weida_nng_pipe_info *p, size_t *len_out);

size_t weida_nng_pipe_info_tls_alt_name_count(const weida_nng_pipe_info *p);

const char *weida_nng_pipe_info_tls_alt_name(const weida_nng_pipe_info *p,
                                             size_t i,
                                             size_t *len_out);

void weida_nng_pipe_info_drop(weida_nng_pipe_info *p);

size_t weida_nng_pipe_infos_len(const weida_nng_pipe_infos *l);

int weida_nng_pipe_infos_at(const weida_nng_pipe_infos *l, size_t i, weida_nng_pipe_info **out);

void weida_nng_pipe_infos_drop(weida_nng_pipe_infos *l);

int weida_nng_pipe_queue_new(uint64_t bound_ms, weida_nng_pipe_queue **out);

int weida_nng_pipe_queue_set_bound_ms(const weida_nng_pipe_queue *q, uint64_t ms);

int weida_nng_pipe_queue_fd(const weida_nng_pipe_queue *q, int64_t *out);

int weida_nng_pipe_queue_recv(const weida_nng_pipe_queue *q,
                              int64_t timeout_ms,
                              weida_nng_pipe_event **out);

uint64_t weida_nng_pipe_queue_dropped(const weida_nng_pipe_queue *q);

void weida_nng_pipe_queue_drop(weida_nng_pipe_queue *q);

int weida_nng_pipe_event_kind(const weida_nng_pipe_event *e);

int weida_nng_pipe_event_info(const weida_nng_pipe_event *e, weida_nng_pipe_info **out);

int weida_nng_pipe_event_accept(const weida_nng_pipe_event *e);

int weida_nng_pipe_event_reject(const weida_nng_pipe_event *e, const char *cause);

void weida_nng_pipe_event_drop(weida_nng_pipe_event *e);

int weida_nng_push_socket_new(const weida_nng_context *ctx,
                              const weida_nng_socket_options *options,
                              weida_nng_push_socket **out);

int weida_nng_push_socket_dial(const weida_nng_push_socket *h,
                               const char *url,
                               weida_nng_push_socket_dial_op **out);

int weida_nng_push_socket_dial_with(const weida_nng_push_socket *h,
                                    const char *url,
                                    const weida_nng_endpoint_options *options,
                                    weida_nng_push_socket_dial_op **out);

int weida_nng_push_socket_dial_op_fd(const weida_nng_push_socket_dial_op *op, int64_t *out);

int weida_nng_push_socket_dial_op_wait(const weida_nng_push_socket_dial_op *op,
                                       int64_t timeout_ms,
                                       weida_nng_dialer **out);

void weida_nng_push_socket_dial_op_drop(weida_nng_push_socket_dial_op *op);

int weida_nng_push_socket_listen(const weida_nng_push_socket *h,
                                 const char *url,
                                 weida_nng_push_socket_listen_op **out);

int weida_nng_push_socket_listen_with(const weida_nng_push_socket *h,
                                      const char *url,
                                      const weida_nng_endpoint_options *options,
                                      weida_nng_push_socket_listen_op **out);

int weida_nng_push_socket_listen_op_fd(const weida_nng_push_socket_listen_op *op, int64_t *out);

int weida_nng_push_socket_listen_op_wait(const weida_nng_push_socket_listen_op *op,
                                         int64_t timeout_ms,
                                         weida_nng_listener **out);

void weida_nng_push_socket_listen_op_drop(weida_nng_push_socket_listen_op *op);

int weida_nng_push_socket_dial_nonblocking(const weida_nng_push_socket *h,
                                           const char *url,
                                           weida_nng_dialer **out);

int weida_nng_push_socket_notify(const weida_nng_push_socket *h, const weida_nng_pipe_queue *queue);

size_t weida_nng_push_socket_pipe_count(const weida_nng_push_socket *h);

int weida_nng_push_socket_pipe_infos(const weida_nng_push_socket *h, weida_nng_pipe_infos **out);

int weida_nng_push_socket_protocol(const weida_nng_push_socket *h);

int weida_nng_push_socket_options(const weida_nng_push_socket *h, weida_nng_socket_options **out);

int weida_nng_push_socket_close(const weida_nng_push_socket *h);

void weida_nng_push_socket_drop(weida_nng_push_socket *h);

int weida_nng_push_socket_send(const weida_nng_push_socket *h,
                               const uint8_t *data,
                               size_t len,
                               weida_nng_push_socket_send_op **out);

int weida_nng_push_socket_send_op_fd(const weida_nng_push_socket_send_op *op, int64_t *out);

int weida_nng_push_socket_send_op_wait(const weida_nng_push_socket_send_op *op, int64_t timeout_ms);

void weida_nng_push_socket_send_op_drop(weida_nng_push_socket_send_op *op);

int weida_nng_push_socket_try_send(const weida_nng_push_socket *h, const uint8_t *data, size_t len);

int weida_nng_pull_socket_new(const weida_nng_context *ctx,
                              const weida_nng_socket_options *options,
                              weida_nng_pull_socket **out);

int weida_nng_pull_socket_dial(const weida_nng_pull_socket *h,
                               const char *url,
                               weida_nng_pull_socket_dial_op **out);

int weida_nng_pull_socket_dial_with(const weida_nng_pull_socket *h,
                                    const char *url,
                                    const weida_nng_endpoint_options *options,
                                    weida_nng_pull_socket_dial_op **out);

int weida_nng_pull_socket_dial_op_fd(const weida_nng_pull_socket_dial_op *op, int64_t *out);

int weida_nng_pull_socket_dial_op_wait(const weida_nng_pull_socket_dial_op *op,
                                       int64_t timeout_ms,
                                       weida_nng_dialer **out);

void weida_nng_pull_socket_dial_op_drop(weida_nng_pull_socket_dial_op *op);

int weida_nng_pull_socket_listen(const weida_nng_pull_socket *h,
                                 const char *url,
                                 weida_nng_pull_socket_listen_op **out);

int weida_nng_pull_socket_listen_with(const weida_nng_pull_socket *h,
                                      const char *url,
                                      const weida_nng_endpoint_options *options,
                                      weida_nng_pull_socket_listen_op **out);

int weida_nng_pull_socket_listen_op_fd(const weida_nng_pull_socket_listen_op *op, int64_t *out);

int weida_nng_pull_socket_listen_op_wait(const weida_nng_pull_socket_listen_op *op,
                                         int64_t timeout_ms,
                                         weida_nng_listener **out);

void weida_nng_pull_socket_listen_op_drop(weida_nng_pull_socket_listen_op *op);

int weida_nng_pull_socket_dial_nonblocking(const weida_nng_pull_socket *h,
                                           const char *url,
                                           weida_nng_dialer **out);

int weida_nng_pull_socket_notify(const weida_nng_pull_socket *h, const weida_nng_pipe_queue *queue);

size_t weida_nng_pull_socket_pipe_count(const weida_nng_pull_socket *h);

int weida_nng_pull_socket_pipe_infos(const weida_nng_pull_socket *h, weida_nng_pipe_infos **out);

int weida_nng_pull_socket_protocol(const weida_nng_pull_socket *h);

int weida_nng_pull_socket_options(const weida_nng_pull_socket *h, weida_nng_socket_options **out);

int weida_nng_pull_socket_close(const weida_nng_pull_socket *h);

void weida_nng_pull_socket_drop(weida_nng_pull_socket *h);

int weida_nng_pull_socket_recv(const weida_nng_pull_socket *h,
                               int64_t timeout_ms,
                               weida_nng_message **out);

int weida_nng_pull_socket_recv_fd(const weida_nng_pull_socket *h, int64_t *out);

size_t weida_nng_protocol_count(void);

int weida_nng_protocol_at(size_t i);

const char *weida_nng_protocol_name(int protocol, size_t *len_out);

int weida_nng_protocol_wire_id(int protocol);

int weida_nng_protocol_peer(int protocol);

int weida_nng_protocol_can_send(int protocol);

int weida_nng_protocol_can_recv(int protocol);

int weida_nng_protocol_has_contexts(int protocol);

int weida_nng_protocol_has_buffers(int protocol);

int weida_nng_protocol_full_when_sending(int protocol);

int weida_nng_protocol_full_when_receiving(int protocol);

int weida_nng_protocol_require_contexts(int protocol);

int weida_nng_protocol_require_buffers(int protocol, const char *option);

int weida_nng_protocol_require_direction(int protocol,
                                         const char *option,
                                         int has,
                                         const char *direction);

const char *weida_nng_polyamorous_absent(size_t *len_out);

size_t weida_nng_option_count(void);

const char *weida_nng_option_name(size_t i, size_t *len_out);

int weida_nng_option_scope(size_t i);

int weida_nng_option_is_honoured(size_t i);

const char *weida_nng_option_honoured_by(size_t i, size_t *len_out);

int weida_nng_option_refusal(size_t i);

const char *weida_nng_option_note(size_t i, size_t *len_out);

const char *weida_nng_refusal_reason(int refusal, size_t *len_out);

int weida_nng_option_check(size_t i);

int weida_nng_option_lookup(const char *name, size_t *out_index);

int weida_nng_option_require_honoured(const char *name);

int weida_nng_pub_socket_new(const weida_nng_context *ctx,
                             const weida_nng_socket_options *options,
                             weida_nng_pub_socket **out);

int weida_nng_pub_socket_dial(const weida_nng_pub_socket *h,
                              const char *url,
                              weida_nng_pub_socket_dial_op **out);

int weida_nng_pub_socket_dial_with(const weida_nng_pub_socket *h,
                                   const char *url,
                                   const weida_nng_endpoint_options *options,
                                   weida_nng_pub_socket_dial_op **out);

int weida_nng_pub_socket_dial_op_fd(const weida_nng_pub_socket_dial_op *op, int64_t *out);

int weida_nng_pub_socket_dial_op_wait(const weida_nng_pub_socket_dial_op *op,
                                      int64_t timeout_ms,
                                      weida_nng_dialer **out);

void weida_nng_pub_socket_dial_op_drop(weida_nng_pub_socket_dial_op *op);

int weida_nng_pub_socket_listen(const weida_nng_pub_socket *h,
                                const char *url,
                                weida_nng_pub_socket_listen_op **out);

int weida_nng_pub_socket_listen_with(const weida_nng_pub_socket *h,
                                     const char *url,
                                     const weida_nng_endpoint_options *options,
                                     weida_nng_pub_socket_listen_op **out);

int weida_nng_pub_socket_listen_op_fd(const weida_nng_pub_socket_listen_op *op, int64_t *out);

int weida_nng_pub_socket_listen_op_wait(const weida_nng_pub_socket_listen_op *op,
                                        int64_t timeout_ms,
                                        weida_nng_listener **out);

void weida_nng_pub_socket_listen_op_drop(weida_nng_pub_socket_listen_op *op);

int weida_nng_pub_socket_dial_nonblocking(const weida_nng_pub_socket *h,
                                          const char *url,
                                          weida_nng_dialer **out);

int weida_nng_pub_socket_notify(const weida_nng_pub_socket *h, const weida_nng_pipe_queue *queue);

size_t weida_nng_pub_socket_pipe_count(const weida_nng_pub_socket *h);

int weida_nng_pub_socket_pipe_infos(const weida_nng_pub_socket *h, weida_nng_pipe_infos **out);

int weida_nng_pub_socket_protocol(const weida_nng_pub_socket *h);

int weida_nng_pub_socket_options(const weida_nng_pub_socket *h, weida_nng_socket_options **out);

int weida_nng_pub_socket_close(const weida_nng_pub_socket *h);

void weida_nng_pub_socket_drop(weida_nng_pub_socket *h);

int weida_nng_pub_socket_send(const weida_nng_pub_socket *h,
                              const uint8_t *data,
                              size_t len,
                              size_t *out_queued,
                              size_t *out_dropped);

int weida_nng_sub_socket_new(const weida_nng_context *ctx,
                             const weida_nng_socket_options *options,
                             weida_nng_sub_socket **out);

int weida_nng_sub_socket_dial(const weida_nng_sub_socket *h,
                              const char *url,
                              weida_nng_sub_socket_dial_op **out);

int weida_nng_sub_socket_dial_with(const weida_nng_sub_socket *h,
                                   const char *url,
                                   const weida_nng_endpoint_options *options,
                                   weida_nng_sub_socket_dial_op **out);

int weida_nng_sub_socket_dial_op_fd(const weida_nng_sub_socket_dial_op *op, int64_t *out);

int weida_nng_sub_socket_dial_op_wait(const weida_nng_sub_socket_dial_op *op,
                                      int64_t timeout_ms,
                                      weida_nng_dialer **out);

void weida_nng_sub_socket_dial_op_drop(weida_nng_sub_socket_dial_op *op);

int weida_nng_sub_socket_listen(const weida_nng_sub_socket *h,
                                const char *url,
                                weida_nng_sub_socket_listen_op **out);

int weida_nng_sub_socket_listen_with(const weida_nng_sub_socket *h,
                                     const char *url,
                                     const weida_nng_endpoint_options *options,
                                     weida_nng_sub_socket_listen_op **out);

int weida_nng_sub_socket_listen_op_fd(const weida_nng_sub_socket_listen_op *op, int64_t *out);

int weida_nng_sub_socket_listen_op_wait(const weida_nng_sub_socket_listen_op *op,
                                        int64_t timeout_ms,
                                        weida_nng_listener **out);

void weida_nng_sub_socket_listen_op_drop(weida_nng_sub_socket_listen_op *op);

int weida_nng_sub_socket_dial_nonblocking(const weida_nng_sub_socket *h,
                                          const char *url,
                                          weida_nng_dialer **out);

int weida_nng_sub_socket_notify(const weida_nng_sub_socket *h, const weida_nng_pipe_queue *queue);

size_t weida_nng_sub_socket_pipe_count(const weida_nng_sub_socket *h);

int weida_nng_sub_socket_pipe_infos(const weida_nng_sub_socket *h, weida_nng_pipe_infos **out);

int weida_nng_sub_socket_protocol(const weida_nng_sub_socket *h);

int weida_nng_sub_socket_options(const weida_nng_sub_socket *h, weida_nng_socket_options **out);

int weida_nng_sub_socket_close(const weida_nng_sub_socket *h);

void weida_nng_sub_socket_drop(weida_nng_sub_socket *h);

int weida_nng_sub_socket_recv(const weida_nng_sub_socket *h,
                              int64_t timeout_ms,
                              weida_nng_message **out);

int weida_nng_sub_socket_recv_fd(const weida_nng_sub_socket *h, int64_t *out);

int weida_nng_sub_socket_subscribe(const weida_nng_sub_socket *h,
                                   const uint8_t *prefix,
                                   size_t len);

int weida_nng_sub_socket_unsubscribe(const weida_nng_sub_socket *h,
                                     const uint8_t *prefix,
                                     size_t len);

int weida_nng_sub_socket_subscriptions(const weida_nng_sub_socket *h,
                                       weida_nng_subscriptions **out);

uint64_t weida_nng_sub_socket_discarded(const weida_nng_sub_socket *h);

size_t weida_nng_subscriptions_len(const weida_nng_subscriptions *l);

const uint8_t *weida_nng_subscriptions_at(const weida_nng_subscriptions *l,
                                          size_t i,
                                          size_t *len_out);

void weida_nng_subscriptions_drop(weida_nng_subscriptions *l);

int weida_nng_raw_socket_open(const weida_nng_context *ctx,
                              int protocol,
                              const weida_nng_socket_options *options,
                              weida_nng_raw_socket **out);

int weida_nng_raw_socket_dial(const weida_nng_raw_socket *h,
                              const char *url,
                              weida_nng_raw_socket_dial_op **out);

int weida_nng_raw_socket_dial_with(const weida_nng_raw_socket *h,
                                   const char *url,
                                   const weida_nng_endpoint_options *options,
                                   weida_nng_raw_socket_dial_op **out);

int weida_nng_raw_socket_dial_op_fd(const weida_nng_raw_socket_dial_op *op, int64_t *out);

int weida_nng_raw_socket_dial_op_wait(const weida_nng_raw_socket_dial_op *op,
                                      int64_t timeout_ms,
                                      weida_nng_dialer **out);

void weida_nng_raw_socket_dial_op_drop(weida_nng_raw_socket_dial_op *op);

int weida_nng_raw_socket_listen(const weida_nng_raw_socket *h,
                                const char *url,
                                weida_nng_raw_socket_listen_op **out);

int weida_nng_raw_socket_listen_with(const weida_nng_raw_socket *h,
                                     const char *url,
                                     const weida_nng_endpoint_options *options,
                                     weida_nng_raw_socket_listen_op **out);

int weida_nng_raw_socket_listen_op_fd(const weida_nng_raw_socket_listen_op *op, int64_t *out);

int weida_nng_raw_socket_listen_op_wait(const weida_nng_raw_socket_listen_op *op,
                                        int64_t timeout_ms,
                                        weida_nng_listener **out);

void weida_nng_raw_socket_listen_op_drop(weida_nng_raw_socket_listen_op *op);

int weida_nng_raw_socket_dial_nonblocking(const weida_nng_raw_socket *h,
                                          const char *url,
                                          weida_nng_dialer **out);

int weida_nng_raw_socket_notify(const weida_nng_raw_socket *h, const weida_nng_pipe_queue *queue);

size_t weida_nng_raw_socket_pipe_count(const weida_nng_raw_socket *h);

int weida_nng_raw_socket_pipe_infos(const weida_nng_raw_socket *h, weida_nng_pipe_infos **out);

int weida_nng_raw_socket_protocol(const weida_nng_raw_socket *h);

int weida_nng_raw_socket_options(const weida_nng_raw_socket *h, weida_nng_socket_options **out);

int weida_nng_raw_socket_close(const weida_nng_raw_socket *h);

void weida_nng_raw_socket_drop(weida_nng_raw_socket *h);

int weida_nng_raw_socket_recv(const weida_nng_raw_socket *h,
                              int64_t timeout_ms,
                              uint32_t *out_pipe,
                              weida_nng_message **out);

int weida_nng_raw_socket_recv_fd(const weida_nng_raw_socket *h, int64_t *out);

int weida_nng_raw_socket_send(const weida_nng_raw_socket *h,
                              const weida_nng_message *m,
                              weida_nng_raw_socket_send_op **out);

int weida_nng_raw_socket_send_op_fd(const weida_nng_raw_socket_send_op *op, int64_t *out);

int weida_nng_raw_socket_send_op_wait(const weida_nng_raw_socket_send_op *op,
                                      int64_t timeout_ms,
                                      uint32_t *out_pipe);

void weida_nng_raw_socket_send_op_drop(weida_nng_raw_socket_send_op *op);

int weida_nng_raw_socket_send_to(const weida_nng_raw_socket *h,
                                 uint32_t pipe,
                                 const weida_nng_message *m,
                                 weida_nng_raw_socket_send_to_op **out);

int weida_nng_raw_socket_send_to_op_fd(const weida_nng_raw_socket_send_to_op *op, int64_t *out);

int weida_nng_raw_socket_send_to_op_wait(const weida_nng_raw_socket_send_to_op *op,
                                         int64_t timeout_ms);

void weida_nng_raw_socket_send_to_op_drop(weida_nng_raw_socket_send_to_op *op);

int weida_nng_raw_socket_send_to_all(const weida_nng_raw_socket *h,
                                     const weida_nng_message *m,
                                     size_t *out_queued,
                                     size_t *out_dropped);

int weida_nng_raw_socket_send_to_all_excluding(const weida_nng_raw_socket *h,
                                               uint32_t pipe,
                                               const weida_nng_message *m,
                                               size_t *out_queued,
                                               size_t *out_dropped);

int weida_nng_device(const weida_nng_raw_socket *first,
                     const weida_nng_raw_socket *second,
                     weida_nng_device_op **out);

int weida_nng_device_op_fd(const weida_nng_device_op *op, int64_t *out);

int weida_nng_device_op_wait(const weida_nng_device_op *op,
                             int64_t timeout_ms,
                             uint64_t *out_forwarded,
                             uint64_t *out_dropped);

void weida_nng_device_op_drop(weida_nng_device_op *op);

int weida_nng_req_socket_new(const weida_nng_context *ctx,
                             const weida_nng_socket_options *options,
                             weida_nng_req_socket **out);

int weida_nng_req_socket_dial(const weida_nng_req_socket *h,
                              const char *url,
                              weida_nng_req_socket_dial_op **out);

int weida_nng_req_socket_dial_with(const weida_nng_req_socket *h,
                                   const char *url,
                                   const weida_nng_endpoint_options *options,
                                   weida_nng_req_socket_dial_op **out);

int weida_nng_req_socket_dial_op_fd(const weida_nng_req_socket_dial_op *op, int64_t *out);

int weida_nng_req_socket_dial_op_wait(const weida_nng_req_socket_dial_op *op,
                                      int64_t timeout_ms,
                                      weida_nng_dialer **out);

void weida_nng_req_socket_dial_op_drop(weida_nng_req_socket_dial_op *op);

int weida_nng_req_socket_listen(const weida_nng_req_socket *h,
                                const char *url,
                                weida_nng_req_socket_listen_op **out);

int weida_nng_req_socket_listen_with(const weida_nng_req_socket *h,
                                     const char *url,
                                     const weida_nng_endpoint_options *options,
                                     weida_nng_req_socket_listen_op **out);

int weida_nng_req_socket_listen_op_fd(const weida_nng_req_socket_listen_op *op, int64_t *out);

int weida_nng_req_socket_listen_op_wait(const weida_nng_req_socket_listen_op *op,
                                        int64_t timeout_ms,
                                        weida_nng_listener **out);

void weida_nng_req_socket_listen_op_drop(weida_nng_req_socket_listen_op *op);

int weida_nng_req_socket_dial_nonblocking(const weida_nng_req_socket *h,
                                          const char *url,
                                          weida_nng_dialer **out);

int weida_nng_req_socket_notify(const weida_nng_req_socket *h, const weida_nng_pipe_queue *queue);

size_t weida_nng_req_socket_pipe_count(const weida_nng_req_socket *h);

int weida_nng_req_socket_pipe_infos(const weida_nng_req_socket *h, weida_nng_pipe_infos **out);

int weida_nng_req_socket_protocol(const weida_nng_req_socket *h);

int weida_nng_req_socket_options(const weida_nng_req_socket *h, weida_nng_socket_options **out);

int weida_nng_req_socket_close(const weida_nng_req_socket *h);

void weida_nng_req_socket_drop(weida_nng_req_socket *h);

int weida_nng_req_socket_recv(const weida_nng_req_socket *h,
                              int64_t timeout_ms,
                              weida_nng_message **out);

int weida_nng_req_socket_recv_fd(const weida_nng_req_socket *h, int64_t *out);

int weida_nng_req_socket_send(const weida_nng_req_socket *h,
                              const uint8_t *data,
                              size_t len,
                              weida_nng_req_socket_send_op **out);

int weida_nng_req_socket_send_op_fd(const weida_nng_req_socket_send_op *op, int64_t *out);

int weida_nng_req_socket_send_op_wait(const weida_nng_req_socket_send_op *op, int64_t timeout_ms);

void weida_nng_req_socket_send_op_drop(weida_nng_req_socket_send_op *op);

int weida_nng_req_socket_context(const weida_nng_req_socket *h, weida_nng_req_ctx **out);

int weida_nng_req_socket_implicit_context(const weida_nng_req_socket *h, weida_nng_req_ctx **out);

uint64_t weida_nng_req_socket_resend_time_us(const weida_nng_req_socket *h);

uint64_t weida_nng_req_ctx_id(const weida_nng_req_ctx *c);

int weida_nng_req_ctx_send(const weida_nng_req_ctx *c,
                           const uint8_t *data,
                           size_t len,
                           weida_nng_req_ctx_send_op **out);

int weida_nng_req_ctx_send_op_fd(const weida_nng_req_ctx_send_op *op, int64_t *out);

int weida_nng_req_ctx_send_op_wait(const weida_nng_req_ctx_send_op *op, int64_t timeout_ms);

void weida_nng_req_ctx_send_op_drop(weida_nng_req_ctx_send_op *op);

int weida_nng_req_ctx_recv(const weida_nng_req_ctx *c, int64_t timeout_ms, weida_nng_message **out);

int weida_nng_req_ctx_recv_fd(const weida_nng_req_ctx *c, int64_t *out);

void weida_nng_req_ctx_drop(weida_nng_req_ctx *c);

int weida_nng_rep_socket_new(const weida_nng_context *ctx,
                             const weida_nng_socket_options *options,
                             weida_nng_rep_socket **out);

int weida_nng_rep_socket_dial(const weida_nng_rep_socket *h,
                              const char *url,
                              weida_nng_rep_socket_dial_op **out);

int weida_nng_rep_socket_dial_with(const weida_nng_rep_socket *h,
                                   const char *url,
                                   const weida_nng_endpoint_options *options,
                                   weida_nng_rep_socket_dial_op **out);

int weida_nng_rep_socket_dial_op_fd(const weida_nng_rep_socket_dial_op *op, int64_t *out);

int weida_nng_rep_socket_dial_op_wait(const weida_nng_rep_socket_dial_op *op,
                                      int64_t timeout_ms,
                                      weida_nng_dialer **out);

void weida_nng_rep_socket_dial_op_drop(weida_nng_rep_socket_dial_op *op);

int weida_nng_rep_socket_listen(const weida_nng_rep_socket *h,
                                const char *url,
                                weida_nng_rep_socket_listen_op **out);

int weida_nng_rep_socket_listen_with(const weida_nng_rep_socket *h,
                                     const char *url,
                                     const weida_nng_endpoint_options *options,
                                     weida_nng_rep_socket_listen_op **out);

int weida_nng_rep_socket_listen_op_fd(const weida_nng_rep_socket_listen_op *op, int64_t *out);

int weida_nng_rep_socket_listen_op_wait(const weida_nng_rep_socket_listen_op *op,
                                        int64_t timeout_ms,
                                        weida_nng_listener **out);

void weida_nng_rep_socket_listen_op_drop(weida_nng_rep_socket_listen_op *op);

int weida_nng_rep_socket_dial_nonblocking(const weida_nng_rep_socket *h,
                                          const char *url,
                                          weida_nng_dialer **out);

int weida_nng_rep_socket_notify(const weida_nng_rep_socket *h, const weida_nng_pipe_queue *queue);

size_t weida_nng_rep_socket_pipe_count(const weida_nng_rep_socket *h);

int weida_nng_rep_socket_pipe_infos(const weida_nng_rep_socket *h, weida_nng_pipe_infos **out);

int weida_nng_rep_socket_protocol(const weida_nng_rep_socket *h);

int weida_nng_rep_socket_options(const weida_nng_rep_socket *h, weida_nng_socket_options **out);

int weida_nng_rep_socket_close(const weida_nng_rep_socket *h);

void weida_nng_rep_socket_drop(weida_nng_rep_socket *h);

int weida_nng_rep_socket_recv(const weida_nng_rep_socket *h,
                              int64_t timeout_ms,
                              weida_nng_message **out);

int weida_nng_rep_socket_recv_fd(const weida_nng_rep_socket *h, int64_t *out);

int weida_nng_rep_socket_send(const weida_nng_rep_socket *h,
                              const uint8_t *data,
                              size_t len,
                              weida_nng_rep_socket_send_op **out);

int weida_nng_rep_socket_send_op_fd(const weida_nng_rep_socket_send_op *op, int64_t *out);

int weida_nng_rep_socket_send_op_wait(const weida_nng_rep_socket_send_op *op, int64_t timeout_ms);

void weida_nng_rep_socket_send_op_drop(weida_nng_rep_socket_send_op *op);

int weida_nng_rep_socket_context(const weida_nng_rep_socket *h, weida_nng_rep_ctx **out);

int weida_nng_rep_socket_implicit_context(const weida_nng_rep_socket *h, weida_nng_rep_ctx **out);

uint64_t weida_nng_rep_socket_dropped(const weida_nng_rep_socket *h);

uint64_t weida_nng_rep_ctx_id(const weida_nng_rep_ctx *c);

int weida_nng_rep_ctx_send(const weida_nng_rep_ctx *c,
                           const uint8_t *data,
                           size_t len,
                           weida_nng_rep_ctx_send_op **out);

int weida_nng_rep_ctx_send_op_fd(const weida_nng_rep_ctx_send_op *op, int64_t *out);

int weida_nng_rep_ctx_send_op_wait(const weida_nng_rep_ctx_send_op *op, int64_t timeout_ms);

void weida_nng_rep_ctx_send_op_drop(weida_nng_rep_ctx_send_op *op);

int weida_nng_rep_ctx_recv(const weida_nng_rep_ctx *c, int64_t timeout_ms, weida_nng_message **out);

int weida_nng_rep_ctx_recv_fd(const weida_nng_rep_ctx *c, int64_t *out);

void weida_nng_rep_ctx_drop(weida_nng_rep_ctx *c);

int weida_nng_surveyor_socket_new(const weida_nng_context *ctx,
                                  const weida_nng_socket_options *options,
                                  weida_nng_surveyor_socket **out);

int weida_nng_surveyor_socket_dial(const weida_nng_surveyor_socket *h,
                                   const char *url,
                                   weida_nng_surveyor_socket_dial_op **out);

int weida_nng_surveyor_socket_dial_with(const weida_nng_surveyor_socket *h,
                                        const char *url,
                                        const weida_nng_endpoint_options *options,
                                        weida_nng_surveyor_socket_dial_op **out);

int weida_nng_surveyor_socket_dial_op_fd(const weida_nng_surveyor_socket_dial_op *op, int64_t *out);

int weida_nng_surveyor_socket_dial_op_wait(const weida_nng_surveyor_socket_dial_op *op,
                                           int64_t timeout_ms,
                                           weida_nng_dialer **out);

void weida_nng_surveyor_socket_dial_op_drop(weida_nng_surveyor_socket_dial_op *op);

int weida_nng_surveyor_socket_listen(const weida_nng_surveyor_socket *h,
                                     const char *url,
                                     weida_nng_surveyor_socket_listen_op **out);

int weida_nng_surveyor_socket_listen_with(const weida_nng_surveyor_socket *h,
                                          const char *url,
                                          const weida_nng_endpoint_options *options,
                                          weida_nng_surveyor_socket_listen_op **out);

int weida_nng_surveyor_socket_listen_op_fd(const weida_nng_surveyor_socket_listen_op *op,
                                           int64_t *out);

int weida_nng_surveyor_socket_listen_op_wait(const weida_nng_surveyor_socket_listen_op *op,
                                             int64_t timeout_ms,
                                             weida_nng_listener **out);

void weida_nng_surveyor_socket_listen_op_drop(weida_nng_surveyor_socket_listen_op *op);

int weida_nng_surveyor_socket_dial_nonblocking(const weida_nng_surveyor_socket *h,
                                               const char *url,
                                               weida_nng_dialer **out);

int weida_nng_surveyor_socket_notify(const weida_nng_surveyor_socket *h,
                                     const weida_nng_pipe_queue *queue);

size_t weida_nng_surveyor_socket_pipe_count(const weida_nng_surveyor_socket *h);

int weida_nng_surveyor_socket_pipe_infos(const weida_nng_surveyor_socket *h,
                                         weida_nng_pipe_infos **out);

int weida_nng_surveyor_socket_protocol(const weida_nng_surveyor_socket *h);

int weida_nng_surveyor_socket_options(const weida_nng_surveyor_socket *h,
                                      weida_nng_socket_options **out);

int weida_nng_surveyor_socket_close(const weida_nng_surveyor_socket *h);

void weida_nng_surveyor_socket_drop(weida_nng_surveyor_socket *h);

int weida_nng_surveyor_socket_recv(const weida_nng_surveyor_socket *h,
                                   int64_t timeout_ms,
                                   weida_nng_message **out);

int weida_nng_surveyor_socket_recv_fd(const weida_nng_surveyor_socket *h, int64_t *out);

int weida_nng_surveyor_socket_send(const weida_nng_surveyor_socket *h,
                                   const uint8_t *data,
                                   size_t len,
                                   weida_nng_surveyor_socket_send_op **out);

int weida_nng_surveyor_socket_send_op_fd(const weida_nng_surveyor_socket_send_op *op, int64_t *out);

int weida_nng_surveyor_socket_send_op_wait(const weida_nng_surveyor_socket_send_op *op,
                                           int64_t timeout_ms);

void weida_nng_surveyor_socket_send_op_drop(weida_nng_surveyor_socket_send_op *op);

int weida_nng_surveyor_socket_context(const weida_nng_surveyor_socket *h,
                                      weida_nng_surveyor_ctx **out);

int weida_nng_surveyor_socket_implicit_context(const weida_nng_surveyor_socket *h,
                                               weida_nng_surveyor_ctx **out);

uint64_t weida_nng_surveyor_socket_survey_time_us(const weida_nng_surveyor_socket *h);

uint64_t weida_nng_surveyor_socket_discarded_late(const weida_nng_surveyor_socket *h);

uint64_t weida_nng_surveyor_ctx_id(const weida_nng_surveyor_ctx *c);

int weida_nng_surveyor_ctx_send(const weida_nng_surveyor_ctx *c,
                                const uint8_t *data,
                                size_t len,
                                weida_nng_surveyor_ctx_send_op **out);

int weida_nng_surveyor_ctx_send_op_fd(const weida_nng_surveyor_ctx_send_op *op, int64_t *out);

int weida_nng_surveyor_ctx_send_op_wait(const weida_nng_surveyor_ctx_send_op *op,
                                        int64_t timeout_ms);

void weida_nng_surveyor_ctx_send_op_drop(weida_nng_surveyor_ctx_send_op *op);

int weida_nng_surveyor_ctx_recv(const weida_nng_surveyor_ctx *c,
                                int64_t timeout_ms,
                                weida_nng_message **out);

int weida_nng_surveyor_ctx_recv_fd(const weida_nng_surveyor_ctx *c, int64_t *out);

void weida_nng_surveyor_ctx_drop(weida_nng_surveyor_ctx *c);

int weida_nng_respondent_socket_new(const weida_nng_context *ctx,
                                    const weida_nng_socket_options *options,
                                    weida_nng_respondent_socket **out);

int weida_nng_respondent_socket_dial(const weida_nng_respondent_socket *h,
                                     const char *url,
                                     weida_nng_respondent_socket_dial_op **out);

int weida_nng_respondent_socket_dial_with(const weida_nng_respondent_socket *h,
                                          const char *url,
                                          const weida_nng_endpoint_options *options,
                                          weida_nng_respondent_socket_dial_op **out);

int weida_nng_respondent_socket_dial_op_fd(const weida_nng_respondent_socket_dial_op *op,
                                           int64_t *out);

int weida_nng_respondent_socket_dial_op_wait(const weida_nng_respondent_socket_dial_op *op,
                                             int64_t timeout_ms,
                                             weida_nng_dialer **out);

void weida_nng_respondent_socket_dial_op_drop(weida_nng_respondent_socket_dial_op *op);

int weida_nng_respondent_socket_listen(const weida_nng_respondent_socket *h,
                                       const char *url,
                                       weida_nng_respondent_socket_listen_op **out);

int weida_nng_respondent_socket_listen_with(const weida_nng_respondent_socket *h,
                                            const char *url,
                                            const weida_nng_endpoint_options *options,
                                            weida_nng_respondent_socket_listen_op **out);

int weida_nng_respondent_socket_listen_op_fd(const weida_nng_respondent_socket_listen_op *op,
                                             int64_t *out);

int weida_nng_respondent_socket_listen_op_wait(const weida_nng_respondent_socket_listen_op *op,
                                               int64_t timeout_ms,
                                               weida_nng_listener **out);

void weida_nng_respondent_socket_listen_op_drop(weida_nng_respondent_socket_listen_op *op);

int weida_nng_respondent_socket_dial_nonblocking(const weida_nng_respondent_socket *h,
                                                 const char *url,
                                                 weida_nng_dialer **out);

int weida_nng_respondent_socket_notify(const weida_nng_respondent_socket *h,
                                       const weida_nng_pipe_queue *queue);

size_t weida_nng_respondent_socket_pipe_count(const weida_nng_respondent_socket *h);

int weida_nng_respondent_socket_pipe_infos(const weida_nng_respondent_socket *h,
                                           weida_nng_pipe_infos **out);

int weida_nng_respondent_socket_protocol(const weida_nng_respondent_socket *h);

int weida_nng_respondent_socket_options(const weida_nng_respondent_socket *h,
                                        weida_nng_socket_options **out);

int weida_nng_respondent_socket_close(const weida_nng_respondent_socket *h);

void weida_nng_respondent_socket_drop(weida_nng_respondent_socket *h);

int weida_nng_respondent_socket_recv(const weida_nng_respondent_socket *h,
                                     int64_t timeout_ms,
                                     weida_nng_message **out);

int weida_nng_respondent_socket_recv_fd(const weida_nng_respondent_socket *h, int64_t *out);

int weida_nng_respondent_socket_send(const weida_nng_respondent_socket *h,
                                     const uint8_t *data,
                                     size_t len,
                                     weida_nng_respondent_socket_send_op **out);

int weida_nng_respondent_socket_send_op_fd(const weida_nng_respondent_socket_send_op *op,
                                           int64_t *out);

int weida_nng_respondent_socket_send_op_wait(const weida_nng_respondent_socket_send_op *op,
                                             int64_t timeout_ms);

void weida_nng_respondent_socket_send_op_drop(weida_nng_respondent_socket_send_op *op);

int weida_nng_respondent_socket_context(const weida_nng_respondent_socket *h,
                                        weida_nng_respondent_ctx **out);

int weida_nng_respondent_socket_implicit_context(const weida_nng_respondent_socket *h,
                                                 weida_nng_respondent_ctx **out);

uint64_t weida_nng_respondent_socket_dropped(const weida_nng_respondent_socket *h);

uint64_t weida_nng_respondent_ctx_id(const weida_nng_respondent_ctx *c);

int weida_nng_respondent_ctx_send(const weida_nng_respondent_ctx *c,
                                  const uint8_t *data,
                                  size_t len,
                                  weida_nng_respondent_ctx_send_op **out);

int weida_nng_respondent_ctx_send_op_fd(const weida_nng_respondent_ctx_send_op *op, int64_t *out);

int weida_nng_respondent_ctx_send_op_wait(const weida_nng_respondent_ctx_send_op *op,
                                          int64_t timeout_ms);

void weida_nng_respondent_ctx_send_op_drop(weida_nng_respondent_ctx_send_op *op);

int weida_nng_respondent_ctx_recv(const weida_nng_respondent_ctx *c,
                                  int64_t timeout_ms,
                                  weida_nng_message **out);

int weida_nng_respondent_ctx_recv_fd(const weida_nng_respondent_ctx *c, int64_t *out);

void weida_nng_respondent_ctx_drop(weida_nng_respondent_ctx *c);

int weida_nng_tls_config_new(weida_nng_tls_config **out);

int weida_nng_tls_config_set_auth_mode(const weida_nng_tls_config *c, int auth_mode);

int weida_nng_tls_config_set_ca_pem(const weida_nng_tls_config *c, const uint8_t *pem, size_t len);

int weida_nng_tls_config_set_cert_pem(const weida_nng_tls_config *c,
                                      const uint8_t *pem,
                                      size_t len);

int weida_nng_tls_config_set_key_pem(const weida_nng_tls_config *c, const uint8_t *pem, size_t len);

int weida_nng_tls_config_set_server_name(const weida_nng_tls_config *c, const char *name);

int weida_nng_tls_config_validate(const weida_nng_tls_config *c, int listening);

int weida_nng_tls_config_auth_mode(const weida_nng_tls_config *c);

int weida_nng_tls_config_has_ca(const weida_nng_tls_config *c);

int weida_nng_tls_config_has_cert(const weida_nng_tls_config *c);

int weida_nng_tls_config_has_key(const weida_nng_tls_config *c);

int weida_nng_tls_config_has_server_name(const weida_nng_tls_config *c);

void weida_nng_tls_config_drop(weida_nng_tls_config *c);
