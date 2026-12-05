#define WEIDA_ZMQ_TCP_HOST_ANY 0

#define WEIDA_ZMQ_TCP_HOST_IP 1

#define WEIDA_ZMQ_TCP_HOST_NAME 2

#define WEIDA_ZMQ_EFSM 1

#define WEIDA_ZMQ_ETERM 2

#define WEIDA_ZMQ_EHOSTUNREACH 3

#define WEIDA_ZMQ_EMFILE 4

#define WEIDA_ZMQ_EINVALID_VALUE 5

#define WEIDA_ZMQ_EPROTONOSUPPORT 6

#define WEIDA_ZMQ_ENOCOMPATPROTO 7

#define WEIDA_ZMQ_EACCES 8

#define WEIDA_ZMQ_EADDRINUSE 9

#define WEIDA_ZMQ_EADDRNOTAVAIL 10

#define WEIDA_ZMQ_ENOTSOCK 11

#define WEIDA_ZMQ_EINTERRUPTED 12

#define WEIDA_ZMQ_EMTHREAD 13

#define WEIDA_ZMQ_EMSGSIZE 14

#define WEIDA_ZMQ_ENOTSUP 15

#define WEIDA_ZMQ_ETIMEDOUT 16

#define WEIDA_ZMQ_ENOENT 17

#define WEIDA_ZMQ_EIO 18

#define WEIDA_ZMQ_EAGAIN 100

#define WEIDA_ZMQ_EINTR 101

#define WEIDA_ZMQ_EINVAL 102

#define WEIDA_ZMQ_ECLOSED 103

#define WEIDA_ZMQ_EPANIC 104

#define WEIDA_ZMQ_POLLIN 1

#define WEIDA_ZMQ_SECURITY_NULL 0

#define WEIDA_ZMQ_SECURITY_PLAIN_SERVER 1

#define WEIDA_ZMQ_SECURITY_PLAIN_CLIENT 2

#define WEIDA_ZMQ_SECURITY_CURVE_SERVER 3

#define WEIDA_ZMQ_SECURITY_CURVE_CLIENT 4

#define WEIDA_ZMQ_STEER_PAUSE 0

#define WEIDA_ZMQ_STEER_RESUME 1

#define WEIDA_ZMQ_STEER_TERMINATE 2

#define WEIDA_ZMQ_STEER_STATISTICS 3

#define WEIDA_ZMQ_SENT_QUEUED 0

#define WEIDA_ZMQ_SENT_DROPPED 1

#define WEIDA_ZMQ_SOCKET_TYPE_PAIR 0

#define WEIDA_ZMQ_SOCKET_TYPE_PUB 1

#define WEIDA_ZMQ_SOCKET_TYPE_SUB 2

#define WEIDA_ZMQ_SOCKET_TYPE_REQ 3

#define WEIDA_ZMQ_SOCKET_TYPE_REP 4

#define WEIDA_ZMQ_SOCKET_TYPE_DEALER 5

#define WEIDA_ZMQ_SOCKET_TYPE_ROUTER 6

#define WEIDA_ZMQ_SOCKET_TYPE_PULL 7

#define WEIDA_ZMQ_SOCKET_TYPE_PUSH 8

#define WEIDA_ZMQ_SOCKET_TYPE_XPUB 9

#define WEIDA_ZMQ_SOCKET_TYPE_XSUB 10

#define WEIDA_ZMQ_SUBSCRIPTION_FORM_COMMANDS 0

#define WEIDA_ZMQ_SUBSCRIPTION_FORM_LEGACY_MESSAGE 1

#define WEIDA_ZMQ_ZAP_STATUS_ALLOWED 200

#define WEIDA_ZMQ_ZAP_STATUS_TEMPORARY_ERROR 300

#define WEIDA_ZMQ_ZAP_STATUS_AUTHENTICATION_FAILURE 400

#define WEIDA_ZMQ_ZAP_STATUS_INTERNAL_ERROR 500

#define WEIDA_ZMQ_SCOPE_SOCKET 0

#define WEIDA_ZMQ_SCOPE_CONTEXT 1

#define WEIDA_ZMQ_REFUSAL_NO_TRANSPORT 0

#define WEIDA_ZMQ_REFUSAL_DRAFT_ONLY 1

#define WEIDA_ZMQ_REFUSAL_ZAP_INSTEAD 2

#define WEIDA_ZMQ_REFUSAL_RUNTIME_INSTEAD 3

#define WEIDA_ZMQ_REFUSAL_ABSENT 4

#define WEIDA_ZMQ_EVENT_CONNECTED 1

#define WEIDA_ZMQ_EVENT_CONNECT_DELAYED 2

#define WEIDA_ZMQ_EVENT_CONNECT_RETRIED 4

#define WEIDA_ZMQ_EVENT_LISTENING 8

#define WEIDA_ZMQ_EVENT_BIND_FAILED 16

#define WEIDA_ZMQ_EVENT_ACCEPTED 32

#define WEIDA_ZMQ_EVENT_ACCEPT_FAILED 64

#define WEIDA_ZMQ_EVENT_CLOSED 128

#define WEIDA_ZMQ_EVENT_CLOSE_FAILED 256

#define WEIDA_ZMQ_EVENT_DISCONNECTED 512

#define WEIDA_ZMQ_EVENT_MONITOR_STOPPED 1024

#define WEIDA_ZMQ_EVENT_HANDSHAKE_FAILED_NO_DETAIL 2048

#define WEIDA_ZMQ_EVENT_HANDSHAKE_SUCCEEDED 4096

#define WEIDA_ZMQ_EVENT_HANDSHAKE_FAILED_PROTOCOL 8192

#define WEIDA_ZMQ_EVENT_HANDSHAKE_FAILED_AUTH 16384

#define WEIDA_ZMQ_EVENTS_ALL 65535

#define WEIDA_ZMQ_MONITOR_CAPACITY 1024

#define WEIDA_ZMQ_DEFAULT_MAX_SOCKETS 1023

#define WEIDA_ZMQ_DEFAULT_CLOSE_BUDGET_MS 1000

#define WEIDA_ZMQ_DEFAULT_RECONNECT_IVL_MS 100

#define WEIDA_ZMQ_DEFAULT_HANDSHAKE_IVL_MS 30000

#define WEIDA_ZMQ_DEFAULT_BACKLOG 100

#define WEIDA_ZMQ_DEFAULT_MAX_RESOLVED_ADDRESSES 8

#define WEIDA_ZMQ_DEFAULT_MAX_PEERS 1024

#define WEIDA_ZMQ_MAX_HEARTBEAT_TTL_MS 6553500

#define WEIDA_ZMQ_MAX_TCP_KEEPALIVE_SECS 32767

#define WEIDA_ZMQ_MAX_TCP_KEEPALIVE_CNT 127

#define WEIDA_ZMQ_MAX_ZAP_DOMAIN_BYTES 256

#define WEIDA_ZMQ_MAX_ROUTING_ID_BYTES 255

#define WEIDA_ZMQ_MAX_INPROC_NAME_BYTES 256

#define WEIDA_ZMQ_MAX_IPC_ENDPOINT_BYTES 113

#define WEIDA_ZMQ_DEFAULT_MAX_MESSAGE_SIZE 1048576

#define WEIDA_ZMQ_DEFAULT_MAX_MESSAGE_FRAMES 1024

#define WEIDA_ZMQ_DEFAULT_SNDHWM 1000

#define WEIDA_ZMQ_DEFAULT_RCVHWM 1000

#define WEIDA_ZMQ_DEFAULT_QUEUE_BYTES 8388608

#define WEIDA_ZMQ_DEFAULT_MAX_SUBSCRIPTIONS 1024

#define WEIDA_ZMQ_DEFAULT_MAX_SUBSCRIPTION_BYTES 256

#define WEIDA_ZMQ_UPSTREAM_SHARE_DIVISOR 8

#define WEIDA_ZMQ_UPSTREAM_SHARE_FLOOR 8

#define WEIDA_ZMQ_COOKIE_LIFETIME_MS 60000

#define WEIDA_ZMQ_CURVE_KEY_LEN 32

#define WEIDA_ZMQ_CURVE_KEY_TEXT_LEN 40

#define WEIDA_ZMQ_SUBSCRIBE_PREFIX 1

#define WEIDA_ZMQ_CANCEL_PREFIX 0

typedef struct weida_zmq_byte_list weida_zmq_byte_list;

typedef struct weida_zmq_context weida_zmq_context;

typedef struct weida_zmq_context_config weida_zmq_context_config;

typedef struct weida_zmq_context_shutdown_op weida_zmq_context_shutdown_op;

typedef struct weida_zmq_dealer_recv weida_zmq_dealer_recv;

typedef struct weida_zmq_dealer_send weida_zmq_dealer_send;

typedef struct weida_zmq_dealer_send_send_op weida_zmq_dealer_send_send_op;

typedef struct weida_zmq_dealer_socket weida_zmq_dealer_socket;

typedef struct weida_zmq_dealer_socket_bind_op weida_zmq_dealer_socket_bind_op;

typedef struct weida_zmq_dealer_socket_send_op weida_zmq_dealer_socket_send_op;

typedef struct weida_zmq_device weida_zmq_device;

typedef struct weida_zmq_endpoint weida_zmq_endpoint;

typedef struct weida_zmq_message weida_zmq_message;

typedef struct weida_zmq_monitor weida_zmq_monitor;

typedef struct weida_zmq_monitor_event weida_zmq_monitor_event;

typedef struct weida_zmq_monitor_serve_pair_op weida_zmq_monitor_serve_pair_op;

typedef struct weida_zmq_pair_recv weida_zmq_pair_recv;

typedef struct weida_zmq_pair_send weida_zmq_pair_send;

typedef struct weida_zmq_pair_send_send_op weida_zmq_pair_send_send_op;

typedef struct weida_zmq_pair_socket weida_zmq_pair_socket;

typedef struct weida_zmq_pair_socket_bind_op weida_zmq_pair_socket_bind_op;

typedef struct weida_zmq_pair_socket_send_op weida_zmq_pair_socket_send_op;

typedef struct weida_zmq_peer weida_zmq_peer;

typedef struct weida_zmq_peers weida_zmq_peers;

typedef struct weida_zmq_proxy_op weida_zmq_proxy_op;

typedef struct weida_zmq_pub_socket weida_zmq_pub_socket;

typedef struct weida_zmq_pub_socket_bind_op weida_zmq_pub_socket_bind_op;

typedef struct weida_zmq_pull_socket weida_zmq_pull_socket;

typedef struct weida_zmq_pull_socket_bind_op weida_zmq_pull_socket_bind_op;

typedef struct weida_zmq_push_socket weida_zmq_push_socket;

typedef struct weida_zmq_push_socket_bind_op weida_zmq_push_socket_bind_op;

typedef struct weida_zmq_push_socket_send_op weida_zmq_push_socket_send_op;

typedef struct weida_zmq_rep_socket weida_zmq_rep_socket;

typedef struct weida_zmq_rep_socket_bind_op weida_zmq_rep_socket_bind_op;

typedef struct weida_zmq_rep_socket_send_op weida_zmq_rep_socket_send_op;

typedef struct weida_zmq_req_socket weida_zmq_req_socket;

typedef struct weida_zmq_req_socket_bind_op weida_zmq_req_socket_bind_op;

typedef struct weida_zmq_req_socket_send_op weida_zmq_req_socket_send_op;

typedef struct weida_zmq_router_recv weida_zmq_router_recv;

typedef struct weida_zmq_router_send weida_zmq_router_send;

typedef struct weida_zmq_router_send_send_op weida_zmq_router_send_send_op;

typedef struct weida_zmq_router_socket weida_zmq_router_socket;

typedef struct weida_zmq_router_socket_bind_op weida_zmq_router_socket_bind_op;

typedef struct weida_zmq_router_socket_send_op weida_zmq_router_socket_send_op;

typedef struct weida_zmq_routing_key weida_zmq_routing_key;

typedef struct weida_zmq_routing_keys weida_zmq_routing_keys;

typedef struct weida_zmq_socket_options weida_zmq_socket_options;

typedef struct weida_zmq_sub_socket weida_zmq_sub_socket;

typedef struct weida_zmq_sub_socket_bind_op weida_zmq_sub_socket_bind_op;

typedef struct weida_zmq_subscription_counts weida_zmq_subscription_counts;

typedef struct weida_zmq_subscriptions weida_zmq_subscriptions;

typedef struct weida_zmq_xpub_publish weida_zmq_xpub_publish;

typedef struct weida_zmq_xpub_recv weida_zmq_xpub_recv;

typedef struct weida_zmq_xpub_socket weida_zmq_xpub_socket;

typedef struct weida_zmq_xpub_socket_bind_op weida_zmq_xpub_socket_bind_op;

typedef struct weida_zmq_xsub_recv weida_zmq_xsub_recv;

typedef struct weida_zmq_xsub_send weida_zmq_xsub_send;

typedef struct weida_zmq_xsub_socket weida_zmq_xsub_socket;

typedef struct weida_zmq_xsub_socket_bind_op weida_zmq_xsub_socket_bind_op;

typedef struct weida_zmq_zap_reply weida_zmq_zap_reply;

typedef struct weida_zmq_zap_request weida_zmq_zap_request;

typedef struct {
  uint64_t outgoing;
  uint64_t incoming;
} weida_zmq_discarded;

typedef struct {
  int64_t fd;
  int16_t events;
  int16_t revents;
} weida_zmq_poll_item;

typedef struct {
  uint64_t frontend_in_messages;
  uint64_t frontend_in_bytes;
  uint64_t frontend_out_messages;
  uint64_t frontend_out_bytes;
  uint64_t backend_in_messages;
  uint64_t backend_in_bytes;
  uint64_t backend_out_messages;
  uint64_t backend_out_bytes;
  uint64_t refused;
} weida_zmq_proxy_statistics;

typedef struct {
  uint64_t delivered;
  uint64_t dropped;
  uint64_t unmatched;
} weida_zmq_published;

int weida_zmq_context_config_new(weida_zmq_context_config **out);

int weida_zmq_context_config_set_max_sockets(const weida_zmq_context_config *c,
                                             uint64_t max_sockets);

int weida_zmq_context_config_set_worker_threads(const weida_zmq_context_config *c,
                                                uint64_t worker_threads);

int weida_zmq_context_config_set_close_budget_ms(const weida_zmq_context_config *c,
                                                 uint64_t close_budget_ms);

void weida_zmq_context_config_drop(weida_zmq_context_config *c);

int weida_zmq_context_owned(const weida_zmq_context_config *config, weida_zmq_context **out);

int weida_zmq_context_clone(const weida_zmq_context *ctx, weida_zmq_context **out);

uint64_t weida_zmq_context_max_sockets(const weida_zmq_context *ctx);

uint64_t weida_zmq_context_worker_threads(const weida_zmq_context *ctx);

uint64_t weida_zmq_context_close_budget_ms(const weida_zmq_context *ctx);

uint64_t weida_zmq_context_socket_count(const weida_zmq_context *ctx);

int weida_zmq_context_is_terminated(const weida_zmq_context *ctx);

int weida_zmq_context_shutdown(weida_zmq_context *ctx, weida_zmq_context_shutdown_op **out);

int weida_zmq_context_shutdown_op_fd(const weida_zmq_context_shutdown_op *op, int64_t *out);

int weida_zmq_context_shutdown_op_wait(const weida_zmq_context_shutdown_op *op,
                                       int64_t timeout_ms,
                                       uint64_t *out_outstanding);

void weida_zmq_context_shutdown_op_drop(weida_zmq_context_shutdown_op *op);

void weida_zmq_context_drop(weida_zmq_context *ctx);

int weida_zmq_curve_keypair(uint8_t *out_public, uint8_t *out_secret);

int weida_zmq_curve_public_key_parse(const uint8_t *data, size_t len, uint8_t *out);

int weida_zmq_curve_public_key_to_z85(const uint8_t *key, char *out);

int weida_zmq_curve_secret_key_parse(const uint8_t *data, size_t len, uint8_t *out);

int weida_zmq_curve_secret_key_public_key(const uint8_t *data, size_t len, uint8_t *out);

int weida_zmq_curve_secret_key_to_z85(const uint8_t *data, size_t len, char *out);

int weida_zmq_dealer_socket_new(const weida_zmq_context *ctx,
                                const weida_zmq_socket_options *options,
                                weida_zmq_dealer_socket **out);

void weida_zmq_dealer_socket_drop(weida_zmq_dealer_socket *s);

int weida_zmq_dealer_socket_bind(const weida_zmq_dealer_socket *s,
                                 const char *endpoint,
                                 weida_zmq_dealer_socket_bind_op **out);

int weida_zmq_dealer_socket_bind_op_fd(const weida_zmq_dealer_socket_bind_op *op, int64_t *out);

int weida_zmq_dealer_socket_bind_op_wait(const weida_zmq_dealer_socket_bind_op *op,
                                         int64_t timeout_ms,
                                         weida_zmq_endpoint **out_endpoint);

void weida_zmq_dealer_socket_bind_op_drop(weida_zmq_dealer_socket_bind_op *op);

int weida_zmq_dealer_socket_connect(const weida_zmq_dealer_socket *s, const char *endpoint);

int weida_zmq_dealer_socket_unbind(const weida_zmq_dealer_socket *s, const char *endpoint);

int weida_zmq_dealer_socket_disconnect(const weida_zmq_dealer_socket *s,
                                       const char *endpoint,
                                       weida_zmq_discarded *out);

int weida_zmq_dealer_socket_last_endpoint(const weida_zmq_dealer_socket *s,
                                          weida_zmq_endpoint **out);

int weida_zmq_dealer_socket_peer_count(const weida_zmq_dealer_socket *s, uint64_t *out);

int weida_zmq_dealer_socket_connections(const weida_zmq_dealer_socket *s, weida_zmq_peers **out);

int weida_zmq_dealer_socket_socket_type(const weida_zmq_dealer_socket *s);

int weida_zmq_dealer_socket_monitor(const weida_zmq_dealer_socket *s,
                                    uint16_t events,
                                    weida_zmq_monitor **out);

int weida_zmq_dealer_socket_close(const weida_zmq_dealer_socket *s);

int weida_zmq_dealer_socket_fd(const weida_zmq_dealer_socket *s, int64_t *out);

int weida_zmq_dealer_socket_recv(const weida_zmq_dealer_socket *s,
                                 int64_t timeout_ms,
                                 weida_zmq_message **out);

int weida_zmq_dealer_socket_send(const weida_zmq_dealer_socket *s,
                                 const weida_zmq_message *message,
                                 weida_zmq_dealer_socket_send_op **out);

int weida_zmq_dealer_socket_send_op_fd(const weida_zmq_dealer_socket_send_op *op, int64_t *out);

int weida_zmq_dealer_socket_send_op_wait(const weida_zmq_dealer_socket_send_op *op,
                                         int64_t timeout_ms);

void weida_zmq_dealer_socket_send_op_drop(weida_zmq_dealer_socket_send_op *op);

int weida_zmq_dealer_socket_try_send(const weida_zmq_dealer_socket *s,
                                     const weida_zmq_message *message);

int weida_zmq_dealer_socket_split(weida_zmq_dealer_socket *s,
                                  weida_zmq_dealer_send **out_send,
                                  weida_zmq_dealer_recv **out_recv);

int weida_zmq_dealer_socket_as_device(const weida_zmq_dealer_socket *s, weida_zmq_device **out);

int weida_zmq_router_socket_new(const weida_zmq_context *ctx,
                                const weida_zmq_socket_options *options,
                                weida_zmq_router_socket **out);

void weida_zmq_router_socket_drop(weida_zmq_router_socket *s);

int weida_zmq_router_socket_bind(const weida_zmq_router_socket *s,
                                 const char *endpoint,
                                 weida_zmq_router_socket_bind_op **out);

int weida_zmq_router_socket_bind_op_fd(const weida_zmq_router_socket_bind_op *op, int64_t *out);

int weida_zmq_router_socket_bind_op_wait(const weida_zmq_router_socket_bind_op *op,
                                         int64_t timeout_ms,
                                         weida_zmq_endpoint **out_endpoint);

void weida_zmq_router_socket_bind_op_drop(weida_zmq_router_socket_bind_op *op);

int weida_zmq_router_socket_connect(const weida_zmq_router_socket *s, const char *endpoint);

int weida_zmq_router_socket_unbind(const weida_zmq_router_socket *s, const char *endpoint);

int weida_zmq_router_socket_disconnect(const weida_zmq_router_socket *s,
                                       const char *endpoint,
                                       weida_zmq_discarded *out);

int weida_zmq_router_socket_last_endpoint(const weida_zmq_router_socket *s,
                                          weida_zmq_endpoint **out);

int weida_zmq_router_socket_peer_count(const weida_zmq_router_socket *s, uint64_t *out);

int weida_zmq_router_socket_connections(const weida_zmq_router_socket *s, weida_zmq_peers **out);

int weida_zmq_router_socket_socket_type(const weida_zmq_router_socket *s);

int weida_zmq_router_socket_monitor(const weida_zmq_router_socket *s,
                                    uint16_t events,
                                    weida_zmq_monitor **out);

int weida_zmq_router_socket_close(const weida_zmq_router_socket *s);

int weida_zmq_router_socket_fd(const weida_zmq_router_socket *s, int64_t *out);

int weida_zmq_router_socket_recv(const weida_zmq_router_socket *s,
                                 int64_t timeout_ms,
                                 weida_zmq_message **out);

int weida_zmq_router_socket_send(const weida_zmq_router_socket *s,
                                 const weida_zmq_message *message,
                                 weida_zmq_router_socket_send_op **out);

int weida_zmq_router_socket_send_op_fd(const weida_zmq_router_socket_send_op *op, int64_t *out);

int weida_zmq_router_socket_send_op_wait(const weida_zmq_router_socket_send_op *op,
                                         int64_t timeout_ms,
                                         int *out_sent);

void weida_zmq_router_socket_send_op_drop(weida_zmq_router_socket_send_op *op);

int weida_zmq_router_socket_try_send(const weida_zmq_router_socket *s,
                                     const weida_zmq_message *message,
                                     int *out_sent);

int weida_zmq_router_socket_peers(const weida_zmq_router_socket *s, weida_zmq_routing_keys **out);

int weida_zmq_router_socket_split(weida_zmq_router_socket *s,
                                  weida_zmq_router_send **out_send,
                                  weida_zmq_router_recv **out_recv);

int weida_zmq_router_socket_as_device(const weida_zmq_router_socket *s, weida_zmq_device **out);

int weida_zmq_endpoint_parse(const char *text, weida_zmq_endpoint **out);

const char *weida_zmq_endpoint_text(const weida_zmq_endpoint *e, size_t *len_out);

const char *weida_zmq_endpoint_transport(const weida_zmq_endpoint *e, size_t *len_out);

int weida_zmq_endpoint_has_wildcard_port(const weida_zmq_endpoint *e);

const char *weida_zmq_endpoint_ipc_path(const weida_zmq_endpoint *e, size_t *len_out);

const char *weida_zmq_endpoint_inproc_name(const weida_zmq_endpoint *e, size_t *len_out);

const char *weida_zmq_endpoint_tcp_host(const weida_zmq_endpoint *e, size_t *len_out);

int weida_zmq_endpoint_tcp_host_kind(const weida_zmq_endpoint *e);

int weida_zmq_endpoint_tcp_port(const weida_zmq_endpoint *e);

void weida_zmq_endpoint_drop(weida_zmq_endpoint *e);

int weida_zmq_routing_key_announced(const uint8_t *data, size_t len, weida_zmq_routing_key **out);

int weida_zmq_routing_key_generated(uint32_t n, weida_zmq_routing_key **out);

int weida_zmq_routing_key_from_wire(const uint8_t *data, size_t len, weida_zmq_routing_key **out);

const uint8_t *weida_zmq_routing_key_data(const weida_zmq_routing_key *k, size_t *len_out);

int weida_zmq_routing_key_is_generated(const weida_zmq_routing_key *k);

void weida_zmq_routing_key_drop(weida_zmq_routing_key *k);

size_t weida_zmq_routing_keys_len(const weida_zmq_routing_keys *l);

int weida_zmq_routing_keys_at(const weida_zmq_routing_keys *l,
                              size_t index,
                              weida_zmq_routing_key **out);

void weida_zmq_routing_keys_drop(weida_zmq_routing_keys *l);

const char *weida_zmq_version(void);

const char *weida_zmq_strerror(int code);

const char *weida_zmq_last_error_message(void);

const char *weida_zmq_last_error_errno(void);

int weida_zmq_poll(weida_zmq_poll_item *items, size_t n, int64_t timeout_ms);

int weida_zmq_message_new(weida_zmq_message **out);

int weida_zmq_message_single(const uint8_t *data, size_t len, weida_zmq_message **out);

int weida_zmq_message_add_frame(const weida_zmq_message *m, const uint8_t *data, size_t len);

size_t weida_zmq_message_len(const weida_zmq_message *m);

const uint8_t *weida_zmq_message_frame_data(const weida_zmq_message *m,
                                            size_t index,
                                            size_t *len_out);

uint64_t weida_zmq_message_total_bytes(const weida_zmq_message *m);

void weida_zmq_message_drop(weida_zmq_message *m);

int weida_zmq_monitor_fd(const weida_zmq_monitor *m, int64_t *out);

int weida_zmq_monitor_recv(const weida_zmq_monitor *m,
                           int64_t timeout_ms,
                           weida_zmq_monitor_event **out);

int weida_zmq_monitor_resubscribe(const weida_zmq_monitor *m, weida_zmq_monitor **out);

void weida_zmq_monitor_drop(weida_zmq_monitor *m);

int weida_zmq_monitor_serve_pair(const weida_zmq_monitor *m,
                                 const weida_zmq_pair_socket *pair,
                                 weida_zmq_monitor_serve_pair_op **out);

int weida_zmq_monitor_serve_pair_op_fd(const weida_zmq_monitor_serve_pair_op *op, int64_t *out);

int weida_zmq_monitor_serve_pair_op_wait(const weida_zmq_monitor_serve_pair_op *op,
                                         int64_t timeout_ms);

void weida_zmq_monitor_serve_pair_op_drop(weida_zmq_monitor_serve_pair_op *op);

uint16_t weida_zmq_monitor_event_id(const weida_zmq_monitor_event *e);

const char *weida_zmq_monitor_event_endpoint(const weida_zmq_monitor_event *e, size_t *len_out);

const char *weida_zmq_monitor_event_reason(const weida_zmq_monitor_event *e, size_t *len_out);

uint32_t weida_zmq_monitor_event_value(const weida_zmq_monitor_event *e);

int weida_zmq_monitor_event_encode(const weida_zmq_monitor_event *e, weida_zmq_message **out);

int weida_zmq_monitor_event_decode(const weida_zmq_message *message, weida_zmq_monitor_event **out);

void weida_zmq_monitor_event_drop(weida_zmq_monitor_event *e);

int weida_zmq_socket_options_new(weida_zmq_socket_options **out);

void weida_zmq_socket_options_drop(weida_zmq_socket_options *o);

int weida_zmq_socket_options_set_reconnect_ivl_ms(const weida_zmq_socket_options *o,
                                                  int64_t reconnect_ivl_ms);

int weida_zmq_socket_options_set_reconnect_ivl_max_ms(const weida_zmq_socket_options *o,
                                                      int64_t reconnect_ivl_max_ms);

int weida_zmq_socket_options_set_handshake_ivl_ms(const weida_zmq_socket_options *o,
                                                  int64_t handshake_ivl_ms);

int weida_zmq_socket_options_set_connect_timeout_ms(const weida_zmq_socket_options *o,
                                                    int64_t connect_timeout_ms);

int weida_zmq_socket_options_set_heartbeat_ivl_ms(const weida_zmq_socket_options *o,
                                                  int64_t heartbeat_ivl_ms);

int weida_zmq_socket_options_set_heartbeat_timeout_ms(const weida_zmq_socket_options *o,
                                                      int64_t heartbeat_timeout_ms);

int weida_zmq_socket_options_set_heartbeat_ttl_ms(const weida_zmq_socket_options *o,
                                                  int64_t heartbeat_ttl_ms);

int weida_zmq_socket_options_set_tcp_keepalive_idle_ms(const weida_zmq_socket_options *o,
                                                       int64_t tcp_keepalive_idle_ms);

int weida_zmq_socket_options_set_tcp_keepalive_intvl_ms(const weida_zmq_socket_options *o,
                                                        int64_t tcp_keepalive_intvl_ms);

int weida_zmq_socket_options_set_send_timeout_ms(const weida_zmq_socket_options *o,
                                                 int64_t send_timeout_ms);

int weida_zmq_socket_options_set_recv_timeout_ms(const weida_zmq_socket_options *o,
                                                 int64_t recv_timeout_ms);

int weida_zmq_socket_options_set_tcp_keepalive(const weida_zmq_socket_options *o,
                                               int tcp_keepalive);

int weida_zmq_socket_options_set_tcp_keepalive_cnt(const weida_zmq_socket_options *o,
                                                   int64_t tcp_keepalive_cnt);

int weida_zmq_socket_options_set_immediate(const weida_zmq_socket_options *o, int immediate);

int weida_zmq_socket_options_set_backlog(const weida_zmq_socket_options *o, uint32_t backlog);

int weida_zmq_socket_options_set_max_message_size(const weida_zmq_socket_options *o,
                                                  uint64_t max_message_size);

int weida_zmq_socket_options_set_req_correlate(const weida_zmq_socket_options *o,
                                               int req_correlate);

int weida_zmq_socket_options_set_req_relaxed(const weida_zmq_socket_options *o, int req_relaxed);

int weida_zmq_socket_options_set_router_mandatory(const weida_zmq_socket_options *o,
                                                  int router_mandatory);

int weida_zmq_socket_options_set_router_handover(const weida_zmq_socket_options *o,
                                                 int router_handover);

int weida_zmq_socket_options_set_router_bind_identity_to_user(const weida_zmq_socket_options *o,
                                                              int router_bind_identity_to_user);

int weida_zmq_socket_options_set_probe_router(const weida_zmq_socket_options *o, int probe_router);

int weida_zmq_socket_options_set_max_message_frames(const weida_zmq_socket_options *o,
                                                    uint64_t max_message_frames);

int weida_zmq_socket_options_set_max_subscriptions(const weida_zmq_socket_options *o,
                                                   uint64_t max_subscriptions);

int weida_zmq_socket_options_set_max_subscription_bytes(const weida_zmq_socket_options *o,
                                                        uint64_t max_subscription_bytes);

int weida_zmq_socket_options_set_subscription_form(const weida_zmq_socket_options *o,
                                                   int subscription_form);

int weida_zmq_socket_options_set_xpub_verbose(const weida_zmq_socket_options *o, int xpub_verbose);

int weida_zmq_socket_options_set_xpub_verboser(const weida_zmq_socket_options *o,
                                               int xpub_verboser);

int weida_zmq_socket_options_set_xpub_manual(const weida_zmq_socket_options *o, int xpub_manual);

int weida_zmq_socket_options_set_xpub_welcome_msg(const weida_zmq_socket_options *o,
                                                  const uint8_t *data,
                                                  size_t len);

int weida_zmq_socket_options_set_max_peers(const weida_zmq_socket_options *o, uint64_t max_peers);

int weida_zmq_socket_options_set_max_resolved_addresses(const weida_zmq_socket_options *o,
                                                        uint64_t max_resolved_addresses);

int weida_zmq_socket_options_set_plain_server(const weida_zmq_socket_options *o, int plain_server);

int weida_zmq_socket_options_set_plain_username(const weida_zmq_socket_options *o,
                                                const char *plain_username);

int weida_zmq_socket_options_set_plain_password(const weida_zmq_socket_options *o,
                                                const char *plain_password);

int weida_zmq_socket_options_set_curve_server(const weida_zmq_socket_options *o, int curve_server);

int weida_zmq_socket_options_set_zap_domain(const weida_zmq_socket_options *o,
                                            const char *zap_domain);

int weida_zmq_socket_options_set_zap_enforce_domain(const weida_zmq_socket_options *o,
                                                    int zap_enforce_domain);

int weida_zmq_socket_options_set_sndhwm(const weida_zmq_socket_options *o, uint64_t sndhwm);

int weida_zmq_socket_options_set_rcvhwm(const weida_zmq_socket_options *o, uint64_t rcvhwm);

int weida_zmq_socket_options_set_outgoing_max_bytes(const weida_zmq_socket_options *o,
                                                    uint64_t outgoing_max_bytes);

int weida_zmq_socket_options_set_incoming_max_bytes(const weida_zmq_socket_options *o,
                                                    uint64_t incoming_max_bytes);

int weida_zmq_socket_options_set_routing_id(const weida_zmq_socket_options *o,
                                            const uint8_t *data,
                                            size_t len);

int weida_zmq_socket_options_set_curve_publickey(const weida_zmq_socket_options *o,
                                                 const uint8_t *data,
                                                 size_t len);

int weida_zmq_socket_options_set_curve_secretkey(const weida_zmq_socket_options *o,
                                                 const uint8_t *data,
                                                 size_t len);

int weida_zmq_socket_options_set_curve_serverkey(const weida_zmq_socket_options *o,
                                                 const uint8_t *data,
                                                 size_t len);

int weida_zmq_socket_options_validate(const weida_zmq_socket_options *o);

int weida_zmq_socket_options_validate_for(const weida_zmq_socket_options *o, int socket_type);

int weida_zmq_socket_options_subscription_limits(const weida_zmq_socket_options *o,
                                                 uint64_t *out_max,
                                                 uint64_t *out_max_bytes);

int weida_zmq_socket_options_security(const weida_zmq_socket_options *o);

int weida_zmq_socket_options_authorizes(const weida_zmq_socket_options *o);

int weida_zmq_socket_options_message_limits(const weida_zmq_socket_options *o,
                                            uint64_t *out_max_bytes,
                                            uint64_t *out_max_frames);

int weida_zmq_socket_options_next_reconnect_ivl_ms(const weida_zmq_socket_options *o,
                                                   int64_t previous_ms,
                                                   uint64_t *out);

int weida_zmq_security_as_server(int security);

int weida_zmq_security_encrypts(int security);

const char *weida_zmq_security_mechanism(int security);

size_t weida_zmq_option_count(void);

int weida_zmq_option_find(const char *name, size_t *out_index);

const char *weida_zmq_option_name(size_t index, size_t *len_out);

int weida_zmq_option_scope(size_t index);

int weida_zmq_option_honoured(size_t index);

const char *weida_zmq_option_binding(size_t index, size_t *len_out);

int weida_zmq_option_refusal_kind(size_t index);

const char *weida_zmq_option_refusal(size_t index, size_t *len_out);

int weida_zmq_option_honoured_binding(const char *name, const char **out_binding, size_t *len_out);

int weida_zmq_socket_options_set(const weida_zmq_socket_options *o,
                                 const char *name,
                                 int64_t value);

int weida_zmq_socket_options_set_bytes(const weida_zmq_socket_options *o,
                                       const char *name,
                                       const uint8_t *data,
                                       size_t len);

size_t weida_zmq_byte_list_len(const weida_zmq_byte_list *l);

const uint8_t *weida_zmq_byte_list_at(const weida_zmq_byte_list *l, size_t index, size_t *len_out);

void weida_zmq_byte_list_drop(weida_zmq_byte_list *l);

int weida_zmq_pair_socket_new(const weida_zmq_context *ctx,
                              const weida_zmq_socket_options *options,
                              weida_zmq_pair_socket **out);

void weida_zmq_pair_socket_drop(weida_zmq_pair_socket *s);

int weida_zmq_pair_socket_bind(const weida_zmq_pair_socket *s,
                               const char *endpoint,
                               weida_zmq_pair_socket_bind_op **out);

int weida_zmq_pair_socket_bind_op_fd(const weida_zmq_pair_socket_bind_op *op, int64_t *out);

int weida_zmq_pair_socket_bind_op_wait(const weida_zmq_pair_socket_bind_op *op,
                                       int64_t timeout_ms,
                                       weida_zmq_endpoint **out_endpoint);

void weida_zmq_pair_socket_bind_op_drop(weida_zmq_pair_socket_bind_op *op);

int weida_zmq_pair_socket_connect(const weida_zmq_pair_socket *s, const char *endpoint);

int weida_zmq_pair_socket_unbind(const weida_zmq_pair_socket *s, const char *endpoint);

int weida_zmq_pair_socket_disconnect(const weida_zmq_pair_socket *s,
                                     const char *endpoint,
                                     weida_zmq_discarded *out);

int weida_zmq_pair_socket_last_endpoint(const weida_zmq_pair_socket *s, weida_zmq_endpoint **out);

int weida_zmq_pair_socket_peer_count(const weida_zmq_pair_socket *s, uint64_t *out);

int weida_zmq_pair_socket_connections(const weida_zmq_pair_socket *s, weida_zmq_peers **out);

int weida_zmq_pair_socket_socket_type(const weida_zmq_pair_socket *s);

int weida_zmq_pair_socket_monitor(const weida_zmq_pair_socket *s,
                                  uint16_t events,
                                  weida_zmq_monitor **out);

int weida_zmq_pair_socket_close(const weida_zmq_pair_socket *s);

int weida_zmq_pair_socket_fd(const weida_zmq_pair_socket *s, int64_t *out);

int weida_zmq_pair_socket_recv(const weida_zmq_pair_socket *s,
                               int64_t timeout_ms,
                               weida_zmq_message **out);

int weida_zmq_pair_socket_send(const weida_zmq_pair_socket *s,
                               const weida_zmq_message *message,
                               weida_zmq_pair_socket_send_op **out);

int weida_zmq_pair_socket_send_op_fd(const weida_zmq_pair_socket_send_op *op, int64_t *out);

int weida_zmq_pair_socket_send_op_wait(const weida_zmq_pair_socket_send_op *op, int64_t timeout_ms);

void weida_zmq_pair_socket_send_op_drop(weida_zmq_pair_socket_send_op *op);

int weida_zmq_pair_socket_try_send(const weida_zmq_pair_socket *s,
                                   const weida_zmq_message *message);

int weida_zmq_pair_socket_has_peer(const weida_zmq_pair_socket *s, int *out);

int weida_zmq_pair_socket_split(weida_zmq_pair_socket *s,
                                weida_zmq_pair_send **out_send,
                                weida_zmq_pair_recv **out_recv);

int weida_zmq_pair_socket_as_device(const weida_zmq_pair_socket *s, weida_zmq_device **out);

uint64_t weida_zmq_peer_id(const weida_zmq_peer *p);

int weida_zmq_peer_connected(const weida_zmq_peer *p);

uint64_t weida_zmq_peer_attempts(const weida_zmq_peer *p);

int weida_zmq_peer_announced(const weida_zmq_peer *p);

int weida_zmq_peer_endpoint(const weida_zmq_peer *p, weida_zmq_endpoint **out);

const uint8_t *weida_zmq_peer_identity(const weida_zmq_peer *p, size_t *len_out);

const char *weida_zmq_peer_user_id(const weida_zmq_peer *p, size_t *len_out);

int weida_zmq_peer_credentials(const weida_zmq_peer *p,
                               uint32_t *out_uid,
                               uint32_t *out_gid,
                               int64_t *out_pid);

int weida_zmq_peer_subscriptions(const weida_zmq_peer *p, weida_zmq_subscriptions **out);

void weida_zmq_peer_drop(weida_zmq_peer *p);

size_t weida_zmq_peers_len(const weida_zmq_peers *l);

int weida_zmq_peers_at(const weida_zmq_peers *l, size_t index, weida_zmq_peer **out);

void weida_zmq_peers_drop(weida_zmq_peers *l);

int weida_zmq_push_socket_new(const weida_zmq_context *ctx,
                              const weida_zmq_socket_options *options,
                              weida_zmq_push_socket **out);

void weida_zmq_push_socket_drop(weida_zmq_push_socket *s);

int weida_zmq_push_socket_bind(const weida_zmq_push_socket *s,
                               const char *endpoint,
                               weida_zmq_push_socket_bind_op **out);

int weida_zmq_push_socket_bind_op_fd(const weida_zmq_push_socket_bind_op *op, int64_t *out);

int weida_zmq_push_socket_bind_op_wait(const weida_zmq_push_socket_bind_op *op,
                                       int64_t timeout_ms,
                                       weida_zmq_endpoint **out_endpoint);

void weida_zmq_push_socket_bind_op_drop(weida_zmq_push_socket_bind_op *op);

int weida_zmq_push_socket_connect(const weida_zmq_push_socket *s, const char *endpoint);

int weida_zmq_push_socket_unbind(const weida_zmq_push_socket *s, const char *endpoint);

int weida_zmq_push_socket_disconnect(const weida_zmq_push_socket *s,
                                     const char *endpoint,
                                     weida_zmq_discarded *out);

int weida_zmq_push_socket_last_endpoint(const weida_zmq_push_socket *s, weida_zmq_endpoint **out);

int weida_zmq_push_socket_peer_count(const weida_zmq_push_socket *s, uint64_t *out);

int weida_zmq_push_socket_connections(const weida_zmq_push_socket *s, weida_zmq_peers **out);

int weida_zmq_push_socket_socket_type(const weida_zmq_push_socket *s);

int weida_zmq_push_socket_monitor(const weida_zmq_push_socket *s,
                                  uint16_t events,
                                  weida_zmq_monitor **out);

int weida_zmq_push_socket_close(const weida_zmq_push_socket *s);

int weida_zmq_push_socket_send(const weida_zmq_push_socket *s,
                               const weida_zmq_message *message,
                               weida_zmq_push_socket_send_op **out);

int weida_zmq_push_socket_send_op_fd(const weida_zmq_push_socket_send_op *op, int64_t *out);

int weida_zmq_push_socket_send_op_wait(const weida_zmq_push_socket_send_op *op, int64_t timeout_ms);

void weida_zmq_push_socket_send_op_drop(weida_zmq_push_socket_send_op *op);

int weida_zmq_push_socket_try_send(const weida_zmq_push_socket *s,
                                   const weida_zmq_message *message);

int weida_zmq_push_socket_as_device(const weida_zmq_push_socket *s, weida_zmq_device **out);

int weida_zmq_pull_socket_new(const weida_zmq_context *ctx,
                              const weida_zmq_socket_options *options,
                              weida_zmq_pull_socket **out);

void weida_zmq_pull_socket_drop(weida_zmq_pull_socket *s);

int weida_zmq_pull_socket_bind(const weida_zmq_pull_socket *s,
                               const char *endpoint,
                               weida_zmq_pull_socket_bind_op **out);

int weida_zmq_pull_socket_bind_op_fd(const weida_zmq_pull_socket_bind_op *op, int64_t *out);

int weida_zmq_pull_socket_bind_op_wait(const weida_zmq_pull_socket_bind_op *op,
                                       int64_t timeout_ms,
                                       weida_zmq_endpoint **out_endpoint);

void weida_zmq_pull_socket_bind_op_drop(weida_zmq_pull_socket_bind_op *op);

int weida_zmq_pull_socket_connect(const weida_zmq_pull_socket *s, const char *endpoint);

int weida_zmq_pull_socket_unbind(const weida_zmq_pull_socket *s, const char *endpoint);

int weida_zmq_pull_socket_disconnect(const weida_zmq_pull_socket *s,
                                     const char *endpoint,
                                     weida_zmq_discarded *out);

int weida_zmq_pull_socket_last_endpoint(const weida_zmq_pull_socket *s, weida_zmq_endpoint **out);

int weida_zmq_pull_socket_peer_count(const weida_zmq_pull_socket *s, uint64_t *out);

int weida_zmq_pull_socket_connections(const weida_zmq_pull_socket *s, weida_zmq_peers **out);

int weida_zmq_pull_socket_socket_type(const weida_zmq_pull_socket *s);

int weida_zmq_pull_socket_monitor(const weida_zmq_pull_socket *s,
                                  uint16_t events,
                                  weida_zmq_monitor **out);

int weida_zmq_pull_socket_close(const weida_zmq_pull_socket *s);

int weida_zmq_pull_socket_fd(const weida_zmq_pull_socket *s, int64_t *out);

int weida_zmq_pull_socket_recv(const weida_zmq_pull_socket *s,
                               int64_t timeout_ms,
                               weida_zmq_message **out);

int weida_zmq_pull_socket_as_device(const weida_zmq_pull_socket *s, weida_zmq_device **out);

void weida_zmq_device_drop(weida_zmq_device *d);

int weida_zmq_proxy_statistics_encode(const weida_zmq_proxy_statistics *s, weida_zmq_message **out);

int weida_zmq_proxy_statistics_decode(const weida_zmq_message *message,
                                      weida_zmq_proxy_statistics *out);

const char *weida_zmq_steer_command(int steer);

int weida_zmq_steer_parse(const weida_zmq_message *message, int *out);

int weida_zmq_proxy(const weida_zmq_device *frontend,
                    const weida_zmq_device *backend,
                    const weida_zmq_device *capture,
                    weida_zmq_proxy_op **out);

int weida_zmq_proxy_steerable(const weida_zmq_device *frontend,
                              const weida_zmq_device *backend,
                              const weida_zmq_device *capture,
                              const weida_zmq_device *control,
                              weida_zmq_proxy_op **out);

int weida_zmq_proxy_op_fd(const weida_zmq_proxy_op *op, int64_t *out);

int weida_zmq_proxy_op_wait(const weida_zmq_proxy_op *op,
                            int64_t timeout_ms,
                            weida_zmq_proxy_statistics *out);

void weida_zmq_proxy_op_drop(weida_zmq_proxy_op *op);

int weida_zmq_pub_socket_new(const weida_zmq_context *ctx,
                             const weida_zmq_socket_options *options,
                             weida_zmq_pub_socket **out);

void weida_zmq_pub_socket_drop(weida_zmq_pub_socket *s);

int weida_zmq_pub_socket_bind(const weida_zmq_pub_socket *s,
                              const char *endpoint,
                              weida_zmq_pub_socket_bind_op **out);

int weida_zmq_pub_socket_bind_op_fd(const weida_zmq_pub_socket_bind_op *op, int64_t *out);

int weida_zmq_pub_socket_bind_op_wait(const weida_zmq_pub_socket_bind_op *op,
                                      int64_t timeout_ms,
                                      weida_zmq_endpoint **out_endpoint);

void weida_zmq_pub_socket_bind_op_drop(weida_zmq_pub_socket_bind_op *op);

int weida_zmq_pub_socket_connect(const weida_zmq_pub_socket *s, const char *endpoint);

int weida_zmq_pub_socket_unbind(const weida_zmq_pub_socket *s, const char *endpoint);

int weida_zmq_pub_socket_disconnect(const weida_zmq_pub_socket *s,
                                    const char *endpoint,
                                    weida_zmq_discarded *out);

int weida_zmq_pub_socket_last_endpoint(const weida_zmq_pub_socket *s, weida_zmq_endpoint **out);

int weida_zmq_pub_socket_peer_count(const weida_zmq_pub_socket *s, uint64_t *out);

int weida_zmq_pub_socket_connections(const weida_zmq_pub_socket *s, weida_zmq_peers **out);

int weida_zmq_pub_socket_socket_type(const weida_zmq_pub_socket *s);

int weida_zmq_pub_socket_monitor(const weida_zmq_pub_socket *s,
                                 uint16_t events,
                                 weida_zmq_monitor **out);

int weida_zmq_pub_socket_close(const weida_zmq_pub_socket *s);

int weida_zmq_pub_socket_publish(const weida_zmq_pub_socket *s,
                                 const weida_zmq_message *message,
                                 weida_zmq_published *out);

int weida_zmq_pub_socket_subscriber_count(const weida_zmq_pub_socket *s, uint64_t *out);

int weida_zmq_pub_socket_anybody_wants(const weida_zmq_pub_socket *s,
                                       const uint8_t *data,
                                       size_t len,
                                       int *out);

int weida_zmq_pub_socket_as_device(const weida_zmq_pub_socket *s, weida_zmq_device **out);

int weida_zmq_sub_socket_new(const weida_zmq_context *ctx,
                             const weida_zmq_socket_options *options,
                             weida_zmq_sub_socket **out);

void weida_zmq_sub_socket_drop(weida_zmq_sub_socket *s);

int weida_zmq_sub_socket_bind(const weida_zmq_sub_socket *s,
                              const char *endpoint,
                              weida_zmq_sub_socket_bind_op **out);

int weida_zmq_sub_socket_bind_op_fd(const weida_zmq_sub_socket_bind_op *op, int64_t *out);

int weida_zmq_sub_socket_bind_op_wait(const weida_zmq_sub_socket_bind_op *op,
                                      int64_t timeout_ms,
                                      weida_zmq_endpoint **out_endpoint);

void weida_zmq_sub_socket_bind_op_drop(weida_zmq_sub_socket_bind_op *op);

int weida_zmq_sub_socket_connect(const weida_zmq_sub_socket *s, const char *endpoint);

int weida_zmq_sub_socket_unbind(const weida_zmq_sub_socket *s, const char *endpoint);

int weida_zmq_sub_socket_disconnect(const weida_zmq_sub_socket *s,
                                    const char *endpoint,
                                    weida_zmq_discarded *out);

int weida_zmq_sub_socket_last_endpoint(const weida_zmq_sub_socket *s, weida_zmq_endpoint **out);

int weida_zmq_sub_socket_peer_count(const weida_zmq_sub_socket *s, uint64_t *out);

int weida_zmq_sub_socket_connections(const weida_zmq_sub_socket *s, weida_zmq_peers **out);

int weida_zmq_sub_socket_socket_type(const weida_zmq_sub_socket *s);

int weida_zmq_sub_socket_monitor(const weida_zmq_sub_socket *s,
                                 uint16_t events,
                                 weida_zmq_monitor **out);

int weida_zmq_sub_socket_close(const weida_zmq_sub_socket *s);

int weida_zmq_sub_socket_fd(const weida_zmq_sub_socket *s, int64_t *out);

int weida_zmq_sub_socket_recv(const weida_zmq_sub_socket *s,
                              int64_t timeout_ms,
                              weida_zmq_message **out);

int weida_zmq_sub_socket_subscribe(const weida_zmq_sub_socket *s, const uint8_t *data, size_t len);

int weida_zmq_sub_socket_unsubscribe(const weida_zmq_sub_socket *s,
                                     const uint8_t *data,
                                     size_t len);

int weida_zmq_sub_socket_subscriptions(const weida_zmq_sub_socket *s, weida_zmq_byte_list **out);

int weida_zmq_sub_socket_as_device(const weida_zmq_sub_socket *s, weida_zmq_device **out);

int weida_zmq_req_socket_new(const weida_zmq_context *ctx,
                             const weida_zmq_socket_options *options,
                             weida_zmq_req_socket **out);

void weida_zmq_req_socket_drop(weida_zmq_req_socket *s);

int weida_zmq_req_socket_bind(const weida_zmq_req_socket *s,
                              const char *endpoint,
                              weida_zmq_req_socket_bind_op **out);

int weida_zmq_req_socket_bind_op_fd(const weida_zmq_req_socket_bind_op *op, int64_t *out);

int weida_zmq_req_socket_bind_op_wait(const weida_zmq_req_socket_bind_op *op,
                                      int64_t timeout_ms,
                                      weida_zmq_endpoint **out_endpoint);

void weida_zmq_req_socket_bind_op_drop(weida_zmq_req_socket_bind_op *op);

int weida_zmq_req_socket_connect(const weida_zmq_req_socket *s, const char *endpoint);

int weida_zmq_req_socket_unbind(const weida_zmq_req_socket *s, const char *endpoint);

int weida_zmq_req_socket_disconnect(const weida_zmq_req_socket *s,
                                    const char *endpoint,
                                    weida_zmq_discarded *out);

int weida_zmq_req_socket_last_endpoint(const weida_zmq_req_socket *s, weida_zmq_endpoint **out);

int weida_zmq_req_socket_peer_count(const weida_zmq_req_socket *s, uint64_t *out);

int weida_zmq_req_socket_connections(const weida_zmq_req_socket *s, weida_zmq_peers **out);

int weida_zmq_req_socket_socket_type(const weida_zmq_req_socket *s);

int weida_zmq_req_socket_monitor(const weida_zmq_req_socket *s,
                                 uint16_t events,
                                 weida_zmq_monitor **out);

int weida_zmq_req_socket_close(const weida_zmq_req_socket *s);

int weida_zmq_req_socket_fd(const weida_zmq_req_socket *s, int64_t *out);

int weida_zmq_req_socket_recv(const weida_zmq_req_socket *s,
                              int64_t timeout_ms,
                              weida_zmq_message **out);

int weida_zmq_req_socket_send(const weida_zmq_req_socket *s,
                              const weida_zmq_message *message,
                              weida_zmq_req_socket_send_op **out);

int weida_zmq_req_socket_send_op_fd(const weida_zmq_req_socket_send_op *op, int64_t *out);

int weida_zmq_req_socket_send_op_wait(const weida_zmq_req_socket_send_op *op, int64_t timeout_ms);

void weida_zmq_req_socket_send_op_drop(weida_zmq_req_socket_send_op *op);

int weida_zmq_req_socket_try_send(const weida_zmq_req_socket *s, const weida_zmq_message *message);

int weida_zmq_req_socket_awaiting_reply(const weida_zmq_req_socket *s, int *out);

int weida_zmq_rep_socket_new(const weida_zmq_context *ctx,
                             const weida_zmq_socket_options *options,
                             weida_zmq_rep_socket **out);

void weida_zmq_rep_socket_drop(weida_zmq_rep_socket *s);

int weida_zmq_rep_socket_bind(const weida_zmq_rep_socket *s,
                              const char *endpoint,
                              weida_zmq_rep_socket_bind_op **out);

int weida_zmq_rep_socket_bind_op_fd(const weida_zmq_rep_socket_bind_op *op, int64_t *out);

int weida_zmq_rep_socket_bind_op_wait(const weida_zmq_rep_socket_bind_op *op,
                                      int64_t timeout_ms,
                                      weida_zmq_endpoint **out_endpoint);

void weida_zmq_rep_socket_bind_op_drop(weida_zmq_rep_socket_bind_op *op);

int weida_zmq_rep_socket_connect(const weida_zmq_rep_socket *s, const char *endpoint);

int weida_zmq_rep_socket_unbind(const weida_zmq_rep_socket *s, const char *endpoint);

int weida_zmq_rep_socket_disconnect(const weida_zmq_rep_socket *s,
                                    const char *endpoint,
                                    weida_zmq_discarded *out);

int weida_zmq_rep_socket_last_endpoint(const weida_zmq_rep_socket *s, weida_zmq_endpoint **out);

int weida_zmq_rep_socket_peer_count(const weida_zmq_rep_socket *s, uint64_t *out);

int weida_zmq_rep_socket_connections(const weida_zmq_rep_socket *s, weida_zmq_peers **out);

int weida_zmq_rep_socket_socket_type(const weida_zmq_rep_socket *s);

int weida_zmq_rep_socket_monitor(const weida_zmq_rep_socket *s,
                                 uint16_t events,
                                 weida_zmq_monitor **out);

int weida_zmq_rep_socket_close(const weida_zmq_rep_socket *s);

int weida_zmq_rep_socket_fd(const weida_zmq_rep_socket *s, int64_t *out);

int weida_zmq_rep_socket_recv(const weida_zmq_rep_socket *s,
                              int64_t timeout_ms,
                              weida_zmq_message **out);

int weida_zmq_rep_socket_send(const weida_zmq_rep_socket *s,
                              const weida_zmq_message *message,
                              weida_zmq_rep_socket_send_op **out);

int weida_zmq_rep_socket_send_op_fd(const weida_zmq_rep_socket_send_op *op, int64_t *out);

int weida_zmq_rep_socket_send_op_wait(const weida_zmq_rep_socket_send_op *op,
                                      int64_t timeout_ms,
                                      int *out_sent);

void weida_zmq_rep_socket_send_op_drop(weida_zmq_rep_socket_send_op *op);

int weida_zmq_rep_socket_owes_reply(const weida_zmq_rep_socket *s, int *out);

void weida_zmq_dealer_send_drop(weida_zmq_dealer_send *s);

int weida_zmq_dealer_send_send(const weida_zmq_dealer_send *s,
                               const weida_zmq_message *message,
                               weida_zmq_dealer_send_send_op **out);

int weida_zmq_dealer_send_send_op_fd(const weida_zmq_dealer_send_send_op *op, int64_t *out);

int weida_zmq_dealer_send_send_op_wait(const weida_zmq_dealer_send_send_op *op, int64_t timeout_ms);

void weida_zmq_dealer_send_send_op_drop(weida_zmq_dealer_send_send_op *op);

int weida_zmq_dealer_send_try_send(const weida_zmq_dealer_send *s,
                                   const weida_zmq_message *message);

void weida_zmq_dealer_recv_drop(weida_zmq_dealer_recv *s);

int weida_zmq_dealer_recv_fd(const weida_zmq_dealer_recv *s, int64_t *out);

int weida_zmq_dealer_recv_recv(const weida_zmq_dealer_recv *s,
                               int64_t timeout_ms,
                               weida_zmq_message **out);

void weida_zmq_router_send_drop(weida_zmq_router_send *s);

int weida_zmq_router_send_send(const weida_zmq_router_send *s,
                               const weida_zmq_message *message,
                               weida_zmq_router_send_send_op **out);

int weida_zmq_router_send_send_op_fd(const weida_zmq_router_send_send_op *op, int64_t *out);

int weida_zmq_router_send_send_op_wait(const weida_zmq_router_send_send_op *op,
                                       int64_t timeout_ms,
                                       int *out_sent);

void weida_zmq_router_send_send_op_drop(weida_zmq_router_send_send_op *op);

int weida_zmq_router_send_try_send(const weida_zmq_router_send *s,
                                   const weida_zmq_message *message,
                                   int *out_sent);

int weida_zmq_router_send_peers(const weida_zmq_router_send *s, weida_zmq_routing_keys **out);

void weida_zmq_router_recv_drop(weida_zmq_router_recv *s);

int weida_zmq_router_recv_fd(const weida_zmq_router_recv *s, int64_t *out);

int weida_zmq_router_recv_recv(const weida_zmq_router_recv *s,
                               int64_t timeout_ms,
                               weida_zmq_message **out);

int weida_zmq_router_recv_peers(const weida_zmq_router_recv *s, weida_zmq_routing_keys **out);

void weida_zmq_pair_send_drop(weida_zmq_pair_send *s);

int weida_zmq_pair_send_send(const weida_zmq_pair_send *s,
                             const weida_zmq_message *message,
                             weida_zmq_pair_send_send_op **out);

int weida_zmq_pair_send_send_op_fd(const weida_zmq_pair_send_send_op *op, int64_t *out);

int weida_zmq_pair_send_send_op_wait(const weida_zmq_pair_send_send_op *op, int64_t timeout_ms);

void weida_zmq_pair_send_send_op_drop(weida_zmq_pair_send_send_op *op);

int weida_zmq_pair_send_try_send(const weida_zmq_pair_send *s, const weida_zmq_message *message);

void weida_zmq_pair_recv_drop(weida_zmq_pair_recv *s);

int weida_zmq_pair_recv_fd(const weida_zmq_pair_recv *s, int64_t *out);

int weida_zmq_pair_recv_recv(const weida_zmq_pair_recv *s,
                             int64_t timeout_ms,
                             weida_zmq_message **out);

void weida_zmq_xpub_publish_drop(weida_zmq_xpub_publish *s);

int weida_zmq_xpub_publish_publish(const weida_zmq_xpub_publish *s,
                                   const weida_zmq_message *message,
                                   weida_zmq_published *out);

int weida_zmq_xpub_publish_subscriber_count(const weida_zmq_xpub_publish *s, uint64_t *out);

int weida_zmq_xpub_publish_anybody_wants(const weida_zmq_xpub_publish *s,
                                         const uint8_t *data,
                                         size_t len,
                                         int *out);

void weida_zmq_xpub_recv_drop(weida_zmq_xpub_recv *s);

int weida_zmq_xpub_recv_fd(const weida_zmq_xpub_recv *s, int64_t *out);

int weida_zmq_xpub_recv_recv(const weida_zmq_xpub_recv *s,
                             int64_t timeout_ms,
                             weida_zmq_message **out);

int weida_zmq_xpub_recv_recv_forwarded(const weida_zmq_xpub_recv *s,
                                       int64_t timeout_ms,
                                       weida_zmq_message **out);

int weida_zmq_xpub_recv_subscribe(const weida_zmq_xpub_recv *s, const uint8_t *data, size_t len);

int weida_zmq_xpub_recv_unsubscribe(const weida_zmq_xpub_recv *s, const uint8_t *data, size_t len);

int weida_zmq_xpub_recv_refuse(const weida_zmq_xpub_recv *s, const char *reason);

void weida_zmq_xsub_send_drop(weida_zmq_xsub_send *s);

int weida_zmq_xsub_send_send(const weida_zmq_xsub_send *s,
                             const weida_zmq_message *message,
                             weida_zmq_published *out);

int weida_zmq_xsub_send_subscribe(const weida_zmq_xsub_send *s, const uint8_t *data, size_t len);

int weida_zmq_xsub_send_unsubscribe(const weida_zmq_xsub_send *s, const uint8_t *data, size_t len);

int weida_zmq_xsub_send_subscriptions(const weida_zmq_xsub_send *s, weida_zmq_byte_list **out);

void weida_zmq_xsub_recv_drop(weida_zmq_xsub_recv *s);

int weida_zmq_xsub_recv_fd(const weida_zmq_xsub_recv *s, int64_t *out);

int weida_zmq_xsub_recv_recv(const weida_zmq_xsub_recv *s,
                             int64_t timeout_ms,
                             weida_zmq_message **out);

int weida_zmq_subscriptions_new(uint64_t max, uint64_t max_bytes, weida_zmq_subscriptions **out);

uint64_t weida_zmq_subscriptions_max_bytes(const weida_zmq_subscriptions *s);

int weida_zmq_subscriptions_subscribe(const weida_zmq_subscriptions *s,
                                      const uint8_t *data,
                                      size_t len,
                                      int *out_first);

int weida_zmq_subscriptions_cancel(const weida_zmq_subscriptions *s,
                                   const uint8_t *data,
                                   size_t len,
                                   int *out_last);

int weida_zmq_subscriptions_matches(const weida_zmq_subscriptions *s,
                                    const uint8_t *data,
                                    size_t len);

uint64_t weida_zmq_subscriptions_len(const weida_zmq_subscriptions *s);

int weida_zmq_subscriptions_is_empty(const weida_zmq_subscriptions *s);

uint64_t weida_zmq_subscriptions_refused(const weida_zmq_subscriptions *s);

int weida_zmq_subscriptions_prefixes(const weida_zmq_subscriptions *s, weida_zmq_byte_list **out);

int weida_zmq_subscriptions_counted(const weida_zmq_subscriptions *s,
                                    weida_zmq_subscription_counts **out);

size_t weida_zmq_subscription_counts_len(const weida_zmq_subscription_counts *c);

const uint8_t *weida_zmq_subscription_counts_prefix(const weida_zmq_subscription_counts *c,
                                                    size_t index,
                                                    size_t *len_out);

uint64_t weida_zmq_subscription_counts_count(const weida_zmq_subscription_counts *c, size_t index);

void weida_zmq_subscription_counts_drop(weida_zmq_subscription_counts *c);

void weida_zmq_subscriptions_drop(weida_zmq_subscriptions *s);

int weida_zmq_subscription_write_message_form(int subscribe,
                                              const uint8_t *data,
                                              size_t len,
                                              weida_zmq_message **out);

int weida_zmq_subscription_read_message_form(const uint8_t *data,
                                             size_t len,
                                             int *out_subscribe,
                                             const uint8_t **out_prefix,
                                             size_t *out_prefix_len);

uint64_t weida_zmq_upstream_share(uint64_t capacity);

int weida_zmq_xpub_socket_new(const weida_zmq_context *ctx,
                              const weida_zmq_socket_options *options,
                              weida_zmq_xpub_socket **out);

void weida_zmq_xpub_socket_drop(weida_zmq_xpub_socket *s);

int weida_zmq_xpub_socket_bind(const weida_zmq_xpub_socket *s,
                               const char *endpoint,
                               weida_zmq_xpub_socket_bind_op **out);

int weida_zmq_xpub_socket_bind_op_fd(const weida_zmq_xpub_socket_bind_op *op, int64_t *out);

int weida_zmq_xpub_socket_bind_op_wait(const weida_zmq_xpub_socket_bind_op *op,
                                       int64_t timeout_ms,
                                       weida_zmq_endpoint **out_endpoint);

void weida_zmq_xpub_socket_bind_op_drop(weida_zmq_xpub_socket_bind_op *op);

int weida_zmq_xpub_socket_connect(const weida_zmq_xpub_socket *s, const char *endpoint);

int weida_zmq_xpub_socket_unbind(const weida_zmq_xpub_socket *s, const char *endpoint);

int weida_zmq_xpub_socket_disconnect(const weida_zmq_xpub_socket *s,
                                     const char *endpoint,
                                     weida_zmq_discarded *out);

int weida_zmq_xpub_socket_last_endpoint(const weida_zmq_xpub_socket *s, weida_zmq_endpoint **out);

int weida_zmq_xpub_socket_peer_count(const weida_zmq_xpub_socket *s, uint64_t *out);

int weida_zmq_xpub_socket_connections(const weida_zmq_xpub_socket *s, weida_zmq_peers **out);

int weida_zmq_xpub_socket_socket_type(const weida_zmq_xpub_socket *s);

int weida_zmq_xpub_socket_monitor(const weida_zmq_xpub_socket *s,
                                  uint16_t events,
                                  weida_zmq_monitor **out);

int weida_zmq_xpub_socket_close(const weida_zmq_xpub_socket *s);

int weida_zmq_xpub_socket_fd(const weida_zmq_xpub_socket *s, int64_t *out);

int weida_zmq_xpub_socket_recv(const weida_zmq_xpub_socket *s,
                               int64_t timeout_ms,
                               weida_zmq_message **out);

int weida_zmq_xpub_socket_recv_forwarded(const weida_zmq_xpub_socket *s,
                                         int64_t timeout_ms,
                                         weida_zmq_message **out);

int weida_zmq_xpub_socket_publish(const weida_zmq_xpub_socket *s,
                                  const weida_zmq_message *message,
                                  weida_zmq_published *out);

int weida_zmq_xpub_socket_subscriber_count(const weida_zmq_xpub_socket *s, uint64_t *out);

int weida_zmq_xpub_socket_anybody_wants(const weida_zmq_xpub_socket *s,
                                        const uint8_t *data,
                                        size_t len,
                                        int *out);

int weida_zmq_xpub_socket_subscribe(const weida_zmq_xpub_socket *s,
                                    const uint8_t *data,
                                    size_t len);

int weida_zmq_xpub_socket_unsubscribe(const weida_zmq_xpub_socket *s,
                                      const uint8_t *data,
                                      size_t len);

int weida_zmq_xpub_socket_refuse(const weida_zmq_xpub_socket *s, const char *reason);

int weida_zmq_xpub_socket_split(weida_zmq_xpub_socket *s,
                                weida_zmq_xpub_publish **out_publish,
                                weida_zmq_xpub_recv **out_recv);

int weida_zmq_xpub_socket_as_device(const weida_zmq_xpub_socket *s, weida_zmq_device **out);

int weida_zmq_xsub_socket_new(const weida_zmq_context *ctx,
                              const weida_zmq_socket_options *options,
                              weida_zmq_xsub_socket **out);

void weida_zmq_xsub_socket_drop(weida_zmq_xsub_socket *s);

int weida_zmq_xsub_socket_bind(const weida_zmq_xsub_socket *s,
                               const char *endpoint,
                               weida_zmq_xsub_socket_bind_op **out);

int weida_zmq_xsub_socket_bind_op_fd(const weida_zmq_xsub_socket_bind_op *op, int64_t *out);

int weida_zmq_xsub_socket_bind_op_wait(const weida_zmq_xsub_socket_bind_op *op,
                                       int64_t timeout_ms,
                                       weida_zmq_endpoint **out_endpoint);

void weida_zmq_xsub_socket_bind_op_drop(weida_zmq_xsub_socket_bind_op *op);

int weida_zmq_xsub_socket_connect(const weida_zmq_xsub_socket *s, const char *endpoint);

int weida_zmq_xsub_socket_unbind(const weida_zmq_xsub_socket *s, const char *endpoint);

int weida_zmq_xsub_socket_disconnect(const weida_zmq_xsub_socket *s,
                                     const char *endpoint,
                                     weida_zmq_discarded *out);

int weida_zmq_xsub_socket_last_endpoint(const weida_zmq_xsub_socket *s, weida_zmq_endpoint **out);

int weida_zmq_xsub_socket_peer_count(const weida_zmq_xsub_socket *s, uint64_t *out);

int weida_zmq_xsub_socket_connections(const weida_zmq_xsub_socket *s, weida_zmq_peers **out);

int weida_zmq_xsub_socket_socket_type(const weida_zmq_xsub_socket *s);

int weida_zmq_xsub_socket_monitor(const weida_zmq_xsub_socket *s,
                                  uint16_t events,
                                  weida_zmq_monitor **out);

int weida_zmq_xsub_socket_close(const weida_zmq_xsub_socket *s);

int weida_zmq_xsub_socket_fd(const weida_zmq_xsub_socket *s, int64_t *out);

int weida_zmq_xsub_socket_recv(const weida_zmq_xsub_socket *s,
                               int64_t timeout_ms,
                               weida_zmq_message **out);

int weida_zmq_xsub_socket_send(const weida_zmq_xsub_socket *s,
                               const weida_zmq_message *message,
                               weida_zmq_published *out);

int weida_zmq_xsub_socket_subscribe(const weida_zmq_xsub_socket *s,
                                    const uint8_t *data,
                                    size_t len);

int weida_zmq_xsub_socket_unsubscribe(const weida_zmq_xsub_socket *s,
                                      const uint8_t *data,
                                      size_t len);

int weida_zmq_xsub_socket_subscriptions(const weida_zmq_xsub_socket *s, weida_zmq_byte_list **out);

int weida_zmq_xsub_socket_split(weida_zmq_xsub_socket *s,
                                weida_zmq_xsub_send **out_send,
                                weida_zmq_xsub_recv **out_recv);

int weida_zmq_xsub_socket_as_device(const weida_zmq_xsub_socket *s, weida_zmq_device **out);

const char *weida_zmq_zap_endpoint(void);

const char *weida_zmq_zap_name(void);

const char *weida_zmq_zap_version(void);

int weida_zmq_zap_status_parse(const uint8_t *data, size_t len);

const char *weida_zmq_zap_status_code(int status);

int weida_zmq_zap_status_is_allowed(int status);

int weida_zmq_zap_request_decode(const weida_zmq_message *message, weida_zmq_zap_request **out);

const uint8_t *weida_zmq_zap_request_request_id(const weida_zmq_zap_request *r, size_t *len_out);

const char *weida_zmq_zap_request_domain(const weida_zmq_zap_request *r, size_t *len_out);

const char *weida_zmq_zap_request_address(const weida_zmq_zap_request *r, size_t *len_out);

const uint8_t *weida_zmq_zap_request_identity(const weida_zmq_zap_request *r, size_t *len_out);

const char *weida_zmq_zap_request_mechanism(const weida_zmq_zap_request *r, size_t *len_out);

size_t weida_zmq_zap_request_credential_count(const weida_zmq_zap_request *r);

const uint8_t *weida_zmq_zap_request_credential(const weida_zmq_zap_request *r,
                                                size_t index,
                                                size_t *len_out);

int weida_zmq_zap_request_plain_credentials(const weida_zmq_zap_request *r,
                                            const uint8_t **out_user,
                                            size_t *out_user_len,
                                            const uint8_t **out_password,
                                            size_t *out_password_len);

int weida_zmq_zap_request_local_principal(const weida_zmq_zap_request *r,
                                          uint32_t *out_uid,
                                          uint32_t *out_gid,
                                          int64_t *out_pid);

void weida_zmq_zap_request_drop(weida_zmq_zap_request *r);

int weida_zmq_zap_reply_allowed(const uint8_t *request_id,
                                size_t request_id_len,
                                const char *user_id,
                                const uint8_t *metadata,
                                size_t metadata_len,
                                weida_zmq_zap_reply **out);

int weida_zmq_zap_reply_refused(const uint8_t *request_id,
                                size_t request_id_len,
                                int status,
                                const char *text,
                                weida_zmq_zap_reply **out);

int weida_zmq_zap_reply_encode(const weida_zmq_zap_reply *r, weida_zmq_message **out);

int weida_zmq_zap_reply_decode(const weida_zmq_message *message, weida_zmq_zap_reply **out);

const uint8_t *weida_zmq_zap_reply_request_id(const weida_zmq_zap_reply *r, size_t *len_out);

int weida_zmq_zap_reply_status(const weida_zmq_zap_reply *r);

const char *weida_zmq_zap_reply_text(const weida_zmq_zap_reply *r, size_t *len_out);

const char *weida_zmq_zap_reply_user_id(const weida_zmq_zap_reply *r, size_t *len_out);

const uint8_t *weida_zmq_zap_reply_metadata(const weida_zmq_zap_reply *r, size_t *len_out);

void weida_zmq_zap_reply_drop(weida_zmq_zap_reply *r);
