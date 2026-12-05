#define WEIDA_HTTP_EIO 1

#define WEIDA_HTTP_ERUNTIME 2

#define WEIDA_HTTP_EDECODE 3

#define WEIDA_HTTP_EENCODE 4

#define WEIDA_HTTP_ETLS 5

#define WEIDA_HTTP_ETIMEOUT 6

#define WEIDA_HTTP_EPROTOCOL 7

#define WEIDA_HTTP_ERESET 8

#define WEIDA_HTTP_EGOING_AWAY 9

#define WEIDA_HTTP_ECONNECTION_CLOSED 10

#define WEIDA_HTTP_ETOO_LARGE 11

#define WEIDA_HTTP_EUNSUPPORTED 12

#define WEIDA_HTTP_ECONFIGURATION 13

#define WEIDA_HTTP_EINVALID_URL 14

#define WEIDA_HTTP_EAGAIN 100

#define WEIDA_HTTP_EINTR 101

#define WEIDA_HTTP_EINVAL 102

#define WEIDA_HTTP_ECLOSED 103

#define WEIDA_HTTP_EPANIC 104

#define WEIDA_HTTP_POLLIN 1

#define WEIDA_HTTP_TLS_VERIFY_PEER 0

#define WEIDA_HTTP_TLS_VERIFY_NONE 1

#define WEIDA_HTTP_CLIENT_AUTH_NONE 0

#define WEIDA_HTTP_CLIENT_AUTH_OPTIONAL 1

#define WEIDA_HTTP_CLIENT_AUTH_REQUIRED 2

#define WEIDA_HTTP_PROTOCOL_AUTO 0

#define WEIDA_HTTP_PROTOCOL_HTTP1 1

#define WEIDA_HTTP_PROTOCOL_HTTP2 2

#define WEIDA_HTTP_PROTOCOL_HTTP3 3

#define WEIDA_HTTP_VERSION_HTTP11 0

#define WEIDA_HTTP_VERSION_HTTP2 1

#define WEIDA_HTTP_VERSION_HTTP3 2

#define WEIDA_HTTP_SCHEME_HTTP 0

#define WEIDA_HTTP_SCHEME_HTTPS 1

#define WEIDA_HTTP_STATUS_OK 200

#define WEIDA_HTTP_STATUS_NO_CONTENT 204

#define WEIDA_HTTP_STATUS_BAD_REQUEST 400

#define WEIDA_HTTP_STATUS_NOT_FOUND 404

#define WEIDA_HTTP_STATUS_INTERNAL_SERVER_ERROR 500

#define WEIDA_HTTP_STATUS_NOT_IMPLEMENTED 501

#define WEIDA_HTTP_DEFAULT_MAX_HEAD_BYTES 65536

#define WEIDA_HTTP_DEFAULT_MAX_FIELDS 128

#define WEIDA_HTTP_DEFAULT_MAX_CHUNK_LINE 1024

#define WEIDA_HTTP_DEFAULT_MAX_FRAME_SIZE 16384

typedef struct weida_http_body_reader weida_http_body_reader;

typedef struct weida_http_body_reader_collect_op weida_http_body_reader_collect_op;

typedef struct weida_http_body_writer weida_http_body_writer;

typedef struct weida_http_body_writer_finish_op weida_http_body_writer_finish_op;

typedef struct weida_http_body_writer_write_op weida_http_body_writer_write_op;

typedef struct weida_http_chunk weida_http_chunk;

typedef struct weida_http_client weida_http_client;

typedef struct weida_http_client_open_op weida_http_client_open_op;

typedef struct weida_http_client_options weida_http_client_options;

typedef struct weida_http_client_request_op weida_http_client_request_op;

typedef struct weida_http_context weida_http_context;

typedef struct weida_http_exchange weida_http_exchange;

typedef struct weida_http_field_list weida_http_field_list;

typedef struct weida_http_fields weida_http_fields;

typedef struct weida_http_limits weida_http_limits;

typedef struct weida_http_open_request weida_http_open_request;

typedef struct weida_http_open_request_finish_op weida_http_open_request_finish_op;

typedef struct weida_http_open_request_write_op weida_http_open_request_write_op;

typedef struct weida_http_responder weida_http_responder;

typedef struct weida_http_responder_respond_bytes_op weida_http_responder_respond_bytes_op;

typedef struct weida_http_responder_respond_op weida_http_responder_respond_op;

typedef struct weida_http_response weida_http_response;

typedef struct weida_http_server weida_http_server;

typedef struct weida_http_server_bind_quic_op weida_http_server_bind_quic_op;

typedef struct weida_http_server_bind_tcp_op weida_http_server_bind_tcp_op;

typedef struct weida_http_server_bind_tls_op weida_http_server_bind_tls_op;

typedef struct weida_http_server_close_op weida_http_server_close_op;

typedef struct weida_http_server_options weida_http_server_options;

typedef struct weida_http_text weida_http_text;

typedef struct weida_http_tls_client weida_http_tls_client;

typedef struct weida_http_tls_server weida_http_tls_server;

typedef struct weida_http_url weida_http_url;

typedef struct {
  int64_t fd;
  int16_t events;
  int16_t revents;
} weida_http_poll_item;

int weida_http_body_reader_fd(const weida_http_body_reader *r, int64_t *out);

int weida_http_body_reader_chunk(const weida_http_body_reader *r,
                                 int64_t timeout_ms,
                                 weida_http_chunk **out);

int weida_http_body_reader_content_length(const weida_http_body_reader *r, uint64_t *out);

int weida_http_body_reader_trailers(const weida_http_body_reader *r, weida_http_field_list **out);

int weida_http_body_reader_collect(const weida_http_body_reader *r,
                                   uint64_t max,
                                   weida_http_body_reader_collect_op **out);

int weida_http_body_reader_collect_op_fd(const weida_http_body_reader_collect_op *op, int64_t *out);

int weida_http_body_reader_collect_op_wait(const weida_http_body_reader_collect_op *op,
                                           int64_t timeout_ms,
                                           weida_http_chunk **out);

void weida_http_body_reader_collect_op_drop(weida_http_body_reader_collect_op *op);

void weida_http_body_reader_drop(weida_http_body_reader *r);

int weida_http_body_writer_write(const weida_http_body_writer *w,
                                 const uint8_t *data,
                                 size_t len,
                                 weida_http_body_writer_write_op **out);

int weida_http_body_writer_write_op_fd(const weida_http_body_writer_write_op *op, int64_t *out);

int weida_http_body_writer_write_op_wait(const weida_http_body_writer_write_op *op,
                                         int64_t timeout_ms);

void weida_http_body_writer_write_op_drop(weida_http_body_writer_write_op *op);

int weida_http_body_writer_finish(const weida_http_body_writer *w,
                                  weida_http_body_writer_finish_op **out);

int weida_http_body_writer_finish_with_trailers(const weida_http_body_writer *w,
                                                const weida_http_fields *trailers,
                                                weida_http_body_writer_finish_op **out);

int weida_http_body_writer_finish_op_fd(const weida_http_body_writer_finish_op *op, int64_t *out);

int weida_http_body_writer_finish_op_wait(const weida_http_body_writer_finish_op *op,
                                          int64_t timeout_ms);

void weida_http_body_writer_finish_op_drop(weida_http_body_writer_finish_op *op);

void weida_http_body_writer_drop(weida_http_body_writer *w);

int weida_http_client_new(const weida_http_context *ctx,
                          const weida_http_client_options *options,
                          weida_http_client **out);

void weida_http_client_drop(weida_http_client *c);

int weida_http_client_request(const weida_http_client *c,
                              const char *method,
                              const char *url,
                              const weida_http_fields *fields,
                              const uint8_t *body,
                              size_t len,
                              weida_http_client_request_op **out);

int weida_http_client_request_op_fd(const weida_http_client_request_op *op, int64_t *out);

int weida_http_client_request_op_wait(const weida_http_client_request_op *op,
                                      int64_t timeout_ms,
                                      weida_http_response **out);

void weida_http_client_request_op_drop(weida_http_client_request_op *op);

int weida_http_client_open(const weida_http_client *c,
                           const char *method,
                           const char *url,
                           const weida_http_fields *fields,
                           weida_http_client_open_op **out);

int weida_http_client_open_op_fd(const weida_http_client_open_op *op, int64_t *out);

int weida_http_client_open_op_wait(const weida_http_client_open_op *op,
                                   int64_t timeout_ms,
                                   weida_http_open_request **out);

void weida_http_client_open_op_drop(weida_http_client_open_op *op);

int weida_http_context_owned(uint64_t worker_threads, weida_http_context **out);

void weida_http_context_drop(weida_http_context *ctx);

const char *weida_http_exchange_method(const weida_http_exchange *e, size_t *len_out);

int weida_http_exchange_scheme(const weida_http_exchange *e);

const char *weida_http_exchange_authority(const weida_http_exchange *e, size_t *len_out);

const char *weida_http_exchange_path(const weida_http_exchange *e, size_t *len_out);

int weida_http_exchange_version(const weida_http_exchange *e);

const char *weida_http_exchange_peer(const weida_http_exchange *e, size_t *len_out);

int weida_http_exchange_fields(const weida_http_exchange *e, weida_http_field_list **out);

int weida_http_exchange_take_body(const weida_http_exchange *e, weida_http_body_reader **out);

int weida_http_exchange_take_responder(const weida_http_exchange *e, weida_http_responder **out);

void weida_http_exchange_drop(weida_http_exchange *e);

int weida_http_responder_respond(const weida_http_responder *r,
                                 uint16_t status,
                                 const weida_http_fields *fields,
                                 weida_http_responder_respond_op **out);

int weida_http_responder_respond_op_fd(const weida_http_responder_respond_op *op, int64_t *out);

int weida_http_responder_respond_op_wait(const weida_http_responder_respond_op *op,
                                         int64_t timeout_ms,
                                         weida_http_body_writer **out);

void weida_http_responder_respond_op_drop(weida_http_responder_respond_op *op);

int weida_http_responder_respond_bytes(const weida_http_responder *r,
                                       uint16_t status,
                                       const weida_http_fields *fields,
                                       const uint8_t *body,
                                       size_t len,
                                       weida_http_responder_respond_bytes_op **out);

int weida_http_responder_respond_bytes_op_fd(const weida_http_responder_respond_bytes_op *op,
                                             int64_t *out);

int weida_http_responder_respond_bytes_op_wait(const weida_http_responder_respond_bytes_op *op,
                                               int64_t timeout_ms);

void weida_http_responder_respond_bytes_op_drop(weida_http_responder_respond_bytes_op *op);

void weida_http_responder_drop(weida_http_responder *r);

int weida_http_fields_new(weida_http_fields **out);

void weida_http_fields_drop(weida_http_fields *h);

int weida_http_fields_insert(const weida_http_fields *h,
                             const char *name,
                             const uint8_t *value,
                             size_t len);

int weida_http_fields_append(const weida_http_fields *h,
                             const char *name,
                             const uint8_t *value,
                             size_t len);

int weida_http_fields_append_sensitive(const weida_http_fields *h,
                                       const char *name,
                                       const uint8_t *value,
                                       size_t len);

int weida_http_fields_remove(const weida_http_fields *h, const char *name);

size_t weida_http_fields_len(const weida_http_fields *h);

int weida_http_fields_snapshot(const weida_http_fields *h, weida_http_field_list **out);

size_t weida_http_field_list_len(const weida_http_field_list *l);

const char *weida_http_field_list_name_at(const weida_http_field_list *l,
                                          size_t index,
                                          size_t *len_out);

const uint8_t *weida_http_field_list_value_at(const weida_http_field_list *l,
                                              size_t index,
                                              size_t *len_out);

const uint8_t *weida_http_field_list_get(const weida_http_field_list *l,
                                         const char *name,
                                         size_t *len_out);

int weida_http_field_list_count(const weida_http_field_list *l, const char *name);

const uint8_t *weida_http_field_list_get_nth(const weida_http_field_list *l,
                                             const char *name,
                                             size_t n,
                                             size_t *len_out);

void weida_http_field_list_drop(weida_http_field_list *l);

const char *weida_http_version(void);

const char *weida_http_strerror(int code);

const char *weida_http_last_error_message(void);

int weida_http_last_error_os_code(void);

int weida_http_last_error_reason(void);

const char *weida_http_last_error_condition(void);

int64_t weida_http_last_error_max(void);

int weida_http_poll(weida_http_poll_item *items, size_t n, int64_t timeout_ms);

int weida_http_limits_new(weida_http_limits **out);

int weida_http_limits_set_max_head_bytes(const weida_http_limits *l, uint64_t v);

int weida_http_limits_set_max_fields(const weida_http_limits *l, uint64_t v);

int weida_http_limits_set_max_chunk_line(const weida_http_limits *l, uint64_t v);

int weida_http_limits_set_max_frame_size(const weida_http_limits *l, uint32_t v);

void weida_http_limits_drop(weida_http_limits *l);

int weida_http_client_options_new(weida_http_client_options **out);

int weida_http_client_options_set_tls(const weida_http_client_options *o,
                                      const weida_http_tls_client *tls);

int weida_http_client_options_set_protocol(const weida_http_client_options *o, int protocol_);

int weida_http_client_options_set_connect_timeout_ms(const weida_http_client_options *o,
                                                     uint64_t v);

int weida_http_client_options_set_idle_timeout_ms(const weida_http_client_options *o, uint64_t v);

int weida_http_client_options_set_max_idle_per_origin(const weida_http_client_options *o,
                                                      uint64_t v);

int weida_http_client_options_set_max_resolved_addresses(const weida_http_client_options *o,
                                                         uint64_t v);

int weida_http_client_options_set_stream_window(const weida_http_client_options *o, uint32_t v);

int weida_http_client_options_set_connection_window(const weida_http_client_options *o, uint32_t v);

int weida_http_client_options_set_limits(const weida_http_client_options *o,
                                         const weida_http_limits *limits);

int weida_http_client_options_validate(const weida_http_client_options *o);

void weida_http_client_options_drop(weida_http_client_options *o);

int weida_http_server_options_new(weida_http_server_options **out);

int weida_http_server_options_set_max_connections(const weida_http_server_options *o, uint64_t v);

int weida_http_server_options_set_accept_queue(const weida_http_server_options *o, uint64_t v);

int weida_http_server_options_set_max_concurrent_streams(const weida_http_server_options *o,
                                                         uint32_t v);

int weida_http_server_options_set_header_timeout_ms(const weida_http_server_options *o, uint64_t v);

int weida_http_server_options_set_idle_timeout_ms(const weida_http_server_options *o, uint64_t v);

int weida_http_server_options_set_close_timeout_ms(const weida_http_server_options *o, uint64_t v);

int weida_http_server_options_set_stream_window(const weida_http_server_options *o, uint32_t v);

int weida_http_server_options_set_connection_window(const weida_http_server_options *o, uint32_t v);

int weida_http_server_options_set_limits(const weida_http_server_options *o,
                                         const weida_http_limits *limits);

int weida_http_server_options_validate(const weida_http_server_options *o);

void weida_http_server_options_drop(weida_http_server_options *o);

const char *weida_http_text_data(const weida_http_text *t, size_t *len_out);

void weida_http_text_drop(weida_http_text *t);

const uint8_t *weida_http_chunk_data(const weida_http_chunk *c, size_t *len_out);

size_t weida_http_chunk_len(const weida_http_chunk *c);

void weida_http_chunk_drop(weida_http_chunk *c);

int weida_http_open_request_write(const weida_http_open_request *o,
                                  const uint8_t *data,
                                  size_t len,
                                  weida_http_open_request_write_op **out);

int weida_http_open_request_write_op_fd(const weida_http_open_request_write_op *op, int64_t *out);

int weida_http_open_request_write_op_wait(const weida_http_open_request_write_op *op,
                                          int64_t timeout_ms);

void weida_http_open_request_write_op_drop(weida_http_open_request_write_op *op);

int weida_http_open_request_finish(const weida_http_open_request *o,
                                   weida_http_open_request_finish_op **out);

int weida_http_open_request_finish_with_trailers(const weida_http_open_request *o,
                                                 const weida_http_fields *trailers,
                                                 weida_http_open_request_finish_op **out);

int weida_http_open_request_finish_op_fd(const weida_http_open_request_finish_op *op, int64_t *out);

int weida_http_open_request_finish_op_wait(const weida_http_open_request_finish_op *op,
                                           int64_t timeout_ms,
                                           weida_http_response **out);

void weida_http_open_request_finish_op_drop(weida_http_open_request_finish_op *op);

void weida_http_open_request_drop(weida_http_open_request *o);

int weida_http_response_status(const weida_http_response *r);

int weida_http_response_version(const weida_http_response *r);

int weida_http_response_fields(const weida_http_response *r, weida_http_field_list **out);

int weida_http_response_take_body(const weida_http_response *r, weida_http_body_reader **out);

void weida_http_response_drop(weida_http_response *r);

int weida_http_server_new(const weida_http_context *ctx,
                          const weida_http_server_options *options,
                          weida_http_server **out);

int weida_http_server_fd(const weida_http_server *s, int64_t *out);

int weida_http_server_accept(const weida_http_server *s,
                             int64_t timeout_ms,
                             weida_http_exchange **out);

int weida_http_server_bind_tcp(const weida_http_server *s,
                               const char *addr,
                               weida_http_server_bind_tcp_op **out);

int weida_http_server_bind_tcp_op_fd(const weida_http_server_bind_tcp_op *op, int64_t *out);

int weida_http_server_bind_tcp_op_wait(const weida_http_server_bind_tcp_op *op,
                                       int64_t timeout_ms,
                                       uint16_t *out_port,
                                       weida_http_text **out_address);

void weida_http_server_bind_tcp_op_drop(weida_http_server_bind_tcp_op *op);

int weida_http_server_bind_tls(const weida_http_server *s,
                               const char *addr,
                               const weida_http_tls_server *tls,
                               weida_http_server_bind_tls_op **out);

int weida_http_server_bind_tls_op_fd(const weida_http_server_bind_tls_op *op, int64_t *out);

int weida_http_server_bind_tls_op_wait(const weida_http_server_bind_tls_op *op,
                                       int64_t timeout_ms,
                                       uint16_t *out_port,
                                       weida_http_text **out_address);

void weida_http_server_bind_tls_op_drop(weida_http_server_bind_tls_op *op);

int weida_http_server_bind_quic(const weida_http_server *s,
                                const char *addr,
                                const weida_http_tls_server *tls,
                                weida_http_server_bind_quic_op **out);

int weida_http_server_bind_quic_op_fd(const weida_http_server_bind_quic_op *op, int64_t *out);

int weida_http_server_bind_quic_op_wait(const weida_http_server_bind_quic_op *op,
                                        int64_t timeout_ms,
                                        uint16_t *out_port,
                                        weida_http_text **out_address);

void weida_http_server_bind_quic_op_drop(weida_http_server_bind_quic_op *op);

int weida_http_server_close(const weida_http_server *s, weida_http_server_close_op **out);

int weida_http_server_close_op_fd(const weida_http_server_close_op *op, int64_t *out);

int weida_http_server_close_op_wait(const weida_http_server_close_op *op, int64_t timeout_ms);

void weida_http_server_close_op_drop(weida_http_server_close_op *op);

void weida_http_server_drop(weida_http_server *s);

int weida_http_tls_client_new(weida_http_tls_client **out);

int weida_http_tls_client_add_anchors_pem(const weida_http_tls_client *b,
                                          const uint8_t *pem,
                                          size_t len);

int weida_http_tls_client_add_anchors_path(const weida_http_tls_client *b, const char *path);

int weida_http_tls_client_set_identity_pem(const weida_http_tls_client *b,
                                           const uint8_t *chain,
                                           size_t chain_len,
                                           const uint8_t *key,
                                           size_t key_len);

int weida_http_tls_client_set_verify(const weida_http_tls_client *b, int verify);

void weida_http_tls_client_drop(weida_http_tls_client *b);

int weida_http_tls_server_new(weida_http_tls_server **out);

int weida_http_tls_server_set_identity_pem(const weida_http_tls_server *b,
                                           const uint8_t *chain,
                                           size_t chain_len,
                                           const uint8_t *key,
                                           size_t key_len);

int weida_http_tls_server_add_client_anchors_pem(const weida_http_tls_server *b,
                                                 const uint8_t *pem,
                                                 size_t len);

int weida_http_tls_server_set_client_auth(const weida_http_tls_server *b, int auth);

void weida_http_tls_server_drop(weida_http_tls_server *b);

int weida_http_url_parse(const char *input, weida_http_url **out);

int weida_http_url_scheme(const weida_http_url *u);

const char *weida_http_url_host(const weida_http_url *u, size_t *len_out);

int weida_http_url_port(const weida_http_url *u);

const char *weida_http_url_path_and_query(const weida_http_url *u, size_t *len_out);

const char *weida_http_url_authority(const weida_http_url *u, size_t *len_out);

void weida_http_url_drop(weida_http_url *u);

int weida_http_status_is_informational(uint16_t code);

int weida_http_status_is_success(uint16_t code);

int weida_http_status_is_redirection(uint16_t code);
