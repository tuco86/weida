#define WEIDA_MQTT_AUTH_CHALLENGE 0

#define WEIDA_MQTT_AUTH_FINISH 1

#define WEIDA_MQTT_ECONNECTION_REFUSED 1

#define WEIDA_MQTT_ESERVER_DISCONNECTED 2

#define WEIDA_MQTT_ECONNECTION_CLOSED 3

#define WEIDA_MQTT_EUNAVAILABLE 4

#define WEIDA_MQTT_EUNEXPECTED_PACKET 5

#define WEIDA_MQTT_EAUTHENTICATION_METHOD_MISMATCH 6

#define WEIDA_MQTT_EAUTHENTICATION_FAILED 7

#define WEIDA_MQTT_ESESSION_PRESENT_WITHOUT_STATE 8

#define WEIDA_MQTT_EQUOTA_EXHAUSTED 9

#define WEIDA_MQTT_ERECEIVE_MAXIMUM_EXCEEDED 10

#define WEIDA_MQTT_EINVALID_TOPIC 11

#define WEIDA_MQTT_EACKNOWLEDGEMENT_LENGTH_MISMATCH 12

#define WEIDA_MQTT_EPROTOCOL 13

#define WEIDA_MQTT_EENCODE 14

#define WEIDA_MQTT_ECONFIGURATION 15

#define WEIDA_MQTT_ETIMEOUT 16

#define WEIDA_MQTT_ENOT_CONNECTED 17

#define WEIDA_MQTT_EIO 18

#define WEIDA_MQTT_ERUNTIME 19

#define WEIDA_MQTT_EVENT_DISCONNECTED 0

#define WEIDA_MQTT_EVENT_DELIVERED 1

#define WEIDA_MQTT_EVENT_COMPLETED 2

#define WEIDA_MQTT_EVENT_ABANDONED 3

#define WEIDA_MQTT_EVENT_UNKNOWN -1

#define WEIDA_MQTT_DEFAULT_RECEIVE_MAXIMUM 65535

#define WEIDA_MQTT_DEFAULT_TOPIC_ALIAS_MAXIMUM 0

#define WEIDA_MQTT_MAX_PACKET_SIZE 268435460

#define WEIDA_MQTT_MAX_TOPIC_BYTES 65535

#define WEIDA_MQTT_MAX_KEEP_ALIVE_MS 65535000

#define WEIDA_MQTT_MAX_INTERVAL_MS 4294967295000

#define WEIDA_MQTT_MAX_TIMEOUT_MS 31536000000

#define WEIDA_MQTT_EAGAIN 100

#define WEIDA_MQTT_EINTR 101

#define WEIDA_MQTT_EINVAL 102

#define WEIDA_MQTT_ECLOSED 103

#define WEIDA_MQTT_EPANIC 104

#define WEIDA_MQTT_POLLIN 1

#define WEIDA_MQTT_ORIGIN_RETAINED 0

#define WEIDA_MQTT_ORIGIN_LIVE 1

#define WEIDA_MQTT_ORIGIN_UNKNOWABLE 2

#define WEIDA_MQTT_TLS_VERIFY_PEER 0

#define WEIDA_MQTT_TLS_VERIFY_NONE 1

#define WEIDA_MQTT_QOS_AT_MOST_ONCE 0

#define WEIDA_MQTT_QOS_AT_LEAST_ONCE 1

#define WEIDA_MQTT_QOS_EXACTLY_ONCE 2

#define WEIDA_MQTT_RETAIN_HANDLING_SEND_AT_SUBSCRIBE 0

#define WEIDA_MQTT_RETAIN_HANDLING_SEND_IF_NEW 1

#define WEIDA_MQTT_RETAIN_HANDLING_DO_NOT_SEND 2

#define WEIDA_MQTT_PAYLOAD_FORMAT_UNSPECIFIED 0

#define WEIDA_MQTT_PAYLOAD_FORMAT_UTF8 1

#define WEIDA_MQTT_COMPLETION_SENT 0

#define WEIDA_MQTT_COMPLETION_ACKNOWLEDGED 1

#define WEIDA_MQTT_COMPLETION_REFUSED 2

#define WEIDA_MQTT_COMPLETION_COMPLETE 3

#define WEIDA_MQTT_RESUMPTION_RESUMED 0

#define WEIDA_MQTT_RESUMPTION_FRESH 1

#define WEIDA_MQTT_RESUMPTION_DISCARDED 2

#define WEIDA_MQTT_FEATURE_RETAIN 0

#define WEIDA_MQTT_FEATURE_QOS_0 1

#define WEIDA_MQTT_FEATURE_QOS_1 2

#define WEIDA_MQTT_FEATURE_QOS_2 3

#define WEIDA_MQTT_FEATURE_WILDCARD_SUBSCRIPTION 4

#define WEIDA_MQTT_FEATURE_SUBSCRIPTION_IDENTIFIER 5

#define WEIDA_MQTT_FEATURE_SHARED_SUBSCRIPTION 6

#define WEIDA_MQTT_FEATURE_TOPIC_ALIAS 7

#define WEIDA_MQTT_CONNECT_SUCCESS 0

#define WEIDA_MQTT_CONNECT_UNSPECIFIED_ERROR 128

#define WEIDA_MQTT_CONNECT_MALFORMED_PACKET 129

#define WEIDA_MQTT_CONNECT_PROTOCOL_ERROR 130

#define WEIDA_MQTT_CONNECT_IMPLEMENTATION_SPECIFIC_ERROR 131

#define WEIDA_MQTT_CONNECT_UNSUPPORTED_PROTOCOL_VERSION 132

#define WEIDA_MQTT_CONNECT_CLIENT_IDENTIFIER_NOT_VALID 133

#define WEIDA_MQTT_CONNECT_BAD_USER_NAME_OR_PASSWORD 134

#define WEIDA_MQTT_CONNECT_NOT_AUTHORIZED 135

#define WEIDA_MQTT_CONNECT_SERVER_UNAVAILABLE 136

#define WEIDA_MQTT_CONNECT_SERVER_BUSY 137

#define WEIDA_MQTT_CONNECT_BANNED 138

#define WEIDA_MQTT_CONNECT_BAD_AUTHENTICATION_METHOD 140

#define WEIDA_MQTT_CONNECT_TOPIC_NAME_INVALID 144

#define WEIDA_MQTT_CONNECT_PACKET_TOO_LARGE 149

#define WEIDA_MQTT_CONNECT_QUOTA_EXCEEDED 151

#define WEIDA_MQTT_CONNECT_PAYLOAD_FORMAT_INVALID 153

#define WEIDA_MQTT_CONNECT_RETAIN_NOT_SUPPORTED 154

#define WEIDA_MQTT_CONNECT_QOS_NOT_SUPPORTED 155

#define WEIDA_MQTT_CONNECT_USE_ANOTHER_SERVER 156

#define WEIDA_MQTT_CONNECT_SERVER_MOVED 157

#define WEIDA_MQTT_CONNECT_CONNECTION_RATE_EXCEEDED 159

#define WEIDA_MQTT_PUBACK_SUCCESS 0

#define WEIDA_MQTT_PUBACK_NO_MATCHING_SUBSCRIBERS 16

#define WEIDA_MQTT_PUBACK_UNSPECIFIED_ERROR 128

#define WEIDA_MQTT_PUBACK_IMPLEMENTATION_SPECIFIC_ERROR 131

#define WEIDA_MQTT_PUBACK_NOT_AUTHORIZED 135

#define WEIDA_MQTT_PUBACK_TOPIC_NAME_INVALID 144

#define WEIDA_MQTT_PUBACK_PACKET_IDENTIFIER_IN_USE 145

#define WEIDA_MQTT_PUBACK_QUOTA_EXCEEDED 151

#define WEIDA_MQTT_PUBACK_PAYLOAD_FORMAT_INVALID 153

#define WEIDA_MQTT_PUBREL_SUCCESS 0

#define WEIDA_MQTT_PUBREL_PACKET_IDENTIFIER_NOT_FOUND 146

#define WEIDA_MQTT_SUBACK_GRANTED_QOS_0 0

#define WEIDA_MQTT_SUBACK_GRANTED_QOS_1 1

#define WEIDA_MQTT_SUBACK_GRANTED_QOS_2 2

#define WEIDA_MQTT_SUBACK_UNSPECIFIED_ERROR 128

#define WEIDA_MQTT_SUBACK_IMPLEMENTATION_SPECIFIC_ERROR 131

#define WEIDA_MQTT_SUBACK_NOT_AUTHORIZED 135

#define WEIDA_MQTT_SUBACK_TOPIC_FILTER_INVALID 143

#define WEIDA_MQTT_SUBACK_PACKET_IDENTIFIER_IN_USE 145

#define WEIDA_MQTT_SUBACK_QUOTA_EXCEEDED 151

#define WEIDA_MQTT_SUBACK_SHARED_SUBSCRIPTIONS_NOT_SUPPORTED 158

#define WEIDA_MQTT_SUBACK_SUBSCRIPTION_IDENTIFIERS_NOT_SUPPORTED 161

#define WEIDA_MQTT_SUBACK_WILDCARD_SUBSCRIPTIONS_NOT_SUPPORTED 162

#define WEIDA_MQTT_UNSUBACK_SUCCESS 0

#define WEIDA_MQTT_UNSUBACK_NO_SUBSCRIPTION_EXISTED 17

#define WEIDA_MQTT_UNSUBACK_UNSPECIFIED_ERROR 128

#define WEIDA_MQTT_UNSUBACK_IMPLEMENTATION_SPECIFIC_ERROR 131

#define WEIDA_MQTT_UNSUBACK_NOT_AUTHORIZED 135

#define WEIDA_MQTT_UNSUBACK_TOPIC_FILTER_INVALID 143

#define WEIDA_MQTT_UNSUBACK_PACKET_IDENTIFIER_IN_USE 145

#define WEIDA_MQTT_DISCONNECT_NORMAL_DISCONNECTION 0

#define WEIDA_MQTT_DISCONNECT_DISCONNECT_WITH_WILL_MESSAGE 4

#define WEIDA_MQTT_DISCONNECT_UNSPECIFIED_ERROR 128

#define WEIDA_MQTT_DISCONNECT_MALFORMED_PACKET 129

#define WEIDA_MQTT_DISCONNECT_PROTOCOL_ERROR 130

#define WEIDA_MQTT_DISCONNECT_IMPLEMENTATION_SPECIFIC_ERROR 131

#define WEIDA_MQTT_DISCONNECT_NOT_AUTHORIZED 135

#define WEIDA_MQTT_DISCONNECT_SERVER_BUSY 137

#define WEIDA_MQTT_DISCONNECT_SERVER_SHUTTING_DOWN 139

#define WEIDA_MQTT_DISCONNECT_KEEP_ALIVE_TIMEOUT 141

#define WEIDA_MQTT_DISCONNECT_SESSION_TAKEN_OVER 142

#define WEIDA_MQTT_DISCONNECT_TOPIC_FILTER_INVALID 143

#define WEIDA_MQTT_DISCONNECT_TOPIC_NAME_INVALID 144

#define WEIDA_MQTT_DISCONNECT_RECEIVE_MAXIMUM_EXCEEDED 147

#define WEIDA_MQTT_DISCONNECT_TOPIC_ALIAS_INVALID 148

#define WEIDA_MQTT_DISCONNECT_PACKET_TOO_LARGE 149

#define WEIDA_MQTT_DISCONNECT_MESSAGE_RATE_TOO_HIGH 150

#define WEIDA_MQTT_DISCONNECT_QUOTA_EXCEEDED 151

#define WEIDA_MQTT_DISCONNECT_ADMINISTRATIVE_ACTION 152

#define WEIDA_MQTT_DISCONNECT_PAYLOAD_FORMAT_INVALID 153

#define WEIDA_MQTT_DISCONNECT_RETAIN_NOT_SUPPORTED 154

#define WEIDA_MQTT_DISCONNECT_QOS_NOT_SUPPORTED 155

#define WEIDA_MQTT_DISCONNECT_USE_ANOTHER_SERVER 156

#define WEIDA_MQTT_DISCONNECT_SERVER_MOVED 157

#define WEIDA_MQTT_DISCONNECT_SHARED_SUBSCRIPTIONS_NOT_SUPPORTED 158

#define WEIDA_MQTT_DISCONNECT_CONNECTION_RATE_EXCEEDED 159

#define WEIDA_MQTT_DISCONNECT_MAXIMUM_CONNECT_TIME 160

#define WEIDA_MQTT_DISCONNECT_SUBSCRIPTION_IDENTIFIERS_NOT_SUPPORTED 161

#define WEIDA_MQTT_DISCONNECT_WILDCARD_SUBSCRIPTIONS_NOT_SUPPORTED 162

typedef struct weida_mqtt_auth_queue weida_mqtt_auth_queue;

typedef struct weida_mqtt_auth_request weida_mqtt_auth_request;

typedef struct weida_mqtt_client weida_mqtt_client;

typedef struct weida_mqtt_client_connect_op weida_mqtt_client_connect_op;

typedef struct weida_mqtt_client_disconnect_op weida_mqtt_client_disconnect_op;

typedef struct weida_mqtt_client_ping_op weida_mqtt_client_ping_op;

typedef struct weida_mqtt_client_publish_op weida_mqtt_client_publish_op;

typedef struct weida_mqtt_client_reauthenticate_op weida_mqtt_client_reauthenticate_op;

typedef struct weida_mqtt_client_subscribe_op weida_mqtt_client_subscribe_op;

typedef struct weida_mqtt_client_unsubscribe_op weida_mqtt_client_unsubscribe_op;

typedef struct weida_mqtt_connect_options weida_mqtt_connect_options;

typedef struct weida_mqtt_context weida_mqtt_context;

typedef struct weida_mqtt_delivery weida_mqtt_delivery;

typedef struct weida_mqtt_event weida_mqtt_event;

typedef struct weida_mqtt_events weida_mqtt_events;

typedef struct weida_mqtt_limits weida_mqtt_limits;

typedef struct weida_mqtt_message weida_mqtt_message;

typedef struct weida_mqtt_reason_codes weida_mqtt_reason_codes;

typedef struct weida_mqtt_server_limits weida_mqtt_server_limits;

typedef struct weida_mqtt_session weida_mqtt_session;

typedef struct weida_mqtt_shared weida_mqtt_shared;

typedef struct weida_mqtt_subscription weida_mqtt_subscription;

typedef struct weida_mqtt_subscriptions weida_mqtt_subscriptions;

typedef struct weida_mqtt_text weida_mqtt_text;

typedef struct weida_mqtt_tls_client weida_mqtt_tls_client;

typedef struct weida_mqtt_will weida_mqtt_will;

typedef struct {
  int64_t fd;
  int16_t events;
  int16_t revents;
} weida_mqtt_poll_item;

int weida_mqtt_auth_queue_new(uint64_t bound_ms, weida_mqtt_auth_queue **out);

int weida_mqtt_auth_queue_set_bound_ms(const weida_mqtt_auth_queue *q, uint64_t ms);

int weida_mqtt_auth_queue_fd(const weida_mqtt_auth_queue *q, int64_t *out);

int weida_mqtt_auth_queue_recv(const weida_mqtt_auth_queue *q,
                               int64_t timeout_ms,
                               weida_mqtt_auth_request **out);

void weida_mqtt_auth_queue_drop(weida_mqtt_auth_queue *q);

int weida_mqtt_auth_request_kind(const weida_mqtt_auth_request *r);

const uint8_t *weida_mqtt_auth_request_data(const weida_mqtt_auth_request *r, size_t *len_out);

int weida_mqtt_auth_request_answer(const weida_mqtt_auth_request *r,
                                   const uint8_t *data,
                                   size_t len);

int weida_mqtt_auth_request_refuse(const weida_mqtt_auth_request *r);

void weida_mqtt_auth_request_drop(weida_mqtt_auth_request *r);

int weida_mqtt_client_connect(const weida_mqtt_context *ctx,
                              const char *address,
                              const weida_mqtt_connect_options *options,
                              weida_mqtt_client_connect_op **out);

int weida_mqtt_client_connect_session(const weida_mqtt_context *ctx,
                                      const char *address,
                                      const weida_mqtt_connect_options *options,
                                      const weida_mqtt_session *session,
                                      weida_mqtt_client_connect_op **out);

int weida_mqtt_client_connect_with(const weida_mqtt_context *ctx,
                                   const char *address,
                                   const weida_mqtt_connect_options *options,
                                   const weida_mqtt_auth_queue *auth,
                                   weida_mqtt_client_connect_op **out);

int weida_mqtt_client_connect_full(const weida_mqtt_context *ctx,
                                   const char *address,
                                   const weida_mqtt_connect_options *options,
                                   const weida_mqtt_session *session,
                                   const weida_mqtt_auth_queue *auth,
                                   weida_mqtt_client_connect_op **out);

int weida_mqtt_client_connect_op_fd(const weida_mqtt_client_connect_op *op, int64_t *out);

int weida_mqtt_client_connect_op_wait(const weida_mqtt_client_connect_op *op,
                                      int64_t timeout_ms,
                                      weida_mqtt_client **out_client,
                                      weida_mqtt_events **out_events);

void weida_mqtt_client_connect_op_drop(weida_mqtt_client_connect_op *op);

int weida_mqtt_client_server_limits(const weida_mqtt_client *c, weida_mqtt_server_limits **out);

int weida_mqtt_client_session_present(const weida_mqtt_client *c);

const char *weida_mqtt_client_client_id(const weida_mqtt_client *c, size_t *len_out);

const char *weida_mqtt_client_response_information(const weida_mqtt_client *c, size_t *len_out);

int weida_mqtt_client_response_topic(const weida_mqtt_client *c,
                                     const char *suffix,
                                     weida_mqtt_text **out);

int weida_mqtt_client_is_encrypted(const weida_mqtt_client *c);

int weida_mqtt_client_keep_alive_us(const weida_mqtt_client *c, uint64_t *out);

int weida_mqtt_client_resumption(const weida_mqtt_client *c);

int weida_mqtt_client_session(const weida_mqtt_client *c, weida_mqtt_session **out);

int weida_mqtt_client_subscriptions(const weida_mqtt_client *c, weida_mqtt_subscriptions **out);

void weida_mqtt_client_drop(weida_mqtt_client *c);

int weida_mqtt_client_publish(const weida_mqtt_client *c,
                              const weida_mqtt_message *message,
                              weida_mqtt_client_publish_op **out);

int weida_mqtt_client_publish_op_fd(const weida_mqtt_client_publish_op *op, int64_t *out);

int weida_mqtt_client_publish_op_wait(const weida_mqtt_client_publish_op *op,
                                      int64_t timeout_ms,
                                      int *out_kind,
                                      int *out_reason);

void weida_mqtt_client_publish_op_drop(weida_mqtt_client_publish_op *op);

int weida_mqtt_completion_is_error(int reason);

int weida_mqtt_client_subscribe(const weida_mqtt_client *c,
                                const weida_mqtt_subscription *const *subs,
                                size_t n,
                                weida_mqtt_client_subscribe_op **out);

int weida_mqtt_client_subscribe_with(const weida_mqtt_client *c,
                                     const weida_mqtt_subscription *const *subs,
                                     size_t n,
                                     int64_t identifier,
                                     weida_mqtt_client_subscribe_op **out);

int weida_mqtt_client_subscribe_op_fd(const weida_mqtt_client_subscribe_op *op, int64_t *out);

int weida_mqtt_client_subscribe_op_wait(const weida_mqtt_client_subscribe_op *op,
                                        int64_t timeout_ms,
                                        weida_mqtt_reason_codes **out);

void weida_mqtt_client_subscribe_op_drop(weida_mqtt_client_subscribe_op *op);

int weida_mqtt_client_unsubscribe(const weida_mqtt_client *c,
                                  const char *const *filters,
                                  size_t n,
                                  weida_mqtt_client_unsubscribe_op **out);

int weida_mqtt_client_unsubscribe_op_fd(const weida_mqtt_client_unsubscribe_op *op, int64_t *out);

int weida_mqtt_client_unsubscribe_op_wait(const weida_mqtt_client_unsubscribe_op *op,
                                          int64_t timeout_ms,
                                          weida_mqtt_reason_codes **out);

void weida_mqtt_client_unsubscribe_op_drop(weida_mqtt_client_unsubscribe_op *op);

int weida_mqtt_client_ping(const weida_mqtt_client *c, weida_mqtt_client_ping_op **out);

int weida_mqtt_client_ping_op_fd(const weida_mqtt_client_ping_op *op, int64_t *out);

int weida_mqtt_client_ping_op_wait(const weida_mqtt_client_ping_op *op, int64_t timeout_ms);

void weida_mqtt_client_ping_op_drop(weida_mqtt_client_ping_op *op);

int weida_mqtt_client_disconnect(const weida_mqtt_client *c,
                                 int reason_code,
                                 weida_mqtt_client_disconnect_op **out);

int weida_mqtt_client_disconnect_with(const weida_mqtt_client *c,
                                      int reason_code,
                                      int64_t session_expiry_ms,
                                      weida_mqtt_client_disconnect_op **out);

int weida_mqtt_client_disconnect_op_fd(const weida_mqtt_client_disconnect_op *op, int64_t *out);

int weida_mqtt_client_disconnect_op_wait(const weida_mqtt_client_disconnect_op *op,
                                         int64_t timeout_ms);

void weida_mqtt_client_disconnect_op_drop(weida_mqtt_client_disconnect_op *op);

int weida_mqtt_client_reauthenticate(const weida_mqtt_client *c,
                                     weida_mqtt_client_reauthenticate_op **out);

int weida_mqtt_client_reauthenticate_op_fd(const weida_mqtt_client_reauthenticate_op *op,
                                           int64_t *out);

int weida_mqtt_client_reauthenticate_op_wait(const weida_mqtt_client_reauthenticate_op *op,
                                             int64_t timeout_ms);

void weida_mqtt_client_reauthenticate_op_drop(weida_mqtt_client_reauthenticate_op *op);

int weida_mqtt_context_owned(uint64_t worker_threads, weida_mqtt_context **out);

void weida_mqtt_context_drop(weida_mqtt_context *ctx);

int weida_mqtt_events_fd(const weida_mqtt_events *e, int64_t *out);

int weida_mqtt_events_next(const weida_mqtt_events *e, int64_t timeout_ms, weida_mqtt_event **out);

void weida_mqtt_events_drop(weida_mqtt_events *e);

int weida_mqtt_event_kind(const weida_mqtt_event *e);

int weida_mqtt_event_take_delivery(const weida_mqtt_event *e, weida_mqtt_delivery **out);

int weida_mqtt_event_packet_id(const weida_mqtt_event *e, uint16_t *out);

int weida_mqtt_event_completion(const weida_mqtt_event *e, int *out_kind, int *out_reason);

int weida_mqtt_event_error_code(const weida_mqtt_event *e);

int weida_mqtt_event_error_reason(const weida_mqtt_event *e);

int weida_mqtt_event_error_os_code(const weida_mqtt_event *e);

const char *weida_mqtt_event_error_message(const weida_mqtt_event *e, size_t *len_out);

void weida_mqtt_event_drop(weida_mqtt_event *e);

int weida_mqtt_limits_new(weida_mqtt_limits **out);

void weida_mqtt_limits_drop(weida_mqtt_limits *l);

int weida_mqtt_limits_validate(const weida_mqtt_limits *l);

int weida_mqtt_limits_set_receive_maximum(const weida_mqtt_limits *l, uint16_t v);

int weida_mqtt_limits_set_maximum_packet_size(const weida_mqtt_limits *l, uint32_t v);

int weida_mqtt_limits_set_topic_alias_maximum(const weida_mqtt_limits *l, uint16_t v);

int weida_mqtt_limits_set_max_subscription_identifiers(const weida_mqtt_limits *l, uint64_t v);

int weida_mqtt_limits_set_max_user_properties(const weida_mqtt_limits *l, uint64_t v);

int weida_mqtt_limits_set_incoming_queue(const weida_mqtt_limits *l, uint64_t v);

int weida_mqtt_limits_set_incoming_queue_bytes(const weida_mqtt_limits *l, uint64_t v);

int weida_mqtt_limits_set_max_inflight(const weida_mqtt_limits *l, uint64_t v);

int weida_mqtt_limits_set_max_inflight_bytes(const weida_mqtt_limits *l, uint64_t v);

int weida_mqtt_limits_set_max_alias_bytes(const weida_mqtt_limits *l, uint64_t v);

int weida_mqtt_limits_set_max_addresses(const weida_mqtt_limits *l, uint64_t v);

uint16_t weida_mqtt_server_limits_receive_maximum(const weida_mqtt_server_limits *s);

int weida_mqtt_server_limits_maximum_qos(const weida_mqtt_server_limits *s);

int weida_mqtt_server_limits_retain_available(const weida_mqtt_server_limits *s);

int weida_mqtt_server_limits_maximum_packet_size(const weida_mqtt_server_limits *s, uint32_t *out);

uint16_t weida_mqtt_server_limits_topic_alias_maximum(const weida_mqtt_server_limits *s);

int weida_mqtt_server_limits_wildcard_subscription_available(const weida_mqtt_server_limits *s);

int weida_mqtt_server_limits_subscription_identifiers_available(const weida_mqtt_server_limits *s);

int weida_mqtt_server_limits_shared_subscription_available(const weida_mqtt_server_limits *s);

int weida_mqtt_server_limits_server_keep_alive_us(const weida_mqtt_server_limits *s, uint64_t *out);

int weida_mqtt_server_limits_session_expiry_interval_us(const weida_mqtt_server_limits *s,
                                                        uint64_t *out);

const char *weida_mqtt_server_limits_assigned_client_identifier(const weida_mqtt_server_limits *s,
                                                                size_t *len_out);

const char *weida_mqtt_server_limits_response_information(const weida_mqtt_server_limits *s,
                                                          size_t *len_out);

const char *weida_mqtt_server_limits_server_reference(const weida_mqtt_server_limits *s,
                                                      size_t *len_out);

const char *weida_mqtt_server_limits_reason_string(const weida_mqtt_server_limits *s,
                                                   size_t *len_out);

uint32_t weida_mqtt_server_limits_send_packet_ceiling(const weida_mqtt_server_limits *s);

int weida_mqtt_server_limits_require(const weida_mqtt_server_limits *s, int feature_id);

int weida_mqtt_server_limits_check_topic_alias(const weida_mqtt_server_limits *s, uint16_t alias);

void weida_mqtt_server_limits_drop(weida_mqtt_server_limits *s);

const char *weida_mqtt_version(void);

const char *weida_mqtt_strerror(int code);

const char *weida_mqtt_last_error_message(void);

int weida_mqtt_last_error_os_code(void);

int weida_mqtt_last_error_reason(void);

const char *weida_mqtt_last_error_condition(void);

int weida_mqtt_poll(weida_mqtt_poll_item *items, size_t n, int64_t timeout_ms);

int weida_mqtt_message_new(const char *topic,
                           const uint8_t *data,
                           size_t len,
                           weida_mqtt_message **out);

int weida_mqtt_message_delete_retained(const char *topic, weida_mqtt_message **out);

int weida_mqtt_message_set_qos(const weida_mqtt_message *m, int v);

int weida_mqtt_message_set_retain(const weida_mqtt_message *m, int v);

int weida_mqtt_message_set_payload_format(const weida_mqtt_message *m, int v);

int weida_mqtt_message_set_message_expiry_ms(const weida_mqtt_message *m, int64_t v);

int weida_mqtt_message_set_content_type(const weida_mqtt_message *m, const char *v);

int weida_mqtt_message_set_response_topic(const weida_mqtt_message *m, const char *v);

int weida_mqtt_message_set_correlation_data(const weida_mqtt_message *m,
                                            const uint8_t *data,
                                            size_t len);

int weida_mqtt_message_add_user_property(const weida_mqtt_message *m,
                                         const char *key,
                                         const char *value);

int weida_mqtt_message_check(const weida_mqtt_message *m, const weida_mqtt_server_limits *limits);

void weida_mqtt_message_drop(weida_mqtt_message *m);

const char *weida_mqtt_delivery_topic(const weida_mqtt_delivery *d, size_t *len_out);

const uint8_t *weida_mqtt_delivery_payload(const weida_mqtt_delivery *d, size_t *len_out);

int weida_mqtt_delivery_qos(const weida_mqtt_delivery *d);

int weida_mqtt_delivery_retain(const weida_mqtt_delivery *d);

int weida_mqtt_delivery_dup(const weida_mqtt_delivery *d);

int weida_mqtt_delivery_packet_id(const weida_mqtt_delivery *d, uint16_t *out);

int weida_mqtt_delivery_origin(const weida_mqtt_delivery *d, int retain_as_published);

int weida_mqtt_delivery_payload_format(const weida_mqtt_delivery *d, int *out);

int weida_mqtt_delivery_message_expiry_us(const weida_mqtt_delivery *d, uint64_t *out);

const char *weida_mqtt_delivery_content_type(const weida_mqtt_delivery *d, size_t *len_out);

const char *weida_mqtt_delivery_response_topic(const weida_mqtt_delivery *d, size_t *len_out);

const uint8_t *weida_mqtt_delivery_correlation_data(const weida_mqtt_delivery *d, size_t *len_out);

size_t weida_mqtt_delivery_user_property_count(const weida_mqtt_delivery *d);

const char *weida_mqtt_delivery_user_property_key(const weida_mqtt_delivery *d,
                                                  size_t index,
                                                  size_t *len_out);

const char *weida_mqtt_delivery_user_property_value(const weida_mqtt_delivery *d,
                                                    size_t index,
                                                    size_t *len_out);

size_t weida_mqtt_delivery_subscription_identifier_count(const weida_mqtt_delivery *d);

uint32_t weida_mqtt_delivery_subscription_identifier(const weida_mqtt_delivery *d, size_t index);

int weida_mqtt_delivery_truncated(const weida_mqtt_delivery *d);

void weida_mqtt_delivery_drop(weida_mqtt_delivery *d);

int weida_mqtt_will_new(weida_mqtt_will **out);

int weida_mqtt_will_set_topic(const weida_mqtt_will *w, const char *topic);

int weida_mqtt_will_set_payload(const weida_mqtt_will *w, const uint8_t *data, size_t len);

int weida_mqtt_will_set_qos(const weida_mqtt_will *w, int v);

int weida_mqtt_will_set_retain(const weida_mqtt_will *w, int v);

int weida_mqtt_will_set_delay_ms(const weida_mqtt_will *w, int64_t v);

int weida_mqtt_will_set_message_expiry_ms(const weida_mqtt_will *w, int64_t v);

int weida_mqtt_will_set_content_type(const weida_mqtt_will *w, const char *v);

int weida_mqtt_will_set_response_topic(const weida_mqtt_will *w, const char *v);

int weida_mqtt_will_set_correlation_data(const weida_mqtt_will *w, const uint8_t *data, size_t len);

void weida_mqtt_will_drop(weida_mqtt_will *w);

int weida_mqtt_connect_options_new(const char *client_id, weida_mqtt_connect_options **out);

int weida_mqtt_connect_options_set_clean_start(const weida_mqtt_connect_options *o, int v);

int weida_mqtt_connect_options_set_keep_alive_ms(const weida_mqtt_connect_options *o, uint64_t v);

int weida_mqtt_connect_options_set_session_expiry_ms(const weida_mqtt_connect_options *o,
                                                     int64_t v);

int weida_mqtt_connect_options_set_request_response_information(const weida_mqtt_connect_options *o,
                                                                int v);

int weida_mqtt_connect_options_set_request_problem_information(const weida_mqtt_connect_options *o,
                                                               int v);

int weida_mqtt_connect_options_set_user_name(const weida_mqtt_connect_options *o, const char *v);

int weida_mqtt_connect_options_set_password(const weida_mqtt_connect_options *o,
                                            const uint8_t *data,
                                            size_t len);

int weida_mqtt_connect_options_set_authentication_method(const weida_mqtt_connect_options *o,
                                                         const char *v);

int weida_mqtt_connect_options_set_authentication_data(const weida_mqtt_connect_options *o,
                                                       const uint8_t *data,
                                                       size_t len);

int weida_mqtt_connect_options_set_will(const weida_mqtt_connect_options *o,
                                        const weida_mqtt_will *w);

int weida_mqtt_connect_options_set_tls(const weida_mqtt_connect_options *o,
                                       const weida_mqtt_tls_client *tls);

int weida_mqtt_connect_options_add_user_property(const weida_mqtt_connect_options *o,
                                                 const char *key,
                                                 const char *value);

int weida_mqtt_connect_options_set_limits(const weida_mqtt_connect_options *o,
                                          const weida_mqtt_limits *l);

int weida_mqtt_connect_options_set_connect_timeout_ms(const weida_mqtt_connect_options *o,
                                                      uint64_t v);

int weida_mqtt_connect_options_set_ping_timeout_ms(const weida_mqtt_connect_options *o, int64_t v);

int weida_mqtt_connect_options_set_write_timeout_ms(const weida_mqtt_connect_options *o, int64_t v);

int weida_mqtt_connect_options_validate(const weida_mqtt_connect_options *o);

int weida_mqtt_connect_options_keep_alive_seconds(const weida_mqtt_connect_options *o,
                                                  uint16_t *out);

int weida_mqtt_connect_options_effective_ping_timeout_us(const weida_mqtt_connect_options *o,
                                                         int64_t keep_alive_ms,
                                                         uint64_t *out);

uint64_t weida_mqtt_connect_options_effective_write_timeout_us(const weida_mqtt_connect_options *o,
                                                               int64_t keep_alive_ms);

void weida_mqtt_connect_options_drop(weida_mqtt_connect_options *o);

size_t weida_mqtt_reason_codes_len(const weida_mqtt_reason_codes *c);

int weida_mqtt_reason_codes_at(const weida_mqtt_reason_codes *c, size_t index);

void weida_mqtt_reason_codes_drop(weida_mqtt_reason_codes *c);

const char *weida_mqtt_text_data(const weida_mqtt_text *t, size_t *len_out);

void weida_mqtt_text_drop(weida_mqtt_text *t);

int weida_mqtt_session_new(const char *client_id,
                           const weida_mqtt_limits *limits,
                           weida_mqtt_session **out);

const char *weida_mqtt_session_client_id(const weida_mqtt_session *s, size_t *len_out);

int weida_mqtt_session_is_empty(const weida_mqtt_session *s);

size_t weida_mqtt_session_in_flight(const weida_mqtt_session *s);

size_t weida_mqtt_session_awaiting_pubrel(const weida_mqtt_session *s);

uint16_t weida_mqtt_session_send_quota(const weida_mqtt_session *s);

uint16_t weida_mqtt_session_receive_maximum(const weida_mqtt_session *s);

int weida_mqtt_session_clear(const weida_mqtt_session *s);

int weida_mqtt_session_subscriptions(const weida_mqtt_session *s, weida_mqtt_subscriptions **out);

void weida_mqtt_session_drop(weida_mqtt_session *s);

int weida_mqtt_subscription_new(const char *filter, int maximum_qos, weida_mqtt_subscription **out);

int weida_mqtt_subscription_set_no_local(const weida_mqtt_subscription *s, int v);

int weida_mqtt_subscription_set_retain_as_published(const weida_mqtt_subscription *s, int v);

int weida_mqtt_subscription_set_retain_handling(const weida_mqtt_subscription *s, int v);

int weida_mqtt_subscription_is_shared(const weida_mqtt_subscription *s);

int weida_mqtt_subscription_check(const weida_mqtt_subscription *s,
                                  const weida_mqtt_server_limits *limits);

void weida_mqtt_subscription_drop(weida_mqtt_subscription *s);

size_t weida_mqtt_subscriptions_len(const weida_mqtt_subscriptions *s);

int weida_mqtt_subscriptions_find(const weida_mqtt_subscriptions *s,
                                  const char *filter,
                                  size_t *out_index);

const char *weida_mqtt_subscriptions_filter(const weida_mqtt_subscriptions *s,
                                            size_t index,
                                            size_t *len_out);

int weida_mqtt_subscriptions_maximum_qos(const weida_mqtt_subscriptions *s, size_t index);

int weida_mqtt_subscriptions_no_local(const weida_mqtt_subscriptions *s, size_t index);

int weida_mqtt_subscriptions_retain_as_published(const weida_mqtt_subscriptions *s, size_t index);

int weida_mqtt_subscriptions_retain_handling(const weida_mqtt_subscriptions *s, size_t index);

int weida_mqtt_subscriptions_identifier(const weida_mqtt_subscriptions *s,
                                        size_t index,
                                        uint32_t *out);

int weida_mqtt_subscriptions_granted(const weida_mqtt_subscriptions *s, size_t index);

void weida_mqtt_subscriptions_drop(weida_mqtt_subscriptions *s);

int weida_mqtt_tls_client_new(weida_mqtt_tls_client **out);

int weida_mqtt_tls_client_add_anchors_pem(const weida_mqtt_tls_client *b,
                                          const uint8_t *pem,
                                          size_t len);

int weida_mqtt_tls_client_add_anchors_path(const weida_mqtt_tls_client *b, const char *path);

int weida_mqtt_tls_client_set_identity_pem(const weida_mqtt_tls_client *b,
                                           const uint8_t *chain,
                                           size_t chain_len,
                                           const uint8_t *key,
                                           size_t key_len);

int weida_mqtt_tls_client_set_server_name(const weida_mqtt_tls_client *b, const char *name);

int weida_mqtt_tls_client_set_verify(const weida_mqtt_tls_client *b, int verify);

void weida_mqtt_tls_client_drop(weida_mqtt_tls_client *b);

int weida_mqtt_check_topic_filter(const char *filter);

int weida_mqtt_check_topic_name(const char *topic, int allow_empty);

int weida_mqtt_matches(const char *filter, const char *topic);

int weida_mqtt_split_shared(const char *filter, weida_mqtt_shared **out);

const char *weida_mqtt_shared_name(const weida_mqtt_shared *s, size_t *len_out);

const char *weida_mqtt_shared_filter(const weida_mqtt_shared *s, size_t *len_out);

void weida_mqtt_shared_drop(weida_mqtt_shared *s);
