/*
 * The C smoke of libweida_http: one HTTP/1.1 round trip over loopback through
 * the C ABI alone, client and server in one thread. The server binds port 0;
 * a request goes out as an op, the server's descriptor and the request's
 * share one `weida_http_poll` set, the exchange is taken and answered, and
 * the client reads the response. A second request posts a body that the
 * server echoes through a streamed response (a writer and a chunked body)
 * with a trailer, which the client reads back chunk by chunk.
 *
 * Usage: smoke. Prints "c http smoke: ok" and exits 0.
 */
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "weida_http.h"

#define CHECK(call)                                                           \
    do {                                                                      \
        int rc_ = (call);                                                     \
        if (rc_ < 0) {                                                        \
            fprintf(stderr, "%s:%d: %s failed with %d: %s\n", __FILE__,       \
                    __LINE__, #call, rc_, weida_http_last_error_message());   \
            exit(1);                                                          \
        }                                                                     \
    } while (0)

#define EXPECT(cond)                                                          \
    do {                                                                      \
        if (!(cond)) {                                                        \
            fprintf(stderr, "%s:%d: expected %s\n", __FILE__, __LINE__,       \
                    #cond);                                                   \
            exit(1);                                                          \
        }                                                                     \
    } while (0)

/* Blocks until every descriptor of `items` that was asked for is readable or
 * at least one is: the contract of every `_fd` (R11). */
static int wait_any(weida_http_poll_item *items, size_t n) {
    int ready;
    do {
        ready = weida_http_poll(items, n, -1);
    } while (ready == -WEIDA_HTTP_EINTR);
    EXPECT(ready >= 1);
    return ready;
}

static void wait_readable(int64_t fd) {
    weida_http_poll_item item = {fd, WEIDA_HTTP_POLLIN, 0};
    wait_any(&item, 1);
}

/* Reads a body to its end, `cap` bytes at most, as the collect op does. */
static size_t read_body(weida_http_body_reader *reader, char *out, size_t cap) {
    size_t total = 0;
    int64_t fd;

    CHECK(weida_http_body_reader_fd(reader, &fd));
    for (;;) {
        weida_http_chunk *chunk;
        int rc = weida_http_body_reader_chunk(reader, 0, &chunk);
        if (rc == -WEIDA_HTTP_EAGAIN) {
            wait_readable(fd);
            continue;
        }
        CHECK(rc);
        if (chunk == NULL) {
            return total;
        }
        size_t len;
        const uint8_t *data = weida_http_chunk_data(chunk, &len);
        EXPECT(total + len <= cap);
        memcpy(out + total, data, len);
        total += len;
        weida_http_chunk_drop(chunk);
    }
}

/* Waits for an exchange on `server`, serving nothing else meanwhile. */
static weida_http_exchange *accept_exchange(weida_http_server *server) {
    weida_http_exchange *exchange;
    int64_t fd;

    CHECK(weida_http_server_fd(server, &fd));
    for (;;) {
        int rc = weida_http_server_accept(server, 0, &exchange);
        if (rc == -WEIDA_HTTP_EAGAIN) {
            wait_readable(fd);
            continue;
        }
        CHECK(rc);
        return exchange;
    }
}

static void text_equals(const char *got, size_t len, const char *want) {
    EXPECT(got != NULL);
    EXPECT(len == strlen(want));
    EXPECT(memcmp(got, want, len) == 0);
}

/* The first request: a GET the server answers whole. The server's descriptor
 * and the request's op are waited on together. */
static void whole_response(weida_http_client *client, weida_http_server *server,
                           const char *base) {
    char url[128];
    weida_http_client_request_op *op;
    weida_http_poll_item items[2];
    int64_t server_fd, op_fd;

    snprintf(url, sizeof url, "%s/hello?x=1", base);
    CHECK(weida_http_client_request(client, "GET", url, NULL, NULL, 0, &op));
    CHECK(weida_http_server_fd(server, &server_fd));
    CHECK(weida_http_client_request_op_fd(op, &op_fd));
    items[0].fd = server_fd;
    items[0].events = WEIDA_HTTP_POLLIN;
    items[0].revents = 0;
    items[1].fd = op_fd;
    items[1].events = WEIDA_HTTP_POLLIN;
    items[1].revents = 0;
    wait_any(items, 2);

    weida_http_exchange *exchange = accept_exchange(server);
    size_t len;
    const char *method = weida_http_exchange_method(exchange, &len);
    text_equals(method, len, "GET");
    const char *path = weida_http_exchange_path(exchange, &len);
    text_equals(path, len, "/hello?x=1");
    EXPECT(weida_http_exchange_version(exchange) == WEIDA_HTTP_VERSION_HTTP11);
    EXPECT(weida_http_exchange_scheme(exchange) == WEIDA_HTTP_SCHEME_HTTP);

    weida_http_responder *responder;
    weida_http_fields *fields;
    weida_http_responder_respond_bytes_op *respond;
    CHECK(weida_http_exchange_take_responder(exchange, &responder));
    weida_http_exchange_drop(exchange);
    CHECK(weida_http_fields_new(&fields));
    CHECK(weida_http_fields_append(fields, "X-Smoke", (const uint8_t *)"yes", 3));
    CHECK(weida_http_responder_respond_bytes(
        responder, WEIDA_HTTP_STATUS_OK, fields, (const uint8_t *)"hello", 5,
        &respond));
    int64_t fd;
    CHECK(weida_http_responder_respond_bytes_op_fd(respond, &fd));
    wait_readable(fd);
    CHECK(weida_http_responder_respond_bytes_op_wait(respond, 0));
    weida_http_responder_respond_bytes_op_drop(respond);
    weida_http_responder_drop(responder);
    weida_http_fields_drop(fields);

    wait_readable(op_fd);
    weida_http_response *response;
    CHECK(weida_http_client_request_op_wait(op, 0, &response));
    weida_http_client_request_op_drop(op);
    EXPECT(weida_http_response_status(response) == 200);
    EXPECT(weida_http_response_version(response) == WEIDA_HTTP_VERSION_HTTP11);

    weida_http_field_list *list;
    CHECK(weida_http_response_fields(response, &list));
    const uint8_t *value = weida_http_field_list_get(list, "x-smoke", &len);
    EXPECT(value != NULL && len == 3 && memcmp(value, "yes", 3) == 0);
    weida_http_field_list_drop(list);

    weida_http_body_reader *reader;
    char body[16];
    CHECK(weida_http_response_take_body(response, &reader));
    EXPECT(weida_http_response_take_body(response, &reader) ==
           -WEIDA_HTTP_ECLOSED);
    EXPECT(read_body(reader, body, sizeof body) == 5);
    EXPECT(memcmp(body, "hello", 5) == 0);
    weida_http_body_reader_drop(reader);
    weida_http_response_drop(response);
}

/* Serves one POST by collecting its body and streaming it back in two
 * writes, with a trailer. */
static void serve_echo(weida_http_server *server) {
    weida_http_exchange *exchange = accept_exchange(server);
    weida_http_body_reader *reader;
    weida_http_responder *responder;
    char body[64];

    CHECK(weida_http_exchange_take_body(exchange, &reader));
    CHECK(weida_http_exchange_take_responder(exchange, &responder));
    weida_http_exchange_drop(exchange);
    size_t n = read_body(reader, body, sizeof body);
    weida_http_body_reader_drop(reader);

    weida_http_responder_respond_op *head;
    weida_http_body_writer *writer;
    int64_t fd;
    CHECK(weida_http_responder_respond(responder, WEIDA_HTTP_STATUS_OK, NULL,
                                       &head));
    CHECK(weida_http_responder_respond_op_fd(head, &fd));
    wait_readable(fd);
    CHECK(weida_http_responder_respond_op_wait(head, 0, &writer));
    weida_http_responder_respond_op_drop(head);
    weida_http_responder_drop(responder);

    size_t halves[2] = {n / 2, n - n / 2};
    size_t at = 0;
    for (int i = 0; i < 2; i++) {
        weida_http_body_writer_write_op *write;
        CHECK(weida_http_body_writer_write(
            writer, (const uint8_t *)body + at, halves[i], &write));
        CHECK(weida_http_body_writer_write_op_fd(write, &fd));
        wait_readable(fd);
        CHECK(weida_http_body_writer_write_op_wait(write, 0));
        weida_http_body_writer_write_op_drop(write);
        at += halves[i];
    }
    weida_http_fields *trailers;
    weida_http_body_writer_finish_op *finish;
    CHECK(weida_http_fields_new(&trailers));
    CHECK(weida_http_fields_append(trailers, "x-count", (const uint8_t *)"2", 1));
    CHECK(weida_http_body_writer_finish_with_trailers(writer, trailers, &finish));
    CHECK(weida_http_body_writer_finish_op_fd(finish, &fd));
    wait_readable(fd);
    CHECK(weida_http_body_writer_finish_op_wait(finish, 0));
    weida_http_body_writer_finish_op_drop(finish);
    weida_http_fields_drop(trailers);
    weida_http_body_writer_drop(writer);
}

/* The second request: a POST, answered by `serve_echo` between the start and
 * the wait, because the client's op needs the server's answer to finish. */
static void streamed_response(weida_http_client *client,
                              weida_http_server *server, const char *base) {
    char url[128];
    weida_http_client_request_op *op;
    int64_t fd;

    snprintf(url, sizeof url, "%s/echo", base);
    CHECK(weida_http_client_request(client, "POST", url, NULL,
                                    (const uint8_t *)"posted body", 11, &op));
    serve_echo(server);

    CHECK(weida_http_client_request_op_fd(op, &fd));
    wait_readable(fd);
    weida_http_response *response;
    CHECK(weida_http_client_request_op_wait(op, 0, &response));
    weida_http_client_request_op_drop(op);
    EXPECT(weida_http_response_status(response) == 200);

    weida_http_body_reader *reader;
    char body[64];
    CHECK(weida_http_response_take_body(response, &reader));
    size_t n = read_body(reader, body, sizeof body);
    EXPECT(n == 11 && memcmp(body, "posted body", 11) == 0);

    weida_http_field_list *trailers;
    EXPECT(weida_http_body_reader_trailers(reader, &trailers) == 1);
    size_t len;
    const uint8_t *count = weida_http_field_list_get(trailers, "x-count", &len);
    EXPECT(count != NULL && len == 1 && count[0] == '2');
    weida_http_field_list_drop(trailers);
    weida_http_body_reader_drop(reader);
    weida_http_response_drop(response);
}

/* What a failing call leaves: a code, its text and a condition. */
static void refusal(weida_http_client *client) {
    weida_http_client_request_op *op;
    weida_http_response *response;
    int64_t fd;

    CHECK(weida_http_client_request(client, "CONNECT", "http://127.0.0.1/", NULL,
                                    NULL, 0, &op));
    CHECK(weida_http_client_request_op_fd(op, &fd));
    wait_readable(fd);
    EXPECT(weida_http_client_request_op_wait(op, 0, &response) ==
           -WEIDA_HTTP_EUNSUPPORTED);
    EXPECT(strcmp(weida_http_last_error_condition(), "CONNECT") == 0);
    weida_http_client_request_op_drop(op);
}

int main(void) {
    weida_http_context *ctx;
    weida_http_server *server;
    weida_http_client *client;
    weida_http_server_bind_tcp_op *bind;
    char base[64];
    uint16_t port;
    int64_t fd;

    EXPECT(strcmp(weida_http_strerror(WEIDA_HTTP_EAGAIN),
                  "nothing was ready within the timeout") == 0);

    CHECK(weida_http_context_owned(2, &ctx));
    CHECK(weida_http_server_new(ctx, NULL, &server));
    CHECK(weida_http_server_bind_tcp(server, "127.0.0.1:0", &bind));
    CHECK(weida_http_server_bind_tcp_op_fd(bind, &fd));
    wait_readable(fd);
    CHECK(weida_http_server_bind_tcp_op_wait(bind, 0, &port, NULL));
    weida_http_server_bind_tcp_op_drop(bind);
    snprintf(base, sizeof base, "http://127.0.0.1:%u", (unsigned)port);

    CHECK(weida_http_client_new(ctx, NULL, &client));
    whole_response(client, server, base);
    streamed_response(client, server, base);
    refusal(client);

    weida_http_client_drop(client);
    weida_http_server_drop(server);
    weida_http_context_drop(ctx);

    printf("c http smoke: ok\n");
    return 0;
}
