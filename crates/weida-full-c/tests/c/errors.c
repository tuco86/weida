/*
 * The error record of libweida_full exists once per thread and is read
 * through each library's own accessor: a failing weida_mqtt_* call leaves its
 * detail for weida_mqtt_last_error_message, a failing weida_* call for
 * weida_last_error_message, both on this one thread. One copy of the
 * machinery (weida-c-core) behind both prefixes is what this proves; two
 * copies would each see only their own records.
 *
 * Both headers are included together: their names must not collide.
 * Prints "c full errors: ok" and exits 0.
 */
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "weida.h"
#include "weida_amqp.h"
#include "weida_http.h"
#include "weida_mqtt.h"
#include "weida_nng.h"
#include "weida_nats.h"
#include "weida_zmq.h"

#define EXPECT(cond)                                                          \
    do {                                                                      \
        if (!(cond)) {                                                        \
            fprintf(stderr, "%s:%d: expected %s\n", __FILE__, __LINE__,       \
                    #cond);                                                   \
            exit(1);                                                          \
        }                                                                     \
    } while (0)

int main(void) {
    char saved[512];
    const char *message;
    weida_identity *identity = NULL;
    weida_mqtt_subscription *subscription = NULL;

    /* The same version in every library of the build. */
    EXPECT(strcmp(weida_version(), weida_mqtt_version()) == 0);

    /* A failing weida call: a NULL path. */
    EXPECT(weida_identity_from_pem_file(NULL, &identity) < 0);
    message = weida_last_error_message();
    EXPECT(message != NULL && message[0] != '\0');
    printf("weida: %s\n", message);
    snprintf(saved, sizeof saved, "%s", message);
    /* Nothing has failed in the mqtt library yet, and its accessor already
     * reads the same record: it is one thread-local, not one per prefix. */
    message = weida_mqtt_last_error_message();
    EXPECT(message != NULL && strcmp(message, saved) == 0);

    /* A failing mqtt call: a quality of service that does not exist. */
    EXPECT(weida_mqtt_subscription_new("a/b", 7, &subscription) < 0);
    EXPECT(subscription == NULL);
    message = weida_mqtt_last_error_message();
    EXPECT(message != NULL && message[0] != '\0');
    EXPECT(strcmp(message, saved) != 0);
    printf("mqtt: %s\n", message);
    snprintf(saved, sizeof saved, "%s", message);
    /* The weida accessor reads the mqtt failure. */
    message = weida_last_error_message();
    EXPECT(message != NULL && strcmp(message, saved) == 0);

    puts("c full errors: ok");
    return 0;
}
