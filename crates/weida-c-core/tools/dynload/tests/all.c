/*
 * Every loader stub header in one translation unit, as glue that maps
 * several libraries includes them: the macros of one must leave the others'
 * declarations alone, and a call through each table must type-check.
 * test.sh (test.ps1) compiles it, without linking, as C99 and as C++.
 */
#include "weida_dyn.h"
#include "weida_amqp_dyn.h"
#include "weida_http_dyn.h"
#include "weida_mqtt_dyn.h"
#include "weida_nats_dyn.h"
#include "weida_nng_dyn.h"
#include "weida_zmq_dyn.h"

const char *all_versions(int which);

const char *all_versions(int which) {
    switch (which) {
    case 0:
        return weida_version();
    case 1:
        return weida_amqp_version();
    case 2:
        return weida_http_version();
    case 3:
        return weida_mqtt_version();
    case 4:
        return weida_nats_version();
    case 5:
        return weida_nng_version();
    default:
        return weida_zmq_version();
    }
}
