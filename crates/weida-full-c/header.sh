#!/bin/sh
# Copies every header of the libraries `libweida_full` carries into include/,
# so that one -I directory serves a program that uses weida and protocols.
# With `--verify` as the first argument it writes nothing and fails when a
# copy differs from its source or when include/ holds a file that no entry
# below names, which is what the CI checks.
#
# The header entries are the only list to extend when a protocol is added
# (the sources are cbindgen's output of each crate's own header.sh).
set -eu

cd "$(dirname "$0")"

headers="
../weida-c/include/weida.h
../weida-c/include/weida_easy.h
../amqp/weida-amqp-c/include/weida_amqp.h
../http/weida-http-c/include/weida_http.h
../mqtt/weida-mqtt-c/include/weida_mqtt.h
../nng/weida-nng-c/include/weida_nng.h
../nats/weida-nats-c/include/weida_nats.h
../zmq/weida-zmq-c/include/weida_zmq.h
"

verify=0
if [ "${1:-}" = "--verify" ]; then
    verify=1
fi

status=0
mkdir -p include
for src in $headers; do
    dst="include/$(basename "$src")"
    if [ "$verify" = 1 ]; then
        cmp -s "$src" "$dst" || { echo "stale: $dst differs from $src" >&2; status=1; }
    else
        cp "$src" "$dst"
    fi
done

for have in include/*; do
    name="$(basename "$have")"
    found=0
    for src in $headers; do
        [ "$(basename "$src")" = "$name" ] && found=1
    done
    if [ "$found" = 0 ]; then
        if [ "$verify" = 1 ]; then
            echo "stray: $have is no entry of header.sh" >&2
            status=1
        else
            rm "$have"
        fi
    fi
done
exit "$status"
