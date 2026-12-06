#!/bin/sh
# Builds libweida_amqp and the NIF against it, and runs the tests and the
# smoke: crates/beam/shared/develop.sh. Usage: develop.sh [unit|all]
exec sh "$(dirname "$0")/../shared/develop.sh" "$(dirname "$0")" "$@"
