# The image the beam-linux-* jobs run in: Erlang/OTP 29, rebar3 and Elixir
# 1.20, for the NIFs of crates/beam (docs/decisions/0046).
# - build-essential: the C compiler the NIFs and build.sh's smoke_libweida
#   need, and readelf, which checks that a NIF links no weida library.
# - openssl: the command the applications' tests make their throwaway TLS
#   material with (crates/beam/shared/testing, weida_testing:tls_material/0).
# The same file serves amd64 under podman and arm64 under Apple `container`.
FROM docker.io/library/elixir:1.20-otp-29

RUN apt-get update \
    && apt-get install -y --no-install-recommends build-essential openssl \
    && rm -rf /var/lib/apt/lists/*
