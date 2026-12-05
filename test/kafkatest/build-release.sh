#!/bin/sh
# Builds the Grada Verifiable tools as a self-contained release (ERTS
# included) for kafkatest ducker nodes, which run Debian bullseye without
# Erlang: into $KAFKA_DIR/grada-verifiable (/opt/kafka-dev/grada-verifiable
# on the nodes). See README.md.
set -eu
KAFKA_DIR=${KAFKA_DIR:-$HOME/kafka}
GRADA=$(cd "$(dirname "$0")/../.." && pwd)
# same Ubuntu release as the ducker nodes, so ERTS and the NIFs link
IMAGE=${IMAGE:-hexpm/elixir:1.18.4-erlang-27.2.4-ubuntu-jammy-20260810}

rm -rf "$KAFKA_DIR/grada-verifiable"
docker run --rm -v "$GRADA":/src:ro -v "$KAFKA_DIR":/out -e MIX_ENV=prod "$IMAGE" sh -euc "
  apt-get update -qq && apt-get install -y -qq build-essential git curl >/dev/null
  mkdir /build
  tar -C /src --exclude=./_build --exclude=./deps --exclude=./bench --exclude=./.git \
      --exclude=./tools/verifiable/_build -cf - . | tar -C /build -xf -
  mix local.hex --force >/dev/null && mix local.rebar --force >/dev/null
  cd /build/tools/verifiable
  mix deps.get >/dev/null
  mix release --overwrite --path /out/grada-verifiable
  chown -R $(id -u):$(id -g) /out/grada-verifiable
"
echo "release in $KAFKA_DIR/grada-verifiable"
