#!/bin/sh
# Installs and builds every benchmark client on a Debian host.
set -eu
cd "$(dirname "$0")"
sudo DEBIAN_FRONTEND=noninteractive apt-get install -y -qq librdkafka-dev python3-venv >/dev/null
make -C c
python3 -m venv python/.venv
python/.venv/bin/pip install -q -r python/requirements.txt
(cd beam && mix deps.get && mix compile)

# librdkafka's own rdkafka_performance, the C reference (same version as the
# system library)
if [ ! -x c/rdkafka_performance ]; then
  v=$(pkg-config --modversion rdkafka)
  rm -rf c/librdkafka-src
  git clone -q --depth 1 --branch "v$v" https://github.com/confluentinc/librdkafka.git c/librdkafka-src
  (cd c/librdkafka-src && ./configure >/dev/null && make -j"$(nproc)" libs >/dev/null &&
     make -C examples rdkafka_performance >/dev/null)
  cp c/librdkafka-src/examples/rdkafka_performance c/
fi
