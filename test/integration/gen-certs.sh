#!/bin/sh
# Test CA + broker certificate for the SSL listener (localhost:19093).
# Writes certs/ca.pem and certs/server.pem (unencrypted key + chain, the PEM
# keystore format Kafka accepts). Run once before `docker compose up`.
set -eu
cd "$(dirname "$0")"
mkdir -p certs && cd certs
[ -f server.pem ] && exit 0
openssl req -x509 -newkey rsa:2048 -nodes -days 3650 -subj "/CN=grada-test-ca" \
  -keyout ca.key -out ca.pem 2>/dev/null
openssl req -newkey rsa:2048 -nodes -subj "/CN=localhost" -keyout server.key -out server.csr 2>/dev/null
printf "subjectAltName=DNS:localhost,IP:127.0.0.1\n" > san.ext
openssl x509 -req -in server.csr -CA ca.pem -CAkey ca.key -CAcreateserial -days 3650 \
  -extfile san.ext -out server.crt 2>/dev/null
openssl pkcs8 -topk8 -nocrypt -in server.key -out server.key.pk8
cat server.key.pk8 server.crt ca.pem > server.pem
chmod 644 server.pem ca.pem
rm -f server.csr san.ext ca.srl
