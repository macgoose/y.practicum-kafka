#!/usr/bin/env bash
set -euo pipefail
umask 077

cd -- "$(dirname -- "${BASH_SOURCE[0]}")"

cert_dir="$PWD/certs"
if ! mkdir -- "$cert_dir"; then
  printf 'certs/ already exists. Move it aside to generate a new CA and broker certificates.\n' >&2
  exit 1
fi

trap 'rm -rf -- "$cert_dir"' EXIT
cd -- "$cert_dir"

openssl genpkey -algorithm RSA -pkeyopt rsa_keygen_bits:3072 -out ca.key
openssl req -new -x509 -sha256 -days 3650 -key ca.key -out ca.crt \
  -subj '/CN=Kafka lab-6 CA' \
  -addext 'basicConstraints=critical,CA:TRUE,pathlen:0' \
  -addext 'keyUsage=critical,keyCertSign,cRLSign' \
  -addext 'subjectKeyIdentifier=hash'

for broker in kafka1 kafka2 kafka3; do
  openssl genpkey -algorithm RSA -pkeyopt rsa_keygen_bits:2048 -out "$broker.key"
  openssl req -new -sha256 -key "$broker.key" -out "$broker.csr" \
    -subj "/CN=$broker"

  cat > broker.ext <<EOF
basicConstraints=critical,CA:FALSE
keyUsage=critical,digitalSignature,keyEncipherment
extendedKeyUsage=serverAuth,clientAuth
subjectAltName=DNS:$broker,DNS:localhost
subjectKeyIdentifier=hash
authorityKeyIdentifier=keyid
EOF

  openssl x509 -req -sha256 -days 365 -in "$broker.csr" \
    -CA ca.crt -CAkey ca.key -CAserial ca.srl -CAcreateserial \
    -out "$broker.crt" -extfile broker.ext
  rm -- "$broker.csr"
done

rm -- broker.ext ca.srl
trap - EXIT
