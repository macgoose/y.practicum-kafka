#!/bin/sh
set -eu

cd "$(dirname "$0")"
if [ -f .tls/controller.p12 ] && [ -f .tls/broker.p12 ] && [ -f .tls/truststore.p12 ]; then
    printf '%s\n' 'Сертификаты уже в .tls'
    exit 0
fi
if [ -e .tls ]; then
    printf '%s\n' 'Каталог .tls существует, но комплект сертификатов неполный' >&2
    exit 1
fi

work=$(mktemp -d .tls.XXXXXX)
trap 'rm -rf "$work"' EXIT
openssl req -x509 -newkey rsa:2048 -nodes -days 3650 -sha256 \
    -subj '/CN=acl-work local CA' \
    -addext 'basicConstraints=critical,CA:TRUE' \
    -addext 'keyUsage=critical,keyCertSign,cRLSign' \
    -keyout "$work/ca.key" -out "$work/ca.crt"

issue_certificate() {
    name=$1
    subject=$2
    san=$3
    openssl req -new -newkey rsa:2048 -nodes -subj "/CN=$subject" \
        -keyout "$work/$name.key" -out "$work/$name.csr"
    printf 'subjectAltName=%s\nbasicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature,keyEncipherment\nextendedKeyUsage=serverAuth\n' \
        "$san" > "$work/$name.ext"
    openssl x509 -req -sha256 -days 825 -CA "$work/ca.crt" -CAkey "$work/ca.key" \
        -CAcreateserial -in "$work/$name.csr" -extfile "$work/$name.ext" -out "$work/$name.crt"
    openssl pkcs12 -export -in "$work/$name.crt" -inkey "$work/$name.key" \
        -certfile "$work/ca.crt" -out "$work/$name.p12" -passout pass:acl-local-tls
}

issue_certificate controller kafka-controller DNS:kafka-controller
issue_certificate broker kafka DNS:kafka,DNS:localhost,IP:127.0.0.1
keytool -importcert -noprompt -alias acl-work-ca -file "$work/ca.crt" -storetype PKCS12 \
    -keystore "$work/truststore.p12" -storepass acl-local-tls

# Контейнеры читают только сертификаты и контейнерные хранилища.
chmod 644 "$work/controller.p12" "$work/broker.p12" "$work/truststore.p12"
mkdir "$work/ready"
mv "$work/controller.p12" "$work/broker.p12" "$work/truststore.p12" "$work/ca.crt" "$work/ready/"
mv "$work/ready" .tls
printf '%s\n' 'Сертификаты созданы в .tls'
