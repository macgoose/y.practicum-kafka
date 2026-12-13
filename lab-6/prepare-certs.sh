#!/usr/bin/env bash
set -euo pipefail
umask 077

cd -- "$(dirname -- "${BASH_SOURCE[0]}")"

if [[ ! -e certs && ! -L certs ]]; then
  bash generate-certs.sh
fi

brokers=(kafka1 kafka2 kafka3)
stores="$PWD/certs/stores"
if [[ -e "$stores" || -L "$stores" ]]; then
  files=(store-password kafka-server.jaas.conf)
  for broker in "${brokers[@]}"; do
    files+=("$broker.keystore.p12" "$broker.truststore.p12")
  done
  for file in "${files[@]}"; do
    if [[ ! -s "$stores/$file" || ! -r "$stores/$file" ]]; then
      printf 'Incomplete TLS setup: cannot read %s\n' "$stores/$file" >&2
      exit 1
    fi
  done
  printf 'Using the existing TLS stores and SASL accounts in certs/stores/.\n'
  exit 0
fi

# The individual files must be readable by appuser when mounted in the containers.
chmod 700 certs
mkdir -- "$stores"
trap 'rm -rf -- "$stores"' EXIT

LAB6_STORE_PASSWORD=$(openssl rand -hex 24)
export LAB6_STORE_PASSWORD
printf '%s\n' "$LAB6_STORE_PASSWORD" > "$stores/store-password"

for broker in "${brokers[@]}"; do
  openssl pkcs12 -export -name "$broker" \
    -inkey "certs/$broker.key" -in "certs/$broker.crt" -certfile certs/ca.crt \
    -out "$stores/$broker.keystore.p12" -passout env:LAB6_STORE_PASSWORD

  keytool -importcert -noprompt -alias lab6-ca -file certs/ca.crt \
    -keystore "$stores/$broker.truststore.p12" -storetype PKCS12 \
    -storepass:env LAB6_STORE_PASSWORD
done

broker_password=$(openssl rand -hex 24)
admin_password=$(openssl rand -hex 24)
producer_password=$(openssl rand -hex 24)
consumer_password=$(openssl rand -hex 24)
cat > "$stores/kafka-server.jaas.conf" <<EOF
KafkaServer {
  org.apache.kafka.common.security.plain.PlainLoginModule required
  username="broker"
  password="$broker_password"
  user_broker="$broker_password"
  user_admin="$admin_password"
  user_producer="$producer_password"
  user_consumer="$consumer_password";
};
EOF

chmod 644 "$stores"/*
trap - EXIT
printf 'Created six PKCS#12 stores and SASL credentials in certs/stores/.\n'
