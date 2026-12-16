#!/usr/bin/env bash
set -euo pipefail
umask 077

secrets=/etc/kafka/secrets
admin_password=$(sed -nE 's/^[[:space:]]*user_admin="([0-9a-f]+)"[[:space:]]*$/\1/p' "$secrets/kafka-server.jaas.conf")
if [[ -z "$admin_password" ]]; then
  printf 'Cannot read user_admin from the broker JAAS file.\n' >&2
  exit 1
fi

admin_config=$(mktemp)
trap 'rm -f -- "$admin_config"' EXIT
cat > "$admin_config" <<EOF
security.protocol=SASL_SSL
sasl.mechanism=PLAIN
sasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule required username="admin" password="$admin_password";
ssl.truststore.type=PKCS12
ssl.truststore.location=$secrets/kafka1.truststore.p12
ssl.truststore.password=$(cat "$secrets/store-password")
EOF

connection=(--bootstrap-server kafka1:9092 --command-config "$admin_config")
wait_for_broker() {
  local id=$1 address=$2 attempt diagnostic
  for ((attempt = 1; attempt <= 10; attempt++)); do
    # DescribeLogDirs sends a request to the selected broker over its internal listener.
    if diagnostic=$(timeout 6s kafka-log-dirs --bootstrap-server "$address" \
      --command-config "$admin_config" --describe --broker-list "$id" 2>&1); then
      return 0
    fi
    if ((attempt < 10)); then
      sleep 2
    fi
  done
  printf 'Kafka broker %s (%s) did not answer the readiness check:\n%s\n' "$id" "$address" "$diagnostic" >&2
  return 1
}

for id in 1 2 3; do
  wait_for_broker "$id" "kafka$id:$((9091 + id))"
done

for topic in topic-1 topic-2; do
  kafka-topics "${connection[@]}" --create --if-not-exists \
    --topic "$topic" --partitions 1 --replication-factor 3
done

kafka-acls "${connection[@]}" --add \
  --allow-principal User:producer --operation Write --topic topic-1 --topic topic-2
kafka-acls "${connection[@]}" --add \
  --allow-principal User:consumer --operation Read --topic topic-1
kafka-acls "${connection[@]}" --add \
  --allow-principal User:consumer --operation Read --group lab6-consumers

kafka-topics "${connection[@]}" --describe --topic 'topic-[12]'
kafka-acls "${connection[@]}" --list
