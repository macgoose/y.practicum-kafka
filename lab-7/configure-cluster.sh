#!/usr/bin/env bash
set -euo pipefail

cluster_id=c9q98multm4emk1sndsb
topic=topic-1

case "${1:---check}" in
  --apply)
    # В kafka901 одна зона доступности, ru-central1-d.
    yc managed-kafka cluster update "$cluster_id" --brokers-count 3

    ready_brokers=$(yc managed-kafka cluster list-hosts "$cluster_id" --format json \
      --jq '(if type == "array" then . else .hosts end) | map(select(.role == "KAFKA" and .health == "ALIVE")) | length')
    if [[ "$ready_brokers" != 3 ]]; then
      echo "Ожидаются 3 доступных брокера, сейчас доступны: $ready_brokers. Топик пока не обновлён." >&2
      exit 1
    fi

    yc managed-kafka topic update "$topic" \
      --cluster-id "$cluster_id" \
      --partitions 3 \
      --replication-factor 3 \
      --cleanup-policy delete \
      --retention-ms 86400000 \
      --segment-bytes 134217728
    ;;
  --check)
    ;;
  *)
    echo "Использование: $0 [--check | --apply]" >&2
    exit 2
    ;;
esac

yc managed-kafka cluster list-hosts "$cluster_id"
yc managed-kafka topic get "$topic" --cluster-id "$cluster_id"
