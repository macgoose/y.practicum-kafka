#!/usr/bin/env bash
set -euo pipefail

cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.."

engine=${COMPOSE_ENGINE:-docker}
case "$engine" in
  docker|podman) ;;
  *) printf 'COMPOSE_ENGINE must be docker or podman.\n' >&2; exit 1 ;;
esac
"$engine" compose version

bash prepare-certs.sh
mvn -B package

project="lab6-acl-$(openssl rand -hex 8)"
compose=("$engine" compose -f docker-compose.yml -p "$project")

cleanup() {
  local status=$?
  if ! "${compose[@]}" down --volumes; then
    printf 'Could not clean up Compose project %s.\n' "$project" >&2
    if ((status == 0)); then
      status=1
    fi
  fi
  exit "$status"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

"${compose[@]}" up -d
"${compose[@]}" exec -T --user appuser kafka1 bash /opt/lab6/init-topics.sh
KAFKA_BOOTSTRAP_SERVERS=localhost:9092,localhost:9093,localhost:9094 \
KAFKA_CA_CERT=certs/ca.crt \
  java -cp target/lab6-kafka-clients.jar lab6.kafka.AclCheck
