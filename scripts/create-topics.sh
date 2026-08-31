#!/usr/bin/env bash
set -uo pipefail

BOOTSTRAP="${BOOTSTRAP:-kafka:9092}"
RF="${RF:-1}"
KAFKA_BIN=/opt/kafka/bin

create() {
  local topic="$1" partitions="$2" extra="${3:-}"
  echo "creating ${topic} (${partitions} partition(s))"
  "${KAFKA_BIN}/kafka-topics.sh" --bootstrap-server "${BOOTSTRAP}" \
    --create --if-not-exists \
    --topic "${topic}" --partitions "${partitions}" --replication-factor "${RF}" ${extra}
}

create input-events 1
create evaluated-events 1 "--config retention.ms=259200000"
create ordered-output 1

echo "setting share.auto.offset.reset=earliest on the worker share group"
"${KAFKA_BIN}/kafka-configs.sh" --bootstrap-server "${BOOTSTRAP}" \
  --alter --entity-type groups --entity-name evaluator-share-group \
  --add-config share.auto.offset.reset=earliest \
  || echo "note: could not set the group config - the producer's start delay covers this anyway"

echo
"${KAFKA_BIN}/kafka-topics.sh" --bootstrap-server "${BOOTSTRAP}" --list
echo "topics ready"
