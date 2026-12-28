#!/usr/bin/env bash
# Start a single-node Kafka in KRaft mode from a downloaded binary.
# Needs KAFKA_HOME pointing at an extracted kafka_2.13-3.9.0 (or newer).
set -euo pipefail
ACTION="${1:-start}"
: "${KAFKA_HOME:?set KAFKA_HOME to the extracted Kafka directory}"
DATA_DIR="${KAFKA_DATA_DIR:-/tmp/f1stream-kafka}"
LOG_FILE="${KAFKA_LOG:-/tmp/f1stream-kafka.log}"
BOOTSTRAP="${KAFKA_BOOTSTRAP:-localhost:9092}"

case "$ACTION" in
  start)
    if [[ ! -f "$DATA_DIR/meta.properties" ]]; then
      mkdir -p "$DATA_DIR"
      sed "s#^log.dirs=.*#log.dirs=$DATA_DIR#" \
        "$KAFKA_HOME/config/kraft/server.properties" > "$DATA_DIR/server.properties"
      CLUSTER_ID="$("$KAFKA_HOME/bin/kafka-storage.sh" random-uuid)"
      "$KAFKA_HOME/bin/kafka-storage.sh" format -t "$CLUSTER_ID" -c "$DATA_DIR/server.properties" >/dev/null
    fi
    KAFKA_HEAP_OPTS="${KAFKA_HEAP_OPTS:--Xmx512m -Xms256m}" \
      nohup "$KAFKA_HOME/bin/kafka-server-start.sh" "$DATA_DIR/server.properties" > "$LOG_FILE" 2>&1 &
    echo "waiting for $BOOTSTRAP"
    for _ in $(seq 1 60); do
      if "$KAFKA_HOME/bin/kafka-topics.sh" --bootstrap-server "$BOOTSTRAP" --list >/dev/null 2>&1; then
        echo "kafka ready"
        exit 0
      fi
      sleep 1
    done
    echo "kafka did not become ready; last lines of $LOG_FILE:" >&2
    tail -20 "$LOG_FILE" >&2
    exit 1
    ;;
  stop)
    pkill -f 'kafka\.Kafka' || true
    echo "kafka stopped"
    ;;
  *)
    echo "usage: $0 [start|stop]" >&2
    exit 2
    ;;
esac
