#!/usr/bin/env bash
# One command: start what is needed, run the replay, print the summary.
#   ./scripts/demo.sh              in-process broker adapter, no external services
#   KAFKA_HOME=/opt/kafka ./scripts/demo.sh   real Kafka in KRaft mode
#   SPEED=800 ./scripts/demo.sh    replay twice as fast
set -euo pipefail
cd "$(dirname "$0")/.."

SPEED="${SPEED:-400}"
if [[ -z "${F1STREAM_PG_DSN:-}" ]]; then
  export F1STREAM_PG_DSN="$(python3 scripts/start_postgres.py)"
  echo "postgres: started a local instance"
fi

if [[ "${KEEP:-0}" != "1" ]]; then
  python3 scripts/reset_db.py
fi

if [[ -n "${KAFKA_HOME:-}" ]]; then
  if ! "$KAFKA_HOME/bin/kafka-topics.sh" --bootstrap-server "${KAFKA_BOOTSTRAP:-localhost:9092}" --list >/dev/null 2>&1; then
    ./scripts/run_local_kafka.sh start
  fi
  export F1STREAM_BROKER_BACKEND=kafka
  if [[ "${KEEP:-0}" != "1" ]]; then
    python3 scripts/reset_kafka.py
  fi
else
  export F1STREAM_BROKER_BACKEND=inprocess
  echo "kafka: KAFKA_HOME is not set, using the in-process broker adapter"
fi

python3 -m f1stream.cli run --mode replay --speed "$SPEED" "$@"
