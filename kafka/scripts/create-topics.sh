#!/usr/bin/env bash
# Creates the topics listed in topics.conf. Safe to run more than once.
set -euo pipefail

BOOTSTRAP_SERVER="${BOOTSTRAP_SERVER:-kafka:19092}"
KAFKA_TOPICS="${KAFKA_TOPICS:-/opt/kafka/bin/kafka-topics.sh}"
TOPICS_FILE="${TOPICS_FILE:-/opt/agenticstream/config/topics.conf}"
errors=0

while read -r name partitions replication _; do
    # Skip empty lines and comments
    [[ -z "$name" || "$name" == \#* ]] && continue

    "$KAFKA_TOPICS" --bootstrap-server "$BOOTSTRAP_SERVER" --create --if-not-exists \
        --topic "$name" --partitions "$partitions" --replication-factor "$replication" </dev/null

    # --if-not-exists keeps an existing topic unchanged, so check its layout
    description=$("$KAFKA_TOPICS" --bootstrap-server "$BOOTSTRAP_SERVER" --describe --topic "$name" </dev/null)
    if grep -Eq "PartitionCount: *${partitions}[[:space:]]+ReplicationFactor: *${replication}([[:space:]]|$)" <<<"$description"; then
        echo "OK    $name (partitions=$partitions, replication=$replication)"
    else
        echo "ERROR $name does not match topics.conf" >&2
        errors=1
    fi
done < <(tr -d '\r' < "$TOPICS_FILE")

if (( errors )); then
    echo "Topic initialization failed." >&2
    exit 1
fi
echo "All topics are ready."
