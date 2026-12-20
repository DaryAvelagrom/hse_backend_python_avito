#!/bin/sh
set -eu

cd "$(dirname "$0")/../.."

create_topic() {
    if ! docker compose exec -T redpanda rpk topic create "$1" -p "$2"; then
        docker compose exec -T redpanda rpk topic describe "$1"
    fi
}

create_topic "${MODERATION_TOPIC:-moderation.requests}" 3
create_topic "${MODERATION_DLQ_TOPIC:-moderation.requests.dlq}" 1
