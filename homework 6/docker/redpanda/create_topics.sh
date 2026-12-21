#!/bin/sh
set -eu

cd "$(dirname "$0")/../.."

create_topic() {
    topic=$1
    partitions=$2
    if ! docker compose exec -T redpanda rpk topic describe "$topic" >/dev/null 2>&1; then
        docker compose exec -T redpanda rpk topic create "$topic" -p "$partitions"
    fi
}

create_topic moderation.requests 3
create_topic moderation.requests.dlq 1
