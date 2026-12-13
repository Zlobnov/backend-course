#!/bin/sh
set -eu

if docker compose version >/dev/null 2>&1; then
    compose() { docker compose "$@"; }
else
    compose() { docker-compose "$@"; }
fi
create_topic() {
    if ! compose exec -T redpanda rpk topic describe "$1" >/dev/null 2>&1; then
        compose exec -T redpanda rpk topic create "$1" -p "$2"
    fi
}

create_topic moderation.requests 3
create_topic moderation.requests.dlq 1
