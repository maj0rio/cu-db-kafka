#!/bin/sh
# podman compose run --rm tools create-topics.sh eos
# Внимание: пересоздаёт transfers и три выходных топика вместе с удалением их данных.
set -eu

PREFIX=${1:-}
case "$PREFIX" in
    ''|-*|*[!a-zA-Z0-9._-]*) echo "Укажите префикс, например eos или alos" >&2; exit 2 ;;
esac
if [ "$#" -ne 1 ] || [ "${#PREFIX}" -gt 238 ]; then
    echo "Ожидается один префикс длиной до 238 символов" >&2
    exit 2
fi
BS=${BS:-kafka-1:9092,kafka-2:9092,kafka-3:9092}

topics() {
    kafka-topics.sh --bootstrap-server "$BS" "$@"
}

create_topic() {
    name=$1
    policy=$2

    # --delete принимает регулярное выражение. Точки в имени должны быть буквальными.
    pattern=$(printf '%s\n' "$name" | sed 's/[.]/[.]/g')
    topics --delete --if-exists --topic "^$pattern$"

    # Удаление может завершиться позже ответа контроллера.
    attempts=0
    while :; do
        existing=$(topics --list)
        if ! printf '%s\n' "$existing" | grep -Fxq -- "$name"; then
            break
        fi
        if [ "$attempts" -ge 30 ]; then
            echo "Не удалось дождаться удаления $name" >&2
            exit 1
        fi
        attempts=$((attempts + 1))
        sleep 1
    done

    topics --create --topic "$name" \
        --partitions 6 --replication-factor 3 \
        --config min.insync.replicas=2 \
        --config cleanup.policy="$policy" \
        --config retention.ms=-1 --config retention.bytes=-1
}

create_topic "transfers"            "delete"
create_topic "${PREFIX}.ledger"     "delete"
create_topic "${PREFIX}.duplicates" "delete"
create_topic "${PREFIX}.balances"   "compact"
