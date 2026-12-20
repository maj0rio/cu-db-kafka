#!/bin/bash
# Запуск из каталога домашки после старта двух экземпляров Streams.
set -eu
p=${1:?eos or alos}
case $p in eos) export GUARANTEE=exactly_once;; alos) export GUARANTEE=at_least_once;; *) exit 2;; esac
export OUTPUT_PREFIX="$p"
project=hw-exp-$p
out=results/$p
mkdir -p "$out"
dc() { podman compose -p "$project" -f compose.yaml -f compose.experiments.yaml --profile streams "$@"; }
pm() { podman --connection podman-machine-default "$@"; }
cli() { pm exec -e KAFKA_HEAP_OPTS="-Xms16m -Xmx64m -XX:ActiveProcessorCount=2" "$project-kafka-1-1" "/opt/kafka/bin/kafka-$1.sh" --bootstrap-server kafka-1:9092 "${@:2}"; }
stamp() { pm exec "$project-kafka-1-1" date -u +%FT%TZ; }
event() { echo "$(stamp) $*" | tee -a "$out/events.log"; }
snapshot() {
    stamp >> "$out/lag.log"
    cli consumer-groups --describe --group "transfers-$p" > "$out/last-lag.txt" 2>> "$out/cli.log" || return 1
    cat "$out/last-lag.txt" >> "$out/lag.log"
    awk -v g="transfers-$p" '$1==g && $6~/^[0-9]+$/ {n++; l[$2]+=$6; e[$2]+=$5;s+=$6}
      END{for(t in l) print t,"lag",l[t],"end",e[t];exit !(n==12 && s==0 && e["transfers"]==8949)}' "$out/last-lag.txt"
}
save_logs() { dc logs --no-color --timestamps streams > "$out/streams.log" 2>&1; }
if [ "${2:-}" != finish ]; then
    test ! -f "$out/events.log"
    trap save_logs EXIT
    victim=$project-streams-1
    event "start generate.sh"
    dc run --rm -T --no-deps tools generate.sh > "$out/generator.log" 2>&1 &
    pid=$!
    for count in 1000 5000; do
        until grep -q "отправлено $count из" "$out/generator.log"; do
            kill -0 "$pid" || exit 1
            sleep 1
        done
        snapshot || true
        kill -0 "$pid"
        event "podman --connection podman-machine-default kill $victim (>= $count sent)"
        pm kill "$victim"
        sleep 15
        event "podman --connection podman-machine-default start $victim"
        pm start "$victim"
        snapshot || true
    done
    wait "$pid"
    event "generate.sh finished"
    tail -2 "$out/generator.log"
fi
for i in {1..40}; do
    if snapshot; then break; fi
    if [ "$i" = 40 ]; then exit 1; fi
    sleep 5
done
event "lag=0"
save_logs
cli topics --describe --topic "transfers-$p-.*" > "$out/internal-topics.txt"
dc run --rm -T --no-deps tools check.sh "$p" > "$out/check-run.log" 2>&1 || { cat "$out/check-run.log"; exit 1; }
cat "$out/check.txt"
