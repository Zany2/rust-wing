#!/usr/bin/env bash
set -euo pipefail

# Control only the explicitly supplied disposable test container 仅控制显式提供的临时测试容器
: "${KAFKA_CONTAINER:?set KAFKA_CONTAINER to the dedicated Kafka test container id}"
: "${RUST_WING_TEST_KAFKA_BROKERS:?set RUST_WING_TEST_KAFKA_BROKERS}"
export RUST_WING_TEST_KAFKA_CONTROL_DIR
RUST_WING_TEST_KAFKA_CONTROL_DIR=$(mktemp -d)
test_pid=
broker_stopped=false

cleanup() {
    local result=$?
    trap - EXIT
    if [[ "$broker_stopped" == true ]]; then
        docker start "$KAFKA_CONTAINER" >/dev/null || true
    fi
    if [[ -n "$test_pid" ]] && kill -0 "$test_pid" 2>/dev/null; then
        kill "$test_pid" 2>/dev/null || true
        wait "$test_pid" 2>/dev/null || true
    fi
    cat "$RUST_WING_TEST_KAFKA_CONTROL_DIR/test.log"
    exit "$result"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

# The test emits phase files only after verifying the preceding state 测试仅在确认前一状态后写入阶段文件
wait_for_phase() {
    local phase=$1
    for ((attempt = 0; attempt < 90; attempt++)); do
        if [[ -f "$RUST_WING_TEST_KAFKA_CONTROL_DIR/$phase" ]]; then
            return 0
        fi
        if ! kill -0 "$test_pid" 2>/dev/null; then
            echo "Kafka outage test exited before phase: $phase" >&2
            return 1
        fi
        sleep 1
    done
    echo "Timed out waiting for Kafka outage phase: $phase" >&2
    return 1
}

timeout --kill-after=5s 240s cargo +stable test -p rust-wing-adapter --features kafka --test broker_lifecycle \
    kafka_subscriber_recovers_after_operator_outage --locked -- \
    --exact --ignored --nocapture >"$RUST_WING_TEST_KAFKA_CONTROL_DIR/test.log" 2>&1 &
test_pid=$!
wait_for_phase stop
broker_stopped=true
docker stop --time 5 "$KAFKA_CONTAINER" >/dev/null
wait_for_phase restart
docker start "$KAFKA_CONTAINER" >/dev/null
broker_stopped=false
wait "$test_pid"
test_pid=
