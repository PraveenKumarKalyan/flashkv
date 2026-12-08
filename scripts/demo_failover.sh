#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BIN="${ROOT_DIR}/build-release/flashkv"
REDIS_CLI="$(command -v redis-cli || echo /opt/homebrew/bin/redis-cli)"
DEMO_DIR="/tmp/flashkv_demo_$$"

if [[ ! -x "${BIN}" ]]; then
  echo "Building flashkv Release binary..."
  PATH="/opt/homebrew/bin:${PATH}" cmake -S "${ROOT_DIR}" -B "${ROOT_DIR}/build-release" -G Ninja -DCMAKE_BUILD_TYPE=Release
  PATH="/opt/homebrew/bin:${PATH}" cmake --build "${ROOT_DIR}/build-release" --target flashkv
fi

mkdir -p "${DEMO_DIR}/n1" "${DEMO_DIR}/n2" "${DEMO_DIR}/n3"
PIDS=()

cleanup() {
  for pid in "${PIDS[@]:-}"; do
    if [[ -n "${pid}" ]]; then
      kill "${pid}" 2>/dev/null || true
      wait "${pid}" 2>/dev/null || true
    fi
  done
  rm -rf "${DEMO_DIR}"
}
trap cleanup EXIT

PEERS="1=127.0.0.1:27501,2=127.0.0.1:27502,3=127.0.0.1:27503"

echo "1) Starting 3-node FlashKV cluster..."
"${BIN}" --id=1 --client-addr=127.0.0.1:26501 --peer-addr=127.0.0.1:27501 --peers="${PEERS}" --data-dir="${DEMO_DIR}/n1" --fsync=none >"${DEMO_DIR}/n1.log" 2>&1 &
PIDS+=($!)
"${BIN}" --id=2 --client-addr=127.0.0.1:26502 --peer-addr=127.0.0.1:27502 --peers="${PEERS}" --data-dir="${DEMO_DIR}/n2" --fsync=none >"${DEMO_DIR}/n2.log" 2>&1 &
PIDS+=($!)
"${BIN}" --id=3 --client-addr=127.0.0.1:26503 --peer-addr=127.0.0.1:27503 --peers="${PEERS}" --data-dir="${DEMO_DIR}/n3" --fsync=none >"${DEMO_DIR}/n3.log" 2>&1 &
PIDS+=($!)

sleep 1

find_leader_idx() {
  for i in 0 1 2; do
    local port=$((26501 + i))
    local res
    res="$("${REDIS_CLI}" -p "${port}" SET __probe__ ok 2>/dev/null || true)"
    if [[ "${res}" == "OK" ]]; then
      echo "${i}"
      return 0
    fi
  done
  return 1
}

LEADER_IDX="$(find_leader_idx)"
LEADER_PORT=$((26501 + LEADER_IDX))
echo "2) Leader elected on node $((LEADER_IDX + 1)) (port ${LEADER_PORT})"

echo "3) Writing keys via redis-cli to leader..."
"${REDIS_CLI}" -p "${LEADER_PORT}" SET project flashkv
"${REDIS_CLI}" -p "${LEADER_PORT}" SET consensus raft
"${REDIS_CLI}" -p "${LEADER_PORT}" GET project

echo "4) Killing leader node $((LEADER_IDX + 1)) (pid ${PIDS[$LEADER_IDX]})..."
kill -9 "${PIDS[$LEADER_IDX]}"
wait "${PIDS[$LEADER_IDX]}" 2>/dev/null || true
PIDS[$LEADER_IDX]=""

sleep 1

NEW_LEADER_IDX=""
for i in 0 1 2; do
  if [[ "${i}" == "${LEADER_IDX}" ]]; then continue; fi
  port=$((26501 + i))
  res="$("${REDIS_CLI}" -p "${port}" SET post_failover alive 2>/dev/null || true)"
  if [[ "${res}" == "OK" ]]; then
    NEW_LEADER_IDX="${i}"
    break
  fi
done

if [[ -z "${NEW_LEADER_IDX}" ]]; then
  echo "ERROR: No new leader elected!"
  exit 1
fi

NEW_PORT=$((26501 + NEW_LEADER_IDX))
echo "5) New leader elected on node $((NEW_LEADER_IDX + 1)) (port ${NEW_PORT})!"
echo "6) Verifying previously committed keys survive failover:"
echo "   GET project       -> $("${REDIS_CLI}" -p "${NEW_PORT}" GET project)"
echo "   GET consensus     -> $("${REDIS_CLI}" -p "${NEW_PORT}" GET consensus)"
echo "   GET post_failover -> $("${REDIS_CLI}" -p "${NEW_PORT}" GET post_failover)"
echo "Demo completed cleanly."
