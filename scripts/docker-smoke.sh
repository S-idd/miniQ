#!/usr/bin/env bash
# Smoke test of the Docker packaging (see docs/DOCKER.md).
# Needs docker with compose, bash 3.2 or newer and curl on the host. No Java or Maven.
# Uses the compose project miniq-smoke and ALWAYS removes it, with its volume, on exit.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
export COMPOSE_PROJECT_NAME=miniq-smoke
COMPOSE=(docker compose -f "$ROOT/docker-compose.yml" -p miniq-smoke)
BROKER_PORT=7070
ORDERS_URL=http://127.0.0.1:8081
NOTIFY_URL=http://127.0.0.1:8082
BUILD_TIMEOUT=${BUILD_TIMEOUT:-1800}   # seconds per image; a first build downloads every dependency

WORK="$(mktemp -d "${TMPDIR:-/tmp}/miniq-smoke.XXXXXX")"
CHILD=''

pass() { echo "PASS: $1"; }
fail() { echo "FAIL: $1: $2"; exit 1; }
note() { echo "      $*"; }

# run_bounded SECONDS CMD...: runs CMD and kills it after SECONDS (macOS has no `timeout`).
# Returns the status of CMD, or 124 on timeout.
run_bounded() {
  local limit=$1 start=$SECONDS rc=0
  shift
  "$@" &
  CHILD=$!
  while kill -0 "$CHILD" 2>/dev/null; do
    if [ $((SECONDS - start)) -ge "$limit" ]; then
      echo "timed out after ${limit}s: $*" >&2
      kill "$CHILD" 2>/dev/null || true
      sleep 2   # grace period for the command to exit on SIGTERM before SIGKILL
      kill -9 "$CHILD" 2>/dev/null || true
      wait "$CHILD" 2>/dev/null || true
      CHILD=''
      return 124
    fi
    sleep 0.2   # poll interval of this liveness loop
  done
  wait "$CHILD" || rc=$?
  CHILD=''
  return $rc
}

compose() { run_bounded 60 "${COMPOSE[@]}" "$@"; }

container_id() { compose ps -a -q "$1"; }

inspect() { # service, Go template
  local cid
  cid=$(container_id "$1")
  [ -n "$cid" ] || return 1
  run_bounded 30 docker inspect --format "$2" "$cid"
}

# wait_healthy DEADLINE SERVICE...: DEADLINE is a value of $SECONDS.
wait_healthy() {
  local deadline=$1 svc state pending
  shift
  while :; do
    pending=''
    for svc in "$@"; do
      state=$(inspect "$svc" '{{.State.Status}}/{{if .State.Health}}{{.State.Health.Status}}{{end}}') || state=missing
      case "$state" in
        running/healthy) ;;
        exited/*|dead/*) echo "$svc stopped ($state)"; return 1 ;;
        *) pending="$pending $svc=$state" ;;
      esac
    done
    [ -z "$pending" ] && return 0
    if [ "$SECONDS" -ge "$deadline" ]; then
      echo "not healthy before the deadline:$pending"
      return 1
    fi
    sleep 2   # poll interval; the health state only changes when the 5s healthcheck runs
  done
}

# publish TOPIC PAYLOAD: sends one PUBLISH line from the host and prints the reply line.
publish() {
  local reply=''
  exec 3<>"/dev/tcp/127.0.0.1/$BROKER_PORT"
  printf 'PUBLISH %s %s\n' "$1" "$2" >&3
  IFS= read -r -t 10 reply <&3 || return 1
  printf '%s\n' "$reply"
}

http() { curl -sS --noproxy '*' --connect-timeout 5 --max-time 10 "$@"; }

cleanup() {
  local rc=$?
  trap - EXIT INT TERM
  [ -z "$CHILD" ] || kill "$CHILD" 2>/dev/null || true   # an interrupted long command
  if [ "$rc" -ne 0 ]; then
    echo "--- last container log lines (the check above failed) ---"
    run_bounded 30 "${COMPOSE[@]}" logs --no-color --tail 30 || true
  fi
  if run_bounded 90 "${COMPOSE[@]}" down -v --remove-orphans >"$WORK/down.log" 2>&1; then
    echo "cleanup: docker compose -p miniq-smoke down -v done"
  else
    echo "cleanup FAILED:"
    cat "$WORK/down.log"
    rc=1
  fi
  rm -rf "$WORK"
  exit "$rc"
}

command -v docker >/dev/null || fail "prerequisites" "docker not found"
command -v curl >/dev/null || fail "prerequisites" "curl not found"
run_bounded 30 docker info >/dev/null 2>&1 || fail "prerequisites" "the Docker daemon does not answer"

trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

# Start from nothing, so the first offset on the data volume is known.
compose down -v --remove-orphans >"$WORK/down.log" 2>&1 || fail "initial cleanup" "$(cat "$WORK/down.log")"

# (a) one image at a time
for svc in miniq orders notification; do
  if ! run_bounded "$BUILD_TIMEOUT" "${COMPOSE[@]}" --progress plain build "$svc" >"$WORK/build-$svc.log" 2>&1; then
    tail -n 40 "$WORK/build-$svc.log"
    fail "(a) build" "docker compose build $svc failed"
  fi
  note "built $svc"
done
pass "(a) docker compose build"

# (b)
up_deadline=$((SECONDS + 120))
if ! run_bounded 120 "${COMPOSE[@]}" up -d --no-build >"$WORK/up.log" 2>&1; then
  cat "$WORK/up.log"
  fail "(b) up" "docker compose up -d failed or took more than 120s"
fi
wait_healthy "$up_deadline" miniq orders notification || fail "(b) healthy within 120s" "see the line above"
pass "(b) miniq, orders and notification healthy within 120s"

# (c)
for pair in miniq:7070 orders:8081 notification:8082; do
  svc=${pair%:*}
  port=${pair#*:}
  bindings=$(inspect "$svc" '{{range $p, $b := .NetworkSettings.Ports}}{{range $b}}{{$p}} {{.HostIp}} {{.HostPort}}{{println}}{{end}}{{end}}') \
    || fail "(c) ports" "cannot inspect $svc"
  bindings=$(printf '%s\n' "$bindings" | sed '/^$/d')
  [ "$bindings" = "$port/tcp 127.0.0.1 $port" ] \
    || fail "(c) ports on loopback" "$svc: expected only '$port/tcp 127.0.0.1 $port', got '$bindings'"
  note "$svc: docker compose port -> $(compose port "$svc" "$port")"
done
listing=$(run_bounded 30 docker ps --filter label=com.docker.compose.project=miniq-smoke --format '{{.Names}}  {{.Ports}}') \
  || fail "(c) ports" "docker ps failed"
printf '%s\n' "$listing" | sed 's/^/      /'
if printf '%s\n' "$listing" | grep -E '0\.0\.0\.0|\[::\]|:::' >/dev/null; then
  fail "(c) ports on loopback" "docker ps shows a wildcard binding"
fi
pass "(c) every published port is bound to 127.0.0.1 only"

# (d)
for svc in miniq orders notification; do
  uid=$(compose exec -T "$svc" id -u) || fail "(d) user" "id failed in $svc"
  [ "$uid" != 0 ] || fail "(d) non-root" "$svc runs as uid 0"
  if [ "$svc" = miniq ] && [ "$uid" != 10001 ]; then
    fail "(d) broker uid" "expected 10001, got $uid"
  fi
  hardening=$(inspect "$svc" 'CapDrop={{json .HostConfig.CapDrop}} CapAdd={{json .HostConfig.CapAdd}} SecurityOpt={{json .HostConfig.SecurityOpt}}') \
    || fail "(d) capabilities" "cannot inspect $svc"
  case "$hardening" in
    'CapDrop=["ALL"] CapAdd=null SecurityOpt=["no-new-privileges:true"]') ;;
    *) fail "(d) capabilities" "$svc: $hardening" ;;
  esac
  proc=$(compose exec -T "$svc" grep -E '^(CapPrm|CapEff|CapBnd|NoNewPrivs):' /proc/1/status) \
    || fail "(d) capabilities" "cannot read /proc/1/status in $svc"
  proc=$(printf '%s\n' "$proc" | tr -s '[:space:]' ' ')
  for want in 'CapPrm: 0000000000000000' 'CapEff: 0000000000000000' 'CapBnd: 0000000000000000' 'NoNewPrivs: 1'; do
    case "$proc" in
      *"$want"*) ;;
      *) fail "(d) capabilities" "$svc: expected '$want' in: $proc" ;;
    esac
  done
  note "$svc: uid=$uid $hardening"
  note "$svc: PID 1 $proc"
done
pass "(d) non-root (broker uid 10001), all capabilities dropped, no-new-privileges"

# (e) raw protocol first, on its own topic so the demo listener never sees it
reply=$(run_bounded 20 publish smoke before-restart) || fail "(e) publish" "no reply from the broker"
note "PUBLISH smoke before-restart -> $reply"
[ "$reply" = "OK 0" ] || fail "(e) publish" "expected 'OK 0' on a new volume, got '$reply'"
first_offset=${reply#OK }

# then the flow of docs/DEMO.md: POST an order, see the notification
status=$(http -o "$WORK/order.json" -w '%{http_code}' -X POST "$ORDERS_URL/orders" \
  -H 'Content-Type: application/json' -d '{"customer":"alice","item":"coffee beans","quantity":2}') \
  || fail "(e) demo flow" "POST /orders failed"
note "POST /orders -> $status $(cat "$WORK/order.json")"
[ "$status" = 202 ] || fail "(e) demo flow" "expected 202, got $status"
order_id=$(sed -n 's/.*"orderId":"\([0-9a-f-]\{36\}\)".*/\1/p' "$WORK/order.json")
[ -n "$order_id" ] || fail "(e) demo flow" "no orderId in the response"

expected="NOTIFY customer=alice: order $order_id for 2 x coffee beans received"
deadline=$((SECONDS + 30))
while :; do
  endpoint=$(http "$NOTIFY_URL/notifications") || endpoint=''
  logs=$(compose logs --no-color notification) || logs=''
  case "$endpoint" in
    *"$order_id"*)
      case "$logs" in
        *"$expected"*) break ;;
      esac
      ;;
  esac
  [ "$SECONDS" -lt "$deadline" ] \
    || fail "(e) demo flow" "order $order_id not notified within 30s; GET /notifications: $endpoint"
  sleep 1   # poll interval while the event travels orders -> broker -> notification
done
note "GET /notifications and the notification log both show order $order_id"
pass "(e) raw PUBLISH and the documented demo flow"

# (f)
compose restart miniq >"$WORK/restart.log" 2>&1 || fail "(f) restart" "$(cat "$WORK/restart.log")"
wait_healthy $((SECONDS + 60)) miniq || fail "(f) healthy after restart" "see the line above"
recovered=$(compose logs --no-color --no-log-prefix miniq) || fail "(f) restart" "cannot read the broker log"
recovered=$(printf '%s\n' "$recovered" | grep '^MINIQ_RECOVERED' | tail -n 1) \
  || fail "(f) recovery" "no MINIQ_RECOVERED line"
note "$recovered"
reply=$(run_bounded 20 publish smoke after-restart) || fail "(f) publish" "no reply from the broker"
note "PUBLISH smoke after-restart -> $reply (offset before the restart: $first_offset)"
[ "$reply" = "OK $((first_offset + 1))" ] \
  || fail "(f) persistence" "expected 'OK $((first_offset + 1))', got '$reply'"

# A restart keeps the container's own filesystem, so it passes even without a volume. Check the mount,
# then replace the container: only data on the named volume survives that.
mounts=$(inspect miniq '{{range .Mounts}}{{.Type}} {{.Name}} {{.Destination}}{{println}}{{end}}') \
  || fail "(f) volume" "cannot inspect miniq"
mounts=$(printf '%s\n' "$mounts" | sed '/^$/d')
[ "$mounts" = "volume miniq-smoke_miniq-data /data" ] \
  || fail "(f) volume" "expected the named volume at /data, got '$mounts'"
compose logs --no-color --no-log-prefix miniq >"$WORK/broker-before.log" \
  || fail "(f) volume" "cannot save the broker log"   # a new container starts with an empty log
old_id=$(container_id miniq)
compose up -d --no-build --no-deps --force-recreate miniq >"$WORK/recreate.log" 2>&1 \
  || fail "(f) recreate" "$(cat "$WORK/recreate.log")"
wait_healthy $((SECONDS + 60)) miniq || fail "(f) healthy after recreate" "see the line above"
[ "$(container_id miniq)" != "$old_id" ] || fail "(f) recreate" "the container was not replaced"
reply=$(run_bounded 20 publish smoke after-recreate) || fail "(f) publish" "no reply from the broker"
note "new container, same volume ($mounts): PUBLISH smoke after-recreate -> $reply"
[ "$reply" = "OK $((first_offset + 2))" ] \
  || fail "(f) persistence" "expected 'OK $((first_offset + 2))', got '$reply'"
pass "(f) offsets continue across a broker restart and a container replacement (named volume, --data-dir)"

# (g)
for svc in miniq orders notification; do
  comm=$(compose exec -T "$svc" cat /proc/1/comm) || fail "(g) PID 1" "cannot read /proc/1/comm in $svc"
  note "$svc: PID 1 is $comm"
  [ "$comm" = java ] || fail "(g) PID 1" "$svc: expected java, got $comm"
done
stop_start=$SECONDS
compose stop -t 15 miniq >"$WORK/stop.log" 2>&1 || fail "(g) stop" "$(cat "$WORK/stop.log")"
elapsed=$((SECONDS - stop_start))
state=$(inspect miniq '{{.State.ExitCode}} {{.State.OOMKilled}}') || fail "(g) stop" "cannot inspect miniq"
exit_code=${state% *}
note "docker compose stop -t 15 miniq took about ${elapsed}s; ExitCode=$exit_code OOMKilled=${state#* }"
[ "$elapsed" -lt 10 ] || fail "(g) graceful stop" "stop took ${elapsed}s, too close to the 15s grace period"
case "$exit_code" in
  143) note "143 = 128 + SIGTERM(15): the JVM got the signal, ran its shutdown hook and exited; it was not killed" ;;
  0) note "0: the broker exited normally after SIGTERM" ;;
  *) fail "(g) graceful stop" "ExitCode $exit_code (137 would mean SIGKILL after the grace period)" ;;
esac
pass "(g) PID 1 is java and SIGTERM stops the broker (ExitCode $exit_code)"

# (h)
compose logs --no-color --no-log-prefix miniq >"$WORK/broker-after.log" \
  || fail "(h) broker log" "cannot read the broker log"
logs=$(cat "$WORK/broker-before.log" "$WORK/broker-after.log")
ready=$(printf '%s\n' "$logs" | grep -c '^MINIQ_READY') || true
[ "$ready" -ge 3 ] || fail "(h) broker log" "expected MINIQ_READY from all three starts, found $ready"
printf '%s\n' "$logs" | sed 's/^/      broker log: /'
hits=$(printf '%s\n' "$logs" | grep -nE 'Exception|ERROR|SEVERE|MiniQ server failed') || true
if [ -n "$hits" ]; then
  printf '%s\n' "$hits"
  fail "(h) broker log" "exception or error lines above"
fi
pass "(h) no exception or error in the broker log"

echo "ALL CHECKS PASSED"
