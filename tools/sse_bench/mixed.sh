#!/bin/sh
# Mixed SSE + oneshot on ONE TLS connection, starh2 against Go net/http,
# Kestrel, hyper, axum and fourneau (HTTP/2 TLS; fourneau on x86_64 Linux
# only, see tools/sse_bench/arms.sh).
#
# A oneshot bench cannot value the connection split: complete handlers never
# occupy a task, so ingest is never at risk of parking. This run keeps SSE
# handlers live on the socket and fires oneshots on the same Transports.
# Both numbers have to stay up. Great oneshot rps with zero SSE events is
# not a win; SSE events with zero oneshots means ingest parked.
#
# http2.zig is not an arm. Its handler API is one-shot (`setBody`, no flush),
# so it cannot occupy the socket the way this measurement needs. That absence
# is printed rather than omitted. Every arm here streams. The event contract
# matches server.go (`data: <unix-nanos>`), not the Datastar SDK.
#
# Traps carried from run.sh: sleep to a deadline (server side), rotate the
# arm order, print every round, install the bench server to a known prefix.
set -u

REPO=$(cd "$(dirname "$0")/../.." && pwd -P)
. "$REPO/tools/bench_lock.sh"
. "$REPO/tools/sse_bench/kestrel_publish.sh"
. "$REPO/tools/sse_bench/cpu.sh"
. "$REPO/tools/sse_bench/hyper_build.sh"
. "$REPO/tools/sse_bench/arm_width.sh"
. "$REPO/tools/sse_bench/arms.sh"
STREAMS=${STREAMS:-32}
SECONDS_RUN=${SECONDS_RUN:-5}
INTERVAL=${INTERVAL:-10}
ROUNDS=${ROUNDS:-3}
WARMUP=${WARMUP:-1}
ONESHOT_WORKERS=${ONESHOT_WORKERS:-8}
# CONNS=1 is the Datastar socket (default). CONNS=50 ONESHOT_WORKERS=500
# is the official h2load shape (-c 50 -m 10). STREAMS=0 skips mixed/stall
# and keeps only oneshot-only.
CONNS=${CONNS:-1}
STARH2_EXECUTORS=${STARH2_EXECUTORS:-2}
OUT=${OUT:-/tmp/starh2-sse-mixed}

PORT_starh2=19450
PORT_go=19451
PORT_kestrel=19452
PORT_hyper=19454
PORT_axum=19457
PORT_fourneau=19458
OPPONENTS=$(opponent_arms)
ALL_ARMS="starh2 $OPPONENTS"

command -v go >/dev/null 2>&1 || {
  echo "go is required for the go-net/http arm; it is not installed" >&2
  exit 1
}

# A fresh clone has no testdata/*.pem (gitignored, generated). Without it
# every TLS arm dies before its ready line and the harness would only say
# "no ready line", so check first and print the command that creates it.
for f in testdata/cert.pem testdata/key.pem; do
  [ -f "$REPO/$f" ] || {
    echo "$f is missing; create it with:" >&2
    echo "  openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -keyout testdata/key.pem -out testdata/cert.pem -days 365 -nodes -subj '/CN=localhost'" >&2
    exit 1
  }
done
mkdir -p "$OUT"
cd "$REPO/tools/sse_bench"
[ -f go.mod ] || printf 'module ssebench\n\ngo 1.26\n' > go.mod
go build -o "$OUT/sse-client" ./client.go || exit 1

# zio scheduling is a build option, not a server flag, so an A/B builds two
# binaries. STARH2_ZIO_SCHEDULING=pinned builds the migration-off arm.
if [ -n "${STARH2_TASK_MIGRATION:-}" ]; then
  echo "FAIL: STARH2_TASK_MIGRATION is gone. zio scheduling is the build option -Dzio-scheduling: set STARH2_ZIO_SCHEDULING=pinned for migration off (default work_stealing)." >&2
  exit 2
fi
STARH2_ZIO_SCHEDULING=${STARH2_ZIO_SCHEDULING:-work_stealing}
cd "$REPO"
./zb build starh2-bench-server -Doptimize=fast -Dzio-scheduling="$STARH2_ZIO_SCHEDULING" --prefix "$OUT/starh2" || exit 1
STARH2="$OUT/starh2/bin/starh2-bench-server"
build_opponents $OPPONENTS || exit 1

TRACE_ARGS=
if [ "${TRACE:-0}" != 0 ]; then
  TRACE_ARGS=--trace
fi
EXECUTOR_ARGS=
if [ "$STARH2_EXECUTORS" != auto ]; then
  EXECUTOR_ARGS="--executors $STARH2_EXECUTORS"
fi
bench_lock
"$STARH2" --mode tls --port "$PORT_starh2" --sse-interval-ms "$INTERVAL" \
  $EXECUTOR_ARGS $TRACE_ARGS ${STARH2_EXTRA_ARGS:-} > "$(arm_log starh2)" 2>&1 &
PID_starh2=$!
STARH2_WIDTH=$(starh2_width "$(arm_log starh2)") || { kill $PID_starh2; bench_unlock; exit 1; }
WIDTH=$(opponent_width "$STARH2_WIDTH")
PIN=$(width_env "$WIDTH")
for arm in $OPPONENTS; do
  start_opponent "$arm" || { kill $PID_starh2; bench_unlock; exit 1; }
done

cleanup() {
  for arm in $ALL_ARMS; do kill "$(arm_pid "$arm")" 2>/dev/null; done
  wait 2>/dev/null
  bench_unlock
}
trap cleanup EXIT INT TERM

check_widths "$WIDTH" $OPPONENTS || exit 1

for arm in $ALL_ARMS; do
  port=$(arm_port "$arm")
  if ! "$OUT/sse-client" -url "https://127.0.0.1:$port/sse" -streams 1 -seconds 1 -warmup 0 -label probe >/dev/null 2>&1; then
    echo "$arm on port $port did not deliver an SSE event — refusing to report" >&2
    exit 1
  fi
  if ! "$OUT/sse-client" -streams 0 -oneshot-url "https://127.0.0.1:$port/" -oneshot-workers 1 -seconds 1 -warmup 0 -label probe >/dev/null 2>&1; then
    echo "$arm on port $port did not answer GET / — refusing to report" >&2
    exit 1
  fi
done

sse_target=$(( SECONDS_RUN * 1000 / INTERVAL * STREAMS ))
echo "== mixed SSE + oneshot, one TLS connection per arm"
echo "== $STREAMS SSE streams, ${SECONDS_RUN}s + ${WARMUP}s warmup, one event per ${INTERVAL}ms, $ONESHOT_WORKERS oneshot workers, $CONNS conns, $ROUNDS rounds"
echo "== starh2 executors=$STARH2_EXECUTORS (=$STARH2_WIDTH)  opponents width=$WIDTH  SSE target $sse_target events/arm/round"
line="== arms:"
for arm in $ALL_ARMS; do line="$line $arm :$(arm_port "$arm")"; done
echo "$line"
echo "== http2.zig is not an arm: one-shot handler API, no flush"
rounds_note "$ROUNDS" $ALL_ARMS
# One arm's block is one client run, or two when STREAMS > 0 (oneshot-only,
# then mixed), so the idle window matches that length.
if [ "$STREAMS" -gt 0 ]; then idle_s=$((2 * (SECONDS_RUN + WARMUP))); else idle_s=$((SECONDS_RUN + WARMUP)); fi
softirq_idle_line "$idle_s"

i=1
while [ "$i" -le "$ROUNDS" ]; do
  echo "round $i"
  for arm in $(arm_order "$i" $ALL_ARMS); do
    pid=$(arm_pid "$arm")
    port=$(arm_port "$arm")
    echo "  --- $arm oneshot-only ---"
    cpu_before=$(cpu_seconds "$pid")
    sirq_before=$(softirq_ticks)
    "$OUT/sse-client" -streams 0 -conns "$CONNS" \
      -oneshot-url "https://127.0.0.1:$port/" \
      -oneshot-workers "$ONESHOT_WORKERS" \
      -seconds "$SECONDS_RUN" -warmup "$WARMUP" -label "$arm" | sed 's/^/  /'
    if [ "$STREAMS" -gt 0 ]; then
      echo "  --- $arm mixed ---"
      "$OUT/sse-client" -url "https://127.0.0.1:$port/sse" -streams "$STREAMS" \
        -conns "$CONNS" \
        -oneshot-url "https://127.0.0.1:$port/" \
        -oneshot-workers "$ONESHOT_WORKERS" \
        -seconds "$SECONDS_RUN" -warmup "$WARMUP" -label "$arm" | sed 's/^/  /'
    fi
    cpu_after=$(cpu_seconds "$pid")
    sirq_after=$(softirq_ticks)
    cpu_used=$(awk -v before="$cpu_before" -v after="$cpu_after" 'BEGIN { printf "%.2f", after - before }')
    echo "  $arm server CPU=${cpu_used}s (oneshot-only + mixed, including warmup)"
    [ -n "$sirq_before" ] && echo "  $arm softirq=$(softirq_used "$sirq_before" "$sirq_after")s (machine-wide, charged to no process; against the idle line)"
  done
  i=$((i + 1))
done

if [ "${STALL:-1}" != 0 ] && [ "$STREAMS" -ge 2 ]; then
  echo "stall: one SSE stream stops reading; p99 of the others + oneshot rps"
  for arm in $ALL_ARMS; do
    port=$(arm_port "$arm")
    echo "  --- $arm mixed + stall ---"
    "$OUT/sse-client" -url "https://127.0.0.1:$port/sse" -streams "$STREAMS" -conns "$CONNS" -stall \
      -oneshot-url "https://127.0.0.1:$port/" -oneshot-workers "$ONESHOT_WORKERS" \
      -seconds "$SECONDS_RUN" -warmup "$WARMUP" -label "$arm" | sed 's/^/  /'
  done
fi

if [ "${TRACE:-0}" != 0 ]; then
  echo "== /trace inbound leftover (after oneshot-only + mixed + stall)"
  curl -sk --http2 "https://127.0.0.1:$PORT_starh2/trace" > "$OUT/trace.json"
  python3 - "$OUT/trace.json" <<'PY'
import json, sys
b = json.load(open(sys.argv[1]))
def d(k):
    return b.get(k, 0)
take = d("read_take_n")
left0 = d("read_left_0")
print(
    "  takes=%d  leftover: 0=%d 1=%d 2=%d 3=%d >=4=%d"
    % (take, left0, d("read_left_1"), d("read_left_2"), d("read_left_3"), d("read_left_ge4"))
)
print(
    "  mean leftover=%.2f  max=%d  backlog_rate=%.2f%%"
    % (d("read_left_sum") / max(take, 1), b.get("read_left_max", 0), 100.0 * (take - left0) / max(take, 1))
)
b1 = d("inbound_batch_1"); b2 = d("inbound_batch_2"); b3 = d("inbound_batch_3"); b4 = d("inbound_batch_4")
turns = b1 + b2 + b3 + b4
print(
    "  ingest turns: 1=%d 2=%d 3=%d 4=%d  mean chunks/turn=%.2f"
    % (b1, b2, b3, b4, (b1 + 2 * b2 + 3 * b3 + 4 * b4) / max(turns, 1))
)
PY
fi

cleanup
trap - EXIT INT TERM
