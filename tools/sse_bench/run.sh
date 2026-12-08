#!/bin/sh
# Concurrent long-lived SSE: starh2 against Go net/http, Kestrel, hyper, axum
# and fourneau, over TLS h2.
#
# # The opponents
#
# Go's net/http is a mature h2 server that shares no code with anything here.
# Kestrel is the second such opponent and hyper (the Rust h2 engine under
# axum, tonic, reqwest) the third; axum is the fourth, the same engine written
# the way an axum user writes a server. fourneau is the Zig opponent: io_uring,
# one share-nothing shard per core, TLS records in the kernel (kTLS); it runs
# on x86_64 Linux only, and elsewhere the harness prints that it is not an arm.
# Every arm speaks HTTP/2 TLS with the same `data: <unix-nanos>` contract as
# server.go, not the Datastar SDK. tools/sse_bench/arms.sh builds, starts and
# names them.
#
# # starh2-slack: the same binary on the opponents' timer policy
#
# On /sse every stream ticks on its own timer. starh2 wakes each stream at its
# exact deadline and writes at once, so it sends more than one TCP segment per
# event; tokio rounds every deadline to its 1 ms tick, so hyper and axum wake
# streams together and send about ten events per segment. That buys starh2 a
# p50 of a few microseconds at a cost the starh2 row alone does not show: more
# server CPU, more softirq time (charged to no process when the kernel has
# CONFIG_IRQ_TIME_ACCOUNTING), and twice the client's CPU. The starh2-slack arm
# runs starh2 with --deadline-slack-us STARH2_SLACK_ARM_US (default 1000 on
# /sse, the tokio tick; 0 drops the arm), which rounds each handler deadline
# up so streams share wakes. Compare starh2 with starh2-slack for the price of
# exact deadlines, and starh2-slack with hyper and axum for the stacks on the
# same timer policy. /sse-broadcast wakes every stream from one ticker, not
# from a timed wait, so the setting changes nothing there and the arm is off
# by default.
#
# # Why this is not h2load
#
# h2load measures request throughput. A long-lived stream is ONE request that
# then behaves for minutes. What matters is whether event k arrives on time
# while many streams are open, so the server stamps each event with its own
# clock and the client subtracts. Both ends are local and read the same clock.
#
# # Two traps this harness exists to avoid, both hit while writing it
#
# 1. SLEEP TO A DEADLINE, NOT FOR A DURATION. A handler that sleeps for the
#    interval has a period of interval-plus-work, so it emits below the
#    requested rate and looks like it dropped events when it only ticked slowly.
#    The first version of the starh2 arm did this and read 11 percent low.
# 2. ONE RUN IS NOISE. The first pass read p50=40us for Go, then p50=531us for
#    the same unchanged binary. Worse, the arm that runs SECOND in a round wins
#    on every ordering, so a fixed order manufactures a result. This script
#    rotates the order each round and prints every round; ROUNDS defaults to
#    the number of arms, so every arm runs once in every position.
#
# # Reading the output
#
# The signal is not latency alone, it is latency TOGETHER WITH the delivered
# count. A server that keeps up delivers ~100 percent of the target. A saturated
# one pins its delivered count and its p50 grows in proportion to the overshoot.
#
# An arm's cost is three lines, not one: `server CPU`, `softirq` (Linux only:
# the machine's softirq time over the run, which the kernel may charge to no
# process; read it against the idle line printed before round 1), and the
# client's own `client CPU`. A server that sends many small segments and
# records looks cheap on the first line and pays on the other two.
set -u

REPO=$(cd "$(dirname "$0")/../.." && pwd -P)
. "$REPO/tools/bench_lock.sh"
. "$REPO/tools/sse_bench/kestrel_publish.sh"
. "$REPO/tools/sse_bench/cpu.sh"
. "$REPO/tools/sse_bench/hyper_build.sh"
. "$REPO/tools/sse_bench/arm_width.sh"
. "$REPO/tools/sse_bench/arms.sh"
STREAMS=${STREAMS:-200}
# /sse gives every stream its own timer. /sse-broadcast feeds every stream from
# one ticker, the shape of one update pushed to many viewers; its events carry
# the tick time, so its latency includes the fan-out to every stream.
SSE_PATH=${SSE_PATH:-/sse}
SECONDS_RUN=${SECONDS_RUN:-10}
INTERVAL=${INTERVAL:-10}
WARMUP=${WARMUP:-1}
STARH2_EXECUTORS=${STARH2_EXECUTORS:-2}
CONNS=${CONNS:-1}
OUT=${OUT:-/tmp/starh2-sse-bench}

PORT_starh2=19446
PORT_go=19447
PORT_kestrel=19449
PORT_hyper=19453
PORT_axum=19455
PORT_fourneau=19456
PORT_starh2_slack=19459
if [ "$SSE_PATH" = /sse ]; then STARH2_SLACK_ARM_US=${STARH2_SLACK_ARM_US:-1000}; else STARH2_SLACK_ARM_US=${STARH2_SLACK_ARM_US:-0}; fi
case $STARH2_SLACK_ARM_US in
  '' | *[!0-9]*) echo "STARH2_SLACK_ARM_US must be a whole number of microseconds, not '$STARH2_SLACK_ARM_US'" >&2; exit 2 ;;
esac
SLACK_ARM=
[ "$STARH2_SLACK_ARM_US" -gt 0 ] && SLACK_ARM=starh2-slack
OPPONENTS=$(opponent_arms)
ALL_ARMS="starh2 $SLACK_ARM $OPPONENTS"
set -- $ALL_ARMS
ROUNDS=${ROUNDS:-$#}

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
cd "$REPO"
build_opponents $OPPONENTS || exit 1

# Install to a known prefix and use THAT path. Picking the newest binary in
# .zig-cache by mtime measures whatever the last build step happened to write:
# after `zig build ci`, that is an example at a different optimize level, and
# the run then reports a number for a binary nobody asked for. Observed: a
# 4.7x improvement read back as no change at all.
./zb build starh2-bench-server -Doptimize=fast -Dzio-scheduling="${STARH2_ZIO_SCHEDULING:-work_stealing}" --prefix "$OUT/starh2" || exit 1
STARH2="$OUT/starh2/bin/starh2-bench-server"

bench_lock
if [ "$STARH2_EXECUTORS" = auto ]; then
  "$STARH2" --mode tls --port "$PORT_starh2" --sse-interval-ms "$INTERVAL" ${STARH2_EXTRA_ARGS:-} > "$(arm_log starh2)" 2>&1 &
else
  "$STARH2" --mode tls --port "$PORT_starh2" --sse-interval-ms "$INTERVAL" \
    --executors "$STARH2_EXECUTORS" ${STARH2_EXTRA_ARGS:-} > "$(arm_log starh2)" 2>&1 &
fi
PID_starh2=$!
STARH2_WIDTH=$(starh2_width "$(arm_log starh2)") || { kill $PID_starh2; bench_unlock; exit 1; }
PID_starh2_slack=
if [ -n "$SLACK_ARM" ]; then
  # The same executor count as the starh2 arm, so only the timer policy differs.
  # STARH2_EXTRA_ARGS goes first, so the slack below is the one that counts;
  # the ready line must then report exactly that slack, or the arm is not the
  # one this run says it measured.
  "$STARH2" --mode tls --port "$PORT_starh2_slack" --sse-interval-ms "$INTERVAL" \
    --executors "$STARH2_WIDTH" ${STARH2_EXTRA_ARGS:-} --deadline-slack-us "$STARH2_SLACK_ARM_US" \
    > "$(arm_log starh2-slack)" 2>&1 &
  PID_starh2_slack=$!
  slack_ready=$(wait_ready "$(arm_log starh2-slack)") || { kill $PID_starh2 $PID_starh2_slack; bench_unlock; exit 1; }
  slack_ns=$(json_int "$slack_ready" deadline_slack_ns)
  if [ "$slack_ns" != "$((STARH2_SLACK_ARM_US * 1000))" ]; then
    echo "starh2-slack asked for ${STARH2_SLACK_ARM_US} us, its ready line says deadline_slack_ns=${slack_ns:-missing}: $slack_ready" >&2
    kill $PID_starh2 $PID_starh2_slack
    bench_unlock
    exit 1
  fi
fi
WIDTH=$(opponent_width "$STARH2_WIDTH")
PIN=$(width_env "$WIDTH")
for arm in $OPPONENTS; do
  start_opponent "$arm" || { kill $PID_starh2 $PID_starh2_slack; bench_unlock; exit 1; }
done

RSS_PIDS=
cleanup() {
  kill $RSS_PIDS 2>/dev/null
  for arm in $ALL_ARMS; do kill "$(arm_pid "$arm")" 2>/dev/null; done
  wait 2>/dev/null
  bench_unlock
}
trap cleanup EXIT INT TERM

check_widths "$WIDTH" $OPPONENTS || exit 1

# An arm that never answered must not be reported as a slow arm.
for arm in $ALL_ARMS; do
  port=$(arm_port "$arm")
  if ! "$OUT/sse-client" -url "https://127.0.0.1:$port$SSE_PATH" -streams 1 -seconds 2 -warmup "$WARMUP" -label probe >/dev/null 2>&1; then
    echo "$arm on port $port did not deliver an event on $SSE_PATH — refusing to report" >&2
    exit 1
  fi
done

sample_rss() {
  pid=$1
  out=$2
  : > "$out"
  while kill -0 "$pid" 2>/dev/null; do
    ps -o rss= -p "$pid" >> "$out"
    sleep 1
  done
}

for arm in $ALL_ARMS; do
  sample_rss "$(arm_pid "$arm")" "$OUT/$(arm_key "$arm")-rss.txt" &
  RSS_PIDS="$RSS_PIDS $!"
done

target=$(( SECONDS_RUN * 1000 / INTERVAL * STREAMS ))
echo "== $SSE_PATH: $STREAMS streams, $CONNS conns, ${SECONDS_RUN}s + ${WARMUP}s warmup, one event per ${INTERVAL}ms, $ROUNDS rounds"
echo "== runtime: starh2 executors=$STARH2_EXECUTORS (=$STARH2_WIDTH)  opponents width=$WIDTH"
[ -n "$SLACK_ARM" ] && echo "== starh2-slack: starh2 with --deadline-slack-us $STARH2_SLACK_ARM_US (ready line deadline_slack_ns=$slack_ns)"
line="== arms:"
for arm in $ALL_ARMS; do line="$line $arm :$(arm_port "$arm")"; done
echo "$line"
echo "== target $target events per arm per round ($(( STREAMS * 1000 / INTERVAL )) events/s)"
rounds_note "$ROUNDS" $ALL_ARMS
softirq_idle_line $((SECONDS_RUN + WARMUP))

i=1
while [ "$i" -le "$ROUNDS" ]; do
  echo "round $i"
  for arm in $(arm_order "$i" $ALL_ARMS); do
    pid=$(arm_pid "$arm")
    port=$(arm_port "$arm")
    cpu_before=$(cpu_seconds "$pid")
    sirq_before=$(softirq_ticks)
    "$OUT/sse-client" -url "https://127.0.0.1:$port$SSE_PATH" -streams "$STREAMS" \
      -conns "$CONNS" \
      -seconds "$SECONDS_RUN" -warmup "$WARMUP" -label "$arm" | sed 's/^/  /'
    cpu_after=$(cpu_seconds "$pid")
    sirq_after=$(softirq_ticks)
    cpu_used=$(awk -v before="$cpu_before" -v after="$cpu_after" 'BEGIN { printf "%.2f", after - before }')
    echo "  $arm server CPU=${cpu_used}s (opening + warmup + measurement)"
    [ -n "$sirq_before" ] && echo "  $arm softirq=$(softirq_used "$sirq_before" "$sirq_after")s (machine-wide, charged to no process; against the idle line)"
  done
  i=$((i + 1))
done

peak_line="  peak:    "
retained_line="  retained:"
for arm in $ALL_ARMS; do
  retained=$(ps -o rss= -p "$(arm_pid "$arm")" | tr -d ' ')
  retained_line="$retained_line $arm=${retained}KB"
done
kill $RSS_PIDS 2>/dev/null
wait $RSS_PIDS 2>/dev/null
RSS_PIDS=
for arm in $ALL_ARMS; do
  peak=$(awk 'BEGIN { m=0 } $1 > m { m=$1 } END { print m }' "$OUT/$(arm_key "$arm")-rss.txt")
  peak_line="$peak_line $arm=${peak}KB"
done
echo "== RSS sampled during benchmark rounds"
echo "$peak_line"
echo "$retained_line"

# The many-streams-on-one-connection latency above mixes two effects, and the
# split rows separate them. Measured on nachos 2026-10-23 (p50): a background
# client on a SEPARATE connection cut one stream from 28-34 to 10-14 us for
# starh2 and from 28-37 to 22-24 us for Go, so part of every arm's number is the
# machine being warm. What is left is the cost of multiplexing on one
# connection: starh2 10-14 -> 8-11 at 200 streams, Go 22-24 -> 55-72. Read the
# headline row against both split rows, never alone.
#   1-quiet        one stream, nothing else running
#   1-beside-load  one stream on its own connection while STREAMS-1 streams
#                  run on another; the row is marked BG-INCOMPLETE when that
#                  background client did not deliver on every stream, because
#                  then the box was not loaded the way the label says.
# The split is a question about per-stream timers on one connection, so the
# broadcast run skips it unless asked.
if [ "$SSE_PATH" = /sse ]; then SPLIT_ROUNDS=${SPLIT_ROUNDS:-2}; else SPLIT_ROUNDS=${SPLIT_ROUNDS:-0}; fi
if [ "$SPLIT_ROUNDS" -gt 0 ] && [ "$STREAMS" -gt 1 ]; then
  echo "== latency split: 1 stream quiet vs beside $((STREAMS - 1)) streams on another connection, $SPLIT_ROUNDS rounds"
  split_quiet() {
    "$OUT/sse-client" -url "https://127.0.0.1:$2$SSE_PATH" -streams 1 -seconds "$SECONDS_RUN" -warmup "$WARMUP" \
      -label "$1 1-quiet" | grep "sse latency" | sed 's/^/  /'
  }
  split_loaded() {
    "$OUT/sse-client" -url "https://127.0.0.1:$2$SSE_PATH" -streams $((STREAMS - 1)) \
      -seconds $((SECONDS_RUN + WARMUP + 3)) -warmup 0 -label bg > "$OUT/split-bg.txt" 2>&1 &
    bg_pid=$!
    sleep 2
    row=$("$OUT/sse-client" -url "https://127.0.0.1:$2$SSE_PATH" -streams 1 -seconds "$SECONDS_RUN" -warmup "$WARMUP" \
      -label "$1 1-beside-load" | grep "sse latency")
    wait $bg_pid
    want=$((STREAMS - 1))
    if grep -q "opened=$want delivering=$want failed=0 " "$OUT/split-bg.txt"; then
      echo "  $row"
    else
      echo "  $row BG-INCOMPLETE: $(grep -o 'opened=[0-9]* delivering=[0-9]* failed=[0-9]*' "$OUT/split-bg.txt")"
    fi
  }
  j=1
  while [ "$j" -le "$SPLIT_ROUNDS" ]; do
    for arm in $ALL_ARMS; do
      port=$(arm_port "$arm")
      if [ $((j % 2)) = 1 ]; then
        split_quiet "$arm" "$port"; split_loaded "$arm" "$port"
      else
        split_loaded "$arm" "$port"; split_quiet "$arm" "$port"
      fi
    done
    j=$((j + 1))
  done
fi
cleanup
trap - EXIT INT TERM
