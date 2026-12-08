#!/bin/sh
# Characterization matrix for t-845. Adds a runner; does not change harnesses.
#
# Logs live under /tmp/perf-story/ (override PERF_STORY_OUT). Every log starts
# with uname -n, then the uptime load line, binary sha256, and the exact
# command. A scan that produces zero rows exits non-zero instead of printing
# an empty table.
#
# Darwin: 1-min load > PERF_STORY_LOAD_MAX (default 2.0) marks the row
# BLOCKED-LOADED and skips the run. Every log records the actual load line,
# so a raised gate is visible in the evidence, never silent.
# Linux: pgrep must show no leftover bench/sse servers before a row; pkill
# uses a bracket pattern so ssh's own argv is not matched.
set -eu

REPO=$(CDPATH= cd -- "$(dirname "$0")/.." && pwd -P)
OUT=${PERF_STORY_OUT:-/tmp/perf-story}
NEW_ROOT=${PERF_STORY_NEW:-$REPO}
BASE_ROOT=${PERF_STORY_BASE:-}
N=${PERF_STORY_N:-100000}
PIPELINE_N=${PERF_STORY_PIPELINE_N:-1000000}
SELF_DRIVE_N=${PERF_STORY_SELF_DRIVE_N:-100000}
H2LOAD_C=${PERF_STORY_C:-50}
H2LOAD_M=${PERF_STORY_M:-10}
H2LOAD_T=${PERF_STORY_T:-4}
ROUNDS=${PERF_STORY_ROUNDS:-3}

OS=$(uname -s)
HOST_UNAME=$(uname -n)

mkdir -p "$OUT/logs" "$OUT/bin"
ROWS="$OUT/rows.tsv"
# Truncated under the bench lock below, not here: a second instance must
# block on the lock BEFORE it can destroy an in-flight table.

sha256_file() {
  f=$1
  if command -v sha256sum >/dev/null 2>&1; then
    sha256sum "$f" | awk '{print $1}'
  else
    shasum -a 256 "$f" | awk '{print $1}'
  fi
}

load1() {
  uptime | awk '{
    for (i = 1; i <= NF; i++) {
      if ($i ~ /average/) { v = $(i + 1); gsub(/,/, "", v); print v; exit }
    }
  }'
}

darwin_loaded() {
  # Bounded settle-wait, not a snapshot: a saturating row raises the 1-min
  # load that the NEXT row's gate reads, so a snapshot gate blocks every row
  # after the first on the matrix's own wake. Wait for the wake to decay
  # (bounded by PERF_STORY_SETTLE_S) and only then call the box loaded.
  [ "$OS" = Darwin ] || return 1
  settle_deadline=$(( $(date +%s) + ${PERF_STORY_SETTLE_S:-300} ))
  while awk -v l="$(load1)" -v m="${PERF_STORY_LOAD_MAX:-2.0}" 'BEGIN { exit (l + 0 > m + 0) ? 0 : 1 }'; do
    if [ "$(date +%s)" -ge "$settle_deadline" ]; then
      return 0
    fi
    echo "settle: load $(load1) > ${PERF_STORY_LOAD_MAX:-2.0}, waiting" >&2
    sleep 15
  done
  return 1
}

write_log_header() {
  log=$1
  sha=$2
  cmd=$3
  {
    uname -n
    uptime
    echo "binary_sha256: $sha"
    echo "cmd: $cmd"
  } > "$log"
}

emit_row() {
  name=$1
  arm=$2
  status=$3
  summary=$4
  log=$5
  sha=$6
  printf '%s\t%s\t%s\t%s\t%s\t%s\n' "$name" "$arm" "$status" "$summary" "$log" "$sha" >> "$ROWS"
}

cleanup_servers() {
  pkill -f "starh2-bench-serve[r]" 2>/dev/null || true
  pkill -f "sse-serve[r]" 2>/dev/null || true
  sleep 1
}

servers_clear() {
  leftover=$(pgrep -fl "starh2-bench-serve[r]|sse-serve[r]" 2>/dev/null || true)
  if [ -n "$leftover" ]; then
    echo "leftover servers:" >&2
    echo "$leftover" >&2
    return 1
  fi
  return 0
}

before_row() {
  cleanup_servers
  servers_clear
}

arm_sha() {
  git -C "$1" rev-parse --short HEAD
}

build_bench() {
  root=$1
  prefix=$2
  (CDPATH= cd -- "$root" && ./zb build starh2-bench-server -Doptimize=fast --prefix "$prefix")
}

build_pipeline() {
  root=$1
  prefix=$2
  (CDPATH= cd -- "$root" && ./zb build -Doptimize=fast --prefix "$prefix")
}

skip_or_run() {
  name=$1
  arm=$2
  sha=$3
  cmd=$4
  log=$5
  if darwin_loaded; then
    write_log_header "$log" "$sha" "$cmd"
    echo "BLOCKED-LOADED 1-min=$(load1)" >> "$log"
    emit_row "$name" "$arm" "BLOCKED-LOADED" "1-min=$(load1)" "$log" "$sha"
    return 1
  fi
  if [ "$OS" != Darwin ]; then
    if ! before_row; then
      write_log_header "$log" "$sha" "$cmd"
      echo "BLOCKED-BUSY leftover servers" >> "$log"
      emit_row "$name" "$arm" "BLOCKED-BUSY" "leftover servers" "$log" "$sha"
      return 1
    fi
  fi
  write_log_header "$log" "$sha" "$cmd"
  return 0
}

run_logged() {
  log=$1
  shift
  set +e
  "$@" >> "$log" 2>&1
  st=$?
  set -e
  echo "exit: $st" >> "$log"
  return $st
}

NEW_SHA=$(arm_sha "$NEW_ROOT")
BASE_SHA=
if [ -n "$BASE_ROOT" ] && [ -d "$BASE_ROOT" ]; then
  BASE_SHA=$(arm_sha "$BASE_ROOT")
fi

echo "perf-story: host=$HOST_UNAME os=$OS out=$OUT"
echo "perf-story: new=$NEW_ROOT ($NEW_SHA)"
if [ -n "$BASE_SHA" ]; then
  echo "perf-story: base=$BASE_ROOT ($BASE_SHA)"
else
  echo "perf-story: base arm absent (PERF_STORY_BASE unset or missing)"
fi

echo "== build =="
build_bench "$NEW_ROOT" "$OUT/bin/new"
NEW_BIN="$OUT/bin/new/bin/starh2-bench-server"
NEW_SUM=$(sha256_file "$NEW_BIN")
build_pipeline "$NEW_ROOT" "$OUT/bin/new"
NEW_PIPE="$OUT/bin/new/bin/pipeline-bench"

BASE_BIN=
BASE_SUM=absent
BASE_PIPE=
if [ -n "$BASE_SHA" ]; then
  build_bench "$BASE_ROOT" "$OUT/bin/base"
  BASE_BIN="$OUT/bin/base/bin/starh2-bench-server"
  BASE_SUM=$(sha256_file "$BASE_BIN")
  # A base tree that installs pipeline-bench gets a binary like the new arm.
  # poop does not run its commands through a shell, so it can only compare
  # two binaries; a "cd <base> && ./zb build ..." string fails as
  # FileNotFound on the word "CDPATH=".
  build_pipeline "$BASE_ROOT" "$OUT/bin/base"
  if [ -x "$OUT/bin/base/bin/pipeline-bench" ]; then
    BASE_PIPE="$OUT/bin/base/bin/pipeline-bench"
  fi
fi

if [ -d "$NEW_ROOT/tools/sse_bench" ]; then
  (CDPATH= cd -- "$NEW_ROOT/tools/sse_bench" && [ -f go.mod ] || printf 'module ssebench\n\ngo 1.26\n' > go.mod
   go build -o "$OUT/sse-client" ./client.go)
fi

# One lock for the whole measurement phase: a matrix run owns the box.
# Nested harnesses (mixed.sh, run.sh) see BENCH_LOCK_HELD and skip.
. "$(cd "$(dirname "$0")" && pwd -P)/bench_lock.sh"
bench_lock
: > "$ROWS"

bench_row_status() {
  log=$1
  if grep -q 'CLIENT-LIMITED' "$log"; then
    echo CLIENT-LIMITED
  elif grep -q '^exit: 0$' "$log"; then
    echo ok
  else
    echo FAIL
  fi
}

packed() {
  arm=$1
  root=$2
  bin=$3
  sum=$4
  name="packed-tls-h2c"
  log="$OUT/logs/${name}-${arm}.log"
  cmd="cd $root && ./zb build bench -Doptimize=fast -- -n $N -c $H2LOAD_C -m $H2LOAD_M -t $H2LOAD_T --rounds $ROUNDS"
  if skip_or_run "$name" "$arm" "$sum" "$cmd" "$log"; then
    run_logged "$log" sh -c "CDPATH= cd -- \"$root\" && ./zb build bench -Doptimize=fast -- -n $N -c $H2LOAD_C -m $H2LOAD_M -t $H2LOAD_T --rounds $ROUNDS" || true
    st=$(bench_row_status "$log")
    emit_row "$name" "$arm" "$st" "see log" "$log" "$sum"
  fi
}

packed "$NEW_SHA" "$NEW_ROOT" "$NEW_BIN" "$NEW_SUM"
if [ -n "$BASE_SHA" ]; then
  packed "$BASE_SHA" "$BASE_ROOT" "$BASE_BIN" "$BASE_SUM"
else
  log="$OUT/logs/packed-tls-h2c-base-missing.log"
  write_log_header "$log" "absent" "PERF_STORY_BASE missing"
  echo "GAP: no 55835a4 tree on this machine" >> "$log"
  emit_row "packed-tls-h2c" "55835a4" "GAP" "no base tree" "$log" "absent"
fi


mixed_row() {
  arm=$1
  root=$2
  sum=$3
  name="mixed"
  log="$OUT/logs/${name}-${arm}.log"
  cmd="cd $root && STREAMS=32 INTERVAL=10 SECONDS_RUN=5 WARMUP=1 ONESHOT_WORKERS=8 STARH2_EXECUTORS=2 ROUNDS=$ROUNDS OUT=$OUT/mixed-$arm tools/sse_bench/mixed.sh"
  if skip_or_run "$name" "$arm" "$sum" "$cmd" "$log"; then
    if run_logged "$log" env STREAMS=32 INTERVAL=10 SECONDS_RUN=5 WARMUP=1 ONESHOT_WORKERS=8 STARH2_EXECUTORS=2 ROUNDS="$ROUNDS" OUT="$OUT/mixed-$arm" "$root/tools/sse_bench/mixed.sh"; then
      emit_row "$name" "$arm" "ok" "see log" "$log" "$sum"
    else
      emit_row "$name" "$arm" "FAIL" "mixed.sh exit non-zero" "$log" "$sum"
    fi
  fi
}

if [ -f "$NEW_ROOT/tools/sse_bench/mixed.sh" ]; then
  mixed_row "$NEW_SHA" "$NEW_ROOT" "$NEW_SUM"
fi
if [ -n "$BASE_SHA" ] && [ -f "$BASE_ROOT/tools/sse_bench/mixed.sh" ]; then
  mixed_row "$BASE_SHA" "$BASE_ROOT" "$BASE_SUM"
elif [ -z "$BASE_SHA" ]; then
  log="$OUT/logs/mixed-base-missing.log"
  write_log_header "$log" "absent" "PERF_STORY_BASE missing"
  echo "GAP: no 55835a4 tree" >> "$log"
  emit_row "mixed" "55835a4" "GAP" "no base tree" "$log" "absent"
fi

# sse-200 gives every stream its own timer; sse-200-broadcast feeds all 200
# from one ticker, the fan-out shape. Read the CPU columns of both: starh2
# wakes for every per-stream deadline and sends at once, which buys latency
# with CPU, and the broadcast row shows its cost when events arrive together.
# On sse-200, run.sh also runs starh2-slack (1 ms deadline slack, the tokio
# tick): the starh2 row against it is the price of exact deadlines, and it
# against hyper and axum compares the stacks on the same timer policy.
sse_row() {
  arm=$1
  root=$2
  sum=$3
  path=${4:-/sse}
  name="sse-200"
  dir="sse-$arm"
  if [ "$path" != /sse ]; then
    name="sse-200-broadcast"
    dir="sse-bc-$arm"
  fi
  log="$OUT/logs/${name}-${arm}.log"
  if [ "$path" != /sse ] && ! grep -q sse-broadcast "$root/tools/sse_bench/server.go"; then
    write_log_header "$log" "$sum" "skipped: $root has no /sse-broadcast on every arm"
    emit_row "$name" "$arm" "EXCLUDED" "route not in this tree" "$log" "$sum"
    return 0
  fi
  cmd="cd $root && SSE_PATH=$path STREAMS=200 SECONDS_RUN=10 INTERVAL=10 WARMUP=1 STARH2_EXECUTORS=2 OUT=$OUT/$dir tools/sse_bench/run.sh"
  if skip_or_run "$name" "$arm" "$sum" "$cmd" "$log"; then
    if run_logged "$log" env SSE_PATH="$path" STREAMS=200 SECONDS_RUN=10 INTERVAL=10 WARMUP=1 STARH2_EXECUTORS=2 OUT="$OUT/$dir" "$root/tools/sse_bench/run.sh"; then
      emit_row "$name" "$arm" "ok" "see log" "$log" "$sum"
    else
      emit_row "$name" "$arm" "FAIL" "run.sh exit non-zero" "$log" "$sum"
    fi
  fi
}

sse_row "$NEW_SHA" "$NEW_ROOT" "$NEW_SUM"
sse_row "$NEW_SHA" "$NEW_ROOT" "$NEW_SUM" /sse-broadcast
if [ -n "$BASE_SHA" ]; then
  sse_row "$BASE_SHA" "$BASE_ROOT" "$BASE_SUM"
  sse_row "$BASE_SHA" "$BASE_ROOT" "$BASE_SUM" /sse-broadcast
else
  log="$OUT/logs/sse-200-base-missing.log"
  write_log_header "$log" "absent" "PERF_STORY_BASE missing"
  echo "GAP: no 55835a4 tree" >> "$log"
  emit_row "sse-200" "55835a4" "GAP" "no base tree" "$log" "absent"
fi

pipeline_hf() {
  arm=$1
  root=$2
  pipe=$3
  sum=$4
  name="pipeline-hyperfine"
  log="$OUT/logs/${name}-${arm}.log"
  if [ -n "$pipe" ] && [ -x "$pipe" ]; then
    psum=$(sha256_file "$pipe")
    cmd="hyperfine --warmup 1 --runs 3 '$pipe -n $PIPELINE_N --rounds 5'"
    if skip_or_run "$name" "$arm" "$psum" "$cmd" "$log"; then
      if run_logged "$log" hyperfine --warmup 1 --runs 3 "$pipe -n $PIPELINE_N --rounds 5"; then
        emit_row "$name" "$arm" "ok" "hyperfine binary" "$log" "$psum"
      else
        emit_row "$name" "$arm" "FAIL" "hyperfine exit non-zero" "$log" "$psum"
      fi
    fi
  else
    cmd="cd $root && ./zb build bench-pipeline -Doptimize=fast -- -n $PIPELINE_N --rounds 5"
    if skip_or_run "$name" "$arm" "$sum" "$cmd" "$log"; then
      if run_logged "$log" sh -c "CDPATH= cd -- \"$root\" && ./zb build bench-pipeline -Doptimize=fast -- -n $PIPELINE_N --rounds 5"; then
        emit_row "$name" "$arm" "ok" "zb build bench-pipeline" "$log" "$sum"
      else
        emit_row "$name" "$arm" "FAIL" "bench-pipeline exit non-zero" "$log" "$sum"
      fi
    fi
  fi
}

pipeline_hf "$NEW_SHA" "$NEW_ROOT" "$NEW_PIPE" "$NEW_SUM"
if [ -n "$BASE_SHA" ]; then
  pipeline_hf "$BASE_SHA" "$BASE_ROOT" "$BASE_PIPE" "$BASE_SUM"
else
  log="$OUT/logs/pipeline-hyperfine-base-missing.log"
  write_log_header "$log" "absent" "PERF_STORY_BASE missing"
  echo "GAP: no 55835a4 tree" >> "$log"
  emit_row "pipeline-hyperfine" "55835a4" "GAP" "no base tree" "$log" "absent"
fi

if [ "$OS" = Linux ] && command -v poop >/dev/null 2>&1; then
  name="pipeline-poop"
  log="$OUT/logs/${name}.log"
  if [ -n "$BASE_PIPE" ] && [ -x "$NEW_PIPE" ]; then
    cmd="poop --duration 15000 '$BASE_PIPE -n $PIPELINE_N --rounds 5' '$NEW_PIPE -n $PIPELINE_N --rounds 5'"
    if skip_or_run "$name" "$NEW_SHA+$BASE_SHA" "$NEW_SUM" "$cmd" "$log"; then
      if run_logged "$log" poop --duration 15000 "$BASE_PIPE -n $PIPELINE_N --rounds 5" "$NEW_PIPE -n $PIPELINE_N --rounds 5"; then
        emit_row "$name" "$NEW_SHA+$BASE_SHA" "ok" "poop both arms" "$log" "$NEW_SUM"
      else
        emit_row "$name" "$NEW_SHA+$BASE_SHA" "FAIL" "poop exit non-zero" "$log" "$NEW_SUM"
      fi
    fi
  else
    cmd="poop --duration 15000 '$NEW_PIPE -n $PIPELINE_N --rounds 5'"
    if skip_or_run "$name" "$NEW_SHA" "$NEW_SUM" "$cmd" "$log"; then
      if run_logged "$log" poop --duration 15000 "$NEW_PIPE -n $PIPELINE_N --rounds 5"; then
        emit_row "$name" "$NEW_SHA" "ok" "poop new arm only" "$log" "$NEW_SUM"
      else
        emit_row "$name" "$NEW_SHA" "FAIL" "poop exit non-zero" "$log" "$NEW_SUM"
      fi
    fi
  fi
else
  log="$OUT/logs/pipeline-poop-skip.log"
  write_log_header "$log" "absent" "poop not on this OS"
  echo "GAP: poop is Linux-only (brief)" >> "$log"
  emit_row "pipeline-poop" "$OS" "GAP" "poop not available" "$log" "absent"
fi

peak_rss() {
  arm=$1
  bin=$2
  sum=$3
  name="peak-rss-200"
  log="$OUT/logs/${name}-${arm}.log"
  port=19460
  time_log="$OUT/logs/${name}-${arm}.time"
  if [ "$OS" = Darwin ]; then
    time_cmd="/usr/bin/time -l"
  else
    time_cmd="/usr/bin/time -v"
  fi
  cmd="$time_cmd $bin --mode tls --port $port --sse-interval-ms 10 --executors 2 ; sse-client 200 streams 10s"
  if skip_or_run "$name" "$arm" "$sum" "$cmd" "$log"; then
    set +e
    $time_cmd "$bin" --mode tls --port "$port" --sse-interval-ms 10 --executors 2 > "$OUT/logs/${name}-${arm}.server" 2>"$time_log" &
    spid=$!
    set -e
    i=0
    while [ "$i" -lt 50 ]; do
      if grep -q '"ready":true' "$OUT/logs/${name}-${arm}.server" 2>/dev/null; then
        break
      fi
      i=$((i + 1))
      sleep 0.1
    done
    set +e
    "$OUT/sse-client" -url "https://127.0.0.1:${port}/sse" -streams 200 -seconds 10 -warmup 1 -label "peak-$arm" >> "$log" 2>&1
    # $spid is the /usr/bin/time WRAPPER. TERM must go to its child (the
    # server): BSD time dies on TERM without printing stats, which produced
    # the "no peak line" FAILs on both OSes AND orphaned the server on the
    # fixed port. time prints its stats only after the child exits.
    server_pid=$(pgrep -P "$spid" 2>/dev/null | head -1)
    kill -TERM "${server_pid:-$spid}" 2>/dev/null
    i=0
    while [ "$i" -lt 100 ] && kill -0 "$spid" 2>/dev/null; do
      i=$((i + 1))
      sleep 0.1
    done
    server_exit=ok
    if kill -0 "$spid" 2>/dev/null; then
      server_exit=hung
      [ -n "${server_pid:-}" ] && kill -KILL "$server_pid" 2>/dev/null
      kill -KILL "$spid" 2>/dev/null
    fi
    wait "$spid" 2>/dev/null
    set -e
    {
      echo "time output:"
      cat "$time_log"
    } >> "$log"
    peak=$(awk '
      /maximum resident set size/ { print $1; exit }
      /Maximum resident set size/ { print $6; exit }
    ' "$time_log")
    if [ "$server_exit" = hung ]; then
      emit_row "$name" "$arm" "FAIL" "server did not exit on TERM" "$log" "$sum"
    elif [ -n "$peak" ]; then
      emit_row "$name" "$arm" "ok" "peak=$peak" "$log" "$sum"
    else
      emit_row "$name" "$arm" "FAIL" "no peak line" "$log" "$sum"
    fi
  fi
}

if [ -x "$OUT/sse-client" ]; then
  peak_rss "$NEW_SHA" "$NEW_BIN" "$NEW_SUM"
  if [ -n "$BASE_BIN" ]; then
    peak_rss "$BASE_SHA" "$BASE_BIN" "$BASE_SUM"
  else
    log="$OUT/logs/peak-rss-200-base-missing.log"
    write_log_header "$log" "absent" "PERF_STORY_BASE missing"
    echo "GAP: no 55835a4 tree" >> "$log"
    emit_row "peak-rss-200" "55835a4" "GAP" "no base tree" "$log" "absent"
  fi
else
  log="$OUT/logs/peak-rss-200-no-client.log"
  write_log_header "$log" "absent" "sse-client missing"
  echo "GAP: go client did not build" >> "$log"
  emit_row "peak-rss-200" "all" "GAP" "no sse-client" "$log" "absent"
fi

# h2load_check FILE N: every h2load run that hyperfine timed (and its warmup)
# must have answered all N requests with none failed, errored or timed out.
# h2load exits 0 with failed requests, so hyperfine's exit says nothing, and a
# server that fails requests fast would read as a faster server. hyperfine runs
# with --show-output so each run's summary is in FILE; --output=FILE would keep
# only the last run, because each run truncates the file. The number of
# summaries must be the run count hyperfine reports plus the one warmup, or
# some run printed nothing and was not checked. hyperfine 2 runs the command
# without a shell, so the h2load command line must stay free of shell syntax. Prints one line saying what it
# found; returns non-zero on any bad or missing run.
h2load_check() {
  awk -v want="$2" '
    # hyperfine 2: "Benchmark 1: <command> (50 runs)", printed after the runs.
    /^Benchmark [0-9]+: .*\([0-9]+ runs\)$/ { runs = $(NF - 1); sub(/^\(/, "", runs) }
    /^requests:/ {
      seen++
      line = $0
      gsub(/,/, "", line)
      n = split(line, f, " ")
      for (k = 2; k < n; k++) v[f[k + 1]] = f[k]
      if (v["succeeded"] != want || v["failed"] != 0 || v["errored"] != 0 || v["timeout"] != 0) {
        bad++
        if (example == "") example = $0
      }
    }
    END {
      if (runs == "") { print "h2load check: no hyperfine run count"; exit 1 }
      if (seen != runs + 1) { printf "h2load check: %d request summaries for %d runs + 1 warmup\n", seen, runs; exit 1 }
      if (bad > 0) { printf "h2load check: %d of %d runs did not answer all %d requests cleanly, e.g. %s\n", bad, seen, want, example; exit 1 }
      printf "h2load check: %d runs + 1 warmup, each %d of %d succeeded, 0 failed, 0 errored, 0 timeout\n", runs, want, want
    }' "$1"
}

h2load_hf() {
  arm=$1
  bin=$2
  sum=$3
  mode=$4
  name="whole-h2load-hyperfine-${mode}"
  log="$OUT/logs/${name}-${arm}.log"
  port=19470
  if [ "$mode" = tls ]; then
    url="https://127.0.0.1:${port}/"
    start_args="--mode tls --port $port"
  else
    url="http://127.0.0.1:${port}/"
    start_args="--mode h2c --port $port"
  fi
  cmd="hyperfine --warmup 1 --show-output h2load -n $N -c $H2LOAD_C -m $H2LOAD_M -t $H2LOAD_T $url  (server $bin $start_args)"
  if skip_or_run "$name" "$arm" "$sum" "$cmd" "$log"; then
    set +e
    "$bin" $start_args > "$OUT/logs/${name}-${arm}.server" 2>&1 &
    spid=$!
    set -e
    i=0
    while [ "$i" -lt 50 ]; do
      if grep -q '"ready":true' "$OUT/logs/${name}-${arm}.server" 2>/dev/null; then
        break
      fi
      i=$((i + 1))
      sleep 0.1
    done
    set +e
    hf_out="$OUT/logs/${name}-${arm}.hyperfine"
    hyperfine --warmup 1 --show-output "h2load -n $N -c $H2LOAD_C -m $H2LOAD_M -t $H2LOAD_T $url" > "$hf_out" 2>&1
    hf=$?
    kill -TERM "$spid" 2>/dev/null
    wait "$spid" 2>/dev/null
    check=$(h2load_check "$hf_out" "$N")
    checked=$?
    set -e
    cat "$hf_out" >> "$log"
    echo "exit: $hf" >> "$log"
    echo "$check" >> "$log"
    if [ "$hf" -ne 0 ]; then
      emit_row "$name" "$arm" "FAIL" "hyperfine exit $hf" "$log" "$sum"
    elif [ "$checked" -ne 0 ]; then
      emit_row "$name" "$arm" "FAIL" "$check" "$log" "$sum"
    else
      emit_row "$name" "$arm" "ok" "h2load hyperfine, every run clean" "$log" "$sum"
    fi
  fi
}

h2load_hf "$NEW_SHA" "$NEW_BIN" "$NEW_SUM" tls
h2load_hf "$NEW_SHA" "$NEW_BIN" "$NEW_SUM" h2c
if [ -n "$BASE_BIN" ]; then
  h2load_hf "$BASE_SHA" "$BASE_BIN" "$BASE_SUM" tls
  h2load_hf "$BASE_SHA" "$BASE_BIN" "$BASE_SUM" h2c
else
  log="$OUT/logs/whole-h2load-hyperfine-base-missing.log"
  write_log_header "$log" "absent" "PERF_STORY_BASE missing"
  echo "GAP: no 55835a4 tree" >> "$log"
  emit_row "whole-h2load-hyperfine" "55835a4" "GAP" "no base tree" "$log" "absent"
fi

selfdrive_hf() {
  name="whole-selfdrive-hyperfine"
  log="$OUT/logs/${name}-${NEW_SHA}.log"
  cmd="hyperfine --warmup 1 $NEW_BIN --mode tls --port 0 --self-drive-oneshots $SELF_DRIVE_N"
  if skip_or_run "$name" "$NEW_SHA" "$NEW_SUM" "$cmd" "$log"; then
    if run_logged "$log" hyperfine --warmup 1 "$NEW_BIN --mode tls --port 0 --self-drive-oneshots $SELF_DRIVE_N"; then
      emit_row "$name" "$NEW_SHA" "ok" "self-drive $SELF_DRIVE_N" "$log" "$NEW_SUM"
    else
      emit_row "$name" "$NEW_SHA" "FAIL" "hyperfine exit non-zero" "$log" "$NEW_SUM"
    fi
  fi
}

selfdrive_hf
if [ -z "$BASE_SHA" ]; then
  :
else
  log="$OUT/logs/whole-selfdrive-hyperfine-base-excluded.log"
  write_log_header "$log" "$BASE_SUM" "55835a4 excluded: flag not backported"
  echo "excluded by brief: 55835a4 stays byte-identical" >> "$log"
  emit_row "whole-selfdrive-hyperfine" "$BASE_SHA" "EXCLUDED" "flag not backported" "$log" "$BASE_SUM"
fi

if [ "$OS" = Linux ] && command -v poop >/dev/null 2>&1; then
  name="whole-selfdrive-poop"
  log="$OUT/logs/${name}.log"
  cmd="poop --duration 10000 '$NEW_BIN --mode tls --port 0 --self-drive-oneshots $SELF_DRIVE_N'"
  if skip_or_run "$name" "$NEW_SHA" "$NEW_SUM" "$cmd" "$log"; then
    if run_logged "$log" poop --duration 10000 "$NEW_BIN --mode tls --port 0 --self-drive-oneshots $SELF_DRIVE_N"; then
      emit_row "$name" "$NEW_SHA" "ok" "self-drive poop" "$log" "$NEW_SUM"
    else
      emit_row "$name" "$NEW_SHA" "FAIL" "poop exit non-zero" "$log" "$NEW_SUM"
    fi
  fi
else
  log="$OUT/logs/whole-selfdrive-poop-skip.log"
  write_log_header "$log" "absent" "poop not on this OS"
  echo "GAP: poop is Linux-only (brief)" >> "$log"
  emit_row "whole-selfdrive-poop" "$OS" "GAP" "poop not available" "$log" "absent"
fi

if [ "$OS" = Linux ]; then
  name="observe-bimodal"
  log="$OUT/logs/${name}.log"
  obs_prefix="$OUT/bin/observe"
  cmd="./zb build starh2-bench-server -Doptimize=fast -Dobserve=true ; oneshot-only rounds with /trace"
  if skip_or_run "$name" "$NEW_SHA" "observe-pending" "$cmd" "$log"; then
    if run_logged "$log" sh -c "CDPATH= cd -- \"$NEW_ROOT\" && ./zb build starh2-bench-server -Doptimize=fast -Dobserve=true --prefix \"$obs_prefix\""; then
      obs_bin="$obs_prefix/bin/starh2-bench-server"
      obs_sum=$(sha256_file "$obs_bin")
      port=19480
      set +e
      "$obs_bin" --mode tls --port "$port" --executors 2 --trace > "$OUT/logs/${name}.server" 2>&1 &
      spid=$!
      set -e
      i=0
      while [ "$i" -lt 50 ]; do
        if grep -q '"ready":true' "$OUT/logs/${name}.server" 2>/dev/null; then
          break
        fi
        i=$((i + 1))
        sleep 0.1
      done
      r=1
      while [ "$r" -le 6 ]; do
        echo "round $r" >> "$log"
        curl -sk --http2 "https://127.0.0.1:${port}/trace" > "$OUT/logs/${name}.r${r}.before.json"
        set +e
        "$OUT/sse-client" -streams 0 -oneshot-url "https://127.0.0.1:${port}/" \
          -oneshot-workers 8 -seconds 5 -warmup 1 -label "observe-r$r" >> "$log" 2>&1
        set -e
        curl -sk --http2 "https://127.0.0.1:${port}/trace" > "$OUT/logs/${name}.r${r}.after.json"
        r=$((r + 1))
      done
      kill -TERM "$spid" 2>/dev/null
      wait "$spid" 2>/dev/null || true
      emit_row "$name" "$NEW_SHA" "ok" "6 oneshot-only rounds + /trace" "$log" "$obs_sum"
    else
      emit_row "$name" "$NEW_SHA" "FAIL" "observe build failed" "$log" "absent"
    fi
  fi
else
  log="$OUT/logs/observe-bimodal-skip.log"
  write_log_header "$log" "absent" "Linux-only anomaly"
  echo "GAP: bimodal oneshot-only is the Linux anomaly (brief §4.2)" >> "$log"
  emit_row "observe-bimodal" "$OS" "GAP" "Linux-only" "$log" "absent"
fi

cleanup_servers
bench_unlock

echo
echo "== matrix $HOST_UNAME =="
if [ ! -s "$ROWS" ]; then
  echo "FAIL: zero rows written to $ROWS" >&2
  exit 1
fi
rowcount=$(awk 'END { print NR }' "$ROWS")
if [ "$rowcount" -eq 0 ]; then
  echo "FAIL: zero rows written to $ROWS" >&2
  exit 1
fi

printf '%-28s %-12s %-16s %-40s %s\n' "ROW" "ARM" "STATUS" "SUMMARY" "LOG"
awk -F'\t' '{ printf "%-28s %-12s %-16s %-40s %s\n", $1, $2, $3, $4, $5 }' "$ROWS"
echo
echo "rows=$rowcount logs=$OUT/logs rows_file=$ROWS"
echo "new_bin_sha256=$NEW_SUM"
echo "base_bin_sha256=$BASE_SUM"
