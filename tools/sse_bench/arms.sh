# Sourced by run.sh / mixed.sh / perf-arms.sh, after kestrel_publish.sh,
# hyper_build.sh and arm_width.sh. REPO and OUT must already be set.
#
# The opponent arms, built, started and named in one place, so a new arm is
# one entry here and not one more copy of every loop in every script.
#
#   go-net/http  tools/sse_bench/server.go
#   kestrel      tools/sse_bench/kestrel (ASP.NET Core)
#   hyper        tools/sse_bench/hyper (the h2 engine under axum and tonic)
#   axum         tools/sse_bench/axum (a Router, Sse over a Stream, axum-server)
#   fourneau     tools/sse_bench/fourneau (Zig on io_uring, share-nothing
#                shards, kTLS). x86_64 Linux only: on any other host it is
#                not an arm, and opponent_arms prints one line saying so.
#
# POSIX sh: macOS /bin/sh is bash 3.2, with no associative arrays, so each
# arm's pid and port live in a variable named after its key (PID_go,
# PORT_go), set and read through eval.

# fourneau_supported: io_uring, fourneau's x86_64 fiber switch and curve
# assembly, and kernel TLS.
fourneau_supported() {
  [ "$(uname -s)" = Linux ] && [ "$(uname -m)" = x86_64 ]
}

# opponent_arms: the opponents this host runs, in a fixed order. Prints the
# fourneau exclusion to stderr, so it shows in every log without being an arm.
opponent_arms() {
  if fourneau_supported; then
    echo "go-net/http kestrel hyper axum fourneau"
  else
    echo "== fourneau arm NOT RUN: it needs x86_64 Linux (io_uring, kTLS); this host is $(uname -s) $(uname -m)" >&2
    echo "go-net/http kestrel hyper axum"
  fi
}

# arm_key NAME: a key safe in a variable name.
arm_key() {
  case $1 in
    go-net/http) echo go ;;
    starh2-slack) echo starh2_slack ;;
    *) echo "$1" ;;
  esac
}

arm_pid() { eval "echo \${PID_$(arm_key "$1"):-}"; }
arm_port() { eval "echo \${PORT_$(arm_key "$1"):-}"; }
arm_log() { echo "$OUT/$(arm_key "$1").log"; }

# arm_order ROUND ARM...: the arms rotated left by ROUND-1. Over as many
# rounds as there are arms, every arm runs once in every position: the arm
# that runs second in a round wins on every ordering (run.sh's header), so
# a fixed order would manufacture a result.
arm_order() {
  shift_by=$(( ($1 - 1) % ($# - 1) ))
  shift
  head=
  tail=
  idx=0
  for a in "$@"; do
    if [ "$idx" -lt "$shift_by" ]; then tail="$tail $a"; else head="$head $a"; fi
    idx=$((idx + 1))
  done
  echo $head $tail
}

# rounds_note ROUNDS ARM...: say so when the rounds do not give every arm
# every position, because then the order bias is not cancelled.
rounds_note() {
  rounds=$1
  shift
  if [ $(( rounds % $# )) != 0 ]; then
    echo "== NOTE: ROUNDS=$rounds is not a multiple of the $# arms, so not every arm runs in every position"
  fi
}

# build_axum: $OUT/axum/sse-axum. The target dir lives under $OUT so a stale
# debug binary in the tree can never be the one measured.
build_axum() {
  command -v cargo >/dev/null 2>&1 || {
    echo "cargo is required for the axum arm; it is not installed" >&2
    return 1
  }
  cargo build --quiet --release --locked \
    --manifest-path "$REPO/tools/sse_bench/axum/Cargo.toml" \
    --target-dir "$OUT/axum-target" || return 1
  mkdir -p "$OUT/axum"
  cp "$OUT/axum-target/release/sse-axum" "$OUT/axum/sse-axum"
}

# build_fourneau: $OUT/fourneau/bin/sse-fourneau, built by Zig 0.17.1
# (fourneau's pin; starh2's ./zb pins another). FOURNEAU_ZIG overrides the
# zig command; by default mise runs 0.17.1 by name, so neither an activated
# mise shell nor PATH order can pick another version.
build_fourneau() {
  zig_cmd=${FOURNEAU_ZIG:-mise exec zig@0.17.1 -- zig}
  version=$($zig_cmd version 2>/dev/null)
  [ "$version" = 0.17.1 ] || {
    echo "the fourneau arm needs Zig 0.17.1; '$zig_cmd version' printed '$version'" >&2
    return 1
  }
  (cd "$REPO/tools/sse_bench/fourneau" && $zig_cmd build --prefix "$OUT/fourneau") || return 1
}

# build_opponents ARM...: build every arm named.
build_opponents() {
  for arm in "$@"; do
    case $arm in
      go-net/http)
        (cd "$REPO/tools/sse_bench" && go build -o "$OUT/sse-server" ./server.go) || return 1 ;;
      kestrel) publish_kestrel || return 1 ;;
      hyper) build_hyper || return 1 ;;
      axum) build_axum || return 1 ;;
      fourneau) build_fourneau || return 1 ;;
      *) echo "unknown arm $arm" >&2; return 1 ;;
    esac
  done
}

# start_opponent ARM: start ARM on its port (PORT_<key>) at width $WIDTH
# ($PIN holds the env that pins the runtimes), logging to arm_log, and set
# PID_<key>. Run from $REPO: the cert paths are relative.
start_opponent() {
  arm=$1
  port=$(arm_port "$arm")
  log=$(arm_log "$arm")
  [ -n "$port" ] || { echo "no port set for arm $arm" >&2; return 1; }
  case $arm in
    go-net/http)
      $PIN "$OUT/sse-server" -port "$port" -sse-interval-ms "$INTERVAL" \
        -cert testdata/cert.pem -key testdata/key.pem > "$log" 2>&1 & ;;
    kestrel)
      $PIN "$OUT/kestrel/sse-kestrel" -port "$port" -sse-interval-ms "$INTERVAL" \
        -cert testdata/cert.pem -key testdata/key.pem > "$log" 2>&1 & ;;
    hyper)
      $PIN "$OUT/hyper/sse-hyper" -port "$port" -sse-interval-ms "$INTERVAL" \
        -cert testdata/cert.pem -key testdata/key.pem > "$log" 2>&1 & ;;
    axum)
      $PIN "$OUT/axum/sse-axum" -port "$port" -sse-interval-ms "$INTERVAL" \
        -cert testdata/cert.pem -key testdata/key.pem > "$log" 2>&1 & ;;
    fourneau)
      # Its width is its shard count; `default` leaves it at the CPUs in
      # the affinity mask, as fourneau's own programs do.
      if [ "$WIDTH" = default ]; then
        "$OUT/fourneau/bin/sse-fourneau" -port "$port" -sse-interval-ms "$INTERVAL" \
          -cert testdata/cert.pem -key testdata/key.pem > "$log" 2>&1 &
      else
        "$OUT/fourneau/bin/sse-fourneau" -port "$port" -sse-interval-ms "$INTERVAL" \
          -shards "$WIDTH" -cert testdata/cert.pem -key testdata/key.pem > "$log" 2>&1 &
      fi ;;
    *) echo "unknown arm $arm" >&2; return 1 ;;
  esac
  eval "PID_$(arm_key "$arm")=\$!"
}
