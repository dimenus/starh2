# Grader / interop commands (local)

Dependency pins live in `build.zig.zon`, with a comment above each pin that says what it is. `tools/zio-dst/build.zig.zon` repeats the zio pin; `./zb build zio-pin-match` (in `ci`) fails when the two differ. Held-out seeds stay outside this repo (`tools/held-out/README.md`).

## Build / unit

```sh
./zb build ci
./zb build test
./zb build starh2-conformance-server example-hello example-datastar-sse
./zb build starh2-conformance-server example-hello example-datastar-sse -Doptimize=safe
./zb build release   # x86_64-linux-musl + aarch64-linux-musl + aarch64-linux-gnu ReleaseSafe
```

## Zig std: stock by default, zig-crypto opt-in

Default builds (`./zb build ...`) use the std that ships with Zig 0.17.0 and
nothing else; `./zb` refuses to run if `ZIG_LIB_DIR` is set in the
environment. TLS handshakes then cost about 116 us (Mac) / 132 us (nachos) of
server CPU, most of it P-256 ECDSA signing and X25519 in std.crypto.

`tools/zig-crypto.sh` builds against the zig-crypto std instead (private
`dimenus/zig-crypto`, branch `carmack/zig-crypto-sec-pass`), where the same
handshake costs about 33 / 37 us. Get the checkout (the repo is private, so
this needs read access to it) at the guard commit, whose `lib/` is the pinned
`4f47b1d` tree:

```sh
git clone -b carmack/zig-crypto-sec-pass https://github.com/dimenus/zig-crypto.git ~/src/zig-crypto-sec-pass
git -C ~/src/zig-crypto-sec-pass checkout 64409e6b7487c98aafe69835e2289a9bfe5c7de9
```

Then:

```sh
tools/zig-crypto.sh <zig-crypto-checkout> test
tools/zig-crypto.sh <zig-crypto-checkout> bench -Doptimize=fast -- -n 100000 -c 50 -m 10 -t 4
tools/zig-crypto.sh --check <zig-crypto-checkout>   # pin + constant-time guard only (CI)
```

It is a script rather than `-Dzig-crypto=<path>` because a build option is
read inside `build.zig`, which is already compiled and running against a std;
Zig 0.17 takes a std override only as `zig build --zig-lib=<dir>`, first.
Before building, the script fails unless:

- the checkout's `lib/` is exactly the pinned tree (`lib/` of
  `4f47b1d81c20`, no local or untracked changes under `lib/`);
- its constant-time guard (`tools/crypto_sec_pass/ctguard.sh`, from commit
  `64409e6b7487` on) is unchanged and passes against that `lib/` with the
  pinned zig. The guard compiles the secret-dependent selects and
  conditional moves (`P256.basePointTableSelect`, the `pcSelect` scans over
  `Fe.cMov`, 25519 `cMov`/`toBytes`, the X25519 ladder) for x86_64 baseline,
  x86_64 znver5 and aarch64, and fails on any conditional branch beyond the
  structural ones. A pass is cached in `.zig-cache/zig-crypto-guard/`.

Then it runs `./zb build --zig-lib=<checkout>/lib <args>`. Artifacts land in
the usual `zig-out/`, so rebuild with `./zb` before comparing against stock.
To move the pin, edit `pin` / `guard_pin` in the script.

## Concurrent SSE benchmark against Go, Kestrel, hyper, axum and fourneau

```sh
STREAMS=200 SECONDS_RUN=10 INTERVAL=1 tools/sse_bench/run.sh
```

The saturated arm multiplexes 200 streams over one TLS connection and offers
200,000 timestamped events/s. It rotates the arm order each round (`ROUNDS`
defaults to the number of arms, so every arm runs once in every position, and
it says so when `ROUNDS` does not), reports delivery latency
and event count together, reports each server's consumed CPU time per arm, and
samples both peak and retained RSS during the rounds. The client opens every
stream before starting the clock and discards a one-second warm-up by default,
so connection setup and ramp-up are excluded from event and latency results.
Override the discarded interval with `WARMUP=N`. Server CPU includes opening
and warm-up because it is sampled around the complete client invocation.

The script defaults Starh2 to two zio executors for this connection-heavy
streaming shape; override with `STARH2_EXECUTORS=N`. The benchmark server itself
uses physical cores (not SMT siblings) when `--executors` is omitted, so the
one-shot harness is not silently constrained by the SSE-specific runtime
topology and does not double-book hyperthreads. Set `STARH2_EXECUTORS=auto` to
get that physical count from the harness; `STARH2_EXECUTORS=N` pins exactly N.
Every opponent is pinned to the same scheduler width as starh2 by default:
`OPPONENT_WIDTH=match` reads the executor count from the starh2 ready line
and sets `GOMAXPROCS`, `DOTNET_PROCESSOR_COUNT`, `TOKIO_WORKER_THREADS`
and fourneau's `-shards` to it; `OPPONENT_WIDTH=N` pins exactly N; `OPPONENT_WIDTH=default` leaves
the runtime defaults (every logical CPU), which is what rows before this
normalization measured. Each arm prints the width it runs with in its ready
line and the harness refuses to measure when a pinned arm differs
(`tools/sse_bench/arm_width.sh`). zio task migration
is a build option, not a runtime flag: starh2 builds zio with
`-Dzio-scheduling=work_stealing` by default (migration on, 27ff454). For the
off arm, build a second binary with `-Dzio-scheduling=pinned`. `run.sh` and `mixed.sh` take
`STARH2_ZIO_SCHEDULING=pinned` to build that arm, and pass `STARH2_EXTRA_ARGS`
through to the starh2 server (e.g. `--spawn-placement local --conn-balance`).

`tools/sse_bench/mixed.sh` keeps SSE streams live on one TLS connection and
fires oneshots on the same socket (the same opponents as run.sh; http2.zig
cannot stream). Oneshot-only is the control. `STALL=0` skips the
blocked-reader pass. `CONNS=N` spreads the Go client over N TLS connections
(default 1, the Datastar socket). `CONNS=50 ONESHOT_WORKERS=500 STREAMS=0`
is the official h2load shape (`-c 50 -m 10`); use `STARH2_EXECUTORS=auto`
there so starh2 is not pinned to the two-executor SSE topology. Kestrel
listens on :19452 (mixed) / :19449 (run.sh); `dotnet` 10 is required for
that arm. hyper listens on :19454 (mixed) / :19453 (run.sh); `cargo` is
required for that arm.

The hyper arm (`tools/sse_bench/hyper/`) is the Rust opponent: hyper 1 on
tokio with rustls (ring), HTTP/2 only, ALPN `h2`. hyper is the h2 engine
under axum, tonic, and reqwest; actix-web fronts the same `h2` crate. The arm is built with `--locked`
against the committed `Cargo.lock` into `$OUT/hyper-target`, so the pin is
the lock file and a stale tree binary is never the one measured. tokio uses
one worker per logical CPU unless `TOKIO_WORKER_THREADS=N` is set, the same
lever as `GOMAXPROCS`; `OPPONENT_WIDTH` sets both. `TCP_NODELAY` is set
on every accepted socket because tokio does not (Go and Kestrel do); without
it the Linux delayed-ACK timer put a 40ms ceiling on the SSE events.
`max_concurrent_streams` is raised from hyper's
default 200 to 1024 for the same reason Kestrel raises its 100: run.sh opens
200 streams and then probes on the same socket.

The axum arm (`tools/sse_bench/axum/`, :19455 run.sh / :19457 mixed) is the
same engine written as an axum user writes it: a Router, `Sse` over a Stream,
axum-server for TLS. The gap between the two Rust arms is the cost of that
idiom. The fourneau arm (`tools/sse_bench/fourneau/`, :19456 / :19458) is the
Zig opponent: io_uring, one share-nothing shard per core, TLS records in the
kernel (kTLS). It builds with Zig 0.17.1 through mise, runs on x86_64 Linux
only (elsewhere the harness prints that it is not an arm), and needs the
`tls` kernel module. Each file's header has the details; `tools/sse_bench/arms.sh`
builds and starts every opponent.

On `/sse`, run.sh also runs `starh2-slack` (:19459): the same starh2 binary
with `--deadline-slack-us 1000`, the 1 ms timer tick tokio gives hyper and
axum. `STARH2_SLACK_ARM_US=N` sets the slack and `0` drops the arm; it is off
on `/sse-broadcast`, where no stream waits on its own timer. run.sh's header
says how to read it against the starh2 row.

`tools/sse_bench/burst-probe.sh` opens `STREAMS` (200) SSE streams at once on
one TLS connection, `ROUNDS` (10) times, and fails unless every stream opens
and delivers and the bench server's `/trace` fail-close counters
(`tls_write_overflow`, `tls_stage_failed`) stay zero. It exists because the
actor/driver merge fail-closed that burst silently and neither the unit
suite (no TLS) nor `tls-smoke` (one curl request at a time) could see it.

## Isolated pipeline benchmark

`bench-pipeline` removes the socket, TLS, client, and lock-contention variables
from the one-shot path. It times response HPACK encoding, static and
dynamic-indexed request HPACK decoding, frame parsing, frame-plus-HPACK inbound
work, the deterministic `Session` request/response path, the Connection
complete-oneshot hop (Session + scheduler + inline encode + local ticket
complete; still no socket write), packed ticket bookkeeping (already-signaled
one, packed-6 handoff, parked wake), and an empty task spawn/join using the
same zio runtime shape as the bench server.

```sh
./zb build bench-pipeline -Doptimize=fast -- -n 1000000 --rounds 5
```

Each row reports median ns/op, the full round range, successful allocator calls
per operation, and requested bytes per operation. Setup, dynamic-table seeding,
and warmup are excluded. The empty-task and parked-wake ticket rows use
`n / 100` iterations because they are intentionally much more expensive; zio's
runtime allocator is internal, so those allocation columns are `n/a`.

These numbers explain local CPU demand, not whole-server throughput. Starh2's
`Session request + response` includes frame parsing but stops at outbound
intents. `Connection complete oneshot` continues through FairScheduler, inline
complete-handler encode, and a local already-signaled receipt — the hop Go
inlines when the write fits the bufio buffer — still without a socket write.
The opponent's inline core starts after frame parsing and writes to a fixed
buffer. Neither row contains mutex contention, TLS record work, or socket I/O,
and concurrently overlapped phases must not be added as though they were serial.

## One-shot packing and the remaining gap

`tools/oneshot-gap.md` is the troubleshooting guide: why a second HEADERS used
to start a new TLS record, which unit tests pin that, which micros are noise,
and what not to retry. The live packing oracle is:

```sh
tools/oneshot-phase-trace.sh
```

Packed drain turns at `-m 10` are about 0.17 TLS records per response. The
script exits 9 if that ratio exceeds 0.4 (one record per response again).
h2c concatenates the same drain-turn into one write chunk. Concat itself is
a few nanoseconds; the TLS residue is Connection lifecycle (actor + pumps +
receipts). Protocol: `tools/oneshot-gap.md`.

The 30s TLS stall (DATA left in FairScheduler after a RST tombstone) is a
different defect. Method: `TLS_STALL_BRIEF.md`. It landed in `57359b7`.
`not-started` (`started < total`) is t-761.

## Linux host builds: pass an explicit -Dtarget

On a Linux host, always build with an explicit target, for example
`-Dtarget=x86_64-linux-gnu` or `-Dtarget=x86_64-linux-musl`. A native build
(no `-Dtarget`) links the system `crt1.o`. A gcc-16 `crt1.o` carries a
`.sframe` section with `R_X86_64_PC64` relocations, and the zig 0.16 linker
rejects them (`fatal linker error: unhandled relocation type R_X86_64_PC64`).
An explicit target makes zig use its bundled CRT, so the link works. When a
newer zig links the native target on a gcc-16 host, remove this section
(t-885 tracks that check).

## Linux musl RUN (container)

`x86_64-linux-musl` and `aarch64-linux-musl` ReleaseSafe binaries are compile-gated
by `./zb build release` / `ci`. A RUN against h2spec + multiplex-grader needs a
Linux kernel with working io_uring (privileged container on Colima/Docker).

QEMU amd64 containers on Apple Silicon return `error.SystemOutdated` from
io_uring (`NOSYS`) — that is not a starh2 failure. Prefer `--platform linux/arm64`
with an `aarch64-linux-musl` binary, or a real amd64 Linux host for the
x86_64-linux-musl deploy shape.

```sh
./zb build -Dtarget=aarch64-linux-musl -Doptimize=safe --prefix zig-out-musl-arm starh2-conformance-server
docker run --rm --platform linux/arm64 --privileged \
  -v "$PWD/zig-out-musl-arm/bin/starh2-conformance-server:/srv/starh2-conformance-server:ro" \
  -v "$PWD/tools/multiplex-grader:/grader:ro" \
  golang:1.22-bookworm bash -lc '... start server, h2spec http2, go run grader ...'
# Expected: h2spec 93 pass + 2 published exclusions; multiplex pass true dials 1 sse_ok 100 morph_ok 200
```

## h2c

```sh
./zig-out/bin/starh2-conformance-server --mode h2c --bind 127.0.0.1:0
# stdout: {"ready":true,"mode":"h2c","protocol":"h2c","port":N}
curl --http2-prior-knowledge -H 'x-grader-nonce: n1' "http://127.0.0.1:$PORT/hello"
nghttp -nv "http://127.0.0.1:$PORT/hello" -H 'x-grader-nonce: ng1'
./tools/h2spec/h2spec http2 -h 127.0.0.1 -p $PORT -S -o 10
# Expected result: 93 pass plus only the two published RFC 7540 priority
# exclusions in tools/h2spec/EXCLUSIONS.md.
```

## TLS

```sh
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 \
  -keyout testdata/key.pem -out testdata/cert.pem -days 365 -nodes -subj '/CN=localhost'
# P-256, not rsa:2048. A 2048-bit RSA handshake was ~17 ms user on
# Nachos with the old tls.zig pin; a 100k-request official run then
# measured handshake amortization, not the record layer.
./zig-out/bin/starh2-conformance-server --mode tls --bind 127.0.0.1:0 --cert testdata/cert.pem --key testdata/key.pem
curl -vk --http2 -H 'x-grader-nonce: tls1' "https://127.0.0.1:$PORT/hello"
# Failed handshakes get a typed fatal alert, then a close:
# ALPN with only unknown protocols -> alert 120 (no_application_protocol)
openssl s_client -connect 127.0.0.1:$PORT -alpn spdy/3.1 -servername localhost </dev/null
# TLS 1.2 only -> alert 70 (protocol_version)
openssl s_client -connect 127.0.0.1:$PORT -tls1_2 -servername localhost </dev/null
nghttp -nv --no-verify-peer "https://127.0.0.1:$PORT/hello" -H 'x-grader-nonce: ngtls'
# The pinned v2.6.0 Darwin release was built with Go 1.12, where TLS 1.3
# requires this compatibility switch. A modern independently rebuilt grader
# does not need it.
GODEBUG=tls13=1 ./tools/h2spec/h2spec http2 -h 127.0.0.1 -p $PORT -t -k -S -o 10
# Expected result: the same 93 pass plus two published exclusions.
```

## Multiplex + stalled-stream isolation

```sh
cd tools/multiplex-grader
go run . -mode h2c -addr 127.0.0.1:$PORT -sse 100 -morph 200
go run . -mode tls -addr 127.0.0.1:$PORT -sse 100 -morph 200
```

The grader requires one physical connection, opens 100 SSE streams, exhausts
one stream's window by dropping only its WINDOW_UPDATE frames, runs 200 morph
requests while all streams remain open, and verifies unaffected streams before
and after the burst. Success is a JSON result with `"pass":true`,
`"dials":1`, `"sse_ok":100`, `"morph_ok":200`, and `"probe":true`.

## HPACK oracle

```sh
cd tools/hpack-oracle && go run . > ../../tests/go_huffman_bytes.txt
```

This regenerates `tests/go_huffman_bytes.txt` from Go `x/net/http2/hpack`;
`tests/interop.zig` decodes every generated single-byte encoding.

## Fuzz

```sh
./zb build fuzz-frame --fuzz=100K
./zb build fuzz-hpack --fuzz=100K
./zb build fuzz-session --fuzz=100K
```

The fuzz modules disable error tracing because Zig 0.16.0's bundled fuzz
runner passes `builtin.StackTrace` to the incompatible `std.debug.StackTrace`
API when error tracing is enabled.

## h2spec binary

v2.6.0 darwin amd64 (Rosetta): `tools/h2spec/h2spec` from https://github.com/summerwind/h2spec/releases/download/v2.6.0/h2spec_darwin_amd64.tar.gz
