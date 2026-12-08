# starh2

Server-side HTTP/2 stack shaped around Datastar. Rationale lives in the git log
(initial commit and the design-retirement commit).

You are the owner and long-term maintainer of this codebase, and its design is
up to you.

- **Search before you reinvent.** qmdsync indexes this repo (documents plus
  session transcripts) and the task store — sources grep cannot read. Run
  `qmdsync find "<topic>" --repo starh2`, or omit `--repo` to search every
  synced repo; `qmdsync repos` shows valid scopes. Worth it before proposing a
  design that may already be decided, before filing a task, and when a constraint
  here has no stated reason.
- Zig agents: read `~/.claude/skills/zig/SKILL.md` and use `zigstd` for stdlib lookups. Do not guess 0.17 APIs.
- **Never guess a dependency's contract; read its source.** Every dependency
  is vendored at `zig-pkg/<name>/src` precisely so its implementation is one
  `Read` away. Before calling an API, read the function body and its callers
  in the dependency's own tests, not just the doc comment — the t-878 cut
  found a wake race in `zio.CompletionQueue`'s future protocol that the doc
  comment does not mention and only the implementation shows. A delegation
  brief must name the exact dependency files to read, and a delegate that
  used an API it did not read has not finished its brief.

## Premises — treat these as settled, and say so when you delegate

State these in any brief you hand to another agent or reviewer. A reviewer
cannot tell which of your constraints are real, and it will argue a false one
with more confidence than a true one, costing a whole round.

- **This stack is malleable and not in real use.** There are no external
  consumers. A breaking change costs its lifetime minimum today and rises from
  here. Do NOT weigh backward compatibility, do not add a compatible shim beside
  the better design, and do not defer a redesign to protect a caller that does
  not exist. Propose the breaking change, name what it breaks, and land it.
- **Prefer share-nothing.** A task should own its state outright and exchange
  messages, rather than share state behind a lock. Where this stack shares, it
  has paid for it twice: `session_mu` covers `Session`, the `FairScheduler` and
  the TLS connection together, and that single domain is both the measured
  throughput ceiling of one connection and the site of the ownership violations
  fixed in `cad283d`. When a design needs a new mutex, that is the signal to ask
  which task should have owned the state instead.
- **Do not fight `std.Io` or `zio`.** Use the grain: a buffered writer with an
  explicit `flush`, `std.Io` ownership and cancellation, zio's tasks and
  channels. Building parallel machinery beside the standard shape is how a
  contract ends up stated in a comment and contradicted by the code. If the
  grain genuinely does not fit, say which API and why, in the commit message.

Re-derive the performance claims above rather than citing them; the numbers move
with the machine:

```sh
./zb build bench -Doptimize=fast -- -n 100000 -c 50 -m 10 -t 4 --rounds 3
./zb build bench-pipeline -Doptimize=fast -- -n 1000000 --rounds 5 # isolated CPU/allocation costs
tools/oneshot-phase-trace.sh    # packing + alloc oracle; exits 9 if records/response > 0.4
tools/sse_bench/run.sh          # concurrent SSE against Go net/http, Kestrel, hyper, axum, fourneau; on /sse also starh2 at 1 ms deadline slack
tools/sse_bench/mixed.sh        # SSE + oneshot on one TLS connection; STALL=0 skips the blocked reader
tools/sse_bench/burst-probe.sh  # 200 SSE streams opened at once on one TLS connection, 10 rounds; fails on any silent fail-close
tools/sse_bench/phase-trace.sh  # where one flushed event spends its time
tools/perf-story.sh             # the whole two-OS characterization matrix in one run
tools/rss-stability.sh          # RSS across load/idle/churn cycles beside long-lived SSE; exits 3 if a phase did no work
```

## Review recall — is an agent reviewer worth a pre-push gate?

`tools/review-recall/` measures whether a model reviewing one commit reproduces
the findings CodeRabbit raised on the same commit. The oracle is 13 transcribed
findings on lalinsky/zio PRs 711-713 (`findings.json`); the corpus is the eight
reviewed commits extracted with `git archive`, so an arm has no history to reach.

```sh
tools/review-recall/corpus.sh          # build the isolated corpus; aborts if it leaks an answer
tools/review-recall/run-all-cursor.sh  # every cross-vendor arm over every commit
tools/review-recall/judge-all.sh       # two vendor-disjoint judges per run, agreement required
tools/review-recall/score.py           # recall per severity band, plus the unmatched load
```

Re-derive the recall numbers with these; do not cite a number from prose.

## Gates

```sh
./zb build ci # definition of done (suite + exact + fuzz smoke + TLS gate + H1 gate + release targets)
```

Release targets included in `ci`: native ReleaseSafe examples via `release`, plus
`x86_64-linux-musl`, `aarch64-linux-musl`, and `aarch64-linux-gnu`. Individual
steps remain available (`test`, `test-exact`, `fuzz-*`, `tls-smoke`, example names).

```sh
./zb build tls-smoke # TLS edge: fresh curl connections + clean shutdown
./zb build h1-smoke  # HTTP/1.1 edge: curl --http1.1 against tls, curl against h1c, SSE, SIGTERM
./zb build h1-go-smoke  # HTTP/1.1 Go net/http oracle: keep-alive reuse and Expect 100-continue; ABORTS if go is missing
./zb build std-io-gate  # fails on any std.Io concurrency use in any .zig file outside zig-pkg and build caches; prints files and lines scanned; runs in ci
./zb build session-mu-gate  # fails on session_mu used outside lockSession/unlockSession, or a doorbell send outside ring; runs in ci
./zb build fmt-gate  # fails on any .zig/.zon file of ours not in zig fmt form, and names each (the set, in a checkout and in an export: tools/fmt-gate/gate.sh); fix with ./zb fmt <file>; runs in ci
./zb build zio-pin-match  # fails when a build.zig.zon pins a different zio url or hash from the root build.zig.zon (tools/zio-dst repeats the pin), naming both files and values; runs in ci
./zb build zb-check  # fails unless ./zb runs the pinned zig with another zig first on PATH (the activated-mise shape included) and refuses a missing or wrong-version zig; needs mise; runs in ci
./zb build dst-transport  # HTTP/1.1 TLS transport witness: control passes, the no-h1AckSink mutant must fail UnconsumedTlsAck and replay identically; runs in ci
tools/dst/identity-check.sh [<rev>]  # the witness's BUILD=commit= follows a new commit, a dirty tree and a git archive export with build.zig unchanged; exits 1 if stale; about a minute; NOT in ci (needs a git checkout); run it after touching tools/dst/identity.sh or its build.zig step
```

**`zig build test` reaches only part of the TLS edge.** `tests/h1_battery.zig`
(ALPN, HTTP/1.1 over TLS) and `tests/handshake.zig` (the handshake timeout)
bind `tls` endpoints, so the server handshake runs under the suite: a panic in
`tls_edge.Conn.handshake` fails both. Whether the suite reaches the HTTP/2 TLS
`Pump` and the leftover-preface ingest has not been re-measured (t-2459).
`tls-smoke` is the gate for that code, and it is in `ci`.

It uses curl because the oracle must share no code with the stack under test;
nghttp2 is strict about frame order and pipelines its preface, which is the
client shape both t-538 defects needed. It checks the server STOPS on SIGTERM,
not only that it answers — a stranded handler blocks `shutdownHandlers` while
every response still looks perfect on the wire. Mutation-proven: making the TLS
encrypt loop never mark its last record keeps all 126 tests green and fails
`tls-smoke` in 10 s. Needs curl with HTTP2; it ABORTS rather than skipping if
that is missing, because a skipped TLS gate reads as a pass.

Interop commands and expected output are in `tools/README.md`. h2spec has exactly
the two published RFC 7540 priority exclusions in `tools/h2spec/EXCLUSIONS.md`;
do not weaken other failures into exclusions. The pinned Darwin h2spec needs
`GODEBUG=tls13=1`. Linux musl RUN proof uses a privileged container (io_uring);
see `tools/README.md`.

## Ownership and concurrency

- **zio owns concurrency. Do not reach for a `std.Io` concurrency abstraction.
  Use the zio primitive, or ask Ryan first.** `std.Io` itself is the vtable zio
  implements, so `io: std.Io` is correct; `std.Io.Cancelable` is an error set.
  The ban is `Event`, `Queue`, `Group`, `Future`, `Select`, `Mutex`,
  `Condition`, `Semaphore`, `io.async`, `io.concurrent` and the rest listed in
  `tools/std-io-gate/gate.zig`, in tests and tools as well as `src/`. Each differs from the zio primitive under it in a
  way that has already cost a defect: `Select.cancelDiscard` discarded bytes
  already read off the socket (t-1760); `Future.cancel` is request PLUS
  mandatory await, so a task that cancels with it blocks forever on a handler in an
  uncancelable wait, where zio's `AnyTask.cancel` is setCanceled+wake and
  returns at once (t-1802); `Event.set` on an already-set event neither wakes
  nor re-synchronizes a waiter that already returned, so a plain field read
  after it is a data race (t-1802). `./zb build std-io-gate` enforces this and
  runs inside `ci`. It allows nothing: there is no baseline. A finding the
  scan cannot resolve (a receiver it cannot follow) fails too; rewrite the
  code so the scan can see it is not std.Io.
- `Session` is the deterministic protocol authority. `Connection` serializes
  Session access with `session_mu`; handlers communicate through commands.
  Take and release it only through `lockSession`, `lockSessionUncancelable` and
  `unlockSession`: a task that is not the actor rings the actor's doorbell in
  `unlockSession`, and that ring is how a handler's change reaches a parked
  actor. `./zb build session-mu-gate` enforces it and runs inside `ci`.
- ReadPump and WritePump are the sole owners of their socket directions on h2c.
  On TLS there is no pump task: the actor drives the TLS `Pump` and is the
  sole encrypt/decrypt owner and the sole socket reader and writer; never
  share the cipher state with a second task. `session_mu` covers Session and
  FairScheduler, not the cipher.
- Per-connection spawns (h2c pumps, task handlers, the HTTP/1.1 handler job)
  use `zio.spawnInto(connPlacement(), ...)`; only server-wide tasks (accept
  loops, `connEntry`) use `.auto`. Check it with
  `./zb build test-placement -Dzio-scheduling=pinned`.
- All production wire output passes through `FairScheduler`'s sink. Preserve
  the `test_queue_wire_bypass == 0` mutation canary.
- Outbound accounting distinguishes pending body bytes from framed wire bytes.
  Pending bytes release when the scheduler accepts the frame; wire/control
  occupancy releases only on WritePump completion.
- A handler, either protocol, reaches only its link: `StreamLink`
  (`src/edge/connection.zig`) or `H1Link` (`src/edge/h1.zig`), both built on
  one `LinkCore`. Its request, response, terminal state and request arena
  live there, in the arena's first block. It enters the connection only
  through the link's gate (`src/edge/gate.zig`). Teardown closes the gates,
  requests a cancel (never a wait), waits only for calls already inside, and
  orphans a handler still running (`LinkCore.orphan`); `Server.serve` waits
  for orphans and task-handler tokens before it returns. Nothing joins a
  handler that has not reported.
- Every server-wide charge (a connection, a TLS handshake, a stream, a task
  handler, a request-pool block, outbound bytes, a compression context) also
  charges the holder's `accounts.Charge`, its client and IPv6 aggregate
  records (`src/edge/accounts.zig`), and the matching release gives them back.
  A connection holds one reference on its records from accept to the end of
  `Server.connEntry`; a link holds its own from dispatch to `dropLink`, so an
  orphan stays charged to its client. `Server.deinit` logs an error, which
  fails a test, for any record left charged. `./zb build test-accounts` is the
  gate.
- A client charge can be refused: while the server's own count of a resource
  is at its pressure mark (1/4 of the limit), a client past its share (1/8,
  an IPv6 /48 aggregate 1/4) is refused (`accounts.Charge.add`, which takes
  the server's count and undoes its own entries). Every caller passes the
  server's count read before its own charge, and undoes the connection's
  account on refusal. A test that drives a server-wide limit from the one
  loopback client sets `client_identity = .none`, or the share refuses
  first. A connection start also takes a token from its client's start
  buckets (`Table.acquire`), and a record whose bucket is not yet full stays
  in the table with no holder (`rate_only`): `stats().live == 0` is "nothing
  held", and a rate-only record is not a leak. `./zb build test-shares` is
  the gate.
- A task route is an account too (`accounts.RouteTable`, in
  `GlobalAccounting.routes`), between the aggregate and the server: a
  link's charge names it (`Charge.route`, set at dispatch from
  `router.Found.route`), and the link's task-handler token, request bytes
  and compression context are charged to it until the handler returns,
  orphans included. While the server's count is at its mark, a route past
  its share (the server limit over the task routes, or `Route.share`) is
  refused: 503 on both protocols, never REFUSED_STREAM; identity encoding.
  A test that drives a server-wide limit or a client share from one route
  among several gives its routes the whole server
  (`tests/route_share.zig`), or the route refuses first. `./zb build
  test-routes` is the gate.
- An HTTP/2 idle wait that starts under connection pressure
  (`accounts.underPressure`, the client shares' rule) gets
  `connection_idle_timeout_under_pressure_ns`, or the normal limit if that
  is smaller (`Limits.idleLimitNs`). A test that holds many idle HTTP/2
  connections sees the later ones close at that limit, not
  `connection_idle_timeout_ns`. `./zb build test-idle-pressure` is the
  gate.
- `Server.stats()` is the operator read path for the server's counters
  (gauges and refusals by reason), a copy of independent atomics with no
  lock; the bench server shows it at `GET /stats`. A new counter an
  operator should see goes there and into `/stats`, not into a test hook.
  `./zb build test-stats` is the gate.
- A test must not hold a zio executor: in a Debug test binary (and any
  test binary with `-Dobserve=true`) the executor watchdog logs a stall
  of `executor_stall_report_ns` (1 s) as an error, and the test it
  happens in fails. An application, Debug or not, logs a warning. Join a client OS thread with
  `test_sleep.joinThread`; sleep with `zio.sleep` on a task, or
  `test_sleep.threadSleepMs` on an OS thread. A test that stalls an
  executor on purpose sets `watchdog.test_reports_fail` false.

## TLS and allocation traps

TLS is pure Zig: `ianic/tls.zig` (`build.zig.zon`), driven through its
non-blocking API (`tls.nonblock`). The server is TLS 1.3 only, with no
session resumption. HTTP/2 writes plaintext; the pump encrypts each write
chunk into the send staging buffer. Do not wrap a record API beside this.

- The TLS `Pump` (`src/edge/tls.zig`) is not a task. It is a
  `zio.CompletionQueue` the actor drives: a raw `NetRecv` completion reads
  ciphertext, a raw `NetSend` completion writes it, and the actor's one
  `zio.select` includes the queue. Concurrent ReadPump+WritePump on one
  cipher state is a data race; h2c keeps the dual pumps. Received ciphertext
  is copied into `Conn.in_buf` and decrypted from there.
- Decrypt one complete record at a time, into room for its whole payload
  (`Conn.decryptInto`). With a smaller output tls.zig decrypts in place in
  the ciphertext buffer and keeps a reference to that plaintext for the next
  call, and `in_buf` is compacted and refilled under it. A debug assert after
  each decrypt checks tls.zig holds no plaintext.
- The handshake runs before the queue is armed and reads the
  socket itself (`Conn.handshake`, unbuffered so no ciphertext is left in a
  reader buffer), on the connection's own task under `zio.withTimeout`
  (`Server.handshakeWithTimeout`). Do not move it to a subtask: the loop
  that first parks on a socket owns its reads for the fd's life.
- The server preface leaves the scheduler before any client byte is ingested.
  Handshake leftover plaintext (a pipelined preface) is ingested on the actor
  after the queue is armed and the first flush, and before the pump is first
  driven.
- Packing stays in `emit_batch` (16 KiB concat). The pump encrypts one record
  per write chunk, only when the whole record fits the staging buffer;
  otherwise it parks on the CQ (t-2655). Do not split records to fill space.
- A connection boots from a slot (`src/edge/conn_slot.zig`): every table that
  lives as long as the connection and never changes size, the TLS `Conn`
  included, comes from the slot's `FixedBufferAllocator` through the `boot`
  parameter of `Connection.init` and `Session.init`, and the slot rewinds it
  when the connection ends. `Limits.slotBootBytes` is the buffer's size. A new
  boot allocation needs a matching line, in the same order, in the component's
  `planBoot`, or the exact-fit test in `edge/connection.zig` fails. Never grow
  a table in the boot buffer, and never rely on its bytes being zero.
- A request's header list, body and handler allocations (`Request.arena`) are
  blocks of the server-wide `RequestPool` (`src/edge/request_pool.zig`), never
  `config.gpa`, and there is no fallback to it: over a cap the allocation
  fails with `OutOfMemory` and the stream gets a 500/503 (an RST after commit).
  The actor returns a request's blocks in `releaseSlot`, after the join, and
  `releaseLease` asserts it is not called from a handler's task. The HPACK
  decoder's table is two fixed arrays in the slot's boot buffer
  (`hpack.DynTable`: 4,096 bytes of names and values, 128 descriptors) and
  takes no allocator after boot; the decoder's transient room for one field is
  the slot's `hpack_scratch`. `tests/slot_reuse.zig` counts the
  general-allocator calls that must stay at zero.
  A block returned while the pool's free resident bytes are over
  `Limits.request_pool_retain_bytes` is decommitted at once (`retired`). The
  pool mapping asks Linux for no huge pages.
  `./zb build test-request-memory` runs the cap, decode and blocks-home gates.
  HTTP/1.1 reads a request into buffers of its own (`h1_head`, `h1_body`)
  and copies it into a pool arena at dispatch (`h1.newLink`); a handler never
  sees those buffers.
- An outbound frame is built in a frame slab, or in a write-pool chunk when it
  is bigger than a slab or the slabs are rented; there is no `config.gpa`
  fallback, and a refusal is `OutOfMemory`. A frame made outside a scheduler
  pop (a handler's HEADERS, a control frame) may take a chunk only while more
  than `POP_PUSHES` stay free, because the drain pops only with that many free
  (`Connection.outboundMemoryPaused`, the pause hook on h2c and TLS). The drain
  stops there and a write completion wakes the actor to drain again: nothing
  waits for memory and nothing waits holding `session_mu`. A header block above
  16 KiB is a HEADERS frame plus CONTINUATION frames, and
  `FairScheduler.block_open` lets nothing else out between them. A response
  header list is bounded (`Limits.response_header_fields`,
  `response_header_bytes`, checked in `Session.cmdHeaders` before it encodes),
  is built in the request's arena (`HandlerCtx.arena`), and over the bound or
  without frame memory is `ResponseRefused`: nothing was queued, `Response`
  takes its commit back, and the handler's request is answered 500. The TLS
  handshake leftover is ingested straight from the handshake task's stack
  (`serveTlsThenBranch`), and the idle-body sweep list is a fixed `stale_ids`
  array in the Session. Every control
  frame (`Session.controlFrame`), the server preface included, is a frame from
  the pools: the preface is queued by `Connection.finishBoot`, after the hooks
  exist, and nothing may be queued before it. GOAWAY and RST_STREAM are
  `FrameClass.terminal` and may take the `frame_slab_reserve` slabs that no
  other frame may. `Limits.checkFramePool` (at boot, in `Connection.init` too)
  refuses a pool that cannot hold the preface and a terminal frame: slabs of
  at least `frame.max_control_frame_bytes` (45), and at least 4 of them.
- Intent payloads, decoded headers, dispatch requests, scheduler leases, and
  tickets have explicit owners. Error paths must release exactly once.
- `std.testing.FailingAllocator` is not thread-safe; fail-index/counting tests
  intentionally use one executor. Never make those tests concurrent.
- Fuzz modules disable error tracing due a Zig 0.16 runner StackTrace type bug.
