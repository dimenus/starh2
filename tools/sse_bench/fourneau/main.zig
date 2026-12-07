//! fourneau arm of the SSE/mixed benchmark (tools/sse_bench).
//!
//!   sse-fourneau -port P -sse-interval-ms MS -cert PEM -key PEM [-shards N]
//!
//! Same contract as tools/sse_bench/server.go and the hyper arm: GET / is
//! the 13-byte oneshot body; GET /sse is a long-lived stream of
//! `data: <unix-nanos>\n\n`, one event per interval, sleeping to a deadline
//! (not for a duration) and dropping missed ticks, as Go's Ticker does; GET
//! /sse-broadcast is the same stream fed by one ticker. HTTPS only, HTTP/2 by
//! ALPN, the same testdata cert as the other arms.
//!
//! # What fourneau is, and what that means for the rows
//!
//! fourneau (github.com/Eldhus/fourneau) runs a server per shard: one thread,
//! one io_uring, a fiber per connection and per HTTP/2 stream, sharing
//! nothing between shards. The kernel spreads connections over the shards'
//! listeners (SO_REUSEPORT). So a row that puts every stream on ONE
//! connection (run.sh, mixed.sh at CONNS=1) runs on one shard, one thread,
//! whatever `-shards` says; width only matters for rows with many
//! connections. That is the design under test, not a harness artefact.
//!
//! TLS: the handshake is tls.zig in this process, then the record keys go
//! to the kernel (kTLS), so record encryption and decryption run in the
//! kernel, not in this process's user code. The other arms encrypt in their
//! own user code. Kernel TLS work done inside this process's send and
//! receive system calls is still charged to it, as system time; work the
//! kernel does elsewhere (softirq, a crypto worker) is not. Read this arm's
//! server CPU with that in mind. Needs the `tls` kernel module loaded:
//! fourneau checks it at startup (`tls.check_kernel`) and refuses to run
//! without it.
//!
//! # Routes, and the one it does not serve
//!
//! - /sse-broadcast: one ticker fiber per SHARD stamps a word and wakes
//!   every broadcast stream on that shard (a futex through the ring), the
//!   share-nothing form of hyper's watch channel and starh2's one ticker. A
//!   stream that misses a tick sends the latest stamp once. The ticker
//!   starts with the shard's first broadcast stream, so a shard that never
//!   serves one never ticks.
//! - /sse-fed is NOT served (404). Its events arrive as UDP datagrams on one
//!   port, and one shard's fiber cannot wake a stream on another shard
//!   without the sharing fourneau's design rules out; SO_REUSEPORT on the
//!   UDP port would send every datagram from feed.go's one socket to one
//!   shard. No harness row drives /sse-fed today.
//!
//! # Changed from fourneau's examples
//!
//! - SETTINGS_MAX_CONCURRENT_STREAMS 1,024 (default 100): run.sh opens 200
//!   streams on one connection, and hyper and Kestrel raise theirs too.
//! - 512 HTTP/2 stream slots PER SHARD (the examples give a shard as many
//!   as its connection slots, 1,024 over the machine, so 512 a shard at
//!   width 2 and 85 at width 12): run.sh puts 200 streams on one
//!   connection, which lands on one shard, and a shard past its slots
//!   refuses streams. Connection slots keep the examples' rule.
//! - fourneau carves every slot's memory at startup, and the slots are
//!   resident from the start: on nachos (2026-12-07) 1,024 connection and
//!   1,024 stream slots read about 80 MB RSS per idle shard. So this arm's
//!   RSS is mostly its slot count, not its load; the ready line names both.
//!
//! The width is the shard count: `-shards N`, else the CPUs in the affinity
//! mask, as fourneau's own programs do.

const std = @import("std");
const assert = std.debug.assert;
const fourneau = @import("fourneau");
const Evented = @import("zig_io_evented");

const Io = std.Io;
const Header = fourneau.http1_response.Header;
const shards_max = 256;
/// Stream slots a shard holds (see "Changed from fourneau's examples").
const streams_per_shard = 512;

/// Connection slots a shard holds: fourneau's programs give the machine
/// 1,024, and a shard at least 64.
fn connections_per_shard(shards: u32) u32 {
    assert(shards >= 1);
    return @max(64, 1024 / shards);
}

/// One shard's state: its `Io`, and the broadcast ticker's word. Nothing
/// here is shared with another shard.
const App = struct {
    io: Io,
    interval_ns: i96,
    /// The ticker's stamp, unix nanoseconds, and the word it bumps after
    /// each stamp. A shard's fibers share a thread, so between reading the
    /// word and waiting on it nothing changes.
    broadcast_stamp: i96 = 0,
    broadcast_word: u32 = 0,
    broadcast_waiters: u32 = 0,
    ticker: ?Io.Future(void) = null,

    pub const Response = struct {
        status: u16,
        headers: []const Header,
        body: []const u8,
    };

    const text_plain: []const Header = &.{.{ .name = "Content-Type", .value = "text/plain" }};
    const event_stream: []const Header = &.{
        .{ .name = "Content-Type", .value = "text/event-stream" },
        .{ .name = "Cache-Control", .value = "no-cache" },
    };
    const streamed: Response = .{
        .status = fourneau.server.streamed_status,
        .headers = &.{},
        .body = "",
    };

    pub fn handle(app: *App, request: *Server.Request) Response {
        const path = request.head.path();
        if (std.mem.eql(u8, path, "/sse")) return app.sse(request);
        if (std.mem.eql(u8, path, "/sse-broadcast")) return app.sse_broadcast(request);
        if (std.mem.eql(u8, path, "/sse-fed")) {
            return .{ .status = 404, .headers = text_plain, .body = "sse-fourneau does not serve /sse-fed\n" };
        }
        return .{ .status = 200, .headers = text_plain, .body = "Hello, World!" };
    }

    pub fn release(app: *App, response: *Response) void {
        _ = app;
        response.* = undefined;
    }

    fn start(request: *Server.Request) ?Response {
        request.stream_start(200, event_stream) catch |err| switch (err) {
            // Nothing was started: an ordinary answer, for a peer that is gone.
            error.Disconnected => return .{ .status = 500, .headers = text_plain, .body = "" },
            error.HeadRefused => unreachable, // a 200 with two plain headers
        };
        return null;
    }

    /// One event, sent now: the stream API holds chunks in the send buffer
    /// until a flush, and fourneau says to flush before waiting on anything
    /// but this connection. False: the peer is gone.
    fn send_event(request: *Server.Request, stamp: i96) bool {
        const line = std.fmt.bufPrint(request.scratch, "data: {d}\n\n", .{stamp}) catch unreachable; // 64 KiB scratch
        request.stream_send(line) catch return false;
        request.stream_flush() catch return false;
        return true;
    }

    fn sse(app: *App, request: *Server.Request) Response {
        if (start(request)) |refused| return refused;
        const io = app.io;
        // Sleep to a deadline, and skip the ticks a slow stream missed.
        var next = Io.Timestamp.now(io, .awake).nanoseconds + app.interval_ns;
        for (0..std.math.maxInt(u64)) |_| {
            const deadline: Io.Timeout = .{ .deadline = .{ .raw = .fromNanoseconds(next), .clock = .awake } };
            deadline.sleep(io) catch return streamed; // the drain
            if (!send_event(request, Io.Timestamp.now(io, .real).nanoseconds)) return streamed;
            const now = Io.Timestamp.now(io, .awake).nanoseconds;
            next += app.interval_ns;
            if (next <= now) next += (@divFloor(now - next, app.interval_ns) + 1) * app.interval_ns;
        } else unreachable;
    }

    fn sse_broadcast(app: *App, request: *Server.Request) Response {
        if (app.ticker == null) {
            app.ticker = app.io.concurrent(tick, .{app}) catch {
                return .{ .status = 503, .headers = text_plain, .body = "no fiber for the ticker\n" };
            };
        }
        if (start(request)) |refused| return refused;
        const io = app.io;
        // The next tick, not the one already stamped.
        var seen = app.broadcast_word;
        for (0..std.math.maxInt(u64)) |_| {
            if (app.broadcast_word == seen) {
                app.broadcast_waiters += 1;
                defer app.broadcast_waiters -= 1;
                io.futexWait(u32, &app.broadcast_word, seen) catch return streamed; // the drain
                continue; // a wake is not a tick until the word moved
            }
            seen = app.broadcast_word;
            if (!send_event(request, app.broadcast_stamp)) return streamed;
        } else unreachable;
    }

    /// The shard's broadcast ticker: stamp, bump, wake every waiter.
    fn tick(app: *App) void {
        const io = app.io;
        var next = Io.Timestamp.now(io, .awake).nanoseconds + app.interval_ns;
        for (0..std.math.maxInt(u64)) |_| {
            const deadline: Io.Timeout = .{ .deadline = .{ .raw = .fromNanoseconds(next), .clock = .awake } };
            deadline.sleep(io) catch return;
            app.broadcast_stamp = Io.Timestamp.now(io, .real).nanoseconds;
            app.broadcast_word +%= 1;
            if (app.broadcast_waiters > 0) io.futexWake(u32, &app.broadcast_word, std.math.maxInt(u32));
            const now = Io.Timestamp.now(io, .awake).nanoseconds;
            next += app.interval_ns;
            if (next <= now) next += (@divFloor(now - next, app.interval_ns) + 1) * app.interval_ns;
        } else unreachable;
    }
};

/// fourneau-static's port options: everything the io_uring port offers
/// beyond `std.Io` (linked send-then-receive, direct descriptors, socket
/// options through the ring).
const Server = fourneau.server.ServerType(App, .{
    .send_then_receive = Evented.sendThenReceive,
    .listen_backlog = Evented.listenBacklog,
    .wake_read = Evented.wakeRead,
    .wake_both = Evented.wakeBoth,
    .wake_chain = Evented.wakeChain,
    .current_fiber = Evented.currentFiber,
    .receive = Evented.receive,
    .send = Evented.send,
    .retire = Evented.retire,
    .accept = Evented.acceptDirect,
    .set_option = Evented.setSocketOption,
});

const Options = struct {
    port: u16 = 8446,
    interval_ms: u32 = 100,
    shards: u32 = 0,
    https: fourneau.https.Options = .{},
};

fn parse_options(init: std.process.Init.Minimal) !Options {
    var options: Options = .{};
    var args = init.args.iterate();
    _ = args.skip();
    while (args.next()) |arg| {
        const value = args.next() orelse return error.Usage;
        if (std.mem.eql(u8, arg, "-port")) {
            options.port = try std.fmt.parseInt(u16, value, 10);
        } else if (std.mem.eql(u8, arg, "-sse-interval-ms")) {
            options.interval_ms = try std.fmt.parseInt(u32, value, 10);
        } else if (std.mem.eql(u8, arg, "-shards")) {
            options.shards = try std.fmt.parseInt(u32, value, 10);
        } else if (std.mem.eql(u8, arg, "-cert")) {
            options.https.cert = value;
        } else if (std.mem.eql(u8, arg, "-key")) {
            options.https.key = value;
        } else return error.Usage;
    }
    if (options.interval_ms == 0) return error.Usage;
    if (options.shards > shards_max) return error.Usage;
    // HTTPS only: every arm of the harness is TLS h2.
    if (options.https.cert == null or options.https.key == null) return error.Usage;
    try options.https.check();
    return options;
}

/// What every shard reads and none writes.
const Shared = struct {
    options: Options,
    tls: *const fourneau.tls.Context,
    /// Shards listening; the ready line waits for all of them, so the
    /// harness never probes a port some shard has not bound.
    listening: std.atomic.Value(u32) = .init(0),
};

pub fn main(init: std.process.Init.Minimal) !void {
    var options = try parse_options(init);
    if (options.shards == 0) options.shards = cpu_count();
    // The certificate, loaded once on this thread before any shard exists.
    const startup_io = Io.Threaded.global_single_threaded.io();
    const tls = (try fourneau.https.context(std.heap.page_allocator, startup_io, options.https)).?;
    var shared: Shared = .{ .options = options, .tls = tls };
    var threads: [shards_max]std.Thread = undefined;
    for (threads[0..options.shards]) |*thread| {
        thread.* = try std.Thread.spawn(.{}, run_shard, .{&shared});
    }
    // Not a shard: this thread only waits for the listeners, then says so.
    for (0..10_000) |_| {
        if (shared.listening.load(.acquire) == options.shards) break;
        Io.sleep(startup_io, .fromMilliseconds(1), .awake) catch unreachable;
    } else return error.ShardsNotListening;
    var out: [256]u8 = undefined;
    const line = try std.fmt.bufPrint(
        &out,
        "{{\"ready\":true,\"port\":{d},\"width\":{d},\"tls\":\"ktls\",\"record_crypto\":\"kernel\",\"connections_per_shard\":{d},\"streams_per_shard\":{d}}}\n",
        .{ options.port, options.shards, connections_per_shard(options.shards), streams_per_shard },
    );
    try Io.File.stdout().writeStreamingAll(startup_io, line);
    for (threads[0..options.shards]) |thread| thread.join();
}

fn cpu_count() u32 {
    const linux = std.os.linux;
    var set: linux.cpu_set_t = @splat(0);
    const result = linux.sched_getaffinity(0, @sizeOf(linux.cpu_set_t), &set);
    if (linux.errno(result) != .SUCCESS) return 1;
    var count: u32 = 0;
    for (set) |word| count += @popCount(word);
    assert(count >= 1);
    return @min(count, shards_max);
}

fn run_shard(shared: *Shared) void {
    run_shard_or_fail(shared) catch |err| std.debug.panic("shard: {t}", .{err});
}

fn run_shard_or_fail(shared: *Shared) !void {
    const gpa = std.heap.page_allocator;
    const options = shared.options;
    const config: fourneau.server.Config = .{
        .connections_max = connections_per_shard(options.shards),
        .tls = shared.tls,
        .http2 = .{
            .streams_max = streams_per_shard,
            .streams_per_connection = 1024,
        },
    };
    var runtime: Evented = undefined;
    try fourneau.listen.runtime_init(Evented, &runtime, gpa, .{
        .thread_limit = 0, // this thread only
        // fourneau's programs use 12, not the default: with hundreds of
        // connections the queues overflowed.
        .log2_ring_entries = 12,
        // The server's fibers, and the broadcast ticker.
        .fibers_max = config.fibers_max() + 1,
        // Each slot, and the one it accepts while all are held.
        .direct_sockets_max = config.connections_max + 1,
    });
    defer runtime.deinit();
    const io = runtime.io();
    const address = try Io.net.IpAddress.parse("127.0.0.1", options.port);
    const listener = try address.listen(io, .{ .reuse_address = true, .kernel_backlog = 4096 });
    var app: App = .{ .io = io, .interval_ns = @as(i96, options.interval_ms) * std.time.ns_per_ms };
    var server = try Server.init(gpa, io, &app, listener, config);
    defer server.deinit(gpa);
    _ = shared.listening.fetchAdd(1, .release);
    try server.run();
}
