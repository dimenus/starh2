//! The shutdown cases that cannot run inside the test process: each ends in a
//! state a test binary cannot leave behind. `build.zig` runs this with one
//! argument and checks what it prints on stderr.
//!
//! - `stuck`: a handler that never ends. `serve` must keep waiting and keep
//!   reporting; after the cancel report, the grace report and two interval
//!   reports this process exits on its own with `serve` still running (the
//!   test's "kill"), printing whether `serve` had returned.
//! - `deinit-live`: `deinit` on a server that still counts a task handler
//!   must report it and free nothing.
//! - `deinit-idle`: `deinit` on a server whose `serve` still runs with
//!   nothing charged (no connection yet) must free nothing either: the
//!   server then still accepts and serves a request.
//! - `underflow`: a release of a counter at zero is refused, counted and
//!   logged, and the counter stays at zero.
//! - `accounts-underflow`: a client account released twice is refused,
//!   counted (`underflows`) and logged; a record reference given back twice
//!   is refused, counted (`stale`: its record's generation moved when it was
//!   freed) and logged; the record is freed once, not twice (the free list
//!   would overflow its array), and a reference that outlived its record does
//!   not touch the record's next key. On d33e615 this case does not exist (no
//!   client accounts).
//! - `accounts-release-race`: two releases of one reference both take the
//!   locked path, and an acquire reuses the record between them; the second
//!   is refused (`stale`) and the new key's record stays, with its holder.
//!   On 8eb220f the second removed the new key's live record. Then a release
//!   and a retain through the same stale reference, on the lock-free paths
//!   (the new key has two holders), are refused too.
//! - `accounts-quarantine`: a record whose last reference goes with two counts
//!   not zero is quarantined once, and one log line names both counts. On
//!   8eb220f it counted two quarantines.
//! - `route-share-boot`: a route whose default share is below a client's
//!   share is logged at boot (nine task routes: 4096 / 9 rounds to 456
//!   task handlers, below 512) and boots; a route whose override is above
//!   the server's limit fails `Server.init` with
//!   `RouteShareAboveServerLimit` and a line naming it; an override of 0
//!   fails it with `RouteShareZero` and a line naming it. They log, so a
//!   test process cannot check them.
//! - `route-underflow`: a route account released at zero is refused, counted
//!   and logged, and the count stays at zero.
//! - `route-table-mismatch`: a route table asked for a route of another list
//!   of the same length panics (the process ends on SIGABRT) instead of
//!   charging the record the index names in its own list.
//! - `route-table-not-task`: the right list, but a complete route of it:
//!   `ref` panics with its own message, in every build.
//! - `refusal-tail`: the client-share refusal line's last burst (t-3900).
//!   Four connections from 127.0.0.1, 200 ms apart, at a mark of 2 and a
//!   share of 1: two are held, the third is refused and logged, the fourth
//!   is refused inside the line's second and held back. The process then
//!   waits 3 s and exits with the server running, so only the server's
//!   once-a-second flush can print the held count. Before t-3900 nothing
//!   printed it (measured on a ReleaseFast bench server in t-3759 step 9b).
//! - `refusal-tail-shutdown`: the same burst, then a shutdown at once,
//!   inside the line's second and before the flush's next chance: only
//!   `serve`'s last flush can print it.
//! - `orphan-line`: three handlers of `GET /orphan` that ignore their
//!   cancel, on three connections closed 100 ms apart: the first orphan is
//!   logged with its route and the counts, the other two are held back, and
//!   the once-a-second flush prints them (the process exits with the
//!   server running).
//! - `orphan-drain`: three HTTP/1.1 handlers of `GET /orphan` that ignore
//!   their cancel. The first connection is closed before the shutdown, so
//!   its orphan is logged alone, with nothing held. Then a shutdown: the
//!   other two connections cancel their handlers at once and orphan them
//!   during the drain, inside the line's one-second interval, so both are
//!   held, and `serve` keeps waiting for all three. The held count must
//!   print while `serve` still waits: the process exits 3 s later with
//!   `serve` not returned, so only a flush ticker that lives through the
//!   drain can have printed it. The child counts the orphan reports it
//!   logged (`countingLog`) and prints the total, so the check does not
//!   depend on how the count was split between lines.
//! - `orphan-drain-split`: the same, with 1100 ms between the first orphan
//!   and the shutdown. The second orphan is past the interval and prints a
//!   line of its own; the third is held. The total is still three, and the
//!   ticker still has a held count to print.
//! - `orphan-slot-miss`: an orphan registry of one slot, and two orphans
//!   (`GlobalAccounting.addOrphan` on hand-built links). The second finds no
//!   slot: it is counted, logged at error level with the registry's size,
//!   and still counted as an orphan. It logs an error, so a test process
//!   cannot check it.
const std = @import("std");
const zio = @import("zio");
const starh2 = @import("starh2");
const no_core = @import("no_core.zig");
const h2c = @import("starh2_h2_client");
const wire_client = @import("wire_client.zig");
const support = @import("support.zig");

const dummy: u8 = 0;
var started: std.atomic.Value(bool) = .init(false);

pub const std_options: std.Options = .{ .logFn = countingLog };

/// Orphan reports this process logged: one per orphan line, plus each held
/// count that a line or a flush carried. Two orphans noted at the same
/// moment can split the count between lines in more than one way
/// (`RateLimitedLine.note`: the loser of the race adds itself to `held`,
/// and the winner's line may or may not carry it); the total cannot change.
var orphans_reported: std.atomic.Value(u64) = .init(0);
/// "handlers orphaned: N more" lines: a held count printed by a flush.
var orphan_flushes: std.atomic.Value(u64) = .init(0);

/// Logs as the default does, and counts the orphan reports, matched on the
/// server's format strings at compile time (`Connection.dropLink` and
/// `Server.flushLines`). If either string changes, nothing is counted, and
/// the orphan-drain checks fail loudly.
fn countingLog(comptime level: std.log.Level, comptime scope: @EnumLiteral(), comptime format: []const u8, args: anytype) void {
    std.log.defaultLog(level, scope, format, args);
    if (scope != .starh2) return;
    const n = args.len;
    if (comptime std.mem.startsWith(u8, format, "handler of {s} still running ") and
        std.mem.endsWith(u8, format, " ({d} more since the last report)"))
    {
        _ = orphans_reported.fetchAdd(1 + @as(u64, args[n - 1]), .acq_rel);
    } else if (comptime std.mem.eql(u8, format, "handlers orphaned: {d} more since the last report")) {
        _ = orphans_reported.fetchAdd(@as(u64, args[0]), .acq_rel);
        _ = orphan_flushes.fetchAdd(1, .acq_rel);
    }
}

/// Ignores cancel: each canceled sleep is swallowed and the next one waits
/// in full, so it never ends and never spins.
fn stuck(_: *anyopaque, _: *const starh2.Request, resp: *starh2.Response) anyerror!void {
    var body = try resp.start(200, &.{});
    _ = &body;
    started.store(true, .release);
    while (true) zio.sleep(.fromMilliseconds(20)) catch {};
}

const routes = [_]starh2.Route{
    .{ .method = .GET, .path = "/stuck", .handler = .{ .task = .{ .ptr = @constCast(&dummy), .runFn = stuck } } },
};

const drain_ms = 200;
const grace_ms = 300;
const interval_ms = 300;

fn clientMain(port: u16, release: *std.atomic.Value(bool)) void {
    const gpa = std.heap.page_allocator;
    const w = wire_client.Wire.open(gpa, .h2c, port) catch return;
    defer w.close();
    var req = h2c.buildClientPrefaceAndSettings(gpa) catch return;
    defer req.deinit(gpa);
    h2c.appendHeaders(gpa, &req, 1, "/stuck", true) catch return;
    w.send(req.items) catch return;
    while (!release.load(.acquire)) {
        starh2.internal.test_sleep.threadSleepMs(5);
    }
}

fn runStuck(rt: *zio.Runtime) anyerror!void {
    // The page allocator: this process exits with the server live, on purpose.
    const gpa = std.heap.page_allocator;
    var limits = starh2.Limits.defaults;
    limits.graceful_drain_timeout_ns = drain_ms * std.time.ns_per_ms;
    limits.shutdown_cancel_grace_ns = grace_ms * std.time.ns_per_ms;
    limits.shutdown_report_interval_ns = interval_ms * std.time.ns_per_ms;
    var server = try starh2.Server.init(gpa, rt.io(), .{
        .endpoints = &.{.{ .h2c_prior_knowledge = .{ .address = try starh2.EndpointAddress.parseIp4("127.0.0.1", 0) } }},
        .routes = &routes,
        .tls = null,
        .limits = limits,
    });
    var handle = try rt.spawn(starh2.Server.serve, .{ &server, gpa });
    try server.waitUntilListening(5 * std.time.ns_per_s);
    var release: std.atomic.Value(bool) = .init(false);
    const t = try std.Thread.spawn(.{}, clientMain, .{ server.localAddress(0).getPort(), &release });
    t.detach();
    while (!started.load(.acquire)) try zio.sleep(.fromMilliseconds(5));
    server.requestShutdown();
    const t0 = zio.Timestamp.now(.monotonic).toNanoseconds();
    // The first phase (1 s), the drain, the grace, two intervals, and room.
    const wait_ms: u64 = 1000 + drain_ms + grace_ms + 2 * interval_ms + 250;
    while (server.shutdown_reports.load(.acquire) < 4) {
        if (zio.Timestamp.now(.monotonic).toNanoseconds() - t0 > (wait_ms + 2000) * std.time.ns_per_ms) break;
        try zio.sleep(.fromMilliseconds(10));
    }
    const ms = (zio.Timestamp.now(.monotonic).toNanoseconds() - t0) / std.time.ns_per_ms;
    std.debug.print("child: {d} ms after shutdown, serve returned={}, reports={d}, last report counted {d} task handlers\n", .{
        ms, handle.hasResult(), server.shutdown_reports.load(.acquire), server.shutdown_report_handlers.load(.acquire),
    });
    if (!handle.hasResult() and server.shutdown_reports.load(.acquire) >= 4 and server.shutdown_report_handlers.load(.acquire) == 1) {
        std.debug.print("child: serve still waiting for the stuck handler\n", .{});
    }
    // The kill: leave with `serve` and the handler running.
    std.process.exit(0);
}

/// A handler that holds request memory and keeps writing to it.
var held_touches: std.atomic.Value(u64) = .init(0);

fn holder(_: *anyopaque, req: *const starh2.Request, resp: *starh2.Response) anyerror!void {
    var body = try resp.start(200, &.{});
    _ = &body;
    // From the request pool, through the request's arena.
    const mem = try req.arena.alloc(u8, 256 * 1024);
    started.store(true, .release);
    var i: u8 = 0;
    while (true) {
        @memset(mem, i);
        i +%= 1;
        _ = held_touches.fetchAdd(1, .monotonic);
        zio.sleep(.fromMilliseconds(5)) catch {};
    }
}

const holder_routes = [_]starh2.Route{
    .{ .method = .GET, .path = "/stuck", .handler = .{ .task = .{ .ptr = @constCast(&dummy), .runFn = holder } } },
};

/// `deinit` called while `serve` runs, with a handler that holds 256 KiB of
/// request-pool memory and keeps writing to it. `deinit` must free nothing:
/// the handler goes on writing, and the process ends cleanly.
fn runDeinitLive(rt: *zio.Runtime) anyerror!void {
    const gpa = std.heap.page_allocator;
    var server = try starh2.Server.init(gpa, rt.io(), .{
        .endpoints = &.{.{ .h2c_prior_knowledge = .{ .address = try starh2.EndpointAddress.parseIp4("127.0.0.1", 0) } }},
        .routes = &holder_routes,
        .tls = null,
        .limits = .defaults,
    });
    _ = try rt.spawn(starh2.Server.serve, .{ &server, gpa });
    try server.waitUntilListening(5 * std.time.ns_per_s);
    var release: std.atomic.Value(bool) = .init(false);
    const t = try std.Thread.spawn(.{}, clientMain, .{ server.localAddress(0).getPort(), &release });
    t.detach();
    while (!started.load(.acquire)) try zio.sleep(.fromMilliseconds(5));
    const handlers = server.accounting.task_handlers.load(.acquire);
    server.deinit(gpa);
    // The handler still writes its request memory after `deinit`.
    const before = held_touches.load(.acquire);
    try zio.sleep(.fromMilliseconds(200));
    const after = held_touches.load(.acquire);
    std.debug.print("child: deinit returned with {d} task handlers live; the handler wrote its request memory {d} times after it\n", .{ handlers, after - before });
    if (after > before) std.debug.print("child: request memory still live after deinit\n", .{});
    std.process.exit(0);
}

/// astra 6: `deinit` while `serve` runs and no counter is charged. The
/// listeners and the accept loops are still in use, so
/// `deinit` must free nothing; the server then serves a request.
fn runDeinitIdle(rt: *zio.Runtime) anyerror!void {
    const gpa = std.heap.page_allocator;
    var server = try starh2.Server.init(gpa, rt.io(), .{
        .endpoints = &.{.{ .h2c_prior_knowledge = .{ .address = try starh2.EndpointAddress.parseIp4("127.0.0.1", 0) } }},
        .routes = &ok_routes,
        .tls = null,
        .limits = .defaults,
    });
    _ = try rt.spawn(starh2.Server.serve, .{ &server, gpa });
    try server.waitUntilListening(5 * std.time.ns_per_s);
    const port = server.localAddress(0).getPort();
    server.deinit(gpa);
    std.debug.print("child: deinit returned with serve running and nothing charged\n", .{});
    var ok: std.atomic.Value(bool) = .init(false);
    var done: std.atomic.Value(bool) = .init(false);
    const t = try std.Thread.spawn(.{}, okClient, .{ port, &ok, &done });
    // Poll, never a blocking join here: it would stall this zio executor
    // and every connection placed on it.
    while (!done.load(.acquire)) try zio.sleep(.fromMilliseconds(5));
    t.join();
    if (ok.load(.acquire)) std.debug.print("child: served a request after deinit\n", .{});
    std.process.exit(0);
}

fn okHandler(_: *anyopaque, _: *const starh2.Request, resp: *starh2.CompleteResponse) anyerror!void {
    try resp.send(200, &.{}, "ok");
}

const ok_routes = [_]starh2.Route{
    .{ .method = .GET, .path = "/ok", .handler = .{ .complete = .{ .ptr = @constCast(&dummy), .runFn = okHandler } } },
};

fn okClient(port: u16, ok: *std.atomic.Value(bool), done: *std.atomic.Value(bool)) void {
    defer done.store(true, .release);
    const gpa = std.heap.page_allocator;
    const w = wire_client.Wire.open(gpa, .h2c, port) catch return;
    defer w.close();
    var req = h2c.buildClientPrefaceAndSettings(gpa) catch return;
    defer req.deinit(gpa);
    h2c.appendHeaders(gpa, &req, 1, "/ok", true) catch return;
    w.send(req.items) catch return;
    const deadline = support.nowNs() + 3 * std.time.ns_per_s;
    while (true) {
        const f = (w.next(deadline) catch return) orelse return;
        if (f.sid == 1 and f.flags & 1 != 0) {
            ok.store(true, .release);
            return;
        }
    }
}

fn runUnderflow(_: *zio.Runtime) anyerror!void {
    var a: starh2.internal.edge.connection.GlobalAccounting = .{ .max_streams = 1, .task_handler_capacity = 1, .max_outbound_bytes = 1, .max_handshakes = 1, .routes = .empty };
    a.releaseStream(.none);
    a.releaseOutbound(.none, 7);
    std.debug.print("child: active_streams={d} outbound_bytes={d} underflows={d}\n", .{ a.active_streams.load(.acquire), a.outbound_bytes.load(.acquire), a.underflows.load(.acquire) });
}

fn runAccountsUnderflow(_: *zio.Runtime) anyerror!void {
    const accounts = starh2.internal.edge.accounts;
    const gpa = std.heap.page_allocator;
    var t = try accounts.Table.init(gpa, 2, 7, accounts.Rules.unlimited);
    defer t.deinit(gpa);
    var kb: [accounts.max_refs]accounts.Key = undefined;
    const a = (try t.acquire(accounts.keysFor(.{ .ip4 = .{ 10, 0, 0, 1 } }, 48, &kb), 0, null)).charge;
    _ = a.add(.streams, 1, 0);
    a.sub(.streams, 1);
    // The double release of the charge.
    a.sub(.streams, 1);
    t.release(a);
    // The double release of the reference, before the record is reused.
    t.release(a);
    // Both records are still there to take: freed once, not twice.
    var k2: [accounts.max_refs]accounts.Key = undefined;
    var k3: [accounts.max_refs]accounts.Key = undefined;
    const b = (try t.acquire(accounts.keysFor(.{ .ip4 = .{ 10, 0, 0, 2 } }, 48, &k2), 0, null)).charge;
    const c = (try t.acquire(accounts.keysFor(.{ .ip4 = .{ 10, 0, 0, 3 } }, 48, &k3), 0, null)).charge;
    var k4: [accounts.max_refs]accounts.Key = undefined;
    const full = (try t.acquire(accounts.keysFor(.{ .ip4 = .{ 10, 0, 0, 4 } }, 48, &k4), 0, null)) == .table_full;
    _ = b.add(.streams, 1, 0);
    // `a`'s record now holds 10.0.0.2 (or 10.0.0.3): a release through the
    // stale reference is refused and leaves the new key's counts alone.
    a.sub(.streams, 1);
    t.release(a);
    const eb = t.lookup(k2[0]).?;
    const s = t.stats();
    std.debug.print("child: accounts underflows={d} stale={d} removals={d} full_after_two={} b.streams={d} b.holders={d}\n", .{ s.underflows, s.stale, s.removals, full, eb.count(.streams), eb.holders });
    b.sub(.streams, 1);
    t.release(b);
    t.release(c);
}

fn runAccountsReleaseRace(_: *zio.Runtime) anyerror!void {
    const accounts = starh2.internal.edge.accounts;
    const gpa = std.heap.page_allocator;
    var t = try accounts.Table.init(gpa, 2, 7, accounts.Rules.unlimited);
    defer t.deinit(gpa);
    var ka: [accounts.max_refs]accounts.Key = undefined;
    const a = (try t.acquire(accounts.keysFor(.{ .ip4 = .{ 10, 0, 0, 1 } }, 48, &ka), 0, null)).charge;
    // Two releases of `a`'s one reference race: both read one holder, so
    // both take the locked path (`Table.release`). The first wins the lock
    // and removes the record; an acquire then takes the lock before the
    // second and reuses the record for a new key; then the second runs its
    // locked step. The steps, in that order:
    t.release(a);
    var kb: [accounts.max_refs]accounts.Key = undefined;
    const b = (try t.acquire(accounts.keysFor(.{ .ip4 = .{ 10, 0, 0, 2 } }, 48, &kb), 0, null)).charge;
    const same_record = b.refs[0].index == a.refs[0].index;
    t.releaseLast(a.refs[0]);
    const after_locked = if (t.lookup(kb[0])) |e| e.holders else 0;
    // The lock-free paths, through the same stale reference: with two
    // holders on the new key, a release of `a` is a lock-free decrement and
    // must be refused too; so must a retain.
    if (after_locked == 1) t.retain(b);
    t.release(a);
    t.retain(a);
    const eb = t.lookup(kb[0]);
    const s = t.stats();
    std.debug.print("child: release race same_record={} after_locked={d} b.live={} b.holders={d} stale={d} underflows={d} removals={d}\n", .{ same_record, after_locked, eb != null, if (eb) |e| e.holders else 0, s.stale, s.underflows, s.removals });
    if (eb) |e| {
        for (0..e.holders) |_| t.release(b);
    }
}

fn runAccountsQuarantine(_: *zio.Runtime) anyerror!void {
    const accounts = starh2.internal.edge.accounts;
    const gpa = std.heap.page_allocator;
    var t = try accounts.Table.init(gpa, 2, 7, accounts.Rules.unlimited);
    defer t.deinit(gpa);
    var ka: [accounts.max_refs]accounts.Key = undefined;
    const a = (try t.acquire(accounts.keysFor(.{ .ip4 = .{ 10, 0, 0, 1 } }, 48, &ka), 0, null)).charge;
    // Two counts a path forgot to release: one record, quarantined once.
    _ = a.add(.streams, 1, 0);
    _ = a.add(.connections, 1, 0);
    t.release(a);
    const s = t.stats();
    std.debug.print("child: quarantine live={d} quarantined={d} removals={d}\n", .{ s.live, s.quarantined, s.removals });
}

fn runProxyTrustedRange(rt: *zio.Runtime) anyerror!void {
    const gpa = std.heap.page_allocator;
    const wide = [_]starh2.internal.edge.proxy_protocol.Cidr{try starh2.internal.edge.proxy_protocol.Cidr.parse("::/0")};
    const ep: starh2.EndpointConfig = .{ .h2c_prior_knowledge = .{ .address = try starh2.EndpointAddress.parseIp4("127.0.0.1", 0), .client_identity = .proxy_source, .proxy_protocol = .{ .v2 = .{ .trusted = &wide } } } };
    if (starh2.Server.init(gpa, rt.io(), .{ .endpoints = &.{ep}, .routes = &.{}, .tls = null })) |srv| {
        var s = srv;
        s.deinit(gpa);
        std.debug.print("child: trusted range ::/0 booted\n", .{});
    } else |err| std.debug.print("child: trusted range ::/0 {s}\n", .{@errorName(err)});
}

fn runAccountsChargeRace(_: *zio.Runtime) anyerror!void {
    const accounts = starh2.internal.edge.accounts;
    const gpa = std.heap.page_allocator;
    var t = try accounts.Table.init(gpa, 1, 7, accounts.Rules.unlimited);
    defer t.deinit(gpa);
    var ka: [accounts.max_refs]accounts.Key = undefined;
    const a = (try t.acquire(accounts.keysFor(.{ .ip4 = .{ 10, 0, 0, 1 } }, 48, &ka), 0, null)).charge;
    // A charge through `a` checks its record's generation (`Charge.add` and
    // `sub` do that first) while `a` still holds it. Then `a` is released,
    // and an acquire reuses the record for a new key, before the charge's
    // add and sub land (`Table.addAt`, `subAt`). The steps, in that order:
    const rec = t.record(a.refs[0]).?;
    t.release(a);
    var kb: [accounts.max_refs]accounts.Key = undefined;
    const b = (try t.acquire(accounts.keysFor(.{ .ip4 = .{ 10, 0, 0, 2 } }, 48, &kb), 0, null)).charge;
    const same_record = b.refs[0].index == a.refs[0].index;
    _ = b.add(.request_bytes, 10, 0);
    _ = t.addAt(rec, a.refs[0], .streams, 5, null);
    t.subAt(rec, a.refs[0], .request_bytes, 4);
    const eb = t.lookup(kb[0]).?;
    const s = t.stats();
    std.debug.print("child: charge race same_record={} b.streams={d} b.request_bytes={d} stale={d} underflows={d}\n", .{ same_record, eb.count(.streams), eb.count(.request_bytes), s.stale, s.underflows });
    // Leave `b` clean, whichever code ran.
    if (eb.count(.streams) != 0) b.sub(.streams, eb.count(.streams));
    b.sub(.request_bytes, t.lookup(kb[0]).?.count(.request_bytes));
    t.release(b);
}

fn runAccountsGenerationWrap(_: *zio.Runtime) anyerror!void {
    const accounts = starh2.internal.edge.accounts;
    const gpa = std.heap.page_allocator;
    var t = try accounts.Table.init(gpa, 1, 7, accounts.Rules.unlimited);
    defer t.deinit(gpa);
    var k1: [accounts.max_refs]accounts.Key = undefined;
    const key1 = accounts.keysFor(.{ .ip4 = .{ 10, 0, 0, 1 } }, 48, &k1);
    // The oldest reference to the one record: generation 0.
    const a0 = (try t.acquire(key1, 0, null)).charge;
    t.release(a0);
    // Two removals short of 2^32: then cycle the record until it can no
    // longer be taken, at most three times.
    t.forceGenerationForTest(0, std.math.maxInt(u32) - 2);
    var cycles: usize = 0;
    while (cycles < 3) : (cycles += 1) {
        const c = switch (try t.acquire(key1, 0, null)) {
            .charge => |ch| ch,
            else => break,
        };
        t.release(c);
    }
    var k2: [accounts.max_refs]accounts.Key = undefined;
    const key2 = accounts.keysFor(.{ .ip4 = .{ 10, 0, 0, 2 } }, 48, &k2);
    const b: ?accounts.Charge = switch (try t.acquire(key2, 0, null)) {
        .charge => |ch| ch,
        else => null,
    };
    // The generation-0 reference, given back again: it must never match.
    t.release(a0);
    const s = t.stats();
    std.debug.print("child: generation wrap cycles={d} b.acquired={} b.live={} stale={d} insert_failures={d}\n", .{ cycles, b != null, t.lookup(k2[0]) != null, s.stale, s.insert_failures });
    if (t.lookup(k2[0]) != null) t.release(b.?);
}

fn routeOk(_: *anyopaque, _: *const starh2.Request, resp: *starh2.Response) anyerror!void {
    try resp.send(200, &.{}, "ok");
}

fn runRouteShareBoot(rt: *zio.Runtime) anyerror!void {
    const gpa = std.heap.page_allocator;
    const a4 = try starh2.EndpointAddress.parseIp4("127.0.0.1", 0);
    const eps = [_]starh2.EndpointConfig{.{ .h2c_prior_knowledge = .{ .address = a4 } }};
    var nine: [9]starh2.Route = undefined;
    const paths = [_][]const u8{ "/1", "/2", "/3", "/4", "/5", "/6", "/7", "/8", "/9" };
    for (&nine, paths) |*r, p| r.* = .{ .method = .GET, .path = p, .handler = .{ .task = .{ .ptr = @constCast(&dummy), .runFn = routeOk } } };
    var s = try starh2.Server.init(gpa, rt.io(), .{ .endpoints = &eps, .routes = &nine, .tls = null });
    const share = s.accounting.routes.recordOf(0).?.shares[0];
    s.deinit(gpa);
    var over = [_]starh2.Route{
        .{ .method = .POST, .path = "/upload", .handler = .{ .task = .{ .ptr = @constCast(&dummy), .runFn = routeOk } }, .share = .{ .request_bytes = starh2.Limits.defaults.request_bytes_per_server + 1 } },
        .{ .method = .GET, .path = "/ok", .handler = .{ .task = .{ .ptr = @constCast(&dummy), .runFn = routeOk } } },
    };
    const err = if (starh2.Server.init(gpa, rt.io(), .{ .endpoints = &eps, .routes = &over, .tls = null })) |srv| blk: {
        var x = srv;
        x.deinit(gpa);
        break :blk error.Booted;
    } else |e| e;
    var zero = [_]starh2.Route{
        .{ .method = .GET, .path = "/off", .handler = .{ .task = .{ .ptr = @constCast(&dummy), .runFn = routeOk } }, .share = .{ .compression = 0 } },
    };
    const zero_err = if (starh2.Server.init(gpa, rt.io(), .{ .endpoints = &eps, .routes = &zero, .tls = null })) |srv| blk: {
        var x = srv;
        x.deinit(gpa);
        break :blk error.Booted;
    } else |e| e;
    std.debug.print("child: route share boot nine={d} over={s} zero={s}\n", .{ share, @errorName(err), @errorName(zero_err) });
}

/// A route table asked for a route of a list it was not built from, of the
/// same length: it must panic, not charge whatever record that index names.
fn runRouteTableMismatch(_: *zio.Runtime) anyerror!void {
    const accounts = starh2.internal.edge.accounts;
    const gpa = std.heap.page_allocator;
    const task: starh2.Handler = .{ .task = .{ .ptr = @constCast(&dummy), .runFn = routeOk } };
    const complete: starh2.Handler = .{ .complete = .{ .ptr = @constCast(&dummy), .runFn = okHandler } };
    const built = [_]starh2.Route{ .{ .method = .GET, .path = "/a", .handler = task }, .{ .method = .GET, .path = "/b", .handler = complete } };
    const other = [_]starh2.Route{ .{ .method = .GET, .path = "/b", .handler = complete }, .{ .method = .GET, .path = "/a", .handler = task } };
    var t = try accounts.RouteTable.init(gpa, &built, .{ 8, 8, 8 });
    defer t.deinit(gpa);
    std.debug.print("child: route table built from its list: {}, from the other: {}\n", .{ t.builtFrom(&built), t.builtFrom(&other) });
    // Route 1 is a task route of `other` and the complete route of `built`.
    const r = t.ref(&other, 1);
    std.debug.print("child: ref of another list returned record {d}\n", .{r.index});
}

/// The right list, but a complete route of it: no account, so `ref` must
/// panic in every build (an assert alone would vanish in ReleaseFast and
/// read past the records).
fn runRouteTableNotTask(_: *zio.Runtime) anyerror!void {
    const accounts = starh2.internal.edge.accounts;
    const gpa = std.heap.page_allocator;
    const task: starh2.Handler = .{ .task = .{ .ptr = @constCast(&dummy), .runFn = routeOk } };
    const complete: starh2.Handler = .{ .complete = .{ .ptr = @constCast(&dummy), .runFn = okHandler } };
    const built = [_]starh2.Route{ .{ .method = .GET, .path = "/a", .handler = task }, .{ .method = .GET, .path = "/b", .handler = complete } };
    var t = try accounts.RouteTable.init(gpa, &built, .{ 8, 8, 8 });
    defer t.deinit(gpa);
    std.debug.print("child: route 0 is record {d}\n", .{t.ref(&built, 0).index});
    const r = t.ref(&built, 1);
    std.debug.print("child: ref of a complete route returned record {d}\n", .{r.index});
}

fn runRouteUnderflow(_: *zio.Runtime) anyerror!void {
    const accounts = starh2.internal.edge.accounts;
    const gpa = std.heap.page_allocator;
    const one_route = [_]starh2.Route{.{ .method = .GET, .path = "/r", .handler = .{ .task = .{ .ptr = @constCast(&dummy), .runFn = routeOk } } }};
    var t = try accounts.RouteTable.init(gpa, &one_route, .{ 8, 8, 8 });
    defer t.deinit(gpa);
    const r = t.ref(&one_route, 0);
    try std.testing.expect(r.add(.task_handlers, 1, 0));
    r.sub(.task_handlers, 1);
    r.sub(.task_handlers, 1);
    const c: accounts.Charge = accounts.Charge.none.withRoute(r);
    c.sub(.compression, 2);
    std.debug.print("child: route underflow task_handlers={d} compression={d} underflows={d} clean={}\n", .{ r.table.records[0].count(.task_handlers), r.table.records[0].count(.compression), t.underflows.load(.acquire), t.checkEmpty() });
}

// ---------------------------------------------------------------------------
// The rate-limited lines' held counts, and the orphan line (t-3900).

fn connect4(port: u16) !zio.net.Stream {
    const peer = try zio.net.IpAddress.parseIp4("127.0.0.1", port);
    return peer.connect(.{});
}

fn monoMs() u64 {
    return zio.Timestamp.now(.monotonic).toNanoseconds() / std.time.ns_per_ms;
}

fn clientRefusals(server: *const starh2.Server) u64 {
    const s = server.stats();
    var n: u64 = s.client_rate_refusals[0] + s.client_rate_refusals[1];
    for (s.client_share_refusals) |v| n += v;
    return n;
}

fn runRefusalTail(rt: *zio.Runtime, at_shutdown: bool) anyerror!void {
    const gpa = std.heap.page_allocator;
    var limits = starh2.Limits.defaults;
    // Mark 2, a client's share 1: 127.0.0.1 holds two, the rest is refused.
    limits.max_connections = 8;
    limits.graceful_drain_timeout_ns = 200 * std.time.ns_per_ms;
    var server = try starh2.Server.init(gpa, rt.io(), .{
        .endpoints = &.{.{ .h1c = .{ .address = try starh2.EndpointAddress.parseIp4("127.0.0.1", 0), .client_identity = .peer } }},
        .routes = &ok_routes,
        .tls = null,
        .limits = limits,
    });
    var handle = try rt.spawn(starh2.Server.serve, .{ &server, gpa });
    try server.waitUntilListening(5 * std.time.ns_per_s);
    const port = server.localAddress(0).getPort();
    var conns: [4]zio.net.Stream = undefined;
    for (&conns, 0..) |*c, i| {
        if (i != 0) try zio.sleep(.fromMilliseconds(200));
        c.* = try connect4(port);
    }
    const t0 = monoMs();
    while (clientRefusals(&server) < 2) {
        if (monoMs() - t0 > 2000) break;
        try zio.sleep(.fromMilliseconds(5));
    }
    const refused = clientRefusals(&server);
    if (at_shutdown) {
        for (conns) |c| c.close();
        server.requestShutdown();
        handle.join() catch {};
        std.debug.print("child: refusal tail at shutdown refusals={d}, serve returned {d} ms after the fourth connection\n", .{ refused, monoMs() - t0 });
        server.deinit(gpa);
        std.process.exit(0);
    }
    try zio.sleep(.fromMilliseconds(3000));
    std.debug.print("child: refusal tail refusals={d}, server still running\n", .{refused});
    std.process.exit(0);
}

fn runRefusalTailTick(rt: *zio.Runtime) anyerror!void {
    return runRefusalTail(rt, false);
}

fn runRefusalTailShutdown(rt: *zio.Runtime) anyerror!void {
    return runRefusalTail(rt, true);
}

var orphan_started: std.atomic.Value(usize) = .init(0);

/// Ignores its cancel (each canceled sleep is swallowed and the next one
/// waits in full), so it outlives its connection.
fn orphanHandler(_: *anyopaque, _: *const starh2.Request, _: *starh2.Response) anyerror!void {
    _ = orphan_started.fetchAdd(1, .acq_rel);
    while (true) zio.sleep(.fromMilliseconds(20)) catch {};
}

const orphan_routes = [_]starh2.Route{
    .{ .method = .GET, .path = "/orphan", .handler = .{ .task = .{ .ptr = @constCast(&dummy), .runFn = orphanHandler } } },
};

fn runOrphanLine(rt: *zio.Runtime) anyerror!void {
    const gpa = std.heap.page_allocator;
    var server = try starh2.Server.init(gpa, rt.io(), .{
        .endpoints = &.{.{ .h1c = .{ .address = try starh2.EndpointAddress.parseIp4("127.0.0.1", 0), .client_identity = .none } }},
        .routes = &orphan_routes,
        .tls = null,
        .limits = .defaults,
    });
    _ = try rt.spawn(starh2.Server.serve, .{ &server, gpa });
    try server.waitUntilListening(5 * std.time.ns_per_s);
    const port = server.localAddress(0).getPort();
    var conns: [3]zio.net.Stream = undefined;
    for (&conns) |*c| {
        c.* = try connect4(port);
        var off: usize = 0;
        const req = "GET /orphan HTTP/1.1\r\nhost: localhost\r\n\r\n";
        while (off < req.len) off += try c.write(req[off..], .none);
    }
    const t0 = monoMs();
    while (orphan_started.load(.acquire) < 3) {
        if (monoMs() - t0 > 5000) return error.HandlersNeverStarted;
        try zio.sleep(.fromMilliseconds(5));
    }
    // One at a time, so the first line's counts are exact.
    for (conns) |c| {
        const before = server.stats().orphaned_handlers;
        c.close();
        const t1 = monoMs();
        while (server.stats().orphaned_handlers == before) {
            if (monoMs() - t1 > 5000) return error.NeverOrphaned;
            try zio.sleep(.fromMilliseconds(2));
        }
        try zio.sleep(.fromMilliseconds(100));
    }
    try zio.sleep(.fromMilliseconds(3000));
    const r = server.routeStats(0);
    std.debug.print("child: orphan line orphans={d} {s}={d} oldest_ms>=3000={}\n", .{ server.stats().orphaned_handlers, r.label, r.orphans, r.oldest_orphan_age_ns >= 3000 * std.time.ns_per_ms });
    // The kill: the orphans never end.
    std.process.exit(0);
}

fn runOrphanDrain(rt: *zio.Runtime) anyerror!void {
    return orphanDrain(rt, 0);
}

fn runOrphanDrainSplit(rt: *zio.Runtime) anyerror!void {
    return orphanDrain(rt, 1100);
}

fn orphanDrain(rt: *zio.Runtime, split_ms: u64) anyerror!void {
    const gpa = std.heap.page_allocator;
    var server = try starh2.Server.init(gpa, rt.io(), .{
        .endpoints = &.{.{ .h1c = .{ .address = try starh2.EndpointAddress.parseIp4("127.0.0.1", 0), .client_identity = .none } }},
        .routes = &orphan_routes,
        .tls = null,
        .limits = .defaults,
    });
    var handle = try rt.spawn(starh2.Server.serve, .{ &server, gpa });
    try server.waitUntilListening(5 * std.time.ns_per_s);
    const port = server.localAddress(0).getPort();
    var conns: [3]zio.net.Stream = undefined;
    for (&conns) |*c| {
        c.* = try connect4(port);
        var off: usize = 0;
        const req = "GET /orphan HTTP/1.1\r\nhost: localhost\r\n\r\n";
        while (off < req.len) off += try c.write(req[off..], .none);
    }
    const t0 = monoMs();
    while (orphan_started.load(.acquire) < 3) {
        if (monoMs() - t0 > 5000) return error.HandlersNeverStarted;
        try zio.sleep(.fromMilliseconds(5));
    }
    // The first orphan alone, before the shutdown: its line prints with
    // nothing held, and starts the line's interval.
    conns[0].close();
    const t_first = monoMs();
    while (server.stats().orphaned_handlers < 1) {
        if (monoMs() - t_first > 5000) return error.NeverOrphaned;
        try zio.sleep(.fromMilliseconds(2));
    }
    if (split_ms != 0) try zio.sleep(.fromMilliseconds(split_ms));
    server.requestShutdown();
    const t1 = monoMs();
    while (server.stats().orphaned_handlers < 3) {
        if (monoMs() - t1 > 5000) return error.NeverOrphaned;
        try zio.sleep(.fromMilliseconds(2));
    }
    const orphaned_ms = monoMs() - t1;
    try zio.sleep(.fromMilliseconds(3000));
    const served = handle.hasResult();
    std.debug.print("child: orphan drain orphans={d} orphaned {d} ms after the shutdown; serve returned={}\n", .{ server.stats().orphaned_handlers, orphaned_ms, served });
    // Read after `served`: what the log shows was printed while `serve`
    // still waited, so only the flush ticker can have printed a held count.
    std.debug.print("child: orphan reports: {d} of {d} orphans reported; held counts printed by a flush while serve waited: {}\n", .{ orphans_reported.load(.acquire), server.stats().orphaned_handlers, orphan_flushes.load(.acquire) != 0 });
    // The kill: `serve` still waits for the orphans, which never end.
    std.process.exit(0);
}

fn runOrphanSlotMiss(_: *zio.Runtime) anyerror!void {
    const gpa = std.heap.page_allocator;
    const connection = starh2.internal.edge.connection;
    var a: connection.GlobalAccounting = .{ .max_streams = 1, .task_handler_capacity = 1, .max_outbound_bytes = 1, .max_handshakes = 1, .routes = .empty, .orphans = try starh2.internal.edge.accounts.Orphans.init(gpa, 1) };
    var first: connection.LinkCore = .{ .arena = undefined, .charge = .none, .start_ns = 100 };
    var second: connection.LinkCore = .{ .arena = undefined, .charge = .none, .start_ns = 50 };
    a.addOrphan(&first);
    a.addOrphan(&second);
    std.debug.print("child: orphan slot miss first_slot={?d} second_slot={?d} misses={d} orphaned={d} oldest_start={d}\n", .{ first.orphan_slot, second.orphan_slot, a.orphans.misses.load(.acquire), a.orphaned_handlers.load(.acquire), a.orphans.oldestStart(null) });
}

pub fn main(init: std.process.Init.Minimal) !void {
    var it = std.process.Args.Iterator.init(init.args);
    _ = it.next();
    const case = it.next() orelse return error.NoCase;
    // The cases that end in a panic, which is what `build.zig` checks (their
    // stderr, no exit code): they write no core. The others exit 0.
    const dying = [_][]const u8{ "route-table-mismatch", "route-table-not-task" };
    for (dying) |d| {
        if (std.mem.eql(u8, case, d)) no_core.expectDeath();
    }
    const rt = try zio.Runtime.init(std.heap.page_allocator, .{ .executors = .exact(2) });
    var h = if (std.mem.eql(u8, case, "stuck"))
        try rt.spawn(runStuck, .{rt})
    else if (std.mem.eql(u8, case, "deinit-live"))
        try rt.spawn(runDeinitLive, .{rt})
    else if (std.mem.eql(u8, case, "deinit-idle"))
        try rt.spawn(runDeinitIdle, .{rt})
    else if (std.mem.eql(u8, case, "underflow"))
        try rt.spawn(runUnderflow, .{rt})
    else if (std.mem.eql(u8, case, "accounts-underflow"))
        try rt.spawn(runAccountsUnderflow, .{rt})
    else if (std.mem.eql(u8, case, "accounts-release-race"))
        try rt.spawn(runAccountsReleaseRace, .{rt})
    else if (std.mem.eql(u8, case, "accounts-quarantine"))
        try rt.spawn(runAccountsQuarantine, .{rt})
    else if (std.mem.eql(u8, case, "proxy-trusted-range"))
        try rt.spawn(runProxyTrustedRange, .{rt})
    else if (std.mem.eql(u8, case, "accounts-charge-race"))
        try rt.spawn(runAccountsChargeRace, .{rt})
    else if (std.mem.eql(u8, case, "accounts-generation-wrap"))
        try rt.spawn(runAccountsGenerationWrap, .{rt})
    else if (std.mem.eql(u8, case, "route-share-boot"))
        try rt.spawn(runRouteShareBoot, .{rt})
    else if (std.mem.eql(u8, case, "route-underflow"))
        try rt.spawn(runRouteUnderflow, .{rt})
    else if (std.mem.eql(u8, case, "route-table-mismatch"))
        try rt.spawn(runRouteTableMismatch, .{rt})
    else if (std.mem.eql(u8, case, "route-table-not-task"))
        try rt.spawn(runRouteTableNotTask, .{rt})
    else if (std.mem.eql(u8, case, "refusal-tail"))
        try rt.spawn(runRefusalTailTick, .{rt})
    else if (std.mem.eql(u8, case, "refusal-tail-shutdown"))
        try rt.spawn(runRefusalTailShutdown, .{rt})
    else if (std.mem.eql(u8, case, "orphan-line"))
        try rt.spawn(runOrphanLine, .{rt})
    else if (std.mem.eql(u8, case, "orphan-drain"))
        try rt.spawn(runOrphanDrain, .{rt})
    else if (std.mem.eql(u8, case, "orphan-drain-split"))
        try rt.spawn(runOrphanDrainSplit, .{rt})
    else if (std.mem.eql(u8, case, "orphan-slot-miss"))
        try rt.spawn(runOrphanSlotMiss, .{rt})
    else
        return error.UnknownCase;
    try h.join();
}
