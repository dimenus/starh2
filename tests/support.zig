//! Helpers the black-box tests share: clocks, a runtime, small socket and
//! handler helpers, and `Rig`, a real `Server` served by one task.
const std = @import("std");
const zio = @import("zio");
const starh2 = @import("starh2");
const serve_deadline = @import("serve_deadline.zig");

const accounts = starh2.internal.edge.accounts;

pub fn nowNs() u64 {
    return zio.Timestamp.now(.monotonic).toNanoseconds();
}

/// Wall-clock time from libc, for a TLS client's certificate check on a
/// thread that has no `std.Io`.
pub fn realNow() std.Io.Timestamp {
    var ts: std.c.timespec = undefined;
    _ = std.c.clock_gettime(.REALTIME, &ts);
    return .fromNanoseconds(@as(i96, ts.sec) * std.time.ns_per_s + ts.nsec);
}

/// Block this OS thread. Panics on a zio executor thread (`test_sleep`).
pub fn sleepMs(ms: u64) void {
    starh2.internal.test_sleep.threadSleepMs(ms);
}

/// Two executors and a small stack pool that keeps a few stacks warm.
pub fn newRuntime(gpa: std.mem.Allocator) !*zio.Runtime {
    return zio.Runtime.init(gpa, .{
        .stack_pool = .{ .maximum_size = 1024 * 1024, .committed_size = 64 * 1024, .shrink_interval = .fromSeconds(5), .slab_slots = 16, .prewarm = 16 },
        .executors = .exact(2),
    });
}

/// Run `f(rt, gpa, args...)` as a task on a new runtime with `executors`
/// executors, and wait for it.
pub fn runIn(executors: u8, comptime f: anytype, args: anytype) !void {
    const gpa = std.testing.allocator;
    const rt = try zio.Runtime.init(gpa, .{ .executors = .exact(executors) });
    defer rt.deinit();
    var h = try rt.spawn(f, .{ rt, gpa } ++ args);
    try h.join();
}

/// Run `f(args)` on zio's blocking pool and wait for it.
pub fn blocking(comptime f: anytype, args: anytype) !void {
    var h = try zio.spawnBlocking(f, args);
    return h.join();
}

pub fn writeAll(stream: zio.net.Stream, bytes: []const u8) !void {
    var off: usize = 0;
    while (off < bytes.len) off += try stream.write(bytes[off..], .none);
}

/// Send all of `bytes` on a libc socket. False when the socket fails first.
pub fn rawSend(fd: std.c.fd_t, bytes: []const u8) bool {
    var off: usize = 0;
    while (off < bytes.len) {
        const n = std.c.send(fd, bytes[off..].ptr, bytes.len - off, 0);
        if (n <= 0) return false;
        off += @intCast(n);
    }
    return true;
}

/// The length of the TLS record at the start of `bytes`, or null when the
/// record is not all there yet.
pub fn recordLen(bytes: []const u8) ?usize {
    if (bytes.len < 5) return null;
    const len = 5 + @as(usize, std.mem.readInt(u16, bytes[3..5], .big));
    return if (bytes.len < len) null else len;
}

/// The account key of an IPv4 client.
pub fn v4Key(a: [4]u8) accounts.Key {
    var buf: [accounts.max_refs]accounts.Key = undefined;
    return accounts.keysFor(.{ .ip4 = a }, 48, &buf)[0];
}

/// The default limits with a 300 ms graceful drain, so a test's shutdown
/// does not wait the default 30 s for a handler it left running.
pub fn shortDrainLimits() starh2.Limits {
    var l = starh2.Limits.defaults;
    l.graceful_drain_timeout_ns = 300 * std.time.ns_per_ms;
    return l;
}

/// A complete handler that answers 200 "ok".
pub fn hello(_: *anyopaque, _: *const starh2.Request, resp: *starh2.CompleteResponse) anyerror!void {
    try resp.send(200, &.{}, "ok");
}

/// A task handler that opens an SSE stream and holds it until the stream
/// ends.
pub fn hangSse(_: *anyopaque, _: *const starh2.Request, resp: *starh2.Response) anyerror!void {
    var body = try resp.startSse(&.{});
    try body.writeAll("data: hi\n\n");
    while (true) {
        try zio.sleep(.fromMilliseconds(20));
        if (body.terminalCause() != null) return error.Canceled;
    }
}

/// A real `Server` on a test's runtime, served by one task.
///
/// `start` blocks until every endpoint listens. `stop` requests shutdown,
/// waits for `serve` under `serve_deadline`, then deinits the server, which
/// checks that every charge was returned.
pub const Rig = struct {
    gpa: std.mem.Allocator,
    server: starh2.Server,
    handle: zio.JoinHandle(starh2.ServeError!void),
    cert: []u8,
    key: []u8,
    release: ?*std.atomic.Value(bool),

    pub const Options = struct {
        endpoints: []const starh2.EndpointConfig,
        routes: []const starh2.Route,
        limits: starh2.Limits,
        /// Load `testdata/cert.pem` and `key.pem` as the server's TLS
        /// certificate.
        tls: bool,
        /// Set to true by `stop` before the shutdown request, so handlers
        /// that wait on it return and the drain does not wait for them.
        release: ?*std.atomic.Value(bool),
    };

    pub fn start(self: *Rig, rt: *zio.Runtime, gpa: std.mem.Allocator, opts: Options) !void {
        const io = rt.io();
        self.* = .{ .gpa = gpa, .server = undefined, .handle = undefined, .cert = &.{}, .key = &.{}, .release = opts.release };
        var tls_cfg: ?starh2.TlsConfig = null;
        if (opts.tls) {
            self.cert = try std.Io.Dir.cwd().readFileAlloc(io, "testdata/cert.pem", gpa, .limited(64 * 1024));
            self.key = try std.Io.Dir.cwd().readFileAlloc(io, "testdata/key.pem", gpa, .limited(64 * 1024));
            tls_cfg = .{ .certificate_chain_pem = self.cert, .private_key_pem = self.key };
        }
        errdefer {
            if (self.cert.len != 0) gpa.free(self.cert);
            if (self.key.len != 0) gpa.free(self.key);
        }
        self.server = try starh2.Server.init(gpa, io, .{
            .endpoints = opts.endpoints,
            .routes = opts.routes,
            .tls = tls_cfg,
            .limits = opts.limits,
        });
        self.handle = try rt.spawn(starh2.Server.serve, .{ &self.server, gpa });
        try self.server.waitUntilListening(5 * std.time.ns_per_s);
    }

    pub fn stop(self: *Rig) void {
        if (self.release) |r| r.store(true, .release);
        self.server.requestShutdown();
        serve_deadline.join(&self.server, &self.handle);
        self.server.deinit(self.gpa);
        if (self.cert.len != 0) self.gpa.free(self.cert);
        if (self.key.len != 0) self.gpa.free(self.key);
    }

    /// The port endpoint `i` listens on.
    pub fn port(self: *Rig, i: usize) u16 {
        return self.server.localAddress(i).getPort();
    }

    /// A plain TCP connection to endpoint `i`, an IPv4 one.
    pub fn connect(self: *Rig, i: usize) !zio.net.Stream {
        const peer = try zio.net.IpAddress.parseIp4("127.0.0.1", self.port(i));
        return peer.connect(.{});
    }

    pub fn connections(self: *Rig) usize {
        return self.server.active_connections.load(.acquire);
    }

    /// The client table's entry for `k`, null when it holds nothing.
    pub fn entry(self: *Rig, k: accounts.Key) ?accounts.Table.Entry {
        return self.server.clients.lookup(k);
    }

    /// What client `k` holds of `res`.
    pub fn clientCount(self: *Rig, k: accounts.Key, res: accounts.Resource) usize {
        const e = self.entry(k) orelse return 0;
        return e.count(res);
    }

    /// Client charges of `res` refused by share.
    pub fn clientRefusals(self: *Rig, res: accounts.Resource) u64 {
        return self.server.clients.shareRefusals(res);
    }

    /// What route `route` holds of `res`.
    pub fn routeCount(self: *Rig, route: u32, res: accounts.RouteResource) usize {
        const rec = self.server.accounting.routes.recordOf(route) orelse return 0;
        return rec.count(res);
    }

    pub fn routeRefusals(self: *Rig, route: u32, res: accounts.RouteResource) u64 {
        const rec = self.server.accounting.routes.recordOf(route) orelse return 0;
        return rec.refusals[@backingInt(res)].load(.acquire);
    }

    pub fn routeShare(self: *Rig, route: u32, res: accounts.RouteResource) usize {
        const rec = self.server.accounting.routes.recordOf(route) orelse return 0;
        return rec.shares[@backingInt(res)];
    }

    pub fn routeUnderflows(self: *Rig) u64 {
        return self.server.accounting.routes.underflows.load(.acquire);
    }
};
