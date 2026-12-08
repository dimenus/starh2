const std = @import("std");
const builtin = @import("builtin");

comptime {
    const min = "0.17.0";
    const ver = builtin.zig_version;
    if (ver.major != 0 or ver.minor != 17) {
        @compileError("starh2 requires Zig " ++ min ++ ", found a different minor");
    }
}

/// zio's scheduling discipline. The tags equal zio's `Scheduling`
/// (`src/options.zig`); zio does not let build.zig import that type.
///
/// zio fixes this at compile time, so `-Dzio-scheduling` is the A/B lever: an
/// A/B builds two binaries. The value goes explicitly to EVERY
/// `b.dependency("zio", ...)`, because the build option, not a root
/// `zio_options` declaration, also reaches test binaries, whose root module
/// is the test runner. starh2 code reads the same value as
/// `build_options.zio_scheduling`, so it can choose a spawn placement at
/// comptime. A consumer's own zio dependency must pass the same value, or the
/// build holds two zio modules and fails to compile.
const ZioScheduling = enum { single_executor, pinned, work_stealing };

/// Validity mutants of the DST gates: the connection harness (`dst-conn`)
/// and the HTTP/1.1 TLS transport witness (`dst-transport`). Every module but
/// those gates' mutant arms is built with `.none`, and each mutant site in
/// `src/` is `if (comptime ... == .<mutant>)`, so no other build contains a
/// mutant. Each tag is read in the file that carries it.
const DstMutant = enum {
    none,
    /// `h1.zig` `H1Tls.init`: the TLS pump gets no `ack_apply` sink, so its
    /// failure completions go to a channel nothing reads (the first step-7
    /// routing). Only `dst-transport`'s mutant arm.
    no_h1_ack_sink,
    /// `ticket_table.zig` `wait`: the terminal cause is checked before the
    /// completed-ok result (the pre-t-537 order).
    ticket_cause_first,
    /// `wire_pump.zig` `SocketWriter.drain`: a short write is reported as if
    /// the socket took every byte, so the unsent tail is lost.
    short_write_drop,
};

const brotli_common_sources = [_][]const u8{
    "common/constants.c",
    "common/context.c",
    "common/dictionary.c",
    "common/platform.c",
    "common/shared_dictionary.c",
    "common/transform.c",
};

const brotli_enc_sources = [_][]const u8{
    "enc/backward_references.c",
    "enc/backward_references_hq.c",
    "enc/bit_cost.c",
    "enc/block_splitter.c",
    "enc/brotli_bit_stream.c",
    "enc/cluster.c",
    "enc/command.c",
    "enc/compound_dictionary.c",
    "enc/compress_fragment.c",
    "enc/compress_fragment_two_pass.c",
    "enc/dictionary_hash.c",
    "enc/encode.c",
    "enc/encoder_dict.c",
    "enc/entropy_encode.c",
    "enc/fast_log.c",
    "enc/histogram.c",
    "enc/literal_cost.c",
    "enc/memory.c",
    "enc/metablock.c",
    "enc/static_dict.c",
    "enc/utf8_util.c",
};

const brotli_dec_sources = [_][]const u8{
    "dec/bit_reader.c",
    "dec/decode.c",
    "dec/huffman.c",
    "dec/state.c",
};

fn brotliFlags(target: std.Build.ResolvedTarget) []const []const u8 {
    // BROTLI_ENCODER_CLEANUP_ON_OOM: without it, enc/memory.h defaults to
    // BROTLI_ENCODER_EXIT_ON_OOM and the first null custom-alloc calls exit(1),
    // taking the whole server with it. With CLEANUP, CompressStream returns
    // BROTLI_FALSE and our Zig error paths (identity pre-commit / RST post-commit)
    // engage.
    return switch (target.result.os.tag) {
        .macos => &[_][]const u8{ "-std=c99", "-O2", "-DOS_MACOSX", "-DBROTLI_ENCODER_CLEANUP_ON_OOM" },
        .linux => &[_][]const u8{ "-std=c99", "-O2", "-DOS_LINUX", "-DBROTLI_ENCODER_CLEANUP_ON_OOM" },
        else => &[_][]const u8{ "-std=c99", "-O2", "-DBROTLI_ENCODER_CLEANUP_ON_OOM" },
    };
}

/// Brotli is linked as a static library rather than `addCSourceFiles` on the
/// starh2 module. Fuzz rebuilds (`-ffuzz`) instrument every C source on the
/// module and then fail to resolve `___sanitizer_cov_*` from libbrotli's
/// object files; a prebuilt static lib is not re-instrumented.
fn brotliEncLib(
    b: *std.Build,
    brotli: *std.Build.Dependency,
    target: std.Build.ResolvedTarget,
    optimize: std.builtin.OptimizeMode,
    name: []const u8,
) *std.Build.Step.Compile {
    const mod = b.createModule(.{
        .target = target,
        .optimize = optimize,
        .link_libc = true,
    });
    mod.addIncludePath(brotli.path("c/include"));
    mod.addCSourceFiles(.{
        .root = brotli.path("c"),
        .files = &(brotli_common_sources ++ brotli_enc_sources),
        .flags = brotliFlags(target),
    });
    return b.addLibrary(.{
        .name = name,
        .linkage = .static,
        .root_module = mod,
    });
}

fn brotliDecLib(
    b: *std.Build,
    brotli: *std.Build.Dependency,
    target: std.Build.ResolvedTarget,
    optimize: std.builtin.OptimizeMode,
    name: []const u8,
) *std.Build.Step.Compile {
    const mod = b.createModule(.{
        .target = target,
        .optimize = optimize,
        .link_libc = true,
    });
    mod.addIncludePath(brotli.path("c/include"));
    mod.addCSourceFiles(.{
        .root = brotli.path("c"),
        .files = &brotli_dec_sources,
        .flags = brotliFlags(target),
    });
    return b.addLibrary(.{
        .name = name,
        .linkage = .static,
        .root_module = mod,
    });
}

/// `src/http/brotli.zig` imports the brotli headers as `brotli_c`. Zig 0.17
/// removed `@cImport`, so the headers go through a translate-c step here, for
/// the module's own target and mode. Both headers are translated even where
/// only the encoder links: an unreferenced decoder extern costs nothing.
fn linkBrotliEnc(mod: *std.Build.Module, brotli: *std.Build.Dependency, lib: *std.Build.Step.Compile) void {
    const b = mod.owner;
    const header = b.addWriteFiles().add("brotli_c.h",
        \\#include <brotli/encode.h>
        \\#include <brotli/decode.h>
        \\
    );
    const tc = b.addTranslateC(.{
        .root_source_file = header,
        .target = mod.resolved_target.?,
        .optimize = mod.optimize.?,
    });
    tc.addIncludePath(brotli.path("c/include"));
    mod.addImport("brotli_c", tc.createModule());
    mod.addIncludePath(brotli.path("c/include"));
    mod.link_libc = true;
    mod.linkLibrary(lib);
}

fn linkBrotliDec(mod: *std.Build.Module, brotli: *std.Build.Dependency, lib: *std.Build.Step.Compile) void {
    mod.addIncludePath(brotli.path("c/include"));
    mod.link_libc = true;
    mod.linkLibrary(lib);
}

/// One test binary: `tests/<file>.zig`, built as the test binary `<file>`.
/// Every one imports the same modules (`test_imports` in `build`) and runs
/// with the repository root as its working directory, because several read
/// testdata/cert.pem and key.pem by a relative path.
const TestBinary = struct {
    file: []const u8,
    /// The named step that runs it besides `test`. Several rows share
    /// `test-placement`.
    step: ?[]const u8 = null,
    /// Run by `test`, and so by `ci`. A row that is not is run only by its
    /// own step; `ci` runs `test-placement` itself and only compiles
    /// `test-unix-stall`.
    in_test: bool = true,
    /// Built against the starh2 with the test hooks on in every optimize
    /// mode. A test that reads them does not compile without them, so it
    /// cannot skip.
    observe: bool = false,
    /// Links the brotli decoder, to round-trip what the server encodes.
    brotli_dec: bool = false,
    /// Reads fixture files the build does not track, so it runs every time.
    always_run: bool = false,
};

const test_binaries = [_]TestBinary{
    .{ .file = "h1_battery", .step = "test-h1-battery", .always_run = true },
    .{ .file = "limits" },
    .{ .file = "compression", .step = "test-compression", .brotli_dec = true },
    .{ .file = "lifecycle", .step = "test-lifecycle" },
    .{ .file = "backend_parity", .step = "test-backend-parity" },
    // `test` runs it, and `ci` runs it again through test-exact: one run
    // step, so the build runs it once.
    .{ .file = "live_exact", .step = "test-exact" },
    .{ .file = "deadlines", .step = "test-deadlines" },
    .{ .file = "placement", .step = "test-placement" },
    // Only test-placement runs these three, and `ci` runs test-placement.
    .{ .file = "balance", .step = "test-placement", .in_test = false },
    .{ .file = "drain", .step = "test-placement", .in_test = false },
    .{ .file = "tls_backpressure", .step = "test-placement", .in_test = false },
    .{ .file = "handshake", .step = "test-handshake" },
    .{ .file = "tls_preface", .step = "test-tls-preface" },
    .{ .file = "goaway_delivery", .step = "test-goaway-delivery" },
    .{ .file = "ack_channel", .step = "test-ack-channel" },
    .{ .file = "slot_reuse", .step = "test-slot-reuse" },
    .{ .file = "outbound_memory", .step = "test-outbound-memory" },
    .{ .file = "outbound_budget", .step = "test-outbound-budget" },
    .{ .file = "t3567_tls_barriers", .step = "test-t3567" },
    .{ .file = "tls_decrypt_error", .step = "test-tls-decrypt-error" },
    .{ .file = "t3562_terminal_bound", .step = "test-t3562" },
    // Not in `test`: it measures whether a Unix stream socket holds a server
    // stall (the transport seam's step 1), on each system.
    .{ .file = "unix_stall_probe", .step = "test-unix-stall", .in_test = false },
    .{ .file = "request_memory", .step = "test-request-memory" },
    .{ .file = "admission", .step = "test-admission" },
    .{ .file = "hardening", .step = "test-hardening" },
    .{ .file = "accounts", .step = "test-accounts" },
    .{ .file = "shares", .step = "test-shares" },
    .{ .file = "idle_pressure", .step = "test-idle-pressure" },
    .{ .file = "stats", .step = "test-stats" },
    // It reads the watchdog's own counters, which are test hooks.
    .{ .file = "watchdog", .step = "test-watchdog", .observe = true },
    .{ .file = "protocol_work", .step = "test-protocol-work" },
    .{ .file = "h1_linger", .step = "test-h1-linger" },
    .{ .file = "iowq_bound", .step = "test-iowq-bound" },
    .{ .file = "routes", .step = "test-routes" },
    .{ .file = "shutdown", .step = "test-shutdown" },
};

/// The steps `test_binaries` and the child cases name: name, description.
const test_steps = [_]struct { []const u8, []const u8 }{
    .{ "test-h1-battery", "Run HTTP/1.1 edge-channel battery" },
    .{ "test-compression", "Run compression gates only" },
    .{ "test-lifecycle", "Run lifecycle gates only" },
    .{ "test-backend-parity", "Run std.Io backend parity and wakeup gates" },
    .{ "test-exact", "Run live_exact gates only" },
    .{ "test-deadlines", "Run actor-deadline heap gates" },
    .{ "test-placement", "Run spawn placement and connection balancer gates (meaningful under -Dzio-scheduling=pinned)" },
    .{ "test-handshake", "Run the TLS handshake timeout gate" },
    .{ "test-tls-preface", "Run the TLS server-preface-first gates" },
    .{ "test-goaway-delivery", "Run the GOAWAY delivery gates (connection error and graceful shutdown)" },
    .{ "test-ack-channel", "Run the h2c write-ack channel bound gate (t-3561)" },
    .{ "test-slot-reuse", "Run the connection slot gates (reuse, ordering, boot allocator calls, dirty slots, shutdown)" },
    .{ "test-outbound-memory", "Run the outbound memory gates (write-pool backpressure, header blocks cut into CONTINUATION frames)" },
    .{ "test-outbound-budget", "Run the connection outbound budget gates (a full budget parks a writer in arrival order; the server cap refuses; an inline job waits)" },
    .{ "test-t3567", "Run the t-3567 gate: bare flush barriers against a held writer wait for room on h2c and TLS" },
    .{ "test-tls-decrypt-error", "Run the t-3807 gate: a record that fails to decrypt while the TLS pump holds a chunk, on h2 and HTTP/1.1" },
    .{ "test-t3562", "Run the t-3562 gate: terminal frames have one derived bound, and a flood past it ends with GOAWAY(ENHANCE_YOUR_CALM)" },
    .{ "test-unix-stall", "Measure whether a Unix stream socket holds a server stall (h2c and TLS, quiet and with client writes)" },
    .{ "test-request-memory", "Run the request memory gates (caps and their statuses, a header block decoded without memory, blocks coming home)" },
    .{ "test-admission", "Run the accept-loop admission gates (wait, do not refuse)" },
    .{ "test-hardening", "Run the t-3759 attack gates (missing deadlines, accept errors, the descriptor boot check)" },
    .{ "test-accounts", "Run the t-3759 step 3 gates (client accounts, client identity, PROXY v2, conservation soak)" },
    .{ "test-shares", "Run the t-3759 step 4 gates (one attack per share-table row, the aggregate, the NAT case)" },
    .{ "test-idle-pressure", "Run the t-3759 step 8 gates (idle limit under connection pressure: h2c, TLS h2; HTTP/1.1's wait for the next request on h1c and TLS)" },
    .{ "test-stats", "Run the t-3759 step 9b gate (Server.stats(): the stream, task-handler and connection bound counters, and the client and route share refusals)" },
    .{ "test-watchdog", "Run the t-3760 executor watchdog gate (a spinning handler is reported once with its route; a yielding handler and an idle server are not)" },
    .{ "test-protocol-work", "Run the t-3759 step 6 gates (bodyless DATA floods, the 1-byte flood, a browser-like load, padding, parked leases released on RST, the parked wait limit, RST_STREAM NO_ERROR after an early response)" },
    .{ "test-h1-linger", "Run the HTTP/1.1 lingering-close gates (t-3883): no RST over a refused body, the idle and total bounds, no linger without unread input" },
    .{ "test-iowq-bound", "Run the io-wq bound gate (t-3887, Linux io_uring): half-closed TLS HTTP/2 clients that never read hold no kernel thread past the bound" },
    .{ "test-routes", "Run the t-3759 step 5 gates (route shares under pressure: the broken route, the hot route at idle, bytes, compression, boot)" },
    .{ "test-shutdown", "Run the shutdown contract gates (serve waits for handlers and reports them; deinit and accounting checks)" },
};

/// One run of a child-process test executable: the executable gets `case`
/// as its only argument, and the run passes when every `stderr` string is
/// in what it printed and its end matches `exit`. These are the cases a test
/// process cannot survive (a panic on purpose, an abort, a leaked server).
const ChildCase = struct {
    case: []const u8,
    stderr: []const []const u8,
    exit: enum {
        /// The case panics on purpose; only what it printed is checked.
        unchecked,
        zero,
        /// The child must die of SIGABRT.
        abort,
    },
    /// A gate besides the executable's own step that runs this case.
    also: ?[]const u8 = null,
};

/// tests/teardown_traps.zig, run by test-lifecycle.
const teardown_trap_cases = [_]ChildCase{
    .{ .case = "double-finalize", .stderr = &.{"handler slot finalized 2 times"}, .exit = .unchecked },
    .{ .case = "sweep-lock", .stderr = &.{"session lock acquired during shutdownHandlers"}, .exit = .unchecked },
    .{ .case = "sweep-lock-session", .stderr = &.{"session lock acquired during shutdownHandlers"}, .exit = .unchecked },
    .{ .case = "unlocked-sweep", .stderr = &.{"session lock not held at wakeHandlerWaiters"}, .exit = .unchecked },
    .{ .case = "conservation", .stderr = &.{"slot conservation: claimed=1 finalized=0 rolled_back=0"}, .exit = .unchecked },
    .{ .case = "deinit-live", .stderr = &.{"deinit with live_handlers=1"}, .exit = .unchecked },
    .{ .case = "error-path-freeze", .stderr = &.{"error-path freeze ok"}, .exit = .zero },
    .{ .case = "r158-parked", .stderr = &.{ "r158 parked enroll ok", "reaper-stuck absent" }, .exit = .zero },
};

/// Orphans made during the drain: their held count prints while `serve`
/// still waits, from the flush ticker that lives through the drain. The
/// check is the total the child saw logged, not one split of it between
/// lines, which timing can change. The split case forces a second line and
/// still totals three.
const orphan_drain_stderr: []const []const u8 = &.{
    "handler of GET /orphan still running ",
    "child: orphan drain orphans=3 orphaned ",
    "serve returned=false",
    "child: orphan reports: 3 of 3 orphans reported; held counts printed by a flush while serve waited: true",
};

/// tests/shutdown_child.zig, run by test-shutdown.
const shutdown_child_cases = [_]ChildCase{
    .{ .case = "stuck", .exit = .zero, .stderr = &.{
        "shutdown report 1: after",
        "every connection has asked its handlers to cancel, 1 task handlers in all; still running: 1 (",
        "per task route: GET /stuck 1",
        "shutdown report 2: 1 task handlers",
        "shutdown report 4: still waiting",
        "child: serve still waiting for the stuck handler",
    } },
    .{ .case = "deinit-live", .exit = .zero, .stderr = &.{
        "Server.deinit: task handlers (task_handlers) is 1, expected 0",
        "freeing nothing, leaking the server",
        "child: deinit returned with 1 task handlers live",
        "child: request memory still live after deinit",
    } },
    .{ .case = "deinit-idle", .exit = .zero, .stderr = &.{
        "Server.deinit: serve has not returned",
        "freeing nothing, leaking the server",
        "child: served a request after deinit",
    } },
    .{ .case = "underflow", .exit = .zero, .stderr = &.{
        "accounting underflow: a release of 1 from active_streams found 0",
        "accounting underflow: a release of 7 from outbound_bytes found 0",
        "child: active_streams=0 outbound_bytes=0 underflows=2",
    } },
    .{ .case = "accounts-underflow", .exit = .zero, .also = "test-accounts", .stderr = &.{
        "client account underflow: a release of 1 from streams found 0; refused, count kept (1 refused so far)",
        "client account: a reference to record 0 generation 0 found generation 1; skipped (1 so far)",
        "client account: a reference to record 0 generation 0 found generation 1; skipped (3 so far)",
        "child: accounts underflows=1 stale=3 removals=1 full_after_two=true b.streams=1 b.holders=1",
    } },
    .{ .case = "accounts-release-race", .exit = .zero, .also = "test-accounts", .stderr = &.{
        "child: release race same_record=true after_locked=1 b.live=true b.holders=2 stale=3 underflows=0 removals=1",
    } },
    .{ .case = "accounts-quarantine", .exit = .zero, .also = "test-accounts", .stderr = &.{
        "with connections = 1, streams = 1; record quarantined",
        "child: quarantine live=0 quarantined=1 removals=1",
    } },
    .{ .case = "proxy-trusted-range", .exit = .zero, .also = "test-accounts", .stderr = &.{
        "endpoint 0: the trusted PROXY source range ::/0 holds every IPv4-mapped address (::ffff:0:0/96) without being one of them",
        "list the IPv4 range (for example 192.0.2.0/24) or the mapped range (::ffff:192.0.2.0/120) explicitly",
        "child: trusted range ::/0 ProxyTrustedRangeHoldsIpv4",
    } },
    .{ .case = "accounts-charge-race", .exit = .zero, .also = "test-accounts", .stderr = &.{
        "child: charge race same_record=true b.streams=0 b.request_bytes=10 stale=2 underflows=0",
    } },
    .{ .case = "accounts-generation-wrap", .exit = .zero, .also = "test-accounts", .stderr = &.{
        "client table: record 0 retired: its generation would wrap",
        "child: generation wrap cycles=2 b.acquired=false b.live=false stale=1 insert_failures=2",
    } },
    .{ .case = "route-share-boot", .exit = .zero, .also = "test-routes", .stderr = &.{
        "route GET /1: its task_handlers share 456 is below a client's share 512: one client may hold more of it than this route",
        "route GET /9: its compression share 15 is below a client's share 16",
        "route POST /upload: its request_bytes share 268435457 is above the server's limit 268435456",
        "route GET /off: its compression share is 0: the route would be refused everything under pressure",
        "child: route share boot nine=456 over=RouteShareAboveServerLimit zero=RouteShareZero",
    } },
    .{ .case = "route-underflow", .exit = .zero, .also = "test-routes", .stderr = &.{
        "route account underflow: a release of 1 from task_handlers of GET /r found 0; refused, count kept (1 refused so far)",
        "route account underflow: a release of 2 from compression of GET /r found 0; refused, count kept (2 refused so far)",
        "route accounts: 2 refused releases over the server's life",
        "child: route underflow task_handlers=0 compression=0 underflows=2 clean=false",
    } },
    .{ .case = "route-table-mismatch", .exit = .abort, .also = "test-routes", .stderr = &.{
        "child: route table built from its list: true, from the other: false",
        "route accounts: a route of a list of 2 routes, but the table was built from another list of 2",
    } },
    .{ .case = "route-table-not-task", .exit = .abort, .also = "test-routes", .stderr = &.{
        "child: route 0 is record 0",
        "route accounts: route 1 of 2 is not a task route",
    } },
    // The rate-limited lines' last burst reaches output: from the
    // once-a-second flush while the server runs, and from `serve`'s last
    // flush at shutdown. The orphan line names its route and the counts.
    .{ .case = "refusal-tail", .exit = .zero, .also = "test-stats", .stderr = &.{
        "over its share under pressure), endpoint 0 (h1c) client_identity=.peer (0 more since the last report)",
        "refused clients (share or start rate): 1 more since the last report",
        "child: refusal tail refusals=2, server still running",
    } },
    .{ .case = "refusal-tail-shutdown", .exit = .zero, .also = "test-stats", .stderr = &.{
        "refused clients (share or start rate): 1 more since the last report",
        "child: refusal tail at shutdown refusals=2",
    } },
    .{ .case = "orphan-line", .exit = .zero, .also = "test-stats", .stderr = &.{
        "handler of GET /orphan still running ",
        " ms after dispatch when its connection ended; orphans now: 1 on this route, 1 on the server (0 more since the last report)",
        "handlers orphaned: 2 more since the last report",
        "child: orphan line orphans=3 GET /orphan=3 oldest_ms>=3000=true",
    } },
    .{ .case = "orphan-drain", .exit = .zero, .also = "test-stats", .stderr = orphan_drain_stderr },
    .{ .case = "orphan-drain-split", .exit = .zero, .also = "test-stats", .stderr = orphan_drain_stderr },
    // A full orphan registry: one pass, a counted miss, an error line.
    .{ .case = "orphan-slot-miss", .exit = .zero, .also = "test-stats", .stderr = &.{
        "orphan registry: no free slot of 1 for an orphan of no task route (HTTP/2 404 or 405); its age is left out of the oldest orphan's age (1 misses so far)",
        "child: orphan slot miss first_slot=0 second_slot=null misses=1 orphaned=2 oldest_start=100",
    } },
};

/// A step that `test_steps` declares; a name it does not is a typo here.
fn namedStep(b: *std.Build, name: []const u8) *std.Build.Step {
    const top = b.top_level_steps.get(name) orelse std.debug.panic("build.zig names step {s}, which test_steps does not declare", .{name});
    return &top.step;
}

/// Runs each case of `cases` on `exe`, from `own` and from `test`.
fn addChildCases(b: *std.Build, exe: *std.Build.Step.Compile, own: []const u8, test_step: *std.Build.Step, cases: []const ChildCase) void {
    for (cases) |c| {
        const run = b.addRunArtifact(exe);
        run.addArg(c.case);
        for (c.stderr) |s| run.addCheck(.{ .expect_stderr_match = s });
        switch (c.exit) {
            .unchecked => {},
            .zero => run.expectExitCode(0),
            .abort => run.addCheck(.{ .expect_term = .{ .signal = .ABRT } }),
        }
        run.has_side_effects = true;
        namedStep(b, own).dependOn(&run.step);
        if (c.also) |name| namedStep(b, name).dependOn(&run.step);
        test_step.dependOn(&run.step);
    }
}

fn attachStarh2Options(b: *std.Build, mod: *std.Build.Module, observe: bool, zio_scheduling: ZioScheduling, dst_mutant: DstMutant) void {
    const opts = b.addOptions();
    opts.addOption(bool, "observe", observe);
    opts.addOption(ZioScheduling, "zio_scheduling", zio_scheduling);
    opts.addOption(DstMutant, "dst_mutant", dst_mutant);
    mod.addOptions("build_options", opts);
}

pub fn build(b: *std.Build) void {
    const target = b.standardTargetOptions(.{});
    const optimize = b.standardOptimizeOption(.{});
    const observe = b.option(
        bool,
        "observe",
        "Keep test-only hot counters in non-Debug artifacts (A/B the counter tax)",
    ) orelse false;
    // Default work_stealing: measured faster and without the bimodal oneshot
    // bands of pinned placement on nachos (27ff454, t-853).
    const zio_scheduling = b.option(
        ZioScheduling,
        "zio-scheduling",
        "zio scheduling discipline: work_stealing (default), pinned or single_executor",
    ) orelse .work_stealing;
    // Gate builds are Debug; ReleaseFast benches compile the counters out unless
    // `-Dobserve=true`. Do not read `builtin.mode` inside connection.zig — an
    // imported module's mode is not the test artifact's mode.
    const observe_hot = observe or (optimize == .debug);

    const zio_dep = b.dependency("zio", .{
        .target = target,
        .optimize = optimize,
        .scheduling = zio_scheduling,
    });
    // Lazy: the core `starh2` module does not use the Datastar SDK, so a
    // consumer of an HTTP/2 server must not be made to fetch and compile a
    // hypermedia SDK. Only the examples ask for it: `starh2.datastar` reads
    // signals with form decoding and std.json, and needs no SDK.
    const datastar_dep = b.lazyDependency("datastar", .{
        .target = target,
        .optimize = optimize,
    });
    const tls_mod = b.dependency("tls", .{ .target = target, .optimize = optimize }).module("tls");
    const brotli_dep = b.dependency("brotli", .{
        .target = target,
        .optimize = optimize,
    });

    const starh2_mod = b.addModule("starh2", .{
        .root_source_file = b.path("src/root.zig"),
        .target = target,
        .optimize = optimize,
        .link_libc = true,
        .imports = &.{
            .{ .name = "tls", .module = tls_mod },
            // src/edge/tls.zig is a zio.CompletionQueue driver; the core
            // module carries the zio dependency openly (t-878).
            .{ .name = "zio", .module = zio_dep.module("zio") },
        },
    });
    attachStarh2Options(b, starh2_mod, observe_hot, zio_scheduling, .none);
    // Encoder only on the production module (static lib — see brotliEncLib).
    // Decoder is linked only into test artifacts that round-trip.
    const brotli_enc = brotliEncLib(b, brotli_dep, target, optimize, "brotli_enc");
    const brotli_dec = brotliDecLib(b, brotli_dep, target, optimize, "brotli_dec");
    linkBrotliEnc(starh2_mod, brotli_dep, brotli_enc);
    // Exported for dependents that need h2 client wire bytes (std.http.Client is h1-only).
    const h2_client_mod = b.addModule("starh2_h2_client", .{
        .root_source_file = b.path("src/h2_client.zig"),
        .target = target,
        .optimize = optimize,
        .imports = &.{
            .{ .name = "starh2", .module = starh2_mod },
        },
    });

    // A run of only some tests: `./zb build test-hardening -Dtest-filter=tail`
    // (the 0.17 test runner takes no filter at run time). Every test binary
    // takes it, so every test-* step does. `test` and `ci` refuse it (see
    // `test_step`).
    const test_filter = b.option([]const u8, "test-filter", "test-* steps: only the tests whose name contains this");
    const test_filters: []const []const u8 = if (test_filter) |f| &.{f} else &.{};

    // Separate root module so decoder C sources stay off the production starh2_mod.
    // `addTest(.{ .root_module = starh2_mod })` plus addBrotliDec would mutate
    // the shared module and double-link decoder into every test that also calls
    // addBrotliDec (compression tests).
    const lib_test_mod = b.createModule(.{
        .root_source_file = b.path("src/root.zig"),
        .target = target,
        .optimize = optimize,
        .link_libc = true,
        .imports = &.{
            .{ .name = "tls", .module = tls_mod },
            .{ .name = "zio", .module = zio_dep.module("zio") },
        },
    });
    attachStarh2Options(b, lib_test_mod, true, zio_scheduling, .none);
    linkBrotliEnc(lib_test_mod, brotli_dep, brotli_enc);
    linkBrotliDec(lib_test_mod, brotli_dep, brotli_dec);
    const lib_tests = b.addTest(.{
        .filters = test_filters,
        .root_module = lib_test_mod,
    });
    const run_lib_tests = b.addRunArtifact(lib_tests);
    const unit_step = b.step("test-unit", "Run the library's own unit tests (the tests in src/, through src/root.zig)");
    unit_step.dependOn(&run_lib_tests.step);

    const test_step = b.step("test", "Run unit and integration tests");
    // `-Dtest-filter` narrows every test binary, and `test` (so `ci` too)
    // runs those same binaries: a filtered `ci` would report green on a few
    // tests. So the filter fails these steps, loudly.
    if (test_filter != null) test_step.dependOn(&b.addFail("-Dtest-filter is only for the single test-* steps; test and ci always run every test").step);
    test_step.dependOn(&run_lib_tests.step);

    const test_imports: []const std.Build.Module.Import = &.{
        .{ .name = "starh2", .module = starh2_mod },
        .{ .name = "starh2_h2_client", .module = h2_client_mod },
        .{ .name = "zio", .module = zio_dep.module("zio") },
        .{ .name = "tls", .module = tls_mod },
    };
    // A starh2 with the test hooks on in every optimize mode (as
    // `lib_test_mod`), and an h2 client module over that same starh2, so a
    // binary that takes it holds one starh2.
    const observe_starh2_mod = b.createModule(.{
        .root_source_file = b.path("src/root.zig"),
        .target = target,
        .optimize = optimize,
        .link_libc = true,
        .imports = &.{
            .{ .name = "tls", .module = tls_mod },
            .{ .name = "zio", .module = zio_dep.module("zio") },
        },
    });
    attachStarh2Options(b, observe_starh2_mod, true, zio_scheduling, .none);
    linkBrotliEnc(observe_starh2_mod, brotli_dep, brotli_enc);
    const observe_h2_client_mod = b.createModule(.{
        .root_source_file = b.path("src/h2_client.zig"),
        .target = target,
        .optimize = optimize,
        .imports = &.{.{ .name = "starh2", .module = observe_starh2_mod }},
    });
    const observe_imports: []const std.Build.Module.Import = &.{
        .{ .name = "starh2", .module = observe_starh2_mod },
        .{ .name = "starh2_h2_client", .module = observe_h2_client_mod },
        .{ .name = "zio", .module = zio_dep.module("zio") },
        .{ .name = "tls", .module = tls_mod },
    };

    for (test_steps) |s| _ = b.step(s[0], s[1]);
    for (test_binaries) |t| {
        const bin = b.addTest(.{
            .name = t.file,
            .filters = test_filters,
            .root_module = b.createModule(.{
                .root_source_file = b.path(b.fmt("tests/{s}.zig", .{t.file})),
                .target = target,
                .optimize = optimize,
                .imports = if (t.observe) observe_imports else test_imports,
            }),
        });
        if (t.brotli_dec) linkBrotliDec(bin.root_module, brotli_dep, brotli_dec);
        const run = b.addRunArtifact(bin);
        run.setCwd(b.path("."));
        run.has_side_effects = t.always_run;
        if (t.step) |name| namedStep(b, name).dependOn(&run.step);
        if (t.in_test) test_step.dependOn(&run.step);
    }
    inline for (.{
        .{ "teardown-traps", "tests/teardown_traps.zig", "test-lifecycle", &teardown_trap_cases },
        .{ "shutdown-child", "tests/shutdown_child.zig", "test-shutdown", &shutdown_child_cases },
    }) |child| {
        const exe = b.addExecutable(.{
            .name = child[0],
            .root_module = b.createModule(.{
                .root_source_file = b.path(child[1]),
                .target = target,
                .optimize = optimize,
                .imports = test_imports,
            }),
        });
        addChildCases(b, exe, child[2], test_step, child[3]);
    }

    // The HTTP/1.1 TLS transport witness (DST stage 1,
    // `tests/dst_tls_lifecycle.zig`). Two builds of the same source: the
    // control, and the mutant whose shared constructor leaves the ack sink
    // out (`h1.mutant_no_ack_sink`). Each has its own starh2 module, observe
    // on in every optimize mode, because the witness drives the pump through
    // `Pump.test_io`. `tools/dst/transport.sh` requires the control to pass
    // its floors and the mutant to fail with `UnconsumedTlsAck`, the same
    // case and trace twice more from its printed replay command. Debug
    // always, dependencies included, whatever `-Doptimize` says: the slab
    // pool's double-release assert and the pump's own asserts are part of
    // the witness's oracle, and a ReleaseFast build drops them (the witness
    // refuses to compile without runtime safety).
    const dst_optimize: std.builtin.OptimizeMode = .debug;
    const dst_zio = b.dependency("zio", .{
        .target = target,
        .optimize = dst_optimize,
        .scheduling = zio_scheduling,
    }).module("zio");
    const dst_tls = b.dependency("tls", .{ .target = target, .optimize = dst_optimize }).module("tls");
    const dst_brotli_enc = brotliEncLib(b, brotli_dep, target, dst_optimize, "brotli_enc_dst");
    // The commit the witness's seeds and BUILD line name. It is read when the
    // build runs, not here: Zig caches this configure step, and git's answer
    // is not an input to that cache. tools/dst/identity.sh has the rules.
    const dst_identity_run = b.addSystemCommand(&.{ "sh", "tools/dst/identity.sh" });
    dst_identity_run.setCwd(b.path("."));
    dst_identity_run.has_side_effects = true;
    const dst_options_mod = b.createModule(.{
        .root_source_file = dst_identity_run.captureStdOut(.{ .basename = "dst_options.zig" }),
    });
    var dst_bins: [2]*std.Build.Step.Compile = undefined;
    for ([_]DstMutant{ .none, .no_h1_ack_sink }, 0..) |mutant, i| {
        const dst_starh2 = b.createModule(.{
            .root_source_file = b.path("src/root.zig"),
            .target = target,
            .optimize = dst_optimize,
            .link_libc = true,
            .imports = &.{
                .{ .name = "tls", .module = dst_tls },
                .{ .name = "zio", .module = dst_zio },
            },
        });
        attachStarh2Options(b, dst_starh2, true, zio_scheduling, mutant);
        linkBrotliEnc(dst_starh2, brotli_dep, dst_brotli_enc);
        dst_bins[i] = b.addExecutable(.{
            .name = if (mutant == .no_h1_ack_sink) "dst-transport-mutant" else "dst-transport-control",
            .root_module = b.createModule(.{
                .root_source_file = b.path("tests/dst_tls_lifecycle.zig"),
                .target = target,
                .optimize = dst_optimize,
                .imports = &.{
                    .{ .name = "starh2", .module = dst_starh2 },
                    .{ .name = "zio", .module = dst_zio },
                    .{ .name = "dst_options", .module = dst_options_mod },
                },
            }),
        });
    }
    const dst_transport_run = b.addSystemCommand(&.{ "sh", "tools/dst/transport.sh" });
    dst_transport_run.addArtifactArg(dst_bins[0]);
    dst_transport_run.addArtifactArg(dst_bins[1]);
    dst_transport_run.setCwd(b.path("."));
    dst_transport_run.has_side_effects = true;
    dst_transport_run.stdio = .inherit;
    const dst_transport_step = b.step("dst-transport", "HTTP/1.1 TLS transport witness: the control passes every enumerated and seeded case; the mutant without h1AckSink fails UnconsumedTlsAck and replays identically twice");
    dst_transport_step.dependOn(&dst_transport_run.step);

    // Fuzz targets (selectable)
    inline for (.{ "frame", "hpack", "session" }) |name| {
        const fuzz_mod = b.createModule(.{
            .root_source_file = b.path("fuzz/" ++ name ++ ".zig"),
            .target = target,
            .optimize = optimize,
            // Zig 0.16.0's bundled fuzz runner passes builtin.StackTrace to
            // std.debug.StackTrace when error tracing is enabled.
            .error_tracing = false,
            .imports = &.{
                .{ .name = "starh2", .module = starh2_mod },
            },
        });
        const fuzz_tests = b.addTest(.{
            .root_module = fuzz_mod,
            .name = "fuzz-" ++ name,
        });
        const run_fuzz = b.addRunArtifact(fuzz_tests);
        const fuzz_step = b.step("fuzz-" ++ name, "Run " ++ name ++ " fuzz target");
        fuzz_step.dependOn(&run_fuzz.step);
        test_step.dependOn(&run_fuzz.step);
    }

    const examples = [_]struct { name: []const u8, path: []const u8 }{
        .{ .name = "example-hello", .path = "examples/hello.zig" },
        .{ .name = "example-datastar-sse", .path = "examples/datastar_sse.zig" },
        .{ .name = "starh2-conformance-server", .path = "examples/conformance_server.zig" },
        .{ .name = "starh2-bench-server", .path = "examples/bench_server.zig" },
    };
    // The TLS gate drives this binary, so keep a handle to it.
    var conformance_exe: ?*std.Build.Step.Compile = null;
    // The bench harness drives this one, and only at ReleaseFast.
    var bench_server_exe: ?*std.Build.Step.Compile = null;
    inline for (examples) |ex| {
        const exe_mod = b.createModule(.{
            .root_source_file = b.path(ex.path),
            .target = target,
            .optimize = optimize,
            .imports = &.{
                .{ .name = "starh2", .module = starh2_mod },
                .{ .name = "zio", .module = zio_dep.module("zio") },
            },
        });
        // Only the examples use the SDK itself, which is why it stays lazy.
        if (datastar_dep) |dep| exe_mod.addImport("datastar", dep.module("datastar"));
        const exe = b.addExecutable(.{
            .name = ex.name,
            .root_module = exe_mod,
        });
        b.installArtifact(exe);
        const build_step = b.step(ex.name, "Build " ++ ex.name);
        build_step.dependOn(&b.addInstallArtifact(exe, .{}).step);
        if (comptime std.mem.eql(u8, ex.name, "starh2-conformance-server")) {
            conformance_exe = exe;
        }
        if (comptime std.mem.eql(u8, ex.name, "starh2-bench-server")) {
            bench_server_exe = exe;
        }
    }

    // The bench server's core count lives beside it, not in the library;
    // its test runs in `test`.
    const physical_cpus_tests = b.addTest(.{
        .name = "physical_cpus",
        .root_module = b.createModule(.{
            .root_source_file = b.path("examples/physical_cpus.zig"),
            .target = target,
            .optimize = optimize,
            .link_libc = true,
        }),
        .filters = test_filters,
    });
    test_step.dependOn(&b.addRunArtifact(physical_cpus_tests).step);

    // Cross release targets — compile-only gates (see tools/README.md for Linux RUN).
    const release_queries = [_]struct { name: []const u8, query: std.Target.Query }{
        .{ .name = "x86_64-linux-musl", .query = .{ .cpu_arch = .x86_64, .os_tag = .linux, .abi = .musl } },
        .{ .name = "aarch64-linux-musl", .query = .{ .cpu_arch = .aarch64, .os_tag = .linux, .abi = .musl } },
        .{ .name = "aarch64-linux-gnu", .query = .{ .cpu_arch = .aarch64, .os_tag = .linux, .abi = .gnu } },
    };
    const release_step = b.step("release", "ReleaseSafe build of shipped binaries for every deploy target");
    inline for (release_queries) |rq| {
        const rt = b.resolveTargetQuery(rq.query);
        const zio_rt = b.dependency("zio", .{ .target = rt, .optimize = .safe, .scheduling = zio_scheduling });
        const datastar_rt = b.lazyDependency("datastar", .{ .target = rt, .optimize = .safe });
        const tls_rt = b.dependency("tls", .{ .target = rt, .optimize = .safe }).module("tls");
        const brotli_rt = b.dependency("brotli", .{ .target = rt, .optimize = .safe });
        const starh2_rt = b.createModule(.{
            .root_source_file = b.path("src/root.zig"),
            .target = rt,
            .optimize = .safe,
            .link_libc = true,
            .imports = &.{
                .{ .name = "tls", .module = tls_rt },
                .{ .name = "zio", .module = zio_rt.module("zio") },
            },
        });
        attachStarh2Options(b, starh2_rt, false, zio_scheduling, .none);
        const brotli_enc_rt = brotliEncLib(b, brotli_rt, rt, .safe, b.fmt("brotli_enc_{s}", .{rq.name}));
        linkBrotliEnc(starh2_rt, brotli_rt, brotli_enc_rt);
        inline for (examples) |ex| {
            const exe_mod = b.createModule(.{
                .root_source_file = b.path(ex.path),
                .target = rt,
                .optimize = .safe,
                .imports = &.{
                    .{ .name = "starh2", .module = starh2_rt },
                    .{ .name = "zio", .module = zio_rt.module("zio") },
                },
            });
            if (datastar_rt) |dep| exe_mod.addImport("datastar", dep.module("datastar"));
            const exe = b.addExecutable(.{
                .name = ex.name ++ "-" ++ rq.name,
                .root_module = exe_mod,
            });
            const install = b.addInstallArtifact(exe, .{});
            release_step.dependOn(&install.step);
        }
    }

    // Nested fuzz smokes so `./zb build ci` always drives a bounded continuous
    // fuzz without requiring the caller to remember --fuzz=.
    const fuzz_smoke_step = b.step("fuzz-smoke", "Bounded continuous fuzz for frame/hpack/session");
    inline for (.{ "frame", "hpack", "session" }) |name| {
        // Zig 0.16 Debug --fuzz writes a coverage header with pcs_len=0 on
        // this runner; ReleaseSafe actually instruments. The 1K cap is the
        // bound; the optimize flag is the one that makes the gate runnable.
        const cmd = b.addSystemCommand(&.{ b.graph.zig_exe, "build", "fuzz-" ++ name, "--fuzz=1K", "-Doptimize=safe" });
        // Forwarded so a `ci` run under one scheduling does not fuzz a
        // binary built with another.
        cmd.addArg(b.fmt("-Dzio-scheduling={s}", .{@tagName(zio_scheduling)}));
        cmd.setCwd(b.path("."));
        cmd.has_side_effects = true;
        fuzz_smoke_step.dependOn(&cmd.step);
    }

    // The TLS-edge gate. `zig build test` cannot reach the TLS paths at all —
    // no test binds a tls endpoint — so without this step a TLS regression
    // ships green. It drives the conformance server with real curl connections
    // because the oracle must share no code with the stack under test; see the
    // header of tools/tls_smoke.zig for the full reasoning.
    const tls_smoke_exe = b.addExecutable(.{
        .name = "tls-smoke",
        .root_module = b.createModule(.{
            .root_source_file = b.path("tools/tls_smoke.zig"),
            .target = target,
            .optimize = optimize,
            .imports = &.{.{ .name = "zio", .module = zio_dep.module("zio") }},
        }),
    });
    const tls_smoke_run = b.addRunArtifact(tls_smoke_exe);
    tls_smoke_run.addArg("--bin");
    tls_smoke_run.addFileArg(conformance_exe.?.getEmittedBin());
    // Relative to the repo root, so testdata/cert.pem resolves.
    tls_smoke_run.setCwd(b.path("."));
    tls_smoke_run.has_side_effects = true;
    tls_smoke_run.stdio = .inherit;
    const tls_smoke_step = b.step("tls-smoke", "TLS-edge gate: fresh curl connections against the conformance server");
    tls_smoke_step.dependOn(&tls_smoke_run.step);

    const h1_smoke_exe = b.addExecutable(.{
        .name = "h1-smoke",
        .root_module = b.createModule(.{
            .root_source_file = b.path("tools/h1_smoke.zig"),
            .target = target,
            .optimize = optimize,
            .imports = &.{.{ .name = "zio", .module = zio_dep.module("zio") }},
        }),
    });
    const h1_smoke_run = b.addRunArtifact(h1_smoke_exe);
    h1_smoke_run.addArg("--bin");
    h1_smoke_run.addFileArg(conformance_exe.?.getEmittedBin());
    h1_smoke_run.setCwd(b.path("."));
    h1_smoke_run.has_side_effects = true;
    h1_smoke_run.stdio = .inherit;
    const h1_smoke_step = b.step("h1-smoke", "HTTP/1.1 edge gate: curl against tls ALPN fallback and h1c");
    h1_smoke_step.dependOn(&h1_smoke_run.step);

    const h1_go_smoke_exe = b.addExecutable(.{
        .name = "h1-go-smoke",
        .root_module = b.createModule(.{
            .root_source_file = b.path("tools/h1_go_smoke.zig"),
            .target = target,
            .optimize = optimize,
            .imports = &.{.{ .name = "zio", .module = zio_dep.module("zio") }},
        }),
    });
    const h1_go_smoke_run = b.addRunArtifact(h1_go_smoke_exe);
    h1_go_smoke_run.addArg("--bin");
    h1_go_smoke_run.addFileArg(conformance_exe.?.getEmittedBin());
    h1_go_smoke_run.addArg("--go");
    h1_go_smoke_run.addFileArg(b.path("tools/h1_go_client.go"));
    h1_go_smoke_run.setCwd(b.path("."));
    h1_go_smoke_run.has_side_effects = true;
    h1_go_smoke_run.stdio = .inherit;
    const h1_go_smoke_step = b.step("h1-go-smoke", "HTTP/1.1 Go net/http oracle: keep-alive and 100-continue");
    h1_go_smoke_step.dependOn(&h1_go_smoke_run.step);

    // The README gate. `zig build test` compiles the examples, never the
    // README, so a snippet can name an API no consumer can reach and stay
    // green for months — which is exactly what happened to the Datastar
    // section between 23dd119 and 4be7eb9. This writes a package that declares
    // starh2 as a path dependency, wires it with the addImport lines copied
    // out of README.md, and compiles every marked block against it.
    const readme_doctest_exe = b.addExecutable(.{
        .name = "readme-doctest",
        .root_module = b.createModule(.{
            .root_source_file = b.path("tools/readme_doctest.zig"),
            .target = target,
            .optimize = optimize,
        }),
    });
    const readme_doctest_run = b.addRunArtifact(readme_doctest_exe);
    readme_doctest_run.addArgs(&.{ "--readme", "README.md" });
    readme_doctest_run.addArgs(&.{ "--out", ".zig-cache/readme-doctest" });
    // Relative path from the generated package back to this repo, for its path
    // dependency. It follows --out, so both live on this one line.
    readme_doctest_run.addArgs(&.{ "--repo-rel", "../.." });
    readme_doctest_run.addArgs(&.{ "--zig", b.graph.zig_exe });
    readme_doctest_run.setCwd(b.path("."));
    readme_doctest_run.has_side_effects = true;
    readme_doctest_run.stdio = .inherit;
    const readme_doctest_step = b.step("readme-doctest", "Compile every marked zig block in README.md as an external consumer");
    readme_doctest_step.dependOn(&readme_doctest_run.step);

    // One-shot throughput, against another implementation when one is given.
    // Deliberately NOT in `ci`: a throughput number on a shared machine is
    // noise, and a gate that fails on noise gets ignored. Run it on purpose.
    const bench_exe = b.addExecutable(.{
        .name = "bench",
        .root_module = b.createModule(.{
            .root_source_file = b.path("tools/bench.zig"),
            .target = target,
            .optimize = optimize,
        }),
    });
    const bench_run = b.addRunArtifact(bench_exe);
    bench_run.addArg("--server");
    bench_run.addFileArg(bench_server_exe.?.getEmittedBin());
    bench_run.addPassthruArgs();
    bench_run.setCwd(b.path("."));
    bench_run.has_side_effects = true;
    bench_run.stdio = .inherit;
    const bench_step = b.step("bench", "One-shot h2 throughput: starh2 tls vs h2c, plus --opponent <binary>");
    bench_step.dependOn(&bench_run.step);

    // Local pipeline costs without sockets, contention, or a client.
    // Its numbers are ReleaseFast-only and not a CI gate.
    const pipeline_bench_exe = b.addExecutable(.{
        .name = "pipeline-bench",
        .root_module = b.createModule(.{
            .root_source_file = b.path("tools/pipeline_bench.zig"),
            .target = target,
            .optimize = optimize,
            .link_libc = true,
            .imports = &.{
                .{ .name = "starh2", .module = starh2_mod },
                .{ .name = "zio", .module = zio_dep.module("zio") },
            },
        }),
    });
    b.installArtifact(pipeline_bench_exe);
    const pipeline_bench_run = b.addRunArtifact(pipeline_bench_exe);
    pipeline_bench_run.addPassthruArgs();
    pipeline_bench_run.setCwd(b.path("."));
    pipeline_bench_run.has_side_effects = true;
    pipeline_bench_run.stdio = .inherit;
    const pipeline_bench_step = b.step("bench-pipeline", "Isolated HPACK, frame parsing, and task lifecycle costs");
    pipeline_bench_step.dependOn(&pipeline_bench_run.step);
    // `ci` compiles the bench, but a bench that compiles can still fail at
    // setup. This run checks only that it exits 0; it reads no timing.
    const pipeline_bench_smoke = b.addRunArtifact(pipeline_bench_exe);
    pipeline_bench_smoke.addArgs(&.{ "-n", "1000", "--rounds", "3" });
    pipeline_bench_smoke.setCwd(b.path("."));
    pipeline_bench_smoke.has_side_effects = true;
    pipeline_bench_smoke.expectExitCode(0);
    // The report goes to stderr, and the build runner shows a checked run's
    // stderr under "failed command" even when the run passed.
    _ = pipeline_bench_smoke.captureStdErr(.{});
    const pipeline_bench_smoke_step = b.step("bench-pipeline-smoke", "Run pipeline-bench once at a tiny size and fail if it does not exit 0");
    pipeline_bench_smoke_step.dependOn(&pipeline_bench_smoke.step);

    // The std.Io gate. zio is the runtime; `std.Io` is the vtable it
    // implements, so `io: std.Io` is correct and is NOT what this bans. The
    // ban is on the std.Io CONCURRENCY abstractions, because each one differs
    // from the zio primitive underneath it in a way that has already cost a
    // defect: `Select.cancelDiscard` discarded bytes already off the socket
    // (t-1760); `Future.cancel` is request PLUS mandatory await, so a worker
    // blocks forever on a handler in an uncancelable wait, where zio's
    // `AnyTask.cancel` is setCanceled+wake and returns at once (t-1802); and
    // `Event.set` on an already-set event neither wakes nor re-synchronizes a
    // waiter that already returned, which makes a following plain field read
    // a data race (t-1802). Reach for zio, or ask before adding one.
    // tools/std-io-gate/gate.zig has the rules, and what a token scan cannot
    // see. It is built for the host, so a cross `-Dtarget` still runs it.
    const std_io_gate_exe = b.addExecutable(.{
        .name = "std-io-gate",
        .root_module = b.createModule(.{
            .root_source_file = b.path("tools/std-io-gate/gate.zig"),
            .target = b.graph.host,
            .optimize = .Debug,
        }),
    });
    const std_io_gate_run = b.addRunArtifact(std_io_gate_exe);
    // The build's own directories are not code, whatever `--cache-dir` and
    // `--prefix` named them, and the cache is written during the scan.
    std_io_gate_run.addArg("--skip");
    std_io_gate_run.addDirectoryArg(.cache_root);
    std_io_gate_run.addArg("--skip");
    std_io_gate_run.addDirectoryArg(.{ .relative = .{ .base = .global_cache } });
    std_io_gate_run.addArg("--skip");
    std_io_gate_run.addDirectoryArg(.{ .relative = .{ .base = .install_prefix } });
    // The fourneau bench arm is an opponent server, not starh2 code: it is
    // written in fourneau's own grain, which IS std.Io (its io_uring Evented,
    // a Threaded io to load the certificate, futexes and a fiber for the
    // broadcast ticker), built by its own Zig 0.17.1 and never linked into
    // starh2. Scanning it would ban the opponent's runtime, the way the Go,
    // C# and Rust arms are not scanned at all.
    std_io_gate_run.addArg("--skip");
    std_io_gate_run.addDirectoryArg(b.path("tools/sse_bench/fourneau"));
    std_io_gate_run.addArg(".");
    std_io_gate_run.setCwd(b.path("."));
    std_io_gate_run.has_side_effects = true;
    std_io_gate_run.stdio = .inherit;
    // The scanner's own tests: every hole it closes, planted, must be found.
    const std_io_gate_tests = b.addTest(.{
        .name = "std-io-gate-tests",
        .root_module = b.createModule(.{
            .root_source_file = b.path("tools/std-io-gate/gate.zig"),
            .target = b.graph.host,
            .optimize = .Debug,
        }),
    });
    const std_io_gate_tests_run = b.addRunArtifact(std_io_gate_tests);
    const std_io_gate_step = b.step("std-io-gate", "Fail on any std.Io concurrency use anywhere in the repo; zio owns concurrency here");
    std_io_gate_step.dependOn(&std_io_gate_tests_run.step);
    std_io_gate_step.dependOn(&std_io_gate_run.step);

    // The session_mu gate. A handler's release of `session_mu` is what wakes
    // the actor (`unlockSession` rings), so the mutex and the doorbell may be
    // touched only inside their wrappers. t-3594 has the reasoning.
    const session_mu_gate_run = b.addSystemCommand(&.{ "bash", "tools/session-mu-gate/gate.sh" });
    session_mu_gate_run.addArg(".");
    session_mu_gate_run.setCwd(b.path("."));
    session_mu_gate_run.has_side_effects = true;
    session_mu_gate_run.stdio = .inherit;
    const session_mu_gate_step = b.step("session-mu-gate", "Fail on any use of the session mutex outside lockSession/unlockSession, or a send on the actor bell outside ring");
    session_mu_gate_step.dependOn(&session_mu_gate_run.step);

    // The format gate. tools/fmt-gate/gate.sh has the file set and why it
    // comes from git. It gets the build's own zig, so it formats with the
    // pinned version, not whichever zig is first on PATH.
    const fmt_gate_run = b.addSystemCommand(&.{ "bash", "tools/fmt-gate/gate.sh", b.graph.zig_exe, "." });
    fmt_gate_run.setCwd(b.path("."));
    fmt_gate_run.has_side_effects = true;
    fmt_gate_run.stdio = .inherit;
    const fmt_gate_step = b.step("fmt-gate", "Fail on any .zig or .zon file of ours that is not in zig fmt form; prints each file that differs");
    fmt_gate_step.dependOn(&fmt_gate_run.step);

    // The zio pin gate: every build.zig.zon that pins zio (the root and
    // tools/zio-dst, its own package) pins the same url and hash.
    // tools/zio-pin-match/gate.sh has the rules.
    const zio_pin_match_run = b.addSystemCommand(&.{ "bash", "tools/zio-pin-match/gate.sh", "." });
    zio_pin_match_run.setCwd(b.path("."));
    zio_pin_match_run.has_side_effects = true;
    zio_pin_match_run.stdio = .inherit;
    const zio_pin_match_step = b.step("zio-pin-match", "Fail when a build.zig.zon pins a different zio url or hash from the root build.zig.zon; names both files and both values");
    zio_pin_match_step.dependOn(&zio_pin_match_run.step);

    // The zb check: ./zb runs exactly the pinned zig whatever zig is first
    // on PATH, and fails with the install command when mise lacks the pin.
    // tools/zb-check.sh has the cases.
    const zb_check_run = b.addSystemCommand(&.{ "bash", "tools/zb-check.sh" });
    zb_check_run.setCwd(b.path("."));
    zb_check_run.has_side_effects = true;
    zb_check_run.stdio = .inherit;
    const zb_check_step = b.step("zb-check", "Fail unless ./zb runs the pinned zig with another zig first on PATH, and refuses a missing or wrong-version zig");
    zb_check_step.dependOn(&zb_check_run.step);

    // The zio DST gate. tools/zio-dst is its own package: it builds the sim
    // line of zio (`zio_options.sim` declared in its root) and runs D1-D5
    // over the fixtures, then one build per validity mutant, each of which
    // must be FOUND by some seed and replay identically (a clean sweep
    // exits 1). It builds the sim zio three times (sim on, and once per
    // mutant), separately from the suite's own build of the same zio
    // commit. In `ci`.
    const dst_zio_step = b.step("dst-zio", "zio DST harness: D1-D5 over every fixture, and every validity mutant found (tools/zio-dst)");
    {
        const checks = b.addSystemCommand(&.{ b.graph.zig_exe, "build", "run", "--", "--d1", "--d2", "--d4", "--d5", "--all-fixtures" });
        checks.setCwd(b.path("tools/zio-dst"));
        checks.has_side_effects = true;
        checks.stdio = .inherit;
        dst_zio_step.dependOn(&checks.step);
        inline for (.{ "arm_timer_stale", "omit_timeout_recheck" }) |mutant| {
            const run = b.addSystemCommand(&.{ b.graph.zig_exe, "build", "run", "-Dsim-mutant=" ++ mutant, "--", "--arm-mutant" });
            run.setCwd(b.path("tools/zio-dst"));
            run.has_side_effects = true;
            run.stdio = .inherit;
            dst_zio_step.dependOn(&run.step);
        }
    }

    // The DST connection gate (tools/dst-conn). One real h2c `Connection`
    // and an in-sim HTTP/2 peer on a sim pipe, every interleaving chosen by
    // one seed. zio is a separate instance here: sim on, pinned scheduling
    // (the simulator does not model task migration). starh2 is built again
    // against it with the test hooks on (`observe`: the coverage marks), once
    // per validity mutant. Run arguments, not build options, carry the commit
    // seed, so a new commit does not rebuild the harness.
    const dst_conn_step = b.step("dst-conn", "DST: one h2c connection in the zio simulator; seeds to a budget, determinism, and every validity mutant caught (tools/dst-conn)");
    const dst_conn_install = b.step("dst-conn-install", "Install the dst-conn harness binaries (zig-out/bin/dst-conn*) to rerun seeds directly");
    {
        const zio_sim_dep = b.dependency("zio", .{
            .target = target,
            .optimize = optimize,
            .scheduling = .pinned,
            .sim = true,
        });
        const oracle_mod = b.createModule(.{
            .root_source_file = b.path("tests/h2_oracle.zig"),
            .target = target,
            .optimize = optimize,
        });
        var exit_code: u8 = 0;
        // No git (a `git archive` tree): the commit seed is skipped, and the
        // harness says so; the regression file and the fixed range still run.
        const commit: []const u8 = if (b.runAllowFail(&.{ "git", "rev-parse", "HEAD" }, &exit_code, .ignore)) |out|
            std.mem.trim(u8, out, " \n\r")
        else |_|
            "none";
        inline for (.{ DstMutant.none, DstMutant.ticket_cause_first, DstMutant.short_write_drop }) |mutant| {
            const starh2_dst = b.createModule(.{
                .root_source_file = b.path("src/root.zig"),
                .target = target,
                .optimize = optimize,
                .link_libc = true,
                .imports = &.{
                    .{ .name = "tls", .module = tls_mod },
                    .{ .name = "zio", .module = zio_sim_dep.module("zio") },
                },
            });
            attachStarh2Options(b, starh2_dst, true, .pinned, mutant);
            linkBrotliEnc(starh2_dst, brotli_dep, brotli_enc);
            const h2_client_dst = b.createModule(.{
                .root_source_file = b.path("src/h2_client.zig"),
                .target = target,
                .optimize = optimize,
                .imports = &.{.{ .name = "starh2", .module = starh2_dst }},
            });
            const harness_opts = b.addOptions();
            harness_opts.addOption([]const u8, "mutant", @tagName(mutant));
            const name = if (mutant == .none) "dst-conn" else "dst-conn-" ++ @tagName(mutant);
            const exe = b.addExecutable(.{
                .name = name,
                .root_module = b.createModule(.{
                    .root_source_file = b.path("tools/dst-conn/main.zig"),
                    .target = target,
                    .optimize = optimize,
                    .imports = &.{
                        .{ .name = "zio", .module = zio_sim_dep.module("zio") },
                        .{ .name = "starh2", .module = starh2_dst },
                        .{ .name = "h2_client", .module = h2_client_dst },
                        .{ .name = "h2_oracle", .module = oracle_mod },
                        .{ .name = "harness_options", .module = harness_opts.createModule() },
                    },
                }),
            });
            dst_conn_install.dependOn(&b.addInstallArtifact(exe, .{}).step);
            const run = b.addRunArtifact(exe);
            run.setCwd(b.path("."));
            run.has_side_effects = true;
            run.stdio = .inherit;
            if (mutant == .none) {
                // The second half of the budget preempts one non-blocking
                // channel operation in two (`zio.sim.Preempt`): the rate
                // that found the t-3931 teardown leak most often per seed.
                run.addArgs(&.{ "--ci", "--seeds-file", "tools/dst-conn/regression-seeds.txt", "--commit", commit, "--budget-ms", "45000", "--preempt-one-in", "2" });
            } else {
                run.addArgs(&.{"--expect-mutant"});
            }
            dst_conn_step.dependOn(&run.step);
        }
    }

    // The ThreadSanitizer lane. The simulator runs one OS thread and cannot
    // run work stealing, so it cannot find a race that needs real
    // parallelism; this runs the concurrency test binaries on real executor
    // threads with TSan instead. Each binary sets `sanitize_thread` on its
    // root module only: starh2, zio, tls and std take the value from the
    // first module that imports them (Zig 0.17 `Module.create`, inherited
    // orelse parent), so the shared modules above stay uninstrumented for
    // every other step. zio's fiber hooks (`coro/tsan.zig`) switch on with
    // `builtin.sanitize_thread`. tools/tsan/runner.zig has the run protocol.
    // Not in `ci`: it is slow, and its TSan builds are kept out of the
    // compile walk below.
    const tsan_step = b.step("tsan", "ThreadSanitizer lane: the concurrency test binaries and bug 2's churn test under TSan; fails on any report, or if the canary race is not reported (tools/tsan)");
    const tsan_runs = b.option(usize, "tsan-runs", "Runs of each binary in the TSan lane (default 1)") orelse 1;
    const tsan_runner = b.addExecutable(.{
        .name = "tsan-runner",
        .root_module = b.createModule(.{
            .root_source_file = b.path("tools/tsan/runner.zig"),
            .target = target,
            .optimize = optimize,
            .imports = &.{.{ .name = "zio", .module = zio_dep.module("zio") }},
        }),
    });
    {
        const run = b.addRunArtifact(tsan_runner);
        run.addArg("--suppressions");
        run.addFileArg(b.path("tools/tsan/suppressions.txt"));
        run.addArgs(&.{ "--log-dir", ".zig-cache/tsan-lane" });
        run.addArgs(&.{ "--timeout-s", "900" });
        run.addArg("--runs");
        run.addArg(b.fmt("{d}", .{tsan_runs}));
        // Several test binaries read testdata/cert.pem relative to the root.
        run.setCwd(b.path("."));
        run.has_side_effects = true;
        run.stdio = .inherit;
        const canary = b.addTest(.{
            .name = "tsan_canary",
            .root_module = b.createModule(.{
                .root_source_file = b.path("tests/tsan_canary.zig"),
                .target = target,
                .optimize = optimize,
                .sanitize_thread = true,
                .imports = test_imports,
            }),
        });
        run.addArg("--canary");
        run.addArtifactArg(canary);
        const tsan_bins = [_][]const u8{
            "goaway_delivery",
            "shutdown",
            "lifecycle",
            "slot_reuse",
            "admission",
            "placement",
            "h1_battery",
            "bug2_churn",
        };
        // The executor watchdog: an OS thread reading every executor's
        // activity while handlers run. Its test needs the test hooks, so it
        // takes the observe-on starh2, as in `test_binaries`.
        {
            const t = b.addTest(.{
                .name = "watchdog",
                .root_module = b.createModule(.{
                    .root_source_file = b.path("tests/watchdog.zig"),
                    .target = target,
                    .optimize = optimize,
                    .sanitize_thread = true,
                    .imports = observe_imports,
                }),
            });
            run.addArgs(&.{ "--bin", "watchdog" });
            run.addArtifactArg(t);
        }
        for (tsan_bins) |name| {
            const t = b.addTest(.{
                .name = name,
                .root_module = b.createModule(.{
                    .root_source_file = b.path(b.fmt("tests/{s}.zig", .{name})),
                    .target = target,
                    .optimize = optimize,
                    .sanitize_thread = true,
                    .imports = test_imports,
                }),
            });
            run.addArgs(&.{ "--bin", name });
            run.addArtifactArg(t);
        }
        tsan_step.dependOn(&run.step);
    }

    const ci_step = b.step("ci", "Full suite + test-exact + fuzz smoke + TLS gate + README gate + std.Io gate + session mutex gate + zig fmt gate + zio pin match gate + zb check + DST transport witness + every release target + zio DST gate (dst-zio) + connection DST gate (dst-conn) + every artifact a named step or the install step compiles");
    ci_step.dependOn(std_io_gate_step);
    ci_step.dependOn(&session_mu_gate_run.step);
    ci_step.dependOn(&fmt_gate_run.step);
    ci_step.dependOn(&zio_pin_match_run.step);
    ci_step.dependOn(&zb_check_run.step);
    ci_step.dependOn(&dst_transport_run.step);
    ci_step.dependOn(test_step);
    // Placement and balancer gates; each test says what it checks under the
    // scheduling this `ci` was built with.
    ci_step.dependOn(namedStep(b, "test-placement"));
    ci_step.dependOn(namedStep(b, "test-exact"));
    ci_step.dependOn(fuzz_smoke_step);
    ci_step.dependOn(&tls_smoke_run.step);
    ci_step.dependOn(&h1_smoke_run.step);
    ci_step.dependOn(&h1_go_smoke_run.step);
    ci_step.dependOn(&readme_doctest_run.step);
    ci_step.dependOn(pipeline_bench_smoke_step);
    ci_step.dependOn(release_step);
    ci_step.dependOn(dst_zio_step);
    ci_step.dependOn(dst_conn_step);

    // Every artifact that `zig build <step>` or a plain `zig build` can
    // compile is compiled by `ci` too. A tool or example is otherwise only
    // built by its own step, so an API change that breaks it (round 1 made
    // `hpack.Decoder.init` fallible and broke `pipeline-bench`) passes `ci`
    // and fails the next full build. Walking the named steps and the install
    // step means a new artifact needs no line here to be covered.
    {
        var seen: std.AutoHashMap(*std.Build.Step, void) = .init(b.allocator);
        var named: std.ArrayList(*std.Build.Step.Compile) = .empty;
        collectCompiles(b.getInstallStep(), &seen, &named, b.allocator);
        // The TSan lane's binaries are not ci's: they are slow to build and
        // need a TSan runtime for the host. Its runner is a plain tool, so
        // ci still compiles that.
        for (b.top_level_steps.values()) |tls| {
            if (&tls.step == tsan_step) continue;
            collectCompiles(&tls.step, &seen, &named, b.allocator);
        }
        for (named.items) |compile| ci_step.dependOn(&compile.step);
        ci_step.dependOn(&tsan_runner.step);
    }
}

fn collectCompiles(
    step: *std.Build.Step,
    seen: *std.AutoHashMap(*std.Build.Step, void),
    compiles: *std.ArrayList(*std.Build.Step.Compile),
    gpa: std.mem.Allocator,
) void {
    const gop = seen.getOrPut(step) catch @panic("OOM");
    if (gop.found_existing) return;
    if (step.cast(std.Build.Step.Compile)) |compile| {
        compiles.append(gpa, compile) catch @panic("OOM");
    }
    for (step.dependencies.items) |dep| {
        collectCompiles(dep, seen, compiles, gpa);
    }
}
