//! Isolated panic arms. A panic inside `zig test` is a failed test, so these
//! run as a standalone process: `teardown-traps <case>`, one case per run.
//! `build.zig` (`teardown_trap_cases`) checks each run's stderr, and the exit
//! code of the cases that do not die.
const std = @import("std");
const zio = @import("zio");
const starh2 = @import("starh2");
const no_core = @import("no_core.zig");

const connection = starh2.internal.edge.connection;

const Trap = struct {
    case: []const u8,
    run: fn (std.Io) void,
    /// Ends in a panic on purpose, so it writes no core.
    dies: bool,
};

const traps = [_]Trap{
    .{ .case = "double-finalize", .run = connection.testTrapDoubleFinalize, .dies = true },
    .{ .case = "sweep-lock", .run = connection.testTrapLockDuringShutdownSweep, .dies = true },
    .{ .case = "sweep-lock-session", .run = connection.testTrapLockSessionDuringShutdownSweep, .dies = true },
    .{ .case = "unlocked-sweep", .run = connection.testTrapUnlockedWakeHandlerWaiters, .dies = true },
    .{ .case = "conservation", .run = connection.testTrapConservation, .dies = true },
    .{ .case = "deinit-live", .run = connection.testTrapDeinitLive, .dies = true },
    .{ .case = "error-path-freeze", .run = connection.testTrapErrorPathFreeze, .dies = false },
    .{ .case = "r158-parked", .run = connection.testTrapR158Parked, .dies = false },
};

pub fn main(init: std.process.Init.Minimal) void {
    var it = std.process.Args.Iterator.init(init.args);
    _ = it.next();
    const which = it.next() orelse {
        std.debug.print("usage: teardown-traps <case>; cases:", .{});
        inline for (traps) |t| std.debug.print(" {s}", .{t.case});
        std.debug.print("\n", .{});
        std.process.exit(2);
    };
    inline for (traps) |t| {
        if (std.mem.eql(u8, which, t.case)) {
            if (t.dies) no_core.expectDeath();
            const rt = zio.Runtime.init(std.heap.page_allocator, .{}) catch std.process.exit(3);
            var handle = rt.spawn(t.run, .{rt.io()}) catch std.process.exit(3);
            handle.join();
            std.process.exit(0);
        }
    }
    std.debug.print("unknown trap {s}\n", .{which});
    std.process.exit(2);
}
