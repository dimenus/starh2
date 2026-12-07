//! The fourneau arm of tools/sse_bench: `zig build` (ReleaseSafe)
//! under Zig 0.17.1 (fourneau's pin, not starh2's), on x86_64 Linux only
//! (io_uring, fourneau's x86_64 fiber switch and curve assembly).
//! The harness builds it with build_fourneau in tools/sse_bench/arms.sh.

const std = @import("std");

pub fn build(b: *std.Build) void {
    // fourneau's own race builds for x86-64-v3 with AES and PCLMUL, so
    // std.crypto's AES-GCM in the handshake is the hardware's; the record
    // crypto after it is the kernel's (kTLS). The native CPU has both on
    // the machines this arm runs on.
    const target = b.standardTargetOptions(.{});
    // ReleaseSafe by default, as fourneau ships: assertions on.
    const optimize = b.option(std.builtin.Optimize, "optimize", "The mode (default safe)") orelse
        .safe;
    const fourneau = b.dependency("fourneau", .{});
    const exe = b.addExecutable(.{
        .name = "sse-fourneau",
        .root_module = b.createModule(.{
            .root_source_file = b.path("main.zig"),
            .target = target,
            .optimize = optimize,
            .imports = &.{
                .{ .name = "fourneau", .module = fourneau.module("fourneau") },
                .{ .name = "zig_io_evented", .module = fourneau.module("zig_io_evented") },
            },
        }),
    });
    b.installArtifact(exe);
}
