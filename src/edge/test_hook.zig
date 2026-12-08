//! The type of a test hook global (`test_*` in the edge files): its real
//! type in observe builds (`-Dobserve=true`, and every Debug build), `void`
//! in the others. A hook read or written outside `if (comptime observe)` then
//! does not compile in a release build, which `./zb build ci` compiles (the
//! release targets), so a test hook cannot reach a production hot path by
//! accident. Declare one as
//!
//!     pub var test_x: Hook(T) = if (on) <initial T> else {};
//!
//! and use it only behind `comptime test_hook.on`. `on` is the one name for
//! the `observe` build option. It is off in plain ReleaseFast, so a bench
//! server does not pay for the process-global test counters.
pub const on = @import("build_options").observe;

pub fn Hook(comptime T: type) type {
    return if (on) T else void;
}
