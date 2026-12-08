//! Ticket wait table: handlers reserve a slot (CAS), wait on its event, then
//! clear the slot. The actor links receipts that share one wire chunk and
//! completes/fails them when it applies a WritePump completion. Cross-task
//! link fields are atomic.
//!
//! # What a ticket is for
//!
//! A handler needs to know that its bytes REACHED THE WIRE, not merely that
//! they were queued. Streaming needs it for backpressure, and `resp.send` needs
//! it to return an honest result. The write happens on another task, so a
//! ticket is the rendezvous between the handler that waits and the actor
//! that applies the WritePump outcome.
//!
//! # Lifecycle
//!
//! 1. `reserve` — the HANDLER claims a slot by CAS and gets a unique id.
//! 2. The id rides on a `WireChunk`, or on a pending scheduler entry.
//! 3. The WritePump writes, then posts a `WriteCompletion` carrying the id.
//! 4. `complete` — the actor sets `ok` and signals the event.
//! 5. `wait` — the handler wakes, reads the result, and frees the slot.
//!
//! The slot index accompanies the id everywhere, so a completion is an O(1)
//! index rather than a scan. The id is still compared, because the slot may
//! already have been reused by another handler; a stale completion must be
//! ignored, not applied to the new owner.
//!
//! # The two races this table exists to survive
//!
//! `reserve` re-checks `write_failed` THREE times: before the claim, after the
//! claim, and after the id is published. `failAll` walks the slots once, so it
//! can pass a slot that is claimed a moment later. Without the re-checks that
//! handler waits for a completion nobody will ever post.
//!
//! `wait` checks `ok` BEFORE the terminal cause, and that order is the whole
//! point of `wait`'s doc comment below.
const std = @import("std");
const test_hook = @import("test_hook.zig");
const zio = @import("zio");
const response = @import("../http/response.zig");

const dst_mutant = @import("build_options").dst_mutant;

/// Coverage marks for the DST connection harness (`tools/dst-conn`), counted
/// in observe builds only. They prove a run reached the window the
/// completed-ok-first rule in `wait` guards, rather than inferring it from a seed count.
pub const Marks = struct {
    /// A wait found its ticket completed ok while a cancel or a terminal
    /// cause had also arrived: the case `ok` must win.
    ok_with_cancel: std.atomic.Value(u64) = .init(0),
    /// A wait was parked on its ticket and, when it woke, a cancel or a
    /// terminal cause had arrived. Teardown publishes the cause, then fails
    /// every ticket, then sets `dead` (`Connection.publishTeardownWakes`), so
    /// the cancel a parked send sees is that cause, not the select's cancel.
    cancel_while_waiting: std.atomic.Value(u64) = .init(0),
    /// The narrower case: the select itself returned through `dead` or a
    /// task cancel while parked. Reported, not required: by the order above
    /// the ticket arm wins first.
    task_cancel_while_waiting: std.atomic.Value(u64) = .init(0),
};
pub var test_marks: test_hook.Hook(Marks) = if (test_hook.on) .{} else {};

pub const no_completion_slot = std.math.maxInt(u32);

/// First writer wins. `complete(ok=true)` must not become failure if `failAll`
/// runs after the waiter has consumed `event` and is about to read `ok`.
const ok_none: u8 = 0;
const ok_fail: u8 = 1;
const ok_pass: u8 = 2;

pub const TicketWait = struct {
    event: zio.Event = .init,
    ok: std.atomic.Value(u8) = .init(ok_none),
    in_use: std.atomic.Value(bool) = .init(false),
    ticket: std.atomic.Value(u64) = .init(0),
    /// Actor-written, actor-read link for tickets sharing one wire chunk.
    completion_next: std.atomic.Value(u32) = .init(no_completion_slot),
    /// Test sequencing for r158-parked. Written only when `test_hook.on` is on
    /// (Debug, or `-Dobserve=true`). The official bench path does not store.
    waiting: if (test_hook.on) std.atomic.Value(bool) else void = if (test_hook.on) .init(false) else {},
};

fn publishOk(slot: *TicketWait, passed: bool) void {
    const want: u8 = if (passed) ok_pass else ok_fail;
    _ = slot.ok.cmpxchgStrong(ok_none, want, .release, .monotonic);
}

/// Test-only two-task barrier around reserve preclaim/postclaim.
const TestReserveBarrier = struct {
    /// Posted by reserve after first write_failed check (before claim).
    after_precheck: zio.Event = .init,
    /// Waited by reserve before claiming — test posts after failAll.
    go_claim: zio.Event = .init,
    /// Posted by reserve after successful claim, before postclaim recheck.
    after_claim: zio.Event = .init,
    /// Waited by reserve before finishing — test may failAll again here.
    go_finish: zio.Event = .init,
};

var test_reserve_barrier: test_hook.Hook(?*TestReserveBarrier) = if (test_hook.on) null else {};

pub const TicketTable = struct {
    slots: []TicketWait,
    next_ticket: std.atomic.Value(u64) = .init(1),
    write_failed: std.atomic.Value(bool) = .init(false),
    /// Connection teardown event. One-shot, never reset. Null in unit tests.
    dead: ?*zio.Event = null,

    pub fn init(slots: []TicketWait) TicketTable {
        for (slots) |*s| s.* = .{};
        return .{ .slots = slots };
    }

    /// Returns ticket + slot index. Caller must waitTicket or releaseReserved on error before wait.
    pub fn reserve(self: *TicketTable) error{ OutOfMemory, WriteFailed }!struct { u64, u32 } {
        if (self.write_failed.load(.acquire)) return error.WriteFailed;
        if (comptime test_hook.on) {
            if (test_reserve_barrier) |b| {
                b.after_precheck.set();
                b.go_claim.wait() catch return error.WriteFailed;
            }
        }
        if (self.write_failed.load(.acquire)) return error.WriteFailed;
        const ticket = self.next_ticket.fetchAdd(1, .acq_rel);
        if (ticket == 0) return error.OutOfMemory;
        for (self.slots, 0..) |*slot, i| {
            if (slot.in_use.cmpxchgStrong(false, true, .acq_rel, .acquire) == null) {
                if (comptime test_hook.on) {
                    if (test_reserve_barrier) |b| {
                        b.after_claim.set();
                        b.go_finish.wait() catch return error.WriteFailed;
                    }
                }
                // Claim won — recheck failure. failAll may have scanned past this free slot
                // before our claim; without this check we wait forever.
                if (self.write_failed.load(.acquire)) {
                    slot.ticket.store(0, .release);
                    slot.in_use.store(false, .release);
                    return error.WriteFailed;
                }
                slot.ok.store(ok_none, .release);
                slot.event.reset();
                slot.completion_next.store(no_completion_slot, .release);
                slot.ticket.store(ticket, .release);
                // Recheck again after publishing ticket (failAll may race between checks).
                if (self.write_failed.load(.acquire)) {
                    publishOk(slot, false);
                    slot.event.set();
                    slot.ticket.store(0, .release);
                    slot.in_use.store(false, .release);
                    return error.WriteFailed;
                }
                return .{ ticket, @intCast(i) };
            }
        }
        return error.OutOfMemory;
    }

    /// Link two reserved tickets that will complete on the same wire write.
    ///
    /// The actor publishes the link before queueing the chunk, then reads it
    /// before waking the current slot, because that wake lets the handler
    /// release and immediately reuse the slot.
    pub fn linkCompletion(self: *TicketTable, from_slot: u32, to_slot: u32) error{InvalidSlot}!void {
        if (from_slot >= self.slots.len or to_slot >= self.slots.len) return error.InvalidSlot;
        const from = &self.slots[from_slot];
        const to = &self.slots[to_slot];
        if (!from.in_use.load(.acquire) or !to.in_use.load(.acquire)) return error.InvalidSlot;
        from.completion_next.store(to_slot, .release);
    }

    /// Actor-only snapshot while applying a write ack. Call before `complete`,
    /// whose event wake lets the handler release and reuse this slot.
    pub fn completion(self: *TicketTable, slot_i: u32) ?struct { ticket: u64, next: u32 } {
        if (slot_i >= self.slots.len) return null;
        const slot = &self.slots[slot_i];
        if (!slot.in_use.load(.acquire)) return null;
        const ticket = slot.ticket.load(.acquire);
        if (ticket == 0) return null;
        return .{
            .ticket = ticket,
            .next = slot.completion_next.load(.acquire),
        };
    }

    /// Nonblocking probe: has this slot's event been signaled (completion,
    /// wake, or failAll)? Two actor sites depend on this:
    ///
    /// - `waitTicketDraining`: the actor is the only task that applies
    ///   write acks, so an actor parked on a bare ticket event while
    ///   completions sit queued is a self-deadlock. Probe, drain, then park
    ///   only on a select that includes the ack channel.
    /// - `drainPendingCompleteReceipts`: the front receipt's event is
    ///   the sole ready proof. A side-channel count can exceed truly-applied
    ///   acks and then pop the wrong receipt.
    pub fn isSignaled(self: *TicketTable, slot_i: u32) bool {
        if (slot_i >= self.slots.len) return false;
        return self.slots[slot_i].event.isSet();
    }

    /// Nonblocking probe: `wait` is inside `zio.select` / `event.wait`.
    /// Observe-only: the flag is not stored when `test_hook.on` is off.
    pub fn isWaiting(self: *TicketTable, slot_i: u32) bool {
        if (comptime !test_hook.on) {
            @compileError("TicketTable.isWaiting is test_hook.on-only; waiting is not stored");
        } else {
            if (slot_i >= self.slots.len) return false;
            return self.slots[slot_i].waiting.load(.acquire);
        }
    }

    /// True if any slot is inside `wait`'s select / `event.wait`.
    /// Observe-only: the flag is not stored when `test_hook.on` is off.
    pub fn anyWaiting(self: *const TicketTable) bool {
        if (comptime !test_hook.on) {
            @compileError("TicketTable.anyWaiting is test_hook.on-only; waiting is not stored");
        } else {
            var i: usize = 0;
            while (i < self.slots.len) : (i += 1) {
                if (self.slots[i].waiting.load(.acquire)) return true;
            }
            return false;
        }
    }

    pub fn releaseReserved(self: *TicketTable, slot_i: u32) void {
        if (slot_i >= self.slots.len) return;
        const slot = &self.slots[slot_i];
        slot.completion_next.store(no_completion_slot, .release);
        slot.ticket.store(0, .release);
        slot.in_use.store(false, .release);
    }

    /// Actor-only while applying a write ack. Both guards reject a STALE
    /// completion for a slot that has already been released and reused: a
    /// completion applied to the new owner would wake a handler whose write
    /// is still in flight.
    pub fn complete(self: *TicketTable, slot_i: u32, ticket: u64, ok: bool) void {
        if (slot_i >= self.slots.len) return;
        const slot = &self.slots[slot_i];
        if (!slot.in_use.load(.acquire)) return;
        if (slot.ticket.load(.acquire) != ticket) return;
        publishOk(slot, ok);
        slot.event.set();
    }

    /// Wake a reserved waiter without matching ticket (pending removed / terminal cause set).
    pub fn wake(self: *TicketTable, slot_i: u32, ticket: u64, ok: bool) void {
        self.complete(slot_i, ticket, ok);
    }

    /// The transport died. Wake every waiter and refuse every future reserve.
    ///
    /// The flag is stored BEFORE the sweep. In the other order, a handler could
    /// pass its pre-claim check, claim a slot the sweep had already walked past,
    /// and then wait forever. With the flag first, that handler's post-claim
    /// re-check sees it and returns `error.WriteFailed`.
    pub fn failAll(self: *TicketTable) void {
        self.write_failed.store(true, .release);
        for (self.slots) |*slot| {
            if (!slot.in_use.load(.acquire)) continue;
            publishOk(slot, false);
            slot.event.set();
        }
    }

    /// A completed-ok ticket is a fact about the past: the wire accepted these
    /// bytes before any teardown could matter to THIS write, so a terminal
    /// cause that lands after the ack must not rewrite the result: a peer that
    /// closes in the wake-to-run gap must not turn a fully delivered response
    /// into ConnectionClosed. `ok` is set true
    /// only by complete(ok=true); failAll and teardown wakes set false, so on
    /// a failed wake the cause mapping below still names the reason.
    pub fn wait(self: *TicketTable, slot_i: u32, terminal: ?*response.SlotTerminal) response.ResponseError!void {
        if (slot_i >= self.slots.len) return error.OutOfMemory;
        const slot = &self.slots[slot_i];
        defer self.releaseReserved(slot_i);
        if (comptime test_hook.on) slot.waiting.store(true, .release);
        defer if (comptime test_hook.on) slot.waiting.store(false, .release);
        var canceled = false;
        var parked = false;
        if (!slot.event.isSet()) {
            if (self.dead) |dead| {
                if (dead.isSet()) {
                    canceled = true;
                } else {
                    parked = true;
                    if (zio.select(.{
                        .ticket = &slot.event,
                        .dead = dead,
                    })) |winner| {
                        switch (winner) {
                            .ticket => {},
                            .dead => canceled = true,
                        }
                    } else |_| {
                        canceled = true;
                    }
                }
            } else {
                parked = true;
                slot.event.wait() catch {
                    canceled = true;
                };
            }
        }
        if (comptime test_hook.on) {
            const has_cause = if (terminal) |t| t.getCause() != null else false;
            if (slot.ok.load(.acquire) == ok_pass and (canceled or has_cause)) {
                _ = test_marks.ok_with_cancel.fetchAdd(1, .monotonic);
            }
            if (parked and (canceled or has_cause)) _ = test_marks.cancel_while_waiting.fetchAdd(1, .monotonic);
            if (parked and canceled) _ = test_marks.task_cancel_while_waiting.fetchAdd(1, .monotonic);
        }
        if (comptime dst_mutant == .ticket_cause_first) {
            // DST validity mutant: the wrong order, cause before ok.
            if (terminal) |t| if (t.getCause()) |c| return response.causeToError(c);
            if (slot.ok.load(.acquire) == ok_pass) return;
        } else {
            // Completed-ok is a fact about the past. Check it before
            // cause or cancel, including when `dead` won the select.
            if (slot.ok.load(.acquire) == ok_pass) return;
            if (terminal) |t| if (t.getCause()) |c| return response.causeToError(c);
        }
        if (canceled) return error.Canceled;
        return error.WriteFailed;
    }
};

test "complete ok is not overwritten by failAll" {
    var storage: [1]TicketWait = undefined;
    var table = TicketTable.init(&storage);
    const a = try table.reserve();
    table.complete(a[1], a[0], true);
    table.failAll();
    try table.wait(a[1], null);
}

test "ticket reserve wait complete reuse" {
    var storage: [4]TicketWait = undefined;
    var table = TicketTable.init(&storage);
    const a = try table.reserve();
    const b = try table.reserve();
    try std.testing.expect(a[0] != b[0]);
    table.complete(a[1], a[0], true);
    try table.wait(a[1], null);
    const c = try table.reserve();
    _ = c;
    table.complete(b[1], b[0], false);
    try std.testing.expectError(error.WriteFailed, table.wait(b[1], null));
}

test "isSignaled is per-slot: completing B does not make A look ready" {
    var storage: [2]TicketWait = undefined;
    var table = TicketTable.init(&storage);
    const a = try table.reserve();
    const b = try table.reserve();
    try std.testing.expect(!table.isSignaled(a[1]));
    try std.testing.expect(!table.isSignaled(b[1]));
    table.complete(b[1], b[0], true);
    try std.testing.expect(!table.isSignaled(a[1]));
    try std.testing.expect(table.isSignaled(b[1]));
    table.complete(a[1], a[0], true);
    try std.testing.expect(table.isSignaled(a[1]));
}

test "completion links survive until every batched ticket is snapped" {
    var storage: [4]TicketWait = undefined;
    var table = TicketTable.init(&storage);
    const a = try table.reserve();
    const b = try table.reserve();
    const c = try table.reserve();
    try table.linkCompletion(a[1], b[1]);
    try table.linkCompletion(b[1], c[1]);

    const a_meta = table.completion(a[1]).?;
    try std.testing.expectEqual(a[0], a_meta.ticket);
    try std.testing.expectEqual(b[1], a_meta.next);
    table.complete(a[1], a_meta.ticket, true);

    const b_meta = table.completion(a_meta.next).?;
    try std.testing.expectEqual(b[0], b_meta.ticket);
    try std.testing.expectEqual(c[1], b_meta.next);
    table.complete(b[1], b_meta.ticket, true);

    const c_meta = table.completion(b_meta.next).?;
    try std.testing.expectEqual(c[0], c_meta.ticket);
    try std.testing.expectEqual(no_completion_slot, c_meta.next);
    table.complete(c[1], c_meta.ticket, true);

    try table.wait(a[1], null);
    try table.wait(b[1], null);
    try table.wait(c[1], null);
}

test "a truncated completion chain is visible before the next complete" {
    // ticket_count too high, or a missed linkCompletion: AckDrainer must fail
    // the walk instead of hanging the un-linked waiter.
    var storage: [4]TicketWait = undefined;
    var table = TicketTable.init(&storage);
    const a = try table.reserve();
    const b = try table.reserve();
    const c = try table.reserve();
    try table.linkCompletion(a[1], b[1]);
    _ = c;

    var slot = a[1];
    var remaining: u32 = 3;
    var truncated = false;
    while (remaining > 0) : (remaining -= 1) {
        const meta = table.completion(slot) orelse return error.BrokenChain;
        table.complete(slot, meta.ticket, true);
        if (remaining > 1) {
            if (meta.next == no_completion_slot) {
                truncated = true;
                break;
            }
            slot = meta.next;
        }
    }
    try std.testing.expect(truncated);
}

test "an over-long completion chain is visible on the last hop" {
    // ticket_count too low: the leftover link would strand the next waiter if
    // AckDrainer treated the walk as done.
    var storage: [4]TicketWait = undefined;
    var table = TicketTable.init(&storage);
    const a = try table.reserve();
    const b = try table.reserve();
    try table.linkCompletion(a[1], b[1]);

    const meta = table.completion(a[1]) orelse return error.BrokenChain;
    table.complete(a[1], meta.ticket, true);
    try std.testing.expect(meta.next != no_completion_slot);
}

test "a six-ticket one-shot chain snaps in order without dropping a link" {
    // Packed TLS: six responses, one WriteChunk, AckDrainer walks the chain.
    // Snapshot next BEFORE complete, because complete wakes the handler which
    // may reuse the slot. Truncating the walk would hang the un-snapped waiters.
    var storage: [8]TicketWait = undefined;
    var table = TicketTable.init(&storage);
    var ids: [6]struct { ticket: u64, slot: u32 } = undefined;
    for (&ids) |*id| {
        const got = try table.reserve();
        id.* = .{ .ticket = got[0], .slot = got[1] };
    }
    for (0..5) |i| {
        try table.linkCompletion(ids[i].slot, ids[i + 1].slot);
    }
    var slot = ids[0].slot;
    var remaining: u32 = 6;
    while (remaining > 0) : (remaining -= 1) {
        const meta = table.completion(slot) orelse return error.BrokenChain;
        table.complete(slot, meta.ticket, true);
        if (remaining > 1) {
            try std.testing.expect(meta.next != no_completion_slot);
            slot = meta.next;
        } else {
            try std.testing.expectEqual(no_completion_slot, meta.next);
        }
    }
    for (ids) |id| try table.wait(id.slot, null);
}

test "ticket releaseReserved on abandon" {
    var storage: [2]TicketWait = undefined;
    var table = TicketTable.init(&storage);
    var i: usize = 0;
    while (i < 100) : (i += 1) {
        const t = try table.reserve();
        table.releaseReserved(t[1]);
    }
    _ = try table.reserve();
}

test "reserve after failAll returns WriteFailed" {
    var storage: [2]TicketWait = undefined;
    var table = TicketTable.init(&storage);
    table.failAll();
    try std.testing.expectError(error.WriteFailed, table.reserve());
}

test "a completed-ok ticket survives a terminal cause that lands after the ack" {
    var storage: [1]TicketWait = undefined;
    var table = TicketTable.init(&storage);
    var term: response.SlotTerminal = .{};
    const a = try table.reserve();
    // The wire acked the write, THEN the peer closed (the wake-to-run gap).
    table.complete(a[1], a[0], true);
    term.setCause(.connection_closed);
    // The delivered write must report success; the cause belongs to the NEXT operation.
    try table.wait(a[1], &term);

    // Same for a global writer failure that lands after this ack.
    const b = try table.reserve();
    table.complete(b[1], b[0], true);
    table.write_failed.store(true, .release);
    try table.wait(b[1], null);
    table.write_failed.store(false, .release);
}

test "wait maps SlotTerminal slow_consumer over WriteFailed" {
    var storage: [1]TicketWait = undefined;
    var table = TicketTable.init(&storage);
    var term: response.SlotTerminal = .{};
    const a = try table.reserve();
    term.setCause(.slow_consumer);
    table.complete(a[1], a[0], false);
    try std.testing.expectError(error.SlowConsumer, table.wait(a[1], &term));
}

test "wait maps SlotTerminal connection_closed over WriteFailed" {
    var storage: [1]TicketWait = undefined;
    var table = TicketTable.init(&storage);
    var term: response.SlotTerminal = .{};
    const a = try table.reserve();
    term.setCause(.server_shutdown);
    table.complete(a[1], a[0], false);
    try std.testing.expectError(error.ConnectionClosed, table.wait(a[1], &term));
}

test "wait returns through dead without a ticket signal" {
    var storage: [1]TicketWait = undefined;
    var table = TicketTable.init(&storage);
    var dead: zio.Event = .init;
    table.dead = &dead;
    var term: response.SlotTerminal = .{};
    const a = try table.reserve();
    term.setCause(.server_shutdown);
    dead.set();
    try std.testing.expectError(error.ConnectionClosed, table.wait(a[1], &term));
}

test "a completed-ok ticket survives dead" {
    var storage: [1]TicketWait = undefined;
    var table = TicketTable.init(&storage);
    var dead: zio.Event = .init;
    table.dead = &dead;
    var term: response.SlotTerminal = .{};
    const a = try table.reserve();
    table.complete(a[1], a[0], true);
    term.setCause(.server_shutdown);
    dead.set();
    try table.wait(a[1], &term);
}

test "ticket table: 100 reserve/fail/release reuse cycles" {
    var storage: [8]TicketWait = undefined;
    var table = TicketTable.init(&storage);
    var i: usize = 0;
    while (i < 100) : (i += 1) {
        const a = try table.reserve();
        const b = try table.reserve();
        table.complete(a[1], a[0], i % 2 == 0);
        if (i % 2 == 0) {
            try table.wait(a[1], null);
        } else {
            try std.testing.expectError(error.WriteFailed, table.wait(a[1], null));
        }
        table.releaseReserved(b[1]);
    }
    var n: usize = 0;
    while (n < storage.len) : (n += 1) {
        _ = try table.reserve();
    }
    try std.testing.expectError(error.OutOfMemory, table.reserve());
}

test "ticket table: failAll wakes every waiter" {
    var storage: [4]TicketWait = undefined;
    var table = TicketTable.init(&storage);
    const a = try table.reserve();
    const b = try table.reserve();
    table.failAll();
    try std.testing.expectError(error.WriteFailed, table.wait(a[1], null));
    try std.testing.expectError(error.WriteFailed, table.wait(b[1], null));
    try std.testing.expectError(error.WriteFailed, table.reserve());
}

test "100x failAll vs reserve never hangs" {
    var storage: [8]TicketWait = undefined;
    var i: usize = 0;
    while (i < 100) : (i += 1) {
        // Fresh table each round — never reset live atomics with .{} concurrently.
        var table = TicketTable.init(&storage);
        const a = table.reserve() catch continue;
        table.failAll();
        _ = table.reserve() catch {};
        table.wait(a[1], null) catch {};
    }
}

const BarrierCtx = struct {
    table: *TicketTable,
    barrier: *TestReserveBarrier,
    result: std.atomic.Value(u8) = .init(0), // 1=WriteFailed, 2=ok, 3=other
};

fn reserveTask(ctx: *BarrierCtx) void {
    if (ctx.table.reserve()) |_| {
        ctx.result.store(2, .release);
    } else |err| switch (err) {
        error.WriteFailed => ctx.result.store(1, .release),
        error.OutOfMemory => ctx.result.store(3, .release),
    }
}

fn adversaryTask(ctx: *BarrierCtx) void {
    // Wait until reserve passed precheck, then failAll at adversarial point, release gates.
    ctx.barrier.after_precheck.wait() catch {};
    ctx.table.failAll();
    ctx.barrier.go_claim.set();
    // Always release finish — reserve may return WriteFailed before claim (no after_claim).
    ctx.barrier.go_finish.set();
}

fn runTwoTaskBarrier(rt: *zio.Runtime, gpa: std.mem.Allocator) !void {
    _ = gpa;
    var storage: [2]TicketWait = undefined;
    var table = TicketTable.init(&storage);
    var barrier: TestReserveBarrier = .{};
    test_reserve_barrier = &barrier;
    defer test_reserve_barrier = null;

    var ctx: BarrierCtx = .{ .table = &table, .barrier = &barrier };
    var h1 = try rt.spawn(reserveTask, .{&ctx});
    var h2 = try rt.spawn(adversaryTask, .{&ctx});
    h1.join();
    h2.join();

    try std.testing.expectEqual(@as(u8, 1), ctx.result.load(.acquire));
    // Bounded completion: late reserve also WriteFailed.
    try std.testing.expectError(error.WriteFailed, table.reserve());
}

test "two-task barrier: failAll at preclaim/postclaim returns WriteFailed" {
    var dbg = std.heap.DebugAllocator(.{}).init;
    defer {
        const status = dbg.deinit();
        if (status != .ok) @panic("DebugAllocator leak in ticket barrier test");
    }
    const gpa = dbg.allocator();
    const rt = try zio.Runtime.init(gpa, .{
        .stack_pool = .{ .maximum_size = 1024 * 1024, .committed_size = 64 * 1024, .shrink_interval = .fromSeconds(5), .slab_slots = 8, .prewarm = 8 },
        .executors = .exact(2),
    });
    defer rt.deinit();
    var handle = try rt.spawn(runTwoTaskBarrier, .{ rt, gpa });
    try handle.join();
}

test "ticket wait maps peer RST tombstone before SlotTerminal cause" {
    const session_mod = @import("../core/session.zig");
    const flow = @import("../core/flow.zig");
    const gpa = std.testing.allocator;

    var session = try session_mod.Session.init(gpa, gpa, .{ .stream_tombstones = 8 });
    defer session.deinit();
    {
        const preface = session.drainIntents();
        for (preface) |*it| switch (it.*) {
            .outbound_frame => |f| gpa.free(f.payload),
            else => {},
        };
    }
    try session.streams.put(1, .{
        .id = 1,
        .state = .half_closed_remote,
        .window = .{ .send = flow.INITIAL_WINDOW },
    });
    session.active_streams = 1;
    // emitRst tombstones synchronously; the stream_reset intent waits for cancelHandler.
    try session.applyCommand(.{ .reset_stream = .{ .stream_id = 1, .code = .cancel } });
    const intents = session.drainIntents();
    for (intents) |*it| switch (it.*) {
        .outbound_frame => |f| gpa.free(f.payload),
        .stream_reset => {},
        else => {},
    };
    try std.testing.expect(session.streams.get(1) == null);
    try std.testing.expectEqual(@import("../core/frame.zig").ErrorCode.cancel, session.tombstoneCode(1).?);

    var term: response.SlotTerminal = .{};
    try std.testing.expect(term.getCause() == null);

    var storage: [1]TicketWait = undefined;
    var table = TicketTable.init(&storage);
    const reserved = try table.reserve();
    table.complete(reserved[1], reserved[0], false);

    if (table.wait(reserved[1], &term)) |_| {
        return error.TestUnexpectedResult;
    } else |e| {
        try std.testing.expectEqual(error.WriteFailed, e);
        try std.testing.expect(term.getCause() == null);
        try std.testing.expectEqual(
            error.PeerReset,
            response.mapFailedTicketWait(&term, session.tombstoneCode(1), e),
        );
    }
}
