//! Sole owners of the raw std.Io stream Reader and Writer directions.
//! Pumps never mutate Connection state — they only exchange WireChunk / WriteCompletion
//! messages carrying integer tickets and release amounts.
//!
//! Why the pumps exist as separate tasks: a socket read and a socket write both
//! block. If the actor performed either one, a peer that stops reading would
//! stop the actor, and the actor is what must notice that fact and react. So
//! the blocking calls live in tasks that own nothing else, and the actor only
//! ever exchanges messages with them.
//!
//! Why they hold no pointer into `Connection`: message passing is what removes
//! the need for a lock on this path. A `WireChunk` carries integers and one
//! slice, so a pump can be canceled at any point without leaving shared state
//! half-written. Every consequence of a write — released bytes, a completed
//! ticket, a control-pool entry — travels back as data in a `WriteCompletion`
//! and is applied by the actor.
//!
//! ## The WritePump exit contract
//!
//! Every queued chunk gets exactly one outcome on every exit path: an ok ack, a
//! failed ack, or a `fail_all`. Nothing is ever dropped silently. That contract
//! is what lets a handler wait on a ticket with no timeout, and it is why
//! teardown may leave a waiting handler alone instead of canceling it. If a
//! future change adds an exit path that skips `failDrain`, handlers will hang.
const std = @import("std");
const test_hook = @import("test_hook.zig");
const slab_pool = @import("slab_pool.zig");
const zio = @import("zio");
const limits_mod = @import("../core/wire_const.zig");
const io_queue = @import("io_queue.zig");

pub const WriteCompletion = struct {
    /// Nonzero: complete this ticket wait slot.
    ticket: u64 = 0,
    ticket_slot: u32 = 0,
    /// Number of ticket slots linked from `ticket_slot` for this one write.
    ticket_count: u32 = 0,
    ok: bool = true,
    /// DATA payload bytes this write carried (the budget credit the actor
    /// releases). Frame headers and control frames carry none, so it can be
    /// zero for a chunk that did real work.
    outbound_release: usize = 0,
    /// Bytes the finished chunk held on the wire. Together with the tickets
    /// and the control entries it tells the actor that this completion is a
    /// chunk's and not a terminal post (`countsChunk`). The credit above
    /// cannot say that: an empty END_STREAM DATA frame and a control-only
    /// chunk have no payload and still post one.
    wire_len: u32 = 0,
    /// Successful socket-write completion time for trace attribution.
    written_ns: u64 = 0,
    /// Control-pool bytes and entry count to release (actor applies).
    control_release: usize = 0,
    control_entries: u32 = 0,
    /// Fail every in-flight ticket (write pump transport failure).
    fail_all: bool = false,
    /// Last completion the WritePump posts; actor treats remaining acks as done.
    shutdown: bool = false,
    /// This write carries a complete-handler drain-turn receipt. The actor
    /// publishes credit only for these, not for ordinary/SSE tickets.
    complete_batch_receipt: bool = false,
};

/// Completions the actor owes the h2c ack channel room for: chunks pushed to
/// `WritePump` that will post one (`postsCompletion`), minus completions the
/// actor has received (`countsChunk`). The pump's own terminal posts
/// (`fail_all`, `shutdown`) are not counted; they are `terminal_posts` at most.
/// `high_water` is the largest `owed` seen, printed by the panic in
/// `WritePump.post` when the channel is ever full.
pub const AckLedger = struct {
    owed: std.atomic.Value(usize) = .init(0),
    high_water: std.atomic.Value(usize) = .init(0),

    pub fn add(self: *AckLedger) void {
        const now = self.owed.fetchAdd(1, .acq_rel) + 1;
        var hw = self.high_water.load(.monotonic);
        while (now > hw) hw = self.high_water.cmpxchgWeak(hw, now, .monotonic, .monotonic) orelse break;
    }

    /// seq_cst, not acq_rel: this subtract is one half of the store-buffer
    /// handshake in `Connection.waitForAckRoom`, and only seq_cst on all four
    /// of its operations rules out both sides reading the other's old value.
    pub fn sub(self: *AckLedger) void {
        const prev = self.owed.fetchSub(1, .seq_cst);
        std.debug.assert(prev != 0);
    }
};

/// Completions `WritePump.run` posts that belong to no chunk: `failDrain`'s
/// `fail_all` and the final `shutdown`, once each per pump life.
pub const terminal_posts: usize = 2;

/// Whether the pump posts a completion when it finishes `chunk`. The same
/// test as `WritePump.releaseChunk`, so the ledger counts what the channel
/// receives.
///
/// Every chunk with bytes posts one, whatever it carries. The payload credit
/// (`outbound_release`) is not the test: a chunk of headers and controls, or
/// an empty END_STREAM DATA frame, has none. Its completion is what returns
/// the write-pool chunk to the drain that waits for it, so a chunk that posted
/// nothing could leave a held pop waiting for a wake that never comes.
pub fn postsCompletion(chunk: WireChunk) bool {
    return chunk.len != 0 or chunk.ticket_count != 0 or chunk.ticket != 0 or chunk.outbound_release != 0 or chunk.control_entries != 0;
}

/// Whether a received completion is a chunk's (counted in `AckLedger`)
/// rather than a terminal post, which carries no ticket and no accounting.
pub fn countsChunk(c: WriteCompletion) bool {
    return c.wire_len != 0 or c.ticket_count != 0 or c.ticket != 0 or c.outbound_release != 0 or c.control_entries != 0;
}

pub const WireChunk = struct {
    bytes: []u8 = &.{},
    len: usize = 0,
    flush_barrier: bool = false,
    ticket: u64 = 0,
    ticket_slot: u32 = 0,
    /// Number of ticket slots linked from `ticket_slot` for this one write.
    ticket_count: u32 = 0,
    /// Amounts echoed into WriteCompletion after write/free (no Connection callback).
    /// `outbound_release` is the DATA payload bytes in this chunk, which the
    /// connection's outbound budget counted once at the handler's write.
    outbound_release: usize = 0,
    control_release: usize = 0,
    control_entries: u32 = 0,
    /// Read-pool lease index; null = heap-owned (should not happen for reads after boot).
    pool_index: ?u32 = null,
    /// Echoed into WriteCompletion: this chunk's ticket is a complete-batch receipt.
    complete_batch_receipt: bool = false,
    /// Safe builds only: the position of this chunk in the order it was
    /// pushed into the TLS stash (`Pump.push`). The pump checks it as it
    /// writes, because the writer reads from two places (`Pump.carried`,
    /// then `write_ch`), so a chunk that reaches the wire ahead of an older
    /// one panics instead of reordering frames.
    stash_seq: StashSeq = stash_seq_none,
};

pub const StashSeq = if (std.debug.runtime_safety) u64 else void;
pub const stash_seq_none: StashSeq = if (std.debug.runtime_safety) 0 else {};

/// Reads the socket into pooled chunks and hands them to the actor.
///
/// The chunk pool inverts the usual flow-control problem. The pump must LEASE a
/// free index before it reads, so when the actor falls behind, the free queue
/// empties and the pump simply blocks. The kernel receive buffer then fills and
/// TCP applies backpressure to the peer. No allocation and no unbounded queue
/// exist anywhere on this path.
///
/// Ownership of an index moves: free queue -> pump -> actor -> free queue. The
/// actor returns it in a `defer` immediately after it consumes the bytes. An
/// index that is not returned is a permanent loss of read capacity, and enough
/// of them stall the connection.
///
/// End of stream is reported as a zero-length chunk rather than by closing the
/// queue, so the actor sees it in the same place as every other read and can
/// finish its normal teardown.
pub const ReadPump = struct {
    io: std.Io,
    stream: std.Io.net.Stream,
    /// A zio channel: the actor selects on it, so a post IS the wake.
    to_actor: *zio.Channel(WireChunk),
    /// Contiguous storage: n_chunks * WIRE_CHUNK_SIZE.
    chunk_storage: []u8,
    n_chunks: u32,
    /// Free pool indices (actor returns after consume).
    free_indices: *zio.Channel(u32),
    /// Connection-owned count of spawned task handlers. Yield only while this
    /// is non-zero — oneshot-only must not donate on every read.
    live_task_handlers: *std.atomic.Value(usize),
    stopped: std.atomic.Value(bool) = .init(false),
    /// Set before the end-of-stream post when the read FAILED (an I/O error),
    /// not when the peer closed: the actor treats the first as a failed
    /// connection and the second as an event (`Connection.onPeerEof`).
    read_failed: std.atomic.Value(bool) = .init(false),

    fn returnIndex(self: *ReadPump, idx: u32) void {
        // The free list holds every index (capacity == `n_chunks`), and this
        // index was taken from it, so it always has room: full is a broken
        // invariant. A closed list means teardown owns the backing pool.
        self.free_indices.trySend(idx) catch |err| switch (err) {
            error.WouldBlock => std.debug.panic("read free list full returning index {d}", .{idx}),
            error.Closed => {},
        };
    }

    fn postEof(self: *ReadPump) void {
        // The channel holds capacity n_chunks + 1: the extra slot is this
        // sentinel, so the post cannot find the channel full.
        self.to_actor.trySend(.{ .bytes = &.{}, .len = 0 }) catch {
            // A closed actor channel means the connection is already tearing down.
        };
    }

    pub fn run(self: *ReadPump) void {
        const chunk_size = limits_mod.WIRE_CHUNK_SIZE;
        var reader = self.stream.reader(self.io, &.{});
        while (!self.stopped.load(.acquire)) {
            const idx = self.free_indices.receive() catch return;
            const off = @as(usize, idx) * chunk_size;
            const buf = self.chunk_storage[off..][0..chunk_size];
            var dest: [1][]u8 = .{buf};
            // The pump never shuts the socket's send side: a peer that closed
            // only its own side still reads, and what is queued for it (the
            // GOAWAY, its RSTs) must reach it. The actor shuts it once the
            // output is flushed (`Connection.closeFlushed`), and a failed
            // read fails the connection, whose teardown shuts both sides.
            const n = reader.interface.readVec(&dest) catch |err| {
                self.returnIndex(idx);
                // The peer's FIN comes back as `EndOfStream`, not as 0 bytes.
                if (err != error.EndOfStream) self.read_failed.store(true, .release);
                self.postEof();
                return;
            };
            if (n == 0) {
                self.returnIndex(idx);
                self.postEof();
                return;
            }
            self.to_actor.trySend(.{
                .bytes = buf,
                .len = n,
                .pool_index = idx,
            }) catch |err| switch (err) {
                // The leased index is the capacity proof: at most n_chunks
                // pooled chunks exist, and the channel holds n_chunks + 1.
                error.WouldBlock => unreachable,
                error.Closed => {
                    self.returnIndex(idx);
                    return;
                },
            };
            if (self.live_task_handlers.load(.acquire) > 0) {
                self.io.sleep(.zero, .awake) catch {};
            }
        }
    }

    pub fn stop(self: *ReadPump) void {
        self.stopped.store(true, .release);
    }
};

/// Test-only: when true, the next WritePump write fails and the flag clears.
pub var test_fail_next_write: test_hook.Hook(std.atomic.Value(bool)) = if (test_hook.on) .init(false) else {};
/// Test-only: while true, a WritePump holds the chunks it has taken instead of
/// writing them, as a socket write that never completes would. Unlike
/// `test_write_delay_ms`, it can be set after a connection is running.
pub var test_hold_writes: test_hook.Hook(std.atomic.Value(bool)) = if (test_hook.on) .init(false) else {};
/// Test-only: how many times a WritePump has entered the hold above. A test
/// that sets the flag waits for this to rise before it relies on a held pump.
pub var test_hold_entered: test_hook.Hook(std.atomic.Value(u64)) = if (test_hook.on) .init(0) else {};
/// Test-only: monotonic ns of last successful WritePump completion that carried a ticket.
pub var test_last_ticket_ok_ns: test_hook.Hook(std.atomic.Value(u64)) = if (test_hook.on) .init(0) else {};
/// Test-only: ticket id of that completion (0 = none).
pub var test_last_ticket_ok_id: test_hook.Hook(std.atomic.Value(u64)) = if (test_hook.on) .init(0) else {};

/// Outbound-release BYTES posted by pumps and applied by actors, process-wide:
/// the conservation ledger for the wire-held accounting. The deinit leak panic
/// prints both, and a test reads `posted` to see that a pump holds its writes.
pub const release_ledger = struct {
    pub var posted: std.atomic.Value(u64) = .init(0);
    pub var applied: std.atomic.Value(u64) = .init(0);
};

/// A socket writer like `std.Io.net.Stream.Writer` that also counts the
/// bytes the socket accepted, in `accepted`, at every partial write. That
/// count is the progress signal of the write-byte timeout
/// (`Limits.write_byte_timeout_ns`): progress is a byte the socket took, not
/// a whole batch written, so a slow reader that takes bytes is seen moving
/// while a batch is still half written.
///
/// With `timeout_ns` set, each call into the socket waits at most that long
/// for one byte to be accepted, and fails with `error.WriteFailed` (and
/// `timed_out` set) when none is: the socket took nothing for the timeout,
/// which is Go's `WriteByteTimeout` rule. HTTP/1.1 uses that form (no actor
/// watches its writes); the h2c WritePump leaves it 0 and the actor's clock
/// reads `accepted` instead.
var unused_accepted: std.atomic.Value(u64) = .init(0);
var unused_accepted_ns: std.atomic.Value(u64) = .init(0);

pub const SocketWriter = struct {
    interface: std.Io.Writer,
    io: std.Io,
    handle: NetHandle,
    std_handle: std.Io.net.Socket.Handle,
    accepted: *std.atomic.Value(u64),
    /// When the socket last accepted bytes (the awake clock), stored before
    /// `accepted` grows: a reader that sees the new count sees this time or a
    /// later one. The write-byte clock dates progress by it, not by when it
    /// looked.
    accepted_ns: *std.atomic.Value(u64),
    /// Read at each call, so a caller may change it between writes.
    timeout_ns: u64,
    timed_out: bool = false,
    /// Bytes the socket accepted through this writer, ever. `WritePump`
    /// settles a failed batch by it (`settleCut`). Owned by the writer's
    /// task, so a plain integer.
    taken: u64 = 0,

    const NetHandle = @FieldType(zio.net.Socket, "handle");

    pub fn init(io: std.Io, handle: std.Io.net.Socket.Handle, buffer: []u8, accepted: *std.atomic.Value(u64), accepted_ns: *std.atomic.Value(u64), timeout_ns: u64) SocketWriter {
        return .{
            .interface = .{ .vtable = &.{ .drain = drain }, .buffer = buffer },
            .io = io,
            .accepted_ns = accepted_ns,
            .handle = if (@typeInfo(NetHandle) == .pointer) @ptrCast(handle) else handle,
            .std_handle = handle,
            .accepted = accepted,
            .timeout_ns = timeout_ns,
        };
    }

    /// `std.Io.net.Stream.Writer.drain`, through zio's `writeSplatHeader`
    /// (same header and splat contract) so a write can carry a timeout.
    fn drain(io_w: *std.Io.Writer, data: []const []const u8, splat: usize) std.Io.Writer.Error!usize {
        const w: *SocketWriter = @alignCast(@fieldParentPtr("interface", io_w));
        // An absolute deadline from a fresh clock: a `.duration` is armed
        // from the loop's scan-cached clock and fires early after a long run
        // on this executor.
        const timeout: zio.Timeout = if (w.timeout_ns == 0) .none else .{ .deadline = .fromNanoseconds(nowNs(w.io) +| w.timeout_ns) };
        const n = zio.net.writeSplatHeader(w.handle, io_w.buffered(), data, splat, timeout) catch |err| {
            if (err == error.Timeout) w.timed_out = true;
            return error.WriteFailed;
        };
        w.accepted_ns.store(nowNs(w.io), .release);
        _ = w.accepted.fetchAdd(n, .release);
        w.taken += n;
        if (comptime @import("build_options").dst_mutant == .short_write_drop) {
            // DST validity mutant: a short write is reported as complete, so
            // the bytes the socket did not take are dropped.
            var offered: usize = io_w.buffered().len;
            if (data.len > 0) {
                for (data[0 .. data.len - 1]) |d| offered += d.len;
                offered += data[data.len - 1].len * splat;
            }
            return io_w.consume(offered);
        }
        return io_w.consume(n);
    }
};

pub const WritePump = struct {
    io: std.Io,
    stream: std.Io.net.Stream,
    from_actor: *zio.Channel(WireChunk),
    /// Bytes the socket accepted, at every partial write (`SocketWriter`):
    /// the connection's write-byte clock reads it. Tests that drive a pump
    /// alone may leave the default.
    accepted: *std.atomic.Value(u64) = &unused_accepted,
    accepted_ns: *std.atomic.Value(u64) = &unused_accepted_ns,
    /// A zio channel: the actor selects on it, so a post IS the wake. `post`
    /// never parks, so its room is kept by the producers: on h2c a drain
    /// holds a pop back until the channel can take every completion that pop
    /// can add (`Connection.h2cPause`, counted in `AckLedger`).
    completions: *zio.Channel(WriteCompletion),
    /// The connection's count of completions owed, printed if `post` ever
    /// finds the channel full. Tests that drive a pump alone leave it null.
    ledger: ?*const AckLedger = null,
    gpa: std.mem.Allocator,
    /// When set, `WireChunk.pool_index` is returned here instead of `gpa.free`.
    /// Tests that feed GPA-owned chunks leave this null.
    free_indices: ?*slab_pool.SlabPool = null,
    stopped: std.atomic.Value(bool) = .init(false),
    test_delay_ms: u64 = 0,

    fn post(self: *WritePump, c: WriteCompletion) void {
        _ = release_ledger.posted.fetchAdd(c.outbound_release, .monotonic);
        self.completions.trySend(c) catch |err| switch (err) {
            // A dropped completion is a hung handler; a full channel means a
            // chunk was pushed past the pause rule. Fail loudly, never silently.
            error.WouldBlock => if (self.ledger) |l|
                std.debug.panic("write ack channel over proven capacity: capacity={d} owed={d} high_water={d}", .{ self.completions.impl.capacity, l.owed.load(.acquire), l.high_water.load(.acquire) })
            else
                @panic("write ack channel over proven capacity"),
            error.Closed => {
                // Ack channel closure means connection teardown will release queued ownership.
            },
        };
    }

    fn releaseChunk(self: *WritePump, chunk: WireChunk, ok: bool, fail_all: bool) void {
        if (chunk.pool_index) |idx| {
            // A bitmap release never blocks, so returning a chunk cannot
            // deadlock shutdown the way a put into a full queue could.
            const pool = self.free_indices orelse unreachable;
            pool.releaseIndex(idx);
        } else if (chunk.bytes.len != 0) {
            self.gpa.free(chunk.bytes);
        }
        if (postsCompletion(chunk) or fail_all) {
            var written_ns: u64 = 0;
            if (ok and chunk.ticket != 0) {
                written_ns = nowNs(self.io);
                if (comptime test_hook.on) {
                    test_last_ticket_ok_ns.store(written_ns, .release);
                    test_last_ticket_ok_id.store(chunk.ticket, .release);
                }
            }
            self.post(.{
                .ticket = chunk.ticket,
                .ticket_slot = chunk.ticket_slot,
                .ticket_count = if (chunk.ticket_count != 0) chunk.ticket_count else if (chunk.ticket != 0) 1 else 0,
                .ok = ok,
                .outbound_release = chunk.outbound_release,
                .wire_len = @intCast(chunk.len),
                .written_ns = written_ns,
                .control_release = chunk.control_release,
                .control_entries = chunk.control_entries,
                .fail_all = fail_all,
                .complete_batch_receipt = chunk.complete_batch_receipt,
            });
        }
    }

    /// The transport is dead. Every chunk still queued must be freed and its
    /// ticket failed, or the handlers waiting on those tickets never wake.
    ///
    /// The drain stops early if it meets the shutdown sentinel, because nothing
    /// after it was queued by a live writer. `fail_all` is posted in both exits,
    /// so `TicketTable.failAll` also catches tickets that were reserved but not
    /// yet attached to any chunk.
    fn failDrain(self: *WritePump) void {
        // Transport failed: every remaining queued chunk must free + fail its ticket.
        while (io_queue.tryRecv(WireChunk, self.from_actor)) |chunk| {
            if (chunk.len == 0 and chunk.bytes.len == 0 and !chunk.flush_barrier) {
                self.post(.{ .fail_all = true, .shutdown = false });
                return;
            }
            self.releaseChunk(chunk, false, false);
        }
        self.post(.{ .fail_all = true });
    }

    /// A batch write or its flush failed after the socket had accepted
    /// `taken` bytes of the batch. Every batch starts with the writer's
    /// buffer empty (each one ends with a flush) and goes to the socket in
    /// chunk order, so the accepted bytes are a prefix of the batch. A chunk
    /// that lies wholly inside that prefix reached the socket: it settles ok,
    /// exactly as on success. The chunk the failure cut through and every
    /// later one settle failed, and so does a chunk whose bytes were copied
    /// into the writer's buffer but never accepted. Acks go out in chunk
    /// order, as on success. Failing the whole batch would make `send` return
    /// an error for a response the peer received in full; TLS also acks a
    /// chunk once its records are staged.
    fn settleCut(self: *WritePump, chunks: []const WireChunk, taken: u64) void {
        var end: u64 = 0;
        for (chunks) |chunk| {
            end += chunk.len;
            self.releaseChunk(chunk, end <= taken, false);
        }
    }

    /// Write chunks in FIFO order, gathering already-queued chunks into the
    /// buffered writer. Completions fire only after an explicit flush, so a
    /// ticket still means the bytes reached the socket — not merely this
    /// buffer. When the write fails, a chunk the socket already accepted in
    /// full still settles ok (`settleCut`). Frame ORDER is decided upstream
    /// by the `FairScheduler`.
    ///
    /// Two zero-length chunks mean different things, and the flag tells them
    /// apart. With `flush_barrier` it is a flush that had no bytes of its own:
    /// drain the buffer, then complete. Without it, it is the shutdown sentinel.
    pub fn run(self: *WritePump) void {
        var write_buf: [limits_mod.WIRE_CHUNK_SIZE]u8 = undefined;
        var writer: SocketWriter = .init(self.io, self.stream.socket.handle, &write_buf, self.accepted, self.accepted_ns, 0);
        var carried: ?WireChunk = null;
        while (!self.stopped.load(.acquire)) {
            const first = if (carried) |chunk| blk: {
                carried = null;
                break :blk chunk;
            } else self.from_actor.receive() catch {
                self.failDrain();
                self.post(.{ .fail_all = true, .shutdown = true });
                return;
            };
            if (first.len == 0 and first.bytes.len == 0) {
                if (first.flush_barrier) {
                    // Empty flush barrier: drain the buffer, then complete.
                    writer.interface.flush() catch {
                        self.releaseChunk(first, false, false);
                        self.failDrain();
                        self.post(.{ .shutdown = true });
                        return;
                    };
                    self.releaseChunk(first, true, false);
                    continue;
                }
                // Shutdown sentinel. Drain anything still queued (a writer
                // that raced the sentinel) so those tickets still fail.
                self.failDrain();
                self.post(.{ .shutdown = true });
                return;
            }

            const max_batch = 16;
            var chunks: [max_batch]WireChunk = undefined;
            var slices: [max_batch][]const u8 = undefined;
            chunks[0] = first;
            var count: usize = 1;
            // Keep fault-injection timing exact: those tests describe one
            // attempted chunk per configured delay.
            if (self.test_delay_ms == 0) {
                while (count < max_batch) {
                    const next = io_queue.tryRecv(WireChunk, self.from_actor) orelse break;
                    if (next.len == 0 and next.bytes.len == 0) {
                        carried = next;
                        break;
                    }
                    chunks[count] = next;
                    count += 1;
                }
            }
            if ((comptime test_hook.on) and test_hold_writes.load(.acquire)) {
                // Tells a test the pump is in the hold, with chunks taken and
                // none written: the flag being set is not that, because the
                // pump may read it later than the test wrote it.
                _ = test_hold_entered.fetchAdd(1, .release);
                while (test_hold_writes.load(.acquire)) {
                    self.io.sleep(.fromMilliseconds(1), .awake) catch {
                        for (chunks[0..count]) |chunk| self.releaseChunk(chunk, false, false);
                        self.failDrain();
                        self.post(.{ .shutdown = true });
                        return;
                    };
                }
            }
            if (self.test_delay_ms > 0) {
                self.io.sleep(.fromMilliseconds(@intCast(self.test_delay_ms)), .awake) catch {
                    // Cancellation terminates this pump; queued chunks are failed below.
                    self.releaseChunk(first, false, false);
                    self.failDrain();
                    self.post(.{ .shutdown = true });
                    return;
                };
            }
            const fail_next = if (comptime test_hook.on) test_fail_next_write.swap(false, .acq_rel) else false;
            if (fail_next) {
                for (chunks[0..count]) |chunk| self.releaseChunk(chunk, false, false);
                self.failDrain();
                self.post(.{ .shutdown = true });
                return;
            }
            for (chunks[0..count], 0..) |chunk, i| {
                slices[i] = chunk.bytes[0..chunk.len];
            }
            // `settleCut` counts the batch's bytes from here: nothing of an
            // earlier write may still sit in the buffer.
            if (writer.interface.end != 0) std.debug.panic("WritePump: {d} bytes left in the writer buffer before a batch", .{writer.interface.end});
            const taken_before = writer.taken;
            const write_result = if (count == 1)
                writer.interface.writeAll(slices[0])
            else
                writer.interface.writeVecAll(slices[0..count]);
            write_result catch {
                self.settleCut(chunks[0..count], writer.taken - taken_before);
                self.failDrain();
                self.post(.{ .shutdown = true });
                return;
            };
            // Ticket completions stay behind this flush. writeAll into the
            // buffer is not delivery; a cancelled pump must not ack a receipt
            // whose bytes are still sitting here.
            writer.interface.flush() catch {
                self.settleCut(chunks[0..count], writer.taken - taken_before);
                self.failDrain();
                self.post(.{ .shutdown = true });
                return;
            };
            for (chunks[0..count]) |chunk| self.releaseChunk(chunk, true, false);
        }
        writer.interface.flush() catch {};
        self.post(.{ .shutdown = true });
    }

    pub fn stop(self: *WritePump) void {
        self.stopped.store(true, .release);
    }
};

/// The awake clock in nanoseconds. The one copy for the edge files.
pub fn nowNs(io: std.Io) u64 {
    return @intCast(std.Io.Clock.awake.now(io).nanoseconds);
}

test "WriteCompletion is integer-only payload" {
    try std.testing.expect(@sizeOf(WriteCompletion) <= 64);
}

// The h2c `WritePump` settles each chunk of a failed batch by the
// bytes the socket accepted.
//
// The real `WritePump` and `SocketWriter` write to one end of a Unix stream
// socketpair. The other end never reads, and both ends have small kernel
// buffers, so the batch (far larger than the socket holds) stops partway
// with a prefix accepted. Then the peer closes, and the write fails with a
// real socket error. No hook: the outcome is fixed by the sizes, not by
// timing, because the batch cannot finish while the peer reads nothing.
//
// The first chunk is a small "response" with a ticket. The socket accepts
// it in full before anything fails, so its ack must be ok: a `send` waiting
// on that ticket returns ok, because a completed-ok ticket wins over the
// `fail_all` that follows (`ticket_table.zig`, first settlement wins). The
// chunk the failure cut through and every later one must fail, and the
// pump's terminal posts (`fail_all`, then `shutdown`) follow in that
// order.
//
// Two arms: the batch is bigger than the writer's buffer, so the failure is
// in `writeVecAll`; or it fits the buffer and is bigger than the socket, so
// `writeVecAll` only copies and the failure is in `flush`.
const wire_chunk_size = limits_mod.WIRE_CHUNK_SIZE;

/// The response the peer receives in full before the failure.
const first_len = 64;
/// Small chunks after it, so more than one chunk lies inside the accepted
/// prefix and the cut is not always the second chunk.
const small_n = 4;
const small_len = 256;
/// Small kernel buffers on both ends, so the socket holds a few KiB at most.
const socket_buffer_bytes: c_int = 2048;

const Arm = enum {
    /// Then 11 chunks of 16 KiB: bigger than the writer's buffer, so
    /// `writeVecAll` drains to the socket and fails there.
    write_fails,
    /// Then 2 chunks of 4 KiB: inside the writer's buffer, so `writeVecAll`
    /// only copies and `flush` fails.
    flush_fails,

    fn rest(arm: Arm) struct { n: usize, len: usize } {
        return switch (arm) {
            .write_fails => .{ .n = 11, .len = 16 * 1024 },
            .flush_fails => .{ .n = 2, .len = 4 * 1024 },
        };
    }
};

const max_chunks = 16;

fn setBuffers(fd: std.c.fd_t) !void {
    inline for (.{ std.c.SO.SNDBUF, std.c.SO.RCVBUF }) |opt| {
        if (std.c.setsockopt(fd, std.c.SOL.SOCKET, opt, &socket_buffer_bytes, @sizeOf(c_int)) != 0) return error.SetSockOptFailed;
    }
}

fn runArm(gpa: std.mem.Allocator, io: std.Io, arm: Arm) !void {
    const fds = try zio.os.net.socketpair(.unix, .stream, .ip, .{ .nonblocking = true });
    var peer_open = true;
    defer if (peer_open) zio.os.net.close(fds[1]);
    defer zio.os.net.close(fds[0]);
    try setBuffers(fds[0]);
    try setBuffers(fds[1]);

    const rest = arm.rest();
    const n_chunks = 1 + small_n + rest.n;
    std.debug.assert(n_chunks <= max_chunks);
    var lens: [max_chunks]usize = undefined;
    var total: usize = 0;
    for (0..n_chunks) |i| {
        lens[i] = if (i == 0) first_len else if (i <= small_n) small_len else rest.len;
        total += lens[i];
    }
    switch (arm) {
        .write_fails => try std.testing.expect(total > wire_chunk_size),
        .flush_fails => try std.testing.expect(total < wire_chunk_size),
    }

    // Every chunk is queued before the pump starts, so they are one batch
    // (the pump gathers what is queued, up to 16). The zero chunk after them
    // is the shutdown sentinel: it ends the pump if nothing failed.
    var q_buf: [max_chunks + 1]WireChunk = undefined;
    var queue: zio.Channel(WireChunk) = .init(&q_buf);
    for (0..n_chunks) |i| {
        const bytes = try gpa.alloc(u8, lens[i]);
        @memset(bytes, @intCast('a' + i));
        try queue.trySend(.{
            .bytes = bytes,
            .len = lens[i],
            .ticket = i + 1,
            .ticket_slot = @intCast(i),
            .outbound_release = lens[i] - 9,
        });
    }
    try queue.trySend(.{});

    var c_buf: [max_chunks + 4]WriteCompletion = undefined;
    var completions: zio.Channel(WriteCompletion) = .init(&c_buf);
    var accepted: std.atomic.Value(u64) = .init(0);
    var accepted_ns: std.atomic.Value(u64) = .init(0);
    var pump: WritePump = .{
        .io = io,
        .stream = .{ .socket = .{ .handle = fds[0], .address = undefined } },
        .from_actor = &queue,
        .accepted = &accepted,
        .accepted_ns = &accepted_ns,
        .completions = &completions,
        .gpa = gpa,
    };
    var pump_task = try zio.spawn(WritePump.run, .{&pump});

    // Wait until the socket has taken the response and the small chunks, and then stopped
    // taking bytes (the pump is parked on a full socket), then close the
    // peer. Bounded, and every wait is on a count the socket moved.
    var stable: u32 = 0;
    var last: u64 = 0;
    var waited: u32 = 0;
    while (stable < 25) : (waited += 1) {
        if (waited > 2500) return error.SocketNeverStopped;
        try zio.sleep(.fromMilliseconds(2));
        const now = accepted.load(.acquire);
        if (now >= first_len + small_n * small_len and now == last) stable += 1 else stable = 0;
        last = now;
    }
    try std.testing.expect(last < total);
    zio.os.net.close(fds[1]);
    peer_open = false;
    pump_task.join();

    // The socket's count after the failure: the bytes it accepted from this
    // batch (the pump wrote nothing before it).
    const taken = accepted.load(.acquire);
    std.debug.print("h2c settle {t}: batch {d} bytes in {d} chunks, socket accepted {d}\n", .{ arm, total, n_chunks, taken });
    try std.testing.expect(taken >= first_len + small_n * small_len);
    try std.testing.expect(taken < total);

    var end: usize = 0;
    var oks: usize = 0;
    for (0..n_chunks) |i| {
        const c = completions.tryReceive() catch return error.MissingCompletion;
        end += lens[i];
        try std.testing.expectEqual(@as(u64, i + 1), c.ticket);
        try std.testing.expectEqual(@as(u32, @intCast(lens[i])), c.wire_len);
        try std.testing.expectEqual(lens[i] - 9, c.outbound_release);
        try std.testing.expect(!c.fail_all and !c.shutdown);
        const want_ok = end <= taken;
        if (c.ok != want_ok) {
            std.debug.print("h2c settle {t}: chunk {d} ends at byte {d}, the socket accepted {d}: ok={} but should be {}\n", .{ arm, i, end, taken, c.ok, want_ok });
            return error.WrongSettlement;
        }
        if (c.ok) oks += 1;
    }
    // The response the peer got in full settles ok; the failure cut at least
    // one chunk, which fails, as does everything after it.
    if (oks < 1 + small_n) return error.FullyAcceptedResponseFailed;
    try std.testing.expect(oks < n_chunks);
    const fail_all = completions.tryReceive() catch return error.MissingFailAll;
    try std.testing.expect(fail_all.fail_all and !fail_all.shutdown and fail_all.ticket == 0);
    const shutdown = completions.tryReceive() catch return error.MissingShutdown;
    try std.testing.expect(shutdown.shutdown and shutdown.ticket == 0);
    try std.testing.expectError(error.WouldBlock, completions.tryReceive());
}

fn runInRuntime(arm: Arm) !void {
    const gpa = std.testing.allocator;
    const rt = try zio.Runtime.init(gpa, .{ .executors = .exact(1) });
    defer rt.deinit();
    var h = try rt.spawn(runArm, .{ gpa, rt.io(), arm });
    try h.join();
}

test "h2c: a write that fails mid-batch acks ok the chunks the socket accepted in full" {
    try runInRuntime(.write_fails);
}

test "h2c: a flush that fails mid-batch acks ok the chunks the socket accepted in full" {
    try runInRuntime(.flush_fails);
}
