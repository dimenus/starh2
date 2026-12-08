//! starh2 — server-side HTTP/2 stack shaped around Datastar.
//!
//! # How to read this tree
//!
//! Three layers, and the dependency direction is one-way:
//!
//! - `core` — the protocol, as a deterministic state machine. No I/O, no
//!   clock, no lock, no knowledge that an edge exists. Given the same bytes it
//!   produces the same intents on every run.
//! - `edge` — everything real: sockets, TLS, tasks, timers, memory limits. It
//!   drives `core` and executes the intents `core` produces.
//! - `http` — the handler-facing surface. `Request`, `Response`, `Router`.
//!
//! `edge` depends on `core`. `core` never depends on `edge` for behaviour. The
//! split is why a conformance failure is reproducible: the decision lives in a
//! module that has no timing in it.
//!
//! # The shape of a request
//!
//! socket -> `ReadPump` (h2c) or `TlsPump` (TLS, CQ driver) -> actor -> `Session.ingest`
//! -> `Intent.dispatch_request` -> `Router` -> complete handler on the actor,
//! or a handler task -> `Response` -> `Session` command -> `Intent` ->
//! `FairScheduler` -> `queueWire` -> WritePump (h2c) or TlsPump (TLS) -> socket.
//!
//! Start with `edge/connection.zig`. Its module header carries the task
//! topology, the lock discipline, and the wake protocol, and nearly every
//! subtle rule in this stack is a consequence of one of those three.
//!
//! # What this stack deliberately does not do
//!
//! HTTP/2 is the primary surface. HTTP/1.1 is a second edge channel,
//! `edge/h1.zig`, reached by TLS ALPN `http/1.1` (or no ALPN) or an `h1c`
//! endpoint. It has its own head parser (`http1.parser`): it is not an h2c
//! Upgrade, not a preface fallback, and not a second reader inside `Session`.
//! It serves keep-alive connections and pipelined requests (bytes past one
//! request wait in a carry buffer), answers `Expect: 100-continue`, and frames
//! a response with Content-Length, chunked encoding, or close-delimited. A
//! request body must have a Content-Length: a chunked request body gets 411,
//! and CONNECT gets 501. There is no HTTP/3, no server push, and no response
//! trailers.
const std = @import("std");

/// The modules behind the application surface. This repository's tests,
/// tools, fuzzers and bench server reach them here; it is not API, and an
/// application that names it will break without notice.
pub const internal = struct {
    pub const core = struct {
        pub const frame = @import("core/frame.zig");
        pub const hpack = @import("core/hpack.zig");
        pub const fields = @import("core/fields.zig");
        pub const stream = @import("core/stream.zig");
        pub const flow = @import("core/flow.zig");
        pub const session = @import("core/session.zig");
        pub const limits = @import("core/limits.zig");
        pub const rates = @import("core/rates.zig");
        pub const bound_shapes = @import("core/bound_shapes.zig");
        pub const boot_plan = @import("core/boot_plan.zig");
        pub const wire_const = @import("core/wire_const.zig");
    };

    pub const edge = struct {
        pub const server = @import("edge/server.zig");
        pub const connection = @import("edge/connection.zig");
        pub const balancer = @import("edge/balancer.zig");
        pub const wire_pump = @import("edge/wire_pump.zig");
        pub const tls_edge = @import("edge/tls.zig");
        pub const h1 = @import("edge/h1.zig");
        pub const ticket_table = @import("edge/ticket_table.zig");
        pub const control_pool = @import("edge/control_pool.zig");
        pub const emit_batch = @import("edge/emit_batch.zig");
        pub const fair_scheduler = @import("edge/fair_scheduler.zig");
        pub const slab_pool = @import("edge/slab_pool.zig");
        pub const request_pool = @import("edge/request_pool.zig");
        pub const conn_slot = @import("edge/conn_slot.zig");
        pub const touched = @import("edge/touched.zig");
        pub const gate = @import("edge/gate.zig");
        pub const accounts = @import("edge/accounts.zig");
        pub const proxy_protocol = @import("edge/proxy_protocol.zig");
        pub const watchdog = @import("edge/watchdog.zig");
        pub const test_hook = @import("edge/test_hook.zig");
    };

    pub const http = struct {
        pub const request = @import("http/request.zig");
        pub const response = @import("http/response.zig");
        pub const router = @import("http/router.zig");
        pub const form = @import("http/form.zig");
        pub const content_coding = @import("http/content_coding.zig");
        pub const brotli = @import("http/brotli.zig");
    };

    pub const http1 = struct {
        /// The HTTP/1.1 request-head parser `edge/h1.zig` uses.
        pub const parser = @import("http1/parser.zig");
    };

    /// The blocking sleeps test code may use: they panic on a zio executor
    /// thread.
    pub const test_sleep = @import("test_sleep.zig");
};

const core = internal.core;
const edge = internal.edge;
const http = internal.http;

pub const Server = edge.server.Server;
pub const ServerConfig = edge.server.ServerConfig;
pub const InitError = edge.server.InitError;
pub const ServeError = edge.server.ServeError;
pub const EndpointConfig = edge.server.EndpointConfig;
pub const EndpointAddress = edge.server.EndpointAddress;
pub const TlsConfig = edge.server.TlsConfig;
/// The types an `EndpointConfig` field names: who a connection is charged to,
/// whether a PROXY protocol v2 header is expected, and the trusted proxy ranges.
pub const ClientIdentity = edge.server.ClientIdentity;
pub const ProxyProtocol = edge.server.ProxyProtocol;
pub const UnixClientIdentity = edge.server.UnixClientIdentity;
pub const UnixProxyProtocol = edge.server.UnixProxyProtocol;
pub const Cidr = edge.proxy_protocol.Cidr;
pub const Limits = core.limits.Limits;
pub const Route = http.router.Route;
pub const RouteShare = http.router.RouteShare;
pub const Handler = http.router.Handler;
pub const TaskHandler = http.router.TaskHandler;
pub const CompleteHandler = http.router.CompleteHandler;
pub const Request = http.request.Request;
pub const Method = http.request.Method;
pub const Header = http.request.Header;
pub const Peer = http.request.Peer;
pub const Response = http.response.Response;
pub const CompleteResponse = http.response.CompleteResponse;
pub const Body = http.response.Body;
pub const ResponseError = http.response.ResponseError;
pub const TerminalCause = http.response.TerminalCause;
pub const H2ErrorCode = core.frame.ErrorCode;
pub const Balancer = edge.balancer.Balancer;
/// Form-urlencoded decoding for query strings. Generic HTTP: nothing in
/// here knows about Datastar, and `std` has no form decoder.
pub const form = http.form;
/// Datastar signal reads: `starh2.datastar.readSignalsFromQuery` and
/// `readSignalsFromBody`. It needs no Datastar SDK.
pub const datastar = @import("datastar.zig");

test {
    _ = core.frame;
    _ = core.hpack;
    _ = core.fields;
    _ = core.stream;
    _ = core.flow;
    _ = core.session;
    _ = core.limits;
    _ = core.rates;
    _ = core.wire_const;
    _ = edge.server;
    _ = edge.balancer;
    _ = edge.watchdog;
    _ = edge.connection;
    _ = edge.wire_pump;
    _ = edge.tls_edge;
    _ = edge.h1;
    _ = edge.ticket_table;
    _ = edge.control_pool;
    _ = edge.emit_batch;
    _ = edge.fair_scheduler;
    _ = edge.slab_pool;
    _ = edge.request_pool;
    _ = edge.touched;
    _ = edge.gate;
    _ = edge.accounts;
    _ = edge.proxy_protocol;
    _ = core.bound_shapes;
    _ = core.boot_plan;
    _ = edge.conn_slot;
    _ = http.request;
    _ = http.response;
    _ = http.router;
    _ = http.form;
    _ = http.content_coding;
    _ = http.brotli;
    _ = internal.http1.parser;
    _ = datastar;
}
