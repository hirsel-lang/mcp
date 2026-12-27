# hirsel.ai/mcp

Model Context Protocol clients and servers for Hirsel. The SDK covers
stdio, in-memory channels and Streamable HTTP. Applications can mount an
endpoint on their own HTTP router with per-request authorization.

## Features

- **MCP protocol**:
  - Session handshake (`2025-11-25`, `2025-06-18`, `2025-03-26`, `2024-11-05`, `2024-10-07`) via `initialize` + `notifications/initialized`
  - Per-request protocol (`2026-07-28`) protocol-era helpers, reserved `_meta` keys, and `server/discover`
  - Strict JSON-RPC 2.0 validation (requests, notifications, result responses, error responses)
  - Full `ProtocolError` wire classification (`ResourceNotFoundError` on `-32602` `{ uri }` and legacy `-32002`, `UnsupportedProtocolVersionError` `-32022`, `MissingRequiredClientCapabilityError` `-32021`, `UrlElicitationRequiredError` `-32042`) and local `SdkError` codes
- **High-Level `McpServer` & `Client`**:
  - **Tools**: registration, enable/disable/remove, deterministic insertion-order listing, `structuredContent` with automatic JSON text-block fallback when `content` is omitted, `isError` application errors, `max_tool_input_elements` budget enforcement, SEP-986 `validate_tool_name`
  - **Resources & Resource Templates**: static resources, RFC 6570 `UriTemplate` expansion & matching, subscriptions (`resources/subscribe`, `resources/unsubscribe`, `notifications/resources/updated`), spec-compliant `-32602` `{ uri }` misses
  - **Prompts & Completions**: required argument validation, `completion/complete` for `ref/prompt` and `ref/resource`
  - **Logging, Pagination & Bidirectional Requests**: RFC 5424 severity filtering (`logging/setLevel`), cursor pagination + client `list_all_*` auto-pagination with `list_max_pages`, strict capability enforcement, `ping`, `notifications/cancelled`, `notifications/progress`, `roots/list`, `sampling/createMessage`, `elicitation/create`
- **Transports**:
  - `transport`: In-memory linked channel pairs (`InMemoryTransport` equivalent)
  - `stdio`: `ReadBuffer` (10 MiB ceiling, `\n`/`\r\n` framing, skips stray non-JSON debug lines, surfaces schema errors on valid-JSON non-JSON-RPC), `Stdin`/`Stdout` and pipe transports
  - `streamable_http`: Full MCP Streamable HTTP Server (`std.http` + `std.router`) and Client (`std.http_client` + `std.sse`) supporting stateful (`Mcp-Session-Id`) and stateless modes, SSE streaming and JSON response modes, `InMemoryEventStore` with priming events and `Last-Event-ID` replay, `MCP-Protocol-Version` validation, DNS rebinding (`Host`/`Origin`) protection, and `DELETE` session termination

## Package Modules

| Module | File | Purpose |
|---|---|---|
| `constants` | `src/constants.hirsel` | Protocol versions, JSON-RPC constants, reserved `_meta` keys, protocol era helpers |
| `errors` | `src/errors.hirsel` | `ProtocolErrorCode`, `ProtocolError` classification, `SdkErrorCode`, `SdkError` |
| `validation` | `src/validation.hirsel` | SEP-986 tool name validation, RFC 9110 `Content-Type` media-type parsing |
| `uri_template` | `src/uri_template.hirsel` | RFC 6570 URI template parser, expander, and matcher |
| `types` | `src/types.hirsel` | Full MCP spec types and strict JSON-RPC 2.0 wire codecs |
| `stdio` | `src/stdio.hirsel` | `ReadBuffer`, newline-delimited framing, `Stdin`/`Stdout` and pipe helpers |
| `transport` | `src/transport.hirsel` | Channel-based `TransportChannel` and `in_memory_pair` |
| `server` | `src/server.hirsel` | `McpServer` registry, request/notification dispatch, `serve_transport`, `serve_stdio` |
| `client` | `src/client.hirsel` | `Client` lifecycle, typed MCP operations, auto-pagination, capability checks |
| `streamable_http` | `src/streamable_http.hirsel` | Streamable HTTP server engine, `std.http` integration, SSE `EventStore`, HTTP client |
| `local_auth` | `src/local_auth.hirsel` | Same-host Unix domain socket `Hirsel-Local` HMAC-SHA256 request signing, verification, and replay guard |
| `mcp` | `src/mcp.hirsel` | Top-level convenience constructors |

## Usage

Tool arguments, structured results and protocol error data use the owned tree
from `hirsel.ai/json_value@1`. Add it as a direct dependency with
`authority: []` when you build or inspect those values.

The codecs in `types` keep every member the protocol defines, through revision
`2026-07-28`. `meta` holds a value's `_meta`. A result's `info` holds its
`resultType` and `_meta`, and a cacheable result's `cache` its `ttlMs` and
`cacheScope`; `no_info()` and `no_cache()` leave them out. `other` holds the members
of a result or capability set that the protocol does not define. Session revisions do
not define `resultType`, so read their results with `session_result`, as the clients do.

The `2025-11-25` task types are codecs only: `McpServer` runs no tasks and ignores a
request's `task`, as the protocol asks of a server that declares no task capability.
To use a peer's tasks, send `task` in the params and `tasks/get`, `tasks/result`,
`tasks/list` and `tasks/cancel` with `client.request_raw`.
`InputRequiredResult` is the unfinished result of a multi round-trip request, which
`CallToolParams.input_responses` and `request_state` answer. A sampling message holds
a list of `SamplingBlock`: ordinary content, a tool use or a tool result.

Use Hirsel 0.6.0 or later. Add the package from GitHub with an explicit authority ceiling:

```sh
hirsel add github:hirsel-lang/mcp --allow Net,Clock,Random,Stdout,Stdin,Tasks,Secret,Dir,Stderr
```

Then build a server or client:

```hirsel
pub fn main(input: Stdin, output: Stdout) -> Result[(), Exit] waits {
    let mut srv = mcp.mcp.new_server("my-server", "1.0.0")
    let _ = result.unwrap(mcp.server.register_tool(
        mut srv,
        mcp.types.Tool(
            name: string.from("echo"),
            title: Some(string.from("Echo")),
            description: Some(string.from("Echoes input text")),
            input_schema: mcp.types.empty_input_schema(),
            output_schema: None,
            annotations: None,
            icons: None,
            execution: None,
            meta: None,
        ),
        fn(args: Map[String, json_value.JsonValue], mut ctx: mcp.server.RequestContext) -> Result[
            mcp.types.CallToolResult, mcp.errors.ProtocolError] waits {
            let msg = match json_value.obj_get_str(args, "message") {
                Some(take s) => take s,
                None => string.from(""),
            }
            mcp.server.report_progress(mut ctx, 1.0, Some(1.0), None)?
            Ok(mcp.types.call_tool_text(msg))
        },
    ))
    let _ = mcp.server.serve_stdio(mut srv, input, output)
    Ok(())
}
```

### Tool-handler context

A tool handler gets the call's `RequestContext`, as a TS SDK handler gets
`RequestHandlerExtra`. Through it the handler can:

- read `request_id`, `client_capabilities` and `cancelled`;
- emit `log` messages, filtered by the session's `logging/setLevel`;
- call `report_progress`, which does nothing when the caller sent no `progressToken`;
- `send_notification`;
- ask the client with `send_request`, `create_message` (sampling) or `elicit`.

`create_message` and `elicit` refuse with `missing_required_client_capability`
when the client did not advertise sampling, or the requested elicitation mode.
Sampling with `tools` or `tool_choice` also needs a client that declared `sampling.tools`.
Over Streamable HTTP, a `tools/call` in a stateful SSE session gets a live SSE
response, so the client sees the context's messages before the result. Over stdio
and in-memory transports they go on the same channel. In JSON-response or
stateless mode there is no stream: notifications are dropped and requests to the
client fail.

The `StreamableHttpClient` answers elicitation through
`http_client_set_elicitation_handler(mut cl, tasks, handler)`. That call
advertises form and URL elicitation, and after connect it keeps the session's
standalone SSE stream open. When the user accepts a form, both clients fill in
every field the handler left out that has a schema `default` (SEP-1034).

## Mounting MCP on an application HTTP router

The server accepts both Streamable HTTP session and per-request clients on the
same endpoint. At 2026-07-28, requests carry their own version, identity and
capabilities, and clients can use `server/discover` and `subscriptions/listen`.
Clients using a 2025 revision send `initialize`, then
`notifications/initialized`, and attach the assigned `Mcp-Session-Id` to later
requests. Sessions end at their configured lifetime or on HTTP DELETE.
The server returns HTTP 404 for requests on unknown or ended sessions.
[MCP specification](https://modelcontextprotocol.io/specification/2026-07-28)

The client speaks 2026-07-28 and the Streamable HTTP session revisions
2025-11-25, 2025-06-18 and 2025-03-26. The table in `rpc.supported` drives the
server's per-request advertisements, the client's offer and its session
validation. `streamable_http.connect` follows the 2026-07-28 backward-compatibility rules:

1. It probes with a `server/discover` request at 2026-07-28.
   - A reply means the server serves requests statelessly at that revision.
   - A -32020, -32021 or -32022 error comes from a 2026-07-28 server.
     A -32022 error's `supported` list chooses the version.
   - Any other JSON-RPC error, or a 400, 404 or 405 without one, falls back
     to `initialize` at the newest session revision in the table.
2. The server answers with its chosen session revision. The client checks it
   against the session entries, sends `notifications/initialized` and expects 202.

The `Session` keeps the version and the `Mcp-Session-Id` from the initialize
response. Every later request sends them as `MCP-Protocol-Version` and
`Mcp-Session-Id`. A 404 on a request that carried a session ID is
`SessionExpired`, and the caller calls `connect` again. Per-request `_meta`,
`Mcp-Method`, `Mcp-Name` and `Mcp-Param-*` belong to 2026-07-28 only.
Every call returns a `Reply` with the HTTP status, all response headers (`reply_header`
looks one up) and the result. The router client does not open the GET stream,
resume with `Last-Event-ID` or use the HTTP+SSE transport.
[2025-11-25 transports](https://modelcontextprotocol.io/specification/2025-11-25/basic/transports)

### Request identity and mounting (SPEC-RULE-1128)

Each mounted POST, GET and DELETE checks the Origin allowlist and verifies the
credential on that request before touching a session or dispatching an RPC.
Supply a verifier of type
`fn(Option[String], App) -> Option[server.Admitted[Ctx]] waits`.
It receives the bearer from Authorization or the decoded `token` query
parameter. Missing credentials reach the verifier as `None`. A public
endpoint may admit an anonymous caller. Malformed or multiple credentials and
a verifier refusal return HTTP 401 with the server's `challenge` as
`WWW-Authenticate` (`Bearer` unless `mount_bearer` set it). Session IDs and
progress tokens play no part in verification. Use verified HTTPS when sending
credentials.

An `Admitted` carries the caller's `principal` bytes and the tool context.
A session belongs to the principal whose request opened it. A request from
any other principal gets HTTP 404 for that session, as if it did not exist,
and cannot end it. A public endpoint's callers share one principal (empty
bytes).

### Mount on a Runner Place

Use `server.mount_place` with the Place's raw router and put the factory from
`server.place_endpoint` in `PlaceHttp.app`. Start the MCP session registry and
tool catalog once before serving the Place. MCP and the Place's other routes
share the Front listener.

The mount requires an Authorization bearer and uses the Place's configured
bind mint and binder. Tools receive the verified `store.Caller` through
`server.context`, and the session registry keys access by that Caller's issuer
and subject. Runner checks binding expiry and revocation when releasing stream
output.

### Bearer JWT admission

`server.mount_bearer` makes an endpoint an OAuth protected resource
(MCP Authorization 2025-06-18, RFC 9728) whose tokens a jwtbind verifier
checks. The jwtbind issuer's `aud` is the resource identifier: an absolute
http(s) URL with no query or fragment.

- The endpoint is mounted at the path of `aud`. The RFC 9728 metadata
  document is mounted at `/.well-known/oauth-protected-resource` followed by
  that path. For `https://mcp.example/mcp` the document is at
  `/.well-known/oauth-protected-resource/mcp`.
- The document lists `resource`, which is `aud`, and `authorization_servers`,
  which is the issuer's `iss`.
- Every 401 carries
  `WWW-Authenticate: Bearer resource_metadata="<document URL>"`.
- jwtbind refuses a token whose `aud` is not this resource (RFC 8707). It
  also refuses another `iss`, an expired token, an unknown `kid` and a bad
  signature.
- A token jwtbind binds becomes the principal: the issuer byte followed by
  `sub`. Sessions are bound to it.

Use `server.Bearer(grant: jwtbind.share_public(grant), app, admit)` as each
connection's state, and `server.bearer` as the verifier. Route the endpoint to
`server.handle`, and the document to `server.protected_resource`.

`admit` has the shape `fn(jwtbind.Verified, App) -> Option[Ctx] waits`. It
runs only after jwtbind has checked the signature, issuer, audience and
lifetime, and receives the bound `store.Caller`, the expiry and the whole
verified claims object; custom claims, such as a grant id, are read from
`claims.json`. It may wait: an `App` holding `Tasks`, `Net` or a channel to a
policy task can ask a policy service before answering. `None` refuses the
request with the same 401 and challenge as a refused token.

Build a tool with `server.tool(name, description, format, annotations, handler)`.
Supply a `std.json.Format[A]`, such as one from
`std.json.interop(IgnoreUnknown)`. The format
produces the advertised input schema and decodes each call. An omitted
`arguments` member is decoded as an empty object. If decoding fails, the
server returns JSON-RPC `-32602` with the decoder's path and reason before
running the handler.

A `Streamed` handler takes `(String, A, mut server.Call, Clock, server.Caller[Ctx])`.
An `Immediate` handler takes `(String, A, server.Caller[Ctx])`. The string is the
dispatched tool name. Only the server can
construct a Caller. `server.context(caller)` borrows the verifier's result,
which can include an account identity and the handles that account may use.
Every progress step of the invocation receives the same caller. Keep mutable
per-call state in `call.scratch`.

Start the bounded session registry with `sessions.start` and the server's tool
catalog with `server.catalog`, and keep both owners alive while serving. Register the three methods with `server.mount` on the
application's router. Its handler delegates to `server.handle` with the
connection's MCP endpoint. In the application's connection factory,
`server.connection` creates that endpoint, sharing the registry and catalog,
and its private invocation channel.
Keep its receiver with this connection's supervisor state. On stream
admission, `server.promote` takes the verified invocation from that receiver.
Pass it and the admitted stream work to `server.drive`. Other routes may
supply their own stream context and driver. HTTP owns stream admission,
cancellation and backpressure. MCP-only listeners can pass the same routes
and verifier to `server.serve` (plaintext HTTP), `server.serve_https`
(TLS 1.3 with a `std.https.Server` and `cfg.refuse_max == 0`), or
`server.serve_unix` (same-host Unix domain socket via `std.http.UnixIngress`), which install
these hooks. Use `server.serve_https` with `streamable_http` `Https` endpoints
when authenticating with `Secret` bearer tokens over TLS, or `server.serve_unix`
with `server.mount_local`/`server.handle_local` and `streamable_http.unix_endpoint`
for same-host authenticated MCP:

- Server keys registered through `local_auth.key` are narrowed to `verify` only
  and checked alongside `std.http.TransportPeer.UnixPeer`, a bounded wall-clock
  skew window, and a bounded fail-closed replay guard (`local_auth.start_verifier`).
- Clients pass their `mac`-capable `Secret` as `bearer` with `streamable_http.unix_endpoint`
  under `Net(UnixRoot/UnixConnect)`. Raw credential bytes never appear on the wire,
  in configuration, or in diagnostics.
- Plain TCP (`Plain` with `Some(Secret)`) remains refused with `Write(Denied)` before
  any byte is sent.

Streamed handlers may yield progress steps before a final text result or tool
error. Resource handlers return text. A fixed catalog takes a function returning
its tools. Use `server.dynamic(load, catalog_bytes, arguments_bytes)` for a
caller-specific catalog. Both `tools/list` and `tools/call` rebuild the catalog
within its byte budget using the caller admitted on that request. A call to a
tool absent from that caller's catalog gets the unknown-tool error.

A shared watched catalog (`server.watched`) loads its tools from a file
below a directory grant. Each server keeps one copy in the catalog task:
`tools/call`, `tools/list` and every `subscriptions/listen` stream read it.
Every read stats the file. A change to the inode, size or modification
time causes the next read to reload it.
A `subscriptions/listen` client can opt into changes to that catalog.

Use `streamable_http.call` for discovery, listing and resource reads. Read tool
definitions with `metadata.tools`, then pass a selected definition to
`streamable_http.call_tool` so annotated arguments appear in `Mcp-Param-*` headers.
`metadata.tools` returns the valid definitions in `tools`. Each malformed one
goes to `rejected` as a `Malformed` naming the tool and the dotted field path,
such as `inputSchema.properties.q.x-mcp-header`. A bad definition never hides
the valid ones, and it is never dropped silently.
A notice callback can stop the current SSE stream by returning false.

The `Session` keeps one connection open between requests, so pass it as `mut session` and reuse it
for every request to that server. A request that fails after it was sent is never sent again.

The router endpoint covers discovery, tool listing and calls, resource listing
and reads, progress, cancellation, tool-list subscriptions and bearer
admission as an OAuth protected resource. Use the SDK server for prompts,
sampling, elicitation and resource subscriptions.

## Testing against the TypeScript SDK

### Pure Hirsel Unit & Integration Tests

```sh
hirsel check
hirsel test . --all
hirsel pack -o /tmp/hirsel-mcp.hpkg
```

### Live Differential & Interoperability Regression Suite

`conformance/` compiles a Hirsel harness package (which consumes `hirsel.ai/mcp` as a real Hirsel package dependency) and runs side-by-side differential and live cross-SDK tests against the real official `@modelcontextprotocol/core`, `@modelcontextprotocol/client`, and `@modelcontextprotocol/server` packages:

1. **Differential Oracle** — compares `UriTemplate` (`isTemplate`, `expand`, `match`), `JSONRPCMessageSchema`, `ProtocolError.fromError`, `isJsonContentType`, and `ReadBuffer` directly between Hirsel and the official TypeScript SDK.
2. **Stdio Interop (TS Client ↔ Hirsel Server)** — official `StdioClientTransport` + `Client` talking to Hirsel `McpServer`.
3. **Stdio Interop (Hirsel Client ↔ TS Server)** — Hirsel `Client` talking to official TS `McpServer` over `StdioServerTransport`.
4. **Streamable HTTP Interop (TS Client ↔ Hirsel Server)** — official `StreamableHTTPClientTransport` talking to Hirsel `StreamableHttpServer` in `sse`, `json`, and `resumable` modes, plus side-by-side HTTP error status code parity (`400`, `404`, `405`, `406`, `415`).
5. **Streamable HTTP Interop (Hirsel Client ↔ TS Server)** — Hirsel `StreamableHttpClient` talking to official TS `WebStandardStreamableHTTPServerTransport` in both SSE and JSON modes.
6. **Tool-handler context** — the official TS client calls the progress, logging, sampling and elicitation tools on the Hirsel `everything` server and on a TS `McpServer` that uses the SDK's handler context. The progress (through the call's own token), the log messages in order, the nested requests and the results must be identical.
7. **Session lifecycle and `Last-Event-ID` replay** — one scripted raw-HTTP session against the Hirsel server and the official transport with an event store; the two must agree on replay, unknown event and session IDs, rejected requests and `DELETE`.
8. **Official conformance suite** — `conformance/official.ts` runs every server scenario for MCP `2025-11-25` against the harness's `everything` server and the corresponding non-auth client scenarios against the Hirsel client. Each scenario requires at least one SUCCESS and zero FAILURE or WARNING checks. SSE polling also requires a SUCCESS for disconnect and resume. The script prints `executed N/M` for each side and fails on any red or missing scenario.
9. **Failures over live transports** — over stdio and HTTP, in both directions: tool errors, a client that never granted elicitation, a dial outside the `Net` grant, cancelled and timed-out calls, and connections dropped mid-call. Cancellation and resumption over HTTP must match the official transport.
10. **Router endpoint** — the official client and server at revision `2026-07-28` against `conformance/router_harness`: discovery, bearer admission, tool errors, refused dials, progress, cancellation, dropped calls, resources and subscriptions.
11. **2025-11-25 schema** — fills every definition of the published schema with each member and alternative it allows, and compares what the codecs write back.
12. **Specification examples** — reads each example in `conformance/spec-examples.json`, copied from the `2026-07-28` schema, with the library's codecs and compares what they write back with the example as JSON.

The engine behind `streamable_http.start_server` takes a `ServerFactory` and builds one `McpServer` with its own event store per session, up to `HttpServerConfig.max_sessions`. An `initialize` past the limit ends the session that has been idle longest, whose next request gets HTTP 404, but only one with no running call or open stream and no use for five minutes. Otherwise it gets HTTP 503 with `Retry-After`. With `enable_resumability`, a session keeps up to `max_session_event_bytes` of its events (1 MiB by default) and the server up to `max_event_bytes` in all (4 MiB), dropping the oldest first; `Last-Event-ID` replays everything after an event that is still kept, and gets HTTP 400 for one that is not. A stateless server keeps no events.

Run both suites the way `.github/workflows/conformance.yml` does, with a package store built
from `hirsel.lock`:

```sh
hirsel build conformance/hirsel_harness --frozen --package-store STORE -o conformance/hirsel_harness/hirsel-mcp-harness
hirsel build conformance/router_harness --frozen --package-store STORE -o conformance/router_harness/router-mcp-harness
cd conformance && pnpm install --frozen-lockfile && pnpm test && node official.ts
```
