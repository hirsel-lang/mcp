# hirsel-mcp (`hirsel.ai/mcp`)

A specification-accurate **Model Context Protocol (MCP)** SDK implemented in pure [Hirsel](https://hirsel.ai), modeled directly on the official [MCP TypeScript SDK](https://github.com/modelcontextprotocol/typescript-sdk) (`@modelcontextprotocol/core`, `@modelcontextprotocol/client`, `@modelcontextprotocol/server` v2.4.0).

## Features

- **100% Pure Hirsel Library Package** (`hirsel.ai/mcp@0`) — packable with `hirsel pack`, auditable with `hirsel audit`, and directly consumable as a Hirsel package dependency.
- **Full MCP Wire Protocol & Dual-Era Support**:
  - Legacy handshake era (`2025-11-25`, `2025-06-18`, `2025-03-26`, `2024-11-05`, `2024-10-07`) via `initialize` + `notifications/initialized`
  - Modern era (`2026-07-28`) protocol-era helpers, reserved `_meta` keys, and `server/discover`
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
| `json_value` | `src/json_value.hirsel` | Owned JSON AST, parser (`std.json.parse_tree`), writer, equality, element budget counter |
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
| `mcp` | `src/mcp.hirsel` | Top-level convenience constructors |

## Usage

Use a Hirsel toolchain with package content v5 support. Add the package from GitHub with an explicit authority ceiling:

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
            meta: None,
        ),
        fn(args: Map[String, mcp.json_value.JsonValue]) -> Result[mcp.types.CallToolResult, mcp.errors.ProtocolError] {
            let msg = match mcp.json_value.obj_get_str(args, "message") {
                Some(take s) => take s,
                None => string.from(""),
            }
            Ok(mcp.types.call_tool_text(msg))
        },
    ))
    let _ = mcp.server.serve_stdio(mut srv, input, output)
    Ok(())
}
```

## Testing & Regression Verification Against Official TypeScript SDK

### Pure Hirsel Unit & Integration Tests

```sh
hirsel check
hirsel test
hirsel pack -o /tmp/hirsel-mcp.hpkg
```

### Live Differential & Interoperability Regression Suite

`conformance/` compiles a Hirsel harness package (which consumes `hirsel.ai/mcp` as a real Hirsel package dependency) and runs side-by-side differential and live cross-SDK tests against the real official `@modelcontextprotocol/core`, `@modelcontextprotocol/client`, and `@modelcontextprotocol/server` packages:

1. **Differential Oracle** — compares `UriTemplate` (`isTemplate`, `expand`, `match`), `JSONRPCMessageSchema`, `ProtocolError.fromError`, `isJsonContentType`, and `ReadBuffer` directly between Hirsel and the official TypeScript SDK.
2. **Stdio Interop (TS Client ↔ Hirsel Server)** — official `StdioClientTransport` + `Client` talking to Hirsel `McpServer`.
3. **Stdio Interop (Hirsel Client ↔ TS Server)** — Hirsel `Client` talking to official TS `McpServer` over `StdioServerTransport`.
4. **Streamable HTTP Interop (TS Client ↔ Hirsel Server)** — official `StreamableHTTPClientTransport` talking to Hirsel `StreamableHttpServer` in `sse`, `json`, and `resumable` modes, plus side-by-side HTTP error status code parity (`400`, `404`, `405`, `406`, `415`).
5. **Streamable HTTP Interop (Hirsel Client ↔ TS Server)** — Hirsel `StreamableHttpClient` talking to official TS `WebStandardStreamableHTTPServerTransport` in both SSE and JSON modes.

Run everything with one command:

```sh
./conformance/run.sh
```
