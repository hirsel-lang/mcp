# Speed against the official Go SDK

`workload.json` is a `hirsel-perf` workload. It serves fifty tools over stdio with this package
and with [go-sdk](https://github.com/modelcontextprotocol/go-sdk) 1.9.1, through its
`Server.AddTool`. One client, in `go/`, drives both servers and checks the id and
the content of every reply.

| Row | Requests |
| --- | --- |
| `mcp-small` | 5,000 short `tools/call`, each sent after the last reply |
| `mcp-pipelined` | 10,000 short `tools/call`, with 32 waiting at a time |
| `mcp-large` | 200 `tools/call` that return about 64 KB of text |
| `mcp-list` | 300 `tools/list` |

`server_cpu_ns` and `server_peak_rss` are the server process alone. `case_ns` also includes the
client, and swings more on a shared machine.

Setup builds `go/` in a pinned Go image, checked against `go.sum`, and each row runs under
Bubblewrap without a network. With the `hirsel-perf` bundle, on an idle Linux machine:

```sh
./run --prepare --workload PATH/bench --rows mcp
./run --measure --workload PATH/bench --rows mcp
```

`hirsel/` depends on a committed revision of this package, not on the files beside it. To
measure another one, run `hirsel add "git+https://github.com/hirsel-lang/mcp#REV"` in a
copy of `hirsel/` outside this repository, with `pinned.lock` renamed to `hirsel.lock`, and copy
both files back. The lock has another name here because `hirsel/` is not a member of the
workspace around it, and Hirsel refuses to read such a lock in place.

The lock names the toolchain's own h2 release (4.3.4). If setup reports a stale lock, the
bundle carries another toolchain: run its `toolchain/hirsel lock hirsel` in a copy of `bench/`
and pass that copy as the workload.
