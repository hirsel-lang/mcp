// The client that drives both servers over stdio, and the Go server.
// usage: bench serve | bench CASE COUNT WINDOW SERVER ARG...
package main

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func must(err error) {
	if err != nil {
		panic(err)
	}
}

const tools = 50

func serve() {
	server := mcp.NewServer(&mcp.Implementation{Name: "bench", Version: "1"}, nil)
	schema := json.RawMessage(`{"type":"object","properties":{"message":{"type":"string"}},"required":["message"]}`)
	for i := 0; i < tools; i++ {
		server.AddTool(&mcp.Tool{Name: fmt.Sprintf("echo_%02d", i), Description: "Returns the message it is given", InputSchema: schema},
			func(_ context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
				var in struct {
					Message string `json:"message"`
				}
				if err := json.Unmarshal(req.Params.Arguments, &in); err != nil {
					return nil, err
				}
				return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: in.Message}}}, nil
			})
	}
	must(server.Run(context.Background(), &mcp.StdioTransport{}))
}

type reply struct {
	ID     int             `json:"id"`
	Error  json.RawMessage `json:"error"`
	Result struct {
		Tools   []struct{ Name string } `json:"tools"`
		Content []struct{ Text string } `json:"content"`
	} `json:"result"`
}

func main() {
	if os.Args[1] == "serve" {
		serve()
		return
	}
	name := os.Args[1]
	count, err := strconv.Atoi(os.Args[2])
	must(err)
	window, err := strconv.Atoi(os.Args[3])
	must(err)
	message := map[string]string{"small": "The quick brown fox says \"hello\" to the café.",
		"large": strings.Repeat("A line of an ordinary file, with \"quotes\" and a tab\t.\n", 1200), "list": ""}[name]
	quoted, err := json.Marshal(message)
	must(err)

	cmd := exec.Command(os.Args[4], os.Args[5:]...)
	cmd.Stderr = os.Stderr
	in, err := cmd.StdinPipe()
	must(err)
	out, err := cmd.StdoutPipe()
	must(err)
	must(cmd.Start())
	lines := bufio.NewReaderSize(out, 1<<20)
	read := func() reply {
		line, err := lines.ReadBytes('\n')
		must(err)
		var r reply
		must(json.Unmarshal(line, &r))
		if r.Error != nil {
			panic(string(line))
		}
		return r
	}
	_, err = in.Write([]byte(`{"jsonrpc":"2.0","id":0,"method":"initialize","params":{"protocolVersion":"2025-11-25","capabilities":{},"clientInfo":{"name":"bench","version":"1"}}}` + "\n"))
	must(err)
	read()
	_, err = in.Write([]byte(`{"jsonrpc":"2.0","method":"notifications/initialized"}` + "\n"))
	must(err)

	slots := make(chan struct{}, window)
	start := time.Now()
	go func() {
		for i := 1; i <= count; i++ {
			slots <- struct{}{}
			line := fmt.Sprintf(`{"jsonrpc":"2.0","id":%d,"method":"tools/call","params":{"name":"echo_%02d","arguments":{"message":%s}}}`+"\n", i, i%tools, quoted)
			if name == "list" {
				line = fmt.Sprintf(`{"jsonrpc":"2.0","id":%d,"method":"tools/list"}`+"\n", i)
			}
			if _, err := in.Write([]byte(line)); err != nil {
				panic(err)
			}
		}
	}()
	seen := make([]bool, count+1)
	good := 0
	for i := 0; i < count; i++ {
		r := read()
		<-slots
		if r.ID < 1 || r.ID > count || seen[r.ID] {
			panic("wrong id")
		}
		seen[r.ID] = true
		if name == "list" && len(r.Result.Tools) == tools || name != "list" && len(r.Result.Content) == 1 && r.Result.Content[0].Text == message {
			good++
		}
	}
	ns := time.Since(start).Nanoseconds()
	// ru_maxrss would start from this process's own size, so ask for the server's high-water mark.
	status, err := os.ReadFile(fmt.Sprintf("/proc/%d/status", cmd.Process.Pid))
	must(err)
	var rss int64
	for _, field := range strings.Split(string(status), "\n") {
		if n, ok := strings.CutPrefix(field, "VmHWM:"); ok {
			rss, err = strconv.ParseInt(strings.TrimSpace(strings.TrimSuffix(n, "kB")), 10, 64)
			must(err)
		}
	}
	must(in.Close())
	must(cmd.Wait())
	u := cmd.ProcessState.SysUsage().(*syscall.Rusage)
	fmt.Printf("{\"case\":%q,\"count\":%d,\"window\":%d,\"ns\":%d,\"good\":%d,\"server_cpu_ns\":%d,\"server_rss\":%d}\n",
		name, count, window, ns, good, u.Utime.Nano()+u.Stime.Nano(), rss*1024)
}
