import assert from 'node:assert/strict';
import { spawn, type ChildProcess } from 'node:child_process';
import http from 'node:http';
import net from 'node:net';
import path from 'node:path';
import readline from 'node:readline';
import { after, before, describe, it } from 'node:test';
import { fileURLToPath } from 'node:url';

import { Client, StreamableHTTPClientTransport } from '@modelcontextprotocol/client';
import { StdioClientTransport } from '@modelcontextprotocol/client/stdio';
import { JSONRPCMessageSchema } from '@modelcontextprotocol/core';
import {
    isJsonContentType,
    McpServer,
    MissingRequiredClientCapabilityError,
    ProtocolError,
    ProtocolErrorCode,
    ReadBuffer,
    ResourceNotFoundError,
    ResourceTemplate,
    UnsupportedProtocolVersionError,
    UriTemplate,
    UrlElicitationRequiredError,
    WebStandardStreamableHTTPServerTransport,
    type EventStore
} from '@modelcontextprotocol/server';
import type { JSONRPCMessage } from '@modelcontextprotocol/core';
import { StdioServerTransport } from '@modelcontextprotocol/server/stdio';
import * as z from 'zod/v4';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const HARNESS_BIN = path.join(__dirname, 'hirsel_harness', 'hirsel-mcp-harness');

// ============================================================================
// Persistent Hirsel Oracle Helper
// ============================================================================

class HirselOracle {
    private proc: ChildProcess;
    private rl: readline.Interface;
    private waiters: Array<(line: string) => void> = [];

    constructor() {
        this.proc = spawn(HARNESS_BIN, ['oracle'], { stdio: ['pipe', 'pipe', 'pipe'] });
        this.rl = readline.createInterface({ input: this.proc.stdout! });
        this.rl.on('line', line => {
            const w = this.waiters.shift();
            if (w) w(line);
        });
    }

    async query<T = Record<string, unknown>>(payload: Record<string, unknown>): Promise<T> {
        const linePromise = new Promise<string>(resolve => {
            this.waiters.push(resolve);
        });
        this.proc.stdin!.write(JSON.stringify(payload) + '\n');
        const line = await linePromise;
        return JSON.parse(line) as T;
    }

    close(): void {
        this.rl.close();
        this.proc.stdin?.end();
        this.proc.kill();
    }
}

// ============================================================================
// Helper: Start Hirsel HTTP Server
// ============================================================================

async function startHirselHttpServer(
    mode: 'sse' | 'json' | 'stateless-json' | 'resumable' | 'everything',
    fixedPort = 0
): Promise<{
    port: number;
    url: URL;
    stop: () => Promise<void>;
}> {
    const proc = spawn(HARNESS_BIN, ['http-server', String(fixedPort), mode], { stdio: ['pipe', 'pipe', 'pipe'] });
    const port = await new Promise<number>((resolve, reject) => {
        const rl = readline.createInterface({ input: proc.stdout! });
        const timer = setTimeout(() => reject(new Error(`Timed out waiting for Hirsel HTTP server (${mode})`)), 10_000);
        rl.on('line', line => {
            const m = /^PORT=(\d+)$/.exec(line.trim());
            if (m) {
                clearTimeout(timer);
                rl.close();
                resolve(Number(m[1]));
            }
        });
        proc.once('exit', code => {
            clearTimeout(timer);
            reject(new Error(`Hirsel HTTP server exited early with code ${code}`));
        });
    });

    return {
        port,
        url: new URL(`http://127.0.0.1:${port}/mcp`),
        stop: async () => {
            proc.stdin?.end();
            await new Promise<void>(resolve => {
                proc.once('exit', () => resolve());
                setTimeout(() => {
                    proc.kill();
                    resolve();
                }, 1500);
            });
        }
    };
}

// ============================================================================
// Helper: Create Official TypeScript SDK Reference Server
// ============================================================================

function createReferenceTsServer(): McpServer {
    const server = new McpServer(
        { name: 'ts-reference-server', version: '2.4.0' },
        { instructions: 'Official TS SDK reference server' }
    );

    server.registerTool(
        'add',
        {
            description: 'Adds two numbers',
            inputSchema: { a: z.number(), b: z.number() }
        },
        async ({ a, b }) => ({
            content: [{ type: 'text', text: String(a + b) }]
        })
    );

    server.registerResource(
        'hello',
        'file:///hello.txt',
        { mimeType: 'text/plain', description: 'Hello file' },
        async uri => ({
            contents: [{ uri: uri.href, mimeType: 'text/plain', text: 'Hello from TS SDK!' }]
        })
    );

    server.registerResource(
        'user-profile',
        new ResourceTemplate('users://{id}/profile', { list: undefined }),
        { mimeType: 'application/json' },
        async (uri, variables) => ({
            contents: [{ uri: uri.href, mimeType: 'application/json', text: JSON.stringify({ userId: variables.id }) }]
        })
    );

    server.registerPrompt(
        'summarize',
        {
            description: 'Summarizes a topic',
            argsSchema: { topic: z.string() }
        },
        async ({ topic }) => ({
            description: 'Summary prompt',
            messages: [{ role: 'user', content: { type: 'text', text: `TS Summarize: ${topic}` } }]
        })
    );

    return server;
}

// ============================================================================
// Helper: Start Official TS SDK Streamable HTTP Server on Node http
// ============================================================================

// The SDK's EventStore contract over one ordered list, with the optional event-id lookup
// (an unknown id is refused with 400): replay sends the events of the named event's stream
// that were stored after it.
function memoryEventStore(): EventStore {
    const events: Array<{ eventId: string; streamId: string; message: JSONRPCMessage }> = [];
    return {
        async storeEvent(streamId, message) {
            const eventId = `${streamId}_${events.length}`;
            events.push({ eventId, streamId, message });
            return eventId;
        },
        async getStreamIdForEventId(eventId) {
            return events.find(e => e.eventId === eventId)?.streamId;
        },
        async replayEventsAfter(lastEventId, { send }) {
            const at = events.findIndex(e => e.eventId === lastEventId);
            if (at < 0) return '';
            const { streamId } = events[at];
            for (const e of events.slice(at + 1)) {
                if (e.streamId === streamId && Object.keys(e.message).length > 0) await send(e.eventId, e.message);
            }
            return streamId;
        }
    };
}

async function startReferenceTsHttpServer(
    enableJsonResponse: boolean,
    resumable = false,
    makeServer: () => McpServer = createReferenceTsServer
): Promise<{
    port: number;
    stop: () => Promise<void>;
}> {
    const mcpServer = makeServer();
    const transport = new WebStandardStreamableHTTPServerTransport({
        sessionIdGenerator: () => crypto.randomUUID(),
        enableJsonResponse,
        ...(resumable ? { eventStore: memoryEventStore(), retryInterval: 1000 } : {})
    });
    await mcpServer.connect(transport);

    const server = http.createServer(async (req, res) => {
        const chunks: Buffer[] = [];
        for await (const chunk of req) {
            chunks.push(Buffer.from(chunk));
        }
        const body = chunks.length > 0 ? Buffer.concat(chunks) : undefined;
        const headers = new Headers();
        for (const [k, v] of Object.entries(req.headers)) {
            if (typeof v === 'string') headers.set(k, v);
            else if (Array.isArray(v)) headers.set(k, v.join(', '));
        }
        const webReq = new Request(`http://127.0.0.1${req.url ?? '/mcp'}`, {
            method: req.method,
            headers,
            body: req.method === 'GET' || req.method === 'HEAD' || req.method === 'DELETE' ? undefined : body
        });
        const webResp = await transport.handleRequest(webReq);
        res.statusCode = webResp.status;
        webResp.headers.forEach((value, key) => {
            res.setHeader(key, value);
        });
        if (webResp.body) {
            const reader = webResp.body.getReader();
            while (true) {
                const { done, value } = await reader.read();
                if (done) break;
                res.write(Buffer.from(value));
            }
        }
        res.end();
    });

    await new Promise<void>(resolve => server.listen(0, '127.0.0.1', () => resolve()));
    const addr = server.address();
    if (!addr || typeof addr === 'string') throw new Error('Failed to bind TS HTTP server');

    return {
        port: addr.port,
        stop: async () => {
            await transport.close();
            await new Promise<void>(resolve => server.close(() => resolve()));
        }
    };
}

// ============================================================================
// Suite 1: Differential Oracle (Hirsel vs Official TS SDK)
// ============================================================================

describe('Differential Oracle: Hirsel vs Official TypeScript SDK', () => {
    let oracle: HirselOracle;

    before(() => {
        oracle = new HirselOracle();
    });

    after(() => {
        oracle.close();
    });

    it('matches UriTemplate.isTemplate on all cases', async () => {
        const cases = [
            '{foo}',
            '/users/{id}',
            'http://example.com/{path}/{file}',
            '/search{?q,limit}',
            '',
            'plain string',
            'http://example.com/foo/bar',
            '{}',
            '{ }',
            'file:///{+path}'
        ];
        for (const input of cases) {
            const tsVal = UriTemplate.isTemplate(input);
            const hRes = await oracle.query<{ result: boolean }>({ op: 'uri_is_template', input });
            assert.equal(hRes.result, tsVal, `isTemplate mismatch for ${JSON.stringify(input)}`);
        }
    });

    it('matches UriTemplate.expand on all RFC 6570 operators', async () => {
        const cases: Array<{ template: string; vars: Record<string, string | string[]> }> = [
            { template: 'http://example.com/users/{username}', vars: { username: 'fred' } },
            { template: '{x,y}', vars: { x: '1024', y: '768' } },
            { template: '{var}', vars: { var: 'value with spaces' } },
            { template: '{+path}/here', vars: { path: '/foo/bar' } },
            { template: 'X{#var}', vars: { var: '/test' } },
            { template: 'X{.var}', vars: { var: 'test' } },
            { template: 'X{/var}', vars: { var: 'test' } },
            { template: 'X{?var}', vars: { var: 'test' } },
            { template: 'X{&var}', vars: { var: 'test' } },
            { template: '{empty}', vars: {} },
            { template: '{empty}', vars: { empty: '' } },
            { template: '{a}{b}{c}', vars: { b: '2' } },
            { template: '/api/{version}/{resource}/{id}', vars: { version: 'v1', resource: 'users', id: '123' } },
            { template: '/search{?tags*}', vars: { tags: ['nodejs', 'typescript', 'testing'] } },
            { template: '/search{?q,page,limit}', vars: { q: 'test', page: '1', limit: '10' } }
        ];
        for (const c of cases) {
            const tsVal = new UriTemplate(c.template).expand(c.vars);
            const hRes = await oracle.query<{ ok: boolean; result: string }>({
                op: 'uri_expand',
                template: c.template,
                vars: c.vars
            });
            assert.equal(hRes.ok, true);
            assert.equal(hRes.result, tsVal, `expand mismatch for ${c.template}`);
        }
    });

    it('matches UriTemplate.match on all patterns and non-matches', async () => {
        const cases: Array<{ template: string; uri: string }> = [
            { template: 'http://example.com/users/{username}', uri: 'http://example.com/users/fred' },
            { template: '/users/{username}/posts/{postId}', uri: '/users/fred/posts/123' },
            { template: '/users/{username}', uri: '/posts/123' },
            { template: '{/list*}', uri: '/red,green,blue' },
            { template: '/api/{version}/{resource}/{id}', uri: '/api/v1/users/123' },
            { template: '/search{?q}', uri: '/search?q=test' },
            { template: '/search{?q,page}', uri: '/search?q=test&page=1' },
            { template: '/users/{id}', uri: '/users/123/extra' },
            { template: '/users/{id}', uri: '/users' }
        ];
        for (const c of cases) {
            const tsVal = new UriTemplate(c.template).match(c.uri);
            const hRes = await oracle.query<{ ok: boolean; result: Record<string, string | string[]> | null }>({
                op: 'uri_match',
                template: c.template,
                uri: c.uri
            });
            assert.equal(hRes.ok, true);
            assert.deepEqual(hRes.result, tsVal, `match mismatch for ${c.template} on ${c.uri}`);
        }
    });

    it('matches JSONRPCMessageSchema accept/reject decisions exactly', async () => {
        const cases = [
            '{"jsonrpc":"2.0","id":1,"method":"ping"}',
            '{"jsonrpc":"2.0","id":"abc","method":"tools/list","params":{"cursor":"1"}}',
            '{"jsonrpc":"2.0","method":"notifications/initialized"}',
            '{"jsonrpc":"2.0","id":1,"result":{}}',
            '{"jsonrpc":"2.0","id":1,"error":{"code":-32601,"message":"Method not found"}}',
            '{"jsonrpc":"1.0","id":1,"method":"ping"}',
            '{"jsonrpc":"2.0","id":1.5,"method":"ping"}',
            '{"jsonrpc":"2.0","id":1,"method":"ping","extra":true}',
            '{"jsonrpc":"2.0","id":1,"method":"ping","params":[1,2]}',
            '{"jsonrpc":"2.0","id":1,"result":"not-an-object"}',
            '{"jsonrpc":"2.0","result":{}}',
            '{"not":"jsonrpc"}',
            'not json at all'
        ];
        for (const raw of cases) {
            let tsValid = false;
            try {
                JSONRPCMessageSchema.parse(JSON.parse(raw));
                tsValid = true;
            } catch {
                tsValid = false;
            }
            const hRes = await oracle.query<{ valid: boolean }>({ op: 'decode_jsonrpc', raw });
            assert.equal(hRes.valid, tsValid, `JSONRPCMessageSchema mismatch for ${raw}`);
        }
    });

    it('matches ProtocolError.fromError classification exactly', async () => {
        const cases: Array<{ code: number; message: string; data?: unknown }> = [
            { code: ProtocolErrorCode.InvalidParams, message: 'Resource not found', data: { uri: 'file:///a' } },
            { code: ProtocolErrorCode.ResourceNotFound, message: 'Legacy not found', data: { uri: 'file:///a', extra: 1 } },
            { code: ProtocolErrorCode.InvalidParams, message: 'Bad uri', data: { uri: 'file:///a', reason: 'https' } },
            { code: ProtocolErrorCode.UnsupportedProtocolVersion, message: 'Unsupported', data: { requested: '2099-01-01', supported: ['2025-11-25'] } },
            { code: ProtocolErrorCode.UrlElicitationRequired, message: 'Auth', data: { elicitations: [] } },
            { code: ProtocolErrorCode.MissingRequiredClientCapability, message: 'Missing cap', data: { requiredCapabilities: { roots: {} } } },
            { code: ProtocolErrorCode.MethodNotFound, message: 'Method not found' }
        ];

        const tsClassName = (err: ProtocolError): string => {
            if (ResourceNotFoundError.isInstance(err)) return 'ResourceNotFoundError';
            if (UrlElicitationRequiredError.isInstance(err)) return 'UrlElicitationRequiredError';
            if (UnsupportedProtocolVersionError.isInstance(err)) return 'UnsupportedProtocolVersionError';
            if (MissingRequiredClientCapabilityError.isInstance(err)) return 'MissingRequiredClientCapabilityError';
            return 'ProtocolError';
        };

        for (const c of cases) {
            const tsErr = ProtocolError.fromError(c.code, c.message, c.data);
            const hRes = await oracle.query<{ class: string }>({
                op: 'classify_error',
                code: c.code,
                message: c.message,
                ...(c.data !== undefined ? { data: c.data } : {})
            });
            assert.equal(hRes.class, tsClassName(tsErr), `fromError mismatch for code=${c.code} data=${JSON.stringify(c.data)}`);
        }
    });

    it('matches isJsonContentType media-type parsing exactly', async () => {
        const cases = [
            'application/json',
            'Application/JSON; charset=utf-8',
            'application/json;',
            'text/plain; a=application/json',
            'application/json, text/plain',
            'text/event-stream',
            ''
        ];
        for (const header of cases) {
            const tsVal = isJsonContentType(header);
            const hRes = await oracle.query<{ result: boolean }>({ op: 'media_type_is_json', header });
            assert.equal(hRes.result, tsVal, `isJsonContentType mismatch for ${JSON.stringify(header)}`);
        }
    });

    it('matches ReadBuffer message framing behavior', () => {
        const rb = new ReadBuffer();
        rb.append(Buffer.from('debug noise\n{"jsonrpc":"2.0","method":"ping"}\n'));
        assert.deepEqual(rb.readMessage(), { jsonrpc: '2.0', method: 'ping' });
        assert.equal(rb.readMessage(), null);
    });

    it('matches SEP-986 validateToolName rules and exact warnings', async () => {
        const cases: Array<{ name: string; isValid: boolean; mustContain?: string }> = [
            { name: 'getUser', isValid: true },
            { name: 'DATA_EXPORT_v2.1', isValid: true },
            { name: 'a'.repeat(128), isValid: true },
            { name: '', isValid: false, mustContain: 'Tool name cannot be empty' },
            { name: 'a'.repeat(129), isValid: false, mustContain: 'Tool name exceeds maximum length of 128 characters (current: 129)' },
            { name: 'get user', isValid: false, mustContain: 'Tool name contains invalid characters: " "' },
            { name: 'user-ñame', isValid: false, mustContain: 'Tool name contains invalid characters: "ñ"' },
            { name: '-get-user', isValid: true, mustContain: 'Tool name starts or ends with a dash, which may cause parsing issues in some contexts' },
            { name: '.get.user.', isValid: true, mustContain: 'Tool name starts or ends with a dot, which may cause parsing issues in some contexts' }
        ];
        for (const c of cases) {
            const hRes = await oracle.query<{ isValid: boolean; warnings: string[] }>({
                op: 'validate_tool_name',
                name: c.name
            });
            assert.equal(hRes.isValid, c.isValid, `validateToolName isValid mismatch for ${JSON.stringify(c.name)}`);
            if (c.mustContain) {
                assert.ok(hRes.warnings.includes(c.mustContain), `Missing warning ${c.mustContain} in ${JSON.stringify(hRes.warnings)}`);
            } else {
                assert.equal(hRes.warnings.length, 0);
            }
        }
    });
});

// ============================================================================
// Suite 2: Live Stdio Interop — Official TS Client <-> Hirsel McpServer
// ============================================================================

describe('Live Stdio Interop: Official TS Client <-> Hirsel McpServer', () => {
    it('completes full MCP session over stdio', async () => {
        const transport = new StdioClientTransport({
            command: HARNESS_BIN,
            args: ['stdio-server']
        });
        const client = new Client({ name: 'ts-stdio-client', version: '1.0.0' });
        await client.connect(transport);

        try {
            assert.equal(client.getServerVersion()?.name, 'hirsel-conformance-server');
            assert.equal(client.getInstructions(), 'Hirsel MCP conformance server');

            // Ping
            await client.ping();

            // Tools list (disabled_tool excluded)
            const toolsRes = await client.listTools();
            assert.deepEqual(
                toolsRes.tools.map(t => t.name),
                ['add', 'echo', 'structured', 'fail_tool']
            );

            // Call add
            const addRes = await client.callTool({ name: 'add', arguments: { a: 17, b: 25 } });
            assert.equal(addRes.isError, undefined);
            assert.deepEqual(addRes.content, [{ type: 'text', text: '42' }]);

            // Call structured (auto-synthesizes JSON text content when content omitted)
            const structRes = await client.callTool({ name: 'structured', arguments: {} });
            assert.deepEqual(structRes.structuredContent, { status: 'ok', value: 42 });
            assert.equal(structRes.content.length, 1);
            assert.deepEqual(JSON.parse((structRes.content[0] as { text: string }).text), { status: 'ok', value: 42 });

            // Call fail_tool (application error with isError: true)
            const failRes = await client.callTool({ name: 'fail_tool', arguments: {} });
            assert.equal(failRes.isError, true);
            assert.deepEqual(failRes.content, [{ type: 'text', text: 'something went wrong' }]);

            // Unknown tool -> ProtocolError(-32602)
            await assert.rejects(
                () => client.callTool({ name: 'no_such_tool', arguments: {} }),
                err => ProtocolError.isInstance(err) && err.code === ProtocolErrorCode.InvalidParams
            );

            // Disabled tool -> ProtocolError(-32602)
            await assert.rejects(
                () => client.callTool({ name: 'disabled_tool', arguments: {} }),
                err => ProtocolError.isInstance(err) && err.code === ProtocolErrorCode.InvalidParams
            );

            // Resources list + read
            const resList = await client.listResources();
            assert.equal(resList.resources.length, 1);
            assert.equal(resList.resources[0]!.uri, 'file:///hello.txt');

            const readRes = await client.readResource({ uri: 'file:///hello.txt' });
            assert.equal(readRes.contents.length, 1);
            assert.equal((readRes.contents[0] as { text: string }).text, 'Hello world!');

            // Resource template list + templated read
            const tplList = await client.listResourceTemplates();
            assert.equal(tplList.resourceTemplates.length, 1);
            const tplRead = await client.readResource({ uri: 'users://99/profile' });
            assert.deepEqual(JSON.parse((tplRead.contents[0] as { text: string }).text), { userId: '99' });

            // Missing resource -> TS SDK reconstructs ResourceNotFoundError!
            await assert.rejects(
                () => client.readResource({ uri: 'file:///missing.txt' }),
                err => ResourceNotFoundError.isInstance(err) && err.uri === 'file:///missing.txt'
            );

            // Prompts list + get + missing required arg
            const promptsRes = await client.listPrompts();
            assert.equal(promptsRes.prompts.length, 1);
            assert.equal(promptsRes.prompts[0]!.name, 'summarize');

            const promptGet = await client.getPrompt({ name: 'summarize', arguments: { topic: 'MCP' } });
            assert.equal(promptGet.messages.length, 1);
            assert.deepEqual(promptGet.messages[0]!.content, { type: 'text', text: 'Summarize: MCP' });

            await assert.rejects(
                () => client.getPrompt({ name: 'summarize' }),
                err => ProtocolError.isInstance(err) && err.code === ProtocolErrorCode.InvalidParams
            );

            // Completions
            const comp = await client.complete({
                ref: { type: 'ref/prompt', name: 'summarize' },
                argument: { name: 'topic', value: 'hi' }
            });
            assert.deepEqual(comp.completion.values, ['hirsel', 'history']);

            // Logging setLevel
            await client.setLoggingLevel('warning');
        } finally {
            await client.close();
        }
    });
});

// ============================================================================
// Suite 3: Live Stdio Interop (Reverse) — Hirsel Client <-> Official TS McpServer
// ============================================================================

describe('Live Stdio Interop (Reverse): Hirsel Client <-> Official TS McpServer', () => {
    it('Hirsel Client completes full MCP session against Official TS SDK McpServer over stdio', async () => {
        const tsServer = createReferenceTsServer();
        const child = spawn(HARNESS_BIN, ['stdio-client'], { stdio: ['pipe', 'pipe', 'pipe'] });

        let stderrText = '';
        child.stderr!.on('data', chunk => {
            stderrText += chunk.toString('utf8');
        });

        const serverTransport = new StdioServerTransport(child.stdout!, child.stdin!);
        await tsServer.connect(serverTransport);

        const exitCode = await new Promise<number | null>(resolve => {
            child.once('exit', code => resolve(code));
        });
        await tsServer.close();

        assert.equal(exitCode, 0, `Hirsel stdio-client exited with ${exitCode}; stderr=${stderrText}`);
        const reportLine = stderrText.split('\n').find(l => l.startsWith('REPORT:'));
        assert.ok(reportLine, `Missing REPORT line in stderr: ${stderrText}`);
        const report = JSON.parse(reportLine.slice('REPORT:'.length));
        assert.equal(report.ok, true);
        assert.equal(report.serverName, 'ts-reference-server');
        assert.equal(report.toolCount, 1);
        assert.equal(report.addText, '42');
        assert.equal(report.resourceCount, 1);
        assert.equal(report.resourceText, 'Hello from TS SDK!');
        assert.equal(report.missingIsResourceNotFound, true);
        assert.equal(report.promptCount, 1);
        assert.equal(report.promptText, 'TS Summarize: Hirsel');
    });
});

// ============================================================================
// Suite 4: Live Streamable HTTP — Official TS Client <-> Hirsel HTTP Server
// ============================================================================

describe('Live Streamable HTTP Interop: Official TS Client <-> Hirsel HTTP Server', () => {
    for (const mode of ['sse', 'json', 'resumable'] as const) {
        it(`connects official StreamableHTTPClientTransport in ${mode} mode`, async () => {
            const srv = await startHirselHttpServer(mode);
            try {
                const transport = new StreamableHTTPClientTransport(srv.url);
                const client = new Client({ name: 'ts-http-client', version: '1.0.0' });
                await client.connect(transport);

                assert.ok(transport.sessionId, `Expected Mcp-Session-Id in ${mode} mode`);
                assert.equal(client.getServerVersion()?.name, 'hirsel-conformance-server');

                await client.ping();
                const tl = await client.listTools();
                assert.equal(tl.tools.length, 4);

                const addRes = await client.callTool({ name: 'add', arguments: { a: 20, b: 22 } });
                assert.deepEqual(addRes.content, [{ type: 'text', text: '42' }]);

                const readRes = await client.readResource({ uri: 'file:///hello.txt' });
                assert.equal((readRes.contents[0] as { text: string }).text, 'Hello world!');

                await transport.terminateSession();
                await client.close();

                // Verify session is actually terminated (HTTP 404)
                const afterResp = await fetch(srv.url, {
                    method: 'POST',
                    headers: {
                        Accept: 'application/json, text/event-stream',
                        'Content-Type': 'application/json',
                        'Mcp-Session-Id': transport.sessionId!,
                        'MCP-Protocol-Version': '2025-11-25'
                    },
                    body: JSON.stringify({ jsonrpc: '2.0', id: 99, method: 'ping' })
                });
                assert.equal(afterResp.status, 404);
            } finally {
                await srv.stop();
            }
        });
    }

    it('matches HTTP error status codes (405, 406, 415, 400) against official TS WebStandardStreamableHTTPServerTransport', async () => {
        const hirselSrv = await startHirselHttpServer('json');
        const tsSrv = await startReferenceTsHttpServer(true);
        const tsUrl = new URL(`http://127.0.0.1:${tsSrv.port}/mcp`);

        try {
            const probes: Array<{ name: string; init: RequestInit }> = [
                {
                    name: 'PUT unsupported method (405)',
                    init: { method: 'PUT' }
                },
                {
                    name: 'POST missing Accept (406)',
                    init: {
                        method: 'POST',
                        headers: { Accept: 'application/json', 'Content-Type': 'application/json' },
                        body: '{}'
                    }
                },
                {
                    name: 'POST non-JSON Content-Type (415)',
                    init: {
                        method: 'POST',
                        headers: { Accept: 'application/json, text/event-stream', 'Content-Type': 'text/plain' },
                        body: '{}'
                    }
                },
                {
                    name: 'POST invalid JSON (400)',
                    init: {
                        method: 'POST',
                        headers: { Accept: 'application/json, text/event-stream', 'Content-Type': 'application/json' },
                        body: '{bad'
                    }
                }
            ];

            for (const probe of probes) {
                const [hResp, tResp] = await Promise.all([fetch(hirselSrv.url, probe.init), fetch(tsUrl, probe.init)]);
                assert.equal(hResp.status, tResp.status, `HTTP status mismatch for ${probe.name}`);
                const hJson = (await hResp.json()) as { error: { code: number } };
                const tJson = (await tResp.json()) as { error: { code: number } };
                assert.equal(hJson.error.code, tJson.error.code, `JSON-RPC error code mismatch for ${probe.name}`);
            }
        } finally {
            await hirselSrv.stop();
            await tsSrv.stop();
        }
    });
});

// Reads SSE events from a response until `stop` accepts one or the stream ends; a stream the
// server keeps open is cut after `ms`.
async function readSse(
    resp: Response,
    stop: (ev: { id?: string; data: string }) => boolean = () => false,
    ms = 3000
): Promise<Array<{ id?: string; data: string }>> {
    const events: Array<{ id?: string; data: string }> = [];
    const reader = resp.body!.pipeThrough(new TextDecoderStream()).getReader();
    const timer = setTimeout(() => void reader.cancel(), ms);
    let buf = '';
    try {
        for (;;) {
            const { done, value } = await reader.read();
            if (done) break;
            buf += value.replace(/\r\n?/g, '\n');
            let cut: number;
            while ((cut = buf.indexOf('\n\n')) >= 0) {
                const block = buf.slice(0, cut);
                buf = buf.slice(cut + 2);
                const ev: { id?: string; data: string } = { data: '' };
                const data: string[] = [];
                for (const line of block.split('\n')) {
                    const m = /^([^:]*):? ?(.*)$/.exec(line)!;
                    if (m[1] === 'id') ev.id = m[2];
                    else if (m[1] === 'data') data.push(m[2]);
                }
                ev.data = data.join('\n');
                events.push(ev);
                if (stop(ev)) return events;
            }
        }
    } finally {
        clearTimeout(timer);
        await reader.cancel().catch(() => {});
    }
    return events;
}

// One scripted session over raw HTTP; returns what a spec-conforming server must agree on.
async function sessionTranscript(url: URL): Promise<Record<string, unknown>> {
    const post = (body: unknown, headers: Record<string, string> = {}) =>
        fetch(url, {
            method: 'POST',
            headers: {
                Accept: 'application/json, text/event-stream',
                'Content-Type': 'application/json',
                ...headers
            },
            body: JSON.stringify(body)
        });
    const errorCode = async (r: Response) => ((await r.json()) as { error?: { code: number } }).error?.code;
    const out: Record<string, unknown> = {};

    const init = await post({
        jsonrpc: '2.0',
        id: 1,
        method: 'initialize',
        params: { protocolVersion: '2025-11-25', capabilities: {}, clientInfo: { name: 'probe', version: '1' } }
    });
    const sid = init.headers.get('mcp-session-id')!;
    out.initialize = init.status;
    await readSse(init, ev => ev.data.includes('"id":1'));
    const h = { 'Mcp-Session-Id': sid, 'MCP-Protocol-Version': '2025-11-25' };
    out.initialized = (await post({ jsonrpc: '2.0', method: 'notifications/initialized' }, h)).status;

    // Replay: every event of the tools/call stream after its first id is redelivered on GET.
    const call = await post(
        { jsonrpc: '2.0', id: 2, method: 'tools/call', params: { name: 'add', arguments: { a: 2, b: 3 } } },
        h
    );
    const callEvents = await readSse(call, ev => ev.data.includes('"id":2'));
    const firstId = callEvents.find(e => e.id)?.id;
    out.callStreamHasEventIds = firstId !== undefined;
    out.callStreamHasReply = callEvents.some(e => e.id && e.data.includes('"id":2'));
    if (firstId !== undefined) {
        const replay = await fetch(url, {
            method: 'GET',
            headers: { Accept: 'text/event-stream', ...h, 'Last-Event-ID': firstId }
        });
        out.replayStatus = replay.status;
        const replayed = await readSse(replay, ev => ev.data.includes('"id":2'));
        out.replayed = replayed.filter(e => e.data).map(e => JSON.parse(e.data));
    }
    const stale = await fetch(url, {
        method: 'GET',
        headers: { Accept: 'text/event-stream', ...h, 'Last-Event-ID': 'never-issued' }
    });
    out.unknownEventId = stale.status;
    if (stale.body) await readSse(stale, () => true, 500);

    out.unknownSession = await (async () => {
        const r = await post({ jsonrpc: '2.0', id: 3, method: 'ping' }, { ...h, 'Mcp-Session-Id': 'not-a-session' });
        return [r.status, await errorCode(r)];
    })();
    out.missingSession = await (async () => {
        const r = await post({ jsonrpc: '2.0', id: 4, method: 'ping' }, { 'MCP-Protocol-Version': '2025-11-25' });
        return [r.status, await errorCode(r)];
    })();
    out.badProtocolVersion = await (async () => {
        const r = await post({ jsonrpc: '2.0', id: 5, method: 'ping' }, { ...h, 'MCP-Protocol-Version': '1999-01-01' });
        return [r.status, await errorCode(r)];
    })();
    // A rejected request leaves its session usable.
    const ping = await post({ jsonrpc: '2.0', id: 6, method: 'ping' }, h);
    out.pingAfterRejections = ping.status;
    await readSse(ping, ev => ev.data.includes('"id":6'));

    out.delete = (await fetch(url, { method: 'DELETE', headers: h })).status;
    out.afterDelete = await (async () => {
        const r = await post({ jsonrpc: '2.0', id: 7, method: 'ping' }, h);
        return [r.status, await errorCode(r)];
    })();
    return out;
}

describe('Streamable HTTP session lifecycle and Last-Event-ID replay: Hirsel vs official TS transport', () => {
    it('agrees with WebStandardStreamableHTTPServerTransport (eventStore) on a scripted session', async () => {
        const hirselSrv = await startHirselHttpServer('resumable');
        const tsSrv = await startReferenceTsHttpServer(false, true);
        try {
            const ts = await sessionTranscript(new URL(`http://127.0.0.1:${tsSrv.port}/mcp`));
            const hirsel = await sessionTranscript(hirselSrv.url);
            // The reference itself must exercise replay, or the comparison proves nothing.
            assert.equal(ts.callStreamHasEventIds, true);
            assert.equal((ts.replayed as unknown[]).length, 1);
            assert.deepEqual(hirsel, ts);
        } finally {
            await hirselSrv.stop();
            await tsSrv.stop();
        }
    });
});

// The tool-handler context fixtures of the official suite's `everything` server, written
// against the TS SDK's handler context: what a client sees from them is the reference for the
// Hirsel harness's `everything` tools of the same names.
function createReferenceContextServer(): McpServer {
    const server = new McpServer({ name: 'ts-context-server', version: '1.0.0' }, { capabilities: { logging: {} } });
    server.registerTool('test_tool_with_logging', { description: 'Logs' }, async ctx => {
        for (const text of ['Tool execution started', 'Tool processing data', 'Tool execution completed']) {
            await ctx.mcpReq.notify({ method: 'notifications/message', params: { level: 'info', data: text } });
        }
        return { content: [{ type: 'text', text: 'Tool with logging executed successfully' }] };
    });
    server.registerTool('test_tool_with_progress', { description: 'Progress' }, async ctx => {
        const progressToken = ctx.mcpReq._meta?.progressToken;
        for (const step of [0, 50, 100]) {
            if (progressToken === undefined) break;
            await ctx.mcpReq.notify({
                method: 'notifications/progress',
                params: { progressToken, progress: step, total: 100, message: `Completed step ${step} of 100` }
            });
        }
        return { content: [{ type: 'text', text: 'Tool with progress executed successfully' }] };
    });
    server.registerTool('test_sampling', { description: 'Sampling', inputSchema: { prompt: z.string() } }, async ({ prompt }, ctx) => {
        const res = (await ctx.mcpReq.requestSampling(
            { messages: [{ role: 'user', content: { type: 'text', text: prompt } }], maxTokens: 100 },
            { relatedRequestId: ctx.mcpReq.id }
        )) as { content: { type: string; text?: string } };
        const text = res.content.type === 'text' ? res.content.text : 'No text response';
        return { content: [{ type: 'text', text: `LLM response: ${text}` }] };
    });
    server.registerTool('test_elicitation', { description: 'Elicitation', inputSchema: { message: z.string() } }, async ({ message }, ctx) => {
        const res = await ctx.mcpReq.elicitInput(
            {
                message,
                requestedSchema: {
                    type: 'object',
                    properties: {
                        username: { type: 'string', description: "User's response" },
                        email: { type: 'string', description: "User's email address" }
                    },
                    required: ['username', 'email']
                }
            },
            { relatedRequestId: ctx.mcpReq.id }
        );
        return { content: [{ type: 'text', text: `User response: action=${res.action}, content=${JSON.stringify(res.content ?? {})}` }] };
    });
    return server;
}

async function freePort(): Promise<number> {
    const srv = net.createServer();
    await new Promise<void>(resolve => srv.listen(0, '127.0.0.1', () => resolve()));
    const port = (srv.address() as net.AddressInfo).port;
    await new Promise<void>(resolve => srv.close(() => resolve()));
    return port;
}

// What the official TS client observes calling the context tools: each call's notifications in
// arrival order (progress only through the call's own token), the server requests it answered,
// and the results.
async function contextTranscript(url: URL): Promise<Record<string, unknown>> {
    const client = new Client(
        { name: 'ts-context-client', version: '1.0.0' },
        { capabilities: { sampling: {}, elicitation: { form: {} } } }
    );
    const asked: unknown[] = [];
    client.setRequestHandler('sampling/createMessage', async req => {
        asked.push({ method: req.method, params: req.params });
        return { role: 'assistant', content: { type: 'text', text: 'sampled' }, model: 'oracle' };
    });
    client.setRequestHandler('elicitation/create', async req => {
        asked.push({ method: req.method, params: req.params });
        // In key order: the fixtures print the content as their JSON library orders it.
        return { action: 'accept', content: { email: 'ada@example.com', username: 'ada' } };
    });
    const logs: unknown[] = [];
    client.setNotificationHandler('notifications/message', n => {
        logs.push(n.params);
    });
    const transport = new StreamableHTTPClientTransport(url);
    await client.connect(transport);
    try {
        const progress: unknown[] = [];
        const results: Record<string, unknown> = {};
        results.progress = await client.callTool(
            { name: 'test_tool_with_progress', arguments: {} },
            { onprogress: p => progress.push(p) }
        );
        results.logging = await client.callTool({ name: 'test_tool_with_logging', arguments: {} });
        results.sampling = await client.callTool({ name: 'test_sampling', arguments: { prompt: 'Say hi' } });
        results.elicitation = await client.callTool({ name: 'test_elicitation', arguments: { message: 'Who?' } });
        return { progress, logs, asked, results };
    } finally {
        await transport.terminateSession();
        await client.close();
    }
}

describe('Tool-handler context over Streamable HTTP: Hirsel vs official TS server', () => {
    it('delivers progress, log messages and nested sampling and elicitation requests as the TS SDK does', async () => {
        const hirselSrv = await startHirselHttpServer('everything', await freePort());
        const tsSrv = await startReferenceTsHttpServer(false, false, createReferenceContextServer);
        try {
            const ts = await contextTranscript(new URL(`http://127.0.0.1:${tsSrv.port}/mcp`));
            const hirsel = await contextTranscript(hirselSrv.url);
            // The reference must emit every kind of context traffic, or the comparison is vacuous.
            assert.equal((ts.progress as unknown[]).length, 3);
            assert.equal((ts.logs as unknown[]).length, 3);
            assert.equal((ts.asked as unknown[]).length, 2);
            assert.deepEqual(hirsel, ts);
        } finally {
            await hirselSrv.stop();
            await tsSrv.stop();
        }
    });
});

// ============================================================================
// Suite 5: Live Streamable HTTP (Reverse) — Hirsel HTTP Client <-> Official TS Server
// ============================================================================

describe('Live Streamable HTTP Interop (Reverse): Hirsel Client <-> Official TS HTTP Server', () => {
    for (const enableJsonResponse of [false, true]) {
        const label = enableJsonResponse ? 'JSON' : 'SSE';
        it(`Hirsel StreamableHttpClient completes full session against Official TS HTTP Server (${label} mode)`, async () => {
            const tsSrv = await startReferenceTsHttpServer(enableJsonResponse);
            try {
                const { code, stdout, stderr } = await new Promise<{ code: number | null; stdout: string; stderr: string }>(
                    resolve => {
                        const child = spawn(HARNESS_BIN, ['http-client', String(tsSrv.port), '/mcp'], {
                            stdio: ['ignore', 'pipe', 'pipe']
                        });
                        let out = '';
                        let err = '';
                        child.stdout!.on('data', d => (out += d.toString('utf8')));
                        child.stderr!.on('data', d => (err += d.toString('utf8')));
                        child.once('exit', c => resolve({ code: c, stdout: out, stderr: err }));
                    }
                );
                assert.equal(code, 0, `Hirsel http-client failed (${label}): stdout=${stdout} stderr=${stderr}`);
                const report = JSON.parse(stdout.trim());
                assert.equal(report.ok, true);
                assert.equal(report.serverName, 'ts-reference-server');
                assert.equal(report.hasSession, true);
                assert.equal(report.toolCount, 1);
                assert.equal(report.addText, '42');
                assert.equal(report.resourceText, 'Hello from TS SDK!');
                assert.equal(report.terminated, true);
            } finally {
                await tsSrv.stop();
            }
        });
    }
});
