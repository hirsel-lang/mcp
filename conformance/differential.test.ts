import assert from 'node:assert/strict';
import { spawn, type ChildProcess } from 'node:child_process';
import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import http from 'node:http';
import net from 'node:net';
import os from 'node:os';
import path from 'node:path';
import readline from 'node:readline';
import { after, before, describe, it } from 'node:test';
import { fileURLToPath } from 'node:url';

import { Client, StreamableHTTPClientTransport } from '@modelcontextprotocol/client';
import { StdioClientTransport } from '@modelcontextprotocol/client/stdio';
import { JSONRPCMessageSchema } from '@modelcontextprotocol/core';
import {
    isJsonContentType,
    createMcpHandler,
    fromJsonSchema,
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
const ROUTER_BIN = path.join(__dirname, 'router_harness', 'router-mcp-harness');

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
    mode: 'sse' | 'json' | 'stateless-json' | 'resumable' | 'live' | 'everything',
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

// Serves one Node request with a Fetch handler. A client that drops the connection aborts the
// request's signal and cancels the response stream.
async function answer(
    req: http.IncomingMessage,
    res: http.ServerResponse,
    handle: (request: Request) => Promise<Response>
): Promise<void> {
    const gone = new AbortController();
    let reader: ReadableStreamDefaultReader<Uint8Array> | undefined;
    res.on('error', () => {});
    res.once('close', () => {
        gone.abort();
        void reader?.cancel().catch(() => {});
    });
    const chunks: Buffer[] = [];
    for await (const chunk of req) chunks.push(Buffer.from(chunk));
    const headers = new Headers();
    for (const [k, v] of Object.entries(req.headers)) {
        if (typeof v === 'string') headers.set(k, v);
        else if (Array.isArray(v)) headers.set(k, v.join(', '));
    }
    const response = await handle(
        new Request(`http://127.0.0.1${req.url ?? '/mcp'}`, {
            method: req.method,
            headers,
            body: chunks.length > 0 ? Buffer.concat(chunks) : undefined,
            signal: gone.signal
        })
    );
    res.statusCode = response.status;
    response.headers.forEach((value, key) => res.setHeader(key, value));
    res.flushHeaders();
    if (response.body) {
        reader = response.body.getReader();
        while (!gone.signal.aborted) {
            const { done, value } = await reader.read();
            if (done) break;
            res.write(Buffer.from(value));
        }
    }
    res.end();
}

async function startReferenceTsHttpServer(
    enableJsonResponse: boolean,
    resumable = false,
    makeServer: () => McpServer = createReferenceTsServer
): Promise<{
    port: number;
    drop: () => void;
    stop: () => Promise<void>;
}> {
    const mcpServer = makeServer();
    const transport = new WebStandardStreamableHTTPServerTransport({
        sessionIdGenerator: () => crypto.randomUUID(),
        enableJsonResponse,
        ...(resumable ? { eventStore: memoryEventStore(), retryInterval: 1000 } : {})
    });
    await mcpServer.connect(transport);

    const server = http.createServer((req, res) => void answer(req, res, r => transport.handleRequest(r)));

    await new Promise<void>(resolve => server.listen(0, '127.0.0.1', () => resolve()));
    const addr = server.address();
    if (!addr || typeof addr === 'string') throw new Error('Failed to bind TS HTTP server');

    return {
        port: addr.port,
        drop: () => server.closeAllConnections(),
        stop: async () => {
            await transport.close();
            server.closeAllConnections();
            await new Promise<void>(resolve => server.close(() => resolve()));
        }
    };
}

// ============================================================================
// Specification examples
// ============================================================================

type Json = null | boolean | number | string | Json[] | { [key: string]: Json };
type JsonObject = { [key: string]: Json };

// The codec that reads each example's type, where that is not the example's name in snake case.
const EXAMPLE_CODECS: Record<string, string> = {
    AudioContent: 'content_block',
    BlobResourceContents: 'resource_contents',
    CallToolRequestParams: 'call_tool_params',
    CancelledNotificationParams: 'cancelled_params',
    CompleteRequestParams: 'complete_params',
    CreateMessageRequest: 'input_request',
    CreateMessageRequestParams: 'create_message_params',
    ElicitRequest: 'input_request',
    ElicitRequestFormParams: 'elicit_params',
    ElicitRequestURLParams: 'elicit_params',
    EmbeddedResource: 'content_block',
    ImageContent: 'content_block',
    ListRootsRequest: 'input_request',
    LoggingMessageNotificationParams: 'logging_message',
    ProgressNotificationParams: 'progress_params',
    ResourceLink: 'content_block',
    TextContent: 'content_block',
    TextResourceContents: 'resource_contents',
    ToolResultContent: 'sampling_block',
    ToolUseContent: 'sampling_block'
};

// Messages whose params or result have a codec of their own beside the message's.
const BODY_CODECS: Record<string, string> = {
    CallToolRequest: 'call_tool_params',
    CancelledNotification: 'cancelled_params',
    CompleteRequest: 'complete_params',
    LoggingMessageNotification: 'logging_message',
    ProgressNotification: 'progress_params'
};

const response = (body: JsonObject): JsonObject => ({ jsonrpc: '2.0', id: 1, ...body });
const notification = (method: string, params: Json): JsonObject => ({ jsonrpc: '2.0', method, params });

// What to read an example with. A type the library only carries inside another is put there.
function exampleQueries(type: string, value: JsonObject): Array<[codec: string, value: Json]> {
    const snake = type.replace(/(?<!^)[A-Z]/g, c => `_${c}`).toLowerCase();
    if ('jsonrpc' in value) {
        const queries: Array<[string, Json]> = [['message', value]];
        if (BODY_CODECS[type]) queries.push([BODY_CODECS[type], value.params]);
        if (type.endsWith('ResultResponse') && type !== 'SubscriptionsListenResultResponse') {
            queries.push([snake.replace(/_response$/, ''), value.result]);
        }
        return queries;
    }
    if (type.endsWith('Error')) return [['message', response({ error: value })]];
    if (type.endsWith('Schema')) {
        const requestedSchema = { type: 'object', properties: { answer: value } };
        return [['elicit_params', { mode: 'form', message: 'Answer', requestedSchema }]];
    }
    switch (type) {
        case 'GetPromptRequestParams':
        case 'PaginatedRequestParams':
        case 'ResourceUpdatedNotificationParams':
            return [['message', notification('example', value)]];
        case 'SubscriptionsListenResult':
            return [['message', response({ result: value })]];
        case 'ModelPreferences':
            return [['create_message_params', { messages: [], maxTokens: 1, modelPreferences: value }]];
        default:
            return [[EXAMPLE_CODECS[type] ?? snake, value]];
    }
}

// The examples whose written form differs from the text read, and why.
const EXAMPLE_REWRITES: Record<string, (value: any) => Json> = {
    // The schema gives an elicitation without a mode the mode "form", which is written out.
    InputRequiredResult: value => {
        for (const request of Object.values<any>(value.inputRequests ?? {})) {
            if (request.method === 'elicitation/create') request.params.mode ??= 'form';
        }
        return value;
    },
    // The example has an id, which the schema's ListRootsRequest does not define.
    ListRootsRequest: ({ id: _, ...value }) => value
};

// Members the schema defines and none of its examples has.
const META = { 'example.com/trace': { id: 7 } };
const ICONS = [{ src: 'https://example.com/i.png', mimeType: 'image/png', sizes: ['48x48'], theme: 'dark' }];
const UNSHOWN_MEMBERS: Array<[codec: string, value: JsonObject]> = [
    ['content_block', { type: 'text', text: 'a', _meta: META }],
    ['content_block', { type: 'image', data: 'AA==', mimeType: 'image/png', _meta: META }],
    ['content_block', { type: 'audio', data: 'AA==', mimeType: 'audio/wav', _meta: META }],
    ['content_block', { type: 'resource_link', uri: 'file:///a', name: 'a', size: 3, icons: ICONS, _meta: META }],
    ['content_block', { type: 'resource', resource: { uri: 'file:///a', text: 'a', _meta: META }, _meta: META }],
    ['resource_contents', { uri: 'file:///a', blob: 'AA==', _meta: META }],
    ['resource', { uri: 'file:///a', name: 'a', icons: ICONS, _meta: META }],
    ['tool', { name: 'a', inputSchema: { type: 'object' }, icons: ICONS, _meta: META }],
    ['root', { uri: 'file:///a', _meta: META }],
    ['list_prompts_result', { prompts: [{ name: 'a', arguments: [{ name: 'b', title: 'B' }], icons: ICONS, _meta: META }] }],
    ['list_resource_templates_result', { resourceTemplates: [{ uriTemplate: 'a://{b}', name: 'a', icons: ICONS, _meta: META }] }],
    ['call_tool_result', { content: [{ type: 'text', text: '[1]' }], structuredContent: [1], _meta: META }],
    ['sampling_message', { role: 'user', content: { type: 'text', text: 'a' }, _meta: META }],
    ['sampling_block', { type: 'tool_use', id: '1', name: 'a', input: {}, _meta: META }],
    ['sampling_block', { type: 'tool_result', toolUseId: '1', content: [], structuredContent: null, isError: true, _meta: META }],
    ['create_message_params', { messages: [], maxTokens: 1, includeContext: 'thisServer', metadata: { a: 1 }, _meta: META }],
    ['elicit_params', { mode: 'url', message: 'a', elicitationId: '1', url: 'https://example.com', _meta: META }],
    ['progress_params', { progressToken: 1, progress: 0.5, _meta: META }],
    ['cancelled_params', { requestId: 1, _meta: META }]
];

describe('Specification examples', () => {
    it('reads every 2026-07-28 example and writes back all of it', async () => {
        const table = JSON.parse(await readFile(path.join(__dirname, 'spec-examples.json'), 'utf8')) as {
            examples: Record<string, JsonObject>;
        };
        const oracle = new HirselOracle();
        const failures: string[] = [];
        const recode = async (name: string, codec: string, value: Json, expected: Json) => {
            const got = await oracle.query<{ value?: Json; error?: string }>({ op: 'recode', codec, value });
            try {
                assert.equal(got.error, undefined);
                assert.deepStrictEqual(got.value, expected);
            } catch (e) {
                failures.push(`${name} as ${codec}: ${(e as Error).message}`);
            }
        };
        try {
            for (const [file, example] of Object.entries(table.examples)) {
                const type = file.split('/')[0];
                for (const [codec, value] of exampleQueries(type, example)) {
                    const expected = EXAMPLE_REWRITES[type]?.(structuredClone(value)) ?? value;
                    await recode(file, codec, value, expected);
                }
            }
            for (const [codec, value] of UNSHOWN_MEMBERS) await recode('unshown members', codec, value, value);
        } finally {
            oracle.close();
        }
        assert.equal(failures.length, 0, `${failures.length} examples changed:\n${failures.join('\n')}`);
    });
});

// ============================================================================
// Published 2025-11-25 schema
// ============================================================================

type Schema = { [key: string]: any };

// The codec that reads each definition. Every other definition must be used by one of these.
const SCHEMA_CODECS: Record<string, string> = {
    CallToolRequestParams: 'call_tool_params',
    CallToolResult: 'call_tool_result',
    CancelTaskResult: 'task_result',
    CancelledNotificationParams: 'cancelled_params',
    ClientCapabilities: 'client_capabilities',
    CompleteRequestParams: 'complete_params',
    CompleteResult: 'complete_result',
    ContentBlock: 'content_block',
    CreateMessageRequestParams: 'create_message_params',
    CreateMessageResult: 'create_message_result',
    CreateTaskResult: 'create_task_result',
    ElicitRequestParams: 'elicit_params',
    ElicitResult: 'elicit_result',
    GetPromptResult: 'get_prompt_result',
    GetTaskResult: 'task_result',
    InitializeRequestParams: 'initialize_params',
    InitializeResult: 'initialize_result',
    ListPromptsResult: 'list_prompts_result',
    ListResourceTemplatesResult: 'list_resource_templates_result',
    ListResourcesResult: 'list_resources_result',
    ListRootsResult: 'list_roots_result',
    ListTasksResult: 'list_tasks_result',
    ListToolsResult: 'list_tools_result',
    LoggingMessageNotificationParams: 'logging_message',
    ProgressNotificationParams: 'progress_params',
    ReadResourceResult: 'read_resource_result',
    SamplingMessage: 'sampling_message',
    ServerCapabilities: 'server_capabilities',
    TaskStatusNotificationParams: 'task_status_params',
    // Requests and notifications without a codec of their own are read as messages.
    ClientNotification: 'message',
    ClientRequest: 'message',
    JSONRPCMessage: 'message',
    ServerNotification: 'message',
    ServerRequest: 'message',
    URLElicitationRequiredError: 'message'
};

// Definitions no codec reads: aliases and unions the schema writes out where it uses them, base
// types the others copy their members from, unions of results that have codecs, and the metadata
// key's value, which stays inside `_meta`.
const SCHEMA_BASES = [
    'BaseMetadata', 'ClientResult', 'Cursor', 'EmptyResult', 'EnumSchema', 'GetTaskPayloadResult', 'Icons',
    'JSONRPCResponse', 'MultiSelectEnumSchema', 'Notification', 'NotificationParams', 'PaginatedRequest',
    'PaginatedResult', 'RelatedTaskMetadata', 'Request', 'RequestParams', 'ResourceContents',
    'ResourceRequestParams', 'ServerResult', 'SingleSelectEnumSchema', 'TaskAugmentedRequestParams'
];

// The schema leaves results open, and says of both capability sets that they are not closed.
const isOpen = (name: string) => name.endsWith('Result') || name.endsWith('Capabilities');
const UNKNOWN = { 'example.com/unknown': { id: 7 } };

const copy = <T>(value: T): T => structuredClone(value);

// Values that between them have every member and every alternative of `schema`. The first has every
// member at once; `least` has the required ones alone.
function instances(defs: Record<string, Schema>, schema: Schema | true, used: Set<string>, least = false): Json[] {
    if (schema === true) return [[1]];
    const values = (s: Schema | true) => instances(defs, s, used, least);
    if (schema.$ref) {
        const name = schema.$ref.split('/').pop() as string;
        used.add(name);
        return values(defs[name]);
    }
    if ('const' in schema) return [schema.const];
    if (schema.enum) return schema.enum;
    if (schema.anyOf) return schema.anyOf.flatMap(values);
    if (schema.allOf) {
        const parts = schema.allOf.map(values) as JsonObject[][];
        const base = Object.assign({}, ...parts.map(part => part[0]));
        return [base, ...parts.flatMap(part => part.slice(1).map(value => ({ ...copy(base), ...value })))];
    }
    if (Array.isArray(schema.type)) return schema.type.flatMap((type: string) => values({ ...schema, type }));
    switch (schema.type) {
        case 'null': return [null];
        case 'boolean': return [true, false];
        case 'integer': return [schema.minimum ?? 3];
        case 'number': return [0.5];
        case 'string':
            return [{ byte: 'AA==', uri: 'https://example.com/a', 'uri-template': 'a://{b}' }[schema.format as string] ?? 'a'];
        case 'array': return values(schema.items).map(item => [item]);
        case 'object': {
            const members = Object.entries<Schema>(schema.properties ?? {})
                .filter(([key]) => !least || schema.required?.includes(key))
                .map(([key, s]) => [key, values(s)] as [string, Json[]]);
            if (schema.additionalProperties && !least) members.push(['example.com/a', values(schema.additionalProperties)]);
            const base = Object.fromEntries(members.map(([key, all]) => [key, all[0]]));
            if (members.length === 0 && !schema.properties && !least) return [{ 'example.com/a': 1 }];
            return [base, ...members.flatMap(([key, all]) => all.slice(1).map(value => ({ ...copy(base), [key]: value })))];
        }
        case undefined: return [[1]];
        default: throw new Error(`unhandled schema ${JSON.stringify(schema)}`);
    }
}

// The two places where the codecs write another spelling the schema gives the same meaning.
function schemaRewrite(codec: string, value: any): Json {
    // A sampling message's only block may stand alone or in a list.
    const alone = (holder: any) => {
        if (Array.isArray(holder.content) && holder.content.length === 1) holder.content = holder.content[0];
    };
    if (codec === 'elicit_params') value.mode ??= 'form';
    if (codec === 'create_message_params') value.messages.forEach(alone);
    if (codec === 'sampling_message' || codec === 'create_message_result') alone(value);
    return value;
}

describe('Published 2025-11-25 schema', () => {
    it('keeps every member and alternative the schema defines, and unknown members where it is open', async () => {
        const text = await readFile(path.join(__dirname, 'schema-2025-11-25.json'), 'utf8');
        const defs = JSON.parse(text).$defs as Record<string, Schema>;
        const oracle = new HirselOracle();
        const used = new Set([...Object.keys(SCHEMA_CODECS), ...SCHEMA_BASES]);
        const failures: string[] = [];
        try {
            for (const [name, codec] of Object.entries(SCHEMA_CODECS)) {
                const all = [
                    ...instances(defs, defs[name], used),
                    ...instances(defs, defs[name], new Set(), true)
                ];
                if (isOpen(name)) all.push({ ...(copy(all[0]) as JsonObject), ...UNKNOWN });
                for (const value of all) {
                    const got = await oracle.query<{ value?: Json; error?: string }>({ op: 'recode', codec, value });
                    try {
                        assert.equal(got.error, undefined);
                        assert.deepStrictEqual(got.value, schemaRewrite(codec, copy(value)));
                    } catch (e) {
                        failures.push(`${name} as ${codec}: ${JSON.stringify(value)}\n${(e as Error).message}`);
                    }
                }
            }
        } finally {
            oracle.close();
        }
        assert.deepEqual(Object.keys(defs).filter(name => !used.has(name)), [], 'definitions nothing reads');
        assert.equal(failures.length, 0, `${failures.length} values changed:\n${failures.join('\n')}`);
    });
});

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

// ============================================================================
// Suite 6: Failures over the live transports
// ============================================================================

const JSON_RPC = { Accept: 'application/json, text/event-stream', 'Content-Type': 'application/json' };
const text = (value: string) => [{ type: 'text', text: value }];

function within<T>(work: Promise<T>, ms: number, what: string): Promise<T> {
    let timer: NodeJS.Timeout;
    const late = new Promise<never>((_, reject) => {
        timer = setTimeout(() => reject(new Error(`${what} took over ${ms} ms`)), ms);
    });
    return Promise.race([work, late]).finally(() => clearTimeout(timer));
}

function run(bin: string, args: string[]): Promise<{ code: number | null; stdout: string; stderr: string }> {
    return new Promise(resolve => {
        const child = spawn(bin, args, { stdio: ['ignore', 'pipe', 'pipe'] });
        let stdout = '';
        let stderr = '';
        child.stdout!.on('data', d => (stdout += d));
        child.stderr!.on('data', d => (stderr += d));
        child.once('close', code => resolve({ code, stdout, stderr }));
    });
}

// Counts the connections a listener accepts.
async function countingListener(ip: string, port = 0): Promise<{
    port: number;
    accepted: () => number;
    first: Promise<void>;
    stop: () => void;
}> {
    let accepted = 0;
    const first = Promise.withResolvers<void>();
    const server = net.createServer(socket => {
        accepted += 1;
        first.resolve();
        socket.destroy();
    });
    await new Promise<void>(resolve => server.listen(port, ip, () => resolve()));
    return {
        port: (server.address() as net.AddressInfo).port,
        accepted: () => accepted,
        first: first.promise,
        stop: () => void server.close()
    };
}

// A tool error, a call that waits for its cancellation, a count of those that saw it, and one
// that loses the connection.
function createFailureServer(drop: () => void): McpServer {
    let aborted = 0;
    const server = new McpServer({ name: 'ts-failure-server', version: '1.0.0' });
    server.registerTool('add', { inputSchema: { a: z.number(), b: z.number() } }, async ({ a, b }) => ({
        content: [{ type: 'text', text: String(a + b) }]
    }));
    server.registerTool('fail_tool', {}, async () => ({ isError: true, content: [{ type: 'text', text: 'broken' }] }));
    server.registerTool('hang', {}, async ctx => {
        await new Promise<void>(resolve => ctx.mcpReq.signal.addEventListener('abort', () => resolve(), { once: true }));
        aborted += 1;
        return { content: [] };
    });
    server.registerTool('aborted', {}, async () => ({ content: [{ type: 'text', text: String(aborted) }] }));
    server.registerTool('drop', {}, async () => {
        drop();
        return new Promise(() => {});
    });
    return server;
}

const CLIENT_FAILURES = {
    fail_tool: 'error: broken',
    hang: 'REQUEST_TIMEOUT: Request timed out',
    aborted: '1',
    add: '5'
};

type Session = { headers: Record<string, string>; post: (body: unknown) => Promise<Response> };

async function openSession(url: URL, capabilities: Record<string, unknown>): Promise<Session> {
    const headers: Record<string, string> = { ...JSON_RPC };
    const post = (body: unknown) => fetch(url, { method: 'POST', headers, body: JSON.stringify(body) });
    const init = await post({
        jsonrpc: '2.0',
        id: 'init',
        method: 'initialize',
        params: { protocolVersion: '2025-11-25', capabilities, clientInfo: { name: 'probe', version: '1' } }
    });
    assert.equal(init.status, 200);
    headers['Mcp-Session-Id'] = init.headers.get('mcp-session-id')!;
    headers['MCP-Protocol-Version'] = '2025-11-25';
    await readSse(init, ev => ev.data.includes('"id":"init"'));
    await post({ jsonrpc: '2.0', method: 'notifications/initialized' });
    return { headers, post };
}

const ASK = { jsonrpc: '2.0', id: 'ask', method: 'tools/call', params: { name: 'test_elicitation', arguments: { message: 'Who?' } } };
const messages = (events: Array<{ data: string }>) => events.filter(e => e.data).map(e => JSON.parse(e.data));

// Reads the call's stream up to the elicitation request it sends; leaves the stream open.
async function untilAsked(response: Response): Promise<{
    ids: string[];
    asked: { id: unknown; method: string };
    reader: ReadableStreamDefaultReader<string>;
}> {
    const reader = response.body!.pipeThrough(new TextDecoderStream()).getReader();
    let seen = '';
    for (;;) {
        const { done, value } = await within(reader.read(), 5000, 'the elicitation request');
        assert.equal(done, false, `stream ended before the elicitation request: ${seen}`);
        seen += value!.replace(/\r\n?/g, '\n');
        const at = seen.indexOf('elicitation/create');
        if (at < 0 || seen.indexOf('\n\n', at) < 0) continue;
        const data = seen.split('\n').find(l => l.startsWith('data:') && l.includes('elicitation/create'))!;
        return { ids: [...seen.matchAll(/^id: ?(.*)$/gm)].map(m => m[1]!), asked: JSON.parse(data.slice(5)), reader };
    }
}

async function add(session: Session, id: string): Promise<unknown> {
    const reply = await session.post({
        jsonrpc: '2.0',
        id,
        method: 'tools/call',
        params: { name: 'test_tool_with_progress', arguments: {} }
    });
    const body = messages(await readSse(reply, ev => ev.data.includes(`"id":"${id}"`)));
    return [reply.status, body.at(-1)?.result?.content];
}

// What a server does with a call its client cancels, and with one whose stream drops before the
// answer: responses to the call, and whether the session still serves.
async function failureTranscript(url: URL): Promise<Record<string, unknown>> {
    const out: Record<string, unknown> = {};
    const session = await openSession(url, { elicitation: { form: {} } });
    const cancelled = await untilAsked(await session.post(ASK));
    out.cancel = (await session.post({ jsonrpc: '2.0', method: 'notifications/cancelled', params: { requestId: 'ask', reason: 'stop' } })).status;
    let rest = '';
    const timer = setTimeout(() => void cancelled.reader.cancel(), 1000);
    for (;;) {
        const { done, value } = await cancelled.reader.read();
        if (done) break;
        rest += value;
    }
    clearTimeout(timer);
    out.answeredAfterCancel = rest.includes('"id":"ask"');
    out.afterCancel = await within(add(session, 'next'), 5000, 'a call after the cancelled one');

    const dropped = await untilAsked(await session.post(ASK));
    await dropped.reader.cancel();
    out.answer = (
        await session.post({
            jsonrpc: '2.0',
            id: dropped.asked.id,
            result: { action: 'accept', content: { email: 'ada@example.com', username: 'ada' } }
        })
    ).status;
    const resumed = await fetch(url, {
        headers: { ...session.headers, Accept: 'text/event-stream', 'Last-Event-ID': dropped.ids.at(-1)! }
    });
    out.resumed = messages(await readSse(resumed, ev => ev.data.includes('"id":"ask"')));
    return out;
}

describe('Failures over live transports: official TS peers <-> Hirsel session server', () => {
    it('cancels a stdio call without answering it and keeps the connection', async () => {
        const client = new Client({ name: 'ts-cancelling-client', version: '1.0.0' }, { capabilities: { elicitation: { form: {} } } });
        const errors: Error[] = [];
        client.onerror = e => errors.push(e);
        const asked = Promise.withResolvers<void>();
        const release = Promise.withResolvers<void>();
        client.setRequestHandler('elicitation/create', async () => {
            asked.resolve();
            await release.promise;
            return { action: 'decline' };
        });
        await client.connect(new StdioClientTransport({ command: HARNESS_BIN, args: ['stdio-server-live'] }));
        try {
            const abort = new AbortController();
            const call = client.callTool({ name: 'test_elicitation', arguments: { message: 'Who?' } }, { signal: abort.signal });
            const refused = assert.rejects(call);
            await within(asked.promise, 5000, 'the elicitation request');
            abort.abort();
            await refused;
            const next = client.callTool({ name: 'add', arguments: { a: 2, b: 3 } });
            assert.deepEqual((await within(next, 5000, 'a call after the cancelled one')).content, text('5'));
            // The SDK reports a response to a request it no longer tracks here.
            assert.deepEqual(errors, []);
        } finally {
            release.resolve();
            await client.close();
        }
    });

    it('ends when a stdio client goes away while a tool waits for it', async () => {
        const child = spawn(HARNESS_BIN, ['stdio-server-live'], { stdio: ['pipe', 'pipe', 'inherit'] });
        const lines = readline.createInterface({ input: child.stdout! });
        const asked = new Promise<void>(resolve => lines.on('line', l => l.includes('elicitation/create') && resolve()));
        const exit = new Promise<number | null>(resolve => child.once('exit', resolve));
        try {
            const params = { protocolVersion: '2025-11-25', capabilities: { elicitation: { form: {} } }, clientInfo: { name: 'probe', version: '1' } };
            child.stdin!.write(`${JSON.stringify({ jsonrpc: '2.0', id: 'init', method: 'initialize', params })}\n${JSON.stringify(ASK)}\n`);
            await within(asked, 5000, 'the elicitation request');
            child.stdin!.end();
            assert.equal(await within(exit, 5000, 'the server exit'), 0);
        } finally {
            child.kill();
        }
    });

    it('refuses a tool the elicitation its client did not grant, and asks nothing', async () => {
        const srv = await startHirselHttpServer('live');
        try {
            const transports = () => [
                new StdioClientTransport({ command: HARNESS_BIN, args: ['stdio-server-live'] }),
                new StreamableHTTPClientTransport(srv.url)
            ];
            for (const granted of [false, true]) {
                for (const transport of transports()) {
                    let asked = 0;
                    const client = new Client({ name: 'ts-client', version: '1.0.0' }, { capabilities: granted ? { elicitation: { form: {} } } : {} });
                    if (granted) client.setRequestHandler('elicitation/create', async () => ({ action: 'decline' }));
                    await client.connect(transport);
                    const deliver = transport.onmessage!;
                    transport.onmessage = (message: JSONRPCMessage, ...extra: []) => {
                        if ('method' in message && message.method === 'elicitation/create') asked += 1;
                        deliver(message, ...extra);
                    };
                    const reply = await client.callTool({ name: 'test_elicitation', arguments: { message: 'Who?' } });
                    assert.deepEqual(
                        [reply.isError ?? false, reply.content, asked],
                        granted
                            ? [false, text('User response: action=decline, content={}'), 1]
                            : [true, text('Client does not support elicitation'), 0]
                    );
                    await client.close();
                }
            }
        } finally {
            await srv.stop();
        }
    });

    it('cancels and resumes calls over HTTP as the official transport does', async () => {
        const hirselSrv = await startHirselHttpServer('everything', await freePort());
        const tsSrv = await startReferenceTsHttpServer(false, true, createReferenceContextServer);
        try {
            const ts = await failureTranscript(new URL(`http://127.0.0.1:${tsSrv.port}/mcp`));
            assert.equal(ts.answeredAfterCancel, false);
            assert.equal((ts.resumed as unknown[]).length, 1);
            assert.deepEqual(await failureTranscript(hirselSrv.url), ts);
        } finally {
            await hirselSrv.stop();
            await tsSrv.stop();
        }
    });

    it('returns a tool error over HTTP, and calls abandoned by dropped clients do not exhaust the server', async () => {
        const srv = await startHirselHttpServer('live');
        try {
            // Three streamed calls fill the engine's budget.
            for (let i = 0; i < 6; i += 1) {
                const session = await openSession(srv.url, { elicitation: { form: {} } });
                const response = await session.post(ASK);
                if (response.status === 503) break;
                await (await untilAsked(response)).reader.cancel();
            }
            await new Promise(resolve => setTimeout(resolve, 1500));
            const client = new Client({ name: 'ts-client', version: '1.0.0' });
            await client.connect(new StreamableHTTPClientTransport(srv.url));
            const failed = await client.callTool({ name: 'fail_tool', arguments: {} });
            assert.deepEqual([failed.isError, failed.content], [true, text('something went wrong')]);
            const added = await client.callTool({ name: 'add', arguments: { a: 2, b: 3 } });
            assert.deepEqual(added.content, text('5'));
            await client.close();
        } finally {
            await srv.stop();
        }
    });
});

describe('Failures over live transports: Hirsel clients <-> official TS server', () => {
    it('reports a tool error, a cancelled call and a dropped server over stdio', async () => {
        const child = spawn(HARNESS_BIN, ['stdio-client-failures'], { stdio: ['pipe', 'pipe', 'pipe'] });
        let stderr = '';
        child.stderr!.on('data', d => (stderr += d));
        const exit = new Promise<number | null>(resolve => child.once('close', resolve));
        const server = createFailureServer(() => child.stdin!.end());
        await server.connect(new StdioServerTransport(child.stdout!, child.stdin!));
        try {
            assert.equal(await within(exit, 10_000, 'the client'), 0, stderr);
            const { fail, ...rest } = JSON.parse(stderr.slice(stderr.indexOf('REPORT:') + 7));
            assert.deepEqual(
                { fail_tool: fail, ...rest },
                { ...CLIENT_FAILURES, drop: 'CONNECTION_CLOSED: Server closed stdin stream' }
            );
        } finally {
            child.kill();
            await server.close();
        }
    });

    for (const json of [false, true]) {
        it(`reports the same over HTTP (${json ? 'JSON' : 'SSE'} mode), and a dial outside its grant reaches nobody`, async () => {
            let drop = () => {};
            const srv = await startReferenceTsHttpServer(json, false, () => createFailureServer(() => drop()));
            drop = srv.drop;
            const outside = await countingListener('127.0.0.2', srv.port);
            try {
                const { code, stdout, stderr } = await run(HARNESS_BIN, ['http-client-failures', String(srv.port)]);
                assert.equal(code, 0, stderr);
                const { drop: dropped, ...rest } = JSON.parse(stdout);
                assert.match(dropped, /^CONNECTION_CLOSED: /);
                assert.deepEqual(rest, {
                    ...CLIENT_FAILURES,
                    refused: 'SEND_FAILED: Network grant refuses the connection',
                    after: '5'
                });
                assert.equal(outside.accepted(), 0);
            } finally {
                outside.stop();
                await srv.stop();
            }
        });
    }
});

// ============================================================================
// Suite 7: Router endpoint (per-request revision) <-> official TS peers
// ============================================================================

describe('Router endpoint <-> official TS SDK, revision 2026-07-28', () => {
    const origin = 'http://mcp.local';
    const revision = '2026-07-28';

    it('serves the official client: calls, tool errors, refused grants, cancellation, drops and subscriptions', async () => {
        const directory = await mkdtemp(path.join(os.tmpdir(), 'mcp-router-'));
        const child = spawn(ROUTER_BIN, ['serve'], { cwd: directory, stdio: ['ignore', 'pipe', 'inherit'] });
        const exited = new Promise<void>(resolve => child.once('exit', () => resolve()));
        const inside = await countingListener('127.0.0.1');
        const outside = await countingListener('127.0.0.2', inside.port);
        const connect = async (token: string) => {
            const client = new Client({ name: 'sdk-client', version: '1' }, { versionNegotiation: { mode: { pin: revision } } });
            await client.connect(
                new StreamableHTTPClientTransport(url, { requestInit: { headers: { Origin: origin, Authorization: `Bearer ${token}` } } })
            );
            return client;
        };
        let url!: URL;
        let client: Client | undefined;
        try {
            const port = await within(
                new Promise<string>(resolve => readline.createInterface({ input: child.stdout! }).once('line', resolve)),
                10_000,
                'the router port'
            );
            url = new URL(`http://127.0.0.1:${port}/mcp`);
            const metadata = { 'io.modelcontextprotocol/protocolVersion': revision, 'io.modelcontextprotocol/clientCapabilities': {} };
            const post = (method: string, params: Record<string, unknown> = {}, extra: Record<string, string> = {}, signal?: AbortSignal) =>
                fetch(url, {
                    method: 'POST',
                    signal,
                    headers: {
                        ...JSON_RPC,
                        Origin: origin,
                        Authorization: 'Bearer conformance',
                        'MCP-Protocol-Version': revision,
                        'Mcp-Method': method,
                        ...(typeof params.name === 'string' ? { 'Mcp-Name': params.name } : {}),
                        ...extra
                    },
                    body: JSON.stringify({ jsonrpc: '2.0', id: 'raw', method, params: { ...params, _meta: metadata } })
                });

            const dialInside = { name: 'dial', arguments: { ip: '127.0.0.1', port: inside.port } };
            const refused = await post('tools/call', dialInside, { Authorization: 'Bearer other' });
            assert.deepEqual([refused.status, refused.headers.get('www-authenticate')], [401, 'Bearer']);
            await assert.rejects(connect('other'));
            assert.equal(inside.accepted(), 0);

            client = await connect('conformance');
            assert.equal(client.getServerVersion()!.name, 'hirsel-mcp');
            assert.deepEqual((await client.listTools()).tools.map(t => t.name), ['echo', 'progress', 'dial']);
            assert.deepEqual((await client.callTool({ name: 'echo', arguments: { text: 'from the SDK' } })).content, text('from the SDK'));
            assert.equal((await client.callTool({ name: 'echo' })).isError, true);
            assert.equal((await client.listResources()).resources[0]!.uri, 'fixture://notes/readme');
            assert.equal(((await client.readResource({ uri: 'fixture://notes/readme' })).contents[0] as { text: string }).text, 'fixture note');

            const denied = await client.callTool({ name: 'dial', arguments: { ip: '127.0.0.2', port: outside.port } });
            assert.deepEqual([denied.isError, denied.content], [true, text('denied')]);
            assert.deepEqual((await client.callTool(dialInside)).content, text('connected'));
            await within(inside.first, 5000, 'the dialled connection');
            assert.equal(outside.accepted(), 0);

            const abort = new AbortController();
            const steps: number[] = [];
            await assert.rejects(
                client.callTool(
                    { name: 'progress', arguments: { cancel: true } },
                    {
                        signal: abort.signal,
                        onprogress: p => {
                            steps.push(p.progress);
                            abort.abort();
                        }
                    }
                )
            );
            assert.deepEqual(steps, [1]);
            // The server runs at most eight connections and these calls last ten seconds, so
            // dropped calls must give their connections back early.
            const early = Date.now() + 4000;
            for (let served = 0; served < 10; ) {
                assert.ok(Date.now() < early, `${served} dropped calls exhausted the server`);
                const drop = new AbortController();
                const response = await post('tools/call', { name: 'progress', arguments: { cancel: true } }, {}, drop.signal);
                drop.abort();
                if (response.status === 200) served += 1;
                else await new Promise(resolve => setTimeout(resolve, 50));
            }
            while ((await post('server/discover')).status !== 200) {
                assert.ok(Date.now() < early, 'dropped calls exhausted the server');
                await new Promise(resolve => setTimeout(resolve, 50));
            }
            // Every dropped call is noticed within a few of the server's 150 ms heartbeats.
            await new Promise(resolve => setTimeout(resolve, 600));
            steps.length = 0;
            const done = await client.callTool({ name: 'progress' }, { onprogress: p => steps.push(p.progress) });
            assert.deepEqual([steps, done.content], [[1], text('complete')]);

            const changed = Promise.withResolvers<void>();
            client.setNotificationHandler('notifications/tools/list_changed', () => changed.resolve());
            const subscription = await client.listen({ toolsListChanged: true });
            assert.deepEqual(subscription.honoredFilter, { toolsListChanged: true });
            await writeFile(path.join(directory, 'catalog.changed'), 'changed');
            await within(changed.promise, 5000, 'the tools-list change');
            assert.deepEqual((await client.listTools()).tools.map(t => t.name), ['echo', 'progress', 'dial', 'added']);
            await subscription.close();
            assert.equal(await subscription.closed, 'local');

            assert.equal((await post('server/discover', {}, { Origin: 'https://other.example' })).status, 403);
            const mismatch = await post('server/discover', {}, { 'Mcp-Method': 'tools/list' });
            assert.equal(mismatch.status, 400);
            assert.equal(((await mismatch.json()) as { error: { code: number } }).error.code, -32020);
            assert.equal((await fetch(url, { headers: { Origin: origin, Authorization: 'Bearer conformance' } })).status, 405);
        } finally {
            await client?.close();
            inside.stop();
            outside.stop();
            child.kill();
            await exited;
            await rm(directory, { recursive: true, force: true });
        }
    });

    it('calls the official server: tool errors, cancellation, a dropped call and a refused grant', async () => {
        const cancelled = Promise.withResolvers<void>();
        let drop = () => {};
        const handler = createMcpHandler(
            () => {
                const server = new McpServer({ name: 'sdk-server', version: '1' });
                server.registerTool(
                    'echo',
                    {
                        description: 'Echo text',
                        inputSchema: fromJsonSchema<{ text: string }>({
                            type: 'object',
                            properties: { text: { type: 'string', 'x-mcp-header': 'Text' } },
                            required: ['text']
                        })
                    },
                    async args => ({ content: [{ type: 'text', text: args.text }] })
                );
                server.registerTool('failure', {}, async () => ({ isError: true, content: [{ type: 'text', text: 'tool failed' }] }));
                server.registerTool('slow', {}, async ctx => {
                    await ctx.mcpReq.notify({ method: 'notifications/progress', params: { progressToken: 'cancel-1', progress: 1 } });
                    await new Promise<void>(resolve => {
                        if (ctx.mcpReq.signal.aborted) resolve();
                        else ctx.mcpReq.signal.addEventListener('abort', () => resolve(), { once: true });
                    });
                    cancelled.resolve();
                    return { content: [] };
                });
                server.registerTool('drop', {}, async () => {
                    drop();
                    return new Promise(() => {});
                });
                server.registerResource('Readme', 'fixture://notes/readme', { mimeType: 'text/plain' }, async uri => ({
                    contents: [{ uri: uri.href, mimeType: 'text/plain', text: 'fixture note' }]
                }));
                return server;
            },
            { legacy: 'reject' }
        );
        const server = http.createServer(
            (req, res) =>
                void answer(req, res, async request => {
                    const response = await handler.fetch(request);
                    if (response.ok && request.headers.get('Mcp-Method') === 'subscriptions/listen') handler.notify.toolsChanged();
                    return response;
                })
        );
        drop = () => server.closeAllConnections();
        await new Promise<void>(resolve => server.listen(0, '127.0.0.1', () => resolve()));
        const port = (server.address() as net.AddressInfo).port;
        const outside = await countingListener('127.0.0.2', port);
        try {
            const { code, stderr } = await within(run(ROUTER_BIN, ['client', String(port)]), 20_000, 'the router client');
            assert.equal(code, 0, stderr);
            await within(cancelled.promise, 5000, 'the cancellation');
            assert.equal(outside.accepted(), 0);
        } finally {
            outside.stop();
            await handler.close();
            server.closeAllConnections();
            server.close();
        }
    });
});
