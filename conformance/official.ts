// Runs the official MCP conformance suite (@modelcontextprotocol/conformance, pinned in
// package.json) against the Hirsel harness: every server scenario against the harness's
// `everything` server, and the transport client scenarios against its Streamable HTTP client.
//
// The verdict is this script's, not the CLI's exit code: a scenario is green only when it
// ran, reported at least one SUCCESS, and reported no FAILURE and no WARNING. Every expected
// scenario must run; one the pinned suite adds or drops is red until listed here.
import { spawn, spawnSync } from 'node:child_process';
import fs from 'node:fs';
import net from 'node:net';
import os from 'node:os';
import path from 'node:path';
import readline from 'node:readline';
import { fileURLToPath } from 'node:url';

const here = path.dirname(fileURLToPath(import.meta.url));
const harness = path.join(here, 'hirsel_harness', 'hirsel-mcp-harness');
const cli = path.join(here, 'node_modules', '.bin', 'conformance');
const SPEC_VERSION = '2025-11-25';

// `conformance list --server --spec-version 2025-11-25` of conformance 0.2.0-alpha.11.
const SERVER_SCENARIOS = [
    'server-initialize', 'server-session-lifecycle', 'logging-set-level', 'ping', 'completion-complete', 'tools-list',
    'tools-call-simple-text', 'tools-call-image', 'tools-call-audio', 'tools-call-embedded-resource',
    'tools-call-mixed-content', 'tools-call-with-logging', 'tools-call-error', 'tools-call-with-progress',
    'tools-call-sampling', 'tools-call-elicitation', 'json-schema-2020-12', 'elicitation-sep1034-defaults',
    'server-sse-polling', 'server-sse-multiple-streams', 'elicitation-sep1330-enums', 'resources-list',
    'resources-read-text', 'resources-read-binary', 'resources-templates-read', 'resources-subscribe',
    'resources-unsubscribe', 'prompts-list', 'prompts-get-simple', 'prompts-get-with-args',
    'prompts-get-embedded-resource', 'prompts-get-with-image', 'dns-rebinding-protection'
];
// The non-auth client scenarios for this revision. The `auth/*` scenarios test OAuth flows, which
// the conformance harness client does not run; they are out of this job's scope.
const CLIENT_SCENARIOS = [
    'initialize', 'tools_call', 'sse-retry', 'elicitation-sep1034-client-defaults', 'json-schema-2020-12-preservation'
];

type Check = { id: string; status: string; errorMessage?: string };
type Row = { side: string; scenario: string; checks: Check[] | undefined };

function readChecks(dir: string): Map<string, Check[]> {
    const found = new Map<string, Check[]>();
    if (!fs.existsSync(dir)) return found;
    for (const entry of fs.readdirSync(dir)) {
        const file = path.join(dir, entry, 'checks.json');
        if (!fs.existsSync(file)) continue;
        // Result folders are `<side>-<scenario>-<ISO timestamp>`.
        const name = entry.replace(/^(server|client)-/, '').replace(/-\d{4}-\d{2}-\d{2}T.*$/, '');
        found.set(name, JSON.parse(fs.readFileSync(file, 'utf8')) as Check[]);
    }
    return found;
}

async function freePort(): Promise<number> {
    return new Promise((resolve, reject) => {
        const s = net.createServer();
        s.once('error', reject);
        s.listen(0, '127.0.0.1', () => {
            const { port } = s.address() as net.AddressInfo;
            s.close(() => resolve(port));
        });
    });
}

async function runServerSuite(outDir: string): Promise<Map<string, Check[]>> {
    const port = await freePort();
    const proc = spawn(harness, ['http-server', String(port), 'everything'], { stdio: ['pipe', 'pipe', 'inherit'] });
    await new Promise<void>((resolve, reject) => {
        readline.createInterface({ input: proc.stdout! }).on('line', line => {
            if (line.startsWith('PORT=')) resolve();
        });
        proc.once('exit', code => reject(new Error(`harness exited ${code} before serving`)));
    });
    try {
        const run = spawnSync(cli, [
            'server', '--url', `http://localhost:${port}/mcp`, '--suite', 'all', '--spec-version', SPEC_VERSION, '-o', outDir
        ], {
            encoding: 'utf8',
            timeout: 600_000
        });
        if (run.error) throw run.error;
    } finally {
        proc.stdin!.end();
    }
    return readChecks(outDir);
}

function runClientScenarios(outDir: string): Map<string, Check[]> {
    for (const scenario of CLIENT_SCENARIOS) {
        const run = spawnSync(
            cli,
            [
                'client', '--command', `${harness} conformance-client ${scenario}`,
                '--scenario', scenario, '--spec-version', SPEC_VERSION, '-o', outDir
            ],
            { encoding: 'utf8', timeout: 120_000 }
        );
        if (run.error) throw run.error;
    }
    return readChecks(outDir);
}

function verdict({ scenario, checks }: Row): { green: boolean; s: number; f: number; w: number; red: string[] } {
    if (!checks) return { green: false, s: 0, f: 0, w: 0, red: ['(scenario did not run)'] };
    const count = (status: string) => checks.filter(c => c.status === status).length;
    const s = count('SUCCESS');
    const f = count('FAILURE');
    const w = count('WARNING');
    const red = checks
        .filter(c => c.status === 'FAILURE' || c.status === 'WARNING')
        .map(c => `${c.id} ${c.status}${c.errorMessage ? `: ${c.errorMessage.slice(0, 160)}` : ''}`);
    if (s === 0 && red.length === 0) red.push('(no SUCCESS check)');
    // Upstream reports INFO when the result arrives on POST without a reconnect.
    if (scenario === 'server-sse-polling' &&
        !checks.some(c => c.id === 'server-sse-disconnect-resume' && c.status === 'SUCCESS')) {
        red.push('server-sse-disconnect-resume did not report SUCCESS');
    }
    return { green: red.length === 0, s, f, w, red };
}

const outRoot = fs.mkdtempSync(path.join(os.tmpdir(), 'mcp-conformance-'));
const server = await runServerSuite(path.join(outRoot, 'server'));
const client = runClientScenarios(path.join(outRoot, 'client'));

const rows: Row[] = [
    ...SERVER_SCENARIOS.map(scenario => ({ side: 'server', scenario, checks: server.get(scenario) })),
    ...CLIENT_SCENARIOS.map(scenario => ({ side: 'client', scenario, checks: client.get(scenario) }))
];
const unexpected = [
    ...[...server.keys()].filter(n => !SERVER_SCENARIOS.includes(n)).map(n => `server ${n}`),
    ...[...client.keys()].filter(n => !CLIENT_SCENARIOS.includes(n)).map(n => `client ${n}`)
];

let allGreen = unexpected.length === 0;
const tally = { server: { ran: 0, green: 0, checks: 0 }, client: { ran: 0, green: 0, checks: 0 } };
for (const row of rows) {
    const v = verdict(row);
    const t = tally[row.side as 'server' | 'client'];
    if (row.checks) {
        t.ran += 1;
        t.checks += v.s + v.f + v.w;
    }
    if (v.green) t.green += 1;
    allGreen &&= v.green;
    console.log(`${v.green ? 'ok  ' : 'RED '} ${row.side} ${row.scenario.padEnd(38)} S=${v.s} F=${v.f} W=${v.w}`);
    for (const r of v.red) console.log(`       ${r}`);
}
for (const u of unexpected) console.log(`RED  unexpected scenario from the pinned suite: ${u}`);
console.log(
    `official server scenarios: executed ${tally.server.ran}/${SERVER_SCENARIOS.length}, green ${tally.server.green}/${SERVER_SCENARIOS.length} (${tally.server.checks} checks)`
);
console.log(
    `official client scenarios: executed ${tally.client.ran}/${CLIENT_SCENARIOS.length}, green ${tally.client.green}/${CLIENT_SCENARIOS.length} (${tally.client.checks} checks)`
);
fs.rmSync(outRoot, { recursive: true, force: true });
process.exit(allGreen ? 0 : 1);
