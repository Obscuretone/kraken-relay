import assert from 'node:assert/strict';
import { execFileSync, spawn } from 'node:child_process';
import { createHash, randomBytes, randomUUID } from 'node:crypto';
import { EventEmitter, once } from 'node:events';
import { chmod, mkdir, mkdtemp, readFile, realpath, rm, stat, writeFile } from 'node:fs/promises';
import { createConnection, createServer } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createInterface } from 'node:readline';
import { fileURLToPath } from 'node:url';
import { setTimeout as delay } from 'node:timers/promises';
import { decodeServerFrame, encodeRequest, protobufProtocol } from '../web/sync/protobuf.mjs';

// Run with Node and the sync-dev executable built with --features sync-dev.
// Both provider executables are the repository's credential-free fixtures.
const binary = await realpath(process.argv[2] ?? 'target/debug/kraken-sync-dev');
const origin = 'http://127.0.0.1:8788';
const protocol = 'kraken.v1';

class Client {
    frames = [];
    changes = new EventEmitter();
    nextRequest = 0;

    async connect(address, key, options = {}) {
        const wire = options.wire ?? protocol;
        this.protobuf = wire === protobufProtocol;
        this.socket = new WebSocket(`ws://${address}/v1/socket`, {
            protocols: key ? [wire, `kraken.auth.${key}`] : options.lease ? [wire, `kraken.lease.${options.lease}`] : [wire],
            headers: { Origin: options.origin ?? origin, ...options.headers },
        });
        this.socket.binaryType = 'arraybuffer';
        this.socket.addEventListener('message', event => {
            this.frames.push(this.protobuf ? decodeServerFrame(event.data) : JSON.parse(event.data));
            this.changes.emit('frame');
        });
        this.socket.addEventListener('close', () => this.changes.emit('frame'));
        await Promise.race([
            once(this.socket, 'open', { signal: AbortSignal.timeout(5000) }),
            once(this.socket, 'error', { signal: AbortSignal.timeout(5000) })
                .then(() => { throw new Error('WebSocket handshake failed'); }),
        ]);
        assert.equal(this.socket.protocol, wire);
        return this;
    }

    async waitFor(match, timeout = 6000) {
        const signal = AbortSignal.timeout(timeout);
        for (;;) {
            const frame = this.frames.find(match);
            if (frame) return frame;
            assert.equal(this.socket.readyState, WebSocket.OPEN, 'socket closed while awaiting a frame');
            try {
                await once(this.changes, 'frame', { signal });
            } catch (error) {
                throw new Error(`No matching frame after ${JSON.stringify(this.frames.slice(-6))}`, { cause: error });
            }
        }
    }

    async exchange(command) {
        const requestId = String(++this.nextRequest);
        this.socket.send(this.protobuf ? encodeRequest(requestId, command) :
            JSON.stringify({ version: 1, request_id: requestId, command }));
        return this.waitFor(frame => frame.request_id === requestId);
    }

    async call(command) {
        const frame = await this.exchange(command);
        assert.equal(frame.type, 'reply', JSON.stringify(frame));
        return frame.result;
    }

    eventsAfter(position) {
        return this.frames.filter(frame => frame.type === 'event' && frame.event.position.sequence > position.sequence)
            .map(frame => frame.event);
    }

    async close() {
        if (this.socket?.readyState === WebSocket.OPEN) {
            this.socket.close();
            await once(this.socket, 'close', { signal: AbortSignal.timeout(3000) });
        }
    }
}

const fixture = name => fileURLToPath(new URL(`./${name}`, import.meta.url));

async function listeningAddress(child) {
    const lines = createInterface({ input: child.stdout });
    const startup = AbortSignal.timeout(6000);
    const [line] = await Promise.race([
        once(lines, 'line', { signal: startup }),
        once(child, 'exit', { signal: startup }).then(([status, signal]) => {
            throw new Error(`Kraken exited before listening (${signal ?? status})`);
        }),
    ]);
    const address = /^Kraken sync listening on (127\.0\.0\.1:\d+)$/.exec(line)?.[1];
    assert.ok(address, line);
    return address;
}

async function relayTo(address) {
    const port = Number(address.split(':').at(-1));
    const sockets = new Set();
    const server = createServer(viewer => {
        const owner = createConnection({ host: '127.0.0.1', port });
        for (const [socket, peer] of [[viewer, owner], [owner, viewer]]) {
            sockets.add(socket);
            socket.once('close', () => {
                sockets.delete(socket);
                peer.destroy();
            });
            socket.on('error', () => peer.destroy());
        }
        viewer.pipe(owner).pipe(viewer);
    }).listen(0, '127.0.0.1');
    await once(server, 'listening');
    return {
        address: `127.0.0.1:${server.address().port}`,
        async close() {
            for (const socket of sockets) socket.destroy();
            await new Promise((resolve, reject) => server.close(error => error ? reject(error) : resolve()));
        },
    };
}

const assistantItem = (update, turn) => update.type === 'item_upserted' &&
    update.item.kind === 'assistant' && update.item.turn_id === turn;
const waitForUpdate = async (client, match, timeout) => (await client.waitFor(frame =>
    frame.type === 'event' && match(frame.event.update), timeout)).event;
const waitForTurn = (client, turnId, status, timeout) => waitForUpdate(client, update =>
    update.type === 'turn_changed' && update.turn.turn_id === turnId && update.turn.status === status, timeout);

function checkEvents(events, start, turn, text) {
    const assistant = new Map();
    let sequence = start.sequence;
    for (const { position, update } of events) {
        assert.equal(position.stream_id, start.stream_id);
        assert.equal(position.sequence, ++sequence);
        if (assistantItem(update, turn)) assistant.set(update.item.item_id, update.item.text);
        if (update.type === 'text_delta') {
            assert.ok(assistant.has(update.item_id), 'delta precedes its item');
            assistant.set(update.item_id, assistant.get(update.item_id) + update.append);
        }
    }
    assert.equal([...assistant.values()].join(''), text);
}

async function verify(provider, completedText, waitPrompt) {
    const workspace = await mkdtemp(join(tmpdir(), 'kraken-ws-engine-'));
    const key = randomBytes(32).toString('hex');
    const installationId = randomUUID();
    const keyPath = join(workspace, 'key');
    await writeFile(keyPath, key, { mode: 0o600 });
    await writeFile(join(workspace, 'signed-in'), 'fixture');
    const child = spawn(binary, [], { cwd: workspace, stdio: ['ignore', 'pipe', 'inherit'], env: {
        ...process.env,
        CLAUDE_CONFIG_DIR: workspace, CODEX_CLIENT_VISUAL_FIXTURE: '',
        KRAKEN_SYNC_AUTH: 'key', KRAKEN_SYNC_PORT: '0', KRAKEN_SYNC_ORIGIN: origin,
        KRAKEN_SYNC_TOKEN_FILE: keyPath,
        KRAKEN_SYNC_INSTALLATION_ID: installationId, KRAKEN_SYNC_INSTALLATION_NAME: 'Workstation fixture',
        KRAKEN_SYNC_ENGINE: provider, KRAKEN_SYNC_ENGINE_MODEL: 'fixture-model', KRAKEN_SYNC_ENGINE_EFFORT: 'high',
        KRAKEN_SYNC_CODEX: fixture('fake_server.py'), KRAKEN_SYNC_CLAUDE: fixture('fake_claude.py'),
        KRAKEN_SYNC_WORKSPACE: workspace,
    } });
    const clients = [new Client(), new Client(), new Client()];
    let relay;
    try {
        const address = await listeningAddress(child);
        relay = await relayTo(address);
        const [first, second, replay] = clients;
        await Promise.all([first.connect(address, key, { wire: protobufProtocol }),
                           second.connect(relay.address, key, { wire: protobufProtocol })]);
        const describe = { type: 'describe_installation' };
        const installation = { type: 'installation', installation_id: installationId, name: 'Workstation fixture', online: true };
        assert.deepEqual(await first.call(describe), installation);
        assert.deepEqual(await second.call(describe), installation);
        const projects = await first.call({ type: 'list_projects' });
        const { chats } = await first.call({ type: 'list_chats', project_id: projects.projects[0].project_id });
        const chatId = chats[0].chat_id;
        const open = (client, after) => client.call({ type: 'open_chat', chat_id: chatId, after });
        const send = text => first.call({ type: 'send', chat_id: chatId, text });
        const opened = await open(first, null);
        assert.deepEqual(await open(second, null), opened);
        assert.equal(opened.sync.type, 'snapshot');

        const { window } = await first.call({ type: 'operation_window' });
        const submit = {
            type: 'execute_once', window, operation_id: randomUUID(),
            command: { type: 'send', chat_id: chatId, text: 'Verify private provider stdio.' },
        };
        const original = await first.call(submit);
        assert.deepEqual(await second.call(submit), original);
        const finished = await waitForTurn(first, original.turn_id, 'completed');
        await waitForTurn(second, original.turn_id, 'completed');
        const originalEvents = first.eventsAfter(opened.through);
        assert.deepEqual(second.eventsAfter(opened.through), originalEvents);
        checkEvents(originalEvents, opened.through, original.turn_id, completedText);

        await second.close();
        const missed = await send('Continue through the private provider.');
        const missedTerminal = await waitForTurn(first, missed.turn_id, 'completed');
        await replay.connect(relay.address, key, { wire: protobufProtocol });
        assert.deepEqual(await replay.call(describe), installation);
        const reopened = await open(replay, finished.position);
        assert.equal(reopened.sync.type, 'replay');
        assert.deepEqual(reopened.through, missedTerminal.position);
        await waitForTurn(replay, missed.turn_id, 'completed');
        const missedEvents = first.eventsAfter(finished.position);
        assert.deepEqual(replay.eventsAfter(finished.position), missedEvents);
        checkEvents(missedEvents, finished.position, missed.turn_id, completedText);

        const active = await send(waitPrompt);
        await waitForUpdate(replay, update => assistantItem(update, active.turn_id));
        assert.equal((await replay.call({ type: 'stop', chat_id: chatId, turn_id: active.turn_id })).type, 'accepted');
        await Promise.all([waitForTurn(first, active.turn_id, 'stopped'), waitForTurn(replay, active.turn_id, 'stopped')]);
        assert.deepEqual(first.eventsAfter(missedTerminal.position), replay.eventsAfter(missedTerminal.position));
        console.log(`${provider}: direct and relayed Protobuf clients shared the installation, receipt, replay, and Stop`);
    } finally {
        await Promise.allSettled(clients.map(client => client.close()));
        await relay?.close();
        if (child.exitCode === null && child.signalCode === null) {
            const exited = once(child, 'exit', { signal: AbortSignal.timeout(4000) });
            child.kill();
            await exited;
        }
        await rm(workspace, { recursive: true, force: true });
    }
}

await verify('codex', 'Streaming works.\nApproval response: decline.', 'Flood the fixture stream');
await verify('claude', 'Hello from Claude.', 'Wait for stop');

function deviceID(identity) {
    return createHash('sha256').update(identity.key).digest('hex').slice(0, 32);
}

function devices(root, ...args) {
    return execFileSync(binary, ['devices', join(root, 'state'), ...args], { encoding: 'utf8', stdio: ['ignore', 'pipe', 'pipe'] });
}

async function verifyInstallationPresence() {
    const root = await realpath(await mkdtemp(join('/tmp', 'kraken-installation-')));
    const key = randomBytes(32).toString('hex');
    const installationId = randomUUID();
    const ownerSocket = join(root, 'owner.sock');
    const tokenFile = join(root, 'key');
    const catalog = join(root, 'projects.json');
    await writeFile(tokenFile, key, { mode: 0o600 });
    await writeFile(catalog, JSON.stringify({ projects: [{ id: 'node2', title: 'Workstation', folder: root }] }), { mode: 0o600 });
    const authOrigin = 'https://kraken.example.test';
    const child = spawn(binary, [], { cwd: root, stdio: ['ignore', 'pipe', 'inherit'], env: {
        ...process.env, KRAKEN_SYNC_PORT: '0', KRAKEN_SYNC_AUTH: 'ntka', KRAKEN_SYNC_ORIGIN: authOrigin,
        KRAKEN_SYNC_OWNER_SUB: 'owner-fixture', KRAKEN_SYNC_TOKEN_FILE: tokenFile,
        KRAKEN_SYNC_ENGINE: 'claude-chat-only', KRAKEN_SYNC_WORKSPACES_FILE: catalog,
        KRAKEN_SYNC_STATE_DIR: join(root, 'state'), KRAKEN_DESKTOP_BRIDGE_SOCKET: ownerSocket,
        KRAKEN_SYNC_INSTALLATION_ID: installationId, KRAKEN_SYNC_INSTALLATION_NAME: 'Workstation fixture',
    } });
    const viewer = new Client();
    const owner = createServer(peer => {
        const lines = createInterface({ input: peer });
        lines.once('line', request => {
            assert.deepEqual(JSON.parse(request), { version: 1, operation: { type: 'hello' } });
            peer.end('{"type":"hello","engine":"disposable-owner"}\n');
        });
    });
    try {
        const address = await listeningAddress(child);
        const headers = { 'X-Kraken-Subject': 'owner-fixture', 'X-Kraken-Proxy-Key': key };
        const shell = await fetch(`http://${address}/`, { headers });
        assert.equal(shell.status, 200);
        assert.match(await shell.text(), /<html\b[^>]*\bdata-owner-workspaces="true"/);
        await viewer.connect(address, null, {
            origin: authOrigin, wire: protobufProtocol,
            headers,
        });
        const identity = { key: randomBytes(32).toString('hex'), name: 'Trusted viewer' };
        devices(root, 'approve', deviceID(identity), identity.name);
        await viewer.call({ type: 'identify_frontend', identity });
        const describe = () => viewer.call({ type: 'describe_installation' });
        const expected = { type: 'installation', installation_id: installationId, name: 'Workstation fixture' };
        assert.deepEqual(await describe(), { ...expected, online: false });
        owner.listen(ownerSocket);
        await once(owner, 'listening');
        await chmod(ownerSocket, 0o600);
        assert.deepEqual(await describe(), { ...expected, online: true });
        owner.close();
        await once(owner, 'close');
        assert.deepEqual(await describe(), { ...expected, online: false });
        console.log('The gateway reported when its owner came online and went offline under the same installation ID.');
    } finally {
        if (owner.listening) owner.close();
        await viewer.close();
        if (child.exitCode === null && child.signalCode === null) {
            const exited = once(child, 'exit', { signal: AbortSignal.timeout(4000) });
            child.kill();
            await exited;
        }
        await rm(root, { recursive: true, force: true });
    }
}

await verifyInstallationPresence();

async function verifyFrontendControl(ownerBinary, linked = false) {
    const root = await realpath(await mkdtemp(join('/tmp', 'kraken-control-')));
    const workspace = join(root, 'workspace');
    const profile = join(root, linked ? 'station-codex' : '.codex');
    const local = join(root, 'mac');
    const localSocket = join(root, 'mac.sock');
    const claude = join(root, 'station-claude');
    const localClaude = join(root, '.claude');
    const claudeSession = randomUUID();
    const ownerSocket = join(root, 'owner.sock');
    const tokenFile = join(root, 'key');
    const ledger = join(root, 'native-approvals.jsonl');
    const catalog = join(root, 'projects.json');
    const proxyKey = randomBytes(32).toString('hex');
    const thread = randomUUID();
    const timestamp = '2026-12-08T00:00:00Z';
    const authOrigin = 'https://kraken.example.test';
    const env = {
        ...process.env, CODEX_HOME: profile, KRAKEN_FIXTURE_THREAD_ID: thread,
        KRAKEN_FIXTURE_FIND_IMPORTED: '1', KRAKEN_FIXTURE_CAPTURE_ATTACHMENT: '1', KRAKEN_FIXTURE_CATALOG: '1',
        ...(linked ? { CLAUDE_CONFIG_DIR: claude, KRAKEN_HYDRA_RECONNECT_FIXTURE: '1' } : {}),
    };
    const phone = { key: randomBytes(32).toString('hex'), name: 'Phone' };
    const mac = { key: randomBytes(32).toString('hex'), name: 'Mac browser' };
    const tablet = { key: randomBytes(32).toString('hex'), name: 'Tablet' };
    const [first, second, reconnect, observer, extra] = Array.from({ length: 5 }, () => new Client());
    let owner, localOwner, gateway;
    try {
        await mkdir(workspace, { mode: 0o700 });
        const sessions = join(profile, 'sessions', '2026', '12', '08');
        await mkdir(sessions, { recursive: true, mode: 0o700 });
        await writeFile(join(workspace, 'recovery-case'), 'confirmed-release');
        await writeFile(join(sessions, `rollout-2026-12-08T00-00-00-${thread}.jsonl`), [
            { timestamp, type: 'session_meta', payload: {
                id: thread, timestamp, cwd: workspace, model_provider: 'openai', cli_version: '0.170.0',
            } },
            { timestamp, type: 'turn_context', payload: { cwd: workspace, turn_id: randomUUID() } },
            { timestamp, type: 'response_item', payload: { type: 'message', role: 'user', content: [{ type: 'input_text', text: 'Shared fixture chat' }] } },
        ].map(value => JSON.stringify(value)).join('\n') + '\n', { mode: 0o600 });
        await writeFile(tokenFile, proxyKey, { mode: 0o600 });
        await writeFile(ledger, '', { mode: 0o600 });
        const project = { id: 'fixture', title: linked ? 'Station' : 'Owner', folder: workspace, native_history: true };
        const projects = [project];
        const ownerArgs = ['--workspace', workspace, '--control-socket', ownerSocket,
            '--codex', fixture('fixtures/codex_recovery.py'), '--claude', linked ? fixture('fake_claude.py') : '/usr/bin/false'];
        if (linked) {
            const pairing = join(root, 'pairing');
            const maker = spawn('python3', ['-B', fixture('fixtures/protobuf_pairing.py'), pairing], { stdio: 'inherit' });
            assert.equal((await once(maker, 'exit'))[0], 0);
            const pairingFile = join(pairing, 'viewer.json');
            const { installation_id } = JSON.parse(await readFile(pairingFile, 'utf8'));
            project.linked_owner = { pairing: pairingFile, installation_id };
            ownerArgs.push('--owner-link', join(pairing, 'server.json'));
            env.KRAKEN_FIXTURE_MOVE_HISTORY = '1';
            await mkdir(local, { mode: 0o700 });
            await mkdir(join(root, '.codex', 'sessions'), { recursive: true, mode: 0o700 });
            await mkdir(localClaude, { mode: 0o700 });
            const sourceClaude = claudeSessionPath(claude, workspace, claudeSession);
            await mkdir(join(sourceClaude, '..'), { recursive: true, mode: 0o700 });
            const promptId = randomUUID();
            await writeFile(sourceClaude, [
                { type: 'user', uuid: promptId, cwd: '/old/workspace', message: { role: 'user', content: 'Saved Claude fixture prompt' } },
                { type: 'assistant', uuid: randomUUID(), parentUuid: promptId, message: {
                    role: 'assistant', content: [{ type: 'text', text: 'Saved Claude fixture reply' }],
                } },
            ].map(row => JSON.stringify({ cwd: workspace, sessionId: claudeSession, timestamp, ...row })).join('\n') + '\n', { mode: 0o600 });
            await writeFile(join(local, 'recovery-case'), 'confirmed-release');
            localOwner = spawn(ownerBinary, [
                '--workspace', local, '--control-socket', localSocket,
                '--codex', fixture('fixtures/codex_recovery.py'), '--claude', fixture('fake_claude.py'),
            ], { env: { ...env, CODEX_HOME: join(root, '.codex'), CLAUDE_CONFIG_DIR: localClaude }, stdio: 'ignore' });
            projects.unshift({ id: 'mac', title: 'Mac', folder: local, native_history: true });
        }
        await writeFile(catalog, JSON.stringify({ projects }), { mode: 0o600 });
        owner = spawn(ownerBinary, ownerArgs, { env, stdio: 'ignore' });
        const expires = Date.now() + 6000;
        for (const socket of [ownerSocket, ...(linked ? [localSocket] : [])]) {
            while (!(await stat(socket).catch(() => null))?.isSocket()) {
                assert.ok(Date.now() < expires && owner.exitCode === null, 'the fixture owner started');
                await delay(40);
            }
        }
        const startGateway = (nativeControl = true) => spawn(binary, [], { cwd: root, stdio: ['ignore', 'pipe', 'inherit'], env: {
            ...env, KRAKEN_SYNC_PORT: '0', KRAKEN_SYNC_AUTH: 'ntka', KRAKEN_SYNC_ORIGIN: authOrigin,
            KRAKEN_SYNC_OWNER_SUB: 'owner-fixture', KRAKEN_SYNC_TOKEN_FILE: tokenFile,
            KRAKEN_SYNC_ENGINE: 'claude-chat-only', KRAKEN_SYNC_WORKSPACES_FILE: catalog,
            KRAKEN_SYNC_STATE_DIR: join(root, 'state'), KRAKEN_SYNC_NATIVE_HISTORY_HOME: root,
            KRAKEN_DESKTOP_BRIDGE_SOCKET: linked ? localSocket : ownerSocket,
            ...(nativeControl ? { KRAKEN_SYNC_NATIVE_CONTROL: '1', KRAKEN_SYNC_APPROVAL_AUDIT: ledger } : {}),
            ...(linked ? { KRAKEN_SYNC_LOCAL_HANDOFF_SOCKET: localSocket } : {}),
        } });
        gateway = startGateway(!linked);
        let address = await listeningAddress(gateway);
        const checkDenied = async (command, code, wire) => {
            const client = new Client();
            try {
                await client.connect(address, null, { origin: authOrigin, wire, lease: randomUUID(), headers: {
                    'X-Kraken-Subject': 'owner-fixture', 'X-Kraken-Proxy-Key': proxyKey, 'X-Kraken-Client-IP': '192.0.2.10',
                } });
                const reply = await client.exchange(command);
                assert.equal(reply.type, 'error');
                assert.equal(reply.code, code);
                assert.ok(!client.frames.some(frame => frame.type !== 'error'));
                if (code === 'device_pending' && command.identity) assert.ok(reply.message.endsWith(deviceID(command.identity)));
            } finally { await client.close(); }
        };
        await checkDenied({ type: 'list_projects' }, 'device_pending', protocol);
        await checkDenied({ type: 'identify_frontend', identity: phone }, 'device_pending', protobufProtocol);
        for (const device of [phone, mac, tablet]) devices(root, 'approve', deviceID(device), device.name);
        const renewalErrors = [];
        async function attach(client, identity, wire = protobufProtocol) {
            const lease = randomUUID();
            const headers = { 'X-Kraken-Subject': 'owner-fixture', 'X-Kraken-Proxy-Key': proxyKey, 'X-Kraken-Client-IP': '192.0.2.10' };
            await client.connect(address, null, { origin: authOrigin, wire, headers, lease });
            const renew = setInterval(async () => {
                try {
                    const response = await fetch(`http://${address}/session`, {
                        method: 'POST', headers: { ...headers, Origin: authOrigin, 'X-Kraken-Socket-Lease': lease },
                        signal: AbortSignal.timeout(3000),
                    });
                    if (client.socket.readyState === WebSocket.OPEN) assert.equal(response.status, 204);
                } catch (error) {
                    if (client.socket.readyState === WebSocket.OPEN) renewalErrors.push(error);
                }
            }, 5000);
            client.socket.addEventListener('close', () => clearInterval(renew), { once: true });
            await client.call({ type: 'identify_frontend', identity });
            if (linked) {
                const result = await client.call({ type: 'list_projects' });
                assert.deepEqual(result.projects.map(row => row.project_id), ['mac', 'fixture']);
            }
            const { chats } = await client.call({ type: 'list_chats', project_id: 'fixture', cursor: null });
            const chat = chats.find(row => row.chat_id.includes(':codex:'))?.chat_id;
            assert.ok(chat, 'the same native chat is listed for both frontends');
            await client.call({ type: 'open_chat', chat_id: chat, after: null });
            return chat;
        }
        if (linked) {
            const readOnly = await attach(first, phone);
            const opened = await first.call({ type: 'open_chat', chat_id: readOnly, after: null });
            assert.equal(opened.sync.chat.read_only, true);
            assert.equal((await first.exchange({ type: 'send', chat_id: readOnly, text: 'Fixture write' })).type, 'error');
            await first.close();
            const stopped = once(gateway, 'exit', { signal: AbortSignal.timeout(4000) });
            gateway.kill();
            await stopped;
            gateway = startGateway();
            address = await listeningAddress(gateway);
            console.log('Native history remained read-only even with the linked owner available.');
        }
        const chat = await attach(first, phone);
        if (linked) {
            const history = await first.call({ type: 'list_chat_history', chat_id: chat, before: null });
            assert.ok(history.items.some(item => item.text.includes('Reply saved on the linked owner')));
            const unrelated = await first.call({ type: 'list_chats', project_id: 'mac', cursor: null });
            assert.ok(unrelated.chats.every(row => row.project_id === 'mac'));
        }
        const catalogRow = async () => {
            const { chats } = await first.call({ type: 'list_chats', project_id: 'fixture', cursor: null });
            return chats.find(row => row.chat_id === chat);
        };
        const localRow = await catalogRow();
        assert.equal(localRow.execution.state, 'local');
        assert.match(localRow.execution.key, /^[a-f0-9]{64}$/);
        assert.ok(!localRow.execution.key.includes(thread));
        const importing = join(profile, '.kraken-chat-imports', thread);
        await mkdir(importing, { recursive: true, mode: 0o700 });
        try {
            const pending = await catalogRow();
            assert.equal(pending.execution.key, localRow.execution.key);
            assert.equal(pending.execution.state, 'pending_publication');
            assert.equal(pending.read_only, true);
            await writeFile(join(importing, 'published'), '', { mode: 0o600 });
            assert.deepEqual((await catalogRow()).execution, localRow.execution);
        } finally {
            await rm(importing, { recursive: true, force: true });
        }
        console.log('The authenticated Protobuf catalog kept the chat key and reported publication state without waiting for a cache refresh.');
        assert.equal(await attach(second, mac), chat);
        const control = (client, change = { type: 'read' }) => client.call({ type: 'chat_control', chat_id: chat, change });
        const initial = (await control(first)).status;
        assert.equal(initial.shared, true);
        assert.equal((await control(second)).status.shared, true);
        const claim = (await control(first, { type: 'assign', expected: null, to: initial.here.id })).status.assignment;
        const mutation = { type: 'send', chat_id: chat, text: 'Confirm owner admission' };
        await first.close();
        assert.equal(await attach(reconnect, phone), chat);
        assert.equal(await attach(observer, tablet), chat);
        assert.deepEqual((await control(reconnect)).status.assignment, claim);
        const begin = { type: 'begin_attachments', chat_id: chat };
        await reconnect.call(begin);
        await second.call(begin);
        const notes = Buffer.alloc(30 * 1024, 0x7a);
        const photo = Buffer.from('iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+jRZkAAAAASUVORK5CYII=', 'base64');
        const upload = async (name, content) => {
            const id = randomUUID();
            const chunkSize = 24 * 1024;
            for (let offset = 0; offset < content.length; offset += chunkSize) {
                await second.call({
                    type: 'upload_attachment', chat_id: chat, id, name, size: content.length,
                    offset, data: content.subarray(offset, offset + chunkSize).toString('base64'),
                });
            }
            return id;
        };
        const attachments = [await upload('notes.txt', notes), await upload('photo.png', photo)];
        const otherViewerAttachment = await observer.exchange({ ...mutation, attachments });
        assert.equal(otherViewerAttachment.type, 'error');
        const { window } = await second.call({ type: 'operation_window' });
        const delivery = {
            type: 'execute_once', window, operation_id: randomUUID(), command: { ...mutation, attachments },
        };
        const accepted = await second.call(delivery);
        assert.deepEqual(await second.call(delivery), accepted);
        assert.equal(accepted.type, 'turn_accepted');
        const viewers = [second, reconnect, observer];
        for (const status of ['running', 'completed']) {
            const [driverEvent, ...viewerEvents] = await Promise.all(viewers.map(client =>
                waitForTurn(client, accepted.turn_id, status, 12000)));
            for (const event of viewerEvents) assert.deepEqual(event, driverEvent);
        }
        for (const client of viewers) {
            const turns = client.frames.filter(frame => frame.event?.update.type === 'turn_changed');
            assert.deepEqual(turns.map(frame => frame.event.update.turn.turn_id), [accepted.turn_id, accepted.turn_id]);
        }
        const input = JSON.parse(await readFile(join(workspace, 'attachment-turn.json'), 'utf8'));
        const document = input.find(item => item.type === 'mention');
        const image = input.find(item => item.type === 'localImage');
        assert.equal(document.name, 'notes.txt');
        assert.ok(document.path.startsWith(join(workspace, '.kraken-attachments') + '/'));
        assert.ok(image.path.startsWith(join(workspace, '.kraken-attachments') + '/'));
        assert.deepEqual(await readFile(document.path), notes);
        assert.deepEqual(await readFile(image.path), photo);
        console.log('The desktop uploaded a multi-chunk file and a photo. The provider received both exactly once.');
        const legacyAssignments = join(profile, '.kraken-chat-control');
        await chmod(legacyAssignments, 0o000);
        try {
            for (const client of [reconnect, observer]) {
                const { turn_id: next } = await client.call({ ...mutation, text: 'Follow up from another frontend' });
                assert.notEqual(next, accepted.turn_id);
                const [desktopEvent, phoneEvent, tabletEvent] = await Promise.all(viewers.map(viewer =>
                    waitForTurn(viewer, next, 'completed', 12000)));
                assert.deepEqual(phoneEvent, desktopEvent);
                assert.deepEqual(tabletEvent, desktopEvent);
            }
        } finally {
            await chmod(legacyAssignments, 0o700);
        }
        assert.deepEqual((await control(second)).status.assignment, claim);
        assert.deepEqual(renewalErrors, []);
        console.log('The desktop, reconnected phone, and tablet sent into the same chat without transferring control.');
        if (!linked) {
            assert.equal(await attach(extra, phone, protocol), chat);
            const closed = [extra, reconnect].map(client => once(client.socket, 'close', { signal: AbortSignal.timeout(3500) }));
            devices(root, 'disown', deviceID(phone));
            await Promise.all(closed);
            const registry = devices(root, 'list');
            assert.equal(JSON.parse(registry).find(row => row.id === deviceID(phone)).state, 'revoked');
            assert.ok(!registry.includes(phone.key));
            assert.throws(() => devices(root, 'approve', deviceID(phone), phone.name), /Revoked/);
            await checkDenied({ type: 'identify_frontend', identity: phone }, 'device_revoked', protobufProtocol);
            await checkDenied({ type: 'identify_frontend', identity: { ...phone, key: randomBytes(32).toString('hex') } }, 'device_pending', protocol);
            assert.equal((await second.call({ type: 'open_chat', chat_id: chat, after: null })).sync.chat.chat_id, chat);
            const assignment = (...args) => execFileSync(ownerBinary, ['chat-devices', workspace, ownerSocket, ...args],
                { cwd: root, env, encoding: 'utf8', stdio: ['ignore', 'pipe', 'pipe'] });
            const saved = JSON.parse(assignment('list')).find(row => row.thread === thread);
            assert.equal(saved.controller.revision, claim.revision);
            assert.equal(saved.local, true);
            assert.throws(() => assignment('disown', thread, randomUUID()), /controller changed/);
            assert.deepEqual((await control(second)).status.assignment, claim);
            assignment('disown', thread, claim.revision);
            const reclaimed = (await control(second)).status;
            assert.equal(reclaimed.assignment, null);
            const replacement = (await control(second, { type: 'assign', expected: null, to: reclaimed.here.id })).status;
            assert.equal(replacement.assignment.frontend.id, reclaimed.here.id);
            assert.throws(() => assignment('disown', thread, claim.revision), /controller changed/);
            await exerciseOwner(second, chat, workspace, 'Trusted desktop continued the original chat');
            console.log('The owner cleared only the lost phone’s matching chat assignment. The trusted desktop claimed it and stale revisions were rejected.');
            await Promise.all([second.close(), observer.close()]);
            const exited = once(gateway, 'exit', { signal: AbortSignal.timeout(4000) });
            gateway.kill();
            await exited;
            gateway = startGateway();
            address = await listeningAddress(gateway);
            await checkDenied({ type: 'identify_frontend', identity: phone }, 'device_revoked', protocol);
            assert.equal(await attach(second, mac), chat);
            console.log('Disown closed the lost phone’s JSON and Protobuf sessions. A new key required approval. The desktop continued the original chat and revocation survived restart.');
        }
        if (linked) {
            console.log('The hosted catalog, history, turn delivery and attachments routed through the pinned linked owner.');
            const targets = { type: 'list_chat_move_targets', chat_id: chat };
            const reviewMove = { type: 'review_chat_move', chat_id: chat, destination_project_id: 'mac' };
            assert.deepEqual((await reconnect.call(targets)).projects.map(project => project.project_id), ['mac']);
            const forged = await reconnect.exchange({ ...reviewMove, destination_project_id: 'arbitrary' });
            assert.equal(forged.code, 'not_found');
            const { review: canceled } = await reconnect.call(reviewMove);
            assert.equal(canceled.confirmed, false);
            assert.equal((await catalogRowFor(reconnect, 'fixture', chat)).execution.state, 'local');
            await reconnect.call({ type: 'cancel_chat_move', chat_id: chat, review_id: canceled.review_id });
            assert.equal((await reconnect.call(targets)).pending, null);
            const { review } = await reconnect.call(reviewMove);
            assert.notEqual(review.review_id, canceled.review_id);
            assert.equal((await second.call(targets)).pending.review_id, review.review_id);
            assert.match(review.source, /^Station/);
            assert.match(review.destination, /^Mac/);
            assert.ok(review.bytes > 0);

            await Promise.all([second, reconnect, observer].map(client => client.close()));
            const exited = once(gateway, 'exit', { signal: AbortSignal.timeout(4000) });
            gateway.kill();
            await exited;
            gateway = startGateway();
            address = await listeningAddress(gateway);
            assert.equal(await attach(reconnect, phone), chat);
            assert.equal(await attach(second, mac), chat);
            assert.equal((await reconnect.call(targets)).pending.review_id, review.review_id);
            const confirm = { type: 'confirm_chat_move', chat_id: chat, review_id: review.review_id };
            const moved = await reconnect.call(confirm);
            const releasedEvent = await second.waitFor(frame => frame.event?.chat_id === chat &&
                frame.event.update.type === 'chat_execution_changed');
            assert.equal(releasedEvent.event.update.read_only, true);
            assert.equal(releasedEvent.event.update.execution.state, 'released');
            await second.close();
            assert.deepEqual(await reconnect.call(confirm), moved);
            assert.equal(moved.project_id, 'mac');
            assert.equal(moved.execution_key, localRow.execution.key);
            assert.equal((await catalogRowFor(reconnect, 'mac', moved.chat_id)).execution.state, 'local');
            const release = await catalogRowFor(reconnect, 'fixture', chat);
            assert.equal(release.read_only, true);
            assert.equal(release.execution.state, 'released');
            assert.equal((await reconnect.exchange({ ...mutation, text: 'Old owner must refuse' })).type, 'error');

            const movedOpen = await reconnect.call({ type: 'open_chat', chat_id: moved.chat_id, after: null });
            assert.ok(!movedOpen.sync.chat.read_only);
            assert.equal(movedOpen.sync.chat.execution.key, moved.execution_key);
            const macHistory = await reconnect.call({ type: 'list_chat_history', chat_id: moved.chat_id, before: null });
            assert.ok(macHistory.items.some(item => item.text.includes('Reply saved on the linked owner')));
            await exerciseOwner(reconnect, moved.chat_id, local, 'Continue on Mac');
            const { review: back } = await reconnect.call({
                type: 'review_chat_move', chat_id: moved.chat_id, destination_project_id: 'fixture',
            });
            const returned = await reconnect.call({
                type: 'confirm_chat_move', chat_id: moved.chat_id, review_id: back.review_id,
            });
            assert.equal(returned.chat_id, chat);
            assert.equal(returned.execution_key, moved.execution_key);
            const returnedOpen = await reconnect.call({ type: 'open_chat', chat_id: chat, after: null });
            assert.ok(!returnedOpen.sync.chat.read_only);
            assert.equal((await catalogRowFor(reconnect, 'mac', moved.chat_id)).execution.state, 'released');
            await exerciseOwner(reconnect, chat, workspace, 'Continue on Station');
            console.log('A reviewed move survived a gateway restart, retained history and exercised both execution owners on a round trip.');
            await verifyClaudeMove(reconnect, second, phone, mac, attach, workspace, local, claude, localClaude, claudeSession, ledger);
        }
    } finally {
        await Promise.allSettled([first, second, reconnect, observer, extra].map(client => client.close()));
        for (const child of [gateway, owner, localOwner]) {
            if (child && child.exitCode === null && child.signalCode === null) {
                const exited = once(child, 'exit', { signal: AbortSignal.timeout(4000) });
                child.kill();
                await exited;
            }
        }
        await rm(root, { recursive: true, force: true });
    }
}

async function catalogRowFor(client, project, chat) {
    const { chats } = await client.call({ type: 'list_chats', project_id: project, cursor: null });
    const row = chats.find(row => row.chat_id === chat);
    assert.ok(row, `Chat is listed in ${project}`);
    return row;
}

async function exerciseOwner(client, chat, owner, text) {
    const accepted = await client.call({ type: 'send', chat_id: chat, text });
    await client.waitFor(frame => frame.event?.chat_id === chat && frame.event.update.type === 'turn_changed' &&
        frame.event.update.turn.turn_id === accepted.turn_id && frame.event.update.turn.status === 'completed', 12000);
    const input = JSON.parse(await readFile(join(owner, 'attachment-turn.json'), 'utf8'));
    assert.ok(input.some(item => item.type === 'text' && item.text === text));
}

function claudeSessionPath(profile, workspace, session) {
    return join(profile, 'projects', workspace.replace(/[^A-Za-z0-9]/g, '-'), session + '.jsonl');
}

async function verifyClaudeMove(first, second, phone, mac, attach, station, laptop, stationProfile, laptopProfile, session, ledger) {
    await attach(second, mac);
    const { chats } = await first.call({ type: 'list_chats', project_id: 'fixture', cursor: null });
    const original = chats.find(chat => chat.chat_id.includes(':claude:'));
    assert.ok(original?.execution?.key);
    const open = (client, chat_id) => client.call({ type: 'open_chat', chat_id, after: null });
    await open(first, original.chat_id);
    await open(second, original.chat_id);
    const tool = await first.call({ type: 'send', chat_id: original.chat_id, text: 'Use a tool' });
    const prompted = await second.waitFor(frame => frame.event?.chat_id === original.chat_id &&
        frame.event.update.type === 'native_interaction_changed' && frame.event.update.interaction?.type === 'command');
    const prompt = prompted.event.update.interaction;
    const decision = {
        type: 'answer_native_interaction', chat_id: original.chat_id, request: prompt.request,
        interaction_id: prompt.interaction_id, decision: { type: 'command', accepted: true },
    };
    const answers = await Promise.all([first.exchange(decision), second.exchange(decision)]);
    assert.equal(answers.filter(result => result.result?.type === 'accepted').length, 1);
    assert.equal(answers.filter(result => result.code === 'conflict').length, 1);
    await waitForTurn(first, tool.turn_id, 'completed', 12000);
    const decisions = (await readFile(ledger, 'utf8')).trim().split('\n').map(JSON.parse);
    assert.equal(decisions.filter(entry => entry.interaction_id === prompt.interaction_id).length, 1);
    assert.equal(decisions[0].subject, 'owner-fixture');
    assert.equal(decisions[0].decision, 'allow_once');
    assert.equal(decisions[0].ip, '192.0.2.10');
    console.log('One native approval won across two clients and was written once to the audit log.');
    const from = claudeSessionPath(stationProfile, station, session);
    const to = claudeSessionPath(laptopProfile, laptop, session);
    const send = async (chat_id, text) => {
        const { turn_id } = await first.call({ type: 'send', chat_id, text });
        try {
            await waitForTurn(first, turn_id, 'completed', 12000);
        } catch (error) {
            if (first.socket.readyState === WebSocket.OPEN) throw error;
            // A changed transcript window requests a snapshot by closing the Protobuf stream.
            await attach(first, phone);
            const { sync } = await open(first, chat_id);
            if (sync.turn?.turn_id !== turn_id || sync.turn.status !== 'completed') {
                await waitForTurn(first, turn_id, 'completed', 12000);
            }
        }
    };
    await send(original.chat_id, 'Claude turn on Station before moving');
    const reviewCommand = { type: 'review_chat_move', chat_id: original.chat_id, destination_project_id: 'mac' };
    const { review: previous } = await first.call(reviewCommand);
    await send(original.chat_id, 'Claude changed the source after review');
    const old = await first.exchange({ type: 'confirm_chat_move', chat_id: original.chat_id, review_id: previous.review_id });
    assert.equal(old.code, 'conflict');
    assert.equal((await catalogRowFor(first, 'fixture', original.chat_id)).execution.state, 'local');
    const move = async (chat_id, destination_project_id) => {
        const { review } = await first.call({ type: 'review_chat_move', chat_id, destination_project_id });
        assert.equal(review.provider, 'anthropic');
        const confirm = { type: 'confirm_chat_move', chat_id, review_id: review.review_id };
        const completed = await first.call(confirm);
        assert.deepEqual(await first.call(confirm), completed);
        assert.equal(completed.execution_key, original.execution.key);
        return completed.chat_id;
    };
    const moved = await move(original.chat_id, 'mac');
    assert.ok(!(await open(first, moved)).sync.chat.read_only);
    assert.equal((await catalogRowFor(first, 'fixture', original.chat_id)).execution.state, 'released');
    assert.equal((await second.exchange({ type: 'send', chat_id: original.chat_id, text: 'Refuse a turn on the former owner' })).type, 'error');
    const movedLog = await readFile(to, 'utf8');
    assert.match(movedLog, /Saved Claude fixture reply/);
    assert.match(movedLog, /Claude changed the source after review/);
    assert.ok(movedLog.split('\n').filter(Boolean).map(JSON.parse).every(row => !row.cwd || row.cwd === laptop));
    await send(moved, 'Claude turn on Mac after moving');
    assert.match(await readFile(to, 'utf8'), /Claude turn on Mac after moving/);
    assert.doesNotMatch(await readFile(from, 'utf8'), /Claude turn on Mac after moving/);
    const returned = await move(moved, 'fixture');
    assert.equal(returned, original.chat_id);
    assert.equal((await catalogRowFor(first, 'mac', moved)).execution.state, 'released');
    assert.ok(!(await open(first, returned)).sync.chat.read_only);
    await send(returned, 'Claude continued on Station after returning');
    const returnedLog = await readFile(from, 'utf8');
    assert.match(returnedLog, /Claude turn on Mac after moving/);
    assert.match(returnedLog, /Claude continued on Station after returning/);
    console.log('Claude retained its session ID and history through two signed moves, and ran only on the selected owner.');
}

if (process.argv[3]) {
    const owner = await realpath(process.argv[3]);
    await verifyFrontendControl(owner);
    await verifyFrontendControl(owner, true);
}

async function verifyAuditedApproval(failAudit = false) {
    const workspace = await realpath(await mkdtemp(join(tmpdir(), 'kraken-ws-approval-')));
    const key = randomBytes(32).toString('hex');
    const keyPath = join(workspace, 'key');
    const ledger = join(workspace, 'decisions.jsonl');
    const existing = '{"event":"existing"}\n';
    await writeFile(keyPath, key, { mode: 0o600 });
    await writeFile(ledger, existing, { mode: 0o600 });
    await writeFile(join(workspace, 'signed-in'), 'fixture');
    const authOrigin = 'https://kraken.example.test';
    const subject = 'owner-fixture';
    const executable = failAudit ? '/bin/sh' : binary;
    const args = failAudit
        ? ['-c', 'trap "" XFSZ; ulimit -f 0; exec "$1"', 'kraken-audit-limit', binary]
        : [];
    const child = spawn(executable, args, { cwd: workspace, stdio: ['ignore', 'pipe', 'inherit'], env: {
        ...process.env,
        CLAUDE_CONFIG_DIR: workspace, CODEX_CLIENT_VISUAL_FIXTURE: '',
        KRAKEN_SYNC_AUTH: 'ntka', KRAKEN_SYNC_PORT: '0', KRAKEN_SYNC_ORIGIN: authOrigin,
        KRAKEN_SYNC_OWNER_SUB: subject, KRAKEN_SYNC_TOKEN_FILE: keyPath,
        KRAKEN_SYNC_ENGINE: 'codex', KRAKEN_SYNC_ENGINE_MODEL: 'fixture-model',
        KRAKEN_SYNC_ENGINE_EFFORT: 'high',
        KRAKEN_SYNC_CODEX: fixture('fake_server.py'), KRAKEN_SYNC_CLAUDE: fixture('fake_claude.py'),
        KRAKEN_SYNC_WORKSPACE: workspace, KRAKEN_SYNC_APPROVAL_AUDIT: ledger,
    } });
    const [phone, desktop, reconnect, forged] = [new Client(), new Client(), new Client(), new Client()];
    const connect = (client, ip, wire = protobufProtocol, owner = subject) =>
        client.connect(address, null, {
            origin: authOrigin, wire, headers: {
                'X-Kraken-Subject': owner, 'X-Kraken-Proxy-Key': key,
                'X-Kraken-Client-IP': ip, 'User-Agent': 'Kraken approval fixture',
            },
        });
    let address;
    try {
        address = await listeningAddress(child);
        await assert.rejects(connect(forged, '192.0.2.3', protobufProtocol, 'forged-owner'), /handshake/);
        await Promise.all([connect(phone, '192.0.2.1'), connect(desktop, '192.0.2.2', protocol)]);
        const projects = await desktop.call({ type: 'list_projects' });
        const { chats } = await desktop.call({ type: 'list_chats', project_id: projects.projects[0].project_id });
        const chat = chats[0].chat_id;
        const open = client => client.call({ type: 'open_chat', chat_id: chat, after: null });
        await Promise.all([open(phone), open(desktop)]);
        const turn = await desktop.call({ type: 'send', chat_id: chat, text: 'Verify explicit approval.' });
        const approvalOn = client => waitForUpdate(client, update => update.type === 'approval_requested');
        const [onPhone, onDesktop] = await Promise.all([approvalOn(phone), approvalOn(desktop)]);
        assert.deepEqual(onPhone, onDesktop);
        const approval = onPhone.update.approval;
        assert.equal(approval.command, 'pwd');
        assert.equal(approval.turn_id, turn.turn_id);
        await connect(reconnect, '192.0.2.4');
        assert.deepEqual((await open(reconnect)).sync.pending_approvals, [approval]);

        const answer = (client, decision) => client.exchange({
            type: 'answer_approval', chat_id: chat, approval_id: approval.approval_id, decision,
        });
        if (failAudit) {
            const refusal = await answer(phone, 'approve');
            assert.equal(refusal.code, 'unavailable');
            assert.match(refusal.message, /audit could not be written/);
            assert.equal((await answer(desktop, 'approve')).code, 'unavailable');
            assert.equal(await readFile(ledger, 'utf8'), existing);
            assert.deepEqual((await open(reconnect)).sync.pending_approvals, [approval]);
            assert.ok(!desktop.frames.some(frame => frame.event?.update.type === 'approval_resolved'));
            console.log('An unwritable audit blocked approval and left the request pending.');
            return;
        }
        const answers = await Promise.all([answer(phone, 'approve'), answer(desktop, 'deny')]);
        assert.equal(answers.filter(frame => frame.type === 'reply').length, 1);
        assert.equal(answers.find(frame => frame.type === 'error').code, 'conflict');
        const winner = answers[0].type === 'reply' ? 'approve' : 'deny';
        const resolvedOn = client => waitForUpdate(client, update =>
            update.type === 'approval_resolved' && update.approval_id === approval.approval_id);
        const [resolvedPhone, resolvedDesktop, resolvedReconnect] = await Promise.all(
            [resolvedOn(phone), resolvedOn(desktop), resolvedOn(reconnect)]);
        assert.deepEqual(resolvedDesktop, resolvedPhone);
        assert.deepEqual(resolvedReconnect, resolvedPhone);
        assert.equal(resolvedPhone.update.resolution, winner === 'approve' ? 'approved' : 'denied');
        const status = winner === 'approve' ? 'accept' : 'decline';
        await waitForUpdate(desktop, update =>
            update.type === 'text_delta' && update.append === `\nApproval response: ${status}.`);
        assert.equal((await answer(phone, 'approve')).code, 'conflict');

        const report = await readFile(ledger, 'utf8');
        assert.ok(report.startsWith(existing), 'existing audit records were retained');
        const rows = report.trim().split('\n').map(line => JSON.parse(line));
        assert.equal(rows.length, 2, 'exactly one audited winner');
        const audit = rows[1];
        assert.equal(audit.decision, winner);
        assert.equal(audit.subject, subject);
        assert.equal(audit.ip, winner === 'approve' ? '192.0.2.1' : '192.0.2.2');
        assert.equal(audit.command, 'pwd');
        assert.equal(audit.approval_id, approval.approval_id);
        assert.match(audit.client_id, /^[a-f0-9-]{36}$/);
        const orderedApproval = Object.fromEntries(
            ['approval_id', 'turn_id', 'summary', 'command'].map(field => [field, approval[field]]));
        assert.equal(audit.approval_sha256,
            createHash('sha256').update(JSON.stringify(orderedApproval)).digest('hex'));
        console.log('Protobuf and JSON clients agreed on one approval, replay, and one durable audit entry.');
    } finally {
        await Promise.allSettled([phone, desktop, reconnect, forged].map(client => client.close()));
        if (child.exitCode === null && child.signalCode === null) {
            const exited = once(child, 'exit', { signal: AbortSignal.timeout(4000) });
            child.kill();
            await exited;
        }
        await rm(workspace, { recursive: true, force: true });
    }
}

await verifyAuditedApproval();
await verifyAuditedApproval(true);
