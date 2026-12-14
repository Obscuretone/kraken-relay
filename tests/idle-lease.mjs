// Node 26. Exercise the shipped viewer against a real private loopback gateway.
// Synthetic device, identity and catalog. No browser, saved account or provider.
import assert from 'node:assert/strict';
import { spawn, execFileSync } from 'node:child_process';
import { createHash, randomBytes, randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { mkdir, mkdtemp, realpath, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { createInterface } from 'node:readline';
import { setTimeout as delay } from 'node:timers/promises';
import { pathToFileURL } from 'node:url';

const [path, viewerDir] = process.argv.slice(2);
assert(path, 'Pass the path to kraken-sync-dev and optionally the bundled edge directory.');
const binary = await realpath(path);
const script = viewerDir ? pathToFileURL(resolve(viewerDir, 'app.js')) : new URL('../web/sync/app.js', import.meta.url);
const root = await realpath(await mkdtemp(join(tmpdir(), 'kraken-direct-lease-')));
const home = join(root, 'owner');
const workspace = join(root, 'workspace');
const origin = 'https://kraken.fixture.invalid';
const secret = randomBytes(32).toString('hex');
const thread = randomUUID();
const title = 'Saved lease test chat';
const catalogTitle = `Claude · ${title}`;
const draft = 'Unsent text stays in the chat.';
const headers = { Origin: origin, 'X-Kraken-Subject': 'fixture-owner', 'X-Kraken-Proxy-Key': secret };
const history = join(home, '.claude', 'projects', workspace.replace(/[^A-Za-z0-9]/g, '-'));
const key = join(root, 'key');
const catalog = join(root, 'projects.json');
const nativeFetch = fetch;
const NativeSocket = WebSocket;
const sockets = [];
let gateway;
let legacy;
let viewer;

class Element extends EventTarget {
  children = [];
  dataset = {};
  style = { setProperty() {}, removeProperty() {} };
  classList = { add() {}, remove() {}, toggle() {} };
  value = '';
  open = false;
  get options() { return this.children; }
  get selectedOptions() { return this.children.filter(child => child.value === this.value); }
  get length() { return this.children.length; }
  [Symbol.iterator]() { return this.children[Symbol.iterator](); }
  replaceChildren(...children) {
    this.children = children;
    if (this.select) this.value = children[0]?.value ?? '';
  }
  append(...children) { this.children.push(...children); }
  prepend() {}
  insertBefore() {}
  setAttribute() {}
  removeAttribute() {}
  querySelectorAll() { return []; }
  close() { this.open = false; }
  showModal() { this.open = true; }
}
const elements = new Map();
const element = id => {
  if (id === 'automations') return null;
  if (!elements.has(id)) {
    const item = new Element();
    item.select = ['projects', 'chats', 'control-destination', 'model-vendor', 'model-choice', 'model-effort',
      'new-chat-vendor', 'new-chat-model', 'new-chat-effort'].includes(id);
    elements.set(id, item);
  }
  return elements.get(id);
};
const until = async (message, test) => {
  const deadline = Date.now() + 6000;
  while (Date.now() < deadline) {
    if (test()) return;
    await delay(25);
  }
  assert.fail(`${message} Connection=${element('connection').textContent}, workspace=${element('projects').value}, chats=${element('chats').options.map(option => option.text).join(', ')}, feedback=${element('feedback').textContent}.`);
};

try {
  await mkdir(workspace, { mode: 0o700 });
  await mkdir(join(root, 'state'), { mode: 0o700 });
  await mkdir(history, { recursive: true, mode: 0o700 });
  await writeFile(join(history, `${thread}.jsonl`), [
    { type: 'user', cwd: workspace, sessionId: thread, uuid: randomUUID(), message: { role: 'user', content: title } },
    { type: 'assistant', cwd: workspace, sessionId: thread, uuid: randomUUID(), message: { role: 'assistant', content: 'Fixture reply.' } },
  ].map(row => JSON.stringify(row)).join('\n') + '\n', { mode: 0o600 });
  await writeFile(key, secret, { mode: 0o600 });
  await writeFile(catalog, JSON.stringify({ projects: [
    { id: 'laptop', title: 'Laptop', folder: workspace, native_history: true },
  ] }), { mode: 0o600 });
  gateway = spawn(binary, [], { cwd: root, stdio: ['ignore', 'pipe', 'inherit'], env: {
    HOME: home, PATH: process.env.PATH, KRAKEN_SYNC_AUTH: 'ntka', KRAKEN_SYNC_PORT: '0', KRAKEN_SYNC_ORIGIN: origin,
    KRAKEN_SYNC_OWNER_SUB: 'fixture-owner', KRAKEN_SYNC_TOKEN_FILE: key, KRAKEN_SYNC_ENGINE: 'claude-chat-only',
    KRAKEN_SYNC_WORKSPACES_FILE: catalog, KRAKEN_SYNC_STATE_DIR: join(root, 'state'),
    KRAKEN_SYNC_NATIVE_HISTORY_HOME: home, KRAKEN_DESKTOP_BRIDGE_SOCKET: join(root, 'no-owner.sock'),
    KRAKEN_SYNC_INSTALLATION_ID: randomUUID(), KRAKEN_SYNC_INSTALLATION_NAME: 'Lease fixture',
  } });
  const lines = createInterface({ input: gateway.stdout });
  const startup = AbortSignal.timeout(8000);
  const [line] = await Promise.race([
    once(lines, 'line', { signal: startup }),
    once(gateway, 'exit', { signal: startup }).then(([status, signal]) => {
      throw new Error(`Gateway exited before listening (${signal ?? status})`);
    }),
  ]);
  const address = line.match(/127\.0\.0\.1:\d+$/)?.[0];
  assert.ok(address);
  const page = await nativeFetch(`http://${address}/`, { headers });
  assert.equal(page.status, 200);
  const html = new Element();
  const htmlSource = await page.text();
  const tag = htmlSource.match(/<html[^>]+>/)?.[0];
  html.dataset.auth = tag.match(/data-auth="([^"]+)"/)?.[1];
  html.dataset.ownerWorkspaces = tag.match(/data-owner-workspaces="([^"]+)"/)?.[1];
  assert.equal(html.dataset.auth, 'ntka');
  assert.equal(html.dataset.ownerWorkspaces, 'true');
  console.log(`Authenticated gateway page mode: ${html.dataset.ownerWorkspaces === 'true' ? 'owner workspaces' : 'generic'}.`);

  Object.assign(globalThis, {
    document: Object.assign(new EventTarget(), {
      documentElement: html, getElementById: element, createElement: () => new Element(), hidden: true,
    }),
    window: new EventTarget(),
    location: new URL(origin),
    matchMedia: () => Object.assign(new EventTarget(), { matches: false }),
    Option: class { constructor(text, value) { this.text = text; this.value = value; } },
  });
  const keyMaterial = randomBytes(32).toString('hex');
  const id = createHash('sha256').update(keyMaterial).digest('hex').slice(0, 32);
  const memory = new Map([['kraken-hosted-device-v2', keyMaterial]]);
  const manage = (...args) => execFileSync(binary, ['devices', join(root, 'state'), ...args], {
    stdio: 'pipe', env: { HOME: home, PATH: process.env.PATH },
  });
  manage('approve', id, 'Idle test client');
  Object.defineProperty(globalThis, 'localStorage', { value: {
    getItem: name => memory.get(name) ?? null, setItem: (name, value) => memory.set(name, value),
  } });
  const renewals = [];
  let dropped = 0, active = 0, paused = false;
  const start = performance.now();
  globalThis.fetch = async (path, options = {}) => {
    assert.equal(path, '/session');
    if (options.method !== 'POST') return nativeFetch(`http://${address}/session`, { ...options, headers });
    assert.equal(++active, 1, 'Renewals overlapped');
    try {
      const started = Math.round(performance.now() - start);
      if (dropped < 2) {
        await delay(2750);
        dropped++;
        renewals.push({ started, status: dropped === 1 ? 'network loss' : 503 });
        if (dropped === 1) throw new TypeError('Temporarily offline');
        return new Response(null, {status: 503});
      }
      if (paused) throw new TypeError('Offline');
      const reply = await nativeFetch(`http://${address}/session`, {
        ...options, headers: { ...headers, ...options.headers },
      });
      renewals.push({ started, status: reply.status });
      return reply;
    } finally { active--; }
  };
  globalThis.WebSocket = class extends NativeSocket {
    constructor(url, protocols) {
      assert.equal(url, 'wss://kraken.fixture.invalid/v1/socket');
      super(`ws://${address}/v1/socket`, { protocols, headers });
      sockets.push({ socket: this, protocols });
    }
  };
  const nativeInterval = globalThis.setInterval;
  globalThis.setInterval = (...args) => nativeInterval(...args).unref();
  viewer = await import(script);
  const first = sockets[0];
  const prefix = 'kraken.lease.';
  const lease = first.protocols.find(protocol => protocol.startsWith(prefix))?.slice(prefix.length);
  assert(lease);
  // Pass device admission so the control measures the actual lease deadline.
  legacy = new NativeSocket(`ws://${address}/v1/socket`, { protocols: ['kraken.v1'], headers });
  const legacyClosed = once(legacy, 'close', { signal: AbortSignal.timeout(26000) });
  await once(legacy, 'open', { signal: AbortSignal.timeout(4000) });
  const admission = once(legacy, 'message', { signal: AbortSignal.timeout(4000) });
  legacy.send(JSON.stringify({ version: 1, request_id: 'legacy', command: {
    type: 'identify_frontend', identity: { name: 'Idle control', key: keyMaterial },
  }}));
  assert.equal(JSON.parse((await admission)[0].data).type, 'reply');

  await until('The saved chat did not appear.', () => element('chats').options.some(option => option.text === catalogTitle));
  element('chats').value = element('chats').options.find(option => option.text === catalogTitle).value;
  element('chats').dispatchEvent(new Event('change'));
  await until('The viewer did not open the saved chat.', () => element('chat-title').textContent === catalogTitle);
  element('message').value = draft;
  element('message').dispatchEvent(new Event('input'));
  await legacyClosed;
  const elapsed = (performance.now() - start) / 1000;
  assert.ok(elapsed >= 19 && elapsed < 24, `legacy interval was ${elapsed.toFixed(2)}s`);
  console.log(`A client without a renewable lease disconnected after ${elapsed.toFixed(2)}s.`);
  console.log('Idle renewals (milliseconds from start)', renewals);
  assert.equal(first.socket.readyState, NativeSocket.OPEN, 'Lost a valid socket after two late failures');
  assert.equal(sockets.length, 1);
  assert.equal(renewals[2]?.status, 204);
  assert.equal(element('chat-title').textContent, catalogTitle);
  assert.equal(element('message').value, draft);
  const response = await nativeFetch(`http://${address}/session`, {
    method: 'POST', headers: { ...headers, Origin: 'https://other.fixture.invalid', 'X-Kraken-Socket-Lease': lease },
  });
  assert.equal(response.status, 403);
  console.log('PASS  Idle viewer survived two slow failures on the original socket. Wrong origin denied.');
  paused = true;
  const [expired] = await once(first.socket, 'close', { signal: AbortSignal.timeout(24000) });
  assert.equal(expired.code, 4001);
  const late = await nativeFetch(`http://${address}/session`, {
    method: 'POST', headers: { ...headers, 'X-Kraken-Socket-Lease': lease },
  });
  assert.equal(late.status, 404);
  await delay(1100);
  assert.equal(sockets.length, 1, 'Hidden viewer reopened an expired socket');
  assert.equal(element('message').value, draft);
  assert(element('send').disabled);
  const offlineEdit = draft + ' One offline edit.';
  element('message').value = offlineEdit;
  element('message').dispatchEvent(new Event('input'));
  paused = false;
  document.hidden = false;
  document.dispatchEvent(new Event('visibilitychange'));
  window.dispatchEvent(new Event('online'));
  window.dispatchEvent(Object.assign(new Event('pageshow'), { persisted: true }));
  await until('No authorized reconnect on wake.', () => sockets.length > 1 &&
    element('connection').textContent.startsWith('Connected') && !element('chats').disabled);
  assert.equal(sockets.length, 2);
  assert.equal(element('chat-title').textContent, catalogTitle);
  assert.equal(element('message').value, offlineEdit);
  const next = sockets[1].protocols.find(p => p.startsWith(prefix));
  assert(next && next !== prefix + lease);
  console.log('PASS  Expired lease stayed dead, hidden client parked, one reconnect restored the selected chat and offline edit.');
  manage('disown', id);
  await until('No revocation notice.', () => element('device-dialog').dataset.state === 'device_revoked');
  window.dispatchEvent(new Event('online'));
  document.dispatchEvent(new Event('visibilitychange'));
  await delay(800);
  assert.equal(sockets.length, 2);
  assert.equal(element('message').value, '');
  console.log('PASS  Disown cleared the draft and stopped automatic reconnect.');
} finally {
  viewer?.disconnectPrivateBackend();
  legacy?.close();
  if (gateway?.exitCode === null && gateway?.signalCode === null) {
    const exited = once(gateway, 'exit', { signal: AbortSignal.timeout(8000) });
    gateway.kill();
    await exited;
  }
  await rm(root, { recursive: true, force: true });
}
