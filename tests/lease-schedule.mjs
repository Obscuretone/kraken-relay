// Deterministic policy checks. No network, credentials or browser runtime.
import { strict as assert } from 'node:assert';
import { readFile } from 'node:fs/promises';
import { runInNewContext } from 'node:vm';

const source = await readFile(process.argv[2] ?? new URL('../web/sync/app.js', import.meta.url), 'utf8');
const start = source.indexOf('function keepWorkspaceLease(');
const end = source.indexOf('function disconnect(', start);
assert(start >= 0 && end > start);
const body = source.slice(start, end) + '\n({ keepWorkspaceLease, scheduleReconnect })';

function fixture() {
  let now = 0;
  let calls = 0;
  let dials = 0;
  const timers = new Map();
  const socket = { readyState: 1, close() { this.readyState = 3; } };
  const s = { socket, retries: 0 };
  const env = {
    session: s, WebSocket: { OPEN: 1 }, performance: { now: () => now },
    document: { hidden: false }, logCommunicationError() {},
    AbortSignal: { timeout: ms => { assert.equal(ms, 3000); } },
    setTimeout(callback, ms) { const key = Symbol(); timers.set(key, { callback, ms }); return key; },
    clearTimeout(key) { timers.delete(key); },
    dial(client) { assert.equal(client, s); dials++; client.socket = { readyState: 0 }; },
    async fetch(path, request) {
      calls++;
      assert.equal(path, '/session');
      assert.equal(request.method, 'POST');
      assert.equal(request.headers['X-Kraken-Socket-Lease'], 'fixture');
      assert.equal(request.credentials, 'same-origin');
      assert.equal(request.redirect, 'manual');
      return env.reply();
    },
    reply: () => ({ status: 204 }),
  };
  const policy = runInNewContext(body, env);
  const stop = policy.keepWorkspaceLease(s, socket, 'fixture');
  return {
    env, s, socket, stop, timers, policy,
    get now() { return now; },
    get calls() { return calls; },
    get dials() { return dials; },
    advance(ms) { now += ms; },
    async tick(expected) {
      assert.equal(timers.size, 1);
      const [[key, { callback, ms }]] = timers;
      assert.equal(ms, expected);
      timers.delete(key);
      now += ms;
      await callback();
    },
  };
}

const quiet = fixture();
for (let i = 0; i < 600; i++) await quiet.tick(6000);
assert.equal(quiet.now, 3600000);
assert.equal(quiet.calls, 600);
assert.equal(quiet.socket.readyState, 1);
quiet.stop();
assert.equal(quiet.timers.size, 0);
console.log('PASS  One simulated idle hour, 600 regular renewals, one timer, no chat activity.');

const f = fixture();
f.env.reply = () => { f.advance(3000); throw Error('offline'); };
await f.tick(6000);
f.env.reply = () => { f.advance(3000); return { status: 503 }; };
await f.tick(1000);
f.env.reply = () => ({ status: 204 });
await f.tick(2000);
assert.equal(f.now, 15000);
await f.tick(6000);
assert.equal(f.socket.readyState, 1);
console.log('PASS  Two slow failures, third attempt at 15s. Success resets the cadence.');

for (const denied of [{status:401}, {status:403}, {status:404}, {type:'opaqueredirect'}]) {
  const test = fixture();
  test.env.reply = () => denied;
  await test.tick(6000);
  assert.equal(test.socket.readyState, 3);
  assert.equal(test.timers.size, 0);
}
console.log('PASS  Denial, a lost lease or a sign-in redirect retire the old socket.');

const wake = fixture();
const {promise, resolve} = Promise.withResolvers();
wake.env.reply = () => promise;
wake.s.wakeLease();
wake.s.wakeLease();
assert.equal(wake.calls, 1);
assert.equal(wake.timers.size, 0);
wake.stop();
wake.s.socket = { readyState: 1 };
resolve({status:401});
await new Promise(setImmediate);
assert.equal(wake.socket.readyState, 1);
assert.equal(wake.s.socket.readyState, 1);
assert.equal(wake.timers.size, 0);
console.log('PASS  Wake signals share a request. Late results cannot close a replacement or reschedule.');

const hidden = fixture();
hidden.stop();
hidden.socket.close();
hidden.env.document.hidden = true;
hidden.policy.scheduleReconnect(hidden.s, hidden.socket, 'fixture');
await hidden.tick(500);
assert.equal(hidden.dials, 0);
assert.equal(hidden.timers.size, 0);
const resume = hidden.s.wakeLease;
resume();
assert.equal(hidden.dials, 0);
hidden.env.document.hidden = false;
resume();
resume();
assert.equal(hidden.dials, 1);
assert.equal(hidden.s.wakeLease, undefined);
const removed = fixture();
removed.stop();
removed.socket.close();
removed.policy.scheduleReconnect(removed.s, removed.socket, 'fixture');
removed.env.session = undefined;
removed.s.wakeLease();
await removed.tick(500);
assert.equal(removed.dials, 0);
console.log('PASS  No reconnect loop while hidden. Wake dials once. Ending the session cancels a retry.');
