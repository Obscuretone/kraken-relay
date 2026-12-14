// Browser-free unit test for the bundled web enrollment functions. No renderer or network.
import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import { createHash, webcrypto } from 'node:crypto';
import { runInNewContext } from 'node:vm';

const asset = name => readFile(new URL('../web/sync/' + name, import.meta.url), 'utf8');
const js = await asset('app.js');
const html = await asset('index.html');
const nodes = new Map();
for (const [, id] of html.matchAll(/\bid="([^"]+)"/g)) {
  assert(!nodes.has(id), 'Duplicate ID ' + id);
  nodes.set(id, {
    dataset: {}, callbacks: {}, open: false, hidden: false, value: '', textContent: '',
    showModal() { this.open = true; },
    close() { this.open = false; },
    addEventListener(name, callback) { this.callbacks[name] = callback; },
  });
}
const element = id => {
  assert(nodes.has(id), 'Missing element ' + id);
  return nodes.get(id);
};
function section(start, end) {
  const i = js.indexOf(start), j = js.indexOf(end, i + start.length);
  assert(i >= 0 && j > i, start);
  return js.slice(i, j);
}
const backendAddress = runInNewContext(section('function backendAddress(', 'function updateKeyField(') + 'backendAddress', { URL });
assert.throws(() => backendAddress('http://remote.example.test'), {
  message: 'Use HTTPS for a remote gateway. HTTP is only available on this device.',
});
assert.equal(backendAddress('https://remote.example.test').socket, 'wss://remote.example.test/v1/socket');
assert.equal(backendAddress('http://127.0.0.1:8789').socket, 'ws://127.0.0.1:8789/v1/socket');
const storage = new Map();
const parkedChats = new Map();
const noop = () => {};
let reloads = 0, removes = 0;
const env = {
  document: { getElementById: element }, navigator: { userAgent: 'Test' }, workspacePage: true,
  location: { origin: 'https://test.example', reload() { reloads++; } },
  localStorage: { getItem: k => storage.get(k), setItem: (k,v) => storage.set(k,v), removeItem: k => storage.delete(k) },
  crypto: webcrypto, TextEncoder, drawer: element('navigation-drawer'), status: noop, parkedChats,
  cancelExecutionOwner: noop, automations: { reset: noop }, clearTimeout, clearNativeAnswers: noop,
  failPending: noop, options: noop, renderChatPicker: noop, render: noop,
};
const selected = [
  section('const element =', 'let session;'), 'let session;',
  section('const enrollmentKey =', 'const goalLabels ='),
  section('function setText(', 'function providerFromModel('),
  section('function disconnect(', 'function dial('),
  '({ frontendIdentity, deviceID, showDevice, setSession: s => {session=s;}, current: () => session })',
].join('\n');
const app = runInNewContext(selected, env, {timeout:1000});
const dialog = element('device-dialog');
const button = element('device-action');
const session = {ntka:true, address:env.location, modelChanges:new Map(), token:'test',
                 push:{subscription:{unsubscribe:async () => {removes++;}}}};
app.setSession(session);
const identity = app.frontendIdentity(session);
assert.match(identity.key, /^[a-f0-9]{64}$/);
assert.notEqual(identity.key, app.frontendIdentity({ntka:false}).key);
assert.notEqual(identity.key, app.frontendIdentity({...session,address:{origin:'https://other.test'}}).key);
session.deviceID = await app.deviceID(identity.key);
assert.equal(session.deviceID,createHash('sha256').update(identity.key).digest('hex').slice(0,32));
app.showDevice(session,'device_pending');
assert.equal(dialog.open,true);
assert.equal(element('device-id').textContent,session.deviceID);
assert.equal(button.textContent,'Check again');
button.callbacks.click();
assert.equal(reloads,1);
assert.equal(app.frontendIdentity(session).key,identity.key);
app.setSession(session);
app.showDevice(session,'approved');
assert.equal(element('device-sign-out').hidden,true);
button.callbacks.click();
assert(!dialog.open);
assert.equal(app.current(),session);
parkedChats.set('test', {});
element('message').value='Private draft';
app.showDevice(session,'device_revoked');
assert.equal(element('message').value,'');
assert.equal(parkedChats.size,0);
assert.equal(app.current(),undefined);
assert.equal(removes,2);
assert.equal(button.textContent,'Get a new device ID');
assert.equal(element('device-sign-out').hidden,false);
assert(!element('device-guide').textContent.includes(identity.key));
assert.equal(app.frontendIdentity(session).key,identity.key);
button.callbacks.click();
assert.equal(reloads,2);
assert.notEqual(app.frontendIdentity(session).key,identity.key);
console.log('PASS  Static HTML IDs, hosted key separation, approval, disconnection, draft clearance and deliberate key replacement');
console.log('Scope  Selected shipping functions with in-memory UI stubs. No browser, login or visual checks.');
