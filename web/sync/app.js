import { decodeServerFrame, encodeRequest, protobufProtocol } from './protobuf.mjs';
import './markdown-it.mjs';
import { setupAutomations } from './automations.mjs';

const element = id => document.getElementById(id);
const ui = Object.fromEntries([
  'connect-form', 'endpoint', 'known-destinations', 'token', 'token-label', 'connection', 'connect-feedback', 'disconnect', 'sign-out', 'projects',
  'chats', 'chats-label', 'projects-label', 'navigation', 'drawer-title', 'chat-picker', 'chat-picker-status',
  'saved-chats', 'more-saved-chats', 'preview-chats', 'preview-chat-list', 'more',
  'new-chat', 'new-chat-form', 'new-chat-vendor', 'new-chat-model', 'new-chat-effort', 'start-chat', 'new-chat-feedback',
  'masthead', 'chat-head', 'chat-title', 'position', 'turn-status', 'transcript', 'feedback', 'read-only',
  'move-chat', 'move-chat-dialog', 'move-chat-form', 'move-chat-target-label', 'move-chat-target',
  'move-chat-review', 'move-chat-feedback', 'move-chat-close', 'move-chat-cancel', 'move-chat-next',
  'chat-goal', 'chat-goal-status', 'chat-goal-objective', 'pause-goal', 'stop-goal',
  'chat-work', 'chat-work-summary', 'chat-work-plan', 'chat-work-queue-label', 'chat-work-queue',
  'approval', 'approval-summary', 'approval-command', 'deny-approval', 'approve-request', 'approve-session',
  'native-prompt', 'native-prompt-title', 'native-prompt-form', 'native-prompt-fields',
  'native-prompt-content', 'native-prompt-actions', 'native-prompt-feedback',
  'skill-review', 'skill-review-form', 'skill-review-choices', 'cancel-skill-review', 'submit-skill-review',
  'model-controls', 'model-form', 'active-vendor', 'active-model', 'active-effort',
  'model-vendor', 'model-choice', 'model-effort', 'apply-model', 'model-feedback',
  'compose', 'compose-status', 'chat-destination', 'message', 'send', 'stop', 'follow-up-actions', 'queue-message', 'steer-turn',
  'attach-file', 'attachment-picker', 'attachment-list', 'composer-model',
  'sidebar', 'drawer-open', 'drawer-close', 'navigation-drawer',
  'private-push', 'toggle-private-push', 'private-push-feedback',
  'push-controls', 'toggle-push', 'push-feedback',
  'device-heading', 'device-guide', 'device-origin', 'device-id', 'device-action',
].map(id => [id, element(id)]));

let session;
let signInRequired = false;
const knownDestinations = new Map();
const parkedChats = new Map();
ui.endpoint.value = location.origin;
const ntkaPage = document.documentElement.dataset.auth === 'ntka';
const workspacePage = document.documentElement.dataset.ownerWorkspaces === 'true';
const connectionCheck = document.documentElement.dataset.connectionCheck === 'true';
const ownerChatPicker = ntkaPage && workspacePage && !connectionCheck;
const privatePage = document.documentElement.dataset.privateRelay === 'true';
const canUsePush = window.isSecureContext && 'PushManager' in window && 'Notification' in window;
let workerRegistration;

const narrow = matchMedia('(max-width: 680px)');
const drawer = ui['navigation-drawer'];
const main = ui.sidebar.parentElement;
const chatPanel = ui['chat-head'].parentElement;

if (ownerChatPicker) {
  document.documentElement.classList.add('owner-chat-picker');
  ui['drawer-open'].setAttribute('aria-label', 'Chats');
  ui['drawer-title'].textContent = 'Chats';
  drawer.setAttribute('aria-label', 'Chats');
  ui['projects-label'].textContent = 'Workspace';
  ui['chats-label'].hidden = true;
  ui.chats.hidden = true;
  ui['chat-picker'].hidden = false;
  ui.sidebar.insertBefore(ui.navigation, ui['connect-form']);
}

function openDrawer() {
  if (narrow.matches && !drawer.open) {
    drawer.showModal();
    ui['drawer-open'].setAttribute('aria-expanded', 'true');
  }
}

function placeNavigation() {
  if (narrow.matches && ui.sidebar.parentElement !== drawer) {
    drawer.append(ui.sidebar);
    ui.connection.before(ui['chat-head']);
    ui['connect-form'].before(ui['chat-destination']);
    ui['chat-destination'].after(ui['model-controls']);
    ui.message.rows = 1;
  }
  if (!narrow.matches && ui.sidebar.parentElement !== main) {
    drawer.close();
    main.prepend(ui.sidebar);
    chatPanel.prepend(ui['chat-head']);
    ui.compose.prepend(ui['chat-destination']);
    ui['compose-status'].before(ui['model-controls']);
    ui.message.rows = 2;
  }
  updateViewport();
}

function updateViewport() {
  const viewport = window.visualViewport;
  if (narrow.matches && viewport?.scale === 1) {
    document.documentElement.style.setProperty('--viewport-height', `${viewport.height}px`);
  } else {
    document.documentElement.style.removeProperty('--viewport-height');
  }
}

ui['drawer-open'].addEventListener('click', openDrawer);
ui['composer-model'].addEventListener('click', () => {
  openDrawer();
  ui['model-controls'].open = true;
  ui['model-controls'].scrollIntoView({ block: 'nearest' });
  ui['model-controls'].querySelector('summary').focus();
});
ui['chat-destination'].addEventListener('click', () => {
  if (privatePage) {
    document.dispatchEvent(new Event('kraken-private-installations'));
    return;
  }
  openDrawer();
  ui.endpoint.scrollIntoView({ block: 'nearest' });
  ui.endpoint.focus();
});
let chatMove;
const moveDialog = ui['move-chat-dialog'];
ui['move-chat'].addEventListener('click', () => {
  chatMove = { session, source: session.view.chat, projects: [] };
  moveDialog.showModal();
  void runChatMove('list_chat_move_targets');
});
ui['move-chat-form'].addEventListener('submit', event => {
  event.preventDefault();
  if (!chatMove) return;
  if (chatMove.review) {
    void runChatMove('confirm_chat_move', { review_id: chatMove.review.review_id });
  } else if (ui['move-chat-target'].value) {
    void runChatMove('review_chat_move', { destination_project_id: ui['move-chat-target'].value });
  }
});
ui['move-chat-close'].addEventListener('click', () => moveDialog.close());
ui['move-chat-cancel'].addEventListener('click', () => {
  if (chatMove?.review) void runChatMove('cancel_chat_move', { review_id: chatMove.review.review_id });
});
moveDialog.addEventListener('cancel', event => { if (chatMove?.busy) event.preventDefault(); });
moveDialog.addEventListener('close', () => { chatMove = undefined; });

function renderChatMove(move, message = '') {
  const { review, projects, busy } = move;
  const showTargets = !review && projects.length > 0;
  ui['move-chat-target-label'].hidden = !showTargets;
  ui['move-chat-target'].hidden = !showTargets;
  ui['move-chat-target'].disabled = Boolean(busy);
  ui['move-chat-close'].disabled = Boolean(busy);
  ui['move-chat-cancel'].hidden = !review || review.confirmed;
  ui['move-chat-cancel'].disabled = Boolean(busy);
  ui['move-chat-next'].hidden = !review && !showTargets;
  ui['move-chat-next'].disabled = Boolean(busy);
  ui['move-chat-next'].textContent = !review ? 'Review Move' : review.confirmed ? 'Finish Move' : 'Confirm Move';
  ui['move-chat-review'].hidden = !review;
  ui['move-chat-review'].textContent = review
    ? [review.title, `From ${review.source}`, `To ${review.destination}`,
      `${review.checkpoints} checkpoints · ${review.images} images · ${review.bytes.toLocaleString()} bytes`].filter(Boolean).join('\n')
    : '';
  ui['move-chat-feedback'].textContent = message;
}

async function runChatMove(type, fields = {}) {
  const move = chatMove;
  if (!move || move.busy) return;
  const { session: s, source } = move;
  move.busy = true;
  renderChatMove(move, 'Contacting the workspace owners…');
  let message = '';
  try {
    const result = await request(s, { type, chat_id: source.chat_id, ...fields }, undefined, 90_000);
    if (chatMove !== move || session !== s) return;
    if (type === 'list_chat_move_targets') {
      move.projects = result.projects;
      move.review = result.pending;
      options(ui['move-chat-target'], move.projects, 'project_id');
      if (!move.review && !move.projects.length) message = 'No linked execution machine is available.';
    } else if (type === 'review_chat_move') {
      move.review = result.review;
    } else if (type === 'cancel_chat_move') {
      moveDialog.close();
    } else if (type === 'confirm_chat_move') {
      const { chat_id, project_id, execution_key: key } = result;
      if (!chat_id || chat_id === source.chat_id || !key || key !== source.execution?.key
          || !s.projects.some(project => project.project_id === project_id)) {
        throw new Error('Kraken could not verify the current execution machine.');
      }
      const owner = { ...source, chat_id, project_id, read_only: false, execution: { key, state: 'local' } };
      s.chatRows = s.chatRows.filter(row => row.chat_id !== chat_id).concat(owner);
      options(ui.chats, s.chatRows, 'chat_id');
      ui.chats.value = chat_id;
      await openChat(s, true, { former: source, owner });
      if (chatMove !== move || s.view?.chat.chat_id !== chat_id) return;
      s.chatRows = s.chatRows.filter(row => row.chat_id !== source.chat_id);
      options(ui.chats, s.chatRows, 'chat_id');
      ui.chats.value = chat_id;
      renderChatPicker(s);
      moveDialog.close();
    }
  } catch (error) {
    message = error.message;
  } finally {
    move.busy = false;
    if (chatMove === move && moveDialog.open) renderChatMove(move, message);
  }
}

ui['drawer-close'].addEventListener('click', () => drawer.close());
drawer.addEventListener('close', () => {
  ui['drawer-open'].setAttribute('aria-expanded', 'false');
  if (session?.findingOwner) {
    cancelExecutionOwner(session);
    controls();
  }
});
drawer.addEventListener('click', event => { if (event.target === drawer) drawer.close(); });
narrow.addEventListener('change', () => { placeNavigation(); render(); });
window.visualViewport?.addEventListener('resize', updateViewport);
placeNavigation();

function status(text, state = 'idle') {
  ui.connection.textContent = text;
  ui.connection.dataset.state = state;
}

function backendAddress(input) {
  const address = new URL(input);
  const loopback = ['127.0.0.1', 'localhost', '[::1]'].includes(address.hostname);
  const encrypted = address.protocol === 'https:';
  if (!encrypted && !(loopback && address.protocol === 'http:')) {
    throw new Error('Use HTTPS for a remote gateway. HTTP is only available on this device.');
  }
  if (address.username || address.password || address.pathname !== '/' || address.search || address.hash) {
    throw new Error('Enter the backend origin, including its port if needed.');
  }
  return { origin: address.origin, socket: `${encrypted ? 'wss:' : 'ws:'}//${address.host}/v1/socket` };
}

function updateKeyField() {
  let usesNtka = false;
  if (ntkaPage) {
    try { usesNtka = backendAddress(ui.endpoint.value).origin === location.origin; }
    catch { /* Keep the field visible while the user enters a backend URL. */ }
  }
  ui.token.hidden = usesNtka;
  ui['token-label'].hidden = usesNtka;
  ui.token.required = !usesNtka;
  if (usesNtka) ui.token.value = '';
}

function options(select, rows, id) {
  select.replaceChildren(...rows.map(row => new Option(row.title, row[id])));
}

function previewChat(chat) {
  return chat.chat_id.startsWith('workspace-');
}

function chatTitle(chat) {
  return ownerChatPicker && previewChat(chat) ? 'Preview chat' : chat.title;
}

export function catalogChatTitle(chat) {
  const title = chatTitle(chat);
  if (chat.execution?.state === 'released') return `${title} · Read-only copy`;
  if (chat.execution?.state === 'pending_publication') return `${title} · Move pending`;
  return title;
}

export function writableExecution(chat, key) {
  return chat.execution?.state === 'local' && chat.execution.key === key && !chat.read_only;
}

function sharedHostedCatalog(s) {
  return ownerChatPicker && !privatePage && (s?.projects?.length ?? 0) > 1;
}

export function sharedHostedRows(rows, complete) {
  const owners = new Map();
  if (complete) {
    for (const row of rows) {
      const key = row.execution?.key;
      if (key && writableExecution(row, key)) {
        owners.set(key, owners.has(key) ? null : row);
      }
    }
  }
  return {
    owners,
    chats: rows.filter(row => row.execution?.state !== 'released' || !owners.get(row.execution.key)),
  };
}

async function hostedChatPages(s, append) {
  const results = await Promise.all(s.projects.map(async ({ project_id }) => {
    const previous = s.hostedPages?.get(project_id);
    if (append && !previous?.next_cursor) return [project_id, previous];
    try {
      const page = await request(s, { type: 'list_chats', project_id, cursor: append ? previous.next_cursor : null });
      const rows = new Map((append ? previous.chats : []).map(row => [row.chat_id, row]));
      for (const chat of page.chats) if (chat.project_id === project_id) rows.set(chat.chat_id, chat);
      return [project_id, { chats: [...rows.values()], next_cursor: page.next_cursor }];
    } catch {
      return [project_id, { chats: previous?.chats ?? [], next_cursor: previous?.next_cursor, unavailable: true }];
    }
  }));
  const pages = new Map(results);
  const available = [...pages.values()].filter(Boolean);
  const complete = available.length === s.projects.length && available.every(page => !page.unavailable);
  const rows = available.flatMap(page => page.chats);
  return {
    ...sharedHostedRows(rows, complete), rows, pages, incomplete: !complete,
    next_cursor: available.some(page => page.next_cursor),
  };
}

export function hasPrivateExecutionOwner(key) {
  const s = session;
  return Boolean(key && privatePage && s?.installation?.online === true &&
    s.socket?.readyState === WebSocket.OPEN && s.chatRows.filter(chat => writableExecution(chat, key)).length === 1);
}

function cancelExecutionOwner(s) {
  const finding = s.findingOwner;
  delete s.findingOwner;
  delete s.ownerLookupMessage;
  finding?.abort();
}

function findExecutionOwner(s, chat) {
  if (session !== s || s.findingOwner || s.socket?.readyState !== WebSocket.OPEN) return;
  const { socket } = s;
  const finding = new AbortController();
  s.findingOwner = finding;
  delete s.ownerLookupMessage;
  const stillSelected = () => session === s && s.findingOwner === finding && s.socket === socket &&
    socket.readyState === WebSocket.OPEN && (!narrow.matches || drawer.open) &&
    s.chatRows.some(row => row.chat_id === chat.chat_id && row.execution?.state === 'released' &&
      row.execution.key === chat.execution.key);
  const finish = message => {
    if (session !== s || s.findingOwner !== finding) return;
    if (stillSelected()) s.ownerLookupMessage = message;
    delete s.findingOwner;
    controls(s);
  };
  controls(s);
  document.dispatchEvent(new CustomEvent('kraken-private-open-owner', {
    detail: { key: chat.execution.key, signal: finding.signal, stillSelected, finish },
  }));
}

function renderChatPicker(s) {
  if (!ownerChatPicker) return;
  const saved = [];
  const preview = [];
  for (const chat of s?.chatRows ?? []) {
    const item = document.createElement('li');
    const button = document.createElement('button');
    button.type = 'button';
    button.className = 'secondary';
    button.dataset.chatId = chat.chat_id;
    const workspace = sharedHostedCatalog(s) && s.projects.find(project => project.project_id === chat.project_id);
    button.textContent = workspace ? `${catalogChatTitle(chat)} · ${workspace.title}` : catalogChatTitle(chat);
    if (chat.execution?.state === 'pending_publication') button.dataset.pendingPublication = 'true';
    button.addEventListener('click', () => chooseChat(s, chat.chat_id));
    item.append(button);
    if (privatePage && chat.execution?.state === 'released' && chat.execution.key) {
      const find = document.createElement('button');
      find.type = 'button';
      find.className = 'secondary';
      find.dataset.findOwner = 'true';
      find.textContent = 'Find current installation';
      find.setAttribute('aria-label', `Find current installation for ${chatTitle(chat)}`);
      find.addEventListener('click', () => findExecutionOwner(s, chat));
      item.append(find);
    }
    (previewChat(chat) ? preview : saved).push(item);
  }
  ui['saved-chats'].replaceChildren(...saved);
  ui['preview-chat-list'].replaceChildren(...preview);
  ui['preview-chats'].hidden = !preview.length;
  if (privatePage) document.dispatchEvent(new Event('kraken-private-catalog-update'));
}

function updateChatPicker(s, online) {
  if (!ownerChatPicker) return;
  const loading = Boolean(s?.listing || s?.creatingChat);
  for (const button of ui['chat-picker'].querySelectorAll('[data-chat-id]')) {
    button.disabled = !online || loading || button.dataset.pendingPublication === 'true';
    button.setAttribute('aria-current', String(button.dataset.chatId === ui.chats.value));
  }
  for (const button of ui['chat-picker'].querySelectorAll('[data-find-owner]')) {
    button.disabled = !online || loading || Boolean(s?.findingOwner);
  }
  ui['more-saved-chats'].hidden = !s?.cursor;
  ui['more-saved-chats'].disabled = !online || loading;
  const saved = (s?.chatRows ?? []).some(chat => !previewChat(chat));
  setText('chat-picker-status', s?.findingOwner ? 'Looking for the current installation…' : s?.listing ? 'Loading chats…'
    : s?.ownerLookupMessage || s?.navigationError || (s?.hostedCatalogIncomplete ? 'Some workspaces are unavailable.'
      : online && ui.projects.value && !saved ? 'No saved chats.' : ''));
  renderNewChat(s, online);
}

const turnLabels = {
  submitting: 'Sending message…',
  waiting: 'Waiting for a reply…',
  streaming: 'Replying…',
  'needs-response': 'Waiting for your response',
  stopping: 'Stopping…',
  reconnecting: 'Reconnecting…',
  completed: 'Reply complete',
  stopped: 'Reply stopped',
  failed: 'Reply failed',
};

function turnPhase(s) {
  const view = s?.view;
  if (!view || view.chat.read_only) return '';
  if (s.reconnecting) return 'reconnecting';
  const turn = view.turn;
  const operation = s.operations.get(view.chat.chat_id);
  if (operation?.kind === 'send' && turn?.turn_id === operation.beforeTurn) {
    return operation.accepted ? 'waiting' : 'submitting';
  }
  if (turn?.status === 'running' && s.stops.get(view.chat.chat_id) === turn.turn_id) return 'stopping';
  if (view.nativeInteraction) return 'needs-response';
  if (turn?.status !== 'running') return turn?.status ?? '';
  for (const item of view.items.values()) {
    if (item.turn_id === turn.turn_id && item.kind === 'assistant' && item.text.trim()) return 'streaming';
  }
  return 'waiting';
}

function renderProgress(s) {
  const phase = turnPhase(s);
  if (ui.position.dataset.phase === phase) return;
  ui.position.dataset.phase = phase;
  ui.position.dataset.busy = ['submitting', 'waiting', 'stopping', 'reconnecting'].includes(phase);
  ui['turn-status'].textContent = turnLabels[phase] ?? '';
}

function clearObsoleteOperation(s) {
  const { chat, turn } = s.view;
  const operation = s.operations.get(chat.chat_id);
  if (operation?.kind === 'send' && operation.accepted && turn?.turn_id !== operation.beforeTurn) {
    s.operations.delete(chat.chat_id);
  }
  if (turn?.status !== 'running' || s.stops.get(chat.chat_id) !== turn.turn_id) {
    s.stops.delete(chat.chat_id);
  }
}

function canEdit(s) {
  return s?.socket?.readyState === WebSocket.OPEN && s.view && !s.view.chat.read_only &&
    !s.syncing && !s.listing && !s.restoring && !s.replayThrough && !s.reconnecting && !s.creatingChat &&
    s.installation?.online !== false && !connectionCheck;
}

const enrollmentKey = 'kraken-hosted-device-v2';

function enrolledRoute(s) {
  return s.ntka && workspacePage && !s.openPrivateSocket && s.address.origin === location.origin;
}

function frontendIdentity(s) {
  const storageKey = enrolledRoute(s) ? enrollmentKey : 'kraken-frontend-key';
  let key = localStorage.getItem(storageKey);
  if (!/^[a-f0-9]{64}$/.test(key ?? '')) {
    key = [...crypto.getRandomValues(new Uint8Array(32))].map(part => part.toString(16).padStart(2, '0')).join('');
    localStorage.setItem(storageKey, key);
  }
  const name = /iPhone/.test(navigator.userAgent) ? 'iPhone' : /iPad/.test(navigator.userAgent) ? 'iPad'
    : /Android/.test(navigator.userAgent) ? 'Android' : 'Desktop browser';
  return { key, name };
}

async function deviceID(key) {
  const digest = await crypto.subtle.digest('SHA-256', new TextEncoder().encode(key));
  return [...new Uint8Array(digest, 0, 16)].map(byte => byte.toString(16).padStart(2, '0')).join('');
}

function showDevice(s, state) {
  if (!s || session !== s || !enrolledRoute(s)) return;
  const approved = state === 'approved';
  const revoked = state === 'device_revoked';
  if (!approved) {
    const subscription = s.push?.subscription;
    disconnect();
    if (subscription) void subscription.unsubscribe().catch(() => {});
    ui['move-chat-dialog'].close();
    if (drawer.open) drawer.close();
    status(revoked ? 'Device access removed' : 'Waiting for device approval');
  }
  const dialog = element('device-dialog');
  dialog.dataset.state = state;
  setText('device-heading', approved ? 'This browser' : revoked ? 'Device access removed' : 'Approve this browser');
  setText('device-guide', approved ? 'Match this ID to the device list on your gateway. Disown it there if you lose this device.'
    : revoked ? 'The owner disconnected this device. Request a new ID only if you trust this browser again. A new ID requires separate approval.'
    : 'On your trusted gateway, use kraken-link approve with the full device ID and a name you’ll recognize. Check every character before approving.');
  setText('device-origin', location.origin);
  setText('device-id', s.deviceID ?? '');
  setText('device-action', approved ? 'Done' : revoked ? 'Get a new device ID' : 'Check again');
  element('device-sign-out').hidden = approved;
  if (!dialog.open) dialog.showModal();
}
element('show-device-id').addEventListener('click', () => showDevice(session, 'approved'));
element('device-dialog').addEventListener('cancel', event => {
  if (event.currentTarget.dataset.state !== 'approved') event.preventDefault();
});
element('device-action').addEventListener('click', () => {
  const dialog = element('device-dialog');
  if (dialog.dataset.state === 'approved') return dialog.close();
  if (dialog.dataset.state === 'device_revoked') localStorage.removeItem(enrollmentKey);
  location.reload();
});

const goalLabels = {
  active: 'Goal running',
  paused: 'Goal paused',
  blocked: 'Goal blocked',
  usageLimited: 'Goal waiting for usage',
  budgetLimited: 'Goal budget reached',
  complete: 'Goal complete',
};

function renderGoal(s, ready) {
  const view = s?.view;
  const goal = view?.goal;
  ui['chat-goal'].hidden = !goal;
  if (!goal) return;
  setText('chat-goal-status', goalLabels[goal.status] ?? 'Goal');
  setText('chat-goal-objective', goal.objective);
  const active = goal.status === 'active';
  const allowed = ready && goal.revision && !view.goalPending;
  ui['pause-goal'].hidden = !active || view.chat.read_only;
  ui['stop-goal'].hidden = !active || view.chat.read_only;
  ui['pause-goal'].disabled = !allowed;
  ui['stop-goal'].disabled = !allowed || !goal.turn_id;
}

let renderedQueue;
function renderWork(view) {
  const panel = ui['chat-work'];
  const chatId = view?.chat.chat_id ?? '';
  const plan = view?.plan;
  const queue = view?.queue;
  if (panel.dataset.chat !== chatId) panel.open = false;
  panel.dataset.chat = chatId;
  panel.hidden = !plan && !queue?.length;
  const queueLabel = queue?.length ? `Queue (${queue.length}${view.queueTruncated ? '+' : ''})` : '';
  setText('chat-work-summary', [plan && 'Plan', queueLabel].filter(Boolean).join(' · '));
  setText('chat-work-plan', plan ?? '');
  ui['chat-work-plan'].hidden = !plan;
  ui['chat-work-queue-label'].hidden = !plan || !queue?.length;
  if (renderedQueue === queue) return;
  renderedQueue = queue;
  const items = (queue ?? []).map(entry => {
    const item = document.createElement('li');
    item.textContent = entry.preview;
    return item;
  });
  ui['chat-work-queue'].replaceChildren(...items);
}

async function readGoal(s) {
  const view = s?.view;
  if (s !== session || !view?.chat.chat_id.startsWith('native:') || view.goalRequest ||
      view.goalPending || view.goalUnsupported || s.syncing || s.replayThrough ||
      s.socket?.readyState !== WebSocket.OPEN || connectionCheck) return;
  const socket = s.socket;
  const check = Symbol();
  view.goalRequest = check;
  const current = () => session === s && s.socket === socket && s.view === view && view.goalRequest === check;
  try {
    const result = await request(s, { type: 'read_goal', chat_id: view.chat.chat_id });
    if (current()) view.goal = result.goal ?? null;
  } catch (error) {
    if (current()) {
      view.goal = null;
      if (error.code === 'unsupported' || error.code === 'invalid_request') view.goalUnsupported = true;
    }
  } finally {
    if (current()) {
      view.goalRequest = undefined;
      renderGoal(s, canEdit(s));
    }
  }
}

async function changeGoal(type) {
  const s = session;
  const view = s?.view;
  const goal = view?.goal;
  if (!canEdit(s) || goal?.status !== 'active' || !goal.revision || view.goalPending ||
      (type === 'stop' && !goal.turn_id)) return;
  const socket = s.socket;
  view.goalRequest = undefined;
  view.goalPending = true;
  renderGoal(s, false);
  const change = { type, revision: goal.revision };
  if (type === 'stop') change.turn_id = goal.turn_id;
  const current = () => session === s && s.socket === socket && s.view === view;
  try {
    const result = await request(s, { type: 'change_goal', chat_id: view.chat.chat_id, change });
    if (current()) view.goal = result.goal ?? null;
  } catch (error) {
    if (current()) report(s, error, view.chat.chat_id);
  } finally {
    view.goalPending = false;
    if (current()) {
      controls(s);
      void readGoal(s);
    }
  }
}

function nativeFollowups(view) {
  return Boolean(view && !view.chat.read_only && view.chat.chat_id.startsWith('native:') &&
    view.turn?.status === 'running');
}

function canFollowup(s) {
  return canEdit(s) && nativeFollowups(s.view) && !s.view.nativeInteraction &&
    !s.skillReview && !s.preparingSkills && !s.operations.has(s.view.chat.chat_id) &&
    s.stops.get(s.view.chat.chat_id) !== s.view.turn.turn_id && hasDraft(s);
}

function sameModel(a, b) {
  return a?.model_id === b?.model_id && (a?.effort ?? null) === (b?.effort ?? null);
}

function canChangeModel(s) {
  if (!canEdit(s) || s.view.turn?.status === 'running' || s.view.nativeInteraction || s.skillReview || s.preparingSkills) return false;
  const chatId = s.view.chat.chat_id;
  const catalog = s.modelCatalogs.get(chatId);
  return !s.operations.has(chatId) && !s.modelChanges.has(chatId) &&
    catalog?.socket === s.socket && catalog.ready;
}

function modelOptions(select, choices, value) {
  const unchanged = select.options.length === choices.length && choices.every(([id, label], index) =>
    select.options[index].value === id && select.options[index].text === label);
  if (!unchanged) select.replaceChildren(...choices.map(([id, label]) => new Option(label, id)));
  select.value = value;
}

function setText(id, value) {
  if (ui[id].textContent !== value) ui[id].textContent = value;
}

function providerFromModel(model) {
  return model.model_id.split('/', 1)[0];
}

function providerChoices(catalog) {
  const providers = new Map();
  for (const model of catalog?.models ?? []) {
    const vendor = providerFromModel(model);
    if (vendor === 'openai' || vendor === 'anthropic') providers.set(vendor, model.provider_label);
  }
  return providers;
}

const incompleteModels = 'Only part of the model list loaded.';

function renderNewChat(s, online) {
  const catalog = s?.projectCatalog;
  const vendors = providerChoices(catalog);
  const previousVendor = ui['new-chat-vendor'].value;
  const vendor = vendors.has(previousVendor) ? previousVendor : vendors.keys().next().value;
  const models = catalog?.models.filter(model => providerFromModel(model) === vendor) ?? [];
  const model = models.find(entry => entry.model_id === ui['new-chat-model'].value);
  const effort = ui['new-chat-effort'].value;
  ui['new-chat'].hidden = !ui.projects.value;
  modelOptions(ui['new-chat-vendor'], [...vendors], vendor ?? '');
  modelOptions(ui['new-chat-model'], [['', 'Provider default'], ...models.map(entry => [entry.model_id, entry.label])],
    model?.model_id ?? '');
  modelOptions(ui['new-chat-effort'], [['', 'Default'], ...(model?.efforts ?? []).map(entry => [entry, entry])],
    model?.efforts.includes(effort) ? effort : '');
  const available = online && !s?.creatingChat && !s?.listing && Boolean(vendor);
  ui['new-chat-vendor'].disabled = !available;
  ui['new-chat-model'].disabled = !available;
  ui['new-chat-effort'].disabled = !available || !model?.efforts.length;
  ui['start-chat'].disabled = !available;
  setText('new-chat-feedback', s?.creatingChat ? 'Starting chat…'
    : s?.creationError || (catalog && !catalog.ready ? 'Loading models from your Mac…'
      : catalog?.error ?? (catalog?.incomplete ? incompleteModels : '')));
}

async function loadProjectModels(s) {
  const project = ui.projects.value;
  const socket = s.socket;
  if (!ownerChatPicker || !ui['new-chat'].open || !project || socket?.readyState !== WebSocket.OPEN) return;
  const previous = s.projectCatalog;
  if (previous?.socket === socket && previous.project === project && !previous.error) return;
  const catalog = { socket, project, models: [] };
  s.projectCatalog = catalog;
  controls(s);
  try {
    const { models, incomplete } = await request(s, { type: 'list_project_models', project_id: project });
    if (session !== s || s.projectCatalog !== catalog) return;
    catalog.models = Array.isArray(models) ? models : [];
    catalog.incomplete = incomplete === true;
    if (!catalog.incomplete && !providerChoices(catalog).size) catalog.error = 'No provider models are available from your Mac.';
  } catch (error) {
    if (session !== s || s.projectCatalog !== catalog) return;
    catalog.error = error.code === 'invalid_request' ? 'Starting a chat requires an updated Mac connection.' : error.message;
  } finally {
    if (session === s && s.projectCatalog === catalog) {
      catalog.ready = true;
      controls(s);
    }
  }
}

function nativeHistory(view) {
  return view?.chat.chat_id.startsWith('native:') && (view.transcriptTruncated || view.history.loaded);
}

function transcriptItems(view) {
  if (!view) return [];
  const { history, items } = view;
  if (!history.items.size) return items.values();
  const byRecord = new Map();
  for (const [id, item] of new Map([...history.items, ...items])) {
    const fraction = /^([0-9a-f]{64}):([1-9]\d*)$/.exec(id);
    const base = fraction?.[1] ?? id;
    const part = fraction ? Number(fraction[2]) : 0;
    const pieces = byRecord.get(base) ?? [];
    pieces.push([part, history.items.get(id) ?? item]);
    byRecord.set(base, pieces);
  }
  return Array.from(byRecord.values(), pieces => {
    if (pieces.length === 1) return pieces[0][1];
    pieces.sort(([left], [right]) => left - right);
    let previous = -1;
    const text = pieces.map(([part, item]) => {
      const before = part > previous + 1 ? '\n…\n' : '';
      previous = part;
      return before + item.text;
    }).join('');
    return { ...pieces[0][1], text };
  });
}

function renderEarlierMessages(s, view, messages) {
  if (!nativeHistory(view)) return;
  const history = view.history;
  const block = document.createElement('div');
  block.className = 'chat-history';
  if (!history.loaded || history.next) {
    const action = document.createElement('button');
    action.className = 'secondary';
    action.type = 'button';
    action.id = 'earlier-messages';
    action.textContent = history.loading ? 'Loading earlier messages…' : 'Earlier messages';
    action.disabled = history.loading || Boolean(s.syncing || s.reconnecting) || s.socket.readyState !== WebSocket.OPEN;
    action.addEventListener('click', () => loadEarlierMessages(s, view));
    block.append(action);
  }
  const feedback = document.createElement('p');
  feedback.className = 'empty';
  feedback.setAttribute('role', 'status');
  feedback.textContent = history.error || (history.loaded && !history.next ? 'Beginning of saved chat' : 'Showing the most recent messages.');
  block.append(feedback);
  messages.unshift(block);
}

async function loadEarlierMessages(s, view) {
  const history = view.history;
  if (session !== s || s.view !== view || history.loading) return;
  history.loading = true;
  delete history.error;
  render(s, false);
  try {
    const { items, next_cursor } = await request(s, {
      type: 'list_chat_history', chat_id: view.chat.chat_id, before: history.next,
    });
    if (session !== s || s.view?.history !== history) return;
    const top = ui.transcript.scrollTop;
    const height = ui.transcript.scrollHeight;
    history.items = new Map([...items.map(item => [item.item_id, item]), ...history.items]);
    history.next = next_cursor;
    history.loaded = true;
    history.loading = false;
    render(s, false);
    ui.transcript.scrollTop = top + (ui.transcript.scrollHeight - height);
    element('earlier-messages')?.focus({ preventScroll: true });
  } catch (error) {
    if (session === s && s.view?.history === history) {
      history.error = error.code === 'invalid_request' ? 'Earlier messages require an updated Mac connection.' : error.message;
    }
  } finally {
    if (history.loading) {
      history.loading = false;
      if (session === s && s.view?.history === history) render(s, false);
    }
  }
}

function renderModel(s) {
  const view = s?.view;
  const chatId = view?.chat.chat_id;
  const modelCatalog = s?.modelCatalogs.get(chatId);
  const catalog = modelCatalog?.models ?? [];
  const panel = ui['model-controls'];
  panel.hidden = connectionCheck || !view || view.chat.read_only || (!catalog.length && !modelCatalog?.incomplete);
  ui['composer-model'].hidden = panel.hidden;
  if (panel.dataset.chat !== chatId) panel.open = false;
  if (panel.hidden) { delete panel.dataset.chat; return; }
  panel.dataset.chat = chatId;
  const vendors = [...new Set(catalog.map(option => option.provider_label))];
  const originalVendor = chatId.startsWith('native:') && vendors.length === 1 ? vendors[0] : '';
  const active = view.model;
  const activeChoice = catalog.find(choice => choice.model_id === active?.model_id);
  setText('active-vendor', activeChoice?.provider_label ?? (originalVendor || (active ? 'Unavailable' : 'Default')));
  setText('active-model', activeChoice?.label ?? active?.model_id ?? 'Default');
  setText('active-effort', active?.effort ?? 'Default');
  setText('composer-model', activeChoice?.label ?? active?.model_id ?? 'Model');

  const selection = view.modelDraft ?? active;
  const choice = catalog.find(option => option.model_id === selection?.model_id);
  const vendor = choice?.provider_label ?? originalVendor;
  const models = catalog.filter(option => option.provider_label === vendor);
  const efforts = choice?.efforts ?? [];
  const vendorChoices = vendors.map(label => [label, label]);
  if (!originalVendor) vendorChoices.unshift(['', 'Choose vendor']);
  modelOptions(ui['model-vendor'], vendorChoices, vendor);
  modelOptions(ui['model-choice'], [['', 'Choose model'], ...models.map(option => [option.model_id, option.label])],
    choice?.model_id ?? '');
  modelOptions(ui['model-effort'], [['', 'Default'], ...efforts.map(effort => [effort, effort])],
    efforts.includes(selection?.effort) ? selection.effort : '');
  const editable = canChangeModel(s);
  const changing = s.modelChanges.has(chatId);
  ui['model-vendor'].disabled = !editable;
  ui['model-choice'].disabled = !editable || !vendor;
  ui['model-effort'].disabled = !editable || !efforts.length;
  ui['apply-model'].disabled = !editable || !choice || !view.modelDraft || sameModel(selection, active);
  setText('model-feedback', changing ? 'Applying model settings…'
    : view.modelFeedback ?? (modelCatalog?.incomplete ? incompleteModels : ''));
}

async function loadModels(s, view) {
  if (!view || view.chat.read_only || connectionCheck) return;
  const chatId = view.chat.chat_id;
  const previous = s.modelCatalogs.get(chatId);
  if (previous?.socket === s.socket) return;
  const catalog = { socket: s.socket, models: previous?.models ?? [] };
  s.modelCatalogs.set(chatId, catalog);
  try {
    const { models, incomplete } = await request(s, { type: 'list_models', chat_id: chatId });
    catalog.models = Array.isArray(models) ? models : [];
    catalog.incomplete = incomplete === true;
  } catch {
    // Earlier engines and fixture chats may not expose a model catalog.
    if (catalog.socket === s.socket && catalog.socket.readyState === WebSocket.OPEN) catalog.models = [];
  }
  catalog.ready = true;
  if (session === s && s.socket === catalog.socket && s.view?.chat.chat_id === chatId) controls(s);
}

function clearModelChange(s, chatId) {
  clearTimeout(s.modelChanges.get(chatId)?.timer);
  s.modelChanges.delete(chatId);
}

function confirmModelChange(s) {
  const { chat, model } = s.view;
  const change = s.modelChanges.get(chat.chat_id);
  if (change?.accepted && sameModel(model, change.model)) clearModelChange(s, chat.chat_id);
}

const promptTitles = {
  questions: 'Questions from the assistant',
  permissions: 'Permission requested',
  project_chat: 'Project chat requested',
  mcp_elicitation: 'MCP request',
};

function promptKey(view) {
  const prompt = view?.nativeInteraction;
  if (!prompt) return undefined;
  return JSON.stringify([view.chat.chat_id, view.position.stream_id, prompt.type, prompt.request, prompt.interaction_id]);
}

function reconcileNativeAnswer(s) {
  const chatId = s.view.chat.chat_id;
  const answer = s.nativeAnswers.get(chatId);
  if (answer && answer.key !== promptKey(s.view)) {
    clearTimeout(answer.timer);
    s.nativeAnswers.delete(chatId);
  }
}

function clearNativeAnswers(s) {
  for (const answer of s.nativeAnswers.values()) clearTimeout(answer.timer);
  s.nativeAnswers.clear();
}

function renderApproval(s, ready) {
  const view = s?.view;
  const prompt = view?.nativeInteraction;
  const confirmation = ready && prompt?.type === 'command' ? prompt : undefined;
  const approval = !prompt && !view?.chat.read_only && view?.approvals.values().next().value;
  const key = confirmation ? promptKey(view) : approval && JSON.stringify([view.chat.chat_id, approval.approval_id]);
  const panel = ui.approval;
  panel.hidden = !key;
  if (key && panel.dataset.id !== key) {
    panel.dataset.id = key;
    ui['approval-summary'].textContent = confirmation?.details ?? approval?.summary ?? '';
    ui['approval-command'].textContent = confirmation?.command ?? approval?.command ?? '';
    ui['approval-command'].hidden = !ui['approval-command'].textContent;
  } else if (!key && panel.dataset.id) {
    delete panel.dataset.id;
    ui['approval-summary'].textContent = '';
    ui['approval-command'].textContent = '';
  }
  const pending = confirmation ? s.nativeAnswers.has(view.chat.chat_id) : s?.answeringApproval;
  ui['deny-approval'].disabled = !ready || !key || Boolean(pending);
  ui['approve-request'].hidden = confirmation?.choices?.once === false;
  ui['approve-session'].hidden = confirmation?.choices?.session !== true;
  ui['approve-request'].disabled = ui['deny-approval'].disabled;
  ui['approve-session'].disabled = ui['deny-approval'].disabled;
}

function promptButton(label, action, secondary = false) {
  const button = document.createElement('button');
  button.type = 'submit';
  button.value = action;
  button.className = secondary ? 'secondary' : '';
  button.textContent = label;
  return button;
}

function promptLabel(label, control) {
  const element = document.createElement('label');
  element.htmlFor = control.id;
  element.textContent = label;
  return element;
}

function questionFields(question, index, prefix = 'native-question') {
  const group = document.createElement('fieldset');
  group.className = 'native-question';
  const legend = document.createElement('legend');
  legend.textContent = question.header;
  const text = document.createElement('p');
  text.id = `${prefix}-text-${index}`;
  text.textContent = question.question;
  group.append(legend, text);

  const input = document.createElement('input');
  input.id = `${prefix}-answer-${index}`;
  input.type = question.secret ? 'password' : 'text';
  input.autocomplete = 'off';
  input.autocapitalize = 'off';
  input.spellcheck = false;
  input.setAttribute('autocorrect', 'off');
  input.maxLength = 4096;
  input.setAttribute('aria-describedby', text.id);
  const inputLabel = promptLabel(question.secret ? 'Private answer' : 'Your answer', input);

  const choices = question.options;
  if (choices.length) {
    const select = document.createElement('select');
    select.id = `${prefix}-option-${index}`;
    const description = document.createElement('p');
    description.id = `${prefix}-description-${index}`;
    description.className = 'question-option-description';
    select.setAttribute('aria-describedby', `${text.id} ${description.id}`);
    select.append(new Option('Choose an answer', ''),
      ...choices.map(({ label }, offset) => new Option(question.secret ? `Option ${offset + 1}` : label, String(offset))));
    if (question.other) select.append(new Option('Write another answer', 'other'));
    const syncChoice = () => {
      inputLabel.hidden = input.hidden = select.value !== 'other';
      if (input.hidden) input.value = '';
      description.textContent = question.secret || select.value === '' ? '' : (choices[select.value]?.description ?? '');
      description.hidden = !description.textContent;
    };
    select.addEventListener('change', syncChoice);
    syncChoice();
    group.append(promptLabel('Answer choice', select), select, description);
  }
  if (!choices.length || question.other) group.append(inputLabel, input);
  return group;
}

let renderedPromptKey;
function mcpControl(field, index, prefix) {
  let input;
  if (['boolean', 'choice', 'multi_choice'].includes(field.kind)) {
    input = document.createElement('select');
    const multiple = field.kind === 'multi_choice';
    input.multiple = multiple;
    if (!multiple) input.append(new Option('Choose an answer', ''));
    const options = field.kind === 'boolean'
      ? [{ value: true, title: 'Yes' }, { value: false, title: 'No' }] : field.options;
    for (const [optionIndex, option] of options.entries()) {
      const selected = multiple ? field.default?.includes(option.value) : field.default === option.value;
      input.append(new Option(option.title, String(optionIndex), selected, selected));
    }
    input.required = field.required && !multiple;
    input.size = multiple ? Math.min(options.length, 4) : 1;
  } else if (field.kind === 'text' && !field.format) {
    input = document.createElement('textarea');
    input.rows = 2;
    input.value = field.default ?? '';
  } else {
    input = document.createElement('input');
    const types = { email: 'email', uri: 'url', date: 'date' };
    input.type = field.kind === 'number' ? 'number' : types[field.format] ?? 'text';
    input.value = field.default ?? '';
    if (field.kind === 'number') {
      input.min = field.min ?? '';
      input.max = field.max ?? '';
      input.step = 'any';
    }
    if (field.format === 'date-time') input.placeholder = '2026-12-04T12:00:00Z';
  }
  input.id = prefix + '-mcp-field-' + index;
  input.autocomplete = 'off';
  input.autocapitalize = 'off';
  input.spellcheck = false;
  return input;
}

function mcpTitle(prompt) {
  return 'Request from ' + (prompt.tool_approval?.connector ?? prompt.server);
}

function mcpFields(prompt, content, actions, prefix = 'native') {
  if (prefix !== 'native') {
    const source = document.createElement('strong');
    source.textContent = mcpTitle(prompt);
    content.append(source);
  }
  const message = document.createElement('p');
  message.textContent = prompt.message;
  content.append(message);
  for (const action of ['cancel', 'decline']) {
    const button = promptButton(action === 'cancel' ? 'Cancel' : 'Decline', action, true);
    button.formNoValidate = true;
    actions.append(button);
  }
  if (prompt.mode === 'url') {
    const host = document.createElement('strong');
    host.textContent = 'Destination: ' + prompt.host;
    const address = document.createElement('p');
    address.textContent = prompt.url;
    content.append(host, address);
    if (prompt.host.split('.').some(label => label.startsWith('xn--'))) {
      const notice = document.createElement('p');
      notice.textContent = 'This address contains an internationalized domain name.';
      content.append(notice);
    }
    actions.append(promptButton('Open in browser', 'accept'));
  } else if (prompt.tool_approval) {
    const approval = prompt.tool_approval;
    const tool = document.createElement('strong');
    tool.textContent = 'Tool: ' + approval.tool;
    content.append(tool);
    if (approval.arguments !== null && approval.arguments !== undefined) {
      const args = document.createElement('pre');
      args.textContent = approval.arguments;
      args.setAttribute('aria-label', 'Tool arguments');
      content.append(args);
    }
    actions.append(promptButton('Allow once', 'accept'));
    if (approval.can_allow_for_session) {
      actions.append(promptButton('Allow for this session', 'allow_for_session'));
    }
  } else if (prompt.mode === 'form') {
    for (const [index, field] of prompt.fields.entries()) {
      const group = document.createElement('div');
      group.className = 'native-question';
      const input = mcpControl(field, index, prefix);
      group.append(promptLabel(field.title + (field.required ? ' (required)' : ''), input));
      if (field.description) {
        const description = document.createElement('p');
        description.id = input.id + '-description';
        description.textContent = field.description;
        input.setAttribute('aria-describedby', description.id);
        group.append(description);
      }
      group.append(input);
      content.append(group);
    }
    actions.append(promptButton(prompt.fields.length ? 'Send answers' : 'Confirm', 'accept'));
  }
}

function renderNativePrompt(s, ready) {
  const view = s?.view;
  const prompt = ready ? view.nativeInteraction : undefined;
  const title = prompt && Object.hasOwn(promptTitles, prompt.type) ? promptTitles[prompt.type] : '';
  const panel = ui['native-prompt'];
  panel.hidden = !title;
  const key = title ? promptKey(view) : undefined;
  if (key === renderedPromptKey) return;
  renderedPromptKey = key;
  const content = ui['native-prompt-content'];
  const actions = ui['native-prompt-actions'];
  content.replaceChildren();
  actions.replaceChildren();
  ui['native-prompt-title'].textContent = prompt?.type === 'mcp_elicitation'
    ? mcpTitle(prompt.prompt) : title ?? '';
  if (!title) return;
  renderNativeFields(prompt, content, actions);
}

function renderNativeFields(prompt, content, actions, prefix) {
  if (prompt.type === 'questions') {
    content.append(...prompt.questions.map((question, index) => questionFields(question, index, prefix)));
    actions.append(promptButton('Send answers', 'answer'), promptButton('Cancel', 'cancel', true));
  } else if (prompt.type === 'mcp_elicitation') {
    mcpFields(prompt.prompt, content, actions, prefix);
  } else {
    const details = document.createElement('p');
    details.textContent = prompt.details;
    content.append(details);
    actions.append(promptButton('Deny', 'deny', true));
    if (prompt.type === 'permissions') {
      if (prompt.can_allow_for_session) {
        const scope = document.createElement('select');
        scope.id = (prefix ?? 'native') + '-permission-scope';
        scope.append(new Option('This turn', 'turn'), new Option('This session', 'session'));
        const choices = document.createElement('div');
        choices.className = 'permission-scope';
        choices.append(promptLabel('Permission scope', scope), scope);
        actions.prepend(choices);
      } else {
        const scope = document.createElement('p');
        scope.textContent = 'Permissions apply to this turn.';
        content.append(scope);
      }
      if (prompt.filesystem) actions.append(promptButton('Allow file access', 'filesystem'));
      if (prompt.network) actions.append(promptButton('Allow network', 'network'));
      if (prompt.filesystem && prompt.network) actions.append(promptButton('Allow both', 'both'));
    } else {
      if (prompt.type === 'command' && prompt.command) {
        const command = document.createElement('pre');
        command.textContent = prompt.command;
        content.append(command);
      }
      actions.append(promptButton('Allow once', 'allow_once'));
      if (prompt.can_allow_for_turn) actions.append(promptButton('Allow for this turn', 'allow_for_turn'));
    }
  }
}

function controls(s = session) {
  const online = s?.socket?.readyState === WebSocket.OPEN;
  const destination = ui['chat-destination'];
  const name = s?.installation?.name ?? s?.address?.origin;
  const reachability = !online ? 'Offline' : s.installation?.online === false ? 'Offline'
    : s.installation ? 'Online' : 'Connected';
  destination.textContent = name ? `${name} · ${reachability}` : 'Choose destination';
  destination.disabled = connectionCheck;
  if (s?.reconnecting && online && !s.restoring && !s.syncing && !s.listing && !s.replayThrough) {
    s.reconnecting = false;
    status(`Connected · ${s.address.origin}`, 'connected');
  }
  const ready = canEdit(s);
  if (s?.skillReview && !skillDraftCurrent(s, s.skillReview)) clearSkillReview(s);
  renderSkillReview(s);
  const running = s?.view?.turn?.status === 'running';
  const readOnly = Boolean(s?.view?.chat.read_only);
  ui['move-chat'].hidden = !sharedHostedCatalog(s) || !s?.view?.chat.chat_id.startsWith('native:');
  ui['move-chat'].disabled = !online || Boolean(s?.syncing) || running;
  const canDraft = !connectionCheck && s?.view &&
    (!readOnly || s.view.chat.chat_id.startsWith('native:'));
  const operation = s?.view && s.operations.get(s.view.chat.chat_id);
  ui.disconnect.disabled = !s;
  ui.projects.disabled = !online || !ui.projects.length || Boolean(s?.creatingChat);
  ui.chats.disabled = !online || !ui.chats.length;
  ui.more.hidden = ownerChatPicker || !s?.cursor;
  ui.more.disabled = !online;
  updateChatPicker(s, online);
  ui.compose.hidden = connectionCheck || (readOnly && !canDraft);
  ui['read-only'].hidden = !readOnly;
  ui.message.disabled = !canDraft;
  setText('compose-status', canDraft && !ready ? 'Draft only · Sending unavailable' : '');
  ui.send.disabled = !ready || !hasDraft(s) || running || Boolean(operation) || Boolean(s?.view?.nativeInteraction) ||
    Boolean(s?.skillReview || s?.preparingSkills) ||
    s.modelChanges.has(s.view.chat.chat_id);
  ui.stop.disabled = !ready || !running || s.stops.get(s.view.chat.chat_id) === s.view.turn.turn_id;
  const followups = nativeFollowups(s?.view);
  ui['follow-up-actions'].hidden = !followups;
  ui.send.hidden = followups;
  ui['queue-message'].disabled = ui['steer-turn'].disabled = !canFollowup(s);
  renderAttachments(s, canDraft, operation);
  renderApproval(s, ready);
  renderNativePrompt(s, ready);
  const nativeAnswer = ready && s.nativeAnswers.get(s.view.chat.chat_id);
  const promptDisabled = !ready || Boolean(nativeAnswer);
  for (const input of ui['native-prompt-fields'].querySelectorAll('input, select, textarea')) {
    input.disabled = promptDisabled;
  }
  for (const input of ui['native-prompt-actions'].querySelectorAll('button, select')) {
    input.disabled = promptDisabled;
  }
  const nativeFeedback = ready && s.view.nativeInteraction
    ? nativeAnswer?.accepted ? 'Response sent. Waiting for the chat to continue.'
      : nativeAnswer ? 'Sending response…' : (s.view.nativeFeedback ?? '')
    : '';
  setText('native-prompt-feedback', nativeFeedback);
  renderProgress(s);
  renderModel(s);
  renderGoal(s, ready);
  renderWork(s?.view);
  renderPrivatePush(s);
  renderPushControls(s);
}

async function readInstallation(s, socket) {
  if (socket?.readyState !== WebSocket.OPEN || s.checkingInstallation === socket) return false;
  s.checkingInstallation = socket;
  const expected = s.installation?.installation_id ?? s.privateSelection?.installationId;
  try {
    const installation = await request(s, { type: 'describe_installation' });
    if (session !== s || s.socket !== socket) return false;
    if (expected && expected !== installation.installation_id) {
      socket.close(4002, 'The destination installation changed');
      return false;
    }
    if (!s.installation) {
      const parked = parkedChats.get(installation.installation_id);
      if (parked) {
        s.drafts = parked.drafts;
        s.files = parked.files;
        s.lastSelection = parked.lastSelection;
        s.restoreProject = parked.project;
        s.restoreChat = parked.chat;
        parkedChats.delete(installation.installation_id);
      }
    }
    s.installation = installation;
    s.onInstallation?.(installation);
    if (!s.openPrivateSocket && knownDestinations.get(s.address.origin) !== installation.name) {
      const origin = s.address.origin;
      knownDestinations.delete(origin);
      knownDestinations.set(origin, installation.name);
      if (knownDestinations.size > 16) knownDestinations.delete(knownDestinations.keys().next().value);
      ui['known-destinations'].replaceChildren(...Array.from(knownDestinations, ([value, label]) => new Option(label, value)));
    }
    controls(s);
    return true;
  } catch (error) {
    if (error.code === 'unsupported' || error.code === 'unavailable') {
      if (expected) {
        if (s.socket === socket) socket.close(4002, 'The installation could not be identified');
        return false;
      }
      s.installationUnsupported = true;
    } else if (expected && s.socket === socket) {
      socket.close(4002, 'The installation could not be checked');
    }
    return !expected;
  } finally {
    if (s.checkingInstallation === socket) s.checkingInstallation = undefined;
  }
}

function renderPrivatePush(s) {
  const push = s?.privatePush;
  ui['private-push'].hidden = !push;
  if (!push) return;
  ui['toggle-private-push'].disabled = push.busy || s.socket?.readyState !== WebSocket.OPEN;
  ui['toggle-private-push'].textContent = push.subscribed || push.keyChanged
    ? 'Disable notifications' : 'Enable notifications';
  setText('private-push-feedback', push.feedback ?? '');
}

async function loadPrivatePush(s, socket) {
  if (!s.openPrivateSocket || !('serviceWorker' in navigator) || !('PushManager' in window) || !('Notification' in window)) return;
  try {
    const registration = await navigator.serviceWorker.getRegistration();
    if (!registration?.active) return;
    const subscription = await registration.pushManager.getSubscription();
    const { public_key, subscribed } = await request(s, { type:'push_settings', endpoint:subscription?.endpoint });
    if (session !== s || s.socket !== socket) return;
    delete s.privatePush;
    if (public_key) {
      const key = Uint8Array.from(atob(public_key.replaceAll('-', '+').replaceAll('_', '/')), char => char.charCodeAt(0));
      const oldKey = subscription?.options?.applicationServerKey;
      const keyChanged = oldKey && (oldKey.byteLength !== key.length ||
        new Uint8Array(oldKey).some((value, index) => value !== key[index]));
      const feedback = keyChanged ? 'Disable notifications, then enable them with the new Mac key.'
        : subscribed ? 'Notifications enabled.' : '';
      s.privatePush = { registration, subscription, subscribed, key, keyChanged, feedback };
    }
    renderPrivatePush(s);
  } catch { /* Push is optional for compatible Mac endpoints. */ }
}

ui['toggle-private-push'].addEventListener('click', async () => {
  const s = session;
  const push = s?.privatePush;
  if (!push || push.busy || s.socket?.readyState !== WebSocket.OPEN) return;
  push.busy = true;
  renderPrivatePush(s);
  try {
    if (push.subscription && (push.subscribed || push.keyChanged)) {
      const result = await request(s, { type:'unsubscribe_push', endpoint:push.subscription.endpoint });
      if (result.type !== 'accepted') throw new Error(result.message);
      await push.subscription.unsubscribe();
      push.subscription = null;
      push.subscribed = push.keyChanged = false;
      push.feedback = 'Notifications disabled.';
    } else {
      const subscription = push.subscription ?? await push.registration.pushManager.subscribe({
        userVisibleOnly:true, applicationServerKey:push.key,
      });
      push.subscription = subscription;
      const { endpoint, keys: { p256dh, auth } } = subscription.toJSON();
      const result = await request(s, { type:'subscribe_push', subscription:{ endpoint, p256dh, auth } });
      if (result.type !== 'accepted') throw new Error(result.message);
      push.subscribed = true;
      push.feedback = 'Notifications enabled.';
    }
  } catch (error) {
    push.feedback = error.name === 'NotAllowedError' ? 'Notification permission was not granted.'
      : 'Could not change notifications. Try again.';
  } finally {
    push.busy = false;
    if (session === s) renderPrivatePush(s);
  }
});

function renderPushControls(s) {
  const push = s?.push;
  ui['push-controls'].hidden = !push;
  if (!push) return;
  ui['toggle-push'].disabled = push.busy || s.socket?.readyState !== WebSocket.OPEN;
  ui['toggle-push'].textContent = push.subscribed || push.keyChanged
    ? 'Disable notifications' : 'Enable notifications';
  ui['push-feedback'].textContent = push.feedback ?? '';
}

async function loadPushControls(s, socket) {
  if (!canUsePush || !s.ntka || connectionCheck || !workerRegistration) return;
  try {
    const registration = await workerRegistration;
    if (!registration) return;
    const subscription = await registration.pushManager.getSubscription();
    const { public_key, subscribed } = await request(s, {
      type: 'push_settings', endpoint: subscription?.endpoint,
    });
    if (session !== s || s.socket !== socket) return;
    if (!public_key) {
      delete s.push;
    } else {
      const key = Uint8Array.from(atob(public_key.replaceAll('-', '+').replaceAll('_', '/')), byte => byte.charCodeAt(0));
      const oldKey = subscription?.options?.applicationServerKey;
      const keyChanged = oldKey && (oldKey.byteLength !== key.length ||
        new Uint8Array(oldKey).some((byte, index) => byte !== key[index]));
      s.push = { registration, key, subscription, subscribed, keyChanged };
      if (keyChanged) s.push.feedback = 'Disable notifications here, then enable them with the new key.';
      else if (subscribed) s.push.feedback = 'Notifications enabled.';
    }
    renderPushControls(s);
  } catch { /* Optional for other compatible Kraken backends. */ }
}

ui['toggle-push'].addEventListener('click', async () => {
  const s = session;
  const push = s?.push;
  if (!push || push.busy || s.socket?.readyState !== WebSocket.OPEN) return;
  push.busy = true;
  push.feedback = '';
  renderPushControls(s);
  try {
    if ((push.subscribed || push.keyChanged) && push.subscription) {
      await request(s, { type: 'unsubscribe_push', endpoint: push.subscription.endpoint });
      push.subscribed = false;
      await push.subscription.unsubscribe();
      push.subscription = null;
      push.keyChanged = false;
      push.feedback = 'Notifications disabled.';
    } else {
      // Start the permission request inside the user's gesture.
      const subscription = push.subscription ?? await push.registration.pushManager.subscribe({
        userVisibleOnly: true, applicationServerKey: push.key,
      });
      push.subscription = subscription;
      const { endpoint, keys } = subscription.toJSON();
      await request(s, { type: 'subscribe_push', subscription: { endpoint, p256dh: keys.p256dh, auth: keys.auth } });
      push.subscribed = true;
      push.feedback = 'Notifications enabled.';
    }
  } catch (error) {
    push.feedback = Notification.permission === 'denied'
      ? 'Kraken notifications are blocked in your device settings.'
      : (error.name === 'NotAllowedError' ? 'Notification permission was not granted.' : 'Could not change notifications. Try again.');
  } finally {
    push.busy = false;
    if (session === s) renderPushControls(s);
  }
});

const markdown = globalThis.markdownit({ html: false, linkify: false, breaks: true });
markdown.validateLink = url => /^https?:\/\//i.test(url);
markdown.renderer.rules.image = (tokens, index) => markdown.utils.escapeHtml(tokens[index].content);
markdown.renderer.rules.link_open = (tokens, index, options, env, renderer) => {
  tokens[index].attrSet('target', '_blank');
  tokens[index].attrSet('rel', 'noopener noreferrer');
  return renderer.renderToken(tokens, index, options);
};
const renderedReplies = new WeakMap();

function appendReply(block, item) {
  const text = item.text || '…';
  let rendered = renderedReplies.get(item);
  if (rendered?.text !== text) {
    rendered = { text, html: markdown.render(text) };
    renderedReplies.set(item, rendered);
  }
  const body = document.createElement('div');
  body.className = 'reply-markdown';
  body.innerHTML = rendered.html;
  block.append(body);
}

function toolDetails(item, results, expanded) {
  const details = document.createElement('details');
  const summary = document.createElement('summary');
  const separator = item.kind === 'tool' ? item.text.indexOf('\n') : -1;
  summary.textContent = item.kind === 'tool_result' ? 'Tool result'
    : ((separator < 0 ? item.text : item.text.slice(0, separator)) || 'Tool call');
  details.dataset.itemId = item.item_id;
  details.open = expanded.has(item.item_id);
  details.append(summary);
  const body = item.kind === 'tool_result' ? [item.text]
    : [separator < 0 ? '' : item.text.slice(separator + 1), ...results];
  for (const text of body.filter(Boolean)) {
    const pre = document.createElement('pre');
    pre.textContent = text;
    details.append(pre);
  }
  return details;
}

function render(s = session, follow = true) {
  const view = s?.view;
  ui['chat-title'].textContent = view ? chatTitle(view.chat) : ownerChatPicker ? 'Your chats' : 'Transcript';
  const nearBottom = ui.transcript.scrollHeight - ui.transcript.scrollTop - ui.transcript.clientHeight < 40;
  const items = [...transcriptItems(view)];
  const expanded = new Set([...ui.transcript.querySelectorAll('details[open]')].map(row => row.dataset.itemId));
  const calls = new Set(items.filter(item => item.kind === 'tool' && item.tool_call_id).map(item => item.tool_call_id));
  const results = new Map();
  const messages = [];
  for (const item of items) {
    if (item.kind === 'tool_result' && calls.has(item.tool_call_id)) {
      const output = results.get(item.tool_call_id) ?? [];
      output.push(item.text);
      results.set(item.tool_call_id, output);
    }
  }
  for (const item of items) {
    if (item.kind === 'tool_result' && calls.has(item.tool_call_id)) continue;
    const block = document.createElement('article');
    block.className = 'message';
    block.dataset.kind = item.kind;
    if (item.kind === 'tool' || item.kind === 'tool_result') {
      block.append(toolDetails(item, results.get(item.tool_call_id) ?? [], expanded));
      messages.push(block);
      continue;
    }
    const label = document.createElement('h3');
    label.textContent = { user: 'You', assistant: 'Assistant', tool: 'Tool', status: 'Status' }[item.kind] ?? 'Message';
    block.append(label);
    if (item.kind === 'assistant') appendReply(block, item);
    else {
      const text = document.createElement('p');
      text.textContent = item.text || '…';
      block.append(text);
    }
    messages.push(block);
  }
  renderEarlierMessages(s, view, messages);
  if (view?.transcriptTruncated && !nativeHistory(view)) {
    const earlier = document.createElement('p');
    earlier.className = 'empty';
    earlier.textContent = 'Showing the most recent messages.';
    messages.unshift(earlier);
  }
  if (view?.turn?.message) {
    const turnStatus = document.createElement('p');
    turnStatus.className = 'empty';
    turnStatus.textContent = view.turn.message;
    messages.push(turnStatus);
  }
  if (!messages.length) {
    const emptyState = document.createElement('div');
    emptyState.className = 'empty-state';
    const empty = document.createElement('p');
    empty.className = 'empty';
    if (signInRequired) empty.textContent = 'Sign in to reopen the chat.';
    else if (view?.chat.read_only) empty.textContent = 'This saved chat has no messages.';
    else if (view) empty.textContent = 'Send a message to start this chat.';
    else if (ownerChatPicker && s?.connected) empty.textContent = 'Choose a saved chat or start a new one.';
    else empty.textContent = 'Connect to a backend to open a chat.';
    emptyState.append(empty);
    if (signInRequired) {
      const signIn = document.createElement('a');
      signIn.className = 'sign-in-action';
      signIn.href = '/oauth2/start?rd=%2F';
      signIn.textContent = 'Sign in with ntka';
      emptyState.append(signIn);
    } else if ((!s || ownerChatPicker) && !view && narrow.matches) {
      const connect = document.createElement('button');
      connect.type = 'button';
      connect.textContent = s?.connected ? 'Open chats' : 'Choose backend';
      connect.addEventListener('click', openDrawer);
      emptyState.append(connect);
    }
    messages.push(emptyState);
  }
  ui.transcript.replaceChildren(...messages);
  if (follow && nearBottom) ui.transcript.scrollTop = ui.transcript.scrollHeight;
  controls(s);
}

const communicationLogKey = 'kraken.communication-errors.v1';
const loggedOperations = new Set([
  'describe_installation', 'identify_frontend', 'list_projects', 'list_chats', 'open_chat',
  'list_chat_history', 'list_models', 'operation_window', 'send', 'queue', 'steer', 'stop',
  'create_chat', 'answer_native_interaction', 'resolve_approval',
]);
const loggedReplyErrors = new Set([
  'invalid_request', 'not_found', 'conflict', 'unsupported', 'unavailable', 'outcome_unknown', 'internal',
]);

async function logCommunicationError(stage, reason, operation, id) {
  const record = { unix_ms: Date.now(), component: 'web_socket', stage, reason };
  if (operation) record.operation = loggedOperations.has(operation) ? operation : 'gateway_request';
  try {
    if (typeof id === 'string' && id.length > 0 && id.length <= 128 && crypto.subtle) {
      const digest = await crypto.subtle.digest('SHA-256', new TextEncoder().encode(id));
      record.request = Array.from(new Uint8Array(digest).slice(0, 12), byte => byte.toString(16).padStart(2, '0')).join('');
    }
    const saved = JSON.parse(localStorage.getItem(communicationLogKey) ?? '[]');
    const recent = Array.isArray(saved) ? saved.slice(-127) : [];
    recent.push(record);
    localStorage.setItem(communicationLogKey, JSON.stringify(recent));
  } catch {
    console.warn('Kraken communication', record);
  }
}

function request(s, command, request_id = crypto.randomUUID(), deadline = 8000) {
  const operation = command.type === 'execute_once' ? command.command?.type : command.type;
  const logId = command.type === 'execute_once' ? command.operation_id : request_id;
  if (session !== s || s.socket?.readyState !== WebSocket.OPEN) {
    void logCommunicationError('write_request', 'disconnected', operation, logId);
    return Promise.reject(new Error('Connect to the backend first.'));
  }
  return new Promise((resolve, reject) => {
    const timeout = setTimeout(() => {
      s.pending.delete(request_id);
      void logCommunicationError('read_reply', 'timeout', operation, logId);
      reject(new Error('The backend did not reply. Check the transcript before retrying.'));
    }, deadline);
    s.pending.set(request_id, { resolve, reject, timeout, operation, logId });
    try {
      s.socket.send(encodeRequest(request_id, command));
    } catch (error) {
      clearTimeout(timeout);
      s.pending.delete(request_id);
      void logCommunicationError('write_request', 'write_failed', operation, logId);
      reject(error);
    }
  });
}

async function requestAction(s, command, reviewSocket) {
  if (reviewSocket && s.socket !== reviewSocket) throw new Error('Review the draft again after reconnecting.');
  const chatId = command.chat_id;
  const action = command.type === 'stop'
    ? `stop:${chatId}:${command.turn_id}`
    : `${command.type}:${chatId}`;
  if (s.protectedActions.has(action)) throw new Error('The owner is still confirming this action.');
  s.protectedActions.set(action, chatId);
  const pendingMessage = 'Waiting for confirmation…';
  try {
    const { window } = await request(s, { type: 'operation_window' });
    if (session !== s || !canEdit(s) || s.view.chat.chat_id !== chatId) {
      throw new Error('The chat changed before the action was sent.');
    }
    if (reviewSocket && s.socket !== reviewSocket) throw new Error('Review the draft again after reconnecting.');
    const operation = { type: 'execute_once', window, operation_id: crypto.randomUUID(), command };
    while (session === s && s.protectedActions.has(action)) {
      if (canEdit(s) && s.view.chat.chat_id === chatId) {
        try {
          const result = await request(s, operation, undefined, 30000);
          if (session === s && s.view?.chat.chat_id === chatId && ui.feedback.textContent === pendingMessage) {
            ui.feedback.textContent = '';
          }
          return result;
        } catch (error) {
          if (error.code) throw error;
          report(s, new Error(pendingMessage), chatId);
        }
      }
      await new Promise(resolve => setTimeout(resolve, 350));
    }
    throw new Error('Reopen the chat to confirm the action.');
  } finally {
    s.protectedActions.delete(action);
  }
}

function report(s, error, chatId) {
  if (session !== s || (chatId && ui.chats.value !== chatId)) return;
  if (s.reconnecting && error.message === 'Connection lost.') return;
  ui.feedback.textContent = error.message;
}

function failPending(s) {
  for (const pending of s.pending.values()) {
    clearTimeout(pending.timeout);
    pending.reject(new Error('Connection lost.'));
  }
  s.pending.clear();
}

// Renew even when nobody is typing. Only a 204 from the authenticated edge
// extends the 20-second server deadline. A missed response is safe to retry.
function keepWorkspaceLease(s, socket, lease) {
  const current = () => session === s && s.socket === socket && socket.readyState === WebSocket.OPEN;
  let timer;
  let busy = false;
  let retry = 1000;
  let lastAttempt = -Infinity;
  async function renew() {
    if (busy || !current()) return;
    clearTimeout(timer);
    busy = true;
    lastAttempt = performance.now();
    let response;
    try {
      response = await fetch('/session', {
        method: 'POST', headers: { 'X-Kraken-Socket-Lease': lease },
        cache: 'no-store', credentials: 'same-origin', redirect: 'manual', signal: AbortSignal.timeout(3000),
      });
    } catch {
      if (current()) void logCommunicationError('renew_lease', 'request_failed');
    } finally {
      busy = false;
    }
    if (!current()) return;
    if (response?.status === 204) {
      retry = 1000;
      timer = setTimeout(renew, 6000);
    } else if ([401, 403, 404].includes(response?.status) || response?.type === 'opaqueredirect') {
      // A missing socket need not mean sign-out. The close handler checks
      // the login separately and reconnects only through normal enrollment.
      void logCommunicationError('renew_lease', response.status === 404 ? 'http_error' : 'authorization_rejected');
      socket.close();
    } else {
      if (response) void logCommunicationError('renew_lease', 'http_error');
      timer = setTimeout(renew, retry);
      retry = 2000;
    }
  }
  s.wakeLease = () => {
    if (!document.hidden && performance.now() - lastAttempt >= 1000) void renew();
  };
  timer = setTimeout(renew, 6000);
  return () => {
    clearTimeout(timer);
    if (s.socket === socket) delete s.wakeLease;
  };
}

function scheduleReconnect(s, socket, lease) {
  function retry() {
    if (session !== s || s.socket !== socket) return;
    // A suspended tab may miss every timer. Park a closed hosted connection
    // until visible instead of repeatedly opening sockets in the background.
    if (lease && document.hidden) return;
    clearTimeout(s.retry);
    delete s.wakeLease;
    dial(s);
  }
  if (lease) s.wakeLease = retry;
  s.retry = setTimeout(retry, Math.min(500 * 2 ** s.retries++, 8000));
}

function disconnect(preserveChats = false) {
  if (preserveChats !== true) parkedChats.clear();
  if (!session) return;
  const previous = session;
  if (preserveChats === true && previous.installation) {
    parkedChats.set(previous.installation.installation_id, {
      drafts: previous.drafts, files: previous.files, lastSelection: previous.lastSelection,
      project: previous.restoreProject ?? ui.projects.value,
      chat: previous.view?.chat ?? previous.restoreChat,
    });
    if (parkedChats.size > 16) parkedChats.delete(parkedChats.keys().next().value);
  }
  session = undefined;
  element('show-device-id').hidden = true;
  cancelExecutionOwner(previous);
  automations.reset();
  clearTimeout(previous.retry);
  for (const chatId of previous.modelChanges.keys()) clearModelChange(previous, chatId);
  clearNativeAnswers(previous);
  failPending(previous);
  previous.token = '';
  previous.socket?.close();
  options(ui.projects, [], 'project_id');
  options(ui.chats, [], 'chat_id');
  renderChatPicker();
  ui.message.value = '';
  ui.feedback.textContent = '';
  ui['connect-feedback'].textContent = '';
  status('Disconnected');
  render();
}

function dial(s) {
  const protocols = [protobufProtocol];
  const lease = s.ntka && ownerChatPicker ? crypto.randomUUID() : undefined;
  if (lease) protocols.push(`kraken.lease.${lease}`);
  if (!s.ntka) protocols.push(`kraken.auth.${s.token}`);
  const socket = s.openPrivateSocket ? s.openPrivateSocket() : new WebSocket(s.address.socket, protocols);
  socket.binaryType = 'arraybuffer';
  s.socket = socket;
  let stopLease;
  const opened = async () => {
    if (session !== s || s.socket !== socket || socket.readyState !== WebSocket.OPEN) return;
    if (socket.protocol !== protobufProtocol) {
      void logCommunicationError('upgrade', 'unsupported_protocol');
      socket.close(4002, 'This route does not support the Kraken Protobuf protocol');
      return;
    }
    if (lease) stopLease = keepWorkspaceLease(s, socket, lease);
    s.restoring = true;
    ui.feedback.textContent = '';
    ui['connect-feedback'].textContent = '';
    try {
      s.frontendIdentified = false;
      const identity = frontendIdentity(s);
      if (enrolledRoute(s)) s.deviceID = await deviceID(identity.key);
      if (session !== s || s.socket !== socket) return;
      try {
        await request(s, { type: 'identify_frontend', identity });
        s.frontendIdentified = true;
      } catch (error) {
        if (enrolledRoute(s) || (error.code !== 'unsupported' && error.code !== 'invalid_request')) throw error;
      }
      if (session !== s || s.socket !== socket) return;
      element('show-device-id').hidden = !enrolledRoute(s);
      s.connected = true;
      automations.connection(true, Boolean(s.openPrivateSocket));
      if (!s.reconnecting) status(`Connected · ${s.address.origin}`, 'connected');
      controls(s);
      if (!s.installationUnsupported && !await readInstallation(s, socket)) return;
      if (session !== s || s.socket !== socket) return;
      void loadPrivatePush(s, socket);
      void loadPushControls(s, socket);
      const { projects } = await request(s, { type: 'list_projects' });
      if (session !== s || s.socket !== socket) return;
      s.projects = projects;
      setText('projects-label', sharedHostedCatalog(s) ? 'Runs new chats on' : ownerChatPicker ? 'Workspace' : 'Project');
      const linkedChat = s.privateSelection?.chat;
      const prepareNewChat = s.privateSelection?.newChat;
      if (linkedChat) {
        if (!projects.some(project => project.project_id === linkedChat.project_id)) {
          throw new Error('The linked chat’s workspace is unavailable.');
        }
        s.restoreProject = linkedChat.project_id;
        s.restoreChat = linkedChat;
        s.lastSelection.set(linkedChat.project_id, linkedChat.chat_id);
      }
      const previous = s.restoreProject ?? ui.projects.value;
      delete s.restoreProject;
      options(ui.projects, projects, 'project_id');
      if (projects.some(project => project.project_id === previous)) ui.projects.value = previous;
      else if (ownerChatPicker && projects.some(project => project.project_id === 'laptop')) ui.projects.value = 'laptop';
      await listChats(s, false, prepareNewChat ? null : undefined);
      if (session === s && linkedChat && s.view?.chat.chat_id === linkedChat.chat_id) {
        delete s.privateSelection;
        drawer.close();
      }
      if (session === s && s.socket === socket && prepareNewChat) {
        ui['new-chat'].open = true;
        delete s.privateSelection;
        openDrawer();
      }
      if (session === s && s.socket === socket && socket.readyState === WebSocket.OPEN) s.retries = 0;
      if (session === s && s.socket === socket) loadProjectModels(s);
      if (session === s && s.socket === socket && ownerChatPicker && !s.showedPicker) {
        s.showedPicker = true;
        if (!s.view) openDrawer();
      } else if (!ownerChatPicker && session === s && s.view && drawer.open) {
        drawer.close();
      }
    } catch (error) {
      if (session === s && s.socket === socket && enrolledRoute(s)
          && ['device_pending', 'device_revoked'].includes(error.code)) return showDevice(s, error.code);
      report(s, error);
      if (session === s && s.socket === socket && s.reconnecting) {
        if (error.code === 'not_found' && !s.view && !ui.chats.value) s.retries = 0;
        else socket.close();
      }
    } finally {
      if (session === s && s.socket === socket) {
        s.restoring = false;
        controls(s);
      }
    }
  };
  socket.addEventListener('message', ({ data }) => {
    if (session !== s || s.socket !== socket) return;
    let frame;
    try {
      frame = decodeServerFrame(data);
    } catch {
      void logCommunicationError('read', 'invalid_data');
      socket.close(4002, 'Invalid protocol frame');
      return;
    }
    if (frame.version !== 1) {
      void logCommunicationError('read', 'unsupported_version');
      socket.close(4002, 'Unsupported protocol');
      return;
    }
    if (frame.type === 'event') { apply(s, frame.event); return; }
    const pending = s.pending.get(frame.request_id);
    if (!pending) return;
    s.pending.delete(frame.request_id);
    clearTimeout(pending.timeout);
    if (frame.type === 'reply') pending.resolve(frame.result);
    else {
      void logCommunicationError('reply', loggedReplyErrors.has(frame.code) ? frame.code : 'rejected', pending.operation, pending.logId);
      const error = new Error(frame.message ?? 'The backend rejected the request.');
      error.code = frame.code;
      pending.reject(error);
    }
  });
  socket.addEventListener('error', () => {
    if (session === s && s.socket === socket) void logCommunicationError('socket', 'transport_error');
  });
  socket.addEventListener('close', async event => {
    stopLease?.();
    if (session !== s || s.socket !== socket) return;
    if (event.code === 4003 && enrolledRoute(s)) return showDevice(s, 'device_revoked');
    if (s.pending.size) {
      for (const pending of s.pending.values()) void logCommunicationError('read_reply', 'disconnected', pending.operation, pending.logId);
    } else if (event.code !== 1000 && event.code !== 1001) {
      void logCommunicationError('socket', 'disconnected');
    }
    cancelExecutionOwner(s);
    if (privatePage) document.dispatchEvent(new Event('kraken-private-catalog-update'));
    s.restoring = false;
    s.syncing = undefined;
    s.listing = undefined;
    s.replayThrough = undefined;
    s.projectCatalog = undefined;
    if (s.skillReview || s.preparingSkills) ui.feedback.textContent = 'Review the draft again after reconnecting.';
    s.skillReview = undefined;
    s.preparingSkills = undefined;
    for (const [chatId, operation] of s.operations) {
      if (!s.protectedActions.has(`${operation.kind}:${chatId}`)) s.operations.delete(chatId);
    }
    for (const chatId of s.modelChanges.keys()) clearModelChange(s, chatId);
    clearNativeAnswers(s);
    if (s.view) {
      delete s.view.modelDraft;
      delete s.view.modelFeedback;
      delete s.view.nativeFeedback;
      delete s.view.goal;
      delete s.view.goalRequest;
      delete s.view.goalPending;
      delete s.view.goalUnsupported;
    }
    failPending(s);
    automations.connection(false, Boolean(s.openPrivateSocket));
    if (event.code === 4002 && event.reason.startsWith('The destination installation')) {
      status(event.reason);
      controls(s);
      return;
    }
    if (s.openPrivateSocket && event.code === 4003) {
      disconnect();
      drawer.close();
      status(event.reason);
      return;
    }
    if (!s.connected && !s.ntka && !s.openPrivateSocket) {
      s.token = '';
      status('Connection failed');
      ui['connect-feedback'].textContent = 'Check the backend address, development key, and allowed frontend origin.';
    } else {
      s.reconnecting = true;
      status(s.openPrivateSocket ? 'Mac offline · Reconnecting' : `Reconnecting · ${s.address.origin}`);
      controls(s);
      if (!s.openPrivateSocket && s.ntka && await ntkaNeedsSignIn()) {
        if (session !== s || s.socket !== socket) return;
        disconnect();
        status('Sign-in required');
        signInRequired = true;
        render();
        return;
      }
      if (session !== s || s.socket !== socket) return;
      scheduleReconnect(s, socket, lease);
    }
    controls(s);
  });
  if (socket.readyState === WebSocket.OPEN) queueMicrotask(opened);
  else socket.addEventListener('open', opened, { once: true });
}

async function ntkaNeedsSignIn() {
  try {
    const reply = await fetch('/session', {
      cache: 'no-store', credentials: 'same-origin', redirect: 'manual', signal: AbortSignal.timeout(2500),
    });
    return reply.status === 401 || reply.status === 403 || reply.type === 'opaqueredirect';
  } catch { return false; }
}

async function listChats(s, append, selectChatId) {
  const project = ui.projects.value;
  const shared = sharedHostedCatalog(s);
  if (!project) {
    if (s.view) {
      s.lastSelection.delete(s.view.chat.project_id);
      s.drafts.delete(s.view.chat.chat_id);
      s.files.delete(s.view.chat.chat_id);
    }
    s.chatRows = [];
    s.cursor = null;
    s.view = undefined;
    s.replayThrough = undefined;
    options(ui.chats, [], 'chat_id');
    ui.message.value = '';
    renderChatPicker(s);
    render(s);
    return;
  }
  const listing = Symbol();
  s.listing = listing;
  delete s.navigationError;
  controls(s);
  const parked = s.restoreChat;
  // The socket can drop after selection but before the first snapshot arrives.
  const interrupted = s.reconnecting && !s.view && !parked
    ? s.chatRows.find(chat => chat.project_id === project && chat.chat_id === ui.chats.value)
    : undefined;
  const current = s.view?.chat ?? parked ?? interrupted;
  const remembered = interrupted?.chat_id ?? (shared ? current?.chat_id ?? s.lastSelection.get('*')
    : ownerChatPicker ? s.lastSelection.get(project) : current?.chat_id);
  // An explicit null keeps the destination’s saved chat closed while setting up a new one.
  let previous = selectChatId !== undefined ? selectChatId : (append ? ui.chats.value : remembered);
  try {
    const result = shared ? await hostedChatPages(s, append)
      : await request(s, { type: 'list_chats', project_id: project, cursor: append ? s.cursor : null });
    if (session !== s || s.listing !== listing || (!shared && ui.projects.value !== project)) return;
    s.cursor = result.next_cursor;
    const rows = new Map((append && !shared ? s.chatRows : []).map(chat => [chat.chat_id, chat]));
    for (const chat of result.chats) rows.set(chat.chat_id, chat);
    let follow;
    if (shared) {
      s.hostedPages = result.pages;
      s.hostedCatalogIncomplete = result.incomplete;
      const former = selectChatId === undefined && result.rows.find(row => row.chat_id === previous);
      const owner = former?.execution?.state === 'released' && result.owners.get(former.execution.key);
      if (owner) {
        follow = { former, owner };
        previous = owner.chat_id;
      }
    }
    // Refreshing the first page can omit the chat open before the route changed.
    if ((s.reconnecting || parked) && !append && !selectChatId && s.cursor && (shared || current?.project_id === project) &&
        current?.chat_id === previous && !rows.has(previous)) {
      rows.set(current.chat_id, current);
    }
    if (!append) delete s.restoreChat;
    s.chatRows = [...rows.values()];
    options(ui.chats, s.chatRows, 'chat_id');
    if (selectChatId && !rows.has(selectChatId)) {
      throw new Error('The new chat has not appeared in the workspace yet. Try opening it again.');
    }
    if (rows.has(previous)) ui.chats.value = previous;
    else if (ownerChatPicker) ui.chats.value = '';
    renderChatPicker(s);
    if (ui.chats.value) {
      if (!append || follow) await openChat(s, false, follow);
    } else {
      s.view = undefined;
      s.replayThrough = undefined;
      render(s);
    }
  } catch (error) {
    if (session === s && s.listing === listing && !selectChatId) {
      s.navigationError = error.message;
    }
    throw error;
  } finally {
    if (session === s && s.listing === listing) {
      s.listing = undefined;
      controls(s);
    }
  }
}

async function openChat(s, forceSnapshot = false, follow) {
  const chatId = ui.chats.value;
  if (!chatId) return;
  const opening = Symbol();
  s.syncing = opening;
  const previousView = follow && s.view;
  s.replayThrough = undefined;
  const after = !forceSnapshot && s.view?.chat.chat_id === chatId ? s.view.position : null;
  if (s.view?.chat.chat_id !== chatId) {
    s.view = undefined;
    ui.message.value = s.drafts.get(chatId) ?? '';
    ui.feedback.textContent = '';
    render(s);
  }
  controls(s);
  try {
    const { sync, through } = await request(s, { type: 'open_chat', chat_id: chatId, after });
    if (session !== s || s.syncing !== opening) return;
    if (follow && sync.type !== 'snapshot') throw new Error('Kraken could not verify the current execution machine.');
    if (sync.type === 'snapshot') {
      if (follow) {
        if (sync.chat.chat_id !== chatId || sync.chat.project_id !== follow.owner.project_id
            || !writableExecution(sync.chat, follow.former.execution.key)) {
          throw new Error('The chat’s execution machine changed. Refresh Chats to try again.');
        }
        const old = follow.former.chat_id;
        if (!s.drafts.get(chatId) && s.drafts.has(old)) {
          s.drafts.set(chatId, s.drafts.get(old));
          s.drafts.delete(old);
        }
        if (!s.files.get(chatId)?.length && s.files.has(old)) {
          s.files.set(chatId, s.files.get(old));
          s.files.delete(old);
        }
        ui.message.value = s.drafts.get(chatId) ?? '';
      }
      const sameStream = s.view?.chat.chat_id === chatId && s.view.position.stream_id === through.stream_id;
      const history = sameStream ? s.view.history : { items: new Map(), next: null, loaded: false, loading: false };
      s.view = {
        chat: sync.chat, turn: sync.turn, position: through, history,
        model: sync.model ?? null,
        items: new Map(sync.items.map(item => [item.item_id, item])),
        approvals: new Map(sync.pending_approvals.map(approval => [approval.approval_id, approval])),
        nativeInteraction: sync.native_interaction ?? null,
        plan: sync.plan ?? null,
        queue: sync.queue ?? [],
        queueTruncated: sync.queue_truncated === true,
        transcriptTruncated: sync.transcript_truncated,
      };
      s.lastSelection.set(sharedHostedCatalog(s) ? '*' : ui.projects.value, chatId);
      clearObsoleteOperation(s);
      confirmModelChange(s);
      reconcileNativeAnswer(s);
    } else if (after && through.sequence > after.sequence) {
      s.replayThrough = through;
    }
  } catch (error) {
    if (session === s && s.syncing === opening && follow) {
      s.view = previousView;
      ui.message.value = s.drafts.get(follow.former.chat_id) ?? '';
      if (!s.chatRows.some(row => row.chat_id === follow.former.chat_id)) s.chatRows.push(follow.former);
      options(ui.chats, s.chatRows, 'chat_id');
      ui.chats.value = follow.former.chat_id;
      renderChatPicker(s);
    } else if (session === s && s.syncing === opening && error.code === 'not_found') {
      s.chatRows = s.chatRows.filter(chat => chat.chat_id !== chatId);
      if (s.lastSelection.get(ui.projects.value) === chatId) s.lastSelection.delete(ui.projects.value);
      s.drafts.delete(chatId);
      s.files.delete(chatId);
      s.stops.delete(chatId);
      for (const [action, target] of s.protectedActions) if (target === chatId) s.protectedActions.delete(action);
      options(ui.chats, s.chatRows, 'chat_id');
      ui.chats.value = '';
      ui.message.value = '';
      s.view = undefined;
      s.replayThrough = undefined;
      renderChatPicker(s);
    }
    throw error;
  } finally {
    if (session === s && s.syncing === opening) {
      s.syncing = undefined;
      render(s);
    }
  }
  loadModels(s, s.view);
  void readGoal(s);
}

function apply(s, event) {
  if (!s.view || s.syncing || event.chat_id !== s.view.chat.chat_id) return;
  const { position, update } = event;
  const current = s.view.position;
  const sameStream = position.stream_id === current.stream_id;
  if (sameStream && position.sequence <= current.sequence) return;
  if (!sameStream || position.sequence !== current.sequence + 1) {
    openChat(s).catch(error => report(s, error));
    return;
  }
  if (update.type === 'chat_title_changed') {
    s.view.chat.title = update.title;
    const catalogChat = s.chatRows.find(chat => chat.chat_id === event.chat_id);
    if (catalogChat && catalogChat.title !== update.title) {
      catalogChat.title = update.title;
      const option = [...ui.chats.options].find(row => row.value === event.chat_id);
      if (option) option.textContent = update.title;
      renderChatPicker(s);
    }
  } else if (update.type === 'chat_execution_changed') {
    s.view.chat.read_only = update.read_only;
    s.view.chat.execution = update.execution;
  } else if (update.type === 'item_upserted') {
    s.view.items.set(update.item.item_id, update.item);
  } else if (update.type === 'text_delta') {
    const item = s.view.items.get(update.item_id);
    if (!item) { openChat(s, true).catch(error => report(s, error)); return; }
    item.text += update.append;
  } else if (update.type === 'turn_changed') {
    s.view.turn = update.turn;
    clearObsoleteOperation(s);
  } else if (update.type === 'model_changed') {
    s.view.model = update.model;
    delete s.view.modelDraft;
    delete s.view.modelFeedback;
    confirmModelChange(s);
  } else if (update.type === 'approval_requested') {
    s.view.approvals.set(update.approval.approval_id, update.approval);
  } else if (update.type === 'approval_resolved') {
    s.view.approvals.delete(update.approval_id);
  } else if (update.type === 'native_interaction_changed') {
    s.view.nativeInteraction = update.interaction ?? null;
    delete s.view.nativeFeedback;
    reconcileNativeAnswer(s);
  } else if (update.type === 'plan_changed') {
    s.view.plan = update.plan ?? null;
  } else if (update.type === 'queue_changed') {
    s.view.queue = update.queue ?? [];
    s.view.queueTruncated = update.truncated === true;
  }
  s.view.position = position;
  if (s.replayThrough?.stream_id === position.stream_id && position.sequence >= s.replayThrough.sequence) {
    s.replayThrough = undefined;
  }
  render(s);
}

async function answerApproval(decision) {
  const s = session;
  const prompt = s?.view?.nativeInteraction;
  if (decision === 'session') {
    if (prompt?.type === 'command' && prompt.choices?.session) {
      answerNative(s, prompt, { type: 'command_for_session' });
    }
    return;
  }
  if (prompt) {
    if (prompt.type === 'command' && (decision === 'deny' || prompt.choices?.once !== false)) {
      answerNative(s, prompt, { type: 'command', accepted: decision === 'approve' });
    }
    return;
  }
  const approval = s?.view?.approvals.values().next().value;
  if (!canEdit(s) || !approval || s.answeringApproval) return;
  const chatId = s.view.chat.chat_id;
  s.answeringApproval = approval.approval_id;
  ui.feedback.textContent = '';
  controls(s);
  try {
    await requestAction(s, {
      type: 'answer_approval', chat_id: chatId,
      approval_id: approval.approval_id, decision,
    });
  } catch (error) {
    report(s, error, chatId);
  } finally {
    s.answeringApproval = undefined;
    if (s === session) controls(s);
  }
}

ui['deny-approval'].addEventListener('click', () => answerApproval('deny'));
ui['approve-request'].addEventListener('click', () => answerApproval('approve'));
ui['approve-session'].addEventListener('click', () => answerApproval('session'));

function questionAnswers(questions, prefix = 'native-question') {
  const answers = [];
  const encoding = new TextEncoder();
  for (const [index, question] of questions.entries()) {
    const select = element(`${prefix}-option-${index}`);
    const input = element(`${prefix}-answer-${index}`);
    const typed = !select || select.value === 'other';
    const answer = typed ? input?.value : question.options[select.value]?.label;
    const control = typed ? input : select;
    if (!answer?.trim() || encoding.encode(answer).length > 4096) {
      control.setCustomValidity(answer?.trim() ? 'Use a shorter answer.' : 'Enter or choose an answer.');
      control.reportValidity();
      control.setCustomValidity('');
      return undefined;
    }
    answers.push([question.id, answer]);
  }
  return answers;
}

function mcpFormContent(fields, prefix = 'native') {
  const content = Object.create(null);
  for (const [index, field] of fields.entries()) {
    const input = element(prefix + '-mcp-field-' + index);
    if (field.kind === 'multi_choice') {
      const selected = Array.from(input.selectedOptions, option => field.options[option.value].value);
      if (field.required || selected.length || field.default) content[field.name] = selected;
    } else if (field.kind === 'text' && (field.required || input.value !== '')) {
      content[field.name] = input.value;
    } else if (input.value !== '') {
      if (field.kind === 'number') content[field.name] = input.valueAsNumber;
      if (field.kind === 'boolean') content[field.name] = input.value === '0';
      if (field.kind === 'choice') content[field.name] = field.options[input.value].value;
    }
  }
  return content;
}

function mcpResponse(prompt, action, prefix) {
  if (action === 'decline' || action === 'cancel') return { action };
  if (action === 'allow_for_session' && prompt.tool_approval?.can_allow_for_session) return { action };
  if (action !== 'accept') return;
  if (prompt.tool_approval) return { action, content: null };
  if (prompt.mode === 'form') return { action, content: mcpFormContent(prompt.fields, prefix) };
  if (prompt.mode === 'url') {
    let target;
    try { target = new URL(prompt.url); } catch { return; }
    if (target.hostname !== prompt.host || target.username || target.password ||
        !['https:', 'http:'].includes(target.protocol) ||
        (target.protocol === 'http:' && !['localhost', '127.0.0.1', '[::1]'].includes(target.hostname))) return;
    window.open(target.href, '_blank', 'noopener,noreferrer');
    return { action, content: null };
  }
}

ui['native-prompt-form'].addEventListener('submit', event => {
  event.preventDefault();
  const s = session;
  const prompt = s?.view?.nativeInteraction;
  if (!canEdit(s) || !prompt || promptKey(s.view) !== renderedPromptKey) return;
  if (s.nativeAnswers.has(s.view.chat.chat_id)) return;
  const decision = nativeDecision(prompt, event.submitter?.value);
  if (decision) answerNative(s, prompt, decision);
});

function nativeDecision(prompt, action, prefix) {
  if (prompt.type === 'questions') {
    const answers = action === 'cancel' ? [] : action === 'answer' ? questionAnswers(prompt.questions, prefix) : undefined;
    if (answers) return { type: 'questions', answers };
  } else if (prompt.type === 'mcp_elicitation') {
    const response = mcpResponse(prompt.prompt, action, prefix);
    if (response) return { type: 'mcp_elicitation', response };
  } else if (prompt.type === 'permissions' && ['deny', 'filesystem', 'network', 'both'].includes(action)) {
    return {
      type: 'permissions',
      scope: action !== 'deny' && prompt.can_allow_for_session &&
        element((prefix ?? 'native') + '-permission-scope')?.value === 'session' ? 'session' : undefined,
      filesystem: prompt.filesystem && (action === 'filesystem' || action === 'both'),
      network: prompt.network && (action === 'network' || action === 'both'),
    };
  } else if (prompt.type === 'command' && ['deny', 'allow_once'].includes(action)) {
    return { type: 'command', accepted: action === 'allow_once' };
  } else if (prompt.type === 'project_chat' &&
      (action === 'deny' || action === 'allow_once' || (prompt.can_allow_for_turn && action === 'allow_for_turn'))) {
    return { type: 'project_chat', decision: action };
  }
}

window.addEventListener('pagehide', () => ui['native-prompt-form'].reset());
window.addEventListener('pageshow', event => {
  if (!event.persisted) return;
  session?.wakeLease?.();
  renderedPromptKey = undefined;
  controls();
});

function answerNative(s, prompt, decision) {
  if (!canEdit(s) || s.view.nativeInteraction !== prompt) return;
  const chatId = s.view.chat.chat_id;
  if (s.nativeAnswers.has(chatId)) return;
  const answer = { key: promptKey(s.view) };
  s.nativeAnswers.set(chatId, answer);
  delete s.view.nativeFeedback;
  if (prompt.type !== 'mcp_elicitation') {
    ui['native-prompt-form'].reset();
    renderedPromptKey = undefined;
  }
  controls(s);
  trackNativeAnswer(s, chatId, answer, requestAction(s, {
    type: 'answer_native_interaction', chat_id: chatId, request: prompt.request,
    interaction_id: prompt.interaction_id, decision,
  }));
}

async function trackNativeAnswer(s, chatId, answer, reply) {
  const current = () => session === s && s.nativeAnswers.get(chatId) === answer;
  const refresh = async () => {
    if (current() && canEdit(s) && s.view.chat.chat_id === chatId) {
      try { await openChat(s, true); }
      catch { /* An unavailable snapshot leaves the last known prompt in place. */ }
    }
  };
  try {
    await reply;
    if (!current()) return;
    answer.accepted = true;
    controls(s);
    answer.timer = setTimeout(refresh, 1500);
  } catch {
    await refresh();
    if (!current()) return;
    s.nativeAnswers.delete(chatId);
    if (s.view?.chat.chat_id === chatId) {
      s.view.nativeFeedback = 'Kraken could not confirm your response. Check the request before retrying.';
    }
    controls(s);
  }
}

function connect(address, token, openPrivateSocket, onInstallation, privateSelection) {
  signInRequired = false;
  disconnect(true);
  const ntka = !openPrivateSocket && ntkaPage && address.origin === location.origin;
  session = {
    address, token, ntka, openPrivateSocket, onInstallation, privateSelection,
    pending: new Map(), drafts: new Map(), files: new Map(), operations: new Map(), stops: new Map(), retries: 0,
    modelCatalogs: new Map(), modelChanges: new Map(), nativeAnswers: new Map(),
    chatRows: [], lastSelection: new Map(), createRequests: new Map(), protectedActions: new Map(),
  };
  status(`Connecting · ${address.origin}`);
  render();
  dial(session);
}

export function connectPrivateBackend(openSocket, onInstallation, selection) {
  if (!privatePage) throw new Error('Private transport requires the private viewer');
  connect({ origin: 'Mac' }, '', openSocket, onInstallation, selection);
}

export async function forgetPrivateNotifications() {
  const s = session;
  if (!s?.openPrivateSocket || !('serviceWorker' in navigator)) return;
  const registration = await navigator.serviceWorker.getRegistration();
  const subscription = await registration?.pushManager?.getSubscription();
  if (!subscription) return;
  try { await request(s, { type:'unsubscribe_push', endpoint:subscription.endpoint }, crypto.randomUUID(), 1500); }
  catch { /* The local subscription can still be retired when the Mac is offline. */ }
  await subscription.unsubscribe();
}

export { disconnect as disconnectPrivateBackend };

ui.endpoint.addEventListener('input', updateKeyField);
ui['connect-form'].addEventListener('submit', event => {
  event.preventDefault();
  let address;
  try { address = backendAddress(ui.endpoint.value); }
  catch (error) { ui['connect-feedback'].textContent = error.message; return; }
  const token = ui.token.value;
  ui.token.value = '';
  connect(address, token);
});
ui.disconnect.addEventListener('click', () => {
  if (privatePage) document.dispatchEvent(new Event('kraken-private-disconnect'));
  disconnect();
});
ui['sign-out'].hidden = !(ntkaPage && workspacePage);
ui['sign-out'].addEventListener('click', async event => {
  const s = session;
  const subscription = s?.push?.subscription;
  if (!subscription) {
    disconnect();
    return;
  }
  event.preventDefault();
  const destination = event.currentTarget.href;
  try {
    await request(s, { type: 'unsubscribe_push', endpoint: subscription.endpoint }, crypto.randomUUID(), 1500);
  } catch { /* The browser can still retire its subscription. */ }
  try { await subscription.unsubscribe(); }
  catch { /* Sign out even if the push service is offline. */ }
  disconnect();
  location.assign(destination);
});
ui.projects.addEventListener('change', () => {
  const s = session;
  if (!s) return;
  if (sharedHostedCatalog(s)) {
    s.projectCatalog = undefined;
    delete s.creationError;
    loadProjectModels(s);
    return;
  }
  cancelExecutionOwner(s);
  s.view = undefined;
  s.cursor = undefined;
  s.syncing = undefined;
  s.replayThrough = undefined;
  s.chatRows = [];
  s.projectCatalog = undefined;
  delete s.creationError;
  delete s.navigationError;
  options(ui.chats, [], 'chat_id');
  renderChatPicker(s);
  ui.message.value = '';
  ui.feedback.textContent = '';
  render(s);
  listChats(s, false).catch(error => report(s, error));
  loadProjectModels(s);
});

function chooseChat(s, chatId) {
  if (session !== s || !chatId) return;
  cancelExecutionOwner(s);
  ui.chats.value = chatId;
  openChat(s).then(() => {
    if (session === s && ui.chats.value === chatId) drawer.close();
  }).catch(error => report(s, error, chatId));
}

ui.chats.addEventListener('change', () => chooseChat(session, ui.chats.value));
for (const button of [ui.more, ui['more-saved-chats']]) {
  button.addEventListener('click', () => { const s = session; listChats(s, true).catch(error => report(s, error)); });
}

ui['new-chat'].addEventListener('toggle', () => {
  if (session && ui['new-chat'].open) loadProjectModels(session);
});
ui['new-chat-vendor'].addEventListener('change', () => {
  ui['new-chat-model'].value = '';
  ui['new-chat-effort'].value = '';
  controls();
});
ui['new-chat-model'].addEventListener('change', () => {
  ui['new-chat-effort'].value = '';
  controls();
});
ui['new-chat-form'].addEventListener('submit', async event => {
  event.preventDefault();
  const s = session;
  if (!s || ui['new-chat-form'].hidden || ui['start-chat'].disabled) return;
  const project_id = ui.projects.value;
  const vendor = ui['new-chat-vendor'].value;
  const model_id = ui['new-chat-model'].value;
  const effort = ui['new-chat-effort'].value || null;
  const key = JSON.stringify([project_id, vendor]);
  const requestId = s.createRequests.get(key) ?? crypto.randomUUID();
  s.createRequests.set(key, requestId);
  s.creatingChat = true;
  delete s.creationError;
  controls(s);
  try {
    const { chat_id } = await request(s, { type: 'create_chat', project_id, vendor }, requestId, 15000);
    if (session !== s || ui.projects.value !== project_id) return;
    await listChats(s, false, chat_id);
    s.createRequests.delete(key);
    if (session !== s || s.view?.chat.chat_id !== chat_id) return;
    ui['new-chat'].open = false;
    drawer.close();
    if (model_id) {
      try {
        await request(s, { type: 'change_model', chat_id, model: { model_id, effort } });
      } catch (error) {
        report(s, error, chat_id);
      }
    }
  } catch (error) {
    if (session === s) s.creationError = error.message;
  } finally {
    if (session === s) {
      s.creatingChat = false;
      controls(s);
    }
  }
});

function draftModel(s, model, effort = null) {
  s.view.modelDraft = { model_id: model, effort };
  delete s.view.modelFeedback;
  controls(s);
}

ui['model-vendor'].addEventListener('change', () => {
  const s = session;
  if (!canChangeModel(s)) return;
  const vendor = ui['model-vendor'].value;
  const { models } = s.modelCatalogs.get(s.view.chat.chat_id);
  draftModel(s, models.find(model => model.provider_label === vendor)?.model_id ?? '');
});
ui['model-choice'].addEventListener('change', () => {
  const s = session;
  if (canChangeModel(s)) draftModel(s, ui['model-choice'].value);
});
ui['model-effort'].addEventListener('change', () => {
  const s = session;
  if (canChangeModel(s)) draftModel(s, ui['model-choice'].value, ui['model-effort'].value || null);
});

async function checkModelConfirmation(s, chatId, change) {
  if (session !== s || s.modelChanges.get(chatId) !== change) return;
  if (canEdit(s) && s.view.chat.chat_id === chatId) {
    try { await openChat(s, true); }
    catch { /* Keep the last confirmed model when a fresh snapshot is unavailable. */ }
  }
  if (session !== s || s.modelChanges.get(chatId) !== change) return;
  clearModelChange(s, chatId);
  if (s.view?.chat.chat_id === chatId) s.view.modelFeedback = 'The backend did not confirm the model settings.';
  controls(s);
}

ui['model-form'].addEventListener('submit', async event => {
  event.preventDefault();
  const s = session;
  if (!canChangeModel(s)) return;
  const { chat, model, modelDraft } = s.view;
  if (!modelDraft || sameModel(modelDraft, model)) return;
  const chatId = chat.chat_id;
  const { models } = s.modelCatalogs.get(chatId);
  const choice = models.find(option => option.model_id === modelDraft.model_id);
  if (!choice || (modelDraft.effort !== null && !choice.efforts.includes(modelDraft.effort))) return;
  const change = { model: modelDraft };
  s.modelChanges.set(chatId, change);
  delete s.view.modelFeedback;
  controls(s);
  try {
    await request(s, { type: 'change_model', chat_id: chatId, model: change.model });
    if (session !== s || s.modelChanges.get(chatId) !== change) return;
    change.accepted = true;
    if (s.view?.chat.chat_id === chatId) confirmModelChange(s);
    if (s.modelChanges.get(chatId) === change) {
      change.timer = setTimeout(() => checkModelConfirmation(s, chatId, change), 1500);
    }
  } catch (error) {
    if (session !== s || s.modelChanges.get(chatId) !== change) return;
    clearModelChange(s, chatId);
    if (s.view?.chat.chat_id === chatId) s.view.modelFeedback = error.message;
  }
  controls(s);
});

ui.message.addEventListener('focus', () => {
  if (narrow.matches) ui['model-controls'].open = false;
});
ui.message.addEventListener('input', () => {
  const chatId = session?.view?.chat.chat_id;
  if (chatId) session.drafts.set(chatId, ui.message.value);
  controls();
});

const maxAttachmentBytes = 32 * 1024 * 1024;
const maxImageBytes = 10 * 1024 * 1024;
const attachmentChunkBytes = 24 * 1024;
let attachmentTarget;
const draftFiles = s => s?.files.get(s.view?.chat.chat_id);
const hasDraft = s => Boolean(ui.message.value.trim() || draftFiles(s)?.length);

function renderAttachments(s, canDraft, operation) {
  const button = ui['attach-file'];
  const chatId = s?.view?.chat.chat_id;
  button.hidden = !canDraft || !chatId.startsWith('native:') || !s.frontendIdentified;
  const files = draftFiles(s) ?? [];
  const locked = Boolean(operation || s?.preparingSkills || s?.skillReview);
  button.disabled = locked || files.length >= 8;
  const list = ui['attachment-list'];
  list.hidden = !files.length;
  if (list.renderedFiles === files && list.renderedDisabled === locked) return;
  list.renderedFiles = files;
  list.renderedDisabled = locked;
  list.replaceChildren(...files.map(file => {
    const row = document.createElement('li');
    const name = document.createElement('span');
    name.textContent = file.name;
    const remove = document.createElement('button');
    remove.type = 'button';
    remove.textContent = '×';
    remove.setAttribute('aria-label', `Remove ${file.name}`);
    remove.disabled = locked;
    remove.addEventListener('click', () => {
      if (session !== s || s.view?.chat.chat_id !== chatId) return;
      s.files.set(chatId, files.filter(other => other !== file));
      controls(s);
    });
    row.append(name, remove);
    return row;
  }));
}

ui['attach-file'].addEventListener('click', () => {
  if (!session?.view) return;
  attachmentTarget = { session, chatId: session.view.chat.chat_id };
  ui['attachment-picker'].click();
});

ui['attachment-picker'].addEventListener('change', event => {
  const selected = [...event.target.files];
  event.target.value = '';
  const target = attachmentTarget;
  attachmentTarget = undefined;
  if (!target || session !== target.session || session.view?.chat.chat_id !== target.chatId) return;
  const files = [...(draftFiles(session) ?? []), ...selected];
  if (files.length > 8 || files.reduce((total, file) => total + file.size, 0) > maxAttachmentBytes ||
      files.some(file => /\.(png|jpe?g|gif|webp)$/i.test(file.name) && file.size > maxImageBytes)) {
    ui.feedback.textContent = 'Choose up to eight files, 32 MiB total, with each image up to 10 MiB.';
    return;
  }
  session.files.set(target.chatId, files);
  ui.feedback.textContent = '';
  controls();
});

async function uploadDraftFiles(s, flow) {
  const assertCurrent = () => {
    if (!skillDraftCurrent(s, flow)) throw new Error('The draft or connection changed during upload. Send again to retry.');
  };
  await request(s, { type: 'begin_attachments', chat_id: flow.chatId });
  const ids = [];
  for (const file of flow.files) {
    const id = crypto.randomUUID();
    const windowBytes = 8 * attachmentChunkBytes;
    for (let start = 0; start < Math.max(1, file.size); start += windowBytes) {
      const batch = new Uint8Array(await file.slice(start, start + windowBytes).arrayBuffer());
      assertCurrent();
      const chunks = [];
      for (let offset = 0; offset < Math.max(1, batch.length); offset += attachmentChunkBytes) {
        const bytes = batch.subarray(offset, offset + attachmentChunkBytes);
        chunks.push(request(s, {
          type: 'upload_attachment', chat_id: flow.chatId, id, name: file.name, size: file.size,
          offset: start + offset, data: btoa(String.fromCharCode(...bytes)),
        }));
      }
      await Promise.all(chunks);
    }
    ids.push(id);
  }
  assertCurrent();
  return ids;
}

function hasExplicitSkill(text) {
  return text.split('$').slice(1).some(tail => {
    const name = tail.match(/^[A-Za-z0-9_:-]+/)?.[0];
    return name && name.length <= 100;
  });
}

function skillDraftCurrent(s, flow) {
  return session === s && s.socket === flow.socket && canEdit(s) &&
    s.view.chat.chat_id === flow.chatId && ui.message.value === flow.text &&
    draftFiles(s) === flow.files &&
    !s.view.nativeInteraction && (flow.kind === 'send'
      ? s.view.turn?.status !== 'running'
      : s.view.turn?.status === 'running' && s.view.turn.turn_id === flow.turn);
}

function clearSkillReview(s) {
  const review = s.skillReview;
  s.skillReview = undefined;
  if (review && s.socket === review.socket && s.socket.readyState === WebSocket.OPEN) {
    void request(s, { type: 'cancel_skill_review', chat_id: review.chatId, challenge: review.challenge }).catch(() => {});
  }
}

let renderedSkillReview;
function renderSkillReview(s) {
  const review = s?.skillReview;
  const section = ui['skill-review'];
  section.hidden = !review;
  if (review === renderedSkillReview) return;
  renderedSkillReview = review;
  const choices = ui['skill-review-choices'];
  choices.replaceChildren();
  if (!review) return;
  ui['submit-skill-review'].textContent = { send: 'Send', queue: 'Queue', steer: 'Steer' }[review.kind];
  for (const skill of review.skills) {
    const row = document.createElement('label');
    const name = document.createElement('strong');
    name.textContent = skill.name;
    const details = document.createElement('p');
    details.textContent = skill.connections.join('\n\n');
    const select = document.createElement('select');
    select.name = String(skill.id);
    select.required = true;
    select.setAttribute('aria-label', `Decision for ${skill.name}`);
    select.add(new Option('Choose how to continue', ''));
    select.add(new Option('Allow once', 'allow_once'));
    if (skill.can_remember) select.add(new Option('Remember this version', 'remember'));
    select.add(new Option('Skip', 'skip'));
    row.append(name, details, select);
    choices.append(row);
  }
}

async function sendDraft(s, flow, review, answers = []) {
  const { kind, text, chatId } = flow;
  const operation = { kind, beforeTurn: flow.turn };
  s.operations.set(chatId, operation);
  ui.feedback.textContent = '';
  controls(s);
  const command = review
    ? { type: 'submit_reviewed_skills', chat_id: chatId, text, challenge: review.challenge, answers }
    : { type: kind, chat_id: chatId, text };
  if (!review && kind === 'steer') command.turn_id = flow.turn;
  if (flow.attachments?.length) command.attachments = flow.attachments;
  try {
    if (review || kind === 'send') await requestAction(s, command, review?.socket ?? (flow.attachments?.length ? flow.socket : undefined));
    else await request(s, command);
    operation.accepted = true;
    if (s.drafts.get(chatId) === text) s.drafts.delete(chatId);
    if (s.files.get(chatId) === flow.files) s.files.delete(chatId);
    if (session === s && s.view?.chat.chat_id === chatId) {
      if (ui.message.value === text) ui.message.value = '';
      if (kind === 'send') clearObsoleteOperation(s);
      else ui.feedback.textContent = kind === 'queue' ? 'Message queued.' : 'Steer sent.';
    }
  } catch (error) {
    if (s.operations.get(chatId) === operation) report(s, error, chatId);
  } finally {
    if ((kind !== 'send' || !operation.accepted) && s.operations.get(chatId) === operation) s.operations.delete(chatId);
    if (session === s) controls(s);
  }
}

async function reviewOrSendDraft(kind) {
  const s = session;
  if (!canEdit(s) || s.skillReview || s.preparingSkills || !hasDraft(s)) return;
  const { chat, turn } = s.view;
  const chatId = chat.chat_id;
  if (kind === 'send') {
    if (turn?.status === 'running' || s.view.nativeInteraction || s.operations.has(chatId) || s.modelChanges.has(chatId)) return;
  } else if (!canFollowup(s)) return;
  const flow = { kind, chatId, text: ui.message.value, turn: turn?.turn_id, socket: s.socket, files: draftFiles(s) };
  const namespace = chatId.startsWith('native:') ? chatId.split(':')[2] : '';
  const needsReview = namespace === 'codex' && hasExplicitSkill(flow.text);
  if (!needsReview && !flow.files?.length) {
    await sendDraft(s, flow);
    return;
  }
  s.preparingSkills = flow;
  ui.feedback.textContent = flow.files?.length ? 'Uploading attachments…' : 'Checking the Mac’s Codex skills…';
  controls(s);
  try {
    if (flow.files?.length) flow.attachments = await uploadDraftFiles(s, flow);
    if (!needsReview) {
      await sendDraft(s, flow);
      return;
    }
    ui.feedback.textContent = 'Checking the Mac’s Codex skills…';
    const action = kind === 'send' ? { type: kind } : { type: kind, turn_id: flow.turn };
    const result = await request(s, { type: 'review_native_skills', chat_id: chatId, text: flow.text, action, attachments: flow.attachments }, undefined, 12000);
    if (s.preparingSkills !== flow || !skillDraftCurrent(s, flow)) return;
    if (result.type !== 'skill_review') throw new Error('The Mac could not verify the skill review.');
    const review = { ...flow, challenge: result.challenge, skills: result.skills };
    ui.feedback.textContent = '';
    if (review.skills.length) s.skillReview = review;
    else await sendDraft(s, flow, review);
  } catch (error) {
    report(s, error, chatId);
  } finally {
    if (s.preparingSkills === flow) s.preparingSkills = undefined;
    if (session === s) controls(s);
  }
}

ui.compose.addEventListener('submit', event => {
  event.preventDefault();
  void reviewOrSendDraft('send');
});
ui['queue-message'].addEventListener('click', () => reviewOrSendDraft('queue'));
ui['steer-turn'].addEventListener('click', () => reviewOrSendDraft('steer'));
ui['cancel-skill-review'].addEventListener('click', () => {
  if (!session?.skillReview) return;
  clearSkillReview(session);
  controls();
});
ui['skill-review-form'].addEventListener('submit', event => {
  event.preventDefault();
  const s = session;
  const review = s?.skillReview;
  if (!review || !skillDraftCurrent(s, review)) return;
  const answers = [...new FormData(event.currentTarget)]
    .map(([id, choice]) => ({ id: Number(id), choice }));
  s.skillReview = undefined;
  void sendDraft(s, review, review, answers);
});

ui.stop.addEventListener('click', async () => {
  const s = session;
  if (!canEdit(s)) return;
  const { chat, turn } = s.view;
  const chatId = chat.chat_id;
  if (turn?.status !== 'running' || s.stops.get(chatId) === turn.turn_id) return;
  s.stops.set(chatId, turn.turn_id);
  ui.feedback.textContent = '';
  controls(s);
  try {
    await requestAction(s, { type: 'stop', chat_id: chatId, turn_id: turn.turn_id });
  } catch (error) {
    if (s.stops.get(chatId) === turn.turn_id) {
      s.stops.delete(chatId);
      report(s, error, chatId);
    }
  }
  if (session === s) controls(s);
});

ui['pause-goal'].addEventListener('click', () => changeGoal('pause'));
ui['stop-goal'].addEventListener('click', () => changeGoal('stop'));
setInterval(() => {
  if (!document.hidden) {
    void readGoal(session);
    if (session && !session.restoring && !session.installationUnsupported) {
      void readInstallation(session, session.socket);
    }
  }
}, 4000);
document.addEventListener('visibilitychange', () => {
  if (!document.hidden) {
    session?.wakeLease?.();
    void readGoal(session);
  }
});
window.addEventListener('online', () => session?.wakeLease?.());

const automations = setupAutomations({
  request: command => session?.openPrivateSocket
    ? request(session, command) : Promise.reject(new Error('Pair with the Mac first.')),
  project: () => ui.projects.value,
  renderNativeFields, nativeDecision,
});

render();
updateKeyField();
if (ntkaPage && !privatePage) connect(backendAddress(location.origin), '');
if (!privatePage && 'serviceWorker' in navigator && window.isSecureContext) {
  workerRegistration = navigator.serviceWorker.register('/service-worker.js')
    .then(() => navigator.serviceWorker.ready, () => null);
}
