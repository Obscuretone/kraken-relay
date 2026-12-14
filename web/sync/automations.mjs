const field = name => document.getElementById(name);
const days = ['Daily', 'Sunday', 'Monday', 'Tuesday', 'Wednesday', 'Thursday', 'Friday', 'Saturday'];
const providerKey = choice => `${choice.provider}:${choice.model ?? ''}`;
const providerLabel = choice => [
  choice.provider === 'codex' ? 'Codex' : 'Claude Code', choice.model,
].filter(Boolean).join(' · ');
const phases = {
  starting: 'Starting', running: 'Running', needs_input: 'Needs input', cancelling: 'Stopping',
  completed: 'Completed', failed: 'Failed', cancelled: 'Cancelled', missed: 'Missed', unknown: 'Outcome unknown',
};
const active = run => ['starting', 'running', 'needs_input', 'cancelling'].includes(run?.phase);

function setOptions(control, choices, value = control.value) {
  if (control.options.length !== choices.length ||
      choices.some(([key, label], i) => control.options[i].value !== key || control.options[i].text !== label)) {
    control.replaceChildren(...choices.map(([key, label]) => new Option(label, key)));
  }
  if (choices.some(([key]) => key === value)) control.value = value;
}

function when(seconds, zone) {
  const date = new Date(seconds * 1000);
  try {
    return new Intl.DateTimeFormat(undefined, {
      timeZone: zone, month: 'short', day: 'numeric', hour: 'numeric', minute: '2-digit',
    }).format(date);
  } catch {
    return date.toLocaleString();
  }
}

export function setupAutomations({ request, project, renderNativeFields, nativeDecision }) {
  const ui = Object.fromEntries([
    'show-automations', 'automations', 'close-automations', 'automation-status', 'automation-host',
    'automation-project', 'automation-schedule', 'new-automation', 'automation-definition',
    'automation-timing', 'automation-providers', 'edit-automation', 'toggle-automation',
    'remove-automation', 'automation-form', 'automation-fields', 'automation-title',
    'automation-prompt', 'automation-time', 'automation-day', 'automation-zone',
    'automation-primary', 'automation-backup', 'save-automation', 'cancel-automation-edit',
    'automation-history', 'automation-run', 'automation-run-detail', 'stop-automation-run',
    'automation-input', 'automation-input-content', 'automation-input-actions',
  ].map(id => [id.replace(/^(?:automation-)/, ''), field(id)]));
  const dialog = ui.automations;
  if (!dialog) return { connection() {}, reset() {} };
  let online = false;
  let ready = false;
  let generation = 0;
  let reading = false;
  let currentRead = Promise.resolve();
  let writing = false;
  let recovering;
  let routes = [];
  let catalog;
  let selected = '';
  let definition;
  let draft;
  let input;
  let promptKey = '';
  const current = () => routes.find(route => route.host_id === ui.host.value && route.project_id === ui.project.value);
  const selectedRun = () => definition?.schedule.history.find(run => String(run.due) === ui.run.value);
  const message = text => { ui.status.textContent = text; };
  setOptions(ui.day, days.map((label, index) => [String(index), label]), '0');

  function clearInput() {
    input = undefined;
    promptKey = '';
    ui.input.hidden = true;
    ui['input-content'].replaceChildren();
    ui['input-actions'].replaceChildren();
  }

  function render() {
    const record = definition?.schedule;
    const canUse = online && ready && !writing && !recovering;
    const locked = writing || Boolean(recovering) || Boolean(draft);
    ui.host.disabled = ui.project.disabled = locked || routes.length === 0;
    ui.schedule.disabled = locked || !catalog?.schedules.length;
    ui['new-automation'].disabled = !canUse || Boolean(draft) || !catalog?.allowed_providers.length;
    ui.definition.hidden = !record;
    ui.history.hidden = !record;
    if (record) {
      ui.timing.textContent = record.enabled
        ? `Next ${when(record.next_due_utc, record.cadence.timezone)} · ${record.cadence.timezone}`
        : `Paused · ${record.cadence.timezone}`;
      ui.providers.textContent = record.providers.length ? record.providers.map(providerLabel).join(' → ') : 'Codex · pinned workspace';
      ui['toggle-automation'].textContent = record.enabled ? 'Pause' : 'Resume';
      ui['edit-automation'].disabled = ui['toggle-automation'].disabled = !canUse || Boolean(draft);
      ui['remove-automation'].disabled = !canUse || Boolean(draft) || record.history.some(active);
      setOptions(ui.run, record.history.length
        ? [...record.history].reverse().map(run => [String(run.due), `${when(run.due, record.cadence.timezone)} · ${phases[run.phase]}`])
        : [['', 'No runs yet']]);
    }
    const run = selectedRun();
    ui['run-detail'].textContent = [run?.detail, ...(run?.provider_history ?? []).map(
      decision => `${providerLabel(decision.choice)} · ${decision.reason}`,
    )].filter(Boolean).join(' ');
    ui['stop-automation-run'].hidden = !active(run);
    ui['stop-automation-run'].disabled = !canUse || run?.phase === 'cancelling';
    ui.form.hidden = !draft;
    ui.fields.disabled = writing || Boolean(recovering);
    ui['save-automation'].disabled = !(online && ready && !writing);
    ui['save-automation'].textContent = recovering ? 'Retry save' : 'Save';
    ui['cancel-automation-edit'].disabled = writing || Boolean(recovering);
    for (const button of ui['input-actions'].querySelectorAll('button')) button.disabled = !canUse;
  }

  async function host(command, route = current()) {
    if (!online || !route) throw new Error('Machine unavailable.');
    const reply = await request({ type: 'automation', host_id: route.host_id, project_id: route.project_id, command });
    if (reply.type !== 'automation') throw new Error('Machine unavailable.');
    return reply.result;
  }

  function populateProjects(preferred) {
    const choices = routes.filter(route => route.host_id === ui.host.value);
    setOptions(ui.project, choices.map(route => [route.project_id, route.project_name]), preferred);
  }

  async function discover(token) {
    const reply = await request({ type: 'list_automation_hosts' });
    if (token !== generation || reply.type !== 'automation_hosts') return;
    routes = reply.routes;
    const hosts = new Map(routes.map(route => [route.host_id, route.host_name]));
    const preferred = routes.find(route => route.project_id === project());
    setOptions(ui.host, [...hosts], hosts.has(ui.host.value) ? ui.host.value : preferred?.host_id);
    populateProjects(ui.project.value || preferred?.project_id);
  }

  async function readInput(token) {
    const run = selectedRun();
    if (run?.phase !== 'needs_input' || !online || !ready) {
      clearInput();
      return;
    }
    const id = selected;
    const result = await host({ type: 'inspect_run', schedule: id, due: run.due });
    if (token !== generation || selected !== id || selectedRun()?.due !== run.due) return;
    const interaction = result.view?.interaction;
    const key = interaction ? `${id}:${run.due}:${interaction.request}` : '';
    if (key === promptKey) return;
    clearInput();
    if (!key) return;
    input = { id, due: run.due, interaction };
    promptKey = key;
    ui.input.hidden = false;
    renderNativeFields(interaction, ui['input-content'], ui['input-actions'], 'automation-question');
  }

  async function refresh({ discoverHosts = false, status, rebaseDraft = false } = {}) {
    if (!dialog.open || !online || reading || writing) return;
    reading = true;
    let finishRead;
    currentRead = new Promise(resolve => { finishRead = resolve; });
    const token = generation;
    try {
      if (discoverHosts || !routes.length) await discover(token);
      if (token !== generation) return;
      const route = current();
      if (!route) {
        ready = false;
        message('No machines are configured for this paired Mac.');
        return;
      }
      const response = await host({ type: 'list' }, route);
      if (token !== generation) return;
      if (response.type !== 'listed') throw new Error('Machine unavailable.');
      catalog = response;
      const ids = catalog.schedules.map(row => [row.id, row.title]);
      if (!ids.some(([id]) => id === selected) && !draft) selected = ids[0]?.[0] ?? '';
      if (selected && ids.some(([id]) => id === selected)) {
        const result = await host({ type: 'read', schedule: selected }, route);
        if (token !== generation) return;
        if (result.type === 'definition') definition = result;
        else if (result.code === 'not_found') definition = undefined;
        else throw new Error('Machine unavailable.');
      } else definition = undefined;
      if (rebaseDraft && draft) {
        if (!draft.schedule) draft.revision = catalog.revision;
        else if (definition?.schedule.id === draft.schedule) draft.revision = definition.schedule.revision;
      }
      setOptions(ui.schedule, ids.length ? ids : [['', 'No automations']], selected);
      ready = true;
      if (draft) refreshProviders();
      render();
      await readInput(token);
      if (token !== generation) return;
      if (status !== undefined) message(status);
      else if (!draft && !recovering || ui.status.textContent === 'Machine unavailable. Draft kept.') {
        message(catalog.schedules.length ? '' : 'No automations for this project.');
      }
    } catch {
      if (token !== generation) return;
      ready = false;
      clearInput();
      message(draft ? 'Machine unavailable. Draft kept.' : 'Machine unavailable.');
    } finally {
      reading = false;
      finishRead();
      render();
      if (token !== generation && online && dialog.open) queueMicrotask(() => refresh());
    }
  }

  function refreshProviders(primary = ui.primary.value, backup = ui.backup.value) {
    const providers = catalog?.allowed_providers ?? [];
    const available = providers.map(choice => [providerKey(choice), providerLabel(choice)]);
    if (draft?.legacy) available.unshift(['legacy', 'Codex · pinned workspace']);
    if (primary && !available.some(([key]) => key === primary)) available.unshift([primary, 'Previously selected · unavailable']);
    setOptions(ui.primary, available.length ? available : [['', 'No authorized providers']], primary);
    const selected = providers.find(choice => providerKey(choice) === ui.primary.value);
    const fallback = selected ? providers.filter(choice => choice.provider !== selected.provider)
      .map(choice => [providerKey(choice), providerLabel(choice)]) : [];
    const choices = [['', 'None'], ...fallback];
    if (backup && !choices.some(([key]) => key === backup)) choices.push([backup, 'Previously selected · unavailable']);
    setOptions(ui.backup, choices, backup);
  }

  function edit(existing) {
    if (!ready || !online || writing || recovering) return;
    const record = existing ? definition?.schedule : undefined;
    draft = { schedule: record?.id, revision: record?.revision ?? catalog.revision, legacy: record?.providers.length === 0 };
    ui.title.value = record?.title ?? '';
    ui.prompt.value = existing ? definition.prompt : '';
    const cadence = record?.cadence;
    ui.time.value = cadence ? [cadence.hour, cadence.minute].map(n => String(n).padStart(2, '0')).join(':') : '09:00';
    ui.day.value = String(cadence?.weekday ?? 0);
    ui.zone.value = cadence?.timezone ?? Intl.DateTimeFormat().resolvedOptions().timeZone ?? 'UTC';
    refreshProviders(record?.providers[0] ? providerKey(record.providers[0]) : draft.legacy ? 'legacy' : '', record?.providers[1] ? providerKey(record.providers[1]) : '');
    render();
    ui.title.focus();
  }

  const denied = {
    wrong_provider: 'That provider is unavailable or is not authorized for this project.',
    wrong_workspace: 'This project is unavailable.',
    wrong_host: 'This machine is unavailable.',
    invalid_request: 'Check the schedule fields and provider choices.',
    busy: 'The selected run or machine is busy. Refresh and try again.',
    not_found: 'This automation was removed.',
  };

  async function mutate(operation) {
    if (writing || !online) return;
    writing = true;
    recovering = operation;
    render();
    let notice;
    let conflict = false;
    const token = ++generation;
    try {
      const result = await host(operation.command, operation.route);
      if (token !== generation) return;
      if (result.type === 'changed') {
        ready = false;
        recovering = undefined;
        selected = result.receipt.removed ? '' : result.receipt.schedule;
        draft = undefined;
        notice = result.receipt.removed ? 'Automation removed.' : 'Saved on the machine.';
      } else if (result.type === 'conflict') {
        ready = false;
        recovering = undefined;
        conflict = Boolean(draft);
        notice = draft ? 'Another viewer changed this automation. Draft kept. Review it and save again.'
          : 'Another viewer changed this automation. Reloaded the current version.';
      } else if (result.code !== 'unavailable') {
        recovering = undefined;
        notice = denied[result.code] ?? 'The machine refused this change.';
      } else {
        throw new Error('Outcome unconfirmed');
      }
    } catch {
      if (token !== generation) return;
      recovering = operation;
      notice = 'Waiting for the machine to confirm the change.';
    } finally {
      writing = false;
      if (token === generation) render();
    }
    if (token !== generation) return;
    if (!recovering) {
      await currentRead;
      if (token !== generation) return;
      await refresh({ status: notice, rebaseDraft: conflict });
    } else message(notice);
  }

  function submitChange(change) {
    if (!ready || recovering) return;
    return mutate({
      route: current(),
      command: { type: 'change', mutation_id: crypto.randomUUID(), change },
    });
  }

  async function runCommand(command) {
    if (!online || !ready || writing || recovering) return;
    writing = true;
    render();
    const token = ++generation;
    let status;
    try {
      const result = await host(command);
      status = result.type === 'denied' ? denied[result.code] ?? 'Machine unavailable.'
        : result.type === 'stop_accepted' ? 'Stop requested.' : 'Response sent.';
    } catch { status = 'Machine unavailable. Check the run before retrying.'; }
    finally { writing = false; render(); }
    await currentRead;
    if (token === generation) await refresh({ status });
  }

  function changeScope() {
    generation += 1;
    catalog = definition = undefined;
    selected = '';
    ready = false;
    clearInput();
    render();
    void refresh();
  }

  ui['show-automations'].addEventListener('click', () => {
    field('navigation-drawer')?.close();
    dialog.showModal();
    render();
    if (online) void refresh({ discoverHosts: true });
    else message('Machine unavailable.');
  });
  ui['close-automations'].addEventListener('click', () => dialog.close());
  ui.host.addEventListener('change', () => { populateProjects(project()); changeScope(); });
  ui.project.addEventListener('change', changeScope);
  ui.schedule.addEventListener('change', () => {
    generation += 1;
    selected = ui.schedule.value;
    definition = undefined;
    clearInput();
    render();
    void refresh();
  });
  ui.run.addEventListener('change', () => { clearInput(); render(); void refresh(); });
  ui['new-automation'].addEventListener('click', () => edit(false));
  ui['edit-automation'].addEventListener('click', () => edit(true));
  ui.primary.addEventListener('change', () => refreshProviders(ui.primary.value, ''));
  ui['cancel-automation-edit'].addEventListener('click', () => { draft = undefined; message(''); render(); });
  ui.form.addEventListener('submit', event => {
    event.preventDefault();
    if (recovering) { void mutate(recovering); return; }
    if (!draft || !ready || writing) return;
    const resolve = key => catalog.allowed_providers.find(choice => providerKey(choice) === key);
    const primary = resolve(ui.primary.value);
    const backup = resolve(ui.backup.value);
    const legacy = draft.legacy && ui.primary.value === 'legacy';
    if ((!primary && !legacy) || ui.backup.value && (!backup || primary?.provider === backup.provider)) {
      message('Choose authorized providers for this project.');
      return;
    }
    const [hour, minute] = ui.time.value.split(':').map(Number);
    const spec = { title: ui.title.value.trim(), prompt: ui.prompt.value,
      cadence: { hour, minute, timezone: ui.zone.value.trim(), weekday: Number(ui.day.value) || null } };
    const providers = [primary, backup].filter(Boolean);
    void submitChange({ type: draft.schedule ? 'revise' : 'create', revision: draft.revision,
      ...(draft.schedule ? { schedule: draft.schedule } : {}), spec, providers });
  });
  ui['toggle-automation'].addEventListener('click', () => {
    const row = definition?.schedule;
    if (row) void submitChange({ type: 'set_enabled', schedule: row.id, revision: row.revision, enabled: !row.enabled });
  });
  ui['remove-automation'].addEventListener('click', () => {
    const row = definition?.schedule;
    if (row && confirm(`Remove “${row.title}” and its run list?`)) {
      void submitChange({ type: 'remove', schedule: row.id, revision: row.revision });
    }
  });
  ui['stop-automation-run'].addEventListener('click', () => {
    const run = selectedRun();
    if (active(run)) void runCommand({ type: 'stop', schedule: selected, due: run.due });
  });
  ui.input.addEventListener('submit', event => {
    event.preventDefault();
    if (!input || !online || !ready || writing) return;
    const decision = nativeDecision(input.interaction, event.submitter?.value, 'automation-question');
    if (decision) void runCommand({ type: 'resolve_run', schedule: input.id, due: input.due, request: input.interaction.request, decision });
  });
  setInterval(() => {
    if (document.hidden || !dialog.open || !online) return;
    if (recovering) void mutate(recovering);
    else void refresh();
  }, 4000);
  addEventListener('pagehide', clearInput);
  render();

  return {
    connection(connected, paired) {
      online = connected && paired;
      ui['show-automations'].hidden = !paired;
      if (!dialog.open) return;
      if (online) {
        if (recovering) void mutate(recovering);
        else void refresh({ discoverHosts: true });
      } else {
        generation += 1;
        ready = false;
        clearInput();
        message(draft ? 'Machine unavailable. Draft kept.' : 'Machine unavailable.');
        render();
      }
    },
    reset() {
      generation += 1;
      online = ready = false;
      ui['show-automations'].hidden = true;
      dialog.close();
      routes = [];
      catalog = definition = draft = recovering = undefined;
      selected = '';
      clearInput();
      ui.form.reset();
      ui.timing.textContent = ui.providers.textContent = ui['run-detail'].textContent = '';
      message('');
      for (const control of [ui.host, ui.project, ui.schedule, ui.run]) control.replaceChildren();
    },
  };
}
