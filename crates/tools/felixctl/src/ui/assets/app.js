// Felix Mission Control: zero-dependency, CSP-strict, XSS-safe console client.
// Every string from the server or broker is rendered through textContent only.

const state = {
  session: null,
  namespace: 'default',
  overview: null,
  page: 'overview',
  treeBy: 'kind',
  search: '',
  selectedNode: null,
  selectedStream: null,
  streamTab: 'tail',
  selectedCache: null,
  cacheTab: 'keys',
  shardsTab: 'assignments',
  selectedShardInspect: null,
  subsPages: null,
  subsDroppingOnly: false,
  audit: null,
  activity: [],
  // Live tail state
  tailSource: null,
  tailRecords: [],
  tailSelected: null,
  tailStatus: 'stopped',
  tailShard: '',
  tailFrom: 'earliest',
  // Stream history state
  historyShard: 0,
  historyFrom: 0,
  historyPage: null,
  // Cache key / watch / counter state
  cacheReadKey: '',
  cacheReadResult: null,
  watchSource: null,
  watchEvents: [],
  watchStatus: 'stopped',
  watchMode: 'prefix',
  watchFilter: '',
  watchRetained: true,
  counterKey: '',
  counterValue: null,
  // Consumer group state
  groupStream: '',
  groupName: 'workers',
  groupData: null,
  groupInspectedRecord: null,
  // Operator state (placement, moves, drain, RBAC, disclosures)
  placement: null,
  placementNotice: null,
  moveForm: null,
  drainConfirmNode: null,
  drainNotice: null,
  rbac: null,
  featuresExpanded: false,
  // Auto-refresh timer
  lastUpdated: null,
  pollTimer: null,
};

const $ = (id) => document.getElementById(id);

function el(tag, props = {}, children = []) {
  const node = document.createElement(tag);
  for (const [k, v] of Object.entries(props)) {
    if (v === undefined || v === null || v === false) continue;
    if (k === 'class') node.className = v;
    else if (k === 'text') node.textContent = String(v);
    else if (k.startsWith('on') && typeof v === 'function') {
      node.addEventListener(k.slice(2).toLowerCase(), v);
    } else if (k === 'dataset' && typeof v === 'object') {
      for (const [dk, dv] of Object.entries(v)) node.dataset[dk] = String(dv);
    } else if (k === 'value') {
      node.value = String(v);
    } else if (k === 'checked') {
      node.checked = Boolean(v);
    } else if (k === 'disabled') {
      node.disabled = Boolean(v);
    } else {
      node.setAttribute(k, v === true ? '' : String(v));
    }
  }
  const list = Array.isArray(children) ? children : [children];
  for (const child of list) {
    if (child === undefined || child === null || child === false) continue;
    node.appendChild(typeof child === 'string' || typeof child === 'number'
      ? document.createTextNode(String(child))
      : child);
  }
  return node;
}

function clear(node) {
  while (node.firstChild) node.removeChild(node.firstChild);
}

async function apiGet(path) {
  const res = await fetch(path, { headers: { Accept: 'application/json' } });
  const data = await res.json().catch(() => ({ error: `HTTP ${res.status}` }));
  if (!res.ok) throw new Error(data.error || `HTTP ${res.status}`);
  return data;
}

async function apiMutate(method, path, body) {
  const headers = { 'X-Felix-UI': '1', Accept: 'application/json' };
  const opts = { method, headers };
  if (body !== undefined) {
    headers['Content-Type'] = 'application/json';
    opts.body = JSON.stringify(body);
  }
  const res = await fetch(path, opts);
  const data = await res.json().catch(() => ({ error: `HTTP ${res.status}` }));
  refreshActivity().catch(() => {});
  if (!res.ok) throw new Error(data.error || `HTTP ${res.status}`);
  return data;
}

function fmtTime(ms) {
  if (!ms) return '-';
  const d = new Date(ms);
  return d.toISOString().replace('T', ' ').slice(11, 23);
}

function fmtIso(ms) {
  if (!ms) return '-';
  return new Date(ms).toISOString().replace('T', ' ').replace('Z', ' UTC');
}

function fmtPayload(rec) {
  if (rec.payload_utf8 !== undefined && rec.payload_utf8 !== null) return rec.payload_utf8;
  if (rec.value_utf8 !== undefined && rec.value_utf8 !== null) return rec.value_utf8;
  const b64 = rec.payload_b64 || rec.value_b64 || '';
  return b64 ? `base64:${b64}` : '';
}

function prettyPayload(text) {
  if (!text) return '';
  const trimmed = text.trim();
  if ((trimmed.startsWith('{') && trimmed.endsWith('}')) || (trimmed.startsWith('[') && trimmed.endsWith(']'))) {
    try {
      return JSON.stringify(JSON.parse(trimmed), null, 2);
    } catch {
      return text;
    }
  }
  return text;
}

function nodeHealth(node) {
  const lifecycle = String(node?.node?.status?.lifecycle || 'unknown').toLowerCase();
  const eligible = node?.placement?.eligible;
  if (lifecycle === 'live' || lifecycle === 'ready' || lifecycle === 'active') {
    return eligible === false
      ? { tone: 'warn', word: 'ineligible' }
      : { tone: 'ok', word: lifecycle };
  }
  if (lifecycle === 'draining') return { tone: 'warn', word: 'draining' };
  if (lifecycle === 'dead' || lifecycle === 'down' || lifecycle === 'left' || lifecycle === 'expired') {
    return { tone: 'bad', word: lifecycle };
  }
  return { tone: 'dim', word: lifecycle };
}

function shardHealth(shard) {
  const st = String(shard?.state || 'active').toLowerCase();
  if (st === 'active' || st === 'serving') return { tone: 'ok', word: st };
  if (st === 'assigning' && shard?.leader) return { tone: 'ok', word: 'assigned' };
  if (st === 'assigning' || st === 'draining' || st === 'moving' || st === 'staged') {
    return { tone: 'warn', word: st };
  }
  return { tone: 'bad', word: st };
}

function stateDotWord(tone, word) {
  return el('span', { class: 'state-cell' }, [
    el('span', { class: `t-dot ${tone}` }),
    el('span', { class: tone === 'bad' ? 'bad' : tone === 'warn' ? 'warn' : '' , text: word }),
  ]);
}

function chip(text, tone = '') {
  return el('span', { class: `chip ${tone}`.trim(), text });
}

function copyCliButton(command, label = 'Copy CLI') {
  const btn = el('button', {
    type: 'button',
    class: 'btn sm',
    text: label,
    title: command,
    onClick: async () => {
      try {
        if (navigator.clipboard && navigator.clipboard.writeText) {
          await navigator.clipboard.writeText(command);
        } else {
          const ta = document.createElement('textarea');
          ta.value = command;
          ta.setAttribute('readonly', '');
          ta.className = 'sr';
          document.body.appendChild(ta);
          ta.select();
          document.execCommand('copy');
          ta.remove();
        }
        btn.textContent = 'Copied';
        btn.classList.add('on');
        window.setTimeout(() => {
          btn.textContent = label;
          btn.classList.remove('on');
        }, 1600);
      } catch {
        btn.textContent = 'Copy failed';
        window.setTimeout(() => {
          btn.textContent = label;
        }, 1600);
      }
    },
  });
  return btn;
}

function leaderBalanceMeter(ledCount, totalShards, nodeCount) {
  const max = Math.max(totalShards, 1);
  const ratio = totalShards ? ledCount / totalShards : 0;
  const skewed = nodeCount > 1 && totalShards >= nodeCount && ratio > 0.6;
  const empty = nodeCount > 1 && totalShards >= nodeCount && ledCount === 0;
  const tone = skewed ? 'bad' : empty ? 'warn' : '';
  return el('span', { class: 'meter-cell', title: `${ledCount} of ${totalShards} shards led` }, [
    el('progress', {
      class: `bar-meter ${tone}`.trim(),
      value: String(ledCount),
      max: String(max),
    }),
    el('span', { class: 'mono xs', text: `${ledCount}/${totalShards}` }),
  ]);
}

function closeLiveStreams() {
  stopTail(false);
  stopWatch(false);
}

function stopTail(rerender = true) {
  if (state.tailSource) {
    state.tailSource.close();
    state.tailSource = null;
  }
  state.tailStatus = 'stopped';
  if (rerender && state.page === 'streams' && state.selectedStream && state.streamTab === 'tail') {
    renderPage();
  }
}

function stopWatch(rerender = true) {
  if (state.watchSource) {
    state.watchSource.close();
    state.watchSource = null;
  }
  state.watchStatus = 'stopped';
  if (rerender && state.page === 'caches' && state.selectedCache && state.cacheTab === 'watch') {
    renderPage();
  }
}

function navigate(page, opts = {}) {
  const leavingStream = page !== 'streams' || opts.stream !== state.selectedStream || (opts.tab && opts.tab !== 'tail');
  const leavingCache = page !== 'caches' || opts.cache !== state.selectedCache || (opts.tab && opts.tab !== 'watch');
  if (leavingStream) stopTail(false);
  if (leavingCache) stopWatch(false);

  state.page = page;
  if ('node' in opts) {
    if (opts.node !== state.selectedNode) {
      state.drainConfirmNode = null;
      state.drainNotice = null;
    }
    state.selectedNode = opts.node;
  }
  if ('stream' in opts) {
    if (opts.stream !== state.selectedStream) {
      state.tailRecords = [];
      state.tailSelected = null;
      state.historyPage = null;
      state.historyFrom = 0;
      state.historyShard = 0;
      state.selectedShardInspect = null;
    }
    state.selectedStream = opts.stream;
  }
  if ('cache' in opts) {
    if (opts.cache !== state.selectedCache) {
      state.cacheReadResult = null;
      state.watchEvents = [];
      state.counterValue = null;
      state.selectedShardInspect = null;
    }
    state.selectedCache = opts.cache;
  }
  if (opts.tab) {
    if (page === 'streams') state.streamTab = opts.tab;
    if (page === 'caches') state.cacheTab = opts.tab;
    if (page === 'shards') state.shardsTab = opts.tab;
  }

  $('console').dataset.tree = 'closed';
  updateNavSelection();
  renderTree();
  renderPage();

  if (page === 'audit') loadAudit();
  if (page === 'access') loadRbac();
  if (page === 'shards' && state.shardsTab === 'subscriptions') loadSubs();
  if (page === 'shards' && state.shardsTab === 'placement') loadPlacement();
  if (page === 'streams' && state.selectedStream && state.streamTab === 'shards') {
    loadInspectTarget('stream', state.selectedStream);
  }
  if (page === 'caches' && state.selectedCache && state.cacheTab === 'shards') {
    loadInspectTarget('cache', state.selectedCache);
  }
}

function updateNavSelection() {
  for (const btn of document.querySelectorAll('.nav-btn')) {
    btn.classList.toggle('on', btn.dataset.page === state.page);
  }
}

function computeAttention() {
  const ov = state.overview;
  if (!ov) return [];
  const items = [];
  for (const n of ov.nodes || []) {
    const h = nodeHealth(n);
    if (h.tone === 'bad' || h.tone === 'warn') {
      items.push({
        tone: h.tone,
        kind: 'node',
        name: n.node?.node_id || 'unknown',
        summary: `Broker ${n.node?.node_id} is ${h.word}`,
        action: () => navigate('nodes', { node: n.node?.node_id }),
      });
    }
  }
  const under = ov.replication?.under_replicated || ov.replication?.shards || [];
  if (Array.isArray(under)) {
    for (const u of under) {
      items.push({
        tone: 'warn',
        kind: 'shard',
        name: `${u.namespace || ''}/${u.stream || u.name || ''}#${u.shard ?? 0}`,
        summary: `Shard ${u.stream || u.name}#${u.shard ?? 0} is short of its replication factor`,
        action: () => navigate('shards', { tab: 'assignments' }),
      });
    }
  }
  for (const [source, msg] of Object.entries(ov.errors || {})) {
    items.push({
      tone: 'warn',
      kind: source,
      name: source,
      summary: `${source}: ${msg}`,
      action: null,
    });
  }
  return items;
}

function updateTopBar() {
  const s = state.session;
  if (s) {
    $('tenant-chip').textContent = s.tenant ? `tenant: ${s.tenant}` : 'no tenant';
    const sel = $('ns-select');
    const prev = state.namespace;
    clear(sel);
    for (const ns of s.namespaces || [state.namespace]) {
      sel.appendChild(el('option', { value: ns, text: `ns: ${ns}` }));
    }
    sel.value = prev;
  }

  const ov = state.overview;
  $('nav-nodes-count').textContent = String(ov?.nodes?.length || 0);
  $('nav-shards-count').textContent = String(ov?.shards?.length || 0);
  $('nav-streams-count').textContent = String(ov?.streams?.length || 0);
  $('nav-caches-count').textContent = String(ov?.caches?.length || 0);

  const attention = computeAttention();
  const badCount = attention.filter((a) => a.tone === 'bad' || a.tone === 'warn').length;
  const needs = $('needs-chip');
  if (badCount > 0) {
    needs.classList.remove('hidden');
    needs.textContent = `${badCount} attention`;
  } else {
    needs.classList.add('hidden');
  }

  const dot = $('live-dot');
  const hasBrokerErr = Boolean(ov?.errors?.broker || ov?.errors?.controlplane);
  dot.className = `live-dot ${hasBrokerErr ? 'warn' : ''}`.trim();
  $('live-time').textContent = state.lastUpdated ? fmtTime(state.lastUpdated).slice(0, 8) : '--:--:--';
}

function matchesSearch(text, kind) {
  const q = state.search.trim().toLowerCase();
  if (!q) return true;
  const parts = q.split(/\s+/);
  const hay = String(text || '').toLowerCase();
  for (const part of parts) {
    if (part.startsWith('type:')) {
      const wanted = part.slice(5);
      if (wanted && kind !== wanted && !kind.startsWith(wanted)) return false;
    } else if (!hay.includes(part)) {
      return false;
    }
  }
  return true;
}

function renderTree() {
  const host = $('resource-tree');
  clear(host);
  const ov = state.overview;
  if (!ov) {
    host.appendChild(el('p', { class: 't-note', text: 'Loading cluster resources...' }));
    return;
  }

  const list = el('ul', { class: 'tree-list' });
  const nodes = ov.nodes || [];
  const streams = ov.streams || [];
  const caches = ov.caches || [];
  const shards = ov.shards || [];

  const addSection = (title, rows) => {
    if (!rows.length) return;
    list.appendChild(el('li', { class: 't-h', text: title }));
    for (const r of rows) {
      const active =
        (r.kind === 'node' && state.page === 'nodes' && state.selectedNode === r.id) ||
        (r.kind === 'stream' && state.page === 'streams' && state.selectedStream === r.id) ||
        (r.kind === 'cache' && state.page === 'caches' && state.selectedCache === r.id);
      list.appendChild(
        el('li', {}, [
          el('button', {
            type: 'button',
            class: `t-row ${active ? 'active' : ''}`.trim(),
            onClick: r.onClick,
          }, [
            el('span', { class: `t-dot ${r.tone}` }),
            el('span', { class: 't-name mono', text: r.label }),
            el('span', { class: `t-word ${r.tone === 'ok' ? '' : r.tone}`.trim(), text: r.word }),
          ]),
        ]),
      );
    }
  };

  if (state.treeBy === 'kind') {
    addSection(
      'Brokers',
      nodes
        .filter((n) => matchesSearch(`${n.node?.node_id} ${n.node?.spec?.region || ''} ${n.node?.status?.lifecycle || ''}`, 'node'))
        .map((n) => {
          const id = n.node?.node_id || 'unknown';
          const h = nodeHealth(n);
          return {
            kind: 'node',
            id,
            label: id,
            tone: h.tone,
            word: h.word,
            onClick: () => navigate('nodes', { node: id }),
          };
        }),
    );
    addSection(
      `Streams (${state.namespace})`,
      streams
        .filter((s) => matchesSearch(`${s.stream} ${s.consistency || ''}`, 'stream'))
        .map((s) => ({
          kind: 'stream',
          id: s.stream,
          label: s.stream,
          tone: s.durable ? 'ok' : 'dim',
          word: `${s.shards}sh`,
          onClick: () => navigate('streams', { stream: s.stream, tab: 'tail' }),
        })),
    );
    addSection(
      `Caches (${state.namespace})`,
      caches
        .filter((c) => matchesSearch(`${c.cache} ${c.consistency || ''}`, 'cache'))
        .map((c) => ({
          kind: 'cache',
          id: c.cache,
          label: c.cache,
          tone: 'ok',
          word: `${c.shards}sh`,
          onClick: () => navigate('caches', { cache: c.cache, tab: 'keys' }),
        })),
    );
  } else if (state.treeBy === 'broker') {
    for (const n of nodes) {
      const id = n.node?.node_id || 'unknown';
      const led = shards.filter((sh) => sh.leader === id);
      const rows = led
        .filter((sh) => matchesSearch(`${sh.stream} ${id} ${sh.kind}`, sh.kind))
        .slice(0, 50)
        .map((sh) => {
          const h = shardHealth(sh);
          const isCache = String(sh.kind).toLowerCase() === 'cache';
          return {
            kind: isCache ? 'cache' : 'stream',
            id: sh.stream,
            label: `${sh.stream}#${sh.shard}`,
            tone: h.tone,
            word: isCache ? 'cache' : 'stream',
            onClick: () =>
              isCache
                ? navigate('caches', { cache: sh.stream, tab: 'shards' })
                : navigate('streams', { stream: sh.stream, tab: 'shards' }),
          };
        });
      addSection(`${id} (${led.length} led)`, rows);
    }
  } else {
    // By state: needs attention first, then healthy
    const attention = [];
    const healthy = [];
    for (const n of nodes) {
      const id = n.node?.node_id || 'unknown';
      const h = nodeHealth(n);
      const row = {
        kind: 'node',
        id,
        label: id,
        tone: h.tone,
        word: h.word,
        onClick: () => navigate('nodes', { node: id }),
      };
      (h.tone === 'ok' ? healthy : attention).push(row);
    }
    for (const s of streams) {
      healthy.push({
        kind: 'stream',
        id: s.stream,
        label: s.stream,
        tone: s.durable ? 'ok' : 'dim',
        word: s.durable ? 'durable' : 'memory',
        onClick: () => navigate('streams', { stream: s.stream, tab: 'tail' }),
      });
    }
    for (const c of caches) {
      healthy.push({
        kind: 'cache',
        id: c.cache,
        label: c.cache,
        tone: 'ok',
        word: 'cache',
        onClick: () => navigate('caches', { cache: c.cache, tab: 'keys' }),
      });
    }
    addSection('Needs attention', attention);
    addSection('Healthy', healthy.filter((r) => matchesSearch(r.label, r.kind)));
  }

  if (!list.childElementCount) {
    host.appendChild(el('p', { class: 't-note', text: 'No matching resources.' }));
  } else {
    host.appendChild(list);
  }
}

function renderPage() {
  const main = $('main');
  clear(main);
  switch (state.page) {
    case 'overview':
      renderOverview(main);
      break;
    case 'nodes':
      renderNodes(main);
      break;
    case 'shards':
      renderShards(main);
      break;
    case 'streams':
      renderStreams(main);
      break;
    case 'caches':
      renderCaches(main);
      break;
    case 'queues':
      renderQueues(main);
      break;
    case 'access':
      renderAccess(main);
      break;
    case 'audit':
      renderAudit(main);
      break;
    default:
      renderOverview(main);
  }
}

function pageHeader(crumbs, title, lede, actions = []) {
  const crumbNodes = [];
  crumbs.forEach((c, idx) => {
    if (idx > 0) crumbNodes.push(el('span', { text: '/' }));
    if (c.onClick) {
      crumbNodes.push(el('button', { type: 'button', class: 'crumb-link', text: c.label, onClick: c.onClick }));
    } else {
      crumbNodes.push(el('span', { text: c.label }));
    }
  });
  return el('header', { class: 'page-head' }, [
    el('div', {}, [
      el('div', { class: 'crumbs' }, crumbNodes),
      el('h1', { class: 'page-title', text: title }),
      lede ? el('p', { class: 'page-lede', text: lede }) : null,
    ]),
    actions.length ? el('div', { class: 'actions' }, actions) : null,
  ]);
}

function renderOverview(main) {
  const ov = state.overview;
  const nodes = ov?.nodes || [];
  const shards = ov?.shards || [];
  const streams = ov?.streams || [];
  const caches = ov?.caches || [];
  const moves = ov?.moves || [];
  const readyNodes = nodes.filter((n) => nodeHealth(n).tone === 'ok').length;
  const activeShards = shards.filter((s) => shardHealth(s).tone === 'ok').length;
  const attention = computeAttention();

  main.appendChild(
    pageHeader(
      [{ label: state.session?.context || 'felix' }, { label: 'Overview' }],
      'Cluster overview',
      'One replicated log serving streams, caches and queues under a single placement and access model.',
      [
        copyCliButton('felixctl node ls && felixctl shard ls'),
        el('button', { type: 'button', class: 'btn', text: 'Refresh', onClick: () => refreshAll() }),
        el('button', {
          type: 'button',
          class: 'btn primary',
          text: 'Inspect streams',
          onClick: () => navigate('streams', { stream: streams[0]?.stream || null, tab: 'tail' }),
        }),
      ],
    ),
  );

  if (attention.length) {
    main.appendChild(
      el('div', { class: 'callout warn' }, [
        el('div', { class: 'strong', text: `Needs attention (${attention.length})` }),
        el(
          'div',
          { class: 'xs' },
          attention.slice(0, 6).map((a) =>
            el('div', {}, [
              a.action
                ? el('button', { type: 'button', class: 'crumb-link', text: a.summary, onClick: a.action })
                : el('span', { text: a.summary }),
            ]),
          ),
        ),
      ]),
    );
  }

  // Two hero cards + two standard stat cards (GetFelix v1.2 rule: at most two hero cards per page)
  main.appendChild(
    el('section', { class: 'kpis' }, [
      el('div', { class: 'kpi hero', dataset: { hero: 'primary' } }, [
        el('span', { class: 'label', text: 'Brokers ready' }),
        el('div', { class: 'stat-value' }, [
          String(readyNodes),
          el('small', { text: `of ${nodes.length}` }),
        ]),
        el('span', {
          class: 'kpi-sub',
          text: state.session?.brokers?.length
            ? `${state.session.brokers.length} seed broker(s) configured`
            : 'No broker seeds configured',
        }),
      ]),
      el('div', { class: 'kpi hero', dataset: { hero: 'secondary' } }, [
        el('span', { class: 'label', text: 'Shards serving' }),
        el('div', { class: 'stat-value' }, [
          String(activeShards),
          el('small', { text: `of ${shards.length}` }),
        ]),
        el('span', {
          class: 'kpi-sub',
          text: moves.length ? `${moves.length} move(s) in flight` : 'Placement balanced',
        }),
      ]),
      el('div', { class: 'kpi' }, [
        el('span', { class: 'label', text: `Data plane (${state.namespace})` }),
        el('div', { class: 'stat-value' }, [
          String(streams.length + caches.length),
          el('small', { text: 'resources' }),
        ]),
        el('span', {
          class: 'kpi-sub',
          text: `${streams.length} stream${streams.length === 1 ? '' : 's'}, ${caches.length} cache${caches.length === 1 ? '' : 's'}`,
        }),
      ]),
      el('div', { class: 'kpi' }, [
        el('span', { class: 'label', text: 'Fleet features' }),
        el('div', { class: 'stat-value' }, [
          String(ov?.features?.finalized?.length ?? ov?.features?.enabled?.length ?? '-'),
          el('small', { text: 'finalized' }),
        ]),
        el('span', {
          class: 'kpi-sub',
          text: ov?.features?.pending?.length
            ? `${ov.features.pending.length} ready to finalize`
            : 'Fleet aligned',
        }),
      ]),
    ]),
  );

  // Two-column main grid: Brokers table + Streams/Caches quick panel
  const brokerTable = buildNodesTable(nodes, shards, true);
  const dataPanel = el('div', { class: 'panel flush' }, [
    el('div', { class: 'panel-head' }, [
      el('h2', { class: 'panel-title', text: `Streams & caches in ${state.namespace}` }),
      el('span', { class: 'panel-meta', text: 'Click any row to open' }),
    ]),
    buildQuickDataTable(streams, caches),
  ]);

  main.appendChild(
    el('div', { class: 'cols-even' }, [
      el('div', { class: 'panel flush' }, [
        el('div', { class: 'panel-head' }, [
          el('h2', { class: 'panel-title', text: 'Brokers' }),
          el('span', { class: 'panel-meta', text: `${nodes.length} registered` }),
        ]),
        brokerTable,
      ]),
      dataPanel,
    ]),
  );

  // Fleet features + session details
  const finalized = ov?.features?.finalized || ov?.features?.enabled || [];
  const pending = ov?.features?.pending || [];
  const allFeatures = [
    ...pending.map((f) => ({ label: `${f} (pending)`, tone: 'warn' })),
    ...finalized.map((f) => ({ label: String(f), tone: 'ok' })),
  ];
  const featureLimit = 6;
  const visibleFeatures = state.featuresExpanded
    ? allFeatures
    : allFeatures.slice(0, featureLimit);
  main.appendChild(
    el('div', { class: 'cols-even' }, [
      el('div', { class: 'panel' }, [
        el('div', { class: 'panel-head' }, [
          el('h2', { class: 'panel-title', text: 'Fleet features' }),
          el('div', { class: 'actions' }, [
            el('span', { class: 'panel-meta', text: `${finalized.length} finalized` }),
            allFeatures.length > featureLimit
              ? el('button', {
                  type: 'button',
                  class: 'btn sm',
                  text: state.featuresExpanded
                    ? 'Show fewer'
                    : `Show all (${allFeatures.length})`,
                  onClick: () => {
                    state.featuresExpanded = !state.featuresExpanded;
                    renderPage();
                  },
                })
              : null,
          ]),
        ]),
        allFeatures.length
          ? el(
              'div',
              { class: 'chip-wrap' },
              visibleFeatures.map((f) => chip(f.label, f.tone)),
            )
          : el('p', { class: 'muted sm', text: 'No fleet feature data available for this credential.' }),
      ]),
      el('div', { class: 'panel' }, [
        el('div', { class: 'panel-head' }, [
          el('h2', { class: 'panel-title', text: 'Session' }),
          chip(`felixctl ${state.session?.version || ''}`, 'cyan'),
        ]),
        el('dl', { class: 'kv' }, [
          el('dt', { text: 'Context' }),
          el('dd', { class: 'mono', text: state.session?.context || '(flags / env)' }),
          el('dt', { text: 'Tenant' }),
          el('dd', { class: 'mono', text: state.session?.tenant || '-' }),
          el('dt', { text: 'Control plane' }),
          el('dd', { class: 'mono', text: state.session?.controlplane_url || 'not configured' }),
          el('dt', { text: 'Console bind' }),
          el('dd', { class: 'mono', text: state.session?.bind || '-' }),
        ]),
      ]),
    ]),
  );
}

function buildNodesTable(nodes, shards, compact = false) {
  const filtered = nodes.filter((n) =>
    matchesSearch(`${n.node?.node_id} ${n.node?.spec?.client_addr || ''} ${n.node?.spec?.region || ''}`, 'node'),
  );
  if (!filtered.length) {
    return el('div', { class: 'panel-head' }, [
      el('span', { class: 'muted sm', text: 'No brokers visible.' }),
    ]);
  }
  const tbody = el('tbody');
  for (const n of filtered) {
    const id = n.node?.node_id || 'unknown';
    const h = nodeHealth(n);
    const led = shards.filter((s) => s.leader === id).length;
    const tr = el('tr', {
      class: `click ${state.page === 'nodes' && state.selectedNode === id ? 'sel' : ''}`.trim(),
      onClick: () => navigate('nodes', { node: id }),
    }, [
      el('td', { class: 'mono strong', text: id }),
      el('td', {}, [stateDotWord(h.tone, h.word)]),
      el('td', { class: 'mono', text: n.node?.spec?.client_addr || '-' }),
      compact ? null : el('td', { class: 'mono', text: n.node?.spec?.zone || n.node?.spec?.region || '-' }),
      el('td', {}, [leaderBalanceMeter(led, shards.length, nodes.length)]),
      el('td', { class: 'num', text: n.placement?.heartbeat_age_ms !== undefined ? `${n.placement.heartbeat_age_ms} ms` : '-' }),
    ]);
    tbody.appendChild(tr);
  }
  return el('div', { class: 'scroll' }, [
    el('table', { class: 'table dense sticky' }, [
      el('thead', {}, [
        el('tr', {}, [
          el('th', { text: 'Node' }),
          el('th', { text: 'State' }),
          el('th', { text: 'Client addr' }),
          compact ? null : el('th', { text: 'Zone' }),
          el('th', { text: 'Leader share' }),
          el('th', { class: 'num', text: 'Heartbeat' }),
        ]),
      ]),
      tbody,
    ]),
  ]);
}

function buildQuickDataTable(streams, caches) {
  const rows = [
    ...streams.map((s) => ({
      kind: 'stream',
      name: s.stream,
      shards: s.shards,
      rf: s.replication_factor,
      meta: `${s.consistency || ''} ${s.durable ? 'durable' : 'memory'}`.trim(),
      onClick: () => navigate('streams', { stream: s.stream, tab: 'tail' }),
    })),
    ...caches.map((c) => ({
      kind: 'cache',
      name: c.cache,
      shards: c.shards,
      rf: c.replication_factor,
      meta: c.consistency || 'cache',
      onClick: () => navigate('caches', { cache: c.cache, tab: 'keys' }),
    })),
  ].filter((r) => matchesSearch(`${r.name} ${r.kind} ${r.meta}`, r.kind));

  if (!rows.length) {
    return el('div', { class: 'panel-head' }, [
      el('span', { class: 'muted sm', text: 'No streams or caches in this namespace.' }),
    ]);
  }
  const tbody = el('tbody');
  for (const r of rows) {
    tbody.appendChild(
      el('tr', { class: 'click', onClick: r.onClick }, [
        el('td', { class: 'mono strong', text: r.name }),
        el('td', {}, [chip(r.kind, r.kind === 'stream' ? 'accent' : 'cyan')]),
        el('td', { class: 'num', text: `${r.shards} / RF ${r.rf}` }),
        el('td', { class: 'muted xs', text: r.meta }),
      ]),
    );
  }
  return el('div', { class: 'scroll' }, [
    el('table', { class: 'table dense sticky' }, [
      el('thead', {}, [
        el('tr', {}, [
          el('th', { text: 'Name' }),
          el('th', { text: 'Kind' }),
          el('th', { class: 'num', text: 'Shards' }),
          el('th', { text: 'Mode' }),
        ]),
      ]),
      tbody,
    ]),
  ]);
}

async function executeNodeDrain(nodeId) {
  state.drainNotice = { tone: 'calm', text: `Requesting drain for ${nodeId}...` };
  renderPage();
  try {
    const res = await apiMutate('POST', `/api/nodes/${encodeURIComponent(nodeId)}/drain`);
    state.drainConfirmNode = null;
    state.drainNotice = {
      tone: 'ok',
      text: `Node ${nodeId} lifecycle is now ${res.lifecycle || 'draining'}. Placement will move its shards away.`,
    };
    await Promise.all([refreshAll(), refreshActivity().catch(() => {})]);
  } catch (err) {
    state.drainConfirmNode = null;
    state.drainNotice = { tone: 'danger', text: `Drain refused: ${err.message}` };
    await refreshActivity().catch(() => {});
    renderPage();
  }
}

function renderNodes(main) {
  const nodes = state.overview?.nodes || [];
  const shards = state.overview?.shards || [];

  main.appendChild(
    pageHeader(
      [{ label: 'Cluster', onClick: () => navigate('overview') }, { label: 'Nodes' }],
      state.selectedNode ? `Broker ${state.selectedNode}` : 'Nodes',
      'Registered brokers, placement eligibility, leader balance, and the shards each broker leads or follows.',
      [
        copyCliButton(state.selectedNode ? `felixctl node info ${state.selectedNode}` : 'felixctl node ls'),
        state.selectedNode
          ? el('button', { type: 'button', class: 'btn', text: 'All nodes', onClick: () => navigate('nodes', { node: null }) })
          : null,
      ].filter(Boolean),
    ),
  );

  main.appendChild(
    el('div', { class: 'panel flush' }, [
      el('div', { class: 'panel-head' }, [
        el('h2', { class: 'panel-title', text: 'Registered brokers' }),
        el('span', { class: 'panel-meta', text: `${nodes.length} total` }),
      ]),
      buildNodesTable(nodes, shards),
    ]),
  );

  if (state.selectedNode) {
    const found = nodes.find((n) => n.node?.node_id === state.selectedNode);
    const led = shards.filter((s) => s.leader === state.selectedNode);
    const following = shards.filter(
      (s) => s.leader !== state.selectedNode && Array.isArray(s.replicas) && s.replicas.includes(state.selectedNode),
    );
    const lifecycle = String(found?.node?.status?.lifecycle || '').toLowerCase();
    const canDrain = lifecycle !== 'draining' && lifecycle !== 'left';
    const detailPanel = el('div', { class: 'panel' }, [
      el('div', { class: 'panel-head' }, [
        el('h2', { class: 'panel-title', text: 'Broker details' }),
        el('div', { class: 'actions' }, [
          found ? stateDotWord(nodeHealth(found).tone, nodeHealth(found).word) : null,
          el('button', {
            type: 'button',
            class: 'btn sm danger',
            text: lifecycle === 'draining' ? 'Draining' : 'Drain broker',
            disabled: !canDrain,
            onClick: () => {
              state.drainConfirmNode = state.selectedNode;
              state.drainNotice = null;
              renderPage();
            },
          }),
        ]),
      ]),
      el('dl', { class: 'kv' }, [
        el('dt', { text: 'Node ID' }),
        el('dd', { class: 'mono', text: state.selectedNode }),
        el('dt', { text: 'Client address' }),
        el('dd', { class: 'mono', text: found?.node?.spec?.client_addr || '-' }),
        el('dt', { text: 'Peer address' }),
        el('dd', { class: 'mono', text: found?.node?.spec?.internal_addr || '-' }),
        el('dt', { text: 'Region / Zone' }),
        el('dd', { class: 'mono', text: `${found?.node?.spec?.region || '-'} / ${found?.node?.spec?.zone || '-'}` }),
        el('dt', { text: 'Eligible' }),
        el('dd', { text: String(found?.placement?.eligible ?? '-') }),
        el('dt', { text: 'Leader balance' }),
        el('dd', {}, [leaderBalanceMeter(led.length, shards.length, nodes.length)]),
        el('dt', { text: 'Shards led / followed' }),
        el('dd', { class: 'mono', text: `${led.length} led, ${following.length} followed` }),
      ]),
    ]);

    if (state.drainConfirmNode === state.selectedNode) {
      detailPanel.appendChild(
        el('div', { class: 'confirm-bar' }, [
          el('span', {
            text: `Drain ${state.selectedNode}? Placement will move its ${led.length + following.length} shard copy/copies to other brokers.`,
          }),
          el('div', { class: 'actions' }, [
            copyCliButton(`felixctl node drain ${state.selectedNode}`),
            el('button', {
              type: 'button',
              class: 'btn sm',
              text: 'Cancel',
              onClick: () => {
                state.drainConfirmNode = null;
                renderPage();
              },
            }),
            el('button', {
              type: 'button',
              class: 'btn sm danger',
              text: 'Confirm drain',
              onClick: () => executeNodeDrain(state.selectedNode),
            }),
          ]),
        ]),
      );
    }
    if (state.drainNotice) {
      detailPanel.appendChild(
        el('div', {
          class: `callout ${state.drainNotice.tone === 'danger' ? '' : state.drainNotice.tone}`.trim(),
          text: state.drainNotice.text,
        }),
      );
    }

    main.appendChild(
      el('div', { class: 'cols-even' }, [
        detailPanel,
        el('div', { class: 'panel flush' }, [
          el('div', { class: 'panel-head' }, [
            el('h2', { class: 'panel-title', text: `Shards on ${state.selectedNode}` }),
            el('span', { class: 'panel-meta', text: `${led.length + following.length} copies` }),
          ]),
          buildShardRowsTable([...led, ...following], state.selectedNode),
        ]),
      ]),
    );
  }
}

function buildShardRowsTable(shards, highlightNode = null) {
  const filtered = shards.filter((s) =>
    matchesSearch(`${s.namespace} ${s.stream} ${s.kind} ${s.leader} ${(s.replicas || []).join(' ')}`, String(s.kind || 'shard').toLowerCase()),
  );
  if (!filtered.length) {
    return el('div', { class: 'panel-head' }, [
      el('span', { class: 'muted sm', text: 'No shard assignments.' }),
    ]);
  }
  const compact = Boolean(highlightNode);
  const tbody = el('tbody');
  for (const s of filtered) {
    const h = shardHealth(s);
    const kind = String(s.kind || 'stream').toLowerCase();
    const role = highlightNode ? (s.leader === highlightNode ? 'leader' : 'follower') : null;
    tbody.appendChild(
      el('tr', {
        class: 'click',
        onClick: () => {
          navigate('shards', { tab: 'assignments' });
          loadInspectTarget(kind, s.stream, s.namespace, s.shard);
        },
      }, [
        compact ? null : el('td', { class: 'mono', text: s.namespace || '-' }),
        el('td', { class: 'mono strong', text: `${s.stream}#${s.shard}` }),
        el('td', {}, [chip(kind, kind === 'stream' ? 'accent' : 'cyan')]),
        el('td', { class: 'mono', text: s.leader || '-' }),
        compact ? null : el('td', { class: 'mono xs muted', text: (s.replicas || []).join(', ') || '-' }),
        compact ? null : el('td', { class: 'num', text: String(s.generation ?? '-') }),
        el('td', {}, [role ? chip(role, role === 'leader' ? 'ok' : '') : stateDotWord(h.tone, h.word)]),
        el('td', {}, [
          el('button', {
            type: 'button',
            class: 'btn sm',
            text: 'Move',
            onClick: (e) => {
              e.stopPropagation();
              openMoveWorkbench(s);
            },
          }),
        ]),
      ]),
    );
  }
  return el('div', { class: 'scroll scroll-y' }, [
    el('table', { class: 'table dense sticky' }, [
      el('thead', {}, [
        el('tr', {}, [
          compact ? null : el('th', { text: 'Namespace' }),
          el('th', { text: 'Shard' }),
          el('th', { text: 'Kind' }),
          el('th', { text: 'Leader' }),
          compact ? null : el('th', { text: 'Replicas' }),
          compact ? null : el('th', { class: 'num', text: 'Gen' }),
          el('th', { text: highlightNode ? 'Role' : 'State' }),
          el('th', { text: 'Action' }),
        ]),
      ]),
      tbody,
    ]),
  ]);
}

function openMoveWorkbench(shard) {
  const nodes = (state.overview?.nodes || [])
    .map((n) => n.node?.node_id)
    .filter(Boolean);
  const currentLeader = shard.leader || '';
  const destination = nodes.find((id) => id !== currentLeader) || nodes[0] || '';
  state.moveForm = {
    namespace: shard.namespace || state.namespace,
    name: shard.stream,
    shard: Number(shard.shard),
    kind: String(shard.kind || 'stream').toLowerCase(),
    currentLeader,
    destination,
    preview: null,
    error: null,
    busy: false,
    confirmExecute: false,
  };
  navigate('shards', { tab: 'placement' });
}

async function loadPlacement() {
  state.placement = { ...(state.placement || {}), loading: true, error: null };
  renderPage();
  try {
    const data = await apiGet('/api/placement');
    state.placement = { loading: false, error: null, ...data };
  } catch (err) {
    state.placement = { loading: false, error: err.message };
  }
  renderPage();
}

async function togglePlacement(action) {
  state.placementNotice = { tone: 'calm', text: `Requesting placement ${action}...` };
  renderPage();
  try {
    await apiMutate('POST', `/api/placement/${action}`);
    state.placementNotice = {
      tone: 'ok',
      text: action === 'pause'
        ? 'Placement paused: automatic shard moves are suspended.'
        : 'Placement resumed: automatic shard moves are active.',
    };
    await Promise.all([loadPlacement(), refreshAll(), refreshActivity().catch(() => {})]);
  } catch (err) {
    state.placementNotice = { tone: 'danger', text: `Placement ${action} refused: ${err.message}` };
    await refreshActivity().catch(() => {});
    renderPage();
  }
}

async function runShardMove(dryRun) {
  const form = state.moveForm;
  if (!form) return;
  form.busy = true;
  form.error = null;
  renderPage();
  try {
    const res = await apiMutate('POST', '/api/shard-moves', {
      namespace: form.namespace,
      name: form.name,
      shard: form.shard,
      kind: form.kind,
      destination: form.destination,
      dry_run: dryRun,
    });
    form.busy = false;
    if (dryRun) {
      form.preview = res;
      form.confirmExecute = false;
    } else {
      form.preview = res;
      form.confirmExecute = false;
      state.placementNotice = {
        tone: 'ok',
        text: `Move requested for ${form.namespace}/${form.name}#${form.shard} to ${form.destination}.`,
      };
      await Promise.all([loadPlacement(), refreshAll()]);
    }
  } catch (err) {
    form.busy = false;
    form.error = err.message;
  }
  await refreshActivity().catch(() => {});
  renderPage();
}

async function cancelShardMove(item) {
  const label = `${item.namespace}/${item.stream}#${item.shard}`;
  state.placementNotice = { tone: 'calm', text: `Canceling move for ${label}...` };
  renderPage();
  try {
    await apiMutate('POST', '/api/shard-moves/cancel', {
      namespace: item.namespace,
      name: item.stream,
      shard: Number(item.shard),
      kind: String(item.kind || 'stream').toLowerCase(),
    });
    state.placementNotice = { tone: 'ok', text: `Canceled move for ${label}.` };
    await Promise.all([loadPlacement(), refreshAll()]);
  } catch (err) {
    state.placementNotice = { tone: 'danger', text: `Cancel refused: ${err.message}` };
  }
  await refreshActivity().catch(() => {});
  renderPage();
}

function renderMoveWorkbench() {
  const shards = state.overview?.shards || [];
  const nodes = (state.overview?.nodes || [])
    .map((n) => n.node?.node_id)
    .filter(Boolean);

  if (!state.moveForm && shards.length) {
    const first = shards[0];
    const dest = nodes.find((id) => id !== first.leader) || nodes[0] || '';
    state.moveForm = {
      namespace: first.namespace || state.namespace,
      name: first.stream,
      shard: Number(first.shard),
      kind: String(first.kind || 'stream').toLowerCase(),
      currentLeader: first.leader || '',
      destination: dest,
      preview: null,
      error: null,
      busy: false,
      confirmExecute: false,
    };
  }

  const form = state.moveForm;
  const panel = el('div', { class: 'panel' });
  panel.appendChild(
    el('div', { class: 'panel-head' }, [
      el('h2', { class: 'panel-title', text: 'Move shard (dry-run first)' }),
      el('span', { class: 'panel-meta', text: 'Preview placement decision before moving' }),
    ]),
  );

  if (!form) {
    panel.appendChild(el('p', { class: 'muted sm', text: 'No shard assignments available to move.' }));
    return panel;
  }

  const shardKey = (s) => `${s.namespace}|${s.kind || 'stream'}|${s.stream}|${s.shard}`;
  const currentKey = `${form.namespace}|${form.kind}|${form.name}|${form.shard}`;
  const shardSel = el(
    'select',
    {
      class: 'input sm',
      onChange: (e) => {
        const picked = shards.find((s) => shardKey(s) === e.target.value);
        if (picked) {
          form.namespace = picked.namespace || state.namespace;
          form.name = picked.stream;
          form.shard = Number(picked.shard);
          form.kind = String(picked.kind || 'stream').toLowerCase();
          form.currentLeader = picked.leader || '';
          form.destination = nodes.find((id) => id !== form.currentLeader) || nodes[0] || '';
          form.preview = null;
          form.error = null;
          form.confirmExecute = false;
          renderPage();
        }
      },
    },
    shards.map((s) =>
      el('option', {
        value: shardKey(s),
        text: `${s.stream}#${s.shard} (${String(s.kind || 'stream').toLowerCase()}, ${s.leader || '-'})`,
      }),
    ),
  );
  shardSel.value = currentKey;

  const destSel = el(
    'select',
    {
      class: 'input sm',
      onChange: (e) => {
        form.destination = e.target.value;
        form.preview = null;
        form.error = null;
        form.confirmExecute = false;
        renderPage();
      },
    },
    nodes.length
      ? nodes.map((id) =>
          el('option', {
            value: id,
            text: id === form.currentLeader ? `${id} (current leader)` : id,
          }),
        )
      : [el('option', { value: '', text: 'No brokers' })],
  );
  destSel.value = form.destination;

  const kindFlag = form.kind === 'cache' ? ' --cache' : '';
  const cliCmd = `felixctl shard move ${form.name} ${form.shard}${kindFlag} --to ${form.destination} --dry-run`;

  panel.appendChild(
    el('div', { class: 'toolbar' }, [
      shardSel,
      destSel,
      el('button', {
        type: 'button',
        class: 'btn primary sm',
        text: form.busy ? 'Previewing...' : 'Preview (dry run)',
        disabled: form.busy || !form.destination,
        onClick: () => runShardMove(true),
      }),
      copyCliButton(cliCmd),
    ]),
  );

  if (form.error) {
    panel.appendChild(
      el('div', { class: 'callout', text: `Move preview/request refused: ${form.error}` }),
    );
  }

  if (form.preview) {
    const isDry = form.preview.dry_run !== false;
    panel.appendChild(
      el('pre', {
        class: 'code',
        text: JSON.stringify(form.preview.result ?? form.preview, null, 2),
      }),
    );
    if (isDry && !form.confirmExecute) {
      panel.appendChild(
        el('div', { class: 'confirm-bar warn' }, [
          el('span', {
            text: `Dry run succeeded for ${form.namespace}/${form.name}#${form.shard} -> ${form.destination}.`,
          }),
          el('div', { class: 'actions' }, [
            el('button', {
              type: 'button',
              class: 'btn sm danger',
              text: 'Execute move...',
              onClick: () => {
                form.confirmExecute = true;
                renderPage();
              },
            }),
          ]),
        ]),
      );
    } else if (isDry && form.confirmExecute) {
      panel.appendChild(
        el('div', { class: 'confirm-bar' }, [
          el('span', {
            text: `Start live move of ${form.namespace}/${form.name}#${form.shard} to ${form.destination}?`,
          }),
          el('div', { class: 'actions' }, [
            el('button', {
              type: 'button',
              class: 'btn sm',
              text: 'Cancel',
              onClick: () => {
                form.confirmExecute = false;
                renderPage();
              },
            }),
            el('button', {
              type: 'button',
              class: 'btn sm danger',
              text: form.busy ? 'Starting...' : 'Confirm live move',
              disabled: form.busy,
              onClick: () => runShardMove(false),
            }),
          ]),
        ]),
      );
    }
  }

  return panel;
}

function renderPlacementTab(main) {
  const pl = state.placement;
  if (!pl || pl.loading) {
    main.appendChild(el('div', { class: 'panel', text: 'Loading placement plan, replication health and active moves...' }));
    return;
  }
  if (pl.error) {
    main.appendChild(el('div', { class: 'callout', text: `Placement API error: ${pl.error}` }));
    return;
  }

  const paused = pl.paused === true;
  const planItems = pl.plan || [];
  const underRep = pl.under_replicated || [];
  const moves = pl.moves || [];
  const errs = pl.errors || {};

  main.appendChild(
    el('div', { class: 'panel' }, [
      el('div', { class: 'panel-head' }, [
        el('div', { class: 'actions' }, [
          el('h2', { class: 'panel-title', text: 'Placement controller' }),
          stateDotWord(paused ? 'warn' : 'ok', paused ? 'paused' : 'running'),
          chip(`${planItems.length} planned`, planItems.length ? 'warn' : 'ok'),
          chip(`${underRep.length} under-replicated`, underRep.length ? 'danger' : 'ok'),
          chip(`${moves.length} active move(s)`, moves.length ? 'accent' : ''),
        ]),
        el('div', { class: 'actions' }, [
          copyCliButton(paused ? 'felixctl placement resume' : 'felixctl placement pause'),
          el('button', {
            type: 'button',
            class: `btn sm ${paused ? 'primary' : 'danger'}`,
            text: paused ? 'Resume placement' : 'Pause placement',
            onClick: () => togglePlacement(paused ? 'resume' : 'pause'),
          }),
          el('button', { type: 'button', class: 'btn sm', text: 'Refresh', onClick: loadPlacement }),
        ]),
      ]),
      state.placementNotice
        ? el('div', {
            class: `callout ${state.placementNotice.tone === 'danger' ? '' : state.placementNotice.tone}`.trim(),
            text: state.placementNotice.text,
          })
        : null,
      Object.keys(errs).length
        ? el('div', {
            class: 'callout warn',
            text: Object.entries(errs).map(([k, v]) => `${k}: ${v}`).join(' · '),
          })
        : null,
    ]),
  );

  // Under-replicated shards + Active moves side by side
  const repPanel = el('div', { class: 'panel flush' }, [
    el('div', { class: 'panel-head' }, [
      el('h2', { class: 'panel-title', text: 'Under-replicated shards' }),
      el('span', { class: 'panel-meta', text: `${underRep.length} short` }),
    ]),
  ]);
  if (!underRep.length) {
    repPanel.appendChild(
      el('div', { class: 'panel-head' }, [
        stateDotWord('ok', 'Every shard meets its replication factor'),
      ]),
    );
  } else {
    const tbody = el('tbody');
    for (const item of underRep) {
      tbody.appendChild(
        el('tr', {}, [
          el('td', { class: 'mono strong', text: `${item.namespace}/${item.stream}#${item.shard}` }),
          el('td', { class: 'mono', text: item.leader || '-' }),
          el('td', { class: 'num bad', text: `${item.current_replicas ?? '?'}/${item.desired_replicas ?? '?'}` }),
          el('td', { class: 'mono xs muted', text: Array.isArray(item.unavailable) ? item.unavailable.join(', ') || '-' : String(item.unavailable || '-') }),
        ]),
      );
    }
    repPanel.appendChild(
      el('div', { class: 'scroll' }, [
        el('table', { class: 'table dense sticky' }, [
          el('thead', {}, [
            el('tr', {}, [
              el('th', { text: 'Shard' }),
              el('th', { text: 'Leader' }),
              el('th', { class: 'num', text: 'Copies' }),
              el('th', { text: 'Unavailable' }),
            ]),
          ]),
          tbody,
        ]),
      ]),
    );
  }

  const movesPanel = el('div', { class: 'panel flush' }, [
    el('div', { class: 'panel-head' }, [
      el('h2', { class: 'panel-title', text: 'Active shard moves' }),
      el('span', { class: 'panel-meta', text: `${moves.length} in flight` }),
    ]),
  ]);
  if (!moves.length) {
    movesPanel.appendChild(
      el('div', { class: 'panel-head' }, [
        el('span', { class: 'muted sm', text: 'No shard moves in progress.' }),
      ]),
    );
  } else {
    const tbody = el('tbody');
    for (const m of moves) {
      tbody.appendChild(
        el('tr', {}, [
          el('td', { class: 'mono strong', text: `${m.namespace}/${m.stream}#${m.shard}` }),
          el('td', {}, [chip(m.step || '-', 'accent')]),
          el('td', { class: 'mono xs', text: `${m.leader || '-'} -> ${m.destination || '-'}` }),
          el('td', { class: 'xs muted', text: m.reason || '-' }),
          el('td', {}, [
            el('button', {
              type: 'button',
              class: 'btn sm danger',
              text: 'Cancel',
              onClick: () => cancelShardMove(m),
            }),
          ]),
        ]),
      );
    }
    movesPanel.appendChild(
      el('div', { class: 'scroll' }, [
        el('table', { class: 'table dense sticky' }, [
          el('thead', {}, [
            el('tr', {}, [
              el('th', { text: 'Shard' }),
              el('th', { text: 'Step' }),
              el('th', { text: 'Route' }),
              el('th', { text: 'Reason' }),
              el('th', { text: 'Action' }),
            ]),
          ]),
          tbody,
        ]),
      ]),
    );
  }

  main.appendChild(el('div', { class: 'cols-even' }, [repPanel, movesPanel]));

  // Safe shard move workbench
  main.appendChild(renderMoveWorkbench());

  // Placement plan table
  const filteredPlan = planItems.filter((item) =>
    matchesSearch(`${item.namespace} ${item.stream} ${item.kind} ${item.action} ${item.reason || ''} ${item.assignment?.leader || ''}`, 'plan'),
  );
  const planPanel = el('div', { class: 'panel flush' }, [
    el('div', { class: 'panel-head' }, [
      el('h2', { class: 'panel-title', text: 'Placement plan' }),
      el('span', { class: 'panel-meta', text: `${filteredPlan.length} action(s)` }),
    ]),
  ]);
  if (!filteredPlan.length) {
    planPanel.appendChild(
      el('div', { class: 'panel-head' }, [
        el('span', { class: 'muted sm', text: 'Nothing to do: current assignments match desired placement.' }),
      ]),
    );
  } else {
    const tbody = el('tbody');
    for (const item of filteredPlan) {
      const kind = String(item.kind || 'stream').toLowerCase();
      const detail = item.assignment
        ? `leader ${item.assignment.leader || '-'}${item.assignment.successor ? `, moving to ${item.assignment.successor}` : ''}`
        : item.reason || '-';
      tbody.appendChild(
        el('tr', {}, [
          el('td', { class: 'mono strong', text: `${item.namespace}/${item.stream}#${item.shard}` }),
          el('td', {}, [chip(kind, kind === 'stream' ? 'accent' : 'cyan')]),
          el('td', {}, [chip(item.action || '-', 'warn')]),
          el('td', { class: 'mono xs muted', text: detail }),
        ]),
      );
    }
    planPanel.appendChild(
      el('div', { class: 'scroll scroll-y' }, [
        el('table', { class: 'table dense sticky' }, [
          el('thead', {}, [
            el('tr', {}, [
              el('th', { text: 'Shard' }),
              el('th', { text: 'Kind' }),
              el('th', { text: 'Action' }),
              el('th', { text: 'Detail' }),
            ]),
          ]),
          tbody,
        ]),
      ]),
    );
  }
  main.appendChild(planPanel);
}

function renderShards(main) {
  const shards = state.overview?.shards || [];
  const cliCmd =
    state.shardsTab === 'placement'
      ? 'felixctl placement plan'
      : state.shardsTab === 'subscriptions'
        ? 'felixctl inspect subs'
        : 'felixctl shard ls';

  main.appendChild(
    pageHeader(
      [{ label: 'Cluster', onClick: () => navigate('overview') }, { label: 'Shards' }],
      'Shards & live inspection',
      'Inspect live multi-broker Raft state, manage shard placement and moves, or check active subscriber queues.',
      [
        copyCliButton(cliCmd),
        el('button', {
          type: 'button',
          class: 'btn',
          text: 'Refresh',
          onClick: () => {
            refreshAll();
            if (state.shardsTab === 'placement') loadPlacement();
            if (state.shardsTab === 'subscriptions') loadSubs();
          },
        }),
      ],
    ),
  );

  main.appendChild(
    el('div', { class: 'tabbar', role: 'tablist' }, [
      el('button', {
        type: 'button',
        class: state.shardsTab === 'assignments' ? 'on' : '',
        text: `Assignments (${shards.length})`,
        onClick: () => navigate('shards', { tab: 'assignments' }),
      }),
      el('button', {
        type: 'button',
        class: state.shardsTab === 'placement' ? 'on' : '',
        text: 'Placement',
        onClick: () => navigate('shards', { tab: 'placement' }),
      }),
      el('button', {
        type: 'button',
        class: state.shardsTab === 'subscriptions' ? 'on' : '',
        text: 'Live subscriptions',
        onClick: () => navigate('shards', { tab: 'subscriptions' }),
      }),
    ]),
  );

  if (state.shardsTab === 'assignments') {
    main.appendChild(
      el('div', { class: 'panel flush' }, [
        el('div', { class: 'panel-head' }, [
          el('h2', { class: 'panel-title', text: 'Shard assignments' }),
          el('span', { class: 'panel-meta', text: 'Click a row for live multi-broker Raft inspection' }),
        ]),
        buildShardRowsTable(shards),
      ]),
    );
    if (state.selectedShardInspect) {
      main.appendChild(renderInspectPanel(state.selectedShardInspect));
    }
  } else if (state.shardsTab === 'placement') {
    renderPlacementTab(main);
  } else {
    renderSubscriptionsTab(main);
  }
}

async function loadInspectTarget(kind, name, namespace = state.namespace, shard = null) {
  state.selectedShardInspect = { loading: true, kind, name, namespace, shard };
  renderPage();
  try {
    const params = new URLSearchParams({ kind, name, namespace });
    if (shard !== null && shard !== undefined) params.set('shard', String(shard));
    const data = await apiGet(`/api/inspect/shard?${params.toString()}`);
    state.selectedShardInspect = { loading: false, kind, name, namespace, shard, reports: data.reports || [] };
  } catch (err) {
    state.selectedShardInspect = { loading: false, kind, name, namespace, shard, error: err.message };
  }
  renderPage();
}

function renderInspectPanel(ins) {
  const panel = el('div', { class: 'panel' });
  panel.appendChild(
    el('div', { class: 'panel-head' }, [
      el('h2', {
        class: 'panel-title',
        text: `Live Raft & replica inspection: ${ins.namespace}/${ins.name}${ins.shard !== null && ins.shard !== undefined ? `#${ins.shard}` : ''}`,
      }),
      el('button', {
        type: 'button',
        class: 'btn sm',
        text: 'Re-inspect',
        onClick: () => loadInspectTarget(ins.kind, ins.name, ins.namespace, ins.shard),
      }),
    ]),
  );
  if (ins.loading) {
    panel.appendChild(el('p', { class: 'muted sm', text: 'Querying broker members over QUIC...' }));
    return panel;
  }
  if (ins.error) {
    panel.appendChild(
      el('div', { class: 'callout calm', text: `Shard inspection requires node.view:cluster:* on the broker token (${ins.error})` }),
    );
    return panel;
  }
  const reports = ins.reports || [];
  if (!reports.length) {
    panel.appendChild(el('p', { class: 'muted sm', text: 'No shard reports returned.' }));
    return panel;
  }
  const grid = el('div', { class: 'field-grid' });
  for (const rep of reports) {
    const leader = rep.leader || {};
    const raft = leader.raft || null;
    const replicas = rep.replicas || [];
    const card = el('div', { class: 'tile' }, [
      el('div', { class: 'panel-head' }, [
        el('span', { class: 'mono strong', text: `${rep.name}#${rep.shard}` }),
        el('div', { class: 'actions' }, [
          stateDotWord(leader.serving ? 'ok' : 'warn', leader.serving ? 'serving' : leader.phase || 'not serving'),
          raft ? chip(`term ${raft.term ?? '-'}`, 'accent') : null,
          leader.committed !== undefined && leader.committed !== null
            ? chip(`committed ${leader.committed}`, 'cyan')
            : null,
          leader.tail !== undefined && leader.tail !== null ? chip(`tail ${leader.tail}`) : null,
        ]),
      ]),
      el('dl', { class: 'kv' }, [
        el('dt', { text: 'Leader broker' }),
        el('dd', { class: 'mono', text: leader.node_id || rep.assignment?.leader || '-' }),
        el('dt', { text: 'Generation / Phase' }),
        el('dd', { class: 'mono', text: `gen ${leader.generation ?? rep.assignment?.generation ?? '-'} · ${leader.phase || '-'}` }),
        leader.lease ? el('dt', { text: 'Leader lease' }) : null,
        leader.lease
          ? el('dd', {
              class: 'mono',
              text: leader.lease.held
                ? `held (${leader.lease.remaining_ms ?? 0}ms left)`
                : 'not held',
            })
          : null,
        raft ? el('dt', { text: 'Raft voters' }) : null,
        raft ? el('dd', { class: 'mono', text: JSON.stringify(raft.voters || raft) }) : null,
        el('dt', { text: 'Replicas' }),
        el(
          'dd',
          { class: 'mono' },
          replicas.length
            ? replicas
                .map((r) => {
                  const lag = r.lag !== undefined && r.lag !== null ? ` (lag ${r.lag})` : '';
                  const ownTail = r.own?.tail !== undefined && r.own?.tail !== null ? ` tail ${r.own.tail}` : '';
                  return `${r.node_id}: ${r.state || r.role || 'unknown'}${ownTail}${lag}`;
                })
                .join('  |  ')
            : 'single copy (RF 1)',
        ),
        rep.unreachable?.length ? el('dt', { text: 'Unreachable' }) : null,
        rep.unreachable?.length ? el('dd', { class: 'bad mono', text: rep.unreachable.join(', ') }) : null,
      ]),
    ]);
    grid.appendChild(card);
  }
  panel.appendChild(grid);
  return panel;
}

async function loadSubs() {
  state.subsPages = { loading: true };
  renderPage();
  try {
    const params = new URLSearchParams({ limit: '200' });
    if (state.subsDroppingOnly) params.set('dropping', 'true');
    const data = await apiGet(`/api/inspect/subs?${params.toString()}`);
    state.subsPages = { loading: false, pages: data.pages || [] };
  } catch (err) {
    state.subsPages = { loading: false, error: err.message };
  }
  renderPage();
}

function renderSubscriptionsTab(main) {
  const toolbar = el('div', { class: 'toolbar' }, [
    el('label', { class: 'check-label' }, [
      el('input', {
        type: 'checkbox',
        checked: state.subsDroppingOnly,
        onChange: (e) => {
          state.subsDroppingOnly = e.target.checked;
          loadSubs();
        },
      }),
      el('span', { text: 'Dropping only (slow consumers)' }),
    ]),
    el('button', { type: 'button', class: 'btn sm', text: 'Refresh subscriptions', onClick: () => loadSubs() }),
  ]);
  main.appendChild(toolbar);

  const s = state.subsPages;
  if (!s || s.loading) {
    main.appendChild(el('div', { class: 'panel', text: 'Loading live broker subscriptions...' }));
    return;
  }
  if (s.error) {
    main.appendChild(
      el('div', { class: 'callout calm', text: `Listing subscriptions requires node.view:cluster:* on the broker token (${s.error})` }),
    );
    return;
  }

  const rows = [];
  for (const page of s.pages || []) {
    for (const sub of page.subscriptions || []) {
      rows.push({ node: page.node_id, ...sub });
    }
  }
  const panel = el('div', { class: 'panel flush' }, [
    el('div', { class: 'panel-head' }, [
      el('h2', { class: 'panel-title', text: 'Active subscriptions' }),
      el('span', { class: 'panel-meta', text: `${rows.length} active across brokers` }),
    ]),
  ]);

  if (!rows.length) {
    panel.appendChild(el('div', { class: 'panel-head' }, [el('span', { class: 'muted sm', text: 'No active subscriptions.' })]));
    main.appendChild(panel);
    return;
  }

  const tbody = el('tbody');
  for (const r of rows) {
    const cap = Math.max(1, r.queue_capacity || 1);
    const pct = Math.min(100, Math.round(((r.queue_depth || 0) / cap) * 100));
    const meterClass = (r.dropped || 0) > 0 ? 'bar-meter bad' : pct > 75 ? 'bar-meter warn' : 'bar-meter';
    tbody.appendChild(
      el('tr', {}, [
        el('td', { class: 'mono', text: r.node || '-' }),
        el('td', { class: 'mono strong', text: `${r.namespace}/${r.stream}#${r.shard}` }),
        el('td', { class: 'mono xs', text: r.principal || '-' }),
        el('td', {}, [el('progress', { class: meterClass, max: '100', value: String(pct) })]),
        el('td', { class: 'num', text: `${r.queue_depth ?? 0} / ${r.queue_capacity ?? 0}` }),
        el('td', { class: 'num', text: r.behind !== undefined ? String(r.behind) : '-' }),
        el('td', { class: `num ${(r.dropped || 0) > 0 ? 'bad' : ''}`.trim(), text: String(r.dropped ?? 0) }),
        el('td', { class: 'xs muted', text: r.policy || '-' }),
      ]),
    );
  }
  panel.appendChild(
    el('div', { class: 'scroll' }, [
      el('table', { class: 'table dense sticky' }, [
        el('thead', {}, [
          el('tr', {}, [
            el('th', { text: 'Broker' }),
            el('th', { text: 'Stream' }),
            el('th', { text: 'Principal' }),
            el('th', { text: 'Queue fill' }),
            el('th', { class: 'num', text: 'Depth' }),
            el('th', { class: 'num', text: 'Behind' }),
            el('th', { class: 'num', text: 'Dropped' }),
            el('th', { text: 'Policy' }),
          ]),
        ]),
        tbody,
      ]),
    ]),
  );
  main.appendChild(panel);
}

function renderStreams(main) {
  const streams = state.overview?.streams || [];
  if (!state.selectedStream) {
    main.appendChild(
      pageHeader(
        [{ label: 'Data plane', onClick: () => navigate('overview') }, { label: 'Streams' }],
        `Streams in ${state.namespace}`,
        'Append-only replicated logs with encode-once fanout, resumable offsets and strict slow-consumer isolation.',
      ),
    );
    const panel = el('div', { class: 'panel flush' }, [
      el('div', { class: 'panel-head' }, [
        el('h2', { class: 'panel-title', text: 'Streams' }),
        el('span', { class: 'panel-meta', text: `${streams.length} in ${state.namespace}` }),
      ]),
    ]);
    const filtered = streams.filter((s) => matchesSearch(`${s.stream} ${s.consistency} ${s.delivery}`, 'stream'));
    if (!filtered.length) {
      panel.appendChild(el('div', { class: 'panel-head' }, [el('span', { class: 'muted sm', text: 'No streams in this namespace.' })]));
    } else {
      const tbody = el('tbody');
      for (const s of filtered) {
        tbody.appendChild(
          el('tr', {
            class: 'click',
            onClick: () => navigate('streams', { stream: s.stream, tab: 'tail' }),
          }, [
            el('td', { class: 'mono strong', text: s.stream }),
            el('td', { class: 'num', text: String(s.shards) }),
            el('td', { class: 'num', text: String(s.replication_factor) }),
            el('td', {}, [chip(s.consistency || '-', s.consistency === 'Quorum' ? 'ok' : '')]),
            el('td', { class: 'xs', text: s.delivery || '-' }),
            el('td', {}, [stateDotWord(s.durable ? 'ok' : 'dim', s.durable ? 'durable' : 'in-memory')]),
          ]),
        );
      }
      panel.appendChild(
        el('div', { class: 'scroll' }, [
          el('table', { class: 'table dense sticky' }, [
            el('thead', {}, [
              el('tr', {}, [
                el('th', { text: 'Stream' }),
                el('th', { class: 'num', text: 'Shards' }),
                el('th', { class: 'num', text: 'RF' }),
                el('th', { text: 'Consistency' }),
                el('th', { text: 'Delivery' }),
                el('th', { text: 'Storage' }),
              ]),
            ]),
            tbody,
          ]),
        ]),
      );
    }
    main.appendChild(panel);
    return;
  }

  const meta = streams.find((s) => s.stream === state.selectedStream);
  main.appendChild(
    pageHeader(
      [
        { label: 'Streams', onClick: () => navigate('streams', { stream: null }) },
        { label: state.namespace },
        { label: state.selectedStream },
      ],
      state.selectedStream,
      meta
        ? `${meta.shards} shard(s) · RF ${meta.replication_factor} · ${meta.consistency} · ${meta.durable ? 'durable log' : 'in-memory'}`
        : `Stream in ${state.namespace}`,
      [
        copyCliButton(
          state.streamTab === 'shards'
            ? `felixctl inspect shard ${state.selectedStream}`
            : `felixctl sub ${state.selectedStream} --from ${state.tailFrom || 'earliest'}`,
        ),
        el('button', {
          type: 'button',
          class: 'btn',
          text: 'All streams',
          onClick: () => navigate('streams', { stream: null }),
        }),
      ],
    ),
  );

  main.appendChild(
    el('div', { class: 'tabbar', role: 'tablist' }, [
      el('button', {
        type: 'button',
        class: state.streamTab === 'tail' ? 'on' : '',
        text: 'Live tail & publish',
        onClick: () => navigate('streams', { stream: state.selectedStream, tab: 'tail' }),
      }),
      el('button', {
        type: 'button',
        class: state.streamTab === 'history' ? 'on' : '',
        text: 'History & time lookup',
        onClick: () => navigate('streams', { stream: state.selectedStream, tab: 'history' }),
      }),
      el('button', {
        type: 'button',
        class: state.streamTab === 'shards' ? 'on' : '',
        text: 'Shards & Raft',
        onClick: () => navigate('streams', { stream: state.selectedStream, tab: 'shards' }),
      }),
      el('button', {
        type: 'button',
        class: state.streamTab === 'settings' ? 'on' : '',
        text: 'Settings',
        onClick: () => navigate('streams', { stream: state.selectedStream, tab: 'settings' }),
      }),
    ]),
  );

  if (state.streamTab === 'tail') renderStreamTail(main, meta);
  else if (state.streamTab === 'history') renderStreamHistory(main, meta);
  else if (state.streamTab === 'shards') {
    if (state.selectedShardInspect) main.appendChild(renderInspectPanel(state.selectedShardInspect));
    else main.appendChild(el('div', { class: 'panel', text: 'Loading shard inspection...' }));
  } else {
    main.appendChild(
      el('div', { class: 'panel' }, [
        el('div', { class: 'panel-head' }, [el('h2', { class: 'panel-title', text: 'Stream metadata' })]),
        el('pre', { class: 'code', text: JSON.stringify(meta || { stream: state.selectedStream }, null, 2) }),
      ]),
    );
  }
}

function startTail() {
  stopTail(false);
  const ns = encodeURIComponent(state.namespace);
  const stream = encodeURIComponent(state.selectedStream);
  const params = new URLSearchParams({ from: state.tailFrom || 'latest' });
  if (state.tailShard !== '') params.set('shard', state.tailShard);
  const src = new EventSource(`/api/streams/${ns}/${stream}/tail?${params.toString()}`);
  state.tailSource = src;
  state.tailStatus = 'connecting';
  src.addEventListener('status', (ev) => {
    try {
      const data = JSON.parse(ev.data);
      state.tailStatus = data.state || 'live';
    } catch {
      state.tailStatus = 'live';
    }
    if (state.page === 'streams' && state.streamTab === 'tail') renderPage();
  });
  src.addEventListener('record', (ev) => {
    try {
      const rec = JSON.parse(ev.data);
      state.tailRecords.unshift(rec);
      if (state.tailRecords.length > 200) state.tailRecords.pop();
      state.tailStatus = 'live';
      if (state.page === 'streams' && state.streamTab === 'tail') renderPage();
    } catch {
      // ignore malformed frame
    }
  });
  src.addEventListener('error', (ev) => {
    if (ev.data) {
      try {
        const d = JSON.parse(ev.data);
        state.tailStatus = `error: ${d.message || 'closed'}`;
      } catch {
        state.tailStatus = 'error';
      }
      stopTail(false);
    } else if (src.readyState === EventSource.CLOSED) {
      state.tailStatus = 'closed';
    }
    if (state.page === 'streams' && state.streamTab === 'tail') renderPage();
  });
  renderPage();
}

function renderStreamTail(main, meta) {
  const shardCount = meta?.shards || 1;
  const shardSel = el('select', {
    class: 'input sm',
    onChange: (e) => {
      state.tailShard = e.target.value;
    },
  }, [
    el('option', { value: '', text: 'All shards' }),
    ...Array.from({ length: shardCount }, (_, i) => el('option', { value: String(i), text: `Shard ${i}` })),
  ]);
  shardSel.value = state.tailShard;

  const fromInput = el('input', {
    class: 'input sm',
    value: state.tailFrom,
    placeholder: 'latest | earliest | offset',
    onInput: (e) => {
      state.tailFrom = e.target.value;
    },
  });

  const isRunning = Boolean(state.tailSource);
  const tailPanel = el('div', { class: 'panel flush' }, [
    el('div', { class: 'panel-head' }, [
      el('div', { class: 'actions' }, [
        el('h2', { class: 'panel-title', text: 'Live stream tail' }),
        stateDotWord(
          isRunning ? 'ok' : state.tailStatus.startsWith('error') ? 'bad' : 'dim',
          state.tailStatus,
        ),
      ]),
      el('div', { class: 'actions' }, [
        shardSel,
        fromInput,
        el('button', {
          type: 'button',
          class: `btn sm ${isRunning ? 'danger' : 'primary'}`,
          text: isRunning ? 'Stop tail' : 'Start tail',
          onClick: () => (isRunning ? stopTail(true) : startTail()),
        }),
        el('button', {
          type: 'button',
          class: 'btn sm',
          text: 'Clear',
          onClick: () => {
            state.tailRecords = [];
            state.tailSelected = null;
            renderPage();
          },
        }),
      ]),
    ]),
  ]);

  if (!state.tailRecords.length) {
    tailPanel.appendChild(
      el('div', { class: 'panel-head' }, [
        el('span', {
          class: 'muted sm',
          text: isRunning
            ? 'Listening for records over QUIC -> SSE...'
            : 'Click Start tail to stream records live, or publish a record on the right.',
        }),
      ]),
    );
  } else {
    const tbody = el('tbody');
    state.tailRecords.forEach((rec, idx) => {
      const preview = fmtPayload(rec);
      tbody.appendChild(
        el('tr', {
          class: `click ${state.tailSelected === idx ? 'sel' : ''}`.trim(),
          onClick: () => {
            state.tailSelected = idx;
            renderPage();
          },
        }, [
          el('td', { class: 'num', text: rec.offset !== null && rec.offset !== undefined ? String(rec.offset) : '-' }),
          el('td', { class: 'num', text: String(rec.shard ?? 0) }),
          el('td', { class: 'mono xs muted', text: fmtTime(rec.timestamp_ms) }),
          el('td', { class: 'mono xs', text: rec.publisher || '-' }),
          el('td', { class: 'mono ell', text: preview }),
          el('td', { class: 'num', text: `${rec.bytes} B` }),
        ]),
      );
    });
    tailPanel.appendChild(
      el('div', { class: 'scroll scroll-y' }, [
        el('table', { class: 'table dense sticky' }, [
          el('thead', {}, [
            el('tr', {}, [
              el('th', { class: 'num', text: 'Offset' }),
              el('th', { class: 'num', text: 'Sh' }),
              el('th', { text: 'Time' }),
              el('th', { text: 'Publisher' }),
              el('th', { text: 'Payload' }),
              el('th', { class: 'num', text: 'Size' }),
            ]),
          ]),
          tbody,
        ]),
      ]),
    );
  }

  // Publish composer panel
  const payloadEl = el('textarea', { class: 'input', placeholder: '{"event":"order.placed","id":42}' });
  const routingEl = el('input', { class: 'input sm', placeholder: 'optional routing key' });
  const recKeyEl = el('input', { class: 'input sm', placeholder: 'optional record key' });
  const headerEl = el('input', { class: 'input sm', placeholder: 'name=value (optional)' });
  const pubMsg = el('div', { class: 'xs muted' });

  const publishPanel = el('div', { class: 'panel' }, [
    el('div', { class: 'panel-head' }, [
      el('h2', { class: 'panel-title', text: 'Publish record' }),
      el('span', { class: 'panel-meta mono', text: `${state.namespace}/${state.selectedStream}` }),
    ]),
    el('form', {
      class: 'field-grid',
      onSubmit: async (e) => {
        e.preventDefault();
        pubMsg.textContent = 'Publishing...';
        pubMsg.className = 'xs muted';
        const headers = [];
        if (headerEl.value.trim()) {
          const idx = headerEl.value.indexOf('=');
          if (idx > 0) {
            headers.push({ name: headerEl.value.slice(0, idx).trim(), value: headerEl.value.slice(idx + 1).trim() });
          }
        }
        try {
          const res = await apiMutate(
            'POST',
            `/api/streams/${encodeURIComponent(state.namespace)}/${encodeURIComponent(state.selectedStream)}/publish`,
            {
              payload: payloadEl.value,
              encoding: 'utf8',
              routing_key: routingEl.value.trim() || null,
              record_key: recKeyEl.value.trim() || null,
              headers,
              ack: 'per_message',
            },
          );
          pubMsg.textContent =
            res.offset !== null && res.offset !== undefined
              ? `Published at offset ${res.offset} (${res.bytes} B)`
              : `Accepted (${res.bytes} B)`;
          pubMsg.className = 'xs good';
        } catch (err) {
          pubMsg.textContent = err.message;
          pubMsg.className = 'xs bad';
        }
      },
    }, [
      el('div', { class: 'setting' }, [el('label', { text: 'Payload (UTF-8)' }), payloadEl]),
      el('div', { class: 'field-row' }, [
        el('div', { class: 'setting' }, [el('label', { text: 'Routing key' }), routingEl]),
        el('div', { class: 'setting' }, [el('label', { text: 'Record key' }), recKeyEl]),
      ]),
      el('div', { class: 'setting' }, [el('label', { text: 'Header (key=value)' }), headerEl]),
      el('div', { class: 'actions' }, [
        el('button', { type: 'submit', class: 'btn primary', text: 'Publish' }),
        pubMsg,
      ]),
    ]),
  ]);

  main.appendChild(el('div', { class: 'cols' }, [tailPanel, publishPanel]));

  if (state.tailSelected !== null && state.tailRecords[state.tailSelected]) {
    const rec = state.tailRecords[state.tailSelected];
    main.appendChild(
      el('div', { class: 'panel' }, [
        el('div', { class: 'panel-head' }, [
          el('h2', { class: 'panel-title', text: `Record detail (shard ${rec.shard}, offset ${rec.offset ?? '-'})` }),
          el('span', { class: 'panel-meta mono', text: fmtIso(rec.timestamp_ms) }),
        ]),
        el('dl', { class: 'kv' }, [
          el('dt', { text: 'Publisher' }),
          el('dd', { class: 'mono', text: rec.publisher || '-' }),
          el('dt', { text: 'Record key' }),
          el('dd', { class: 'mono', text: rec.key_utf8 || rec.key_b64 || '-' }),
          el('dt', { text: 'Headers' }),
          el(
            'dd',
            { class: 'mono' },
            rec.headers?.length
              ? rec.headers.map((h) => `${h.name}=${h.value_utf8 ?? h.value_b64}`).join(', ')
              : '-',
          ),
        ]),
        el('pre', { class: 'code', text: prettyPayload(fmtPayload(rec)) }),
      ]),
    );
  }
}

async function loadHistoryPage(shard, from) {
  state.historyShard = shard;
  state.historyFrom = from;
  state.historyPage = { loading: true };
  renderPage();
  try {
    const ns = encodeURIComponent(state.namespace);
    const stream = encodeURIComponent(state.selectedStream);
    const data = await apiGet(`/api/streams/${ns}/${stream}/read?shard=${shard}&from=${from}&limit=50`);
    state.historyPage = { loading: false, ...data };
  } catch (err) {
    state.historyPage = { loading: false, error: err.message };
  }
  renderPage();
}

function renderStreamHistory(main, meta) {
  const shardCount = meta?.shards || 1;
  const shardSel = el('select', { class: 'input sm' }, Array.from({ length: shardCount }, (_, i) => el('option', { value: String(i), text: `Shard ${i}` })));
  shardSel.value = String(state.historyShard);
  const fromInput = el('input', { class: 'input sm', type: 'number', min: '0', value: String(state.historyFrom) });
  const timeInput = el('input', { class: 'input sm', type: 'datetime-local' });
  const timeMsg = el('span', { class: 'xs muted' });

  main.appendChild(
    el('div', { class: 'panel' }, [
      el('div', { class: 'toolbar' }, [
        shardSel,
        fromInput,
        el('button', {
          type: 'button',
          class: 'btn primary sm',
          text: 'Read page',
          onClick: () => loadHistoryPage(Number(shardSel.value) || 0, Math.max(0, Number(fromInput.value) || 0)),
        }),
        state.historyPage?.next_offset !== undefined
          ? el('button', {
              type: 'button',
              class: 'btn sm',
              text: `Next (${state.historyPage.next_offset})`,
              onClick: () => loadHistoryPage(Number(shardSel.value) || 0, state.historyPage.next_offset),
            })
          : null,
        timeInput,
        el('button', {
          type: 'button',
          class: 'btn sm',
          text: 'Jump to time',
          onClick: async () => {
            if (!timeInput.value) return;
            const ms = new Date(timeInput.value).getTime();
            if (Number.isNaN(ms)) return;
            try {
              const ns = encodeURIComponent(state.namespace);
              const stream = encodeURIComponent(state.selectedStream);
              const res = await apiGet(`/api/streams/${ns}/${stream}/offset-for-time?shard=${Number(shardSel.value) || 0}&at_ms=${ms}`);
              if (res.offset !== null && res.offset !== undefined) {
                loadHistoryPage(Number(shardSel.value) || 0, res.offset);
              } else {
                timeMsg.textContent = 'No record at or after that time yet.';
              }
            } catch (err) {
              timeMsg.textContent = err.message;
            }
          },
        }),
        timeMsg,
      ]),
    ]),
  );

  const page = state.historyPage;
  if (!page) {
    main.appendChild(el('div', { class: 'panel', text: 'Click Read page to inspect committed durable records.' }));
    return;
  }
  if (page.loading) {
    main.appendChild(el('div', { class: 'panel', text: 'Reading durable log page...' }));
    return;
  }
  if (page.error) {
    main.appendChild(el('div', { class: 'callout', text: page.error }));
    return;
  }
  const records = page.records || [];
  const panel = el('div', { class: 'panel flush' }, [
    el('div', { class: 'panel-head' }, [
      el('h2', { class: 'panel-title', text: `Shard ${page.shard} from offset ${page.from}` }),
      el('span', { class: 'panel-meta mono', text: `${records.length} record(s) · next offset ${page.next_offset}` }),
    ]),
  ]);
  if (!records.length) {
    panel.appendChild(el('div', { class: 'panel-head' }, [el('span', { class: 'muted sm', text: 'No records at or after this offset.' })]));
  } else {
    const tbody = el('tbody');
    for (const r of records) {
      tbody.appendChild(
        el('tr', {}, [
          el('td', { class: 'num', text: String(r.offset) }),
          el('td', { class: 'mono xs muted', text: fmtTime(r.timestamp_ms) }),
          el('td', { class: 'mono xs', text: r.publisher || '-' }),
          el('td', { class: 'mono ell', text: fmtPayload(r) }),
          el('td', { class: 'num', text: `${r.bytes} B` }),
        ]),
      );
    }
    panel.appendChild(
      el('div', { class: 'scroll scroll-y' }, [
        el('table', { class: 'table dense sticky' }, [
          el('thead', {}, [
            el('tr', {}, [
              el('th', { class: 'num', text: 'Offset' }),
              el('th', { text: 'Time' }),
              el('th', { text: 'Publisher' }),
              el('th', { text: 'Payload' }),
              el('th', { class: 'num', text: 'Size' }),
            ]),
          ]),
          tbody,
        ]),
      ]),
    );
  }
  main.appendChild(panel);
}

function renderCaches(main) {
  const caches = state.overview?.caches || [];
  if (!state.selectedCache) {
    main.appendChild(
      pageHeader(
        [{ label: 'Data plane', onClick: () => navigate('overview') }, { label: 'Caches' }],
        `Caches in ${state.namespace}`,
        'Log-backed key/value projections with TTL expiry, compare-and-set versions, counters and gap-free watches.',
      ),
    );
    const panel = el('div', { class: 'panel flush' }, [
      el('div', { class: 'panel-head' }, [
        el('h2', { class: 'panel-title', text: 'Caches' }),
        el('span', { class: 'panel-meta', text: `${caches.length} in ${state.namespace}` }),
      ]),
    ]);
    const filtered = caches.filter((c) => matchesSearch(`${c.cache} ${c.consistency}`, 'cache'));
    if (!filtered.length) {
      panel.appendChild(el('div', { class: 'panel-head' }, [el('span', { class: 'muted sm', text: 'No caches in this namespace.' })]));
    } else {
      const tbody = el('tbody');
      for (const c of filtered) {
        tbody.appendChild(
          el('tr', {
            class: 'click',
            onClick: () => navigate('caches', { cache: c.cache, tab: 'keys' }),
          }, [
            el('td', { class: 'mono strong', text: c.cache }),
            el('td', { class: 'num', text: String(c.shards) }),
            el('td', { class: 'num', text: String(c.replication_factor) }),
            el('td', {}, [chip(c.consistency || '-', c.consistency === 'Quorum' ? 'ok' : '')]),
          ]),
        );
      }
      panel.appendChild(
        el('div', { class: 'scroll' }, [
          el('table', { class: 'table dense sticky' }, [
            el('thead', {}, [
              el('tr', {}, [
                el('th', { text: 'Cache' }),
                el('th', { class: 'num', text: 'Shards' }),
                el('th', { class: 'num', text: 'RF' }),
                el('th', { text: 'Consistency' }),
              ]),
            ]),
            tbody,
          ]),
        ]),
      );
    }
    main.appendChild(panel);
    return;
  }

  const meta = caches.find((c) => c.cache === state.selectedCache);
  main.appendChild(
    pageHeader(
      [
        { label: 'Caches', onClick: () => navigate('caches', { cache: null }) },
        { label: state.namespace },
        { label: state.selectedCache },
      ],
      state.selectedCache,
      meta ? `${meta.shards} shard(s) · RF ${meta.replication_factor} · ${meta.consistency}` : `Cache in ${state.namespace}`,
      [
        copyCliButton(
          state.cacheTab === 'watch'
            ? `felixctl cache watch ${state.selectedCache}`
            : state.cacheTab === 'shards'
              ? `felixctl inspect shard ${state.selectedCache} --cache`
              : `felixctl cache get ${state.selectedCache} ${state.cacheReadKey || '<key>'}`,
        ),
        el('button', {
          type: 'button',
          class: 'btn',
          text: 'All caches',
          onClick: () => navigate('caches', { cache: null }),
        }),
      ],
    ),
  );

  main.appendChild(
    el('div', { class: 'tabbar', role: 'tablist' }, [
      el('button', {
        type: 'button',
        class: state.cacheTab === 'keys' ? 'on' : '',
        text: 'Keys & CAS',
        onClick: () => navigate('caches', { cache: state.selectedCache, tab: 'keys' }),
      }),
      el('button', {
        type: 'button',
        class: state.cacheTab === 'watch' ? 'on' : '',
        text: 'Live watch',
        onClick: () => navigate('caches', { cache: state.selectedCache, tab: 'watch' }),
      }),
      el('button', {
        type: 'button',
        class: state.cacheTab === 'counters' ? 'on' : '',
        text: 'Counters',
        onClick: () => navigate('caches', { cache: state.selectedCache, tab: 'counters' }),
      }),
      el('button', {
        type: 'button',
        class: state.cacheTab === 'shards' ? 'on' : '',
        text: 'Shards & Raft',
        onClick: () => navigate('caches', { cache: state.selectedCache, tab: 'shards' }),
      }),
    ]),
  );

  if (state.cacheTab === 'keys') renderCacheKeys(main);
  else if (state.cacheTab === 'watch') renderCacheWatch(main);
  else if (state.cacheTab === 'counters') renderCacheCounters(main);
  else if (state.selectedShardInspect) main.appendChild(renderInspectPanel(state.selectedShardInspect));
}

function renderCacheKeys(main) {
  const getKeyInput = el('input', {
    class: 'input',
    value: state.cacheReadKey,
    placeholder: 'feature/dark-mode',
    onInput: (e) => {
      state.cacheReadKey = e.target.value;
    },
  });
  const readPanel = el('div', { class: 'panel' }, [
    el('div', { class: 'panel-head' }, [
      el('h2', { class: 'panel-title', text: 'Read key (versioned)' }),
    ]),
    el('form', {
      class: 'toolbar',
      onSubmit: async (e) => {
        e.preventDefault();
        if (!getKeyInput.value.trim()) return;
        const ns = encodeURIComponent(state.namespace);
        const cache = encodeURIComponent(state.selectedCache);
        try {
          state.cacheReadResult = await apiGet(`/api/caches/${ns}/${cache}/key?key=${encodeURIComponent(getKeyInput.value.trim())}`);
        } catch (err) {
          state.cacheReadResult = { error: err.message };
        }
        renderPage();
      },
    }, [
      getKeyInput,
      el('button', { type: 'submit', class: 'btn primary', text: 'Get' }),
    ]),
  ]);

  const res = state.cacheReadResult;
  if (res) {
    if (res.error) {
      readPanel.appendChild(el('div', { class: 'callout', text: res.error }));
    } else if (!res.found) {
      readPanel.appendChild(el('div', { class: 'callout calm', text: `Key "${res.key}" is not set.` }));
    } else {
      readPanel.appendChild(
        el('div', { class: 'field-grid' }, [
          el('div', { class: 'actions' }, [
            chip(`version ${res.version}`, 'accent'),
            chip(`${res.bytes} B`, 'cyan'),
            el('button', {
              type: 'button',
              class: 'btn sm danger',
              text: 'Delete key',
              onClick: async () => {
                const ns = encodeURIComponent(state.namespace);
                const cache = encodeURIComponent(state.selectedCache);
                await apiMutate('DELETE', `/api/caches/${ns}/${cache}/key?key=${encodeURIComponent(res.key)}`);
                state.cacheReadResult = { found: false, key: res.key };
                renderPage();
              },
            }),
          ]),
          el('pre', { class: 'code', text: prettyPayload(fmtPayload(res)) }),
        ]),
      );
    }
  }

  // Write / CAS form
  const putKeyEl = el('input', { class: 'input sm', value: state.cacheReadKey, placeholder: 'key' });
  const putValEl = el('textarea', {
    class: 'input',
    value: res?.found ? fmtPayload(res) : '',
    placeholder: '{"enabled":true}',
  });
  const ttlEl = el('input', { class: 'input sm', type: 'number', min: '0', placeholder: 'optional TTL (ms)' });
  const casModeEl = el('select', { class: 'input sm' }, [
    el('option', { value: 'none', text: 'Unconditional put' }),
    el('option', { value: 'absent', text: 'CAS: only if absent (lease/create)' }),
    el('option', { value: 'version', text: 'CAS: only at expected version' }),
  ]);
  const casVerEl = el('input', {
    class: 'input sm',
    type: 'number',
    min: '0',
    value: res?.found && res.version !== undefined ? String(res.version) : '',
    placeholder: 'expected version',
  });
  const writeMsg = el('span', { class: 'xs muted' });

  const writePanel = el('div', { class: 'panel' }, [
    el('div', { class: 'panel-head' }, [
      el('h2', { class: 'panel-title', text: 'Put / compare-and-set' }),
    ]),
    el('form', {
      class: 'field-grid',
      onSubmit: async (e) => {
        e.preventDefault();
        const key = putKeyEl.value.trim();
        if (!key) return;
        writeMsg.textContent = 'Writing...';
        writeMsg.className = 'xs muted';
        const body = {
          value: putValEl.value,
          encoding: 'utf8',
          ttl_ms: ttlEl.value ? Number(ttlEl.value) : null,
        };
        if (casModeEl.value === 'absent') body.if_absent = true;
        if (casModeEl.value === 'version' && casVerEl.value !== '') {
          body.expected_version = Number(casVerEl.value);
        }
        try {
          const ns = encodeURIComponent(state.namespace);
          const cache = encodeURIComponent(state.selectedCache);
          const out = await apiMutate('PUT', `/api/caches/${ns}/${cache}/key?key=${encodeURIComponent(key)}`, body);
          if (out.applied === false) {
            writeMsg.textContent = `CAS conflict: current version is ${out.version ?? 'absent'}`;
            writeMsg.className = 'xs warn';
          } else {
            writeMsg.textContent =
              out.version !== undefined && out.version !== null
                ? `Written at version ${out.version} (${out.bytes} B)`
                : `Written (${out.bytes} B)`;
            writeMsg.className = 'xs good';
            state.cacheReadKey = key;
          }
        } catch (err) {
          writeMsg.textContent = err.message;
          writeMsg.className = 'xs bad';
        }
      },
    }, [
      el('div', { class: 'field-row' }, [
        el('div', { class: 'setting' }, [el('label', { text: 'Key' }), putKeyEl]),
        el('div', { class: 'setting' }, [el('label', { text: 'TTL (ms)' }), ttlEl]),
      ]),
      el('div', { class: 'setting' }, [el('label', { text: 'Value (UTF-8)' }), putValEl]),
      el('div', { class: 'field-row' }, [
        el('div', { class: 'setting' }, [el('label', { text: 'Precondition' }), casModeEl]),
        el('div', { class: 'setting' }, [el('label', { text: 'Expected version' }), casVerEl]),
      ]),
      el('div', { class: 'actions' }, [
        el('button', { type: 'submit', class: 'btn primary', text: 'Write key' }),
        writeMsg,
      ]),
    ]),
  ]);

  main.appendChild(el('div', { class: 'cols-even' }, [readPanel, writePanel]));
}

function startWatch() {
  stopWatch(false);
  const ns = encodeURIComponent(state.namespace);
  const cache = encodeURIComponent(state.selectedCache);
  const params = new URLSearchParams({ retained: state.watchRetained ? 'true' : 'false' });
  if (state.watchMode === 'key') params.set('key', state.watchFilter);
  else params.set('prefix', state.watchFilter);
  const src = new EventSource(`/api/caches/${ns}/${cache}/watch?${params.toString()}`);
  state.watchSource = src;
  state.watchStatus = 'connecting';
  src.addEventListener('status', (ev) => {
    try {
      const d = JSON.parse(ev.data);
      state.watchStatus = d.state || 'watching';
    } catch {
      state.watchStatus = 'watching';
    }
    if (state.page === 'caches' && state.cacheTab === 'watch') renderPage();
  });
  src.addEventListener('change', (ev) => {
    try {
      const ch = JSON.parse(ev.data);
      state.watchEvents.unshift({ ...ch, seen_ms: Date.now() });
      if (state.watchEvents.length > 200) state.watchEvents.pop();
      state.watchStatus = 'watching';
      if (state.page === 'caches' && state.cacheTab === 'watch') renderPage();
    } catch {
      // ignore
    }
  });
  src.addEventListener('error', (ev) => {
    if (ev.data) {
      try {
        const d = JSON.parse(ev.data);
        state.watchStatus = `error: ${d.message || 'closed'}`;
      } catch {
        state.watchStatus = 'error';
      }
      stopWatch(false);
    }
    if (state.page === 'caches' && state.cacheTab === 'watch') renderPage();
  });
  renderPage();
}

function renderCacheWatch(main) {
  const modeSel = el('select', {
    class: 'input sm',
    onChange: (e) => {
      state.watchMode = e.target.value;
    },
  }, [
    el('option', { value: 'prefix', text: 'Prefix watch (all shards)' }),
    el('option', { value: 'key', text: 'Exact key watch' }),
  ]);
  modeSel.value = state.watchMode;
  const filterIn = el('input', {
    class: 'input sm',
    value: state.watchFilter,
    placeholder: 'prefix or key (empty = all keys)',
    onInput: (e) => {
      state.watchFilter = e.target.value;
    },
  });
  const isWatching = Boolean(state.watchSource);

  const panel = el('div', { class: 'panel flush' }, [
    el('div', { class: 'panel-head' }, [
      el('div', { class: 'actions' }, [
        el('h2', { class: 'panel-title', text: 'Gap-free cache watch' }),
        stateDotWord(
          isWatching ? 'ok' : state.watchStatus.startsWith('error') ? 'bad' : 'dim',
          state.watchStatus,
        ),
      ]),
      el('div', { class: 'actions' }, [
        modeSel,
        filterIn,
        el('label', { class: 'check-label' }, [
          el('input', {
            type: 'checkbox',
            checked: state.watchRetained,
            onChange: (e) => {
              state.watchRetained = e.target.checked;
            },
          }),
          el('span', { class: 'xs', text: 'Retained' }),
        ]),
        el('button', {
          type: 'button',
          class: `btn sm ${isWatching ? 'danger' : 'primary'}`,
          text: isWatching ? 'Stop watch' : 'Start watch',
          onClick: () => (isWatching ? stopWatch(true) : startWatch()),
        }),
        el('button', {
          type: 'button',
          class: 'btn sm',
          text: 'Clear',
          onClick: () => {
            state.watchEvents = [];
            renderPage();
          },
        }),
      ]),
    ]),
  ]);

  if (!state.watchEvents.length) {
    panel.appendChild(
      el('div', { class: 'panel-head' }, [
        el('span', {
          class: 'muted sm',
          text: isWatching
            ? 'Watching cache changes in real time...'
            : 'Start a retained watch to receive current values followed by every change with no gap.',
        }),
      ]),
    );
  } else {
    const tbody = el('tbody');
    for (const ev of state.watchEvents) {
      tbody.appendChild(
        el('tr', {}, [
          el('td', { class: 'mono xs muted', text: fmtTime(ev.seen_ms) }),
          el('td', {}, [chip(ev.op, ev.op === 'put' ? 'ok' : 'danger')]),
          el('td', { class: 'mono strong', text: ev.key }),
          el('td', { class: 'num', text: String(ev.offset ?? '-') }),
          el('td', { class: 'num', text: ev.shard !== null && ev.shard !== undefined ? String(ev.shard) : '-' }),
          el('td', { class: 'mono ell', text: ev.op === 'put' ? fmtPayload(ev) : '(deleted)' }),
        ]),
      );
    }
    panel.appendChild(
      el('div', { class: 'scroll scroll-y' }, [
        el('table', { class: 'table dense sticky' }, [
          el('thead', {}, [
            el('tr', {}, [
              el('th', { text: 'Seen' }),
              el('th', { text: 'Op' }),
              el('th', { text: 'Key' }),
              el('th', { class: 'num', text: 'Offset' }),
              el('th', { class: 'num', text: 'Sh' }),
              el('th', { text: 'Value' }),
            ]),
          ]),
          tbody,
        ]),
      ]),
    );
  }
  main.appendChild(panel);
}

function renderCacheCounters(main) {
  const keyIn = el('input', {
    class: 'input',
    value: state.counterKey,
    placeholder: 'page-views',
    onInput: (e) => {
      state.counterKey = e.target.value;
    },
  });
  const deltaIn = el('input', { class: 'input sm', type: 'number', value: '1' });
  const msg = el('span', { class: 'xs muted' });

  const applyDelta = async (delta) => {
    const key = keyIn.value.trim();
    if (!key) return;
    try {
      const ns = encodeURIComponent(state.namespace);
      const cache = encodeURIComponent(state.selectedCache);
      const res = await apiMutate('POST', `/api/caches/${ns}/${cache}/counter?key=${encodeURIComponent(key)}`, { delta });
      state.counterKey = key;
      state.counterValue = res;
      renderPage();
    } catch (err) {
      msg.textContent = err.message;
      msg.className = 'xs bad';
    }
  };

  const readCounter = async () => {
    const key = keyIn.value.trim();
    if (!key) return;
    try {
      const ns = encodeURIComponent(state.namespace);
      const cache = encodeURIComponent(state.selectedCache);
      state.counterKey = key;
      state.counterValue = await apiGet(`/api/caches/${ns}/${cache}/counter?key=${encodeURIComponent(key)}`);
      renderPage();
    } catch (err) {
      msg.textContent = err.message;
      msg.className = 'xs bad';
    }
  };

  const panel = el('div', { class: 'panel' }, [
    el('div', { class: 'panel-head' }, [
      el('h2', { class: 'panel-title', text: 'Durable log-folded counters' }),
      el('span', { class: 'panel-meta', text: 'Deltas folded into a replicated sum' }),
    ]),
    el('div', { class: 'toolbar' }, [
      keyIn,
      el('button', { type: 'button', class: 'btn primary', text: 'Read sum', onClick: readCounter }),
      el('button', { type: 'button', class: 'btn', text: '-1', onClick: () => applyDelta(-1) }),
      el('button', { type: 'button', class: 'btn', text: '+1', onClick: () => applyDelta(1) }),
      el('button', { type: 'button', class: 'btn', text: '+10', onClick: () => applyDelta(10) }),
      deltaIn,
      el('button', { type: 'button', class: 'btn', text: 'Add delta', onClick: () => applyDelta(Number(deltaIn.value) || 0) }),
      msg,
    ]),
  ]);

  if (state.counterValue) {
    panel.appendChild(
      el('div', { class: 'kpi' }, [
        el('span', { class: 'label mono', text: `${state.selectedCache}/${state.counterValue.key}` }),
        el('div', { class: 'stat-value', text: String(state.counterValue.value) }),
        el('span', { class: 'kpi-sub', text: 'Current folded sum' }),
      ]),
    );
  }
  main.appendChild(panel);
}

async function loadGroupDescribe() {
  if (!state.groupStream || !state.groupName.trim()) return;
  state.groupData = { loading: true };
  state.groupInspectedRecord = null;
  renderPage();
  try {
    const ns = encodeURIComponent(state.namespace);
    const stream = encodeURIComponent(state.groupStream);
    const group = encodeURIComponent(state.groupName.trim());
    state.groupData = await apiGet(`/api/groups/${ns}/${stream}/${group}`);
  } catch (err) {
    state.groupData = { error: err.message };
  }
  renderPage();
}

function renderQueues(main) {
  const streams = (state.overview?.streams || []).filter((s) => s.durable);
  if (!state.groupStream && streams.length) {
    state.groupStream = streams[0].stream;
  }

  main.appendChild(
    pageHeader(
      [{ label: 'Data plane', onClick: () => navigate('overview') }, { label: 'Queues' }],
      'Consumer groups & dead letters',
      'Inspect per-shard cursors, lag, in-flight claims and dead-letter queues, with one-click redrive and discard.',
      [
        copyCliButton(
          `felixctl group describe ${state.groupStream || '<stream>'} ${state.groupName || 'workers'}`,
        ),
      ],
    ),
  );

  const streamSel = el('select', {
    class: 'input sm',
    onChange: (e) => {
      state.groupStream = e.target.value;
    },
  }, streams.length
    ? streams.map((s) => el('option', { value: s.stream, text: s.stream }))
    : [el('option', { value: '', text: 'No durable streams' })]);
  streamSel.value = state.groupStream;

  const groupIn = el('input', {
    class: 'input sm',
    value: state.groupName,
    placeholder: 'group name (e.g. workers)',
    onInput: (e) => {
      state.groupName = e.target.value;
    },
  });
  const posSel = el('select', { class: 'input sm' }, [
    el('option', { value: 'earliest', text: 'earliest' }),
    el('option', { value: 'latest', text: 'latest' }),
  ]);
  const grpMsg = el('span', { class: 'xs muted' });

  main.appendChild(
    el('div', { class: 'panel' }, [
      el('div', { class: 'toolbar' }, [
        streamSel,
        groupIn,
        el('button', { type: 'button', class: 'btn primary sm', text: 'Describe', onClick: loadGroupDescribe }),
        posSel,
        el('button', {
          type: 'button',
          class: 'btn sm',
          text: 'Create group',
          onClick: async () => {
            if (!state.groupStream || !state.groupName.trim()) return;
            try {
              const ns = encodeURIComponent(state.namespace);
              await apiMutate(
                'POST',
                `/api/groups/${ns}/${encodeURIComponent(state.groupStream)}/${encodeURIComponent(state.groupName.trim())}/create`,
                { from: posSel.value },
              );
              await loadGroupDescribe();
            } catch (err) {
              grpMsg.textContent = err.message;
              grpMsg.className = 'xs bad';
            }
          },
        }),
        el('button', {
          type: 'button',
          class: 'btn sm',
          text: 'Seek cursor',
          onClick: async () => {
            if (!state.groupStream || !state.groupName.trim()) return;
            try {
              const ns = encodeURIComponent(state.namespace);
              await apiMutate(
                'POST',
                `/api/groups/${ns}/${encodeURIComponent(state.groupStream)}/${encodeURIComponent(state.groupName.trim())}/seek`,
                { from: posSel.value },
              );
              await loadGroupDescribe();
            } catch (err) {
              grpMsg.textContent = err.message;
              grpMsg.className = 'xs bad';
            }
          },
        }),
        grpMsg,
      ]),
    ]),
  );

  const gd = state.groupData;
  if (!gd) {
    main.appendChild(el('div', { class: 'panel', text: 'Pick a durable stream and consumer group name, then click Describe.' }));
    return;
  }
  if (gd.loading) {
    main.appendChild(el('div', { class: 'panel', text: 'Describing consumer group across shards...' }));
    return;
  }
  if (gd.error) {
    main.appendChild(el('div', { class: 'callout', text: gd.error }));
    return;
  }

  const tbody = el('tbody');
  const dlRows = [];
  for (const sh of gd.shards || []) {
    const tail = Math.max(1, sh.tail || 1);
    const pct = Math.min(100, Math.round(((sh.lag || 0) / tail) * 100));
    tbody.appendChild(
      el('tr', {}, [
        el('td', { class: 'num', text: String(sh.shard) }),
        el('td', { class: 'num', text: sh.committed !== null && sh.committed !== undefined ? String(sh.committed) : '(unset)' }),
        el('td', { class: 'num', text: String(sh.tail) }),
        el('td', { class: 'num', text: String(sh.lag) }),
        el('td', {}, [el('progress', { class: sh.lag > 0 ? 'bar-meter warn' : 'bar-meter', max: '100', value: String(pct) })]),
        el('td', { class: 'num', text: String(sh.in_flight) }),
        el('td', { class: 'num', text: String(sh.owed) }),
        el('td', { class: `num ${sh.dead_letters_count > 0 ? 'bad' : ''}`.trim(), text: String(sh.dead_letters_count) }),
        el('td', {}, [chip(sh.claims, sh.claims === 'durable' ? 'accent' : '')]),
      ]),
    );
    for (const off of sh.dead_letters || []) {
      dlRows.push({ shard: sh.shard, offset: off });
    }
  }

  main.appendChild(
    el('div', { class: 'panel flush' }, [
      el('div', { class: 'panel-head' }, [
        el('h2', { class: 'panel-title', text: `${gd.namespace}/${gd.stream} · group ${gd.group}` }),
        el('span', { class: 'panel-meta', text: `${(gd.shards || []).length} shard(s)` }),
      ]),
      el('div', { class: 'scroll' }, [
        el('table', { class: 'table dense sticky' }, [
          el('thead', {}, [
            el('tr', {}, [
              el('th', { class: 'num', text: 'Shard' }),
              el('th', { class: 'num', text: 'Committed' }),
              el('th', { class: 'num', text: 'Tail' }),
              el('th', { class: 'num', text: 'Lag' }),
              el('th', { text: 'Backlog' }),
              el('th', { class: 'num', text: 'In-flight' }),
              el('th', { class: 'num', text: 'Owed' }),
              el('th', { class: 'num', text: 'Dead letters' }),
              el('th', { text: 'Claims' }),
            ]),
          ]),
          tbody,
        ]),
      ]),
    ]),
  );

  // Dead-letter workbench
  const dlPanel = el('div', { class: 'panel flush' }, [
    el('div', { class: 'panel-head' }, [
      el('h2', { class: 'panel-title', text: 'Dead-letter workbench' }),
      el('span', { class: 'panel-meta', text: `${dlRows.length} record(s)` }),
    ]),
  ]);

  if (!dlRows.length) {
    dlPanel.appendChild(el('div', { class: 'panel-head' }, [el('span', { class: 'muted sm', text: 'No dead letters for this group.' })]));
  } else {
    const dlBody = el('tbody');
    for (const dl of dlRows) {
      dlBody.appendChild(
        el('tr', {}, [
          el('td', { class: 'mono strong', text: `${dl.shard}:${dl.offset}` }),
          el('td', {}, [
            el('div', { class: 'actions' }, [
              el('button', {
                type: 'button',
                class: 'btn sm',
                text: 'Inspect record',
                onClick: async () => {
                  const ns = encodeURIComponent(gd.namespace);
                  const stream = encodeURIComponent(gd.stream);
                  const page = await apiGet(`/api/streams/${ns}/${stream}/read?shard=${dl.shard}&from=${dl.offset}&limit=1`);
                  state.groupInspectedRecord = { shard: dl.shard, offset: dl.offset, record: (page.records || [])[0] || null };
                  renderPage();
                },
              }),
              el('button', {
                type: 'button',
                class: 'btn sm primary',
                text: 'Redrive',
                onClick: async () => {
                  const ns = encodeURIComponent(gd.namespace);
                  await apiMutate(
                    'POST',
                    `/api/groups/${ns}/${encodeURIComponent(gd.stream)}/${encodeURIComponent(gd.group)}/redrive`,
                    { shard: dl.shard, offset: dl.offset },
                  );
                  await loadGroupDescribe();
                },
              }),
              el('button', {
                type: 'button',
                class: 'btn sm danger',
                text: 'Discard',
                onClick: async () => {
                  const ns = encodeURIComponent(gd.namespace);
                  await apiMutate(
                    'POST',
                    `/api/groups/${ns}/${encodeURIComponent(gd.stream)}/${encodeURIComponent(gd.group)}/discard`,
                    { shard: dl.shard, offset: dl.offset },
                  );
                  await loadGroupDescribe();
                },
              }),
            ]),
          ]),
        ]),
      );
    }
    dlPanel.appendChild(
      el('div', { class: 'scroll' }, [
        el('table', { class: 'table dense sticky' }, [
          el('thead', {}, [
            el('tr', {}, [
              el('th', { text: 'Shard:Offset' }),
              el('th', { text: 'Actions' }),
            ]),
          ]),
          dlBody,
        ]),
      ]),
    );
  }
  main.appendChild(dlPanel);

  if (state.groupInspectedRecord) {
    const ir = state.groupInspectedRecord;
    main.appendChild(
      el('div', { class: 'panel' }, [
        el('div', { class: 'panel-head' }, [
          el('h2', { class: 'panel-title', text: `Dead-letter record ${ir.shard}:${ir.offset}` }),
        ]),
        ir.record
          ? el('pre', { class: 'code', text: prettyPayload(fmtPayload(ir.record)) })
          : el('p', { class: 'muted sm', text: 'Record was trimmed by retention.' }),
      ]),
    );
  }
}

async function loadRbac() {
  state.rbac = { loading: true };
  renderPage();
  try {
    state.rbac = { loading: false, ...(await apiGet('/api/rbac')) };
  } catch (err) {
    state.rbac = { loading: false, error: err.message };
  }
  renderPage();
}

function renderAccess(main) {
  const rbac = state.rbac;
  const tenant = rbac?.tenant || state.session?.tenant || '-';
  const policies = rbac?.policies || [];
  const groupings = rbac?.groupings || [];

  main.appendChild(
    pageHeader(
      [{ label: 'Governance', onClick: () => navigate('overview') }, { label: 'Access (RBAC)' }],
      `Access control for ${tenant}`,
      'Read-only view of tenant RBAC policies and role groupings enforced on both the control plane and brokers.',
      [
        copyCliButton('felixctl rbac policy ls && felixctl rbac grouping ls'),
        el('button', { type: 'button', class: 'btn', text: 'Refresh', onClick: loadRbac }),
      ],
    ),
  );

  if (!rbac || rbac.loading) {
    main.appendChild(el('div', { class: 'panel', text: 'Loading RBAC policies and role groupings...' }));
    return;
  }
  if (rbac.error) {
    main.appendChild(
      el('div', {
        class: 'callout calm',
        text: `Viewing tenant RBAC rules requires rbac.view:tenant:${tenant} on the control-plane token (${rbac.error})`,
      }),
    );
    return;
  }

  const filteredPolicies = policies.filter((p) =>
    matchesSearch(`${p.subject || ''} ${p.object || ''} ${p.action || ''}`, 'policy'),
  );
  const filteredGroupings = groupings.filter((g) =>
    matchesSearch(`${g.user || ''} ${g.role || ''}`, 'grouping'),
  );

  const policyPanel = el('div', { class: 'panel flush' }, [
    el('div', { class: 'panel-head' }, [
      el('h2', { class: 'panel-title', text: 'Policies' }),
      el('span', { class: 'panel-meta', text: `${filteredPolicies.length} of ${policies.length}` }),
    ]),
  ]);
  if (!filteredPolicies.length) {
    policyPanel.appendChild(
      el('div', { class: 'panel-head' }, [
        el('span', { class: 'muted sm', text: 'No policies match.' }),
      ]),
    );
  } else {
    const tbody = el('tbody');
    for (const p of filteredPolicies) {
      tbody.appendChild(
        el('tr', {}, [
          el('td', { class: 'mono strong', text: p.subject || '-' }),
          el('td', { class: 'mono ell', text: p.object || '-' }),
          el('td', {}, [chip(p.action || '-', 'accent')]),
        ]),
      );
    }
    policyPanel.appendChild(
      el('div', { class: 'scroll scroll-y' }, [
        el('table', { class: 'table dense sticky' }, [
          el('thead', {}, [
            el('tr', {}, [
              el('th', { text: 'Subject' }),
              el('th', { text: 'Object' }),
              el('th', { text: 'Action' }),
            ]),
          ]),
          tbody,
        ]),
      ]),
    );
  }

  const groupPanel = el('div', { class: 'panel flush' }, [
    el('div', { class: 'panel-head' }, [
      el('h2', { class: 'panel-title', text: 'Role groupings' }),
      el('span', { class: 'panel-meta', text: `${filteredGroupings.length} of ${groupings.length}` }),
    ]),
  ]);
  if (!filteredGroupings.length) {
    groupPanel.appendChild(
      el('div', { class: 'panel-head' }, [
        el('span', { class: 'muted sm', text: 'No role groupings match.' }),
      ]),
    );
  } else {
    const tbody = el('tbody');
    for (const g of filteredGroupings) {
      tbody.appendChild(
        el('tr', {}, [
          el('td', { class: 'mono strong', text: g.user || '-' }),
          el('td', {}, [chip(g.role || '-', 'cyan')]),
        ]),
      );
    }
    groupPanel.appendChild(
      el('div', { class: 'scroll scroll-y' }, [
        el('table', { class: 'table dense sticky' }, [
          el('thead', {}, [
            el('tr', {}, [
              el('th', { text: 'Principal / User' }),
              el('th', { text: 'Role' }),
            ]),
          ]),
          tbody,
        ]),
      ]),
    );
  }

  main.appendChild(el('div', { class: 'cols' }, [policyPanel, groupPanel]));
}

async function loadAudit() {
  state.audit = { loading: true };
  renderPage();
  try {
    state.audit = await apiGet('/api/audit?after=0&limit=100');
  } catch (err) {
    state.audit = { error: err.message };
  }
  renderPage();
}

function csvCell(value) {
  let s = String(value ?? '');
  // Neutralize spreadsheet formula prefixes (Mission Control invariant I9).
  if (/^[=+\-@\t\r]/.test(s)) s = `'${s}`;
  if (/[",\n\r]/.test(s)) s = `"${s.replace(/"/g, '""')}"`;
  return s;
}

function exportAuditCsv(records) {
  const header = ['seq', 'timestamp', 'principal', 'action', 'target', 'status'];
  const lines = [
    header.join(','),
    ...records.map((r) =>
      [r.seq, r.timestamp || r.timestamp_ms || '', r.principal || r.subject || '', r.action || r.method || '', r.target || r.path || '', r.status || r.outcome || '']
        .map(csvCell)
        .join(','),
    ),
  ];
  const blob = new Blob([lines.join('\n')], { type: 'text/csv;charset=utf-8' });
  const url = URL.createObjectURL(blob);
  const a = document.createElement('a');
  a.href = url;
  a.download = `felix-audit-${Date.now()}.csv`;
  a.click();
  URL.revokeObjectURL(url);
}

function renderAudit(main) {
  const records = state.audit?.records || [];
  main.appendChild(
    pageHeader(
      [{ label: 'Governance', onClick: () => navigate('overview') }, { label: 'Audit log' }],
      'Control-plane audit log',
      'Committed control-plane changes and refused requests, replicated through the metadata Raft log.',
      [
        copyCliButton('felixctl audit ls'),
        el('button', { type: 'button', class: 'btn', text: 'Refresh', onClick: loadAudit }),
        records.length
          ? el('button', { type: 'button', class: 'btn', text: 'Export CSV', onClick: () => exportAuditCsv(records) })
          : null,
      ],
    ),
  );

  if (!state.audit || state.audit.loading) {
    main.appendChild(el('div', { class: 'panel', text: 'Loading audit log...' }));
    return;
  }
  if (state.audit.error) {
    main.appendChild(
      el('div', { class: 'callout calm', text: `Reading the audit log requires audit.view:cluster:* on the control-plane token (${state.audit.error})` }),
    );
    return;
  }

  const filtered = records.filter((r) =>
    matchesSearch(`${r.seq} ${r.principal || r.subject || ''} ${r.action || r.method || ''} ${r.target || r.path || ''}`, 'audit'),
  );
  const panel = el('div', { class: 'panel flush' }, [
    el('div', { class: 'panel-head' }, [
      el('h2', { class: 'panel-title', text: 'Audit records' }),
      el('span', { class: 'panel-meta', text: `${filtered.length} shown` }),
    ]),
  ]);

  if (!filtered.length) {
    panel.appendChild(el('div', { class: 'panel-head' }, [el('span', { class: 'muted sm', text: 'No audit records.' })]));
  } else {
    const tbody = el('tbody');
    for (const r of filtered.slice().reverse()) {
      const ok = Number(r.status) < 400 || String(r.outcome).toLowerCase() === 'ok';
      tbody.appendChild(
        el('tr', {}, [
          el('td', { class: 'num', text: String(r.seq ?? '-') }),
          el('td', { class: 'mono xs muted', text: r.timestamp || fmtTime(r.timestamp_ms) }),
          el('td', { class: 'mono xs', text: r.principal || r.subject || '-' }),
          el('td', { class: 'mono', text: r.action || r.method || '-' }),
          el('td', { class: 'mono ell', text: r.target || r.path || '-' }),
          el('td', {}, [chip(String(r.status ?? r.outcome ?? '-'), ok ? 'ok' : 'danger')]),
        ]),
      );
    }
    panel.appendChild(
      el('div', { class: 'scroll scroll-y' }, [
        el('table', { class: 'table dense sticky' }, [
          el('thead', {}, [
            el('tr', {}, [
              el('th', { class: 'num', text: 'Seq' }),
              el('th', { text: 'Time' }),
              el('th', { text: 'Principal' }),
              el('th', { text: 'Action' }),
              el('th', { text: 'Target' }),
              el('th', { text: 'Status' }),
            ]),
          ]),
          tbody,
        ]),
      ]),
    );
  }
  main.appendChild(panel);
}

async function refreshActivity() {
  const data = await apiGet('/api/activity');
  state.activity = data.entries || [];
  renderActivityStrip();
}

function renderActivityStrip() {
  const entries = state.activity;
  const summary = $('activity-summary');
  const body = $('activity-body');
  clear(body);

  if (!entries.length) {
    summary.textContent = 'No writes yet in this session';
    return;
  }
  const latest = entries[0];
  summary.textContent = `${entries.length} action(s) · latest: ${latest.action} ${latest.target} (${latest.outcome})`;

  const tbody = el('tbody');
  for (const e of entries.slice(0, 50)) {
    const tone = e.outcome === 'ok' ? 'ok' : e.outcome === 'conflict' ? 'warn' : 'danger';
    tbody.appendChild(
      el('tr', {}, [
        el('td', { class: 'mono xs muted', text: fmtTime(e.timestamp_ms) }),
        el('td', { class: 'mono', text: e.action }),
        el('td', { class: 'mono ell', text: e.target }),
        el('td', {}, [chip(e.outcome, tone)]),
        el('td', { class: 'xs muted ell', text: e.detail }),
      ]),
    );
  }
  body.appendChild(
    el('table', { class: 'table dense' }, [
      el('thead', {}, [
        el('tr', {}, [
          el('th', { text: 'Time' }),
          el('th', { text: 'Action' }),
          el('th', { text: 'Target' }),
          el('th', { text: 'Outcome' }),
          el('th', { text: 'Detail' }),
        ]),
      ]),
      tbody,
    ]),
  );
}

async function refreshAll() {
  try {
    const [session, overview] = await Promise.all([
      apiGet('/api/session'),
      apiGet(`/api/overview?namespace=${encodeURIComponent(state.namespace)}`),
    ]);
    state.session = session;
    if (!state.namespace && session.default_namespace) {
      state.namespace = session.default_namespace;
    }
    state.overview = overview;
    state.lastUpdated = Date.now();
    updateTopBar();
    renderTree();
    renderPage();
  } catch (err) {
    const main = $('main');
    clear(main);
    main.appendChild(el('div', { class: 'callout', text: `Failed to reach console API: ${err.message}` }));
  }
}

function initTheme() {
  const saved = localStorage.getItem('felix_ui_theme') || 'dark';
  applyTheme(saved);
}

function applyTheme(theme) {
  if (theme === 'light') {
    document.documentElement.setAttribute('data-theme', 'light');
    $('theme-icon').textContent = 'L';
  } else {
    document.documentElement.removeAttribute('data-theme');
    $('theme-icon').textContent = 'D';
  }
  localStorage.setItem('felix_ui_theme', theme);
}

function bindEvents() {
  $('brand-home').addEventListener('click', () => navigate('overview'));
  $('refresh-btn').addEventListener('click', () => refreshAll());
  $('needs-chip').addEventListener('click', () => navigate('overview'));
  $('theme-toggle').addEventListener('click', () => {
    const isLight = document.documentElement.getAttribute('data-theme') === 'light';
    applyTheme(isLight ? 'dark' : 'light');
  });
  $('ns-select').addEventListener('change', (e) => {
    state.namespace = e.target.value;
    state.selectedStream = null;
    state.selectedCache = null;
    closeLiveStreams();
    refreshAll();
  });
  $('global-search').addEventListener('input', (e) => {
    state.search = e.target.value;
    renderTree();
    renderPage();
  });
  $('tree-toggle').addEventListener('click', () => {
    const c = $('console');
    c.dataset.tree = c.dataset.tree === 'open' ? 'closed' : 'open';
  });
  $('tree-close').addEventListener('click', () => {
    $('console').dataset.tree = 'closed';
  });
  $('scrim').addEventListener('click', () => {
    $('console').dataset.tree = 'closed';
  });
  $('activity-toggle').addEventListener('click', () => {
    const strip = $('activity-strip');
    const collapsed = strip.dataset.collapsed === 'true';
    strip.dataset.collapsed = collapsed ? 'false' : 'true';
    $('activity-toggle').textContent = collapsed ? 'Collapse' : 'Expand';
  });
  for (const btn of document.querySelectorAll('.nav-btn')) {
    btn.addEventListener('click', () => navigate(btn.dataset.page));
  }
  for (const btn of document.querySelectorAll('[data-tree-by]')) {
    btn.addEventListener('click', () => {
      state.treeBy = btn.dataset.treeBy;
      for (const b of document.querySelectorAll('[data-tree-by]')) {
        b.classList.toggle('on', b.dataset.treeBy === state.treeBy);
      }
      renderTree();
    });
  }
  window.addEventListener('keydown', (e) => {
    const tag = document.activeElement?.tagName;
    if (tag === 'INPUT' || tag === 'TEXTAREA' || tag === 'SELECT') {
      if (e.key === 'Escape') document.activeElement.blur();
      return;
    }
    if (e.key === '/') {
      e.preventDefault();
      $('global-search').focus();
    } else if (e.key === 'r' && !e.metaKey && !e.ctrlKey) {
      e.preventDefault();
      refreshAll();
    }
  });
  window.addEventListener('beforeunload', closeLiveStreams);
}

async function boot() {
  initTheme();
  bindEvents();
  try {
    const session = await apiGet('/api/session');
    state.session = session;
    state.namespace = session.default_namespace || 'default';
  } catch {
    // refreshAll reports the error cleanly
  }
  await Promise.all([refreshAll(), refreshActivity().catch(() => {})]);
  state.pollTimer = window.setInterval(() => {
    if (!document.hidden && (state.page === 'overview' || state.page === 'nodes' || state.page === 'shards')) {
      refreshAll();
    }
  }, 10000);
}

boot();
