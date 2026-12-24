/* VCA local website. Talks only to the local server it was loaded from.
   Kept simple on purpose: a title band, one column, few words, one accent colour. */
'use strict';

// ------------------------------------------------------------------ helpers
const $ = (s, el = document) => el.querySelector(s);
function h(tag, attrs, ...kids) {
  const el = document.createElement(tag);
  for (const [k, v] of Object.entries(attrs || {})) {
    if (v == null || v === false) continue;
    if (k.startsWith('on') && typeof v === 'function') el.addEventListener(k.slice(2).toLowerCase(), v);
    else el.setAttribute(k, v === true ? '' : String(v));
  }
  put(el, ...kids);
  return el;
}
// Replace an element's children, skipping null and false.
function put(el, ...kids) { el.replaceChildren(...kids.flat(Infinity).filter(k => k != null && k !== false).map(k => k instanceof Node ? k : String(k))); }
// Long names (branches, paths) may break after _ / - . instead of mid-word.
const soft = text => String(text).split(/(?<=[_\/\\.-])/).flatMap((part, i) => i ? [h('wbr'), part] : [part]);
const store = {
  get: (k, d) => { try { const v = localStorage.getItem('vca.' + k); return v == null ? d : JSON.parse(v); } catch { return d; } },
  set: (k, v) => { try { localStorage.setItem('vca.' + k, JSON.stringify(v)); } catch { /* private mode */ } },
};
async function api(path, body) {
  let res;
  try { res = await fetch(path, body ? {method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify(body)} : {}); }
  catch { throw new Error('VCA is not running. Open it again, then retry.'); }
  const data = await res.json().catch(() => ({error: 'VCA sent a reply we could not read.'}));
  if (!res.ok) throw Object.assign(new Error(data.error || 'Something went wrong.'), {status: res.status});
  return data;
}
const DAY = 864e5;
const dt = s => new Date(s + 'T00:00:00Z');
const iso = d => new Date(d).toISOString().slice(0, 10);
const fmtD = (s, o) => dt(s).toLocaleDateString('en-GB', Object.assign({timeZone: 'UTC'}, o || {day: 'numeric', month: 'short', year: 'numeric'}));
const shortD = s => fmtD(s, {day: 'numeric', month: 'short'});
const daysBetween = (a, b) => Math.round((dt(b) - dt(a)) / DAY);
const dur = d => {
  if (d == null) return 'unknown';
  const m = d * 1440;
  if (m < 60) return Math.max(1, Math.round(m)) + ' min';
  if (d < 2) return (m / 60).toFixed(m < 600 ? 1 : 0) + ' hours';
  return d.toFixed(1) + ' days';
};
const pct = v => v == null ? 'unknown' : Math.round(v * 100) + '%';
const usd = v => v >= 100 ? '$' + Math.round(v).toLocaleString('en-US') : '$' + v.toFixed(2);
const plural = (n, w, p) => n + ' ' + (n === 1 ? w : (p || w + 's'));
const localToday = () => { const d = new Date(); return iso(Date.UTC(d.getFullYear(), d.getMonth(), d.getDate())); };
const ago = s => {
  if (!s) return 'never';
  const n = daysBetween(s, localToday());
  return n <= 0 ? 'today' : n === 1 ? 'yesterday' : n < 45 ? n + ' days ago' : fmtD(s, {month: 'short', year: 'numeric'});
};
const sum = (rows, k) => rows.reduce((s, r) => s + r[k], 0);
const median = a => { const s = [...a].sort((x, y) => x - y), m = s.length >> 1; return s.length % 2 ? s[m] : (s[m - 1] + s[m]) / 2; };

const AGENT = {claude: 'Claude Code', codex: 'Codex', cursor: 'Cursor', opencode: 'OpenCode', copilot: 'GitHub Copilot'};
const REPO_URL = 'https://github.com/PaceFlow/ai-engineering-analytics';
const WINDOWS = [7, 14, 28, 90];

// ------------------------------------------------------------------ state
const S = {
  view: 0, agents: null, git: undefined, picked: null,
  scan: null, fresh: false, query: '', showAll: false,
  project: null, branches: null, branchesOf: null, ref: null, data: null,
  open: null, day: null, anchor: null, win: store.get('win', 28), metric: null,
};
if (!WINDOWS.includes(S.win)) S.win = 28;

// ------------------------------------------------------------------ router
function route() {
  S.view++; // a page still loading when you leave it must not draw over the next one
  const [path, q] = location.hash.replace(/^#/, '').split('?');
  const parts = path.split('/').filter(Boolean);
  if (parts[0] === 'projects' || parts[0] === 'scan') return viewProjects();
  if (parts[0] === 'p' && parts[1]) return viewDashboard(parts[1], new URLSearchParams(q || '').get('ref'));
  return viewAgents();
}
const go = hash => { if (location.hash === hash) route(); else location.hash = hash; };
// Every page is a coloured band with the title, then the content on a clean ground.
const page = (band, ...body) => put($('#main'), h('div', {class: 'band'}, h('div', {class: 'in'}, band)), h('div', {class: 'in body'}, body));
function mount(band, ...body) { page(band, ...body); window.scrollTo(0, 0); }
const loading = text => h('h1', {role: 'status'}, text);
function showError(e) {
  mount([h('h1', {}, 'Something went wrong'), h('p', {role: 'alert'}, e.message || String(e))],
    h('p', {}, h('button', {class: 'btn', type: 'button', onclick: route}, 'Try again')),
    h('p', {}, h('a', {href: '#/projects'}, 'All projects')));
}

// ------------------------------------------------------------------ notices
function gitNotice() {
  if (S.git !== false) return null;
  return h('div', {class: 'notice', role: 'alert'}, h('span', {}, 'VCA needs Git. Install it, then check again.'),
    h('a', {href: 'https://git-scm.com/downloads', target: '_blank', rel: 'noopener'}, 'Get Git'),
    h('button', {class: 'btn small', type: 'button', onclick: async e => {
      e.target.disabled = true;
      try { S.git = (await api('/api/agents')).git !== false; } catch { /* keep the notice */ }
      if (S.git) { S.scan = null; S.fresh = true; }
      route();
    }}, 'Check again'));
}
// VCA.exe on Windows: offer Start menu and desktop shortcuts once.
function shortcutNotice() {
  const box = h('div', {});
  if (store.get('shortcutsDismissed', false)) return box;
  const fill = sc => {
    if (!sc || !sc.available || sc.added) return put(box);
    const moved = sc.items.some(i => i.elsewhere);
    const add = h('button', {class: 'btn small', type: 'button', onclick: async () => {
      add.disabled = true;
      let r;
      try { r = await api('/api/shortcuts', {}); } catch (e) { r = {available: true, error: e.message, items: []}; }
      if (!r.added) return fill(r);
      store.set('shortcutsDismissed', true);
      put(box, h('div', {class: 'notice', role: 'status'}, 'Done. VCA is on your Start menu and desktop.'));
    }}, moved ? 'Update shortcuts' : 'Add shortcuts');
    put(box, h('div', {class: 'notice'},
      h('span', {}, sc.error ? sc.error : moved ? 'Your VCA shortcuts open an older copy.' : 'Add VCA to your Start menu and desktop?',
        sc.in_downloads ? ' Move VCA.exe out of Downloads first, so the shortcuts keep working.' : null),
      add, h('button', {class: 'link', type: 'button', onclick: () => { store.set('shortcutsDismissed', true); put(box); }}, 'Not now')));
  };
  api('/api/shortcuts').then(fill).catch(() => {});
  return box;
}

// ------------------------------------------------------------------ 1. AI tools
async function loadAgents() {
  if (!S.agents) { const r = await api('/api/agents'); S.agents = r.agents; S.git = r.git !== false; }
  if (!S.picked) S.picked = new Set(store.get('agents', null) || S.agents.filter(a => a.found && !a.soon).map(a => a.id));
}
async function viewAgents() {
  const view = S.view;
  if (!S.agents) mount(loading('Loading…'));
  try { await loadAgents(); } catch (e) { return view === S.view && showError(e); }
  if (view !== S.view) return;
  const next = h('button', {class: 'btn primary', type: 'button', disabled: !S.picked.size, onclick: () => {
    store.set('agents', [...S.picked]); S.scan = null; S.fresh = true; go('#/projects');
  }}, 'Next');
  mount([h('h1', {}, 'Which AI tools do you use?'), h('p', {}, 'VCA reads their history on this computer. Nothing is uploaded.')],
    gitNotice(), shortcutNotice(),
    h('div', {class: 'rows'}, S.agents.filter(a => AGENT[a.id]).map(a => h('label', {class: 'row' + (a.soon ? ' off' : '')},
      h('input', {type: 'checkbox', checked: !a.soon && S.picked.has(a.id), disabled: !!a.soon,
        onchange: e => { e.target.checked ? S.picked.add(a.id) : S.picked.delete(a.id); next.disabled = !S.picked.size; }}),
      h('span', {class: 'grow'}, AGENT[a.id]),
      h('span', {class: 'muted'}, a.soon ? 'Coming soon' : a.found ? 'Found' : 'Not found')))),
    h('p', {class: 'actions'}, next),
    h('p', {class: 'muted'}, 'Missing one? ', h('a', {href: REPO_URL + '/issues/new?title=' + encodeURIComponent('Support another AI tool in VCA'), target: '_blank', rel: 'noopener'}, 'Ask us to add it')));
}

// ------------------------------------------------------------------ 2. projects
async function ensureScan() {
  if (S.scan) return;
  await loadAgents();
  if (!S.picked.size) return;
  S.scan = await api('/api/scan', {agents: [...S.picked], folders: store.get('folders', []), reuse: !S.fresh});
  S.fresh = false;
}
async function viewProjects() {
  const view = S.view;
  if (!S.scan) mount(loading('Finding your projects…'));
  try { await ensureScan(); } catch (e) { return view === S.view && showError(e); }
  if (view !== S.view) return;
  if (!S.scan) return go('#/');

  const rows = h('div', {class: 'rows'});
  const search = h('input', {type: 'search', placeholder: 'Search', 'aria-label': 'Search projects', value: S.query, oninput: e => { S.query = e.target.value; draw(); }});
  const toggle = h('button', {class: 'link', type: 'button', onclick: () => { S.showAll = !S.showAll; draw(); }});
  const usable = p => p.git && p.exists;
  function draw() {
    const q = S.query.trim().toLowerCase();
    const all = S.scan.projects.filter(p => !q || (p.name + ' ' + p.path).toLowerCase().includes(q));
    const ready = all.filter(usable), shown = S.showAll ? all : ready, other = all.length - ready.length;
    search.hidden = !q && shown.length < 6;
    toggle.hidden = !other;
    toggle.textContent = S.showAll ? 'Hide folders without Git' : 'Show ' + plural(other, 'folder') + ' without Git';
    put(rows, shown.length ? shown.map(projectRow) : h('p', {class: 'empty muted'}, q ? 'No projects found.' : 'No projects yet. Add a folder below.'));
  }
  function projectRow(p) {
    const body = [h('span', {class: 'grow'}, h('b', {}, soft(p.name)), h('small', {class: 'muted'}, soft(p.path))),
      h('span', {class: 'muted'}, usable(p) ? (p.last ? 'AI used ' + ago(p.last) : 'No AI use yet') : p.exists ? 'No Git' : 'Folder not found')];
    const forget = p.manual ? h('button', {class: 'link', type: 'button', 'aria-label': 'Remove ' + p.name, onclick: async () => {
      store.set('folders', store.get('folders', []).filter(f => f !== p.path));
      try { S.scan = await api('/api/remove-folder', {path: p.path}); } catch { /* listed until the next scan */ }
      draw();
    }}, 'Remove') : null;
    return h('div', {class: 'row-wrap'}, usable(p) ? h('a', {class: 'row', href: '#/p/' + p.id}, body) : h('div', {class: 'row off'}, body), forget);
  }
  const err = h('p', {class: 'error', role: 'alert'});
  const path = h('input', {id: 'add-path', placeholder: /win/i.test(navigator.platform) ? 'C:\\code\\my-project' : '/code/my-project', autocomplete: 'off'});
  const failed = Object.entries(S.scan.agents || {}).filter(([, i]) => i.error).map(([a]) => AGENT[a]);
  draw();
  mount([h('h1', {}, 'Choose a project'), h('p', {}, 'These are the projects you used AI in.')],
    gitNotice(), shortcutNotice(),
    failed.length ? h('p', {class: 'error'}, 'Could not read: ' + failed.join(', ') + '.') : null,
    search, rows, h('p', {}, toggle),
    h('details', {}, h('summary', {}, 'Add a folder'),
      h('form', {class: 'inline', onsubmit: async e => {
        e.preventDefault(); err.textContent = '';
        try {
          S.scan = await api('/api/add-folder', {path: path.value});
          store.set('folders', [...new Set([...store.get('folders', []), S.scan.added])]);
          path.value = ''; draw();
        } catch (x) { err.textContent = x.message; }
      }}, h('label', {for: 'add-path'}, 'Folder path'), path, h('button', {class: 'btn'}, 'Add')), err),
    h('p', {class: 'actions'}, h('a', {href: '#/'}, 'Change AI tools')));
}

// ------------------------------------------------------------------ 3. dashboard
async function viewDashboard(id, ref) {
  const view = S.view;
  mount(loading('Loading your project…'));
  try {
    await ensureScan();
    if (view !== S.view) return;
    if (!S.scan) return go('#/');
    const project = S.scan.projects.find(p => p.id === id);
    if (!project) throw new Error('This project is not in your list any more.');
    const branches = S.branchesOf === id ? S.branches : await api('/api/branches/' + id);
    const use = ref || branches.suggested;
    let data = null;
    try { data = await api('/api/analyze', {project: id, ref: use}); }
    catch (e) { if (e.status !== 422) throw e; } // 422: too little history on this branch
    if (view !== S.view) return;
    Object.assign(S, {project, branches, branchesOf: id, ref: use, data, open: null, day: null, anchor: null, metric: null});
  } catch (e) { return view === S.view && showError(e); }
  Object.assign(R, {data: null, error: null, metric: null, week: null});
  drawDashboard();
  window.scrollTo(0, 0);
  loadReport();
}

// Redraw in place; `focus` is the control to return the keyboard to.
function drawDashboard(focus) {
  const D = S.data, waitingOpen = $('#waiting') && $('#waiting').open;
  page([header(), D ? answer(D) : null],
    h('section', {id: 'report'}, report()),
    D ? [todo(D), activity(D), changes(D), waitingList(D, waitingOpen)]
      : h('p', {}, 'Not enough history on this branch yet. Pick another one.'));
  if (focus) { const el = $(focus); if (el) el.focus({preventScroll: true}); }
}
const jump = sel => { const el = $(sel); if (el) el.scrollIntoView({block: 'start'}); };

function header() {
  // A branch and its identical copy on the remote are listed once.
  const all = S.branches.branches, local = new Map(all.filter(b => b.local).map(b => [b.ref, b]));
  const copy = b => { const l = !b.local && local.get(b.ref.replace(/^[^/]+\//, '')); return l && l.last === b.last && l.changes === b.changes; };
  const refs = all.filter(b => b.ref === S.ref || !copy(b)).map(b => b.ref);
  if (!refs.includes(S.ref)) refs.unshift(S.ref);
  return [h('p', {class: 'no-print'}, h('a', {href: '#/projects'}, '← All projects')),
    h('div', {class: 'head'}, h('h1', {}, soft(S.project.name)),
      S.data ? h('button', {class: 'btn small no-print', type: 'button', onclick: printReport}, 'Save as PDF') : null),
    h('div', {class: 'head-info'},
      h('label', {}, 'Branch ', h('select', {id: 'branch', onchange: e => go('#/p/' + S.project.id + '?ref=' + encodeURIComponent(e.target.value))},
        refs.map(r => h('option', {value: r, selected: r === S.ref}, r)))),
      S.data ? h('span', {}, aiUsed(S.data), ' ', h('a', {class: 'no-print', href: '#/', 'aria-label': 'Change AI tools'}, 'Change')) : null)];
}
// Each tool's share of your prompts here (sessions when no prompts were counted).
function aiUsed(D) {
  const n = {};
  Object.values(D.daily_ai).forEach(r => Object.entries(r.prompts || {}).forEach(([a, v]) => { n[a] = (n[a] || 0) + v; }));
  const counts = Object.values(n).some(v => v > 0) ? n : D.ai.sessions;
  const used = Object.entries(counts).filter(([a, v]) => v > 0 && AGENT[a]).sort((a, b) => b[1] - a[1]);
  const total = used.reduce((s, [, v]) => s + v, 0);
  if (!used.length) return 'No AI use found.';
  return 'AI used: ' + used.map(([a, v]) => AGENT[a] + (used.length > 1 ? ' ' + (v / total < 0.01 ? 'under 1%' : pct(v / total)) : '')).join(', ');
}

// ---- results
const FASTER = 'Followed by shorter cycle time', SLOWER = 'Followed by longer cycle time', SAME = 'No clear change', CLOSE = 'Confounded', FEW = 'Insufficient evidence';
const RESULT = {[FASTER]: ['Faster', 'good'], [SLOWER]: ['Slower', 'bad'], [SAME]: ['No clear change', ''], [CLOSE]: ['Can’t tell', 'muted'], [FEW]: ['Not enough tasks', 'muted']};
function result(e) {
  const b = e.window.before.per_week, a = e.window.after.per_week;
  // Time per task alone can mislead: slower tasks while far more get finished is mixed news.
  if (e.verdict === SLOWER && b != null && a != null && a >= b * 1.25) return ['Slower, but more done', ''];
  if (e.verdict === FASTER && b != null && a != null && a <= b * 0.8) return ['Faster, but less done', ''];
  return RESULT[e.verdict] || [e.verdict, ''];
}
function answer(D) {
  const E = D.events, n = k => E.filter(e => e.verdict === k).length;
  const faster = n(FASTER), slower = n(SLOWER), same = n(SAME), judged = faster + slower + same;
  let big, why;
  if (!E.length) {
    big = 'No AI setup changes yet';
    why = 'This branch has no edits to files like AGENTS.md or CLAUDE.md.';
  } else if (!judged) {
    big = 'We can’t tell yet';
    why = [n(CLOSE) > 1 ? n(CLOSE) + ' changes were too close together.' : n(CLOSE) ? '1 change was too close to another.' : null,
      n(FEW) ? plural(n(FEW), 'change') + ' had too few finished tasks.' : null].filter(Boolean).join(' ');
  } else {
    big = faster && slower ? 'Mixed results' : faster ? 'Tasks got faster' : slower ? 'Tasks got slower' : 'No clear change';
    why = 'We could check ' + judged + ' of ' + plural(E.length, 'change') + ': ' +
      [faster && faster + ' faster', slower && slower + ' slower', same && same + ' with no clear change'].filter(Boolean).join(', ') + '.';
  }
  return h('section', {id: 'answer'}, h('h2', {}, 'Did your AI setup changes help?'), h('p', {class: 'big'}, big), h('p', {}, why));
}

// ---- results: the command line's reports (session, delivery, quality, cost) as graphs
const num = v => v >= 100 ? Math.round(v).toLocaleString('en-US') : String(+v.toFixed(1));
const count = v => v.toLocaleString('en-US');
const mins = v => v < 1 ? Math.round(v * 60) + ' sec' : v < 90 ? num(v) + ' min' : num(v / 60) + ' hours';
const hours = v => v < 1 ? Math.round(v * 60) + ' min' : v < 48 ? num(v) + ' hours' : num(v / 24) + ' days';
const big = v => v < 1e6 ? count(v) : v < 1e9 ? (v / 1e6).toFixed(1) + ' million' : (v / 1e9).toFixed(1) + ' billion';
const money = v => v > 0 && v < 0.1 ? '$' + v.toFixed(4) : usd(v);
// kind: rate (has the counts behind it), avg, or count. better: which way is good.
// good and fair: the limits the command line's own dashboard uses (crates/vca/src/commands/tui.rs).
const M = {
  sessions: {name: 'AI sessions', help: 'Conversations with an AI tool in this project.', kind: 'count', show: count},
  prompts: {name: 'Prompts per session', help: 'How many messages you send in one session, on average.', kind: 'avg', show: num},
  first_change: {name: 'Time to first change', help: 'From the start of a session to the first code change you kept.', kind: 'avg', show: mins, better: 'low', good: 3, fair: 6},
  to_commit: {name: 'Led to a commit', help: 'Sessions followed by a commit within 4 hours.', kind: 'rate', of: 'sessions', better: 'high', good: 70, fair: 50},
  loop: {name: 'Stuck on an error', help: 'Sessions where the same error came back 5 times or more.', kind: 'rate', of: 'sessions', better: 'low', good: 2, fair: 6},
  error: {name: 'Errors pasted back', help: 'Sessions where you pasted an error to the AI.', kind: 'rate', of: 'sessions', better: 'low', good: 10, fair: 20},
  no_output: {name: 'No code kept', help: 'Sessions that ended without a code change you kept.', kind: 'rate', of: 'sessions', better: 'low', good: 8, fair: 18},
  commits: {name: 'All commits', help: 'Every commit, written with AI or not.', kind: 'count', show: count},
  heavy: {name: 'AI commits', help: 'Commits where AI wrote at least half of the changed lines.', kind: 'count', show: count},
  mainline: {name: 'Reached main', help: 'AI commits that made it to the main branch.', kind: 'rate', of: 'AI commits', better: 'high', good: 70, fair: 55},
  lead: {name: 'Time to reach main', help: 'From the commit to the main branch, on average.', kind: 'avg', show: hours, better: 'low'},
  pr_reach: {name: 'Had a pull request', help: 'AI commits that were part of a pull request. Needs a GitHub token.', kind: 'rate', of: 'AI commits', better: 'high', good: 80, fair: 60},
  pr_merge: {name: 'Pull request merged', help: 'AI commits whose pull request was merged. Needs a GitHub token.', kind: 'rate', of: 'AI commits', better: 'high', good: 70, fair: 50},
  churn: {name: 'AI code removed soon', help: 'AI lines deleted within 14 days of reaching main.', kind: 'rate', of: 'lines', better: 'low', good: 5, fair: 15},
  bug: {name: 'Needed a fix later', help: 'AI commits where a later bug fix removed some of the AI-written lines, within 60 days.', kind: 'rate', of: 'AI commits', better: 'low', good: 0, fair: 8},
  rev: {name: 'Undone', help: 'AI commits that were reverted later.', kind: 'rate', of: 'AI commits', better: 'low', good: 3, fair: 10},
  tokens: {name: 'Tokens used', help: 'Text the AI read and wrote, counted in tokens.', kind: 'count', show: big},
  cost: {name: 'AI cost', help: 'An estimate from list prices. Your plan may cost less.', kind: 'count', show: money},
  per_session: {name: 'Cost per session', help: 'AI cost divided by sessions.', kind: 'avg', show: money, better: 'low'},
  per_accepted: {name: 'Cost per useful session', help: 'AI cost divided by sessions where you kept some code.', kind: 'avg', show: money, better: 'low'},
  per_line: {name: 'Cost per line kept', help: 'AI cost divided by the changed lines you kept.', kind: 'avg', show: money, better: 'low'},
  per_mainline: {name: 'Cost per commit on main', help: 'AI cost divided by AI commits that reached main.', kind: 'avg', show: money, better: 'low'},
};
const TABS = {
  overview: ['Overview', ['sessions', 'first_change', 'mainline', 'bug']],
  sessions: ['Sessions', ['prompts', 'first_change', 'to_commit', 'loop', 'error', 'no_output']],
  delivery: ['Delivery', ['commits', 'heavy', 'mainline', 'lead', 'pr_reach', 'pr_merge']],
  quality: ['Quality', ['churn', 'bug', 'rev']],
  cost: ['Cost', ['tokens', 'cost', 'per_session', 'per_accepted', 'per_line', 'per_mainline']],
};
const PERIODS = {7: '7 days', 30: '30 days', 90: '90 days', 0: 'All time'};
const GROUP = {model: 'AI model', provider: 'AI tool', task: 'Task'};
const R = {data: null, of: null, error: null, tab: 'overview', metric: null, week: null, table: false,
  days: PERIODS[store.get('days', 30)] ? store.get('days', 30) : 30, group: GROUP[store.get('group', 'model')] ? store.get('group', 'model') : 'model'};
const val = (row, k) => { const v = row && row[k]; return v == null ? null : typeof v === 'object' ? v.v : v; };
const show = (k, v) => v == null ? '–' : M[k].kind === 'rate' ? (v > 0 && v < 1 ? 'under 1%' : Math.round(v) + '%') : M[k].show(v);
const basis = (row, k) => row && row[k] && M[k].kind === 'rate' ? count(Math.round(row[k].n)) + ' of ' + count(Math.round(row[k].d)) + ' ' + M[k].of : '';
// Good, fair or poor, only when there is enough behind the number to say so.
function grade(row, k) {
  const m = M[k], v = val(row, k);
  if (v == null || m.good == null || (m.kind === 'rate' ? row[k].d : row.sessions || 0) < 5) return null;
  const ok = x => m.better === 'low' ? v <= x : v >= x;
  return ok(m.good) ? ['Good', 'good'] : ok(m.fair) ? ['Fair', ''] : ['Poor', 'bad'];
}
function groupName(k) {
  if (R.group === 'task') return k;
  if (R.group === 'provider') return AGENT[k] || k;
  const i = k.indexOf('/'), tool = AGENT[k.slice(0, i)] || k.slice(0, i), model = k.slice(i + 1);
  return /^(\(unknown\)|default|<synthetic>)$/.test(model) ? tool + ' (model not recorded)' : model.replace(/-\d{8}$/, '');
}
async function loadReport(focus) {
  const id = S.project.id, key = [id, R.days, R.group].join();
  R.of = key;
  let data = null, error = null;
  try { data = await api('/api/report/' + id + '?days=' + R.days + '&group=' + R.group); }
  catch (e) { error = e.message; }
  if (R.of !== key) return; // another project or period was picked meanwhile
  Object.assign(R, {data, error});
  drawReport(focus);
  if (data && data.status.running) watchRefresh();
}
let watching = false;
async function watchRefresh() {
  if (watching) return;
  watching = true;
  for (let running = true; running;) {
    await new Promise(r => setTimeout(r, 1500));
    try { running = (await api('/api/refresh')).running; } catch { break; }
  }
  watching = false;
  if (S.project && $('#report')) loadReport();
}
async function refresh() {
  try { R.data.status = await api('/api/refresh', {}); } catch (e) { R.error = e.message; }
  drawReport('#refresh');
  if (!R.error && R.data.status.running) watchRefresh();
}
// Redraws only this section, so the rest of the page stays as it is.
function drawReport(focus) {
  const box = $('#report');
  if (!box) return;
  put(box, report());
  const el = focus && $(focus);
  if (el) el.focus({preventScroll: true});
}
const seg = (label, id, options, on, pick) => h('div', {class: 'seg no-print', role: 'group', 'aria-label': label}, options.map(([k, text]) =>
  h('button', {type: 'button', id: id + k, 'aria-pressed': String(String(k) === String(on)), onclick: () => pick(k, '#' + id + k)}, text)));
function report() {
  const title = h('h2', {}, 'AI results');
  if (R.error) return [title, h('p', {class: 'error', role: 'alert'}, R.error), h('p', {}, h('button', {class: 'btn', type: 'button', onclick: () => loadReport()}, 'Try again'))];
  const D = R.data;
  if (!D) return [title, h('p', {class: 'muted', role: 'status'}, 'Loading…')];
  const st = D.status;
  const button = (text, cls) => h('button', {class: 'btn no-print ' + cls, id: 'refresh', type: 'button', disabled: st.running, onclick: refresh}, st.running ? 'Updating…' : text);
  const failed = st.error ? h('p', {class: 'error', role: 'alert'}, 'The update did not finish. ' + st.error) : null;
  if (!st.ready || !D.data) return [title, h('div', {class: 'notice', role: 'status'},
    h('span', {}, st.running ? 'Reading your AI history and commits. This can take a few minutes.'
      : !st.available ? 'These graphs come from the VCA command line, which is not installed on this computer.'
      : st.ready ? 'No AI results for this project yet.' : 'See how your AI sessions turn into finished work.'),
    st.available ? button(st.ready ? 'Update' : 'Show my results', 'small primary') : null), failed];
  // Figures with nothing to show are named in one line instead of taking a box each.
  const keys = TABS[R.tab][1].filter(k => val(D.overall, k) != null), none = TABS[R.tab][1].filter(k => !keys.includes(k));
  if (!keys.includes(R.metric)) R.metric = keys[0];
  const unpriced = R.tab === 'cost' && D.overall && D.overall.coverage && D.overall.coverage.n < D.overall.coverage.d;
  return [h('div', {class: 'head'}, title, h('span', {class: 'update'},
      st.updated ? h('small', {class: 'muted'}, 'Updated ' + ago(iso(st.updated * 1000 - new Date().getTimezoneOffset() * 6e4))) : null, st.available ? button('Update', 'small') : null)),
    failed,
    h('div', {class: 'controls'}, seg('Report', 'tab-', Object.entries(TABS).map(([k, t]) => [k, t[0]]), R.tab, (k, f) => { R.tab = k; R.metric = R.week = null; drawReport(f); }),
      seg('Period of the results', 'days-', [7, 30, 90, 0].map(k => [k, PERIODS[k]]), R.days, (k, f) => { R.days = k; store.set('days', k); loadReport(f); })),
    D.overall ? [!keys.length ? null : [figures(D, keys), h('div', {class: 'head'}, h('p', {class: 'grow muted'}, M[R.metric].help), compareBy()),
      h('div', {class: 'graphs'}, byGroup(D, R.metric), byWeek(D, R.metric)), numbers(D, keys)],
      none.length ? h('p', {class: 'muted'}, 'No data yet: ' + none.map(k => M[k].name).join(', ') + '.') : null,
      unpriced ? h('p', {class: 'muted'}, 'The command line knows the price for ' + D.overall.coverage.n + ' of ' + plural(D.overall.coverage.d, 'session') + '. See Activity below for an estimate.') : null]
      : h('p', {class: 'muted'}, 'No AI results in the last ' + PERIODS[R.days] + '. Try a longer period.')];
}
function figures(D, keys) {
  return h('div', {class: 'tiles n' + keys.length, role: 'group', 'aria-label': 'Show in the graphs'}, keys.map(k => {
    const now = val(D.overall, k), before = val(D.previous, k), g = grade(D.overall, k);
    return h('button', {class: 'tile', id: 'fig-' + k, type: 'button', 'aria-pressed': String(k === R.metric), onclick: () => { R.metric = k; R.week = null; drawReport('#fig-' + k); }},
      h('span', {class: 'name'}, M[k].name, g ? h('span', {class: 'tag ' + g[1]}, g[0]) : null), h('b', {}, show(k, now)),
      h('small', {class: 'muted'}, R.days && before != null ? R.days + ' days before: ' + show(k, before) : basis(D.overall, k) || (R.days ? 'Last ' : '') + PERIODS[R.days]));
  }));
}
const compareBy = () => h('label', {class: 'no-print'}, 'Compare by ', h('select', {id: 'group', onchange: e => { R.group = e.target.value; store.set('group', R.group); loadReport('#group'); }},
    Object.entries(GROUP).map(([g, t]) => h('option', {value: g, selected: g === R.group}, t))));
// Compare: one bar per AI model, tool or task.
function byGroup(D, k) {
  let rows = D.groups.map(g => ({name: groupName(g.name), v: val(g, k), note: basis(g, k), thin: M[k].kind === 'rate' && g[k] && g[k].d < 5}));
  if (k === 'commits' && D.human) rows.push({name: 'Without AI', v: val(D.human, k), note: ''});
  rows = rows.filter(r => r.v != null).sort((a, b) => M[k].better === 'low' ? a.v - b.v : b.v - a.v);
  const top = rows.slice(0, 8), max = M[k].kind === 'rate' ? 100 : Math.max(...top.map(r => r.v));
  return h('figure', {}, h('figcaption', {}, h('h3', {}, M[k].name + ' by ' + GROUP[R.group].replace('Task', 'task'))),
    top.length ? h('ul', {class: 'hbars'}, top.map(r => {
      const fill = h('i', {}); fill.style.width = (max ? r.v / max * 100 : 0) + '%';
      return h('li', {title: r.name + ': ' + show(k, r.v) + (r.note ? ' (' + r.note + ')' : '')},
        h('span', {class: 'hname'}, soft(r.name)), h('span', {class: 'hval'}, h('b', {}, show(k, r.v)), r.note ? h('small', {class: 'muted'}, ' ' + r.note) : null),
        h('span', {class: 'track', 'aria-hidden': 'true'}, fill));
    })) : h('p', {class: 'muted'}, R.group === 'task' ? 'No tasks found in this period. Tasks come from IDs like ABC-123 in branch names.' : 'Nothing to compare in this period.'),
    rows.length > 8 ? h('p', {class: 'muted'}, h('small', {}, 'Top 8 of ' + rows.length + '. The rest are in the table below.')) : null,
    top.some(r => r.thin) ? h('p', {class: 'muted'}, h('small', {}, 'Some counts are small, so compare with care.')) : null);
}
// Trend: one point per week. Amounts are columns; rates and averages are a line, broken where a week has no data.
function byWeek(D, k) {
  const have = new Map(D.weeks.map(w => [w.week, w])), weeks = [], line = M[k].kind !== 'count';
  if (D.weeks.length) {
    const last = D.weeks[D.weeks.length - 1].week;
    for (let d = D.weeks[0].week; d <= last; d = iso(dt(d).getTime() + 7 * DAY)) weeks.push({week: d, row: have.get(d), v: val(have.get(d), k) ?? (line ? null : 0)});
  }
  const head = h('figcaption', {}, h('h3', {}, M[k].name + ' per week'));
  const known = weeks.filter(w => w.v != null), max = M[k].kind === 'rate' ? 100 : Math.max(0, ...known.map(w => w.v)), n = weeks.length;
  if (!known.length || !max) return h('figure', {}, head, h('p', {class: 'muted'}, 'No weekly data yet.'));
  if (!weeks.some(w => w.week === R.week)) R.week = known[known.length - 1].week;
  const step = Math.ceil(n / 4), picked = weeks.find(w => w.week === R.week);
  const text = w => 'Week of ' + shortD(w.week) + ': ' + (w.v == null ? 'no data' : show(k, w.v) + (basis(w.row, k) ? ' (' + basis(w.row, k) + ')' : ''));
  const out = h('p', {class: 'day'}), say = w => put(out, text(w));
  const bars = weeks.map((w, i) => {
    const mark = w.v == null ? null : h('i', {});
    if (mark) mark.style[line ? 'bottom' : 'height'] = w.v / max * 100 + '%';
    return h('button', {class: 'bar', type: 'button', id: 'week-' + w.week, 'aria-label': text(w), 'aria-pressed': String(w === picked),
      onmouseenter: () => say(w), onfocus: () => say(w), onclick: () => { R.week = w.week; drawReport('#week-' + w.week); }},
      mark, i % step === 0 ? h('small', {}, shortD(w.week)) : null);
  });
  const chart = h('div', {class: 'chart' + (line ? ' line' : '') + (n > 30 ? ' many' : ''), role: 'group', 'aria-label': M[k].name + ' per week', onmouseleave: () => say(picked)}, bars);
  if (line) { // gaps stay gaps
    const ns = 'http://www.w3.org/2000/svg', svg = document.createElementNS(ns, 'svg'), path = document.createElementNS(ns, 'path');
    for (const [a, v] of [['viewBox', '0 0 100 100'], ['preserveAspectRatio', 'none'], ['aria-hidden', 'true']]) svg.setAttribute(a, v);
    path.setAttribute('d', weeks.map((w, i) => w.v == null ? '' : (i && weeks[i - 1].v != null ? 'L' : 'M') + ((i + 0.5) / n * 100).toFixed(2) + ' ' + (100 - w.v / max * 100).toFixed(2)).join(''));
    svg.append(path); chart.prepend(svg);
  }
  say(picked);
  return h('figure', {}, head, h('div', {class: 'plot'}, h('small', {class: 'top muted'}, show(k, max)), chart), out);
}
function numbers(D, keys) {
  const rows = D.groups.filter(g => keys.some(k => val(g, k) != null));
  if (!rows.length) return null;
  return h('details', {class: 'numbers', open: R.table, ontoggle: e => { R.table = e.target.open; }}, h('summary', {}, 'Show all numbers'), h('div', {class: 'scroll'}, h('table', {},
    h('thead', {}, h('tr', {}, h('th', {scope: 'col'}, GROUP[R.group]), keys.map(k => h('th', {scope: 'col'}, M[k].name)))),
    h('tbody', {}, rows.map(g => h('tr', {}, h('th', {scope: 'row'}, soft(groupName(g.name))), keys.map(k => h('td', {title: basis(g, k) || null}, show(k, val(g, k))))))))));
}

// ---- days
function dayRow(D, d) {
  const g = D.days[d] || {}, a = D.daily_ai[d] || {};
  return {d, commits: g.commits || 0, tasks: g.tasks || 0, prompts: Object.values(a.prompts || {}).reduce((s, v) => s + v, 0),
    cost: a.cost || 0, unpriced: a.unpriced || 0, sessions: a.sessions || 0};
}
const active = r => r.commits || r.tasks || r.prompts || r.sessions;
const range = (D, end, n) => Array.from({length: n}, (_, i) => dayRow(D, iso(dt(end).getTime() - (n - 1 - i) * DAY)));

// ---- to do
function todo(D) {
  const items = [], E = D.events, now = range(D, D.today, S.win);
  const stuck = D.wip.filter(w => { const a = daysBetween(w.last, D.today); return a >= 5 && a <= 60; }).length;
  if (stuck) items.push([stuck > 1 ? stuck + ' branches have stopped. Finish or close them.' : '1 branch has stopped. Finish or close it.', 'Show', () => { $('#waiting').open = true; jump('#waiting'); }]);
  if (sum(now, 'prompts') >= 10 && !sum(now, 'commits') && !sum(now, 'tasks')) items.push(['You used AI in the last ' + S.win + ' days, but nothing was merged.']);
  const last = Object.keys(D.daily_ai).filter(d => d <= D.today && dayRow(D, d).prompts > 0).sort().pop();
  if (last && daysBetween(last, D.today) >= 3) items.push(['No AI use for ' + daysBetween(last, D.today) + ' days.']);
  const paid = now.filter(r => r.d !== D.today && r.cost > 0), usual = paid.length >= 4 ? median(paid.map(r => r.cost)) : null;
  const top = usual ? paid.reduce((a, b) => b.cost > a.cost ? b : a) : null;
  if (top && top.cost >= Math.max(5, usual * 2.5)) items.push([shortD(top.d) + ' cost ' + usd(top.cost) + '. A normal day is ' + usd(usual) + '.', 'Show', () => {
    S.anchor = null; S.metric = 'cost'; S.day = top.d; drawDashboard('#day-' + top.d); jump('#activity');
  }]);
  const L = E[E.length - 1];
  if (L && daysBetween(L.date, D.today) < D.rules.confound_days) items.push(['Wait until ' + shortD(iso(dt(L.date).getTime() + (D.rules.confound_days + 1) * DAY)) + ' before you change your AI setup again.']);
  return h('section', {id: 'todo'}, h('h2', {}, 'To do'),
    items.length ? h('ul', {class: 'todo'}, items.map(([text, label, act]) => h('li', {}, h('span', {class: 'grow'}, text),
      act ? h('button', {class: 'link no-print', type: 'button', onclick: act}, label) : null)))
      : h('p', {class: 'muted'}, 'Nothing to do right now.'));
}

// ---- activity
const METRIC = {
  tasks: ['Tasks finished', String, v => plural(v, 'task')],
  commits: ['Commits', String, v => plural(v, 'commit')],
  prompts: ['Your prompts', String, v => plural(v, 'prompt')],
  cost: ['AI cost', usd, usd],
};
function activity(D) {
  const n = S.win, end = S.anchor || D.today, cur = range(D, end, n), prev = range(D, iso(dt(end).getTime() - n * DAY), n);
  if (!cur.some(r => r.d === S.day)) S.day = ([...cur].reverse().find(active) || cur[n - 1]).d;
  const head = h('div', {class: 'head'}, h('h2', {}, 'Activity'),
    h('select', {id: 'period', 'aria-label': 'Period', onchange: e => { S.win = +e.target.value; store.set('win', S.win); drawDashboard('#period'); }},
      WINDOWS.map(w => h('option', {value: w, selected: w === n}, (S.anchor ? '' : 'Last ') + w + ' days'))));
  const back = S.anchor ? h('p', {}, 'Up to ' + fmtD(end) + '. ', h('button', {class: 'link', type: 'button', onclick: () => { S.anchor = null; S.day = null; drawDashboard('#period'); }}, 'Back to today')) : null;
  if (!cur.some(active)) {
    const last = [...Object.keys(D.days), ...Object.keys(D.daily_ai)].filter(d => d <= D.today && active(dayRow(D, d))).sort().pop();
    return h('section', {id: 'activity'}, head, back, h('p', {}, 'No activity in this period. ', last && !S.anchor ? ['Last activity: ' + fmtD(last) + '. ',
      h('button', {class: 'link', type: 'button', onclick: () => { S.anchor = last; S.day = null; drawDashboard('#period'); }}, 'Show it')] : null));
  }
  // Until you pick a figure, chart the first one that has something to show.
  const metric = S.metric || Object.keys(METRIC).find(k => sum(cur, k)) || 'tasks', [name, show, words] = METRIC[metric];
  const value = (rows, k) => METRIC[k][1](sum(rows, k)) + (k === 'cost' && sum(rows, 'unpriced') ? '+' : '');
  const tiles = h('div', {class: 'tiles', role: 'group', 'aria-label': 'Show in the chart'}, Object.keys(METRIC).map(k =>
    h('button', {class: 'tile', id: 'tile-' + k, type: 'button', 'aria-pressed': String(k === metric), onclick: () => { S.metric = k; drawDashboard('#tile-' + k); }},
      h('span', {}, METRIC[k][0]), h('b', {}, value(cur, k)), h('small', {class: 'muted'}, n + ' days before: ' + value(prev, k)))));
  const max = Math.max(...cur.map(r => r[metric])), step = n <= 7 ? 1 : n <= 28 ? 7 : 30;
  if (!max) return h('section', {id: 'activity'}, head, back, tiles, h('p', {class: 'muted'}, name + ': none in this period.'));
  const chart = h('div', {class: 'chart', role: 'group', 'aria-label': name + ' per day'}, cur.map((r, i) => {
    const label = shortD(r.d) + ': ' + words(r[metric]), fill = h('i', {});
    fill.style.height = r[metric] / max * 100 + '%';
    return h('button', {class: 'bar', id: 'day-' + r.d, type: 'button', title: label, 'aria-label': label, 'aria-pressed': String(r.d === S.day),
      onclick: () => { S.day = r.d; drawDashboard('#day-' + r.d); }}, fill, i % step === 0 ? h('small', {}, shortD(r.d)) : null);
  }));
  const r = dayRow(D, S.day), setup = D.events.filter(e => e.date === S.day).length;
  const parts = [r.prompts && plural(r.prompts, 'prompt'), r.commits && plural(r.commits, 'commit'), r.tasks && plural(r.tasks, 'task') + ' finished',
    r.cost && usd(r.cost) + ' AI cost', setup && plural(setup, 'AI setup change')].filter(Boolean);
  return h('section', {id: 'activity'}, head, back, tiles,
    h('p', {class: 'chart-title'}, name + ' per day', h('span', {class: 'muted'}, ' (most: ' + show(max) + ')')), chart,
    h('p', {class: 'day', 'aria-live': 'polite'}, h('b', {}, S.day === D.today ? 'Today' : fmtD(S.day, {weekday: 'short', day: 'numeric', month: 'short'})),
      ': ' + (parts.join(', ') || 'no activity') + '.'));
}

// ---- AI setup changes
function changes(D) {
  if (!D.events.length) return null;
  return h('section', {id: 'changes'}, h('h2', {}, 'AI setup changes'),
    h('p', {class: 'muted'}, 'Edits to files that guide your AI, like AGENTS.md. Click one to see before and after.'),
    h('div', {class: 'rows'}, [...D.events].reverse().map(e => {
      const on = S.open === e.sha, [text, tone] = result(e), id = 'change-' + e.sha;
      return [h('button', {class: 'row', id, type: 'button', 'aria-expanded': String(on), onclick: () => { S.open = on ? null : e.sha; drawDashboard('#' + id); }},
        h('span', {class: 'date muted'}, fmtD(e.date)), h('span', {class: 'grow'}, soft(e.subject)), h('span', {class: 'tag ' + tone}, text),
        h('span', {class: 'arrow', 'aria-hidden': 'true'}, on ? '−' : '+')),
      on ? changeDetail(D, e) : null];
    })));
}
function changeDetail(D, e) {
  const w = e.window, b = w.before, a = w.after;
  const timed = b.tasks > b.with_cycle || a.tasks > a.with_cycle ? ' with a known start' : '';
  const why = e.verdict === CLOSE ? 'Another change came within ' + D.rules.confound_days + ' days, so we can’t tell which one made a difference.'
    : e.verdict === FEW ? 'Finished tasks' + timed + ': ' + b.with_cycle + ' before, ' + a.with_cycle + ' after. We need ' + D.rules.min_n + ' on each side.'
    : e.verdict === SAME ? 'Time per task stayed in its normal range.'
    : 'Tasks took ' + (e.verdict === FASTER ? 'less' : 'more') + ' time after this change.';
  const from = iso(dt(e.date).getTime() - 42 * DAY), to = iso(dt(e.date).getTime() + 42 * DAY);
  const around = D.tasks.filter(t => t.end > from && t.end <= to && t.id !== e.delivered_by);
  const after = v => w.after_days_observed ? v : 'no data yet';
  const row = (label, x, y) => h('tr', {}, h('th', {scope: 'row'}, label), h('td', {}, x), h('td', {}, after(y)));
  return h('div', {class: 'detail'}, h('p', {}, why),
    h('table', {}, h('thead', {}, h('tr', {}, h('td', {}), h('th', {scope: 'col'}, '6 weeks before'), h('th', {scope: 'col'}, '6 weeks after'))),
      h('tbody', {}, row('Tasks finished', b.tasks, a.tasks), row('Time per task', dur(b.median_cycle), dur(a.median_cycle)),
        row('Tasks that fix bugs', pct(b.defect_share), pct(a.defect_share)))),
    w.after_days_observed < w.days ? h('p', {class: 'muted'}, 'Only ' + plural(w.after_days_observed, 'day') + ' after so far.') : null,
    h('p', {class: 'muted'}, 'Files: ', e.files.map((f, i) => [i ? ', ' : '', soft(f)])),
    around.length ? h('details', {}, h('summary', {}, 'Show ' + plural(around.length, 'task')),
      h('ul', {class: 'list'}, around.map(t => h('li', {}, h('span', {class: 'grow'}, soft(t.title || t.id)),
        h('span', {class: 'muted'}, (t.end <= e.date ? 'Before' : 'After') + ', ' + (t.cycle_days == null ? 'time unknown' : dur(t.cycle_days))))))) : null);
}

// ---- branches not merged
function waitingList(D, open) {
  if (!D.wip.length) return null;
  return h('details', {id: 'waiting', open}, h('summary', {}, plural(D.wip.length, 'branch', 'branches') + ' not merged'),
    h('ul', {class: 'list'}, D.wip.map(w => h('li', {}, h('span', {class: 'grow'}, soft(w.ref)),
      h('span', {class: 'muted'}, (w.ahead == null ? '' : plural(w.ahead, 'commit') + ', ') + 'last change ' + ago(w.last))))));
}

function printReport() {
  const title = document.title;
  document.title = 'VCA ' + S.project.name + ' ' + S.data.today;
  addEventListener('afterprint', () => { document.title = title; }, {once: true});
  window.print();
}

// ------------------------------------------------------------------ theme and help
function setTheme(t) {
  document.documentElement.dataset.theme = t;
  const label = t === 'dark' ? 'Light mode' : 'Dark mode';
  $('#theme-btn').setAttribute('aria-label', label); $('#theme-btn').title = label;
}
$('#theme-btn').addEventListener('click', () => {
  const t = document.documentElement.dataset.theme === 'dark' ? 'light' : 'dark';
  store.set('theme', t); setTheme(t);
});
setTheme(document.documentElement.dataset.theme);
$('#help-btn').addEventListener('click', () => $('#help').showModal());

addEventListener('hashchange', () => { $('#help').close(); route(); });
route();
