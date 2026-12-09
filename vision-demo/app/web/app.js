/* VCA local website. Talks only to the local server it was loaded from. */
'use strict';

// ------------------------------------------------------------------ helpers
const $ = (s, el = document) => el.querySelector(s);
// Replace an element's children, skipping null/false the way h() does (raw replaceChildren would print "null").
// Long names (branches, paths, PR titles) may break after _ / - . instead of mid-word.
function soft(text) { return String(text).split(/(?<=[_\/\\.-])/).flatMap((part, i) => i ? [h('wbr'), part] : [part]); }
function put(el, ...kids) { el.replaceChildren(...kids.flat(Infinity).filter(k => k != null && k !== false)); }
function h(tag, attrs, ...kids) {
  const el = document.createElement(tag);
  for (const [k, v] of Object.entries(attrs || {})) {
    if (v == null || v === false) continue;
    if (k === 'class') el.className = v;
    else if (k === 'style' && typeof v === 'object') Object.assign(el.style, v);
    else if (k.startsWith('on') && typeof v === 'function') el.addEventListener(k.slice(2).toLowerCase(), v);
    else if (k === 'text') el.textContent = v;
    else el.setAttribute(k, v === true ? '' : String(v));
  }
  for (const kid of kids.flat(Infinity)) {
    if (kid == null || kid === false) continue;
    el.append(kid instanceof Node ? kid : document.createTextNode(String(kid)));
  }
  return el;
}
const store = {
  get: (k, d) => { try { const v = localStorage.getItem('vca.' + k); return v == null ? d : JSON.parse(v); } catch { return d; } },
  set: (k, v) => { try { localStorage.setItem('vca.' + k, JSON.stringify(v)); } catch { /* private mode */ } },
};
async function api(path, body) {
  const res = await fetch(path, body ? {method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify(body)} : {});
  const data = await res.json().catch(() => ({error: 'The VCA server sent an unreadable reply.'}));
  if (!res.ok) throw new Error(data.error || 'Something went wrong.');
  return data;
}
const DAY = 864e5;
const dt = s => new Date(s + 'T00:00:00Z');
const iso = d => new Date(d).toISOString().slice(0, 10);
const fmtD = (s, o) => dt(s).toLocaleDateString('en-GB', Object.assign({timeZone: 'UTC'}, o || {day: 'numeric', month: 'short', year: 'numeric'}));
const monday = s => { const d = dt(s); d.setUTCDate(d.getUTCDate() - ((d.getUTCDay() + 6) % 7)); return iso(d); };
const dur = d => { if (d == null) return 'unknown'; const m = d * 1440; if (m < 60) return Math.max(1, Math.round(m)) + ' min'; if (d < 2) return (m / 60).toFixed(m < 600 ? 1 : 0) + ' h'; return d.toFixed(1) + ' days'; };
const kTok = v => v == null ? 'no record' : v >= 1e6 ? (v / 1e6).toFixed(2) + 'M' : v >= 1e3 ? Math.round(v / 1e3) + 'k' : String(Math.round(v));
const pct = v => v == null ? 'unknown' : Math.round(v * 100) + '%';
const plural = (n, w, p) => n + ' ' + (n === 1 ? w : (p || w + 's'));
const ago = s => { if (!s) return 'never'; const n = Math.round((Date.now() - dt(s).getTime()) / DAY); return n <= 0 ? 'today' : n === 1 ? 'yesterday' : n < 45 ? n + ' days ago' : fmtD(s, {month: 'short', year: 'numeric'}); };
const list = a => a.length > 1 ? a.slice(0, -1).join(', ') + ' and ' + a[a.length - 1] : (a[0] || '');

const AGENT = {
  claude: {name: 'Claude Code', c: 'var(--claude)', hex: '#d97757', i: 'C'},
  codex: {name: 'Codex', c: 'var(--codex)', hex: '#4b5563', i: 'X'},
  cursor: {name: 'Cursor', c: 'var(--cursor)', hex: '#3d5bd9', i: 'Cu'},
  opencode: {name: 'OpenCode', c: 'var(--opencode)', hex: '#0e9384', i: 'O'},
  copilot: {name: 'GitHub Copilot', c: 'var(--copilot)', hex: '#8a909c', i: 'G'},
};
const CLS = {feature: ['Feature', '#1f2937'], defect: ['Fix', '#e8590c'], rework: ['Fix', '#e8590c'], chore: ['Upkeep', '#a3a9b3'], unclassified: ['Unlabelled', '#dfe2e7']};
const VERDICT = {
  'Confounded': ['Overlaps another change', 'v-conf'],
  'Insufficient evidence': ['Too early to tell', 'v-thin'],
  'No clear change': ['No clear effect', 'v-flat'],
  'Followed by shorter cycle time': ['Tasks got faster', 'v-good'],
  'Followed by longer cycle time': ['Tasks got slower', 'v-bad'],
};
const judged = e => e.verdict !== 'Confounded' && e.verdict !== 'Insufficient evidence';
const REPO_URL = 'https://github.com/PaceFlow/ai-engineering-analytics';
const PACEFLOW_URL = 'https://www.paceflow.io/';

// ------------------------------------------------------------------ state
const S = {
  agents: null, picked: null, scan: null, query: '', showAll: false,
  data: null, branches: null, ref: null, metric: 'work', prov: 'all', sel: null, open: null, loadingId: null,
};

// ------------------------------------------------------------------ router
function route() {
  const [path, q] = location.hash.replace(/^#/, '').split('?');
  const params = new URLSearchParams(q || '');
  const parts = path.split('/').filter(Boolean);
  if (parts[0] === 'scan') return viewScan();
  if (parts[0] === 'projects') return viewProjects();
  if (parts[0] === 'p' && parts[1]) return viewDashboard(parts[1], params.get('ref'));
  return viewWelcome();
}
const go = hash => { if (location.hash === hash) route(); else location.hash = hash; };
function mount(...nodes) {
  const main = $('#main'), y = scrollY, same = S.lastHash === location.hash;
  put(main, ...nodes);
  S.lastHash = location.hash;
  window.scrollTo(0, same ? y : 0);
  setCrumbs();
}
function stepper(n) {
  const steps = ['Pick your agents', 'Find projects', 'Choose a project', 'Explore'];
  return h('ol', {class: 'stepper', 'aria-label': 'Setup progress'}, steps.map((s, i) =>
    h('li', {class: i + 1 === n ? 'on' : i + 1 < n ? 'done' : '', 'aria-current': i + 1 === n ? 'step' : null},
      h('span', {class: 'dot'}, i + 1 < n ? '✓' : String(i + 1)), s)));
}
function setCrumbs(extra) {
  const c = $('#crumbs');
  const picked = S.picked ? [...S.picked].map(a => AGENT[a].name) : [];
  const kids = [];
  if (picked.length && location.hash !== '' && location.hash !== '#/') {
    kids.push(h('span', {class: 'crumb'}, h('span', {}, 'Agents'), h('b', {}, list(picked)),
      h('a', {href: '#/', class: 'tiny'}, 'Change')));
  }
  if (extra) kids.push(extra);
  put(c, ...kids);
}

// ------------------------------------------------------------------ 1. welcome
// Shown when git isn't installed: without it no folder can be read as a project.
function gitBanner(redraw) {
  if (S.git !== false) return null;
  const again = h('button', {class: 'btn dark small', type: 'button', onclick: async () => {
    again.disabled = true; again.textContent = 'Checking…';
    try { S.git = (await api('/api/agents')).git !== false; } catch (e) { /* keep the banner */ }
    if (S.git) { S.scan = null; redraw(); } else { again.disabled = false; again.textContent = 'Check again'; }
  }}, 'Check again');
  return h('div', {class: 'banner', role: 'alert'},
    h('span', {}, h('b', {}, 'VCA needs git, and it isn’t installed on this computer. '), 'Git keeps your project’s history, which is where finished work shows up. Install it, then check again.'),
    h('span', {class: 'row', style: {gap: '8px'}}, h('a', {class: 'btn ghost small', href: 'https://git-scm.com/downloads', target: '_blank', rel: 'noopener'}, 'Get git ↗'), again));
}

async function viewWelcome() {
  if (!S.agents) {
    mount(h('div', {class: 'wrap'}, h('p', {class: 'muted'}, 'Checking this computer for coding agents…')));
    try { const r = await api('/api/agents'); S.agents = r.agents; S.git = r.git !== false; } catch (e) { return mount(errorBox(e)); }
  }
  if (!S.picked) {
    const saved = store.get('agents', null);
    S.picked = new Set(saved || S.agents.filter(a => a.found && !a.soon).map(a => a.id));
    S.pickedFrom = saved ? 'saved' : 'found';
  }
  const cta = h('button', {class: 'btn primary', type: 'button', onclick: () => { store.set('agents', [...S.picked]); S.scan = null; go('#/scan'); }}, 'Find my projects →');
  const hint = h('span', {class: 'small muted', 'aria-live': 'polite'});
  const sync = () => {
    cta.disabled = !S.picked.size;
    hint.textContent = S.picked.size ? 'VCA will read ' + list([...S.picked].map(a => AGENT[a].name)) + ' history on this computer.' : 'Pick at least one agent to continue.';
  };
  const card = a => {
    const meta = AGENT[a.id];
    const btn = h('button', {class: 'agent', type: 'button', 'aria-pressed': String(S.picked.has(a.id)), disabled: !!a.soon,
      onclick: () => { S.picked.has(a.id) ? S.picked.delete(a.id) : S.picked.add(a.id); btn.setAttribute('aria-pressed', String(S.picked.has(a.id))); sync(); }},
      h('span', {class: 'mark', style: {background: meta.c}, 'aria-hidden': 'true'}, meta.i),
      h('span', {class: 'txt'}, h('b', {}, meta.name),
        a.soon ? h('span', {class: 'status'}, 'Coming soon')
          : h('span', {class: 'status' + (a.found ? ' found' : ''), title: a.where || null}, h('i', {class: 'led'}), a.found ? 'History found on this computer' : 'No history on this computer')),
      a.soon ? null : h('span', {class: 'check', 'aria-hidden': 'true'}, '✓'));
    return btn;
  };
  const reqInput = h('input', {class: 'input', id: 'req', placeholder: 'e.g. Windsurf, Aider, Gemini CLI', autocomplete: 'off'});
  const reqOut = h('p', {class: 'small muted', 'aria-live': 'polite'});
  const request = h('details', {class: 'request'},
    h('summary', {}, h('span', {class: 'q', style: {background: '#eef0f3', color: 'var(--ink)'}}, '+'), 'Using an agent that isn’t listed?'),
    h('div', {class: 'field', style: {marginTop: '8px'}}, h('label', {for: 'req'}, 'Which agent should VCA support?'),
      h('div', {class: 'form-row', style: {marginTop: 0}}, reqInput,
        h('button', {class: 'btn dark small', type: 'button', onclick: () => {
          const name = reqInput.value.trim();
          if (!name) { reqOut.textContent = 'Type the agent’s name first.'; return reqInput.focus(); }
          const url = REPO_URL + '/issues/new?title=' + encodeURIComponent('Support ' + name + ' in VCA') + '&body=' + encodeURIComponent('Please add ' + name + ' as a supported coding agent.');
          window.open(url, '_blank', 'noopener');
          reqOut.textContent = 'Opened a request for ' + name + ' on GitHub in a new tab.';
        }}, 'Request it'))), reqOut);

  function pickNote() {
    const found = S.agents.filter(a => a.found && !a.soon);
    const clear = h('button', {class: 'btn link tiny', type: 'button', onclick: () => {
      S.picked.clear(); document.querySelectorAll('.agent[aria-pressed]').forEach(b => b.setAttribute('aria-pressed', 'false')); sync(); }}, 'Untick all');
    if (S.pickedFrom === 'saved') return h('div', {class: 'pick-note'},
      h('p', {}, h('b', {}, 'These are the agents you picked last time. '), 'Change them any time.'), clear);
    if (!found.length) return h('div', {class: 'pick-note'},
      h('p', {}, h('b', {}, 'We didn’t find any agent history on this computer. '), 'Tick the agents you code with, and VCA will look for their history.'));
    return h('div', {class: 'pick-note'},
      h('p', {}, h('b', {}, 'Why are some already ticked? '),
        'We ticked ' + (found.length === 1 ? 'the agent' : 'the ' + found.length + ' agents') + ' whose history we found on this computer. ',
        'So far we’ve only checked that the folders exist. Nothing is read until you click “Find my projects”. Untick any you don’t want VCA to read.'), clear);
  }

  sync();
  mount(h('div', {class: 'wrap fade-in'}, stepper(1), gitBanner(viewWelcome),
    h('div', {class: 'hero'},
      h('div', {},
        h('span', {class: 'eyebrow'}, 'Welcome to VCA'),
        h('h1', {}, 'Is your AI setup making you ship faster?'),
        h('p', {class: 'lead'}, 'Every time you change how your AI works (AGENTS.md, CLAUDE.md, skills, rules), VCA shows what happened to your delivery afterwards. Honestly, including when it’s too early to tell.'),
        h('ul', {class: 'promise'},
          h('li', {}, h('span', {class: 'ic'}, '①'), h('span', {}, h('b', {}, 'Pick your agents. '), 'VCA reads the history they already keep. Nothing to install in your editor.')),
          h('li', {}, h('span', {class: 'ic'}, '②'), h('span', {}, h('b', {}, 'Choose a project. '), 'We list every folder your agents worked in.')),
          h('li', {}, h('span', {class: 'ic'}, '③'), h('span', {}, h('b', {}, 'See each change on a timeline. '), 'Click it to compare the six weeks before and after.')),
          h('li', {}, h('span', {class: 'ic'}, '🔒'), h('span', {}, h('b', {}, 'Private by design. '), 'Runs on this computer only. Prompts and code are never read into the page, never uploaded.')))),
      h('section', {class: 'card pad', 'aria-labelledby': 'pick-title', style: {boxShadow: 'var(--shadow)'}},
        h('h2', {id: 'pick-title', style: {fontSize: '24px'}}, 'Which AI agents do you use?'),
        pickNote(),
        h('div', {class: 'agents'}, S.agents.map(card)),
        request,
        h('div', {class: 'sticky-cta'}, hint, cta)))));
}

// ------------------------------------------------------------------ 2. scan
async function viewScan() {
  if (!S.picked) S.picked = new Set(store.get('agents', []));
  if (!S.picked.size) return go('#/');
  const agents = [...S.picked];
  const rows = agents.map(a => {
    const icon = h('span', {class: 'wait', 'aria-hidden': 'true'});
    const text = h('span', {class: 'muted small'}, 'Waiting');
    const li = h('li', {class: 'scan-item'}, icon,
      h('span', {class: 'mark', style: {display: 'inline-grid', placeItems: 'center', width: '34px', height: '34px', borderRadius: '9px', background: AGENT[a].c, color: '#fff', fontWeight: 800}}, AGENT[a].i),
      h('span', {style: {flex: 1}}, h('b', {}, AGENT[a].name)), text);
    return {a, li, icon, text};
  });
  const summary = h('div', {'aria-live': 'polite'});
  mount(h('div', {class: 'wrap narrow fade-in'}, stepper(2),
    h('span', {class: 'eyebrow'}, 'Step 2'),
    h('h1', {style: {fontSize: '40px', marginTop: '8px'}}, 'Looking for your projects'),
    h('p', {class: 'lead'}, 'Reading the history your agents keep on this computer. Only dates and counts are collected. The first scan can take a few seconds.'),
    h('ul', {class: 'scan-list'}, rows.map(r => r.li)), summary));
  let result;
  try {
    for (let i = 0; i < rows.length; i++) {
      const r = rows[i];
      const spin = h('span', {class: 'spinner', 'aria-hidden': 'true'});
      r.icon.replaceWith(spin); r.icon = spin; r.text.textContent = 'Reading…';
      result = await api('/api/scan', {agents: agents.slice(0, i + 1), folders: store.get('folders', [])});
      const info = result.agents[r.a] || {sessions: 0};
      const tick = h('span', {class: 'tick', 'aria-hidden': 'true'}, '✓');
      r.icon.replaceWith(tick); r.icon = tick;
      r.text.textContent = info.error ? 'Couldn’t read: ' + info.error : info.sessions ? plural(info.sessions, r.a === 'cursor' ? 'workspace' : 'session') + ' found' : 'Nothing found on this computer';
    }
  } catch (e) { return put(summary, errorBox(e)); }
  S.scan = result;
  const ready = result.projects.filter(p => p.git && p.exists).length;
  put(summary, h('div', {class: 'card pad fade-in', style: {marginTop: '20px', display: 'flex', flexWrap: 'wrap', gap: '16px', alignItems: 'center', justifyContent: 'space-between'}},
    h('div', {}, h('b', {style: {fontSize: '18px'}}, 'Found ' + plural(result.projects.length, 'folder') + '.'),
      h('div', {class: 'muted'}, ready + ' of them ' + (ready === 1 ? 'is a project' : 'are projects') + ' with git history, ready to track.')),
    h('button', {class: 'btn primary', type: 'button', onclick: () => go('#/projects')}, 'Choose a project →')));
  $('.btn.primary', summary).focus();
}

async function ensureScan() {
  if (S.scan) return S.scan;
  if (!S.picked) S.picked = new Set(store.get('agents', []));
  if (!S.picked.size) { go('#/'); throw new Error('Pick your agents first.'); }
  S.scan = await api('/api/scan', {agents: [...S.picked], folders: store.get('folders', []), reuse: true});
  return S.scan;
}

// ------------------------------------------------------------------ 3. projects
async function viewProjects() {
  mount(h('div', {class: 'wrap'}, h('div', {class: 'row', role: 'status'}, h('span', {class: 'spinner', 'aria-hidden': 'true'}), h('span', {class: 'muted'}, 'Reading your agents’ history… the first time can take a few seconds.'))));
  try { await ensureScan(); } catch (e) { return S.picked && S.picked.size ? mount(errorBox(e)) : null; }
  const grid = h('div', {class: 'plist', role: 'list'});
  const count = h('p', {class: 'small muted', 'aria-live': 'polite'});
  const search = h('input', {class: 'input', type: 'search', placeholder: 'Search projects', 'aria-label': 'Search projects', value: S.query,
    oninput: e => { S.query = e.target.value; draw(); }});
  const toggle = h('button', {class: 'btn ghost small', type: 'button', onclick: () => { S.showAll = !S.showAll; draw(); }});
  const addErr = h('p', {class: 'error', role: 'alert'});
  const isWin = /win/i.test(navigator.userAgentData ? navigator.userAgentData.platform : navigator.platform);
  const addInput = h('input', {class: 'input', id: 'add-path', placeholder: isWin ? 'C:\\Users\\you\\code\\my-project' : '/Users/you/code/my-project', autocomplete: 'off'});
  const add = h('details', {class: 'request', style: {marginTop: '20px'}},
    h('summary', {}, h('span', {class: 'q', style: {background: '#eef0f3', color: 'var(--ink)'}}, '+'), 'Project not listed? Add a folder'),
    h('div', {class: 'field', style: {marginTop: '8px'}}, h('label', {for: 'add-path'}, 'Folder of a git repository on this computer'),
      h('div', {class: 'form-row', style: {marginTop: 0}}, addInput,
        h('button', {class: 'btn dark small', type: 'button', onclick: async () => {
          addErr.textContent = '';
          try {
            S.scan = await api('/api/add-folder', {path: addInput.value});
            store.set('folders', [...new Set([...store.get('folders', []), S.scan.added])]);
            addInput.value = ''; draw();
          }
          catch (e) { addErr.textContent = e.message; }
        }}, 'Add project'))), addErr);

  function draw() {
    const q = S.query.trim().toLowerCase();
    const all = S.scan.projects.filter(p => !q || (p.name + ' ' + p.path).toLowerCase().includes(q));
    const ready = all.filter(p => p.git && p.exists);
    const other = all.length - ready.length;
    const shown = S.showAll ? all : ready;
    toggle.textContent = S.showAll ? 'Hide folders without git' : 'Show ' + plural(other, 'folder') + ' without git';
    toggle.hidden = !other;
    count.textContent = shown.length ? 'Showing ' + plural(shown.length, 'project') + ', most AI activity first.' : '';
    put(grid, ...(shown.length ? shown.map(projectCard) : [h('div', {class: 'empty'},
      q ? 'No projects match “' + S.query + '”.' : 'None of the folders your agents worked in has git history yet. Add a project folder below, or show all folders.')]));
  }
  function projectCard(p) {
    const ok = p.git && p.exists;
    const agents = Object.entries(p.agents);
    const total = agents.reduce((s, [, v]) => s + v.sessions, 0);
    return h('div', {role: 'listitem', class: 'pitem'}, h(ok ? 'button' : 'div', {class: 'project', type: ok ? 'button' : null, 'aria-disabled': ok ? null : 'true',
      onclick: ok ? () => go('#/p/' + p.id) : null},
      h('span', {class: 'badge ' + (ok ? 'ok' : 'no')}, ok ? 'Ready to track' : !p.exists ? 'Folder no longer exists' : 'No git history'),
      h('h3', {}, soft(p.name)), h('span', {class: 'path'}, soft(p.path)),
      h('div', {class: 'chips'}, agents.length ? agents.map(([a, v]) => h('span', {class: 'chip'}, h('i', {style: {background: AGENT[a].c}}),
        AGENT[a].name + ' · ' + (a === 'cursor' ? plural(v.requests, 'request') : plural(v.sessions, 'session')))) : h('span', {class: 'chip'}, 'Added by you')),
      h('div', {class: 'foot'}, h('span', {}, total ? 'Last AI activity ' + ago(p.last) : 'No AI sessions yet'),
        ok ? h('span', {class: 'go'}, 'Track →') : h('span', {}, 'VCA needs commit history'))),
      p.manual ? h('button', {class: 'btn link tiny forget', type: 'button', 'aria-label': 'Forget ' + p.name, onclick: async () => {
        store.set('folders', store.get('folders', []).filter(f => f !== p.path));
        try { S.scan = await api('/api/remove-folder', {path: p.path}); } catch (e) { /* listed until next scan */ }
        draw();
      }}, 'Forget this folder') : null);
  }
  draw();
  if (S.git === undefined) { try { S.git = (await api('/api/agents')).git !== false; } catch (e) { /* the scan will report it */ } }
  mount(h('div', {class: 'wrap fade-in'}, stepper(3), gitBanner(viewProjects),
    h('span', {class: 'eyebrow'}, 'Step 3'),
    h('h1', {style: {fontSize: '40px', marginTop: '8px'}}, 'Pick a project to track'),
    h('p', {class: 'lead'}, 'These are the folders your agents have worked in. VCA can track the ones with git history, because that’s where finished work shows up.'),
    h('div', {class: 'toolbar'}, search, toggle, h('span', {class: 'spacer'}), count),
    grid, add));
}

// ------------------------------------------------------------------ 4. dashboard
async function viewDashboard(id, ref) {
  const steps = ['Reading your agents’ history', 'Looking at your branches', 'Analysing commits, tasks and changes to your AI setup'];
  const items = steps.map(s => h('li', {}, h('span', {class: 'wait', 'aria-hidden': 'true'}), h('span', {}, s)));
  const begin = i => items[i].firstChild.replaceWith(h('span', {class: 'spinner', 'aria-hidden': 'true'}));
  const done = i => items[i].firstChild.replaceWith(h('span', {class: 'tick', 'aria-hidden': 'true'}, '✓'));
  mount(h('div', {class: 'wrap'}, h('div', {class: 'build fade-in', role: 'status'},
    h('span', {class: 'eyebrow'}, 'Building your dashboard'),
    h('h1', {style: {fontSize: '34px', marginTop: '8px'}}, 'One moment…'),
    h('ol', {}, items))));
  try {
    begin(0); await ensureScan(); done(0);
    const project = S.scan.projects.find(p => p.id === id);
    if (!project) throw new Error('That project isn’t in your list any more. Pick one again.');
    begin(1);
    if (S.loadingId !== id) { S.branches = await api('/api/branches/' + id); S.loadingId = id; S.sel = null; S.open = null; S.prov = 'all'; }
    done(1);
    S.ref = ref || S.branches.suggested;
    begin(2); S.data = await api('/api/analyze', {project: id, ref: S.ref}); done(2);
  } catch (e) {
    return mount(h('div', {class: 'wrap narrow'}, errorBox(e), h('p', {}, h('a', {href: '#/projects'}, '← Back to your projects'))));
  }
  drawDashboard();
  if (!store.get('tourDone', false) && S.data.events.length) setTimeout(startTour, 450);
}

function drawDashboard() {
  const D = S.data, E = D.events, W = D.weeks;
  if (S.sel == null || S.sel >= E.length) {
    const full = E.map((e, i) => [e, i]).filter(([e]) => e.window.after_days_observed >= e.window.days);
    S.sel = E.length ? (full.length ? full[full.length - 1][1] : E.length - 1) : null;
  }
  // crumbs: project + branch
  const sel = h('select', {class: 'select', 'aria-label': 'Branch', onchange: e => go('#/p/' + D.project.id + '?ref=' + encodeURIComponent(e.target.value))},
    S.branches.branches.map(b => h('option', {value: b.ref, selected: b.ref === S.ref ? true : null},
      b.ref + (b.changes ? '  ·  ' + plural(b.changes, 'change') : ''))));
  if (!S.branches.branches.some(b => b.ref === S.ref)) sel.prepend(h('option', {value: S.ref, selected: true}, S.ref));
  const crumb = h('span', {class: 'crumb'}, h('span', {}, 'Project'), h('b', {}, D.project.name), h('a', {href: '#/projects', class: 'tiny'}, 'Switch'), sel);

  const used = Object.entries(D.ai.sessions).filter(([, n]) => n > 0).map(([a]) => a);
  const banner = (!E.length || (S.branches.suggested !== S.ref && (S.branches.branches.find(b => b.ref === S.branches.suggested) || {}).changes > E.length))
    ? h('div', {class: 'banner'}, h('span', {}, E.length ? 'Another branch has more changes to your AI setup: ' : 'This branch has no changes to your AI setup yet. ',
      h('b', {}, S.branches.suggested), ' has ' + plural((S.branches.branches.find(b => b.ref === S.branches.suggested) || {}).changes || 0, 'change') + '.'),
      S.branches.suggested !== S.ref ? h('a', {class: 'btn dark small', href: '#/p/' + D.project.id + '?ref=' + encodeURIComponent(S.branches.suggested)}, 'Show that branch') : null)
    : null;

  mount(h('div', {class: 'wrap fade-in'}, banner,
    heroSection(D, E),
    E.length ? [chartSection(D, E, W, used), detailSection(D, E)] : emptySection(D),
    recSection(D, E, used),
    h('p', {class: 'foot'}, 'Everything on this page was computed on this computer from the git history of ', h('b', {}, D.project.ref), ' (', D.source.head, ') and the AI history of ',
      list(D.ai.scanned_agents.map(a => AGENT[a].name)) || 'no agents', '. ', D.ai.first_day ? 'AI history for this project starts ' + fmtD(D.ai.first_day) + '; earlier weeks show “no record”, not zero. ' : '',
      'A change is judged only with at least ' + D.rules.min_n + ' finished tasks on each side and no other change within ' + D.rules.confound_days + ' days.')));
  setCrumbs(crumb);
}

function nextVerdict(D, E) {
  if (!E.length) return {v: '—', l: 'No changes to judge yet'};
  if (E.some(judged)) return {v: 'Ready', l: 'See the judged changes below'};
  const L = E[E.length - 1], w = L.window, need = D.rules.min_n;
  if (w.before.with_cycle < need) return {v: 'Not in sight', l: 'Next verdict: change #' + E.length + ' had only ' + plural(w.before.with_cycle, 'task') + ' before it, so it can’t be judged'};
  if (L.confounded_with.length) return {v: 'Not in sight', l: 'Next verdict: change #' + E.length + ' overlaps another change, so it can’t be judged'};
  const lastDay = dt(D.source.last_day).getTime();
  const recent = D.tasks.filter(t => t.cycle_days != null && dt(t.end).getTime() > lastDay - 42 * DAY).length / 42;
  const left = need - w.after.with_cycle;
  if (!recent) return {v: 'Waiting', l: 'Next verdict: no tasks finished in the last 6 weeks'};
  const days = Math.ceil(left / recent);
  if (w.after_days_observed + days > w.days) return {v: 'Unlikely', l: 'Next verdict: at ' + (recent * 7).toFixed(1) + ' tasks a week, change #' + E.length + ' won’t reach ' + need + ' tasks in time'};
  return {v: fmtD(iso(lastDay + days * DAY), {day: 'numeric', month: 'short'}), l: 'Next verdict expected, at your current pace'};
}

function heroSection(D, E) {
  const J = E.filter(judged), conf = E.filter(e => e.verdict === 'Confounded'), thin = E.filter(e => e.verdict === 'Insufficient evidence');
  let answer;
  if (!E.length) answer = 'We couldn’t find any changes to your agents’ instructions on this branch, so there’s nothing to compare yet.';
  else if (!J.length) {
    const span = conf.length > 1 ? Math.round((dt(conf[conf.length - 1].date) - dt(conf[0].date)) / DAY) + 1 : 0;
    answer = 'Not yet. ' + [conf.length ? plural(conf.length, 'change') + (conf.length > 1 ? ' landed within ' + span + ' days of each other, so their effects are mixed together' : ' overlaps another') : null,
      thin.length ? plural(thin.length, 'change') + ' had too few finished tasks around ' + (thin.length > 1 ? 'them' : 'it') : null].filter(Boolean).join(', and ') + '. Click a numbered flag to see what happened after each one.';
  } else {
    const by = k => J.filter(e => e.verdict === k).length;
    answer = plural(J.length, 'change') + ' can be judged: ' + [by('Followed by shorter cycle time') && by('Followed by shorter cycle time') + ' made tasks faster',
      by('Followed by longer cycle time') && by('Followed by longer cycle time') + ' made tasks slower', by('No clear change') && by('No clear change') + ' had no clear effect'].filter(Boolean).join(', ') + '.';
  }
  const nv = nextVerdict(D, E);
  return h('section', {class: 'dash-head', id: 'answer', style: {marginBottom: '28px'}},
    h('div', {style: {flex: '1 1 560px', minWidth: 0}},
      h('span', {class: 'eyebrow'}, D.project.name + ' · ' + fmtD(D.source.first_day, {month: 'short', year: 'numeric'}) + ' – ' + fmtD(D.source.last_day, {month: 'short', year: 'numeric'})),
      h('h1', {}, 'Did your AI setup changes help you deliver more?'),
      h('p', {class: 'answer'}, answer)),
    h('div', {class: 'kpis'},
      h('div', {class: 'kpi'}, h('div', {class: 'v num'}, String(E.length)), h('div', {class: 'l'}, 'changes to your AI setup')),
      h('div', {class: 'kpi'}, h('div', {class: 'v num'}, String(J.length)), h('div', {class: 'l'}, 'can be judged so far')),
      h('div', {class: 'kpi ac'}, h('div', {class: 'v'}, nv.v), h('div', {class: 'l'}, nv.l))));
}

function aiSeries(D) {
  const keys = S.prov === 'all' ? Object.keys(D.ai.weekly) : [S.prov];
  return D.weeks.map((_, i) => keys.reduce((s, k) => s + (D.ai.weekly[k] ? D.ai.weekly[k][i] : 0), 0));
}

function chartSection(D, E, W, used) {
  const N = W.length, t0 = dt(W[0].week).getTime(), span = N * 7 * DAY;
  const xp = s => Math.max(0, Math.min(100, (dt(s).getTime() - t0) / span * 100));
  const M = [['work', 'Work landed'], ['tasks', 'Tasks finished'], ['time', 'Time per task'], ['fix', 'Fix share'], ['ai', 'AI activity']];
  const cyc = W.map(() => []);
  const idx = Object.fromEntries(W.map((w, i) => [w.week, i]));
  D.tasks.forEach(t => { const i = idx[monday(t.end)]; if (i != null && t.cycle_days != null) cyc[i].push(t.cycle_days); });
  const med = a => { if (!a.length) return null; const s = [...a].sort((x, y) => x - y), m = s.length >> 1; return s.length % 2 ? s[m] : (s[m - 1] + s[m]) / 2; };
  let series, max = 1, ticks, legend, note, fmt;
  // Agents with real token counts on this project: the only ones worth a filter or a colour key.
  const tokAgents = used.filter(a => (D.ai.weekly[a] || []).some(v => v > 0));
  if (S.prov !== 'all' && !tokAgents.includes(S.prov)) S.prov = 'all';
  if (S.metric === 'work') {
    series = W.map(w => [[w.defect + w.rework, CLS.defect[1]], [w.feature, CLS.feature[1]], [w.chore, CLS.chore[1]], [w.unclassified, CLS.unclassified[1]]]);
    max = Math.max(10, Math.ceil(Math.max(...W.map(w => w.feature + w.defect + w.rework + w.chore + w.unclassified)) / 10) * 10);
    ticks = [0, max / 2, max].map(v => [v / max, String(v)]);
    legend = [['Fix', CLS.defect[1]], ['Feature', CLS.feature[1]], ['Upkeep', CLS.chore[1]], ['Unlabelled', CLS.unclassified[1]]];
    note = 'Commits that landed each week, by the kind of work their message describes.';
    fmt = w => (w.feature + w.defect + w.rework + w.chore + w.unclassified) + ' commits';
  } else if (S.metric === 'tasks') {
    series = W.map(w => [[w.tasks, '#101318']]); max = Math.max(2, ...W.map(w => w.tasks));
    ticks = [0, Math.round(max / 2), max].map(v => [v / max, String(v)]); legend = [['Tasks finished', '#101318']];
    note = 'Pull requests and branches merged each week.'; fmt = w => plural(w.tasks, 'task');
  } else if (S.metric === 'time') {
    const lg = d => Math.log10(1 + d * 24), top = lg(40);
    series = cyc.map(a => [[med(a) == null ? 0 : lg(med(a)), '#3d5bd9']]); max = top;
    ticks = [[lg(1 / 24) / top, '1 h'], [lg(1) / top, '1 day'], [lg(7) / top, '1 week']]; legend = [['Median time per finished task', '#3d5bd9']];
    note = 'From a task’s first commit to its merge. Log scale; empty weeks finished nothing.'; fmt = (w, i) => med(cyc[i]) == null ? 'no tasks' : dur(med(cyc[i])) + ' median';
  } else if (S.metric === 'fix') {
    series = W.map(w => { const l = w.feature + w.defect + w.rework + w.chore; return [[l ? (w.defect + w.rework) / l : 0, CLS.defect[1]]]; }); max = 1;
    ticks = [[0, '0%'], [0.5, '50%'], [1, '100%']]; legend = [['Share of labelled work that fixes problems', CLS.defect[1]]];
    note = 'Unlabelled commits are left out of the share.'; fmt = w => { const l = w.feature + w.defect + w.rework + w.chore; return l ? pct((w.defect + w.rework) / l) + ' fixes' : 'nothing labelled'; };
  } else {
    const keys = S.prov === 'all' ? Object.keys(D.ai.weekly) : [S.prov];
    series = W.map((_, i) => keys.map(k => [D.ai.weekly[k][i], AGENT[k].hex]));
    max = Math.max(1, ...aiSeries(D)); const step = Math.pow(10, Math.floor(Math.log10(max))); max = Math.ceil(max / step) * step;
    ticks = [0, max / 2, max].map(v => [v / max, kTok(v)]);
    legend = tokAgents.map(a => [AGENT[a].name, AGENT[a].hex]);
    note = (S.prov === 'cursor' || (S.prov === 'all' && used.includes('cursor')) ? 'Cursor doesn’t record tokens, so it isn’t in this chart. ' : '') +
      (S.prov !== 'all' && !D.ai.sessions[S.prov] ? AGENT[S.prov].name + ' has no sessions on this project on this computer. ' : '') +
      'AI output tokens per week' + (D.ai.first_day ? ', from ' + fmtD(D.ai.first_day) + '.' : '. No AI history found for this project.');
    fmt = (w, i) => kTok(aiSeries(D)[i]) + ' tokens';
  }
  const e = E[S.sel];
  const lo = iso(dt(e.date).getTime() - 42 * DAY), hi = iso(Math.min(dt(e.date).getTime() + 42 * DAY, t0 + span));
  let last = -99, lvl = 0;
  const plotW = Math.max(240, Math.min(1180, innerWidth) - (innerWidth <= 720 ? 32 + 36 + 40 : 56 + 48 + 46));
  // The label only shows when its band is wide enough to hold it (a change near the chart edge has a clipped band).
  const shade = (a, b, tint, label) => { const w = Math.max(0, xp(b) - xp(a)); return h('div', {class: 'shade', style: {left: xp(a) + '%', width: w + '%', background: tint}}, w / 100 * plotW >= 110 ? h('span', {}, label) : null); };
  const gap = 30 / plotW * 100;  // flags closer than ~30px stack upwards
  let maxLvl = 0;
  const flags = E.map((ev, i) => {
    const x = xp(ev.date); lvl = x - last < gap ? lvl + 1 : 0; maxLvl = Math.max(maxLvl, lvl); last = x; const on = i === S.sel;
    return [h('div', {class: 'flagline', style: {left: x + '%', top: (lvl * 26 + 26) + 'px', background: on ? 'var(--accent)' : 'var(--ink)'}}),
      h('button', {class: 'flag', type: 'button', style: {left: x + '%', top: (lvl * 26) + 'px'}, 'aria-pressed': String(on),
        'aria-label': 'Change ' + (i + 1) + ', ' + fmtD(ev.date) + ': ' + ev.subject, title: fmtD(ev.date) + ' · ' + ev.subject,
        onclick: () => { S.sel = i; S.open = null; drawDashboard(); requestAnimationFrame(() => { const f = document.querySelector('.flag[aria-pressed="true"]'); f && f.focus({preventScroll: true}); }); }}, String(i + 1))];
  });
  const top = (maxLvl + 1) * 26 + 14;  // room above the bars for stacked flags
  const months = []; { const d = dt(W[0].week); d.setUTCDate(1); d.setUTCMonth(d.getUTCMonth() + 1); const step = N > 60 ? 2 : 1;
    while (d.getTime() < t0 + span) { const s = iso(d); months.push(h('span', {class: 'month', style: {left: xp(s) + '%'}}, fmtD(s, {month: 'short'}) + (d.getUTCMonth() === 0 ? ' ' + d.getUTCFullYear() : ''))); d.setUTCMonth(d.getUTCMonth() + step); } }

  return h('section', {class: 'card pad', id: 'chart-card', style: {marginBottom: '24px'}},
    h('div', {class: 'controls'},
      h('div', {class: 'seg', role: 'tablist', 'aria-label': 'What to show'}, M.map(([id, label]) => h('button', {role: 'tab', type: 'button', 'aria-selected': String(S.metric === id),
        onclick: () => { S.metric = id; drawDashboard(); requestAnimationFrame(() => { const b = document.querySelector('.seg [aria-selected="true"]'); b && b.focus({preventScroll: true}); }); }}, label))),
      S.metric === 'ai' && tokAgents.length > 1 ? h('div', {class: 'pills', role: 'group', 'aria-label': 'Which AI'}, [['all', 'All agents'], ...tokAgents.map(a => [a, AGENT[a].name])].map(([id, label]) =>
        h('button', {class: 'pill', type: 'button', 'aria-pressed': String(S.prov === id), onclick: () => { S.prov = id; drawDashboard(); }},
          id !== 'all' ? h('i', {style: {background: AGENT[id].c}}) : null, label))) : null),
    h('div', {class: 'chart', role: 'group', 'aria-label': M.find(m => m[0] === S.metric)[1] + ' per week, with ' + plural(E.length, 'change') + ' to the AI setup marked as numbered flags'},
      ticks.map(([f, label]) => h('div', {class: 'tick-line', style: {bottom: 'calc(26px + (100% - ' + (top + 26) + 'px) * ' + f.toFixed(3) + ')', borderColor: f === 0 ? 'transparent' : null}}, h('span', {}, label))),
      shade(lo, e.date, 'rgba(110,86,207,.07)', '6 weeks before'), shade(e.date, hi, 'rgba(110,86,207,.14)', '6 weeks after'),
      h('div', {class: 'plot', style: {top: top + 'px'}}, W.map((w, i) => h('div', {class: 'bar', title: 'Week of ' + fmtD(w.week) + ': ' + fmt(w, i)},
        series[i].filter(([v]) => v > 0).map(([v, c]) => h('span', {style: {height: (v / max * 100).toFixed(2) + '%', background: c}}))))),
      flags, months),
    h('div', {class: 'legend'}, legend.map(([l, c]) => h('span', {}, h('i', {style: {background: c}}), l)),
      h('span', {}, h('i', {style: {background: 'var(--ink)', borderRadius: '50%'}}), 'Change to your AI setup (click a number)')),
    h('p', {class: 'small muted', style: {margin: '8px 0 0'}}, note));
}

function windowAvg(D, from, to, getter) {
  const v = D.weeks.map((w, i) => [w.week, getter(w, i)]).filter(([wk]) => wk >= monday(from) && wk < to);
  return v.length ? v.reduce((s, [, x]) => s + x, 0) / v.length : null;
}

function detailSection(D, E) {
  const e = E[S.sel], w = e.window, i = S.sel;
  const t = dt(e.date).getTime();
  const lo = iso(t - 42 * DAY), hiA = iso(Math.min(t + 42 * DAY, dt(D.source.last_day).getTime() + DAY));
  const work = wk => wk.feature + wk.defect + wk.rework + wk.chore + wk.unclassified;
  const ai = aiSeries(D);
  const noTokens = S.prov !== 'all' && (S.prov === 'cursor' || !D.ai.sessions[S.prov]);  // nothing recorded for this agent
  const aiStart = D.ai.first_day && !noTokens ? monday(D.ai.first_day) : null;
  const firstWeek = s => monday(iso(dt(s).getTime() + 7 * DAY));  // history may start within the window's first week
  const aiB = aiStart && aiStart <= firstWeek(lo) ? windowAvg(D, lo, monday(e.date), (wk, j) => ai[j]) : null;
  const aiA = aiStart && aiStart <= firstWeek(e.date) ? windowAvg(D, e.date, hiA, (wk, j) => ai[j]) : null;
  const wB = windowAvg(D, lo, monday(e.date), work), wA = w.after_days_observed ? windowAvg(D, e.date, hiA, work) : null;
  const delta = (b, a, f, sfx) => b == null || a == null ? '' : (a - b >= 0 ? '+' : '−') + f(Math.abs(a - b)) + (sfx || '');
  const rows = [
    ['Tasks finished per week', w.before.per_week + ' (' + w.before.tasks + ')', w.after.per_week == null ? 'no data yet' : w.after.per_week + ' (' + w.after.tasks + ')', delta(w.before.per_week, w.after.per_week, v => v.toFixed(2))],
    ['Time per task (median)', dur(w.before.median_cycle), dur(w.after.median_cycle), delta(w.before.median_cycle, w.after.median_cycle, dur)],
    ['Share of tasks that fix problems', pct(w.before.defect_share), pct(w.after.defect_share), delta(w.before.defect_share, w.after.defect_share, v => Math.round(v * 100), ' pts')],
    ['Commits landed per week', wB == null ? '—' : wB.toFixed(1), wA == null ? 'no data yet' : wA.toFixed(1), delta(wB, wA, v => v.toFixed(1))],
    ['AI output tokens per week' + (S.prov !== 'all' && S.metric === 'ai' ? ' (' + AGENT[S.prov].name + ')' : ''), kTok(aiB), kTok(aiA), delta(aiB, aiA, kTok)],
  ];
  // Time per task alone can mislead: slower tasks while far more get finished is mixed news.
  const pB = w.before.per_week, pA = w.after.per_week;
  const longer = e.verdict === 'Followed by longer cycle time', shorter = e.verdict === 'Followed by shorter cycle time';
  const mixed = pB != null && pA != null && ((longer && pA >= pB * 1.25) || (shorter && pA <= pB * 0.8));
  const [vLabel, vCls] = mixed ? [longer ? 'Slower, but more done' : 'Faster, but less done', 'v-flat'] : VERDICT[e.verdict] || [e.verdict, 'v-flat'];
  const n = sha => E.findIndex(x => x.sha === sha) + 1;
  const why = e.verdict === 'Confounded' ? 'Change' + (e.confounded_with.length > 1 ? 's #' : ' #') + e.confounded_with.map(n).join(', #') + ' landed within ' + D.rules.confound_days + ' days of this one, so their effects can’t be told apart. The numbers below mix them together.'
    : e.verdict === 'Insufficient evidence' ? 'Only ' + plural(w.before.with_cycle, 'task') + ' before and ' + w.after.with_cycle + ' after with a known start and finish. A fair judgement needs at least ' + D.rules.min_n + ' on each side.' +
      (w.before.tasks > w.before.with_cycle || w.after.tasks > w.after.with_cycle ? ' Tasks merged as a single squashed commit have no known start, so they count in the table but not here.' : '')
    : e.verdict === 'No clear change' ? 'Time per task moved, but within normal ups and downs: the 80% range (' + w.interval80.join(' to ') + ' days) includes no change.'
    : 'Tasks took ' + (shorter ? 'less' : 'more') + ' time after this change, beyond normal ups and downs (80% range ' + w.interval80.join(' to ') + ' days).' +
      (mixed ? ' But ' + (longer ? 'more' : 'fewer') + ' tasks were finished: ' + pB + ' a week before, ' + pA + ' after. Look at both before deciding whether it helped.' : '');
  const around = D.tasks.filter(tk => tk.end > lo && tk.end <= hiA && tk.id !== e.delivered_by);
  const tlist = around.length ? around.map(tk => {
    const before = tk.end <= e.date, c = CLS[tk.class], open = S.open === tk.id;
    const btn = h('button', {class: 'trow', type: 'button', 'aria-expanded': String(open), onclick: () => { S.open = open ? null : tk.id; drawDashboard(); requestAnimationFrame(() => { const b = [...document.querySelectorAll('.trow')].find(x => x.dataset.id === tk.id); b && b.focus({preventScroll: true}); }); }, 'data-id': tk.id},
      h('span', {class: 'tiny', style: {fontWeight: 700, color: before ? 'var(--muted)' : 'var(--accent)'}}, before ? 'Before' : 'After'),
      h('span', {style: {minWidth: 0, overflowWrap: 'break-word'}}, h('b', {style: {fontWeight: 600}}, tk.id), ' ', h('span', {class: 'muted'}, soft(tk.title))),
      h('span', {class: 'tiny', style: {display: 'inline-flex', alignItems: 'center', gap: '6px'}}, h('i', {style: {width: '10px', height: '10px', borderRadius: '50%', background: c[1], display: 'inline-block'}}), c[0]),
      h('span', {class: 'num', style: {textAlign: 'right'}}, dur(tk.cycle_days)));
    return [btn, open ? h('div', {class: 'tdetail'}, (tk.start ? 'Started ' + fmtD(tk.start) + ', merged ' + fmtD(tk.end) : 'Merged ' + fmtD(tk.end) + ', start not recorded') + '. ' + plural(tk.commits, 'commit') + '. ' + (tk.rule === 'no rule matched' ? 'Its type couldn’t be worked out from the commit messages' : 'Type decided by ' + tk.rule) + '. Evidence: ' + tk.evidence + '.') : null];
  }) : h('p', {class: 'muted'}, 'No tasks were finished in the 6 weeks before or after this change.');

  return h('div', {class: 'grid2'},
    h('section', {class: 'card pad', id: 'detail', 'aria-live': 'polite'},
      h('div', {class: 'row', style: {gap: '10px 14px'}}, h('span', {class: 'cnum'}, String(i + 1)), h('span', {class: 'muted'}, fmtD(e.date)),
        h('span', {class: 'muted num'}, '+' + e.added + ' −' + e.removed + ' lines'), h('span', {class: 'muted tiny'}, e.sha)),
      h('h2', {style: {fontSize: '26px', lineHeight: 1.15, margin: '10px 0 0', overflowWrap: 'break-word'}}, soft(e.subject)),
      h('div', {class: 'files'}, e.files.map(f => h('code', {}, f))),
      e.delivered_by ? h('p', {class: 'small muted', style: {margin: '8px 0 0'}}, 'Arrived in ' + e.delivered_by + ', which isn’t counted on either side.') : null,
      h('div', {class: 'verdict'}, h('span', {class: 'vchip ' + vCls}, vLabel), h('p', {style: {margin: 0, color: 'var(--ink-2)'}}, why)),
      h('div', {class: 'table-scroll'}, h('table', {},
        h('thead', {}, h('tr', {}, h('th', {}, 'Measure'), h('th', {}, '6 weeks before'), h('th', {}, 'After'), h('th', {}, 'Change'))),
        h('tbody', {}, rows.map(r => h('tr', {}, r.map((c, j) => h('td', {class: j ? 'num' : null, style: j === 3 ? {color: 'var(--muted)'} : null}, c))))))),
      h('p', {class: 'small muted', style: {margin: '10px 0 0'}}, w.after_days_observed < w.days ? 'Only ' + w.after_days_observed + ' of ' + w.days + ' days after this change are in the data so far. ' : '', 'Task counts in brackets. AI tokens show “no record” where this computer has no AI history for that window.'),
      h('h3', {style: {fontSize: '16px', margin: '28px 0 6px'}}, 'Tasks finished around this change'),
      h('div', {}, tlist)),
    h('aside', {class: 'card pad', 'aria-labelledby': 'all-changes'},
      h('h3', {id: 'all-changes', style: {fontSize: '16px'}}, 'All changes to your AI setup'),
      h('p', {class: 'small muted', style: {margin: '4px 0 12px'}}, 'Edits to AGENTS.md, CLAUDE.md, skills, rules and agent settings, found in git.'),
      h('div', {class: 'clist'}, E.map((ev, j) => { const [l, c] = VERDICT[ev.verdict] || [ev.verdict, 'v-flat'];
        return h('button', {class: 'citem', type: 'button', 'aria-pressed': String(j === S.sel), onclick: () => { S.sel = j; S.open = null; drawDashboard(); document.getElementById('detail').scrollIntoView({behavior: 'smooth', block: 'start'}); }},
          h('span', {class: 'n'}, String(j + 1)),
          h('span', {style: {display: 'flex', flexDirection: 'column', gap: '3px', minWidth: 0}}, h('span', {class: 'tiny muted'}, fmtD(ev.date)),
            h('span', {style: {fontWeight: 550, minWidth: 0, overflowWrap: 'break-word'}}, soft(ev.subject)), h('span', {class: 'vchip tiny ' + c, style: {alignSelf: 'flex-start', padding: '1px 8px'}}, l))); }))));
}

function emptySection(D) {
  return h('section', {class: 'card pad', style: {marginBottom: '24px'}},
    h('h2', {style: {fontSize: '22px'}}, 'Nothing to compare on this branch yet'),
    h('p', {class: 'muted'}, 'VCA looks for edits to files that steer your agents: AGENTS.md, CLAUDE.md, LEARNINGS.md, .claude/, .cursor/rules, .codex/, skills and MCP settings. When one lands, it appears here as a flag with before-and-after numbers.'),
    h('p', {class: 'muted'}, 'So far: ' + plural(D.summary.commits, 'commit') + ', ' + plural(D.summary.tasks, 'finished task') + '.'));
}

function recSection(D, E, used) {
  const recs = [], s = D.summary;
  const conf = E.filter(e => e.verdict === 'Confounded').length;
  const thin = E.filter(e => e.verdict === 'Insufficient evidence').length;
  if (conf) recs.push({t: 'Space out changes to your AI setup', p: 'Leave at least ' + D.rules.confound_days + ' days between edits to AGENTS.md, CLAUDE.md or skills, so each one can be judged on its own.',
    why: plural(conf, 'change') + ' on this branch landed within ' + D.rules.confound_days + ' days of another, so VCA can’t tell which one made the difference.'});
  if (thin || s.tasks_with_cycle < s.tasks) recs.push({t: 'Merge work through pull requests', p: 'Each merged pull request becomes a task with a start and an end, which is what verdicts are built from.',
    why: (s.tasks - s.tasks_with_cycle) + ' of ' + plural(s.tasks, 'task') + ' have no known start (squash merges), and ' + plural(thin, 'change') + ' had too few finished tasks to judge.'});
  if (D.project.authors > 1) recs.push({pf: true, t: 'Bring your whole team’s AI work in', p: 'VCA only sees AI sessions on this computer. Paceflow brings every teammate’s sessions together, so team-wide changes are measured on team-wide work.',
    why: plural(D.project.authors, 'person', 'people') + ' commit to ' + D.project.name + ', but only this computer’s AI history is counted here.'});
  if (s.task_coverage != null && s.task_coverage < 0.6) recs.push({pf: true, t: 'Tie every commit to the AI session that wrote it', p: 'Paceflow links each AI session to the commits it produced, line by line, so work counts even when it never went through a pull request.',
    why: 'Only ' + pct(s.task_coverage) + ' of commits here belong to a task VCA can see (' + s.linked_commits + ' of ' + s.commits + ').'});
  if (used.length > 1) recs.push({pf: true, t: 'Compare your agents side by side', p: 'You use ' + list(used.map(a => AGENT[a].name)) + ' here. Paceflow compares agents on delivery and quality across all your projects.',
    why: 'This project has sessions from ' + plural(used.length, 'agent') + '.'});
  if (!recs.length) return null;
  const pfFirst = [...recs.filter(r => r.pf).slice(0, 2), ...recs.filter(r => !r.pf)];
  return h('section', {id: 'recs', style: {marginTop: '40px'}},
    h('h2', {style: {fontSize: '26px', marginBottom: '6px'}}, 'Recommended for ' + D.project.name),
    h('p', {class: 'muted', style: {margin: '0 0 18px'}}, 'Based on what VCA found in this project. Open “Why am I seeing this?” for the evidence.'),
    h('div', {class: 'recs'}, pfFirst.map(r => h('article', {class: 'rec' + (r.pf ? ' pf' : '')},
      r.pf ? h('span', {class: 'pf-tag'}, '◆ Paceflow') : h('span', {class: 'eyebrow', style: {color: 'var(--good)'}}, 'Tip'),
      h('h3', {}, r.t), h('p', {style: {margin: 0}}, r.p),
      h('details', {class: 'why'}, h('summary', {}, 'Why am I seeing this?'), h('p', {}, r.why)),
      r.pf ? h('a', {class: 'btn small', style: {background: '#fff', color: '#14121f'}, href: PACEFLOW_URL, target: '_blank', rel: 'noopener'}, 'Learn about Paceflow ↗') : null))));
}

function errorBox(e) {
  return h('div', {class: 'wrap narrow'}, h('div', {class: 'card pad', role: 'alert'},
    h('h2', {style: {fontSize: '22px'}}, 'Something went wrong'), h('p', {class: 'muted'}, e.message || String(e)),
    h('button', {class: 'btn ghost small', type: 'button', onclick: route}, 'Try again')));
}

// ------------------------------------------------------------------ guide
function openGuide() {
  const where = location.hash.startsWith('#/p/') ? 4 : location.hash.startsWith('#/projects') ? 3 : location.hash.startsWith('#/scan') ? 2 : 1;
  const onDash = where === 4 && S.data && S.data.events.length;
  const body = $('#guide-body');
  put(body, 
    h('h3', {}, 'Getting started'),
    h('ol', {class: 'gsteps'}, [['Pick your agents', 'Tell VCA which AI tools you code with.'], ['Find projects', 'VCA reads their history on this computer.'],
      ['Choose a project', 'Pick one with git history.'], ['Explore', 'Click the numbered flags to see what each change did.']].map(([t, d], i) =>
      h('li', {class: i + 1 === where ? 'here' : null}, h('span', {}, h('b', {}, t), i + 1 === where ? ' · you are here' : '', h('br'), h('span', {class: 'small'}, d))))),
    onDash ? h('p', {}, h('button', {class: 'btn primary small', type: 'button', onclick: () => { closeGuide(); startTour(); }}, 'Replay the tour')) : null,
    h('h3', {}, 'Reading the dashboard'),
    h('dl', {},
      h('dt', {}, 'Change to your AI setup'), h('dd', {}, 'A commit that edited AGENTS.md, CLAUDE.md, a skill, rules or agent settings. Shown as a numbered flag.'),
      h('dt', {}, 'Task'), h('dd', {}, 'A merged pull request or branch. Its time runs from the first commit to the merge.'),
      h('dt', {}, 'Before and after'), h('dd', {}, 'The 6 weeks either side of a change. The shaded areas on the chart.'),
      h('dt', {}, 'Fix share'), h('dd', {}, 'How much of the work was fixing problems rather than building.'),
      h('dt', {}, 'AI activity'), h('dd', {}, 'Output tokens your agents produced on this project each week.')),
    h('h3', {}, 'Why “too early to tell”?'),
    h('p', {}, 'VCA only gives a verdict when there are at least 5 finished tasks on each side and no other change within 14 days. Otherwise it says so, rather than crediting the wrong change.'),
    h('h3', {}, 'Your privacy'),
    h('p', {}, 'VCA runs on this computer and reads agent history read-only. The page only receives numbers: dates, token counts and session counts. Prompts, replies and code never reach the page and are never uploaded.'),
    h('h3', {}, 'Working in a team?'),
    h('p', {}, 'VCA sees one computer. ', h('a', {href: PACEFLOW_URL, target: '_blank', rel: 'noopener'}, 'Paceflow'), ' brings every teammate’s AI sessions together and links them to the commits they wrote.'));
  const g = $('#guide'); g.hidden = false; $('.icon-btn', g).focus();
}
function closeGuide() { $('#guide').hidden = true; $('#guide-btn').focus(); }
$('#guide-btn').addEventListener('click', openGuide);
$('#guide').addEventListener('click', e => { if (e.target.closest('[data-close]')) closeGuide(); });

// ------------------------------------------------------------------ tour
const TOUR = [
  ['#answer', 'The answer, first', 'This is VCA’s honest answer for this project, and when you can expect the next verdict.'],
  ['#chart-card', 'Your project, week by week', 'Each bar is a week of work. Switch what it shows with the tabs: work, tasks, time, fixes or AI activity.'],
  ['.flag[aria-pressed="true"]', 'Each number is a change', 'Every time someone edited your AI setup, a numbered flag appears. Click one to compare 6 weeks before and after.'],
  ['#detail', 'What happened after it', 'The verdict, the reason for it, and the numbers behind it. Click a task to see its evidence.'],
  ['#recs', 'What to do next', 'Recommendations built from your data, each with the evidence behind it.'],
];
let tourAt = 0;
function startTour() { tourAt = 0; $('#tour').hidden = false; showTour(); document.addEventListener('keydown', tourKey); addEventListener('resize', showTour); }
function endTour() { $('#tour').hidden = true; store.set('tourDone', true); document.removeEventListener('keydown', tourKey); removeEventListener('resize', showTour); }
function tourKey(e) { if (e.key === 'Escape') endTour(); }
function showTour() {
  const steps = TOUR.filter(([s]) => document.querySelector(s));
  if (tourAt >= steps.length) return endTour();
  const [sel, title, text] = steps[tourAt];
  const el = document.querySelector(sel);
  const tall = el.offsetHeight > innerHeight * 0.55;
  el.scrollIntoView({block: tall ? 'start' : 'center', behavior: 'instant'});
  if (tall) window.scrollBy(0, -80);
  clearTimeout(showTour.t);
  showTour.t = setTimeout(() => {
    const r = el.getBoundingClientRect(), pad = 8, ring = $('.tour-ring'), card = $('.tour-card');
    Object.assign(ring.style, {left: r.left - pad + 'px', top: r.top - pad + 'px', width: r.width + pad * 2 + 'px', height: r.height + pad * 2 + 'px'});
    $('#tour-step').textContent = 'Step ' + (tourAt + 1) + ' of ' + steps.length;
    $('#tour-title').textContent = title; $('#tour-text').textContent = text;
    $('#tour-next').textContent = tourAt === steps.length - 1 ? 'Done' : 'Next';
    const cw = Math.min(360, innerWidth - 32), ch = card.offsetHeight || 190;
    let left = Math.max(16, Math.min(r.left, innerWidth - cw - 16)), top;
    if (r.bottom + 16 + ch < innerHeight) top = r.bottom + 16;
    else if (r.top - 16 - ch > 64) top = r.top - 16 - ch;
    else { top = innerHeight - ch - 24; left = innerWidth - cw - 24; }
    card.style.left = left + 'px'; card.style.top = top + 'px';
    $('#tour-next').focus();
  }, 40);
}
$('#tour-next').addEventListener('click', () => { tourAt++; showTour(); });
$('#tour-skip').addEventListener('click', endTour);

// ------------------------------------------------------------------ boot
addEventListener('hashchange', route);
addEventListener('keydown', e => { if (e.key === 'Escape' && !$('#guide').hidden) closeGuide(); });
route();
