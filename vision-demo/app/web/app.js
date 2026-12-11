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
    else if (k === 'style' && typeof v === 'object') for (const [p, x] of Object.entries(v)) { if (p.startsWith('--')) el.style.setProperty(p, x); else el.style[p] = x; }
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
  if (!res.ok) throw Object.assign(new Error(data.error || 'Something went wrong.'), {status: res.status});
  return data;
}
const DAY = 864e5;
const dt = s => new Date(s + 'T00:00:00Z');
const iso = d => new Date(d).toISOString().slice(0, 10);
const fmtD = (s, o) => dt(s).toLocaleDateString('en-GB', Object.assign({timeZone: 'UTC'}, o || {day: 'numeric', month: 'short', year: 'numeric'}));
const monday = s => { const d = dt(s); d.setUTCDate(d.getUTCDate() - ((d.getUTCDay() + 6) % 7)); return iso(d); };
const dur = d => { if (d == null) return 'unknown'; const m = d * 1440; if (m < 60) return Math.max(1, Math.round(m)) + ' min'; if (d < 2) return (m / 60).toFixed(m < 600 ? 1 : 0) + ' h'; return d.toFixed(1) + ' days'; };
const kTok = v => v == null ? 'no record' : v >= 1e9 ? (v / 1e9).toFixed(2) + 'B' : v >= 1e6 ? (v / 1e6).toFixed(2) + 'M' : v >= 1e3 ? Math.round(v / 1e3) + 'k' : String(Math.round(v));
const pct = v => v == null ? 'unknown' : Math.round(v * 100) + '%';
const plural = (n, w, p) => n + ' ' + (n === 1 ? w : (p || w + 's'));
// Whole calendar days between a date and today on this computer's clock.
const localToday = () => { const d = new Date(); return iso(Date.UTC(d.getFullYear(), d.getMonth(), d.getDate())); };
const ago = s => { if (!s) return 'never'; const n = Math.round((dt(localToday()).getTime() - dt(s).getTime()) / DAY); return n <= 0 ? 'today' : n === 1 ? 'yesterday' : n < 45 ? n + ' days ago' : fmtD(s, {month: 'short', year: 'numeric'}); };
const list = a => a.length > 1 ? a.slice(0, -1).join(', ') + ' and ' + a[a.length - 1] : (a[0] || '');

const AGENT = {
  claude: {name: 'Claude Code', c: 'var(--claude)', i: 'C'},
  codex: {name: 'Codex', c: 'var(--codex)', i: 'X'},
  cursor: {name: 'Cursor', c: 'var(--cursor)', i: 'Cu'},
  opencode: {name: 'OpenCode', c: 'var(--opencode)', i: 'O'},
  copilot: {name: 'GitHub Copilot', c: 'var(--copilot)', i: 'G'},
};
const CLS = {feature: ['Feature', 'var(--feature)'], defect: ['Fix', 'var(--fix)'], rework: ['Fix', 'var(--fix)'], chore: ['Upkeep', 'var(--upkeep)'], unclassified: ['Unlabelled', 'var(--unlabelled)']};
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
  win: store.get('win', 28), pmetric: 'tasks', day: null, anchor: null, showWait: false,
  folded: store.get('sideFolded', false), sideOpen: false, cwin: null,
};

// ------------------------------------------------------------------ router
function route() {
  closeBranchMenu();
  const g = $('#guide'); if (g && !g.hidden) g.hidden = true; // its "you are here" belongs to the page it was opened on
  const [path, q] = location.hash.replace(/^#/, '').split('?');
  const params = new URLSearchParams(q || '');
  const parts = path.split('/').filter(Boolean);
  if (parts[0] === 'scan') return viewScan();
  if (parts[0] === 'projects') return viewProjects();
  if (parts[0] === 'p' && parts[1] && parts[2] === 'compare') return viewCompare(parts[1], params.get('a'), params.get('b'));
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
  if (location.hash.startsWith('#/p/')) return put(c);  // the side panel holds these on the dashboard
  if (picked.length && location.hash !== '' && location.hash !== '#/') {
    // Each picked agent as its own chip, then + to pick more.
    kids.push(h('div', {class: 'achips', role: 'group', 'aria-label': 'Agents VCA reads'}, h('span', {class: 'achips-k'}, 'Agents'),
      [...S.picked].map(a => h('span', {class: 'achip'}, h('span', {class: 'av', style: {background: AGENT[a].c}}, AGENT[a].i), AGENT[a].name)),
      h('a', {href: '#/', class: 'achip-add', title: 'Add or remove agents', 'aria-label': 'Add or remove agents'}, '+')));
  }
  if (extra) kids.push(extra);
  put(c, ...kids);
}

// ------------------------------------------------------------------ the 3D session network
// Agent sessions as a slowly turning 3D network: a glowing hub per agent, a dot per session around it.
// Links near the pointer light up. The numbers it draws are also written out in the page.
let themeTick = 0;
const cssVar = name => getComputedStyle(document.documentElement).getPropertyValue(name).trim();
function network({agents, perAgent, className, label, cx = 0.5, size = 0.6}) {
  const cv = h('canvas', label ? {class: className, role: 'img', 'aria-label': label} : {class: className, 'aria-hidden': 'true'});
  let seed = 7; const rnd = () => (seed = seed * 16807 % 2147483647) / 2147483647;
  const ring = agents.length > 1 ? 0.48 : 0;
  const ang = agents.map((_, k) => k / agents.length * Math.PI * 2 + 0.5);
  const nodes = agents.map(([id], k) => { const a = ang[k];
    return {x: Math.cos(a) * ring, y: (rnd() - 0.5) * 0.5, z: Math.sin(a) * ring, hub: id}; });
  agents.forEach(([, n], k) => { const c = nodes[k], m = perAgent(n);
    for (let i = 0; i < m; i++) { const u = rnd() * 2 - 1, th = rnd() * Math.PI * 2, r = 0.18 + Math.pow(rnd(), 0.7) * 0.42, q = Math.sqrt(1 - u * u);
      nodes.push({x: c.x + q * Math.cos(th) * r, y: c.y + u * r * 0.8, z: c.z + q * Math.sin(th) * r, of: k, ph: rnd() * 6.3}); } });
  const still = matchMedia('(prefers-reduced-motion: reduce)').matches;
  let px = -1e4, py = -1e4, tx = 0, ty = 0, mx = 0, my = 0, tick = -1, col = {};
  const t0 = performance.now();
  // Turning: a slow spin, or, with an agent picked, the shortest turn until its hub faces you.
  let rot = 0, last = t0, fk = -1;
  cv.focus = id => { fk = agents.findIndex(([a]) => a === id); if (still && fk >= 0 && ring) rot = -Math.PI / 2 - ang[fk]; };
  // Draw only while the network is on screen; scrolled away, it rests until it comes back.
  let onScreen = true, resting = false;
  const io = new IntersectionObserver(es => { onScreen = es[es.length - 1].isIntersecting; if (onScreen && resting) { resting = false; requestAnimationFrame(frame); } });
  io.observe(cv);
  const stop = () => { cv.running = false; resting = false; removeEventListener('pointermove', onMove); io.disconnect(); };
  const onMove = e => { if (!cv.isConnected) return stop(); const r = cv.getBoundingClientRect(); px = e.clientX - r.left; py = e.clientY - r.top;
    const inside = px > 0 && py > 0 && px < r.width && py < r.height;
    tx = inside ? px / r.width - 0.5 : 0; ty = inside ? py / r.height - 0.5 : 0; if (!inside) { px = py = -1e4; } };
  const frame = now => {
    if (!cv.isConnected) return stop();
    if (!onScreen) { resting = true; return; }
    if (tick !== themeTick) { tick = themeTick; col = {node: cssVar('--net-node'), link: cssVar('--net-link'), hot: cssVar('--net-hot'), label: cssVar('--net-label'),
      agent: Object.fromEntries(agents.map(([id]) => [id, cssVar('--' + id) || cssVar('--accent')]))}; }
    const w = cv.clientWidth, ht = cv.clientHeight, dpr = devicePixelRatio || 1;
    if (!w || !ht) { requestAnimationFrame(frame); return; }
    if (cv.width !== Math.round(w * dpr) || cv.height !== Math.round(ht * dpr)) { cv.width = Math.round(w * dpr); cv.height = Math.round(ht * dpr); }
    const g = cv.getContext('2d'); g.setTransform(dpr, 0, 0, dpr, 0, 0); g.clearRect(0, 0, w, ht);
    mx += (tx - mx) * 0.06; my += (ty - my) * 0.06;
    const step = Math.min(0.05, Math.max(0, (now - last) / 1000)); last = now;
    if (fk >= 0 && ring) { let d = (-Math.PI / 2 - ang[fk] - rot) % (Math.PI * 2); if (d > Math.PI) d -= Math.PI * 2; if (d < -Math.PI) d += Math.PI * 2; rot += still ? d : d * Math.min(1, step * 3); }
    else if (!still) rot += step * 0.12;
    const t = still ? 0 : (now - t0) / 1000, ry = rot + mx * 1.6, rx = 0.28 + my * 0.9;
    const R = Math.min(w * 0.5, ht) * size, ox = w * cx, oy = ht * 0.5, cy = Math.cos(ry), sy = Math.sin(ry), cxr = Math.cos(rx), sxr = Math.sin(rx);
    const P = nodes.map(n => { const bob = n.ph != null ? Math.sin(t * 0.8 + n.ph) * 0.015 : 0;
      const x = n.x * cy - n.z * sy, z1 = n.x * sy + n.z * cy, y = (n.y + bob) * cxr - z1 * sxr, z = (n.y + bob) * sxr + z1 * cxr, s = 2.6 / (2.6 + z);
      return {x: ox + x * R * s, y: oy + y * R * s, s, z, n}; });
    const lim = 40 + R * 0.12, hr = Math.min(80, R * 0.32), hot = new Set();
    if (px > -1e3) P.map((p, i) => [(p.x - px) ** 2 + (p.y - py) ** 2, i]).filter(([d]) => d < hr * hr).sort((a, b) => a[0] - b[0]).slice(0, 10).forEach(([, i]) => hot.add(i));
    P.forEach((p, i) => { p.i = i; p.dim = fk >= 0 && (p.n.hub ? agents[i][0] !== agents[fk][0] : p.n.of !== fk); });
    for (let i = 0; i < P.length; i++) { const a = P[i];
      for (let j = i + 1; j < P.length; j++) { const b = P[j], d = Math.hypot(a.x - b.x, a.y - b.y);
        const tie = (a.n.hub && b.n.of === i) || (b.n.hub && a.n.of === j);
        if (d < lim || (tie && d < lim * 2.4)) { const lit = hot.has(i) && hot.has(j);
          g.globalAlpha = (lit ? Math.max(0.5, 1 - d / (lim * 2.4)) : (tie ? 0.55 : 1 - d / lim)) * (a.dim || b.dim ? 0.25 : 1);
          g.strokeStyle = lit ? col.hot : col.link; g.lineWidth = lit ? 1.6 : 1;
          g.beginPath(); g.moveTo(a.x, a.y); g.lineTo(b.x, b.y); g.stroke(); } } }
    g.globalAlpha = 1;
    P.slice().sort((a, b) => b.z - a.z).forEach(p => {
      if (p.n.hub) { const c = col.agent[p.n.hub], on = fk >= 0 && !p.dim, r = (on ? 11 : 8) * p.s;
        g.globalAlpha = p.dim ? 0.3 : 1;
        g.shadowColor = c; g.shadowBlur = on ? 34 : 22; g.fillStyle = c; g.beginPath(); g.arc(p.x, p.y, r, 0, 6.3); g.fill(); g.shadowBlur = 0;
        g.fillStyle = col.label; g.font = (on ? '700 15px' : '600 13px') + ' Inter, "Segoe UI", sans-serif'; g.textAlign = 'center'; g.fillText(AGENT[p.n.hub].name, p.x, p.y - r - 9); g.globalAlpha = 1; }
      else { const lit = hot.has(p.i); g.fillStyle = lit ? col.hot : col.node; g.globalAlpha = (lit ? 1 : Math.min(1, 0.45 + 0.55 * (p.s - 0.7) / 0.6)) * (p.dim ? 0.22 : 1);
        g.beginPath(); g.arc(p.x, p.y, (lit ? 3.6 : 2.3) * p.s, 0, 6.3); g.fill(); g.globalAlpha = 1; } });
    requestAnimationFrame(frame);
  };
  cv.start = () => { if (cv.running) return; cv.running = true; io.observe(cv); addEventListener('pointermove', onMove, {passive: true}); requestAnimationFrame(frame); };
  cv.start();
  return cv;
}
// The dashboard redraws on every click; keep one network per project so it doesn't jump back to its start.
// Each dot stands for a few of your prompts (sessions when no prompts were counted), grouped by agent.
function projectNetwork(D) {
  const key = D.project.id + '|' + D.project.ref;
  if (S.net && S.net.key === key) { S.net.cv.start(); S.net.cv.focus(S.prov === 'all' ? null : S.prov); return S.net.cv; }
  const prompts = {};
  Object.values(D.daily_ai || {}).forEach(r => Object.entries(r.prompts || {}).forEach(([a, n]) => { prompts[a] = (prompts[a] || 0) + n; }));
  const unit = Object.values(prompts).some(n => n > 0) ? 'prompt' : 'session';
  const counts = unit === 'prompt' ? prompts : D.ai.sessions;
  const used = Object.entries(counts).filter(([a, n]) => n > 0 && AGENT[a]).sort((a, b) => b[1] - a[1]);
  const agents = used.length ? used : D.ai.scanned_agents.filter(a => AGENT[a]).map(a => [a, 0]);
  const total = used.reduce((s, [, n]) => s + n, 0), per = Math.max(1, Math.ceil(total / 140));
  const label = used.length ? 'Your ' + unit + 's on this project, by agent: ' + used.map(([a, n]) => AGENT[a].name + ' ' + n).join(', ') + '.' : 'No agent sessions found for this project.';
  const cv = network({agents, className: 'net', label, cx: innerWidth > 900 ? 0.74 : 0.5, size: innerWidth > 900 ? 0.5 : 0.85,
    perAgent: n => n ? Math.max(3, Math.round(n / per)) : 0});
  S.net = {key, cv, total, per, unit};
  cv.focus(S.prov === 'all' ? null : S.prov);
  return cv;
}

// ------------------------------------------------------------------ side panel (dashboard and comparison)
// Everything you can switch, in one dark panel: the project, who did the work, the branch, and
// where you are on the page. It folds into a slim rail; on small screens it sits above the page.
const ZONES = [['z-overview', 'The answer', 'var(--z1)'], ['z-attention', 'What needs you', 'var(--z2)'], ['z-pulse', 'How it’s going', 'var(--z4)'],
  ['z-changes', 'AI changes and results', 'var(--z5)'], ['z-recs', 'What to try next', 'var(--z3)']];
const ICON = {
  folder: '<path d="M2 4.5h4l1.5 1.5H14v6.5H2z" stroke-linejoin="round"/>',
  branch: '<circle cx="4.5" cy="3.5" r="1.6"/><circle cx="4.5" cy="12.5" r="1.6"/><circle cx="11.5" cy="5.5" r="1.6"/><path d="M4.5 5.1v5.8M11.5 7.1c0 2.4-2 3-7 3.8"/>',
  compare: '<path d="M3 5h10M3 11h10M10 2l3 3-3 3M6 8l-3 3 3 3" stroke-linejoin="round"/>',
  fold: '<path d="M10 3.5L5.5 8l4.5 4.5" stroke-linejoin="round"/>',
  search: '<circle cx="7" cy="7" r="4.5"/><path d="M10.5 10.5L14 14"/>',
  back: '<path d="M13 8H3.5M7 4L3 8l4 4" stroke-linejoin="round"/>',
  swap: '<path d="M4 3v10M4 13l-2.5-2.5M4 13l2.5-2.5M12 13V3M12 3L9.5 5.5M12 3l2.5 2.5" stroke-linejoin="round"/>',
};
function icon(name) {
  const s = document.createElementNS('http://www.w3.org/2000/svg', 'svg');
  s.setAttribute('viewBox', '0 0 16 16'); s.setAttribute('class', 'ico'); s.setAttribute('aria-hidden', 'true');
  s.setAttribute('fill', 'none'); s.setAttribute('stroke', 'currentColor'); s.setAttribute('stroke-width', '1.6'); s.setAttribute('stroke-linecap', 'round');
  s.innerHTML = ICON[name]; return s;
}
const short = ref => ref.replace(/^origin\//, '');
const remoteOf = ref => (S.branches.branches.find(b => b.ref === ref) || {}).local === false;

// Each agent's share of your prompts on this project (sessions when no prompts were counted).
function agentShare(D) {
  const prompts = {};
  Object.values(D.daily_ai || {}).forEach(r => Object.entries(r.prompts || {}).forEach(([a, n]) => { prompts[a] = (prompts[a] || 0) + n; }));
  const unit = Object.values(prompts).some(n => n > 0) ? 'prompt' : 'session';
  const counts = unit === 'prompt' ? prompts : D.ai.sessions;
  const list = Object.entries(counts).filter(([a, n]) => n > 0 && AGENT[a]).sort((a, b) => b[1] - a[1]);
  const total = list.reduce((s, [, n]) => s + n, 0);
  return {unit, list, total, share: a => total ? (counts[a] || 0) / total : 0};
}
function builtBy(D) {
  const A = agentShare(D);
  if (!A.list.length) return null;
  const [top] = A.list[0], rest = A.list.slice(1).map(([a]) => AGENT[a].name + ' ' + pct(A.share(a)));
  return h('p', {class: 'built'}, h('span', {class: 'av', style: {background: AGENT[top].c}}, AGENT[top].i),
    h('span', {}, A.list.length === 1 ? ['Built with ', h('b', {}, AGENT[top].name), ' (all of your ' + A.unit + 's here)']
      : ['Built mostly with ', h('b', {}, AGENT[top].name), ' (' + pct(A.share(top)) + ' of your ' + A.unit + 's here), then ' + list(rest) + '.']));
}

function setAgent(id) {
  S.prov = id;
  if (S.net) S.net.cv.focus(id === 'all' ? null : id);
  if (location.hash.includes('/compare')) drawSide(); else drawDashboard();
}

const isNarrow = () => matchMedia('(max-width: 900px)').matches;
function toggleSide() {
  if (isNarrow()) S.sideOpen = !S.sideOpen;
  else { S.folded = !S.folded; store.set('sideFolded', S.folded); }
  const d = $('.dash'); if (!d) return;
  d.classList.toggle('folded', !!S.folded); d.classList.toggle('m-open', !!S.sideOpen);
  const b = $('.side-fold'); const open = isNarrow() ? S.sideOpen : !S.folded;
  b.setAttribute('aria-expanded', String(open)); b.setAttribute('aria-label', (open ? 'Hide' : 'Show') + ' the side panel'); b.title = open ? 'Hide panel' : 'Show panel';
}

function sidePanel(D, page) {
  const A = agentShare(D), B = S.branches.branches, cur = S.ref;
  const open = isNarrow() ? S.sideOpen : !S.folded;
  const fold = h('button', {class: 'side-fold', type: 'button', onclick: toggleSide, 'aria-controls': 'side-body', 'aria-expanded': String(open),
    'aria-label': (open ? 'Hide' : 'Show') + ' the side panel', title: open ? 'Hide panel' : 'Show panel'}, icon('fold'));
  const row = (cls, attrs, ic, label, extra) => h('button', Object.assign({class: 'srow ' + cls, type: 'button', title: typeof label === 'string' ? label : null}, attrs), ic, h('span', {class: 'lbl'}, label), extra);

  const still = page === 'compare';
  const agents = still && A.list.length ? [A.list.map(([a]) => row('agent', {disabled: true, title: AGENT[a].name + ', ' + pct(A.share(a)) + ' of your ' + A.unit + 's'},
      h('span', {class: 'av', style: {background: AGENT[a].c}}, AGENT[a].i), AGENT[a].name, [h('small', {}, pct(A.share(a))), h('span', {class: 'share'}, h('i', {style: {width: (A.share(a) * 100).toFixed(1) + '%', background: AGENT[a].c}}))])),
    h('p', {class: 'side-none'}, 'A comparison counts every agent’s work.')]
    : A.list.length ? [
    row('agent', {'aria-pressed': String(S.prov === 'all'), onclick: () => setAgent('all'), title: 'All agents'}, h('span', {class: 'av all'}, 'All'), 'All agents', h('small', {}, String(A.total))),
    A.list.map(([a, n]) => row('agent', {'aria-pressed': String(S.prov === a), onclick: () => setAgent(a), title: AGENT[a].name + ', ' + pct(A.share(a)) + ' of your ' + A.unit + 's'},
      h('span', {class: 'av', style: {background: AGENT[a].c}}, AGENT[a].i), AGENT[a].name, [h('small', {}, pct(A.share(a))), h('span', {class: 'share'}, h('i', {style: {width: (A.share(a) * 100).toFixed(1) + '%', background: AGENT[a].c}}))]))]
    : h('p', {class: 'side-none'}, 'No agent history for this project on this computer yet.');

  const others = [S.branches.suggested, ...B.map(b => b.ref)].filter((r, i, a) => r !== cur && a.indexOf(r) === i).slice(0, 3);
  const bInfo = ref => B.find(b => b.ref === ref) || {ref, changes: null};
  const brow = (ref, on) => row('branch' + (on ? ' on' : ''), {onclick: e => openBranchMenu({mode: 'switch', focus: ref, from: e.currentTarget}), 'aria-haspopup': 'dialog', title: ref + (on ? ' (the branch you’re viewing)' : '')},
    on ? h('span', {class: 'bdot'}) : h('span', {class: 'bdot off'}), soft(ref), bInfo(ref).changes != null ? h('small', {}, String(bInfo(ref).changes)) : null);

  const nav = page === 'compare'
    ? h('a', {class: 'srow navback', href: '#/p/' + D.project.id + '?ref=' + encodeURIComponent(cur), title: 'Back to the dashboard'}, icon('back'), h('span', {class: 'lbl'}, 'Back to the dashboard'))
    : h('ul', {class: 'snav'}, ZONES.map(([id, label, c]) => h('li', {}, h('a', {href: '#' + id, 'data-zone': id, style: {'--zc': c}, title: label,
        onclick: e => { e.preventDefault(); const z = document.getElementById(id); z && z.scrollIntoView({behavior: 'smooth', block: 'start'}); if (isNarrow() && S.sideOpen) toggleSide(); }},
      h('i', {}), h('span', {class: 'lbl'}, label)))));

  const who = S.prov !== 'all' && AGENT[S.prov] ? AGENT[S.prov].name : 'All agents';
  return h('aside', {class: 'side', 'aria-label': 'Project, agents and branch'},
    h('div', {class: 'side-head'}, h('span', {class: 'side-k'}, 'Project'),
      h('span', {class: 'side-sum'}, h('b', {}, D.project.name), ' · ', short(cur), ' · ', who), fold),
    h('div', {class: 'side-body', id: 'side-body'},
      // In the folded strip the folder icon opens the panel; leaving the dashboard is the job of "Change" in the open panel.
      h('a', {class: 'srow proj', href: '#/projects', title: S.folded && !isNarrow() ? D.project.name + ': show the panel' : D.project.name + ': change project',
        onclick: e => { if (S.folded && !isNarrow()) { e.preventDefault(); toggleSide(); } }},
        icon('folder'), h('span', {class: 'lbl'}, soft(D.project.name)), h('small', {class: 'link'}, 'Change')),
      h('div', {class: 'side-k'}, 'Who did the work'), agents,
      h('div', {class: 'side-k'}, 'Branch'),
      brow(cur, true), others.map(r => brow(r, false)),
      B.length > others.length + 1 ? row('more', {onclick: e => openBranchMenu({mode: 'switch', from: e.currentTarget}), 'aria-haspopup': 'dialog'}, h('span', {class: 'bdot none'}), 'All ' + plural(B.length, 'branch', 'branches')) : null,
      h('button', {class: 'scompare', type: 'button', 'aria-haspopup': 'dialog', title: 'Compare two branches', onclick: e => openBranchMenu({mode: 'compare', from: e.currentTarget})}, icon('compare'), h('span', {class: 'lbl'}, 'Compare two branches')),
      h('div', {class: 'side-k'}, page === 'compare' ? 'Comparing' : 'On this page'), nav));
}
function drawSide() { const old = $('.side'); if (old && S.data) old.replaceWith(sidePanel(S.data, location.hash.includes('/compare') ? 'compare' : 'dash')); }

// Light up the section you're reading in the panel.
function watchZones() {
  if (S.spy) S.spy.disconnect();
  document.querySelectorAll('.snav a').forEach(a => { a.parentElement.hidden = !document.getElementById(a.dataset.zone); });
  const zs = ZONES.map(([id]) => document.getElementById(id)).filter(Boolean);
  if (!zs.length) return;
  const seen = new Map();
  S.spy = new IntersectionObserver(es => {
    es.forEach(e => seen.set(e.target.id, e.isIntersecting));
    const on = zs.find(z => seen.get(z.id)) || null;
    document.querySelectorAll('.snav a').forEach(a => a.classList.toggle('on', !!on && a.dataset.zone === on.id));
  }, {rootMargin: '-30% 0px -60% 0px'});
  zs.forEach(z => S.spy.observe(z));
}
// Each part of the dashboard is a full-width band with its own colour and a coloured label.
// When a section's own heading already says the label, that heading becomes the label instead of repeating it.
function zone(i, ...kids) {
  const inner = h('div', {class: 'zin'}, kids), name = ZONES[i][1], h2 = inner.querySelector('h2');
  if (i && h2 && h2.textContent.trim().toLowerCase() === name.toLowerCase()) h2.classList.add('zlabel');
  else if (i) inner.prepend(h('p', {class: 'zlabel'}, name));
  return h('section', {class: 'zone', id: ZONES[i][0], style: {'--zc': ZONES[i][2]}, 'aria-label': name}, inner);
}

// ------------------------------------------------------------------ branch menu
// Switch to a branch, or pick one to compare with yours. Pointing at a branch previews it.
function closeBranchMenu() {
  const m = $('.bmenu-wrap'); if (!m) return;
  m.remove(); document.removeEventListener('keydown', menuKey, true);
  if (S.menuFrom && S.menuFrom.isConnected) S.menuFrom.focus({preventScroll: true});
}
function menuKey(e) {
  const m = $('.bmenu'); if (!m) return;
  if (e.key === 'Escape') { e.preventDefault(); e.stopPropagation(); closeBranchMenu(); return; }
  if (e.key === 'ArrowDown' || e.key === 'ArrowUp') {
    const rows = [...m.querySelectorAll('.brow:not([hidden])')]; if (!rows.length) return;
    e.preventDefault();
    const i = rows.indexOf(document.activeElement), n = e.key === 'ArrowDown' ? (i + 1) % rows.length : (i <= 0 ? rows.length - 1 : i - 1);
    rows[n].focus({preventScroll: true});
    const L = m.querySelector('.blist'), r = rows[n], top = r.offsetTop - L.offsetTop;
    if (top < L.scrollTop) L.scrollTop = top - 8;
    else if (top + r.offsetHeight > L.scrollTop + L.clientHeight) L.scrollTop = top + r.offsetHeight - L.clientHeight + 8;
  }
}
function openBranchMenu({mode = 'switch', focus = null, from = null, pick = 'b'}) {
  closeBranchMenu();
  S.menuFrom = from; S.menuMode = mode;
  const D = S.data, B = S.branches.branches, cur = S.ref, pid = D.project.id;
  // Tag the branch with the most AI-setup changes only when exactly one has that many.
  const top = Math.max(0, ...B.map(b => b.changes)), most = B.filter(b => b.changes === top).length === 1 ? top : -1;
  const preview = h('div', {class: 'bprev', 'aria-live': 'polite'});
  const seg = h('div', {class: 'bseg', role: 'group', 'aria-label': 'What to do with a branch'});
  const cmpA = () => S.cmpA || cur;
  const act = ref => {
    if (S.menuMode === 'compare') {
      const onCmp = location.hash.includes('/compare');
      const a = pick === 'a' ? ref : (onCmp ? cmpA() : cur), b = pick === 'a' ? (onCmp && S.cmpB ? S.cmpB : cur) : ref;
      closeBranchMenu(); go('#/p/' + pid + '/compare?a=' + encodeURIComponent(a) + '&b=' + encodeURIComponent(b));
    } else { closeBranchMenu(); go('#/p/' + pid + '?ref=' + encodeURIComponent(ref)); }
  };
  const drawSeg = () => put(seg, [['switch', 'Switch to it'], ['compare', 'Compare with mine']].map(([m, l]) =>
    h('button', {type: 'button', 'aria-pressed': String(S.menuMode === m), onclick: () => { S.menuMode = m; drawSeg(); show(shown); }}, l)));
  let shown = null, ask = 0;
  // A short list of AI-setup changes: the file it touched and the day.
  const chList = (items, title) => items.length ? h('div', {class: 'bp-list'}, h('p', {class: 'bp-k'}, title),
    h('ul', {}, items.slice(0, 3).map(c => h('li', {}, h('span', {class: 'bp-file'}, soft((c.files || [])[0] || 'setup')),
      h('span', {class: 'bp-sub'}, c.subject), h('span', {class: 'bp-date'}, fmtD(c.date, {day: 'numeric', month: 'short', year: 'numeric'}))))),
    items.length > 3 ? h('p', {class: 'bp-more'}, 'and ' + plural(items.length - 3, 'more change')) : null) : null;
  const show = async ref => {
    shown = ref;
    list.querySelectorAll('.brow.hl').forEach(r => r.classList.remove('hl'));
    const row = ref && [...list.querySelectorAll('.brow')].find(r => r.dataset.ref === ref); if (row) row.classList.add('hl');
    if (!ref) return put(preview, h('p', {class: 'bp-empty'}, 'Point at a branch to see what it has.'));
    const b = B.find(x => x.ref === ref) || {ref, changes: 0, local: true}, mine = ref === cur;
    const when = !b.last ? '' : /ago|today|yesterday/.test(ago(b.last)) ? 'Last commit ' + ago(b.last) : 'Last commit in ' + ago(b.last);
    const facts = h('div', {class: 'bp-facts'}, h('p', {class: 'bp-line muted'}, 'Checking what it has that yours doesn’t…'));
    const btns = mine ? null : h('div', {class: 'bp-btns'},
      h('button', {class: 'btn ' + (S.menuMode === 'compare' ? 'ghost' : 'primary') + ' small', type: 'button', onclick: () => { closeBranchMenu(); go('#/p/' + pid + '?ref=' + encodeURIComponent(ref)); }}, 'Switch to it'),
      h('button', {class: 'btn ' + (S.menuMode === 'compare' ? 'primary' : 'ghost') + ' small', type: 'button', onclick: () => { closeBranchMenu(); go('#/p/' + pid + '/compare?a=' + encodeURIComponent(cur) + '&b=' + encodeURIComponent(ref)); }}, 'Compare with mine'));
    put(preview, h('span', {class: 'bp-where'}, b.local === false ? 'On the shared copy (' + ref.split('/')[0] + ')' : 'On this computer'),
      h('h4', {}, soft(ref)),
      h('p', {class: 'bp-line'}, [when, plural(b.changes || 0, 'change') + ' to your AI setup'].filter(Boolean).join(' · ')),
      btns,
      mine ? [h('p', {class: 'bp-line bp-here'}, 'This is the branch you’re viewing now.'), chList([...D.events].reverse(), 'Its latest changes to your AI setup')] : facts);
    if (mine) return;
    const n = ++ask;
    try {
      const d = await cachedDiff(pid, cur, ref);
      if (n !== ask || !facts.isConnected) return;
      put(facts, !d.b_only.length && !d.a_only.length ? h('p', {class: 'bp-line'}, 'It has the same changes to your AI setup as yours.')
          : d.b_only.length ? chList(d.b_only, 'Only on this branch') : h('p', {class: 'bp-line'}, 'Nothing here that yours doesn’t have.'),
        chList(d.a_only, 'Only on your branch'));
    } catch (e) { if (n === ask && facts.isConnected) put(facts, h('p', {class: 'bp-line muted'}, 'Couldn’t compare its history with yours.')); }
  };
  const rowFor = b => h('button', {class: 'brow' + (b.ref === focus ? ' hl' : ''), type: 'button', 'data-ref': b.ref, title: b.ref, onclick: () => act(b.ref),
      onmouseenter: () => show(b.ref), onfocus: () => show(b.ref), 'aria-current': b.ref === cur ? 'true' : null},
    b.ref === cur ? h('span', {class: 'bcheck', 'aria-hidden': 'true'}, '✓') : h('span', {class: 'bcheck'}),
    h('span', {class: 'bname'}, soft(b.ref), b.ref === cur || (b.changes === most && most > 0) ? h('span', {class: 'btags'},
      b.ref === cur ? h('span', {class: 'btag here'}, 'Viewing') : null, b.changes === most && most > 0 ? h('span', {class: 'btag'}, 'Most changes') : null) : null),
    h('span', {class: 'bmeta'}, plural(b.changes, 'change')));
  const local = B.filter(b => b.local !== false), shared = B.filter(b => b.local === false);
  const groups = [['On this computer', local], ['On the shared copy', shared]].filter(([, l]) => l.length).map(([t, l]) =>
    h('div', {class: 'bgroup'}, h('div', {class: 'bgroup-t'}, t), l.map(rowFor)));
  const list = h('div', {class: 'blist'}, groups);
  const none = h('p', {class: 'bp-empty', hidden: true}, 'No branch matches.');
  const search = h('input', {class: 'bsearch', type: 'search', placeholder: 'Find a branch', 'aria-label': 'Find a branch',
    oninput: e => { const q = e.target.value.trim().toLowerCase(); let any = false;
      list.querySelectorAll('.brow').forEach(r => { const hit = !q || r.dataset.ref.toLowerCase().includes(q); r.hidden = !hit; any = any || hit; });
      list.querySelectorAll('.bgroup').forEach(g => { g.hidden = ![...g.querySelectorAll('.brow')].some(r => !r.hidden); }); none.hidden = any; },
    onkeydown: e => { if (e.key !== 'Enter') return; e.preventDefault();
      const q = e.target.value.trim().toLowerCase(), rows = [...list.querySelectorAll('.brow:not([hidden])')];
      const r = rows.find(x => x.dataset.ref.toLowerCase() === q) || rows.find(x => short(x.dataset.ref).toLowerCase() === q) || rows[0];
      if (r) act(r.dataset.ref); }});
  drawSeg();
  const menu = h('div', {class: 'bmenu', role: 'dialog', 'aria-modal': 'true', 'aria-label': 'Branches'},
    h('div', {class: 'bmenu-l'}, seg, h('label', {class: 'bsearch-wrap'}, icon('search'), search), list, none),
    preview);
  const wrap = h('div', {class: 'bmenu-wrap', onmousedown: e => { if (e.target === wrap) closeBranchMenu(); }}, menu);
  document.body.append(wrap);
  // Beside the panel on wide screens; a sheet on small ones.
  if (!isNarrow()) {
    const side = $('.side').getBoundingClientRect(), a = from ? from.getBoundingClientRect() : side;
    menu.style.left = Math.round(side.right + 10) + 'px';
    menu.style.top = Math.round(Math.max(76, Math.min(a.top - 20, innerHeight - menu.offsetHeight - 16))) + 'px';
  }
  show(focus || cur);
  document.addEventListener('keydown', menuKey, true);
  (focus ? list.querySelector('.brow.hl') : search).focus({preventScroll: true});
  // Scroll only the list, never the menu itself, so the top of the menu stays in view.
  const hl = list.querySelector('.brow.hl');
  if (hl) list.scrollTop = Math.max(0, hl.offsetTop - list.offsetTop - list.clientHeight / 2 + hl.offsetHeight / 2);
}
S.diffs = new Map();
function cachedDiff(pid, a, b) {
  const k = pid + '\n' + a + '\n' + b;
  if (!S.diffs.has(k)) S.diffs.set(k, api('/api/setup-diff/' + pid + '?a=' + encodeURIComponent(a) + '&b=' + encodeURIComponent(b)).catch(e => { S.diffs.delete(k); throw e; }));
  return S.diffs.get(k);
}

// ------------------------------------------------------------------ compare two branches
// Same project, same period, two branches: which one is doing better, in plain words.
const CWIN = [[42, 'Last 6 weeks'], [90, 'Last 3 months'], [0, 'All time']];
async function analyzed(id, ref) {
  S.byRef = S.byRef || new Map();
  const k = id + '\n' + ref;
  if (!S.byRef.has(k)) S.byRef.set(k, api('/api/analyze', {project: id, ref}).catch(e => { S.byRef.delete(k); throw e; }));
  return S.byRef.get(k);
}
async function viewCompare(id, a, b) {
  mount(h('div', {class: 'wrap'}, h('div', {class: 'build fade-in', role: 'status'}, h('span', {class: 'eyebrow'}, 'Comparing branches'), h('h1', {style: {fontSize: '34px', marginTop: '8px'}}, 'One moment…'),
    h('p', {class: 'muted'}, 'Reading both branches’ history.'))));
  let A, Bd, diff;
  try {
    await ensureScan();
    if (!S.scan.projects.find(p => p.id === id)) throw new Error('That project isn’t in your list any more. Pick one again.');
    if (S.loadingId !== id) { S.branches = await api('/api/branches/' + id); S.loadingId = id; S.sel = null; S.open = null; S.prov = 'all'; S.day = null; S.anchor = null; S.showWait = false; S.net = null; }
    a = a || S.ref || S.branches.suggested; b = b || S.branches.branches.map(x => x.ref).find(r => r !== a) || a;
    const got = await Promise.allSettled([analyzed(id, a), analyzed(id, b), cachedDiff(id, a, b)]);
    const bad = got.findIndex(g => g.status === 'rejected');
    if (bad >= 0) {
      const e = got[bad].reason;
      if (thin(e) && bad < 2) { const ok = got[0].status === 'fulfilled' ? a : got[1].status === 'fulfilled' ? b : (S.data && S.data.project.id === id ? S.ref : null);
        if (ok && got[0].status === 'fulfilled') { S.data = got[0].value; S.ref = a; } return mount(thinBranch(id, bad === 0 ? a : b, ok, 'compare')); }
      throw e;
    }
    [A, Bd, diff] = got.map(g => g.value);
  } catch (e) {
    return mount(h('div', {class: 'wrap narrow'}, errorBox(e), h('p', {}, h('a', {href: '#/p/' + id}, '← Back to the dashboard'))));
  }
  S.ref = a; S.data = A; S.cmpA = a; S.cmpB = b;
  drawCompare(A, Bd, diff);
}
function cmpStats(D, days) {
  const end = D.today, from = days ? iso(dt(end).getTime() - (days - 1) * DAY) : '0000';
  const tasks = D.tasks.filter(t => t.end >= from && t.end <= end);
  const cyc = tasks.map(t => t.cycle_days).filter(v => v != null);
  const labelled = tasks.filter(t => t.class !== 'unclassified');
  const fixes = labelled.filter(t => t.class === 'defect' || t.class === 'rework').length;
  const commits = Object.entries(D.days).filter(([d]) => d >= from && d <= end).reduce((s, [, r]) => s + (r.commits || 0), 0);
  return {tasks: tasks.length, med: cyc.length ? median(cyc) : null, nCyc: cyc.length, fix: labelled.length ? fixes / labelled.length : null, commits, changes: D.events.length};
}
function drawCompare(A, Bd, diff) {
  const a = S.cmpA, b = S.cmpB, pid = A.project.id;
  // Until you pick a period, open on the shortest one with enough finished tasks to compare.
  const enough = d => Math.max(cmpStats(A, d).tasks, cmpStats(Bd, d).tasks) >= A.rules.min_n;
  const auto = S.cwin == null, win = auto ? (CWIN.map(([d]) => d).find(enough) ?? 0) : S.cwin;
  const x = cmpStats(A, win), y = cmpStats(Bd, win);
  const nA = short(a), nB = short(b);
  const N = (n, cls) => h('b', {class: cls}, soft(n));
  // A difference counts only when it is clearly bigger than week-to-week noise.
  const more = (p, q) => p - q >= 2 && p >= q * 1.15, faster = (p, q) => p != null && q != null && q - p >= 0.01 && (q - p) / q >= 0.2;
  const said = {
    tasks: x.tasks === y.tasks ? 'The same number' : !more(x.tasks, y.tasks) && !more(y.tasks, x.tasks) ? 'About the same' : [N(x.tasks > y.tasks ? nA : nB, x.tasks > y.tasks ? 'ca' : 'cb'),
      Math.min(x.tasks, y.tasks) && Math.max(x.tasks, y.tasks) >= 2 * Math.min(x.tasks, y.tasks) ? ' finished ' + (Math.max(x.tasks, y.tasks) >= 3 * Math.min(x.tasks, y.tasks) ? 'over three times' : 'more than twice') + ' as many'
        : ' finished ' + Math.abs(x.tasks - y.tasks) + ' more'],
    med: x.med == null || y.med == null ? 'Can’t say: ' + (x.med == null && y.med == null ? 'neither branch has' : 'one branch has no') + ' finished tasks with a known start'
      : !faster(x.med, y.med) && !faster(y.med, x.med) ? 'About the same' : [N(x.med < y.med ? nA : nB, x.med < y.med ? 'ca' : 'cb'), '’s tasks take ' + dur(Math.abs(x.med - y.med)) + ' less'],
    commits: x.commits === y.commits ? 'The same number' : [N(x.commits > y.commits ? nA : nB, x.commits > y.commits ? 'ca' : 'cb'), ' landed ' + Math.abs(x.commits - y.commits) + ' more'],
    fix: x.fix == null || y.fix == null ? 'Can’t say: ' + (x.fix == null && y.fix == null ? 'neither branch has' : 'one branch has no') + ' tasks whose type is known'
      : Math.abs(x.fix - y.fix) < 0.05 ? 'About the same' : [N(x.fix > y.fix ? nA : nB, x.fix > y.fix ? 'ca' : 'cb'), ' spent more of its work fixing problems'],
    changes: !diff.a_only.length && !diff.b_only.length ? 'The same changes on both'
      : [diff.b_only.length ? [N(nB, 'cb'), ' has ' + plural(diff.b_only.length, 'change') + ' yours doesn’t'] : null,
        diff.a_only.length && diff.b_only.length ? '; ' : null, diff.a_only.length ? [N(nA, 'ca'), ' has ' + plural(diff.a_only.length, 'change') + ' the other doesn’t'] : null],
  };
  // Overall: more tasks and faster tasks are what count; prompts and cost belong to the project, not a branch.
  const moreA = more(x.tasks, y.tasks), moreB = more(y.tasks, x.tasks), fastA = faster(x.med, y.med), fastB = faster(y.med, x.med);
  const sa = (moreA ? 1 : 0) + (fastA ? 1 : 0), sb = (moreB ? 1 : 0) + (fastB ? 1 : 0);
  const why = (more, fast) => more && fast ? 'it finished more tasks, and they took less time.' : more ? 'it finished more tasks.' : 'its tasks took less time.';
  let verdict;
  const need = A.rules.min_n;
  const longer = win ? ' Try a longer period.' : '';
  if (a === b) verdict = ['These are the same branch, so there’s nothing to compare. Pick another branch for the other side.'];
  else if (!x.tasks && !y.tasks) verdict = ['Neither branch finished a task in this period, so there’s nothing to compare yet.' + longer];
  else if (Math.max(x.tasks, y.tasks) < need) verdict = ['Too early to tell: ' + nA + ' finished ' + plural(x.tasks, 'task') + ' and ' + nB + ' ' + plural(y.tasks, 'task') + ' in this period. VCA needs at least ' + need + ' on one side before it says which is doing better.' + longer];
  else if (sa && !sb) verdict = [N(nA, 'ca'), ' is doing better: ', why(moreA, fastA)];
  else if (sb && !sa) verdict = [N(nB, 'cb'), ' is doing better: ', why(moreB, fastB)];
  else if (sa && sb) verdict = ['Mixed: ', N(moreA ? nA : nB, moreA ? 'ca' : 'cb'), ' finished more tasks, but ', N(fastA ? nA : nB, fastA ? 'ca' : 'cb'), '’s took less time.'];
  else verdict = ['No clear difference between the two in this period.'];
  const thin = Math.min(x.nCyc, y.nCyc) < A.rules.min_n;

  const rows = [
    ['Tasks finished', x.tasks, y.tasks, said.tasks],
    ['How long a task usually takes', x.med == null ? '—' : dur(x.med), y.med == null ? '—' : dur(y.med), said.med],
    ['Commits landed', x.commits, y.commits, said.commits],
    ['Share of tasks that fixed problems', x.fix == null ? '—' : pct(x.fix), y.fix == null ? '—' : pct(y.fix), said.fix],
    ['Changes to how your AI works', x.changes, y.changes, said.changes],
  ];
  const onlyList = (items, n, cls) => items.length ? h('div', {class: 'only'}, h('h3', {}, 'Only on ', N(n, cls)),
    h('ul', {class: 'mini'}, items.slice(0, 8).map(c => h('li', {}, h('b', {}, (c.files || []).join(', ') || c.subject), ' · ', soft(c.subject), ' · ', h('span', {class: 'muted'}, fmtD(c.date)))))) : null;

  const pickB = e => openBranchMenu({mode: 'compare', from: e.currentTarget, pick: 'b'});
  const pickA = e => openBranchMenu({mode: 'compare', from: e.currentTarget, pick: 'a'});
  const swap = () => go('#/p/' + pid + '/compare?a=' + encodeURIComponent(b) + '&b=' + encodeURIComponent(a));
  const main = h('div', {class: 'wrap fade-in'},
    h('div', {class: 'zone', id: 'cmp', style: {'--zc': 'var(--z1)'}},
      h('a', {class: 'btn ghost small cmp-back', href: '#/p/' + pid + '?ref=' + encodeURIComponent(a)}, icon('back'), 'Back to the dashboard'),
      h('span', {class: 'eyebrow'}, A.project.name + ' · comparing two branches'),
      h('h1', {class: 'cmp-h'}, 'Which branch is doing better?'),
      h('div', {class: 'cmp-pair'},
        h('button', {class: 'cpick ca', type: 'button', onclick: pickA, 'aria-haspopup': 'dialog', title: 'Change ' + a}, h('small', {}, 'Yours'), h('span', {}, soft(a))),
        h('button', {class: 'cswap', type: 'button', onclick: swap, 'aria-label': 'Swap the two branches', title: 'Swap'}, icon('swap')),
        h('button', {class: 'cpick cb', type: 'button', onclick: pickB, 'aria-haspopup': 'dialog', title: 'Change ' + b}, h('small', {}, 'Compared with'), h('span', {}, soft(b)))),
      h('div', {class: 'seg', role: 'group', 'aria-label': 'Period', style: {marginTop: '18px'}}, CWIN.map(([d, l]) => h('button', {type: 'button', 'aria-pressed': String(win === d),
        onclick: () => { S.cwin = d; drawCompare(A, Bd, diff); }}, l))),
      auto && win !== 42 && a !== b ? h('p', {class: 'small muted', style: {margin: '10px 0 0'}}, 'Showing ' + (win ? 'the last 3 months' : 'all time') + ' because the last 6 weeks' + (win ? '' : ' and 3 months') + ' had too few finished tasks to compare.') : null,
      a === b ? h('div', {class: 'banner', style: {marginTop: '18px'}}, h('span', {}, 'Both sides are the same branch. Pick another one to compare with.'),
        h('button', {class: 'btn dark small', type: 'button', onclick: pickB}, 'Pick a branch')) : null,
      a === b ? null : h('p', {class: 'verdict-big' + (/^(Too early|Neither|No clear|Mixed)/.test(verdict[0]) ? ' neutral' : '')}, h('span', {class: 'vk'}, 'In short'), h('span', {}, verdict)),
      thin && Math.max(x.tasks, y.tasks) >= need ? h('p', {class: 'small muted', style: {margin: '-6px 0 18px'}}, 'Few finished tasks with a known start (' + x.nCyc + ' and ' + y.nCyc + '), so treat the time per task as a rough guide.') : null,
      h('div', {class: 'table-scroll'}, h('table', {class: 'ctable'},
        h('thead', {}, h('tr', {}, h('th', {}, 'What we measured'), h('th', {class: 'ca'}, h('span', {title: a}, 'Yours')), h('th', {class: 'cb'}, h('span', {title: b}, nB.length > 22 ? nB.slice(0, 20) + '…' : nB)), h('th', {}, 'In short'))),
        h('tbody', {}, rows.map(([m, v1, v2, s]) => h('tr', {}, h('td', {}, m), h('td', {class: 'num ca'}, String(v1)), h('td', {class: 'num cb'}, String(v2)), h('td', {class: 'said'}, s)))))),
      h('div', {class: 'onlys'}, onlyList(diff.b_only, nB, 'cb'), onlyList(diff.a_only, nA, 'ca')),
      h('p', {class: 'foot'}, (win ? 'Tasks merged in the ' + (win === 42 ? 'last 6 weeks' : 'last 3 months') + ' up to ' + fmtD(A.today) : 'Every task in each branch’s history') + ', counted on each branch’s own history. ',
        'Your prompts and AI cost belong to the whole project, not to one branch, so they would be the same on both and aren’t shown. ',
        'A task is a merged pull request or branch; its time runs from its first commit to the merge.')));
  mount(h('div', {class: 'dash' + (S.folded ? ' folded' : '') + (S.sideOpen ? ' m-open' : '')}, sidePanel(A, 'compare'), h('div', {class: 'dash-main'}, main)));
}

// Draw the dashboard or comparison frame around the page content.
function dashFrame(D, ...content) {
  return h('div', {class: 'dash' + (S.folded ? ' folded' : '') + (S.sideOpen ? ' m-open' : '')}, sidePanel(D, 'dash'), h('div', {class: 'dash-main'}, content));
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

// VCA.exe on Windows: offer to put VCA on the Start menu and desktop, so it can be opened
// like any app instead of being looked for in Downloads. Asked once; checked in the background.
function shortcutOffer() {
  const box = h('div', {class: 'sc-slot'});
  if (store.get('shortcutsDismissed', false) && !S.scJustAdded) return box;
  const fill = sc => {
    box.replaceChildren();
    if (!sc || !sc.available) return;
    if (S.scJustAdded) {
      if (sc.added) box.append(h('div', {class: 'banner ok', role: 'status'}, h('span', {}, h('b', {}, 'Done. '), 'VCA is on your Start menu and desktop. Next time, open it from there.')));
      return;
    }
    if (sc.added) return;
    const moved = sc.items.some(i => i.elsewhere);
    const add = h('button', {class: 'btn dark small', type: 'button', onclick: async () => {
      add.disabled = true; add.textContent = 'Adding…';
      try { S.sc = await api('/api/shortcuts', {}); } catch (e) { S.sc = {available: true, error: e.message, items: []}; }
      if (S.sc.added) { S.scJustAdded = true; store.set('shortcutsDismissed', true); }
      fill(S.sc);
    }}, moved ? 'Update shortcuts' : 'Add shortcuts');
    const later = h('button', {class: 'btn ghost small', type: 'button', onclick: () => { store.set('shortcutsDismissed', true); box.replaceChildren(); }}, 'Not now');
    box.append(h('div', {class: 'banner info', role: 'region', 'aria-label': 'Shortcuts'},
      h('span', {},
        h('b', {}, moved ? 'Your VCA shortcuts open an older copy. ' : 'Open VCA like any other app. '),
        moved ? 'Point them at this VCA.exe, so the Start menu and desktop open the version you’re using now.'
          : 'Add VCA to your Start menu and desktop, so next time you don’t have to look for the file.',
        sc.in_downloads ? h('span', {class: 'tiny', style: {display: 'block', marginTop: '6px'}}, 'VCA.exe is in your Downloads folder. If you tidy Downloads from time to time, first move VCA.exe somewhere safe (for example Documents), open it from there, and add the shortcuts then.') : null,
        sc.error ? h('span', {class: 'error', style: {display: 'block'}}, sc.error + ' You can still open VCA.exe from ' + sc.folder + '.') : null),
      h('span', {class: 'row', style: {gap: '8px'}}, later, add)));
  };
  if (S.sc) fill(S.sc);
  else api('/api/shortcuts').then(sc => { S.sc = sc; fill(sc); }).catch(() => {});
  return box;
}

// The agents found on this computer, as a small turning network (decoration: the list beside it says the same).
function welcomeNetwork() {
  const found = S.agents.filter(a => a.found && !a.soon && AGENT[a.id]);
  const shown = found.length ? found : S.agents.filter(a => !a.soon && AGENT[a.id]);
  return h('div', {class: 'net-panel'},
    network({agents: shown.map(a => [a.id, 1]), perAgent: () => 14, className: 'net'}),
    h('p', {class: 'net-cap'}, found.length ? 'The ' + (found.length === 1 ? 'agent' : found.length + ' agents') + ' found on this computer' : 'The agents VCA can read'));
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
    // "Untick all" only makes sense while something is ticked.
    document.querySelectorAll('.untick').forEach(b => { b.style.display = S.picked.size ? '' : 'none'; });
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
    h('summary', {}, h('span', {class: 'q', style: {background: 'var(--surface-3)', color: 'var(--ink)'}}, '+'), 'Using an agent that isn’t listed?'),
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
    const clear = h('button', {class: 'btn link tiny untick', type: 'button', style: {display: S.picked.size ? '' : 'none'}, onclick: () => {
      S.picked.clear(); document.querySelectorAll('.agent[aria-pressed]').forEach(b => b.setAttribute('aria-pressed', 'false')); sync();
      const first = document.querySelector('.agent:not([disabled])'); if (first) first.focus({preventScroll: true}); }}, 'Untick all');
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
  mount(h('div', {class: 'wrap fade-in'}, stepper(1), gitBanner(viewWelcome), shortcutOffer(),
    h('div', {class: 'hero'},
      h('div', {},
        h('span', {class: 'eyebrow'}, 'Welcome to VCA'),
        h('h1', {}, 'Is your AI setup making you ship faster?'),
        h('p', {class: 'lead'}, 'Every time you change how your AI works (AGENTS.md, CLAUDE.md, skills, rules), VCA shows what happened to your delivery afterwards. Honestly, including when it’s too early to tell.'),
        welcomeNetwork(),
        h('ul', {class: 'promise'},
          h('li', {}, h('span', {class: 'ic'}, '①'), h('span', {}, h('b', {}, 'Pick your agents. '), 'VCA reads the history they already keep. Nothing to install in your editor.')),
          h('li', {}, h('span', {class: 'ic'}, '②'), h('span', {}, h('b', {}, 'Choose a project. '), 'We list every folder your agents worked in.')),
          h('li', {}, h('span', {class: 'ic'}, '③'), h('span', {}, h('b', {}, 'See each change on a timeline. '), 'Click it to compare the six weeks before and after.')),
          h('li', {}, h('span', {class: 'ic'}, '🔒'), h('span', {}, h('b', {}, 'Private by design. '), 'Runs on this computer only. Prompts and code are never read into the page, never uploaded.')))),
      h('section', {class: 'card pad pick-card', 'aria-labelledby': 'pick-title'},
        h('h2', {id: 'pick-title', style: {fontSize: '24px'}}, 'Which AI agents do you use?'),
        pickNote(),
        h('div', {class: 'agents'}, S.agents.map(card)),
        request,
        h('div', {class: 'sticky-cta'}, hint, cta)))));
}

// ------------------------------------------------------------------ 2. scan
// A saved choice, or (for a link opened before any choice was made) the agents found here.
async function ensurePicked() {
  if (S.picked) return;
  const saved = store.get('agents', null);
  if (saved && saved.length) { S.picked = new Set(saved); S.pickedFrom = 'saved'; return; }
  if (!S.agents) { const r = await api('/api/agents'); S.agents = r.agents; S.git = r.git !== false; }
  S.picked = new Set(S.agents.filter(a => a.found && !a.soon).map(a => a.id));
  S.pickedFrom = 'found';
}

async function viewScan() {
  try { await ensurePicked(); } catch (e) { return mount(errorBox(e)); }
  if (!S.picked.size) return go('#/');
  const agents = [...S.picked];
  const rows = agents.map(a => {
    const icon = h('span', {class: 'wait', 'aria-hidden': 'true'});
    const text = h('span', {class: 'muted small'}, 'Waiting');
    const li = h('li', {class: 'scan-item'}, icon,
      h('span', {class: 'mark', style: {display: 'inline-grid', placeItems: 'center', width: '34px', height: '34px', borderRadius: '50%', background: AGENT[a].c, color: 'var(--on-agent)', fontWeight: 700}}, AGENT[a].i),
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
  $('.btn.primary', summary).focus({preventScroll: true});
}

async function ensureScan() {
  if (S.scan) return S.scan;
  await ensurePicked();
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
    h('summary', {}, h('span', {class: 'q', style: {background: 'var(--surface-3)', color: 'var(--ink)'}}, '+'), 'Project not listed? Add a folder'),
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
  mount(h('div', {class: 'wrap fade-in'}, stepper(3), gitBanner(viewProjects), shortcutOffer(),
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
    if (S.loadingId !== id) { S.branches = await api('/api/branches/' + id); S.loadingId = id; S.sel = null; S.open = null; S.prov = 'all'; S.day = null; S.anchor = null; S.showWait = false; }
    done(1);
    const before = S.data && S.data.project.id === id ? S.ref : null;
    S.ref = ref || S.branches.suggested;
    begin(2);
    try { S.data = await api('/api/analyze', {project: id, ref: S.ref}); }
    catch (e) { if (!thin(e)) throw e; const back = before && before !== S.ref ? before : null; if (back) S.ref = back; return mount(thinBranch(id, ref || S.ref, back, 'switch')); }
    done(2);
  } catch (e) {
    return mount(h('div', {class: 'wrap narrow'}, errorBox(e), h('p', {}, h('a', {href: '#/projects'}, '← Back to your projects'))));
  }
  drawDashboard();
  if (S.menuAfter) { const mode = S.menuAfter; S.menuAfter = null; requestAnimationFrame(() => openBranchMenu({mode})); return; }
  if (!store.get('tourDone', false) && S.data.events.length) setTimeout(startTour, 450);
}

function drawDashboard() {
  const D = S.data, E = D.events, W = D.weeks;
  if (S.sel == null || S.sel >= E.length) {
    const full = E.map((e, i) => [e, i]).filter(([e]) => e.window.after_days_observed >= e.window.days);
    S.sel = E.length ? (full.length ? full[full.length - 1][1] : E.length - 1) : null;
  }
  const banner = (!E.length || (S.branches.suggested !== S.ref && (S.branches.branches.find(b => b.ref === S.branches.suggested) || {}).changes > E.length))
    ? h('div', {class: 'banner'}, h('span', {}, E.length ? 'Another branch has more changes to your AI setup: ' : 'This branch has no changes to your AI setup yet. ',
      h('b', {}, S.branches.suggested), ' has ' + plural((S.branches.branches.find(b => b.ref === S.branches.suggested) || {}).changes || 0, 'change') + '.'),
      S.branches.suggested !== S.ref ? h('a', {class: 'btn dark small', href: '#/p/' + D.project.id + '?ref=' + encodeURIComponent(S.branches.suggested)}, 'Show that branch') : null)
    : null;
  const used = Object.entries(D.ai.sessions).filter(([, n]) => n > 0).map(([a]) => a);
  const recs = recSection(D, E, used);

  mount(dashFrame(D, h('div', {class: 'wrap bands fade-in'}, banner ? h('div', {class: 'zin ztop'}, banner) : null,
    zone(0, h('div', {class: 'stage'}, projectNetwork(D), heroSection(D, E),
      h('p', {class: 'stage-cap'}, S.net.total ? (S.net.per > 1 ? 'Each dot is about ' + S.net.per + ' of your ' + S.net.unit + 's' : 'Each dot is one of your ' + S.net.unit + 's') + ' on this project (' + S.net.total + ' in all), grouped by agent. Pick an agent in the side panel to turn it to the front.'
        : 'No agent sessions found for this project on this computer yet.'))),
    zone(1, attentionSection(D, E)),
    zone(2, pulseSection(D, E)),
    zone(3, h('div', {class: 'sec-head', id: 'changes'}, h('h2', {}, 'Changes to your AI setup, and what followed'),
      h('p', {class: 'muted small'}, 'Week by week since ' + fmtD(D.source.first_day, {month: 'short', year: 'numeric'}) + '. Each number is a commit that changed how your agents work; click one to compare the 6 weeks before and after.')),
      E.length ? [chartSection(D, E, W, used), detailSection(D, E)] : emptySection(D)),
    recs ? zone(4, recs) : null,
    h('div', {class: 'zin'}, h('p', {class: 'foot'}, 'Everything on this page was computed on this computer from the git history of ', h('b', {}, D.project.ref), ' (', D.source.head, ') and the AI history of ',
      list(D.ai.scanned_agents.map(a => AGENT[a].name)) || 'no agents', '. ', D.ai.first_day ? 'AI history for this project starts ' + fmtD(D.ai.first_day) + '; earlier weeks show “no record”, not zero. ' : '',
      'A change is judged only with at least ' + D.rules.min_n + ' finished tasks on each side and no other change within ' + D.rules.confound_days + ' days.')))));
  watchZones();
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
  return h('section', {class: 'dash-head', id: 'answer'},
    h('div', {style: {flex: '1 1 560px', minWidth: 0}},
      h('span', {class: 'eyebrow'}, D.project.name + ' · ' + fmtD(D.source.first_day, {month: 'short', year: 'numeric'}) + ' – ' + fmtD(D.source.last_day, {month: 'short', year: 'numeric'})),
      h('h1', {}, 'Did your AI setup changes help you deliver more?'),
      h('p', {class: 'answer'}, answer), builtBy(D)),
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
  if (S.metric === 'work') {
    series = W.map(w => [[w.defect + w.rework, CLS.defect[1]], [w.feature, CLS.feature[1]], [w.chore, CLS.chore[1]], [w.unclassified, CLS.unclassified[1]]]);
    max = Math.max(10, Math.ceil(Math.max(...W.map(w => w.feature + w.defect + w.rework + w.chore + w.unclassified)) / 10) * 10);
    ticks = [0, max / 2, max].map(v => [v / max, String(v)]);
    legend = [['Fix', CLS.defect[1]], ['Feature', CLS.feature[1]], ['Upkeep', CLS.chore[1]], ['Unlabelled', CLS.unclassified[1]]];
    note = 'Commits that landed each week, by the kind of work their message describes.';
    fmt = w => (w.feature + w.defect + w.rework + w.chore + w.unclassified) + ' commits';
  } else if (S.metric === 'tasks') {
    series = W.map(w => [[w.tasks, 'var(--s-tasks)']]); max = Math.max(2, ...W.map(w => w.tasks));
    ticks = [0, Math.round(max / 2), max].map(v => [v / max, String(v)]); legend = [['Tasks finished', 'var(--s-tasks)']];
    note = 'Pull requests and branches merged each week.'; fmt = w => plural(w.tasks, 'task');
  } else if (S.metric === 'time') {
    const lg = d => Math.log10(1 + d * 24), top = lg(40);
    series = cyc.map(a => [[med(a) == null ? 0 : lg(med(a)), 'var(--s-time)']]); max = top;
    ticks = [[lg(1 / 24) / top, '1 h'], [lg(1) / top, '1 day'], [lg(7) / top, '1 week']]; legend = [['Median time per finished task', 'var(--s-time)']];
    note = 'From a task’s first commit to its merge. Log scale; empty weeks finished nothing.'; fmt = (w, i) => med(cyc[i]) == null ? 'no tasks' : dur(med(cyc[i])) + ' median';
  } else if (S.metric === 'fix') {
    series = W.map(w => { const l = w.feature + w.defect + w.rework + w.chore; return [[l ? (w.defect + w.rework) / l : 0, CLS.defect[1]]]; }); max = 1;
    ticks = [[0, '0%'], [0.5, '50%'], [1, '100%']]; legend = [['Share of labelled work that fixes problems', CLS.defect[1]]];
    note = 'Unlabelled commits are left out of the share.'; fmt = w => { const l = w.feature + w.defect + w.rework + w.chore; return l ? pct((w.defect + w.rework) / l) + ' fixes' : 'nothing labelled'; };
  } else {
    const keys = S.prov === 'all' ? Object.keys(D.ai.weekly) : [S.prov];
    series = W.map((_, i) => keys.map(k => [D.ai.weekly[k] ? D.ai.weekly[k][i] : 0, AGENT[k].c]));
    max = Math.max(1, ...aiSeries(D)); const step = Math.pow(10, Math.floor(Math.log10(max))); max = Math.ceil(max / step) * step;
    ticks = [0, max / 2, max].map(v => [v / max, kTok(v)]);
    legend = tokAgents.map(a => [AGENT[a].name, AGENT[a].c]);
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
    return [h('div', {class: 'flagline', style: {left: x + '%', top: (lvl * 26 + 26) + 'px', background: on ? 'var(--brand)' : 'var(--line-2)'}}),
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
      S.metric === 'ai' && (tokAgents.length > 1 || S.prov !== 'all') ? h('div', {class: 'pills', role: 'group', 'aria-label': 'Which AI'}, [['all', 'All agents'], ...[...new Set([...tokAgents, ...(S.prov !== 'all' ? [S.prov] : [])])].map(a => [a, AGENT[a].name])].map(([id, label]) =>
        h('button', {class: 'pill', type: 'button', 'aria-pressed': String(S.prov === id), onclick: () => setAgent(id)},
          id !== 'all' ? h('i', {style: {background: AGENT[id].c}}) : null, label))) : null),
    h('div', {class: 'chart', style: {'--plot-top': top + 'px'}, role: 'group', 'aria-label': M.find(m => m[0] === S.metric)[1] + ' per week, with ' + plural(E.length, 'change') + ' to the AI setup marked as numbered flags'},
      ticks.map(([f, label]) => h('div', {class: 'tick-line', style: {bottom: 'calc(26px + (100% - ' + (top + 26) + 'px) * ' + f.toFixed(3) + ')', borderColor: f === 0 ? 'transparent' : null}}, h('span', {}, label))),
      shade(lo, e.date, 'var(--shade-a)', '6 weeks before'), shade(e.date, hi, 'var(--shade-b)', '6 weeks after'),
      h('div', {class: 'plot', style: {top: top + 'px'}}, W.map((w, i) => h('div', {class: 'bar', title: 'Week of ' + fmtD(w.week) + ': ' + fmt(w, i)},
        series[i].filter(([v]) => v > 0).map(([v, c]) => h('span', {style: {height: (v / max * 100).toFixed(2) + '%', background: c}}))))),
      flags, months),
    h('div', {class: 'legend'}, legend.map(([l, c]) => h('span', {}, h('i', {style: {background: c}}), l)),
      h('span', {}, h('i', {style: {background: 'var(--ink)'}}), 'Change to your AI setup (click a number)')),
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
      r.pf ? h('a', {class: 'btn primary small', href: PACEFLOW_URL, target: '_blank', rel: 'noopener'}, 'Learn about Paceflow ↗') : null))));
}

// A branch with too little history to measure: say so plainly and offer a way on, never a bare error.
const thin = e => e && e.status === 422;
function thinBranch(id, ref, back, mode) {
  const nb = short(ref);
  return h('div', {class: 'wrap narrow fade-in'}, h('div', {class: 'card pad thin', role: 'status'},
    h('span', {class: 'eyebrow'}, mode === 'compare' ? 'Can’t compare this branch yet' : 'Nothing to show for this branch yet'),
    h('h2', {}, h('span', {class: 'thin-ref'}, soft(nb)), ' doesn’t have enough history yet'),
    h('p', {class: 'muted'}, 'VCA measures finished work: commits that landed and tasks that were merged. This branch has too little of either to say anything about it, so there are no numbers to show.'),
    h('div', {class: 'thin-btns'},
      back ? h('button', {class: 'btn primary', type: 'button', onclick: () => go('#/p/' + id + '?ref=' + encodeURIComponent(back))}, 'Back to ' + short(back)) : null,
      back ? h('button', {class: 'btn ghost', type: 'button', onclick: () => { S.menuAfter = mode === 'compare' ? 'compare' : 'switch'; go('#/p/' + id + '?ref=' + encodeURIComponent(back)); }},
        mode === 'compare' ? 'Compare with another branch' : 'Pick another branch')
        : h('a', {class: 'btn ghost', href: '#/projects'}, 'Back to your projects'))));
}
function errorBox(e) {
  return h('div', {class: 'wrap narrow'}, h('div', {class: 'card pad', role: 'alert'},
    h('h2', {style: {fontSize: '22px'}}, 'Something went wrong'), h('p', {class: 'muted'}, e.message || String(e)),
    h('button', {class: 'btn ghost small', type: 'button', onclick: route}, 'Try again')));
}

// ------------------------------------------------------------------ pulse: how things are changing, day by day
const WINDOWS = [7, 14, 28, 90];
const usd = v => v >= 100 ? '$' + Math.round(v).toLocaleString('en-US') : '$' + v.toFixed(2);
const sumBy = (rows, k) => rows.reduce((s, r) => s + r[k], 0);
function dayRange(end, n) { const e = dt(end).getTime(); return Array.from({length: n}, (_, i) => iso(e - (n - 1 - i) * DAY)); }
function dayRow(D, d, agent) {
  const g = D.days[d] || {}, a = D.daily_ai[d] || {}, by = a.prompts || {};
  const prompts = agent && agent !== 'all' ? by[agent] || 0 : Object.values(by).reduce((s, v) => s + v, 0);
  return {d, commits: g.commits || 0, tasks: g.tasks || 0, prompts, by,
    tok: a.tok || 0, cost: a.cost || 0, unpriced: a.unpriced || 0, sessions: a.sessions || 0};
}
const active = r => r.commits || r.tasks || r.prompts || r.tok;
function lastActiveDay(D) {
  const ds = [...Object.keys(D.days), ...Object.keys(D.daily_ai)].filter(d => d <= D.today).sort();
  return ds.length ? ds[ds.length - 1] : null;
}
function pulse(D, agent) {
  const n = S.win, end = S.anchor || D.today;
  const cur = dayRange(end, n).map(d => dayRow(D, d, agent));
  const prev = dayRange(iso(dt(end).getTime() - n * DAY), n).map(d => dayRow(D, d, agent));
  return {n, end, cur, prev, partial: end === D.today};
}
// Complete days only: today is still going, so it would drag every average down.
const complete = (P, D) => P.cur.filter(r => r.d !== D.today);

function involvement(D, P) {
  const days = complete(P, D), on = days.filter(r => r.prompts > 0), off = days.filter(r => r.prompts === 0);
  const avg = rows => rows.length ? sumBy(rows, 'commits') / rows.length : null;
  return {on: on.length, off: off.length, aOn: avg(on), aOff: avg(off), enough: on.length >= 3 && off.length >= 3};
}

function waiting(D) {
  const today = dt(D.today).getTime();
  const age = w => Math.round((today - dt(w.last).getTime()) / DAY);
  const all = D.wip.map(w => ({...w, age: age(w)}));
  return {moving: all.filter(w => w.age < 5), stuck: all.filter(w => w.age >= 5 && w.age <= 60), old: all.filter(w => w.age > 60), all};
}

function attentionItems(D, E) {
  const P = pulse(D), items = [], W = waiting(D), today = dt(D.today).getTime();
  // 0. you keep working with agents, but nothing reaches the branch
  const pr = sumBy(P.cur, 'prompts'), landed = sumBy(P.cur, 'commits') + sumBy(P.cur, 'tasks');
  if (!S.anchor && pr >= 10 && !landed) {
    const spent = sumBy(P.cur, 'cost'), open = W.moving.length + W.stuck.length;
    items.push({tone: 'warn', title: 'Nothing reached ' + D.project.ref + ' in the last ' + P.n + ' days',
      body: 'You sent ' + plural(pr, 'prompt') + ' to agents here' + (spent ? ' (about ' + usd(spent) + ' at list prices)' : '') + ', but no commits landed on ' + D.project.ref + '. ' +
        (open ? 'The work is waiting in ' + plural(open, 'branch', 'branches') + '. Merging it is what turns it into delivery.' : 'If the work lives on another branch, switch to it at the top of the page.'),
      act: open ? ['See waiting work', showWaiting] : null});
  }
  // 1. work that stopped moving
  if (W.stuck.length) {
    const top = W.stuck.slice(0, 3);
    items.push({tone: 'warn', title: plural(W.stuck.length, 'branch', 'branches') + ' stopped moving before ' + (W.stuck.length > 1 ? 'they were' : 'it was') + ' merged',
      body: [h('ul', {class: 'mini'}, top.map(w => h('li', {}, h('b', {}, soft(w.ref)), ' · ', w.ahead == null ? 'unmerged work' : plural(w.ahead, 'commit') + ' not merged', ' · last commit ', ago(w.last)))),
        'Finish, merge or close ' + (W.stuck.length > 1 ? 'them' : 'it') + ', or give the agent the next step. Unmerged work doesn’t count as delivered.'],
      act: ['See waiting work', showWaiting]});
  }
  // 2. agents have gone quiet here
  const promptDays = Object.keys(D.daily_ai).filter(d => (dayRow(D, d).prompts) > 0 && d <= D.today).sort();
  const lastPrompt = promptDays[promptDays.length - 1];
  if (lastPrompt) {
    const quiet = Math.round((today - dt(lastPrompt).getTime()) / DAY);
    const landed = Object.keys(D.days).filter(d => d > lastPrompt && d <= D.today);
    if (quiet >= 3) items.push({tone: quiet >= 7 && W.all.length ? 'warn' : 'info', title: 'No prompts to agents here for ' + quiet + ' days',
      body: 'You last worked with an agent on this project on ' + fmtD(lastPrompt, {weekday: 'short', day: 'numeric', month: 'short'}) + '. ' +
        (landed.length ? plural(landed.length, 'day') + ' since then had commits.' : 'Nothing has landed since then.') +
        (W.all.length ? ' ' + plural(W.all.length, 'branch', 'branches') + ' still ' + (W.all.length > 1 ? 'hold' : 'holds') + ' unmerged work.' : ''),
      act: ['Show that day', () => { showDay(D, lastPrompt); jump('#pulse'); }]});
  }
  // 3. work lands only when you are driving
  const inv = involvement(D, P);
  if (inv.enough && inv.aOn >= 1 && inv.aOff <= inv.aOn / 3) items.push({tone: 'info', title: 'Work lands mostly on days you’re driving',
    body: 'In the last ' + P.n + ' days, ' + inv.aOn.toFixed(1) + ' commits a day landed on the ' + plural(inv.on, 'day') + ' you prompted an agent, and ' + inv.aOff.toFixed(1) +
      ' on the ' + plural(inv.off, 'day') + ' you didn’t. To keep work moving between your sessions, give agents a queue: the next goals in AGENTS.md or an issue list they can pick from.',
    act: ['Compare the days', () => { S.pmetric = 'commits'; drawDashboard(); jump('#pulse'); }]});
  // 4. a day that cost far more than usual
  const costDays = complete(P, D).filter(r => r.cost > 0), medCost = costDays.length >= 4 ? median(costDays.map(r => r.cost)) : null;
  const spike = medCost ? costDays.filter(r => r.cost >= Math.max(5, medCost * 2.5)).sort((a, b) => b.cost - a.cost)[0] : null;
  if (spike) items.push({tone: 'info', title: fmtD(spike.d, {weekday: 'short', day: 'numeric', month: 'short'}) + ' cost about ' + usd(spike.cost) + ', ' + Math.round(spike.cost / medCost) + '× a usual day',
    body: 'A usual day with AI work here costs about ' + usd(medCost) + ' at list prices. That day you sent ' + plural(spike.prompts, 'prompt') + ', and ' + plural(spike.commits, 'commit') + ' and ' + plural(spike.tasks, 'finished task') + ' landed on ' + D.project.ref + '.',
    act: ['See that day', () => { S.pmetric = 'cost'; showDay(D, spike.d); jump('#pulse'); }]});
  // 5. a recent setup change is still being measured: hold the next one
  const L = E[E.length - 1];
  if (L) {
    const since = Math.round((today - dt(L.date).getTime()) / DAY);
    if (since < D.rules.confound_days) items.push({tone: 'info', title: 'Hold your next AI-setup change until ' + fmtD(iso(dt(L.date).getTime() + (D.rules.confound_days + 1) * DAY), {day: 'numeric', month: 'short'}),
      body: 'Change #' + E.length + ' (“' + L.subject + '”) landed ' + ago(L.date) + '. Another change within ' + D.rules.confound_days + ' days would mix their effects, and neither could be judged.',
      act: ['See change #' + E.length, () => { S.sel = E.length - 1; drawDashboard(); jump('#detail'); }]});
    else if (since <= L.window.days && !judged(L)) {
      const nv = nextVerdict(D, E), why = nv.l.replace(/^Next verdict: /, '');
      const title = /^\d/.test(nv.v) ? 'Change #' + E.length + '’s verdict is expected around ' + nv.v
        : nv.v === 'Waiting' ? 'Change #' + E.length + ' is waiting for finished tasks' : 'Change #' + E.length + ' can’t be judged';
      const body = /^\d/.test(nv.v) ? 'At your current pace, enough tasks will have finished after it by then. Until then, its effect is unknown.'
        : nv.v === 'Waiting' ? 'No tasks have finished in the last 6 weeks, so there is nothing to measure it against yet.'
        : why.charAt(0).toUpperCase() + why.slice(1) + '. Its numbers are still shown, without a verdict.';
      items.push({tone: 'info', title, body, act: ['See change #' + E.length, () => { S.sel = E.length - 1; drawDashboard(); jump('#detail'); }]});
    }
  }
  return items.sort((a, b) => (a.tone === 'warn' ? 0 : 1) - (b.tone === 'warn' ? 0 : 1)).slice(0, 5);
}
// Bring a day into view: keep the period if it already holds the day, else the smallest that does,
// else the 90 days up to that day.
function showDay(D, d) {
  const back = Math.round((dt(D.today).getTime() - dt(d).getTime()) / DAY);
  S.anchor = null;
  if (back >= S.win) { const w = WINDOWS.find(x => x > back); if (w) S.win = w; else { S.win = 90; S.anchor = d; } }
  S.day = d;
  drawDashboard();
}
function showWaiting() { S.showWait = true; drawDashboard(); jump('#waiting'); }
function median(a) { const s = [...a].sort((x, y) => x - y), m = s.length >> 1; return s.length % 2 ? s[m] : (s[m - 1] + s[m]) / 2; }
function jump(sel) { requestAnimationFrame(() => { const el = $(sel); el && el.scrollIntoView({behavior: 'smooth', block: 'start'}); }); }

function attentionSection(D, E) {
  const items = attentionItems(D, E);
  return h('section', {class: 'attn', id: 'attention', 'aria-labelledby': 'attn-title'},
    h('div', {class: 'sec-head'}, h('h2', {id: 'attn-title'}, 'What needs you'),
      h('p', {class: 'muted small'}, 'Worked out from this project’s git history and your agents’ history on this computer. Updated every time you open it.')),
    items.length ? h('div', {class: 'attn-list'}, items.map(it => h('article', {class: 'attn-item ' + it.tone},
      h('span', {class: 'attn-dot', 'aria-hidden': 'true'}),
      h('div', {class: 'attn-body'}, h('h3', {}, it.title), h('div', {class: 'attn-text'}, it.body)),
      it.act ? h('button', {class: 'btn ghost small', type: 'button', onclick: it.act[1]}, it.act[0]) : null)))
      : h('div', {class: 'attn-item good'}, h('span', {class: 'attn-dot', 'aria-hidden': 'true'}),
        h('div', {class: 'attn-body'}, h('h3', {}, 'Nothing needs you right now'), h('div', {class: 'attn-text'}, 'No stuck branches, no unusual costs, and no setup change waiting to be judged.'))));
}

function deltaChip(cur, prev, upIsGood, n) {
  if (!prev && !cur) return h('span', {class: 'delta flat'}, 'none in the previous ' + n + ' days either');
  if (!prev) return h('span', {class: 'delta flat'}, 'none in the previous ' + n + ' days');
  const ch = (cur - prev) / prev, up = ch > 0, tone = Math.abs(ch) < 0.1 ? 'flat' : (up === upIsGood ? 'up' : upIsGood == null ? 'flat' : 'down');
  return h('span', {class: 'delta ' + tone}, (Math.abs(ch) < 0.01 ? '±0%' : (up ? '▲ ' : '▼ ') + Math.round(Math.abs(ch) * 100) + '%') + ' vs previous ' + n + ' days');
}
function spark(vals, color) {
  const m = Math.max(...vals, 0);
  return h('div', {class: 'spark', 'aria-hidden': 'true'}, vals.map(v => h('i', {style: {height: m ? Math.max(v ? 8 : 0, v / m * 100) + '%' : '0', background: color}})));
}

const PMETRIC = {
  tasks: {l: 'Tasks finished', c: 'var(--s-tasks)', f: r => r.tasks, fmt: v => plural(v, 'task')},
  commits: {l: 'Commits', c: 'var(--s-commits)', f: r => r.commits, fmt: v => plural(v, 'commit')},
  prompts: {l: 'Your prompts', c: 'var(--s-prompts)', f: r => r.prompts, fmt: v => plural(v, 'prompt')},
  cost: {l: 'AI cost', c: 'var(--s-cost)', f: r => r.cost, fmt: v => usd(v)},
  tok: {l: 'AI tokens', c: 'var(--s-tok)', f: r => r.tok, fmt: v => kTok(v) + ' tokens'},
};

function pulseSection(D, E) {
  const P = pulse(D, S.prov), cur = P.cur, prev = P.prev, n = P.n, who = S.prov !== 'all' && AGENT[S.prov] ? AGENT[S.prov].name : null;
  const lastAct = lastActiveDay(D), empty = !cur.some(active);
  if (S.day && !cur.some(r => r.d === S.day)) S.day = null;
  if (!S.day) { const a = [...cur].reverse().find(active); S.day = a ? a.d : cur[cur.length - 1].d; }
  const unpriced = sumBy(cur, 'unpriced'), tokAll = sumBy(cur, 'tok'), cost = sumBy(cur, 'cost');
  const W = waiting(D), inv = involvement(D, P);
  const tasks = sumBy(cur, 'tasks');
  // Each figure is also the switch for the chart below, so no metric is listed twice.
  const picked = k => S.pmetric === k || (k === 'cost' && S.pmetric === 'tok');
  const tile = (label, value, sub, chip, key) => key
    ? h('button', {class: 'ptile pick', type: 'button', 'aria-pressed': String(picked(key)), style: {'--mc': PMETRIC[key].c}, title: 'Show ' + label.toLowerCase() + ' per day in the chart',
        onclick: () => { if (!picked(key)) { S.pmetric = key; drawDashboard(); } }},
        h('div', {class: 'pl'}, label), h('div', {class: 'pv num'}, value), chip, sub ? h('div', {class: 'ps'}, sub) : null)
    : h('div', {class: 'ptile'}, h('div', {class: 'pl'}, label), h('div', {class: 'pv num'}, value), chip, sub ? h('div', {class: 'ps'}, sub) : null);
  const workedDays = cur.filter(r => r.prompts > 0).length, workedPrev = prev.filter(r => r.prompts > 0).length;
  const tiles = h('div', {class: 'ptiles'},
    tile('Tasks finished', String(tasks), 'Merged pull requests and branches', deltaChip(tasks, sumBy(prev, 'tasks'), true, n), 'tasks'),
    tile('Commits landed', String(sumBy(cur, 'commits')), 'On ' + D.project.ref, deltaChip(sumBy(cur, 'commits'), sumBy(prev, 'commits'), true, n), 'commits'),
    tile(who ? 'Your prompts to ' + who : 'Your prompts', String(sumBy(cur, 'prompts')), 'On ' + workedDays + ' of ' + n + ' days', deltaChip(sumBy(cur, 'prompts'), sumBy(prev, 'prompts'), null, n), 'prompts'),
    tile('AI cost', (unpriced ? '≥' : '') + usd(cost), (tasks ? '≈' + usd(cost / tasks) + ' per finished task. ' : '') + kTok(tokAll) + ' tokens at list prices' + (unpriced ? '; ' + pct(unpriced / tokAll) + ' unpriced' : ''),
      deltaChip(cost, sumBy(prev, 'cost'), false, n), 'cost'),
    tile('Waiting work', String(W.stuck.length + W.moving.length), ['Branches not merged into ' + D.wip_base + ': ' + W.moving.length + ' moving, ' + W.stuck.length + ' stopped 5+ days' + (W.old.length ? ', and ' + W.old.length + ' older than 60 days' : '') + '. ',
      W.all.length ? h('button', {class: 'btn link no-print', type: 'button', style: {fontSize: '12px'}, onclick: () => { if (S.showWait) { S.showWait = false; drawDashboard(); } else showWaiting(); }}, S.showWait ? 'Hide the list' : 'Show the list') : null], null, null));

  // daily chart
  const M = PMETRIC[S.pmetric] || PMETRIC.tasks, vals = cur.map(M.f), max = Math.max(...vals, 0);
  const top = S.pmetric === 'cost' ? Math.max(1, Math.ceil(max)) : Math.max(1, max);
  const evIn = E.map((e, i) => [e, i]).filter(([e]) => e.date >= cur[0].d && e.date <= cur[cur.length - 1].d);
  const label = r => fmtD(r.d, {weekday: 'short', day: 'numeric', month: 'short'}) + (r.d === D.today ? ' (today, so far)' : '') + ': ' + M.fmt(M.f(r)) + ', ' + plural(r.prompts, 'prompt') + ' from you';
  const every = n <= 14 ? 1 : n <= 28 ? 7 : 14;
  const bars = h('div', {class: 'dplot', role: 'group', 'aria-label': M.l + ' per day. Choose a day for its details.'},
    cur.map((r, i) => { const v = M.f(r), on = r.d === S.day, ev = evIn.filter(([e]) => e.date === r.d);
      return h('button', {class: 'dbar' + (on ? ' on' : '') + (r.d === D.today ? ' today' : ''), type: 'button', 'aria-pressed': String(on), 'aria-label': label(r), title: label(r),
        onclick: () => { S.day = r.d; drawDashboard(); requestAnimationFrame(() => { const b = $('.dbar.on'); b && b.focus({preventScroll: true}); }); }},
        ev.length ? h('span', {class: 'dflag'}, ev.map(([, j]) => String(j + 1)).join(',')) : null,
        h('span', {class: 'dfill', style: {height: (v / top * 100).toFixed(2) + '%', background: M.c}}),
        h('span', {class: 'dyou' + (r.prompts ? ' y' : '')}),
        i % every === 0 || i === cur.length - 1 ? h('span', {class: 'dlab'}, fmtD(r.d, {day: 'numeric', month: 'short'})) : null); }));
  const chart = h('div', {class: 'dchart'},
    h('div', {class: 'dscale', 'aria-hidden': 'true'}, h('span', {}, M.fmt(top).replace(/ \w+$/, '')), h('span', {}, '0')), bars);

  // the chosen day
  const r = dayRow(D, S.day), done = D.tasks.filter(t => t.end === S.day), evDay = E.map((e, i) => [e, i]).filter(([e]) => e.date === S.day);
  const day = h('aside', {class: 'dday', 'aria-live': 'polite'},
    h('div', {class: 'tiny muted', style: {fontWeight: 700, letterSpacing: '.04em', textTransform: 'uppercase'}}, S.day === D.today ? 'Today, so far' : 'Day detail'),
    h('h3', {}, fmtD(S.day, {weekday: 'long', day: 'numeric', month: 'long'})),
    active(r) ? h('p', {class: 'dsum'},
      r.prompts ? [h('b', {}, plural(r.prompts, 'prompt')), ' from you in ', h('b', {}, plural(r.sessions, 'agent session')), ', '] : (r.sessions ? [h('b', {}, plural(r.sessions, 'agent session')), ', '] : null),
      r.cost || r.unpriced ? [h('b', {}, (r.unpriced ? '≥' : '') + usd(r.cost)), ' of AI use (' + kTok(r.tok) + ' tokens). '] : (r.prompts || r.sessions ? 'no AI cost recorded. ' : null),
      h('b', {}, plural(r.commits, 'commit')), ' landed and ', h('b', {}, plural(r.tasks, 'task')), ' finished.') : null,
    Object.keys(r.by).length > 1 ? h('p', {class: 'tiny muted', style: {margin: '0 0 10px'}}, 'Prompts by agent: ' + Object.entries(r.by).map(([a, v]) => AGENT[a].name + ' ' + v).join(', ') + '.') : null,
    evDay.map(([e, j]) => h('button', {class: 'dchange', type: 'button', onclick: () => { S.sel = j; drawDashboard(); jump('#detail'); }}, h('span', {class: 'n'}, String(j + 1)), h('span', {}, 'AI-setup change: ', soft(e.subject)))),
    done.length ? [h('h4', {}, 'Finished that day'), h('ul', {class: 'mini'}, done.map(t => h('li', {}, h('b', {}, t.id), ' ', h('span', {class: 'muted'}, soft(t.title)))))]
      : h('p', {class: 'small muted', style: {margin: 0}}, active(r) ? 'No tasks finished that day.' : 'Nothing happened on this project that day.'));

  const inv2 = !sumBy(complete(P, D), 'commits') ? h('p', {class: 'small muted', style: {margin: 0}}, 'No commits landed on ' + D.project.ref + ' in this period, so there is nothing to compare yet.')
    : inv.enough ? h('div', {class: 'inv'},
    h('div', {}, h('div', {class: 'iv num'}, inv.aOn.toFixed(1)), h('div', {class: 'il'}, 'commits a day on the ' + plural(inv.on, 'day') + ' you prompted an agent')),
    h('div', {}, h('div', {class: 'iv num muted'}, inv.aOff.toFixed(1)), h('div', {class: 'il'}, 'on the ' + plural(inv.off, 'day') + ' you didn’t')),
    h('p', {class: 'tiny muted'}, 'Complete days only. This shows that the two go together, not that one causes the other: you may simply prompt on the days you have time to work.'))
    : h('p', {class: 'small muted', style: {margin: 0}}, 'Comparing days with and without your prompts needs at least 3 of each in this period; there ' + (inv.on === 1 ? 'is ' : 'are ') + inv.on + ' and ' + inv.off + '.');

  const waitList = S.showWait && W.all.length ? h('div', {class: 'waiting', id: 'waiting'},
    h('h3', {}, 'Work not yet merged into ' + D.wip_base),
    h('div', {class: 'table-scroll'}, h('table', {}, h('thead', {}, h('tr', {}, h('th', {}, 'Branch'), h('th', {}, 'Not merged'), h('th', {}, 'Last commit'), h('th', {}, 'State'))),
      h('tbody', {}, W.all.map(w => h('tr', {}, h('td', {}, h('b', {style: {fontWeight: 600}}, soft(w.ref)), h('div', {class: 'tiny muted'}, soft(w.subject))),
        h('td', {class: 'num'}, w.ahead == null ? '—' : plural(w.ahead, 'commit')), h('td', {}, ago(w.last)),
        h('td', {}, h('span', {class: 'vchip ' + (w.age < 5 ? 'v-good' : w.age <= 60 ? 'v-conf' : 'v-thin')}, w.age < 5 ? 'Moving' : w.age <= 60 ? 'Stopped' : 'Old')))))))) : null;

  return h('section', {class: 'card pad pulse', id: 'pulse', 'aria-labelledby': 'pulse-title'},
    h('div', {class: 'controls'},
      h('div', {}, h('h2', {id: 'pulse-title'}, 'How it’s going'),
        h('p', {class: 'small muted', style: {margin: '4px 0 0'}}, (S.anchor ? 'The ' + n + ' days up to ' + fmtD(P.end) : 'The last ' + n + ' days') + ', compared with the ' + n + ' days before.' +
          (who ? ' Prompts count only ' + who + '; tasks, commits, tokens and cost count every agent.' : ''))),
      h('div', {class: 'row'},
        h('div', {class: 'seg', role: 'group', 'aria-label': 'Period'}, WINDOWS.map(w => h('button', {type: 'button', 'aria-pressed': String(S.win === w),
          onclick: () => { S.win = w; store.set('win', w); drawDashboard(); }}, w + ' days'))),
        h('button', {class: 'btn ghost small no-print', type: 'button', onclick: printReport}, 'Save as PDF'))),
    empty && lastAct ? h('div', {class: 'banner'}, h('span', {}, 'Nothing happened on this project in ' + (S.anchor ? 'these' : 'the last') + ' ' + n + ' days. The last activity was ' + fmtD(lastAct) + '.'),
      S.anchor ? null : h('button', {class: 'btn dark small', type: 'button', onclick: () => { S.anchor = lastAct; S.day = null; drawDashboard(); }}, 'Show the ' + n + ' days up to then')) : null,
    S.anchor ? h('p', {class: 'small'}, h('button', {class: 'btn link', type: 'button', onclick: () => { S.anchor = null; S.day = null; drawDashboard(); }}, '← Back to today')) : null,
    tiles,
    h('div', {class: 'pgrid'},
      h('div', {style: {minWidth: 0}},
        h('div', {class: 'pchart-h'}, h('h3', {}, h('i', {style: {background: M.c}}), M.l + ' per day'),
          S.pmetric === 'cost' || S.pmetric === 'tok' ? h('div', {class: 'seg small', role: 'group', 'aria-label': 'Show AI use as'}, [['cost', 'Cost'], ['tok', 'Tokens']].map(([k, l]) =>
            h('button', {type: 'button', 'aria-pressed': String(S.pmetric === k), onclick: () => { S.pmetric = k; drawDashboard(); }}, l))) : null,
          h('span', {class: 'tiny muted pchart-hint'}, 'Click a figure above to chart it, and a day for its details.')),
        chart,
        h('div', {class: 'legend', style: {marginTop: '14px'}},
          h('span', {}, h('i', {class: 'yk'}), 'A day you prompted an agent'),
          evIn.length ? h('span', {}, h('i', {class: 'fk'}), 'Numbered: a change to your AI setup') : null),
        S.pmetric === 'cost' ? h('p', {class: 'tiny muted', style: {margin: '8px 0 0'}}, 'Estimated from token counts at list prices as of ' + D.prices.as_of + '. Your plan or subscription may bill differently. Cursor records no tokens, so it has no cost here.') : null,
        h('h3', {class: 'sub-h'}, 'Does work land without you?'), inv2),
      day),
    waitList);
}

function printReport() {
  const t = document.title;
  document.title = 'VCA · ' + S.data.project.name + ' · ' + S.data.today;
  addEventListener('afterprint', () => { document.title = t; }, {once: true});
  window.print();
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
      h('dt', {}, 'AI activity'), h('dd', {}, 'Output tokens your agents produced on this project each week.'),
      h('dt', {}, 'What needs you'), h('dd', {}, 'Things to act on, worked out from your data: branches that stopped moving, days without prompts, unusual costs, and setup changes still being measured.'),
      h('dt', {}, 'Your prompts'), h('dd', {}, 'Messages you typed to an agent on this project, counted per day. The text is never read into the page. Cursor counts each AI request.'),
      h('dt', {}, 'AI cost'), h('dd', {}, 'Estimated from token counts at list prices. Your plan or subscription may bill differently. “≥” means some tokens came from models without a known price.'),
      h('dt', {}, 'Waiting work'), h('dd', {}, 'Branches with commits that haven’t been merged into the branch you’re viewing. “Stopped” means no commit for 5 days or more.')),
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
  ['.side', 'Agents and branches', 'Pick an agent to turn the network towards it and count only its prompts. Switch to another branch, or compare two branches to see which is doing better.'],
  ['#attention', 'What needs you', 'What to act on next, worked out from your data: stuck work, quiet days, unusual costs, and changes still being measured.'],
  ['#pulse', 'How it’s going', 'The last weeks day by day, compared with the weeks before. Pick a period, switch what the chart shows, and click a day for its details.'],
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

// ------------------------------------------------------------------ theme
// Light ("Daylight") or dark ("Constellation"). Follows the computer's setting until one is picked here.
function setTheme(t, save) {
  document.documentElement.dataset.theme = t; themeTick++;
  if (save) store.set('theme', t);
  const b = $('#theme-btn'), next = t === 'dark' ? 'light' : 'dark';
  b.setAttribute('aria-label', 'Switch to the ' + next + ' theme'); b.title = 'Switch to the ' + next + ' theme';
}
$('#theme-btn').addEventListener('click', () => setTheme(document.documentElement.dataset.theme === 'dark' ? 'light' : 'dark', true));
setTheme(document.documentElement.dataset.theme === 'light' ? 'light' : 'dark', false);
matchMedia('(prefers-color-scheme: light)').addEventListener('change', e => { if (store.get('theme', null) == null) setTheme(e.matches ? 'light' : 'dark', false); });
// Save as PDF always prints on white.
let themeBeforePrint = null;
addEventListener('beforeprint', () => { themeBeforePrint = document.documentElement.dataset.theme; setTheme('light', false); });
addEventListener('afterprint', () => { if (themeBeforePrint) setTheme(themeBeforePrint, false); themeBeforePrint = null; });

// ------------------------------------------------------------------ boot
addEventListener('hashchange', route);
addEventListener('keydown', e => { if (e.key === 'Escape' && !$('#guide').hidden) closeGuide(); });
route();
