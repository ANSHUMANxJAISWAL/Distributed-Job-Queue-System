// FILE: api/src/public/app.js — NexusQueue Cluster Control

/* ── state ── */
let isAutoRefresh  = true;
let refreshInterval = null;
let currentState   = 'waiting';
let pendingPrioJob = null;
let refreshInFlight = false;
let jobsRequestId = 0;

/* ── DOM refs ── */
const $ = id => document.getElementById(id);

const healthBox       = $('health-box');
const clusterText     = $('cluster-status-text');
const latencyTag      = $('redis-latency-badge');
const appVersion      = $('app-version');
const pulseDot        = $('pulse-dot');
const sysClock        = $('sys-clock');

const valWorker       = $('val-worker-concurrency');
const concurrencyBar  = $('concurrency-bar');
const valCB           = $('val-circuit-breaker');
const circuitDesc     = $('circuit-desc');
const valWaiting      = $('val-waiting-count');
const cntHigh         = $('cnt-high-priority');
const cntNorm         = $('cnt-norm-priority');
const cntLow          = $('cnt-low-priority');
const valCompleted    = $('val-completed-count');
const valDlq          = $('val-dlq-count');
const dlqCounter      = $('dlq-tab-counter');
const uptimeEl        = $('system-uptime');
const jobsTbody       = $('jobs-table-body');
const dlqTbody        = $('dlq-table-body');
const jobModal        = $('job-modal-backdrop');
const modalId         = $('modal-job-id');
const modalContent    = $('modal-job-content');
const prioModal       = $('priority-modal-backdrop');
const selectPrio      = $('select-new-priority');
const dispatchForm    = $('job-dispatch-form');
const inputType       = $('input-job-type');
const inputPriority   = $('input-priority');
const inputUserId     = $('input-user-id');
const inputPayload    = $('input-payload');
const jsonBadge       = $('json-valid-indicator');
const resultBox       = $('dispatch-result-box');
const toastRack       = $('toast-container');
const refreshLabel    = $('refresh-state-label');
const btnRefresh      = $('btn-toggle-refresh');
const authGate        = $('auth-gate');
const authForm        = $('auth-form');
const authKeyInput    = $('auth-api-key');
const authError       = $('auth-error');

/* ── preset templates ── */
const TEMPLATES = {
  email: {
    type: 'email',
    payload: { to: 'alex@enterprise.cloud', subject: 'System Upgrade & Scheduled Maintenance', templateId: 'tpl_cluster_notice_v2' }
  },
  report: {
    type: 'report',
    payload: { reportType: 'SUMMARY', userId: 'usr_admin_42', dateRange: { from: '2026-10-01', to: '2026-10-12' } }
  },
  export: {
    type: 'dataExport',
    payload: { format: 'csv', filters: { dataset: 'users_activity_logs', destination: 's3://analytics-warehouse/2026/export.csv' } }
  }
};

/* ══════════════════════════════════════
   BOOT
   ══════════════════════════════════════ */
document.addEventListener('DOMContentLoaded', () => {
  if (!['localhost', '127.0.0.1'].includes(window.location.hostname)) {
    $('link-prometheus')?.classList.add('hidden');
  }
  tickClock();
  setInterval(tickClock, 1000);

  initTabs();
  initChips();
  initTemplates();
  initPayloadValidator();
  initDispatchForm();
  initModals();
  initRefresh();
  initMiscButtons();
  initBgCanvas();
  initInteractiveTiles();
  initRippleEffect();
  initTopologyInspector();

  initializeAuth().then(authenticated => {
    if (authenticated) {
      refreshAll();
      startPoll();
    }
  });
});

async function initializeAuth() {
  const savedKey = sessionStorage.getItem('nexusqueue-api-key') || '';
  const savedResponse = await fetch('/auth/check', {
    headers: savedKey ? { Authorization: `Bearer ${savedKey}` } : {},
  }).catch(() => null);
  const savedResult = savedResponse?.ok ? await savedResponse.json().catch(() => null) : null;

  if (savedResult?.authenticated) return true;
  sessionStorage.removeItem('nexusqueue-api-key');
  if (savedResult && !savedResult.authRequired) return true;

  authGate.classList.remove('hidden');
  authForm.addEventListener('submit', async event => {
    event.preventDefault();
    const candidate = authKeyInput.value.trim();
    const response = await fetch('/auth/check', {
      headers: { Authorization: `Bearer ${candidate}` },
    }).catch(() => null);
    const result = response?.ok ? await response.json().catch(() => null) : null;

    if (!result?.authenticated) {
      authError.textContent = response ? 'The API key was rejected.' : 'The server could not be reached.';
      authError.classList.remove('hidden');
      return;
    }

    sessionStorage.setItem('nexusqueue-api-key', candidate);
    authGate.classList.add('hidden');
    refreshAll();
    startPoll();
  });
  return false;
}

function apiFetch(url, options = {}) {
  const headers = new Headers(options.headers || {});
  const apiKey = sessionStorage.getItem('nexusqueue-api-key');
  if (apiKey) headers.set('Authorization', `Bearer ${apiKey}`);
  return fetch(url, { ...options, headers });
}

/* ── live clock ── */
function tickClock() {
  const now  = new Date();
  const pad  = n => String(n).padStart(2, '0');
  sysClock.textContent = `${pad(now.getHours())}:${pad(now.getMinutes())}:${pad(now.getSeconds())}`;
}

/* ── auto-refresh ── */
function startPoll() {
  if (refreshInterval) clearInterval(refreshInterval);
  refreshInterval = setInterval(() => { if (isAutoRefresh) refreshAll(); }, 3000);
}

function initRefresh() {
  btnRefresh.classList.add('active');
  btnRefresh.addEventListener('click', () => {
    isAutoRefresh = !isAutoRefresh;
    btnRefresh.classList.toggle('active', isAutoRefresh);
    refreshLabel.textContent = isAutoRefresh ? 'LIVE' : 'PAUSED';
    toast(isAutoRefresh ? 'Auto-refresh resumed (3s)' : 'Auto-refresh paused', 'info');
  });
}

async function refreshAll() {
  if (refreshInFlight) return;
  refreshInFlight = true;
  try {
    await Promise.all([fetchHealth(), fetchJobs(currentState), fetchDlq()]);
  } finally {
    refreshInFlight = false;
  }
}

/* ══════════════════════════════════════
   HEALTH
   ══════════════════════════════════════ */
async function fetchHealth() {
  try {
    const r = await apiFetch('/health');
    if (!r.ok) throw new Error();
    const d = await r.json();

    // version
    if (d.version) appVersion.textContent = `v${d.version}`;

    // cluster pill
    const st = d.status || 'down';
    healthBox.className = `cluster-pill ${st === 'ok' ? 'healthy' : st}`;
    clusterText.textContent = st === 'ok' ? 'HEALTHY' : st.toUpperCase();
    latencyTag.textContent  = `${d.redis?.latencyMs ?? 0} ms`;

    // worker concurrency
    const cur = d.worker?.concurrency?.current ?? 0;
    const max = d.worker?.concurrency?.max ?? 20;
    valWorker.innerHTML = `${cur}<span class="tile-max">/${max}</span>`;
    concurrencyBar.style.width = `${Math.min(100, (cur / 20) * 100)}%`;

    // circuit breaker
    const cb = d.worker?.circuitBreaker || 'closed';
    valCB.textContent = cb.toUpperCase();
    valCB.className = `tile-val tile-cb ${cb !== 'closed' ? cb : ''}`;
    circuitDesc.textContent = cb === 'closed' ? 'FAULT ISOLATION ARMED' : cb === 'open' ? 'TRIPPED — OVERLOADED' : 'HALF-OPEN RECOVERY';

    // queue counts
    const q = d.queues?.jobQueue || {};
    const priorityCounts = d.queues?.priorityCounts || {};
    valWaiting.textContent   = q.waiting   || 0;
    valCompleted.textContent = q.completed || 0;
    cntHigh.textContent = `${priorityCounts.high || 0} H`;
    cntNorm.textContent = `${priorityCounts.normal || 0} N`;
    cntLow.textContent = `${priorityCounts.low || 0} L`;
    $('cnt-unprioritized').textContent = `${priorityCounts.unprioritized || 0} U`;

    $('chip-cnt-waiting').textContent   = q.waiting   || 0;
    $('chip-cnt-active').textContent    = q.active    || 0;
    $('chip-cnt-completed').textContent = q.completed || 0;
    $('chip-cnt-failed').textContent    = q.failed    || 0;
    $('chip-cnt-delayed').textContent   = q.delayed   || 0;

    // DLQ
    const dlqTotal = d.queues?.deadLetterQueue?.total || 0;
    valDlq.textContent   = dlqTotal;
    dlqCounter.textContent = dlqTotal;

    // uptime
    const s = Math.floor(d.uptime || 0);
    const h = Math.floor(s / 3600), m = Math.floor((s % 3600) / 60), sec = s % 60;
    uptimeEl.textContent = `UPTIME: ${h > 0 ? h + 'H ' : ''}${m}M ${sec}S`;

  } catch {
    healthBox.className = 'cluster-pill down';
    clusterText.textContent = 'OFFLINE';
    latencyTag.textContent  = '-- ms';
  }
}

/* ══════════════════════════════════════
   JOBS TABLE
   ══════════════════════════════════════ */
async function fetchJobs(state) {
  const requestId = ++jobsRequestId;
  try {
    const r = await apiFetch(`/jobs?state=${encodeURIComponent(state)}&limit=20&page=1`);
    if (!r.ok) throw new Error(`HTTP ${r.status}`);
    const d = await r.json();
    if (requestId !== jobsRequestId) return;
    renderJobs(d.data || []);
  } catch (e) {
    if (requestId !== jobsRequestId) return;
    jobsTbody.innerHTML = emptyRow(7, `<span style="color:var(--rose)">FAILED TO QUERY REDIS: ${esc(e.message)}</span>`, false);
  }
}

function renderJobs(jobs) {
  if (!jobs.length) {
    jobsTbody.innerHTML = emptyRow(7, `NO JOBS IN STATE [${currentState.toUpperCase()}]`, false);
    return;
  }

  jobsTbody.innerHTML = jobs.map(j => {
    const tClass = { email: 'type-email', report: 'type-report', dataExport: 'type-dataExport' }[j.name] || 'type-default';
    const pct    = j.progress || (j.state === 'completed' ? 100 : 0);
    const ts     = j.timestamp ? new Date(j.timestamp).toLocaleTimeString([], {hour:'2-digit',minute:'2-digit',second:'2-digit'}) : '--';
    const isWait = j.state === 'waiting';

    return `<tr>
      <td><span class="id-mono">#${esc(j.id)}</span></td>
      <td><span class="type-badge ${tClass}">${esc(j.name||'?')}</span></td>
      <td><span class="state-badge ${j.state}">${esc(j.state)}</span></td>
      <td style="font-family:var(--mono);font-size:0.8rem">${j.attempts||0}</td>
      <td>
        <div class="progress-cell">
          <div class="progress-track"><div class="progress-fill" style="width:${pct}%"></div></div>
          ${pct}%
        </div>
      </td>
      <td style="font-family:var(--mono);font-size:0.72rem;color:var(--text-3)">${ts}</td>
      <td class="right">
        <div class="row-actions">
          ${isWait ? `<button class="btn-row" onclick="openPrioModal('${esc(j.id)}')">PRIORITY</button>` : ''}
          <button class="btn-row" onclick="openJobDetail('${esc(j.id)}')">INSPECT</button>
        </div>
      </td>
    </tr>`;
  }).join('');
}

/* ══════════════════════════════════════
   DLQ
   ══════════════════════════════════════ */
async function fetchDlq() {
  try {
    const r = await apiFetch('/jobs/dead');
    if (!r.ok) return;
    const d = await r.json();
    renderDlq(d.data || []);
  } catch { /* silent */ }
}

function renderDlq(items) {
  if (!items.length) {
    dlqTbody.innerHTML = emptyRow(7, '✓ DEAD LETTER QUEUE CLEAR — ALL TASKS NOMINAL', false);
    return;
  }
  dlqTbody.innerHTML = items.map(j => {
    const ts = j.failedAt ? new Date(j.failedAt).toLocaleTimeString([], {hour:'2-digit',minute:'2-digit'}) : '--';
    return `<tr>
      <td><span class="id-mono">#${esc(j.id)}</span></td>
      <td><span class="id-mono" style="color:var(--text-3)">${esc(String(j.originalJobId||'--'))}</span></td>
      <td><span class="type-badge type-default">${esc(j.name)}</span></td>
      <td style="max-width:280px;overflow:hidden;text-overflow:ellipsis;white-space:nowrap;font-family:var(--mono);font-size:0.72rem;color:var(--rose)">
        ${esc(j.failedReason||'UNKNOWN')}
      </td>
      <td style="font-family:var(--mono);font-size:0.8rem">${j.attemptsMade||5}</td>
      <td style="font-family:var(--mono);font-size:0.72rem;color:var(--text-3)">${ts}</td>
      <td class="right">
        <button class="btn-row replay" onclick="replayJob('${esc(j.id)}')">REPLAY ▶</button>
      </td>
    </tr>`;
  }).join('');
}

window.replayJob = async function(id) {
  try {
    const r = await apiFetch(`/jobs/dead/${encodeURIComponent(id)}/replay`, { method: 'POST' });
    const d = await r.json();
    if (!r.ok) throw new Error(d.error || 'Replay failed');
    toast(`Job re-queued as #${d.jobId}`, 'success');
    refreshAll();
  } catch (e) { toast(e.message, 'error'); }
};

/* ══════════════════════════════════════
   JOB DETAIL MODAL
   ══════════════════════════════════════ */
window.openJobDetail = async function(id) {
  modalId.textContent = `#${id}`;
  modalContent.innerHTML = `<div style="display:grid;place-items:center;padding:3rem"><div class="spinner-ring"></div></div>`;
  jobModal.classList.remove('hidden');

  try {
    const r = await apiFetch(`/jobs/${encodeURIComponent(id)}`);
    if (!r.ok) throw new Error('Job not found or already removed');
    const j = await r.json();

    modalContent.innerHTML = `
      <div class="modal-data-grid">
        <div>
          <span class="modal-field-lbl">TASK TYPE</span>
          <span class="modal-field-val">${esc(j.name)}</span>
        </div>
        <div>
          <span class="modal-field-lbl">CURRENT STATE</span>
          <span class="state-badge ${j.state}">${esc(j.state)}</span>
        </div>
        <div>
          <span class="modal-field-lbl">ATTEMPTS MADE</span>
          <span class="modal-field-val" style="font-family:var(--mono)">${j.attempts}</span>
        </div>
        <div>
          <span class="modal-field-lbl">ENQUEUED AT</span>
          <span class="modal-field-val" style="font-size:0.8rem;font-family:var(--mono)">${new Date(j.timestamp).toLocaleString()}</span>
        </div>
      </div>

      ${j.failedReason ? `
        <div style="margin-bottom:1rem;padding:0.85rem;background:var(--rose-dim);border:1px solid rgba(255,45,85,0.3);border-radius:var(--r-sm)">
          <div style="font-family:var(--mono);font-size:0.62rem;color:var(--rose);letter-spacing:0.1em;margin-bottom:0.3rem">FAILURE REASON</div>
          <div style="font-family:var(--mono);font-size:0.78rem;color:#ffb3c1">${esc(j.failedReason)}</div>
        </div>
      ` : ''}

      <div style="font-family:var(--mono);font-size:0.62rem;color:var(--text-3);letter-spacing:0.1em;margin-bottom:0.45rem">RETURN VALUE</div>
      <pre class="json-pre">${esc(JSON.stringify(j.returnValue ?? {status:'pending'}, null, 2))}</pre>
    `;
  } catch (e) {
    modalContent.innerHTML = `<p style="color:var(--rose);font-family:var(--mono)">${esc(e.message)}</p>`;
  }
};

/* ══════════════════════════════════════
   PRIORITY MODAL
   ══════════════════════════════════════ */
window.openPrioModal = function(id) {
  pendingPrioJob = id;
  prioModal.classList.remove('hidden');
};

/* ══════════════════════════════════════
   DISPATCH FORM
   ══════════════════════════════════════ */
function initDispatchForm() {
  dispatchForm.addEventListener('submit', async e => {
    e.preventDefault();
    if (!validateJson()) { toast('Fix JSON payload before submitting', 'error'); return; }

    const type     = inputType.value;
    const priority = inputPriority.value;
    const userId   = inputUserId.value.trim();
    const payload  = JSON.parse(inputPayload.value);
    const btn      = $('btn-submit-job');

    btn.disabled = true;
    btn.querySelector('span').textContent = 'ENQUEUING…';

    try {
      const r = await apiFetch('/jobs', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ type, priority, userId, payload })
      });
      const d = await r.json();
      if (!r.ok) {
        const msg = d.details ? d.details.map(x => `${x.field}: ${x.message}`).join(' · ') : d.error;
        throw new Error(msg || 'Unknown error');
      }
      resultBox.className = 'result-box success';
      resultBox.innerHTML = `JOB ENQUEUED ✓  |  ID: #${esc(d.jobId)}  |  QUEUE POSITION: #${d.position}`;
      resultBox.classList.remove('hidden');
      toast(`Job #${d.jobId} dispatched`, 'success');
      refreshAll();
    } catch (e) {
      resultBox.className = 'result-box error';
      resultBox.innerHTML = `ERROR: ${esc(e.message)}`;
      resultBox.classList.remove('hidden');
      toast(e.message, 'error');
    } finally {
      btn.disabled = false;
      btn.querySelector('span').textContent = 'DISPATCH TO QUEUE';
    }
  });
}

/* ── templates ── */
function initTemplates() {
  document.querySelectorAll('.tpl-item').forEach(el => {
    el.addEventListener('click', () => {
      const key = el.getAttribute('data-template');
      if (key === 'stress') { burstTest(); return; }
      const tpl = TEMPLATES[key];
      if (!tpl) return;
      inputType.value    = tpl.type;
      inputPayload.value = JSON.stringify(tpl.payload, null, 2);
      validateJson();
      toast(`Template loaded: ${tpl.type}`, 'info');
    });
  });
}

async function burstTest() {
  toast('Bursting 5 test tasks…', 'info');
  const jobs = [
    { type:'email',      userId:'usr_stress_1', payload: TEMPLATES.email.payload,  priority:'HIGH'   },
    { type:'report',     userId:'usr_stress_2', payload: TEMPLATES.report.payload, priority:'NORMAL' },
    { type:'dataExport', userId:'usr_stress_3', payload: TEMPLATES.export.payload, priority:'LOW'    },
    { type:'email',      userId:'usr_stress_4', payload: TEMPLATES.email.payload,  priority:'HIGH'   },
    { type:'report',     userId:'usr_stress_5', payload: TEMPLATES.report.payload, priority:'NORMAL' },
  ];
  for (const j of jobs) {
    await apiFetch('/jobs', { method:'POST', headers:{'Content-Type':'application/json'}, body:JSON.stringify(j) }).catch(()=>{});
  }
  toast('5 tasks dispatched', 'success');
  refreshAll();
}

/* ── json validator ── */
function initPayloadValidator() { inputPayload.addEventListener('input', validateJson); }
function validateJson() {
  try { JSON.parse(inputPayload.value); jsonBadge.textContent = 'VALID'; jsonBadge.className = 'json-badge'; return true; }
  catch { jsonBadge.textContent = 'INVALID'; jsonBadge.className = 'json-badge error'; return false; }
}

/* ══════════════════════════════════════
   TABS
   ══════════════════════════════════════ */
function initTabs() {
  document.querySelectorAll('.tabnav-btn').forEach(btn => {
    btn.addEventListener('click', () => {
      document.querySelectorAll('.tabnav-btn').forEach(b => b.classList.remove('active'));
      document.querySelectorAll('.tabpane').forEach(p => p.classList.remove('active'));
      btn.classList.add('active');
      const pane = document.getElementById(btn.getAttribute('data-tab'));
      if (pane) pane.classList.add('active');
      if (btn.getAttribute('data-tab') === 'tab-dlq') fetchDlq();
    });
  });
}

function initChips() {
  document.querySelectorAll('.chip').forEach(c => {
    c.addEventListener('click', () => {
      document.querySelectorAll('.chip').forEach(x => x.classList.remove('active'));
      c.classList.add('active');
      currentState = c.getAttribute('data-state');
      fetchJobs(currentState);
    });
  });
  $('btn-manual-refresh-jobs')?.addEventListener('click', () => fetchJobs(currentState));
  $('btn-refresh-dlq')?.addEventListener('click', fetchDlq);
}

function initMiscButtons() {
  $('btn-view-dlq-tab')?.addEventListener('click', () => {
    $('tab-btn-dlq')?.click();
  });
}

/* ══════════════════════════════════════
   MODALS
   ══════════════════════════════════════ */
function initModals() {
  // Job detail
  $('btn-close-modal').addEventListener('click', () => jobModal.classList.add('hidden'));
  jobModal.addEventListener('click', e => { if (e.target === jobModal) jobModal.classList.add('hidden'); });

  // Priority
  $('btn-close-priority-modal').addEventListener('click', () => prioModal.classList.add('hidden'));
  $('btn-cancel-priority').addEventListener('click', () => prioModal.classList.add('hidden'));
  prioModal.addEventListener('click', e => { if (e.target === prioModal) prioModal.classList.add('hidden'); });

  $('btn-confirm-priority').addEventListener('click', async () => {
    if (!pendingPrioJob) return;
    try {
      const r = await apiFetch(`/jobs/${encodeURIComponent(pendingPrioJob)}/priority`, {
        method: 'PATCH',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ priority: selectPrio.value })
      });
      const d = await r.json();
      if (!r.ok) throw new Error(d.error || 'Failed');
      toast(`Priority → ${selectPrio.value}`, 'success');
      prioModal.classList.add('hidden');
      refreshAll();
    } catch (e) { toast(e.message, 'error'); }
  });
}

/* ══════════════════════════════════════
   UTILITIES
   ══════════════════════════════════════ */
function emptyRow(cols, msg, loading = true) {
  return `<tr><td colspan="${cols}" class="empty-cell">
    <div>${loading ? '<div class="spinner-ring"></div>' : ''}<span>${msg}</span></div>
  </td></tr>`;
}

function toast(msg, type = 'info') {
  const el = document.createElement('div');
  el.className = `toast ${type}`;
  const icon = { success:'▲', error:'⚠', info:'◈' }[type] || '◈';
  el.innerHTML = `<span style="color:${type==='success'?'var(--lime)':type==='error'?'var(--rose)':'var(--cyan)'}">${icon}</span><span>${esc(msg)}</span>`;
  toastRack.appendChild(el);
  setTimeout(() => { el.style.opacity='0'; el.style.transform='translateY(8px)'; el.style.transition='0.3s'; setTimeout(()=>el.remove(), 320); }, 3200);
}

function esc(s) {
  if (typeof s !== 'string') return String(s ?? '');
  return s.replace(/[&<>"']/g, m => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[m]));
}

/* ══════════════════════════════════════
   INTERACTIVE CANVAS BACKGROUND
   ══════════════════════════════════════ */
function initBgCanvas() {
  const canvas = document.getElementById('bg-canvas');
  if (!canvas) return;
  const ctx = canvas.getContext('2d');
  if (!ctx) return;

  let width = (canvas.width = window.innerWidth);
  let height = (canvas.height = window.innerHeight);

  const particles = [];
  const particleCount = Math.min(45, Math.floor(width / 35));
  const mouse = { x: -1000, y: -1000 };

  window.addEventListener('resize', () => {
    width = canvas.width = window.innerWidth;
    height = canvas.height = window.innerHeight;
  });

  window.addEventListener('mousemove', e => {
    mouse.x = e.clientX;
    mouse.y = e.clientY;
  });

  const colors = ['rgba(200, 255, 0, 0.65)', 'rgba(0, 229, 255, 0.65)', 'rgba(168, 85, 247, 0.5)'];

  for (let i = 0; i < particleCount; i++) {
    particles.push({
      x: Math.random() * width,
      y: Math.random() * height,
      vx: (Math.random() - 0.5) * 0.7,
      vy: (Math.random() - 0.5) * 0.7,
      radius: Math.random() * 1.6 + 1,
      color: colors[Math.floor(Math.random() * colors.length)]
    });
  }

  let isPaused = false;
  document.addEventListener('visibilitychange', () => {
    isPaused = document.visibilityState === 'hidden';
  });

  function render() {
    if (!isPaused) {
      ctx.clearRect(0, 0, width, height);

      // Draw particle constellation
      for (let i = 0; i < particles.length; i++) {
        const p1 = particles[i];
        p1.x += p1.vx;
        p1.y += p1.vy;

        if (p1.x < 0 || p1.x > width) p1.vx *= -1;
        if (p1.y < 0 || p1.y > height) p1.vy *= -1;

        // Subtle mouse pull
        const dxMouse = mouse.x - p1.x;
        const dyMouse = mouse.y - p1.y;
        const distMouse = Math.sqrt(dxMouse * dxMouse + dyMouse * dyMouse);
        if (distMouse < 140) {
          p1.x += (dxMouse / distMouse) * 0.4;
          p1.y += (dyMouse / distMouse) * 0.4;
        }

        ctx.beginPath();
        ctx.arc(p1.x, p1.y, p1.radius, 0, Math.PI * 2);
        ctx.fillStyle = p1.color;
        ctx.fill();

        for (let j = i + 1; j < particles.length; j++) {
          const p2 = particles[j];
          const dx = p2.x - p1.x;
          const dy = p2.y - p1.y;
          const dist = Math.sqrt(dx * dx + dy * dy);

          if (dist < 130) {
            ctx.beginPath();
            ctx.moveTo(p1.x, p1.y);
            ctx.lineTo(p2.x, p2.y);
            ctx.strokeStyle = `rgba(200, 255, 0, ${0.15 * (1 - dist / 130)})`;
            ctx.lineWidth = 0.75;
            ctx.stroke();
          }
        }
      }
    }
    requestAnimationFrame(render);
  }

  render();
}

/* ══════════════════════════════════════
   3D TILT & SPOTLIGHT MOUSE EFFECTS
   ══════════════════════════════════════ */
function initInteractiveTiles() {
  const tiles = document.querySelectorAll('.stat-tile, .topo-node, .hero-strip');
  
  tiles.forEach(tile => {
    tile.addEventListener('mousemove', e => {
      const rect = tile.getBoundingClientRect();
      const x = e.clientX - rect.left;
      const y = e.clientY - rect.top;
      
      const centerX = rect.width / 2;
      const centerY = rect.height / 2;
      
      const rotateX = ((y - centerY) / centerY) * -6;
      const rotateY = ((x - centerX) / centerX) * 6;
      
      tile.style.transform = `perspective(1000px) rotateX(${rotateX.toFixed(2)}deg) rotateY(${rotateY.toFixed(2)}deg) scale3d(1.015, 1.015, 1.015)`;
      tile.style.setProperty('--mouse-x', `${(x / rect.width * 100).toFixed(1)}%`);
      tile.style.setProperty('--mouse-y', `${(y / rect.height * 100).toFixed(1)}%`);
    });

    tile.addEventListener('mouseleave', () => {
      tile.style.transform = 'perspective(1000px) rotateX(0deg) rotateY(0deg) scale3d(1, 1, 1)';
    });
  });
}

/* ══════════════════════════════════════
   TOPOLOGY SUBSYSTEM INSPECTOR
   ══════════════════════════════════════ */
function initTopologyInspector() {
  const nodes = document.querySelectorAll('.topo-node');
  const hudName = document.getElementById('hud-node-name');
  const hudStatus = document.getElementById('hud-node-status');
  const hudLatency = document.getElementById('hud-node-latency');
  const hudDetail = document.getElementById('hud-node-detail');
  const hudBody = document.getElementById('topo-hud-body');

  if (!hudName) return;

  const NODE_DETAILS = {
    api: {
      name: 'EXPRESS REST API (PORT 3000)',
      status: 'HEALTHY // INGEST ACTIVE',
      latency: '< 2 ms RESPONSE LATENCY',
      detail: 'CORRELATION TRACE ID INGESTION · ZOD SCHEMA ENFORCEMENT · BATCH JOB ENQUEUE'
    },
    redis: {
      name: 'REDIS 7 IN-MEMORY + BULLMQ',
      status: 'NOMINAL // SYNCHRONIZED',
      latency: '< 1 ms (ATOMIC MEMORY LUA)',
      detail: 'PRIORITY TIMELINE LISTS · EXPONENTIAL RETRY BACKOFF · DLQ ARCHIVAL STORE'
    },
    worker: {
      name: 'ADAPTIVE WORKER CLUSTER',
      status: 'AUTOSCALING // 5–20 THREADS',
      latency: '~ 1.2k JOBS/SEC CAPACITY',
      detail: 'OPOSSUM FAULT BREAKER CIRCUIT · CONCURRENCY AUTO-SCALING · REDIS TELEMETRY PUSH'
    },
    prom: {
      name: 'PROMETHEUS METRICS SCRAPER (PORT 9090)',
      status: 'SCRAPING // 15s INTERVAL',
      latency: 'HTTP/1.1 TELEMETRY SCRAPE',
      detail: 'PROMETHEUS TIME-SERIES DB · QUEUE DEPTH HISTOGRAMS · COUNTER AGGREGATION'
    }
  };

  nodes.forEach(node => {
    node.style.cursor = 'pointer';
    node.addEventListener('click', () => {
      nodes.forEach(n => {
        n.style.boxShadow = '';
        n.style.borderColor = '';
      });

      const key = node.getAttribute('data-node-key');
      const info = NODE_DETAILS[key] || NODE_DETAILS.redis;

      const color = node.getAttribute('data-color') || 'lime';
      const glowColor = color === 'lime' ? 'var(--lime)' : color === 'cyan' ? 'var(--cyan)' : color === 'violet' ? 'var(--violet)' : 'var(--amber)';
      
      node.style.borderColor = glowColor;
      node.style.boxShadow = `0 0 24px ${glowColor}`;

      if (hudName) hudName.textContent = info.name;
      if (hudStatus) hudStatus.textContent = info.status;
      if (hudLatency) hudLatency.textContent = info.latency;
      if (hudDetail) hudDetail.textContent = info.detail;

      if (hudBody) {
        hudBody.style.opacity = '0.4';
        hudBody.style.transform = 'scale(0.98)';
        hudBody.style.transition = '0.15s ease';
        setTimeout(() => {
          hudBody.style.opacity = '1';
          hudBody.style.transform = 'scale(1)';
        }, 120);
      }
    });
  });
}

/* ══════════════════════════════════════
   MICRO-INTERACTION RIPPLE EFFECT
   ══════════════════════════════════════ */
function initRippleEffect() {
  document.addEventListener('click', e => {
    const target = e.target.closest('.btn-dispatch, .btn-ghost, .btn-row, .chip, .tpl-item, .pill-btn-outline, .mini-action, .tabnav-btn');
    if (!target) return;

    const rect = target.getBoundingClientRect();
    const ripple = document.createElement('span');
    ripple.className = 'ripple-wave';
    
    const size = Math.max(rect.width, rect.height);
    ripple.style.width = ripple.style.height = `${size}px`;
    ripple.style.left = `${e.clientX - rect.left - size / 2}px`;
    ripple.style.top = `${e.clientY - rect.top - size / 2}px`;
    
    target.appendChild(ripple);
    setTimeout(() => ripple.remove(), 550);
  });
}



