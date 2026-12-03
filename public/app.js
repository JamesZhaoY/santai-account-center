'use strict';

const $ = (id) => document.getElementById(id);

const ACTIVE = ['queued', 'checking', 'running', 'awaiting_human', 'signing_up', 'verifying'];
const STEP_KEYS = ['check', 'verify', 'signup', 'email', 'login'];

const state = {
  accounts: [],
  fetchedAt: 0,
  jobs: [],
  activeJobId: null,
  queued: 0,
  query: '',
  filter: 'all',
  page: 1,
  perPage: 50,
  selectedEmail: null,
  lastJobsJson: '',
  health: null,
  view: 'mail',
  gateway: null,
  gatewayAt: 0,
  quotas: null,
  quotasAt: 0,
};

const esc = (s) =>
  String(s == null ? '' : s)
    .replace(/&/g, '&amp;')
    .replace(/</g, '&lt;')
    .replace(/>/g, '&gt;')
    .replace(/"/g, '&quot;');

function jobFor(email) {
  return state.jobs.find((j) => j.email === email) || null;
}

function isActive(job) {
  return !!job && ACTIVE.includes(job.status);
}

function statusMeta(job) {
  if (!job) return { label: '未登记', tone: 'muted' };
  switch (job.status) {
    case 'queued': return { label: '排队中', tone: 'run' };
    case 'checking': return { label: '检查账号', tone: 'run' };
    case 'running': return { label: '处理中', tone: 'run' };
    case 'awaiting_human': return { label: '等待人工验证', tone: 'signal' };
    case 'signing_up': return { label: '创建账号', tone: 'run' };
    case 'verifying': return { label: '邮箱验证', tone: 'run' };
    case 'success': return { label: '已登记', tone: 'ok' };
    case 'failed': return { label: '失败', tone: 'fail' };
    case 'paused': return { label: '已暂停', tone: 'signal' };
    case 'canceled': return { label: '已取消', tone: 'muted' };
    default: return { label: job.status, tone: 'muted' };
  }
}

function matchesFilter(job) {
  switch (state.filter) {
    case 'new': return !job;
    case 'active': return isActive(job);
    case 'success': return job && job.status === 'success';
    case 'failed': return job && (job.status === 'failed' || job.status === 'canceled' || job.status === 'paused');
    default: return true;
  }
}

function filteredAccounts() {
  const q = state.query.trim().toLowerCase();
  return state.accounts.filter((a) => {
    if (q && !a.email.toLowerCase().includes(q)) return false;
    return matchesFilter(jobFor(a.email));
  });
}

/* ---------------------------------------------------------------- table */

function renderTable() {
  const list = filteredAccounts();
  const pages = Math.max(1, Math.ceil(list.length / state.perPage));
  if (state.page > pages) state.page = pages;
  if (state.page < 1) state.page = 1;
  const start = (state.page - 1) * state.perPage;
  const slice = list.slice(start, start + state.perPage);
  const tbody = $('rows');

  if (!slice.length) {
    tbody.innerHTML = '';
    $('empty').hidden = false;
    $('empty-text').textContent = state.accounts.length
      ? '没有匹配的邮箱，换个关键词或筛选条件试试'
      : '还没有读到账号，请确认本地 Maildesk（127.0.0.1:7777）已启动';
  } else {
    $('empty').hidden = true;
    tbody.innerHTML = slice
      .map((a) => {
        const job = jobFor(a.email);
        const meta = statusMeta(job);
        const selected = state.selectedEmail === a.email ? ' is-selected' : '';
        let action;
        if (job && isActive(job)) {
          action = `<button class="row-btn is-danger" data-action="cancel" data-id="${esc(job.id)}" data-email="${esc(a.email)}">取消</button>`;
        } else if (job && job.status === 'success') {
          action = `<button class="row-btn is-quiet" data-action="select" data-email="${esc(a.email)}">查看</button>`;
        } else if (job && job.status === 'paused') {
          action = `<button class="row-btn" data-action="resume" data-id="${esc(job.id)}" data-email="${esc(a.email)}">继续</button>`;
        } else {
          const label = job && job.status === 'failed' ? '重试' : '自动注册';
          const canRegister = !state.health || state.health.register !== false;
          action = canRegister
            ? `<button class="row-btn" data-action="register" data-email="${esc(a.email)}">${label}</button>`
            : `<button class="row-btn" disabled title="当前部署未启用浏览器注册（DISABLE_REGISTER=1）">浏览器受限</button>`;
        }
        const mode = job && job.mode ? `<span class="row-mode">${job.mode === 'reset' ? '重置' : '注册'}</span>` : '';
        const apiTag = job?.api?.status === 'synced' ? '<span class="row-mode" title="已写入 2api 账号池">API</span>' : '';
        const err = job && job.status === 'failed' && job.error
          ? `<span class="row-error" title="${esc(job.error)}">${esc(job.error)}</span>`
          : '';
        return `<tr class="tone-${meta.tone}${selected}" data-email="${esc(a.email)}">
          <td class="c-mail"><span class="mono">${esc(a.email)}</span>${mode}${apiTag}</td>
          <td class="c-status"><span class="chip chip-${meta.tone}">${meta.label}</span>${err}</td>
          <td class="c-act">${action}</td>
        </tr>`;
      })
      .join('');
  }

  $('range').textContent = list.length
    ? `${(start + 1).toLocaleString('zh-CN')}–${Math.min(start + state.perPage, list.length).toLocaleString('zh-CN')} / ${list.length.toLocaleString('zh-CN')}`
    : '0 / 0';
  $('page-label').textContent = `${state.page} / ${pages}`;
  $('prev').disabled = state.page <= 1;
  $('next').disabled = state.page >= pages;
}

/* ---------------------------------------------------------------- ticket */

function currentJob() {
  if (state.selectedEmail) return jobFor(state.selectedEmail);
  return state.jobs.find(isActive) || null;
}

function fmtTime(iso) {
  if (!iso) return '—';
  const d = new Date(iso);
  if (Number.isNaN(d.getTime())) return '—';
  return d.toLocaleString('zh-CN', { dateStyle: 'short', timeStyle: 'short' });
}

const SUBTEXT = {
  queued: '排队中，前一个任务结束后开始',
  checking: '正在检查该邮箱是否已有 Santai 账号',
  running: '任务已启动',
  awaiting_human: '请在弹出的 Chrome 窗口点击「Verify you are human」，通过后自动继续',
  signing_up: '人机验证已通过，正在创建账号',
  verifying: '账号已创建，正在读取邮箱验证码',
  success: '登记完成，可用密码直接登录',
  failed: '任务失败，可修正后重试',
  paused: '服务重启导致任务中断，原密码已保留，点「继续任务」从检查账号重新开始',
  canceled: '任务已取消',
};

function renderTicket() {
  const job = currentJob();
  const statusEl = $('t-status');
  const emailEl = $('t-email');
  const subEl = $('t-sub');
  const modeEl = $('t-mode');

  statusEl.className = 'ticket-status';

  if (!job) {
    statusEl.textContent = state.selectedEmail ? '未开始' : '空闲';
    emailEl.textContent = state.selectedEmail || '未选择邮箱';
    subEl.textContent = state.selectedEmail
      ? '点击右侧的「自动注册」开始'
      : '从左侧选择一个邮箱开始登记';
    modeEl.textContent = '';
    for (const k of STEP_KEYS) {
      document.querySelector(`li[data-step="${k}"]`).dataset.state = 'pending';
    }
    $('t-empty').hidden = false;
    $('t-facts').hidden = true;
    $('t-error').hidden = true;
    $('t-actions').hidden = true;
    $('f-api-row').hidden = true;
    $('t-log').innerHTML = '';
    $('t-log').style.display = 'none';
    document.querySelector('.log-head').style.display = 'none';
    return;
  }

  const meta = statusMeta(job);
  statusEl.textContent = meta.label;
  if (meta.tone === 'signal') statusEl.classList.add('is-signal');
  if (meta.tone === 'ok') statusEl.classList.add('is-ok');
  if (meta.tone === 'fail') statusEl.classList.add('is-fail');

  emailEl.textContent = job.email;
  subEl.textContent = SUBTEXT[job.status] || '';
  modeEl.textContent = job.mode === 'reset' ? '密码重置' : job.mode === 'signup' ? '新账号注册' : '';

  for (const k of STEP_KEYS) {
    const li = document.querySelector(`li[data-step="${k}"]`);
    li.dataset.state = (job.steps && job.steps[k]) || 'pending';
    const nameEl = li.querySelector('.step-name');
    if (k === 'signup') nameEl.textContent = job.mode === 'reset' ? '重置密码' : '创建账号';
    if (k === 'email') nameEl.textContent = '邮箱验证';
  }

  $('t-empty').hidden = true;
  $('t-facts').hidden = false;
  $('t-log').style.display = '';
  document.querySelector('.log-head').style.display = '';

  $('f-password').textContent = job.password || '—';
  $('f-code').textContent = job.code || '—';
  $('f-account').textContent = job.user
    ? `${job.user.username ? '@' + job.user.username + ' · ' : ''}${job.user.email || job.email}${job.user.emailVerified ? ' · 已验证' : ''}`
    : '—';
  $('f-session').textContent = job.session && job.session.expiresAt ? fmtTime(job.session.expiresAt) : '—';

  const apiRow = $('f-api-row');
  if (job.status === 'success') {
    apiRow.hidden = false;
    const api = job.api;
    const btn = `<button class="fact-action" type="button" data-api-sync="${esc(job.email)}">${api?.status === 'synced' ? '重新同步' : '同步到 API 池'}</button>`;
    if (api?.status === 'synced') {
      const file = String(api.file || 'accounts.txt').split('/').pop();
      $('f-api').innerHTML = `已写入 <code class="mono">${esc(file)}</code>${api.reloaded ? ' · 网关已重载' : ''} ${btn}`;
    } else if (api?.status === 'failed') {
      $('f-api').innerHTML = `<span style="color:var(--fail)">${esc(api.error || '写入失败')}</span> ${btn}`;
    } else {
      $('f-api').innerHTML = `<span style="color:var(--muted)">未同步</span> ${btn}`;
    }
  } else {
    apiRow.hidden = true;
  }

  const shotRow = $('f-shot-row');
  if (job.screenshot) {
    shotRow.hidden = false;
    $('f-shot').href = `${job.screenshot}?t=${encodeURIComponent(job.updatedAt || '')}`;
  } else {
    shotRow.hidden = true;
  }

  const errEl = $('t-error');
  if (job.error && (job.status === 'failed' || job.status === 'paused')) {
    errEl.hidden = false;
    errEl.textContent = job.error;
  } else {
    errEl.hidden = true;
  }

  const actionsEl = $('t-actions');
  const resumeBtn = $('t-resume');
  const reloadBtn = $('t-reload');
  if (job.status === 'paused') {
    actionsEl.hidden = false;
    resumeBtn.hidden = false;
    resumeBtn.dataset.id = job.id;
    reloadBtn.hidden = true;
    reloadBtn.dataset.id = '';
  } else if (job.status === 'awaiting_human') {
    actionsEl.hidden = false;
    resumeBtn.hidden = true;
    resumeBtn.dataset.id = '';
    reloadBtn.hidden = false;
    reloadBtn.dataset.id = job.id;
  } else {
    actionsEl.hidden = true;
    resumeBtn.dataset.id = '';
    reloadBtn.dataset.id = '';
  }

  const logEl = $('t-log');
  const atBottom = logEl.scrollTop + logEl.clientHeight >= logEl.scrollHeight - 24;
  logEl.innerHTML = (job.logs || [])
    .map((l) => {
      const t = new Date(l.t);
      const hh = Number.isNaN(t.getTime())
        ? ''
        : t.toLocaleTimeString('zh-CN', { hour12: false });
      return `<span class="lt">${esc(hh)}</span>  <span class="lm">${esc(l.msg)}</span>`;
    })
    .join('\n');
  if (atBottom) logEl.scrollTop = logEl.scrollHeight;
}

/* ---------------------------------------------------------------- chrome */

function renderCounts() {
  const success = new Set(state.jobs.filter((j) => j.status === 'success').map((j) => j.email)).size;
  const active = state.jobs.filter(isActive).length;
  const human = state.jobs.filter((j) => j.status === 'awaiting_human').length;
  $('c-total').textContent = state.accounts.length ? state.accounts.length.toLocaleString('zh-CN') : '—';
  $('c-success').textContent = success;
  $('c-active').textContent = active;
  $('c-human').textContent = human;
}

function renderBanner() {
  const waiting = state.jobs.filter((j) => j.status === 'awaiting_human');
  const banner = $('human-banner');
  if (!waiting.length) {
    banner.hidden = true;
    return;
  }
  banner.hidden = false;
  const emails = waiting.map((j) => j.email).join('、');
  $('human-banner-text').textContent = `${emails} —— 请在打开的 Chrome 窗口完成验证，程序会自动继续。`;
}

function toast(msg) {
  const el = $('toast');
  el.textContent = msg;
  el.hidden = false;
  el.classList.remove('is-hidden');
  clearTimeout(toast._t);
  toast._t = setTimeout(() => {
    el.classList.add('is-hidden');
    setTimeout(() => { el.hidden = true; }, 220);
  }, 2600);
}

/* ---------------------------------------------------------------- data */

let pollTimer = null;

async function pollJobs() {
  try {
    const r = await fetch('/api/jobs', { cache: 'no-store' });
    const d = await r.json();
    const json = JSON.stringify(d.jobs);
    const changed = json !== state.lastJobsJson;
    state.jobs = d.jobs || [];
    state.activeJobId = d.activeJobId;
    state.queued = d.queued || 0;
    state.lastJobsJson = json;
    if (changed) {
      renderTable();
      renderTicket();
      renderCounts();
      renderBanner();
    }
  } catch {
    /* keep last data */
  }
}

async function checkHealth() {
  try {
    const r = await fetch('/api/health', { cache: 'no-store' });
    const d = await r.json();
    state.health = d;
    const conn = $('conn');
    conn.classList.toggle('is-ok', !!d.maildesk);
    conn.classList.toggle('is-bad', !d.maildesk);
    $('conn-text').textContent = d.maildesk ? 'Maildesk 已连接' : 'Maildesk 未连接';
  } catch {
    $('conn').classList.add('is-bad');
    $('conn-text').textContent = '控制台服务异常';
  }
}

async function loadAccounts(force = false) {
  const btn = $('refresh');
  btn.disabled = true;
  btn.textContent = '读取中…';
  try {
    const r = await fetch(`/api/accounts${force ? '?refresh=1' : ''}`, { cache: 'no-store' });
    if (!r.ok) throw new Error(`HTTP ${r.status}`);
    const d = await r.json();
    state.accounts = d.accounts || [];
    state.fetchedAt = d.fetchedAt || Date.now();
    state.page = 1;
    renderTable();
    renderCounts();
  } catch (e) {
    $('rows').innerHTML = '';
    $('empty').hidden = false;
    $('empty-text').textContent = `无法读取本地邮件服务：${e.message}。请确认 Maildesk 已在 127.0.0.1:7777 运行。`;
  } finally {
    btn.disabled = false;
    btn.textContent = '刷新账号';
  }
}

async function register(email) {
  state.selectedEmail = email;
  renderTable();
  renderTicket();
  try {
    const r = await fetch('/api/register', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ email }),
    });
    const d = await r.json();
    if (!r.ok) throw new Error(d.error || `HTTP ${r.status}`);
    toast(`已加入队列：${email}`);
    await pollJobs();
  } catch (e) {
    toast(`提交失败：${e.message}`);
  }
}

async function cancel(id) {
  try {
    await fetch(`/api/jobs/${encodeURIComponent(id)}/cancel`, { method: 'POST' });
    toast('已请求取消');
    await pollJobs();
  } catch (e) {
    toast(`取消失败：${e.message}`);
  }
}

async function resume(id) {
  try {
    const r = await fetch(`/api/jobs/${encodeURIComponent(id)}/resume`, { method: 'POST' });
    const d = await r.json().catch(() => ({}));
    if (!r.ok) throw new Error(d.error || `HTTP ${r.status}`);
    toast('已继续任务，保留原密码重跑');
    await pollJobs();
  } catch (e) {
    toast(`继续失败：${e.message}`);
  }
}

async function reloadPage(id) {
  try {
    const r = await fetch(`/api/jobs/${encodeURIComponent(id)}/reload-page`, { method: 'POST' });
    const d = await r.json().catch(() => ({}));
    if (!r.ok) throw new Error(d.error || `HTTP ${r.status}`);
    toast('已请求刷新验证页，稍等片刻再点 Turnstile');
  } catch (e) {
    toast(`刷新失败：${e.message}`);
  }
}

/* ---------------------------------------------------------------- gateway */

function fmtNum(n) {
  return Number(n || 0).toLocaleString('zh-CN');
}

function fmtTokens(n) {
  const v = Number(n || 0);
  if (v >= 1e9) return `${(v / 1e9).toFixed(1)}B`;
  if (v >= 1e6) return `${(v / 1e6).toFixed(1)}M`;
  if (v >= 1e3) return `${(v / 1e3).toFixed(1)}k`;
  return String(v);
}

const fmtUsd = (n, d = 2) => `$${Number(n || 0).toFixed(d)}`;

function fmtDay(iso) {
  const t = new Date(iso);
  if (!Number.isFinite(t.getTime())) return '';
  return `${t.getFullYear()}-${String(t.getMonth() + 1).padStart(2, '0')}-${String(t.getDate()).padStart(2, '0')}`;
}

async function loadQuotas(force = false) {
  if (!force && state.quotas && Date.now() - state.quotasAt < 60000) return;
  try {
    const r = await fetch(`/api/gateway/quotas${force ? '?refresh=1' : ''}`, { cache: 'no-store' });
    if (!r.ok) throw new Error(`HTTP ${r.status}`);
    state.quotas = await r.json();
  } catch (e) {
    if (!state.quotas) state.quotas = { reachable: false, accounts: [], totals: {}, error: e.message };
  }
  state.quotasAt = Date.now();
  if (state.view === 'api') renderGateway();
}

async function loadGateway(force = false) {
  if (!force && state.gateway && Date.now() - state.gatewayAt < 1500) return;
  try {
    const r = await fetch('/api/gateway', { cache: 'no-store' });
    if (!r.ok) throw new Error(`HTTP ${r.status}`);
    state.gateway = await r.json();
  } catch (e) {
    state.gateway = { reachable: false, url: 'http://127.0.0.1:8086', error: e.message };
  }
  state.gatewayAt = Date.now();
  renderGateway();
}

function renderGateway() {
  const d = state.gateway || {};
  const url = String(d.url || 'http://127.0.0.1:8086').replace(/\/+$/, '');
  const ok = !!d.reachable;

  const statusEl = $('gw-status');
  statusEl.classList.toggle('is-ok', ok);
  statusEl.classList.toggle('is-bad', !ok);
  $('gw-state').textContent = ok ? '网关在线' : '网关未运行';
  $('gw-url').textContent = `${location.host}/gw/`;
  $('gw-url').title = url;
  $('gw-open').href = '/gw/';

  const note = $('gw-note');
  note.className = 'gw-note';
  if (!ok) {
    note.textContent = d.error ? `连接失败：${d.error}` : '在 santai-2api 运行 main.py --serve 后刷新';
  } else if (d.adminError) {
    note.textContent = d.adminError;
  } else if (d.health?.provider) {
    note.classList.add('is-ok');
    note.textContent = `provider: ${d.health.provider}`;
  } else {
    note.textContent = '';
  }

  const pool = d.pool || d.health?.pool || {};
  const usage = d.usage || {};
  const kpi = usage.kpi || {};
  const quotas = state.quotas || {};
  const qt = quotas.totals || {};
  const quotaById = new Map((quotas.accounts || []).map((q) => [q.id, q]));

  $('gw-pool-total').textContent = pool.total != null ? fmtNum(pool.total) : '—';
  $('gw-pool-avail').textContent = pool.available != null ? fmtNum(pool.available) : '—';
  $('gw-pool-cool').textContent = pool.cooling_down != null ? `${fmtNum(pool.cooling_down)} / ${fmtNum(pool.dead || 0)}` : '—';
  $('gw-quota-remaining').textContent = qt.ok ? fmtUsd(qt.remainingUsd) : '—';
  $('gw-quota-remaining').title = qt.ok ? `总额度 ${fmtUsd(qt.capUsd)} · 已用 ${fmtUsd(qt.spendUsd)} · 获取于 ${quotas.at || '—'}` : '';
  $('gw-req').textContent = kpi.total_requests != null ? fmtNum(kpi.total_requests) : '—';
  $('gw-tokens').textContent = kpi.total_tokens != null ? fmtTokens(kpi.total_tokens) : '—';
  $('gw-cost').textContent = kpi.actual_cost_usd != null ? `$${Number(kpi.actual_cost_usd).toFixed(2)}` : '—';
  $('gw-quota-out').textContent = quotas.reachable && qt.exhausted != null ? `${fmtNum(qt.exhausted)} 个` : '—';
  $('gw-quota-out').title = quotas.reachable ? `${fmtNum(qt.ok)} / ${fmtNum(qt.accounts)} 个账号已获取额度` : '';

  const accounts = Array.isArray(pool.accounts) ? pool.accounts : [];
  $('gw-pool-count').textContent = `${accounts.length} 个`;
  $('gw-empty').hidden = accounts.length > 0;
  $('gw-empty').textContent = ok
    ? '账号池还是空的。登记成功的邮箱会自动写进来，也可以点「同步全部已登记」。'
    : '网关未运行。启动 santai-2api（main.py --serve）后会显示账号池和用量。';

  $('gw-rows').innerHTML = accounts
    .map((a) => {
      const st = a.quota_exhausted
        ? { t: '额度用尽', c: 'is-signal' }
        : a.status === 'active'
          ? { t: '可用', c: 'is-ok' }
          : a.status === 'dead'
            ? { t: '失效', c: 'is-fail' }
            : { t: `冷却 ${a.cooldown_remaining || 0}s`, c: 'is-signal' };
      const proxy = a.proxy ? String(a.proxy).replace(/^https?:\/\//, '') : '直连';
      const q = quotaById.get(a.id);
      let quotaCell = '<span class="gw-quota-none">—</span>';
      if (q && q.ok) {
        const pct = q.capUsd > 0 ? Math.max(0, Math.min(100, Math.round((q.remainingUsd / q.capUsd) * 100))) : 0;
        const tone = pct <= 0 ? 'is-out' : pct <= 15 ? 'is-low' : '';
        quotaCell = `<div class="gw-quota ${tone}" title="剩余 ${fmtUsd(q.remainingUsd)} / 上限 ${fmtUsd(q.capUsd)} · 已用 ${fmtUsd(q.spendUsd)}${q.resetsAt ? ` · ${fmtDay(q.resetsAt)} 重置` : ''}">
          <div class="gw-quota-top"><b class="mono">${fmtUsd(q.remainingUsd)}</b><small>/${fmtUsd(q.capUsd, 0)}</small></div>
          <div class="gw-quota-bar"><i style="width:${pct}%"></i></div>
        </div>`;
      } else if (q && !q.ok) {
        quotaCell = `<span class="gw-quota-none" title="${esc(q.error || '')}">未获取</span>`;
      }
      return `<tr>
        <td class="mono" title="${esc(a.id)}">${esc(a.id)}</td>
        <td><span class="gw-pill ${st.c}">${st.t}</span></td>
        <td>${quotaCell}</td>
        <td class="mono c-gw-count">${fmtNum(a.success)} / ${fmtNum(a.fail)}</td>
        <td class="mono c-gw-proxy" title="${esc(a.proxy || '')}">${esc(proxy)}</td>
        <td>
          <button class="gw-act" type="button" data-gw-action="test" data-id="${esc(a.id)}">测活</button>
          <button class="gw-act" type="button" data-gw-action="refresh" data-id="${esc(a.id)}">换票</button>
        </td>
      </tr>`;
    })
    .join('');

  renderRouting(d, pool);

  const rows = [
    ['成功率', kpi.total_requests ? `${kpi.success_rate_percent}%` : '—'],
    ['平均首字', kpi.avg_ttft_ms ? `${Math.round(kpi.avg_ttft_ms)} ms` : '—'],
    ['缓存命中', kpi.input_tokens ? `${kpi.cache_hit_rate_percent}%` : '—'],
    ['等价费用', kpi.actual_cost_usd != null ? `$${Number(kpi.actual_cost_usd).toFixed(3)}` : '—'],
    ['缓存节省', kpi.cache_saved_usd != null ? `$${Number(kpi.cache_saved_usd).toFixed(3)}` : '—'],
    ['5m RPM / TPM', `${kpi.rpm_last_5m ?? '—'} / ${kpi.tpm_last_5m != null ? fmtTokens(kpi.tpm_last_5m) : '—'}`],
  ];
  $('gw-kpi').innerHTML = rows.map(([k, v]) => `<dt>${k}</dt><dd>${esc(v)}</dd>`).join('');

  $('gw-openai-url').textContent = `${location.origin}/v1`;
  $('gw-anthropic-url').textContent = location.origin;
  $('gw-key').textContent = d.config?.server?.auth_enabled ? '已启用（见网关配置）' : '任意非空，例如 sk-local';
  const models = Array.isArray(d.config?.models) ? d.config.models : [];
  $('gw-models').textContent = models.length
    ? `${models.length} 个 · ${models.slice(0, 4).map((m) => m.id).join('、')}${models.length > 4 ? ' …' : ''}`
    : '—';
  $('gw-file').textContent = d.accountsFile || '—';
}

function renderRouting(d, pool) {
  const rt = d.routing || {};
  const names = { least_inflight: '最少并发', least_used: '最少使用', random: '随机', round_robin: '轮询' };
  const bindings = pool?.sticky_sessions?.active_bindings ?? pool?.sticky_sessions?.size ?? null;
  const chips = [
    ['调度', names[rt.strategy] || rt.strategy || '—'],
    ['会话粘性', rt.sticky ? `开 · ${Math.max(1, Math.round((rt.stickyTtl || 3600) / 60))} 分钟` : '关'],
    ['粘性绑定', bindings != null ? `${bindings} 个` : '—'],
    ['额度轮转', rt.quotaRouting ? `每 ${Math.max(1, Math.round((rt.quotaPollMs || 300000) / 60000))} 分钟` : '关'],
  ];
  const reset = (state.quotas?.accounts || []).find((q) => q.ok && q.resetsAt)?.resetsAt;
  if (reset) chips.push(['额度重置', fmtDay(reset)]);
  $('gw-routing').innerHTML = chips.map(([k, v]) => `<span class="gw-rchip"><em>${esc(k)}</em>${esc(v)}</span>`).join('')
    + '<span class="gw-rnote">同一会话优先落在同一账号；额度用尽的账号冷却到重置时间，不再接新请求。</span>';
}

async function syncGateway(payload) {
  try {
    const r = await fetch('/api/gateway/sync', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(payload),
    });
    const d = await r.json();
    if (!r.ok) throw new Error(d.error || `HTTP ${r.status}`);
    toast(`已同步 ${d.synced} 个账号${d.reloaded ? '，网关已重载' : ''}`);
    await pollJobs();
    if (state.view === 'api') await loadGateway(true);
  } catch (e) {
    toast(`同步失败：${e.message}`);
  }
}

function switchView(view) {
  state.view = view;
  $('mail-view').hidden = view !== 'mail';
  $('api-view').hidden = view !== 'api';
  document.querySelectorAll('.viewtab').forEach((t) => t.classList.toggle('is-active', t.dataset.view === view));
  if (view === 'api') {
    loadGateway();
    loadQuotas();
  }
}

/* ---------------------------------------------------------------- events */

let searchTimer = null;

document.addEventListener('click', (e) => {
  const btn = e.target.closest('button[data-action]');
  if (btn) {
    e.stopPropagation();
    const email = btn.dataset.email;
    if (btn.dataset.action === 'register') register(email);
    else if (btn.dataset.action === 'cancel') cancel(btn.dataset.id);
    else if (btn.dataset.action === 'resume') resume(btn.dataset.id);
    else if (btn.dataset.action === 'select') {
      state.selectedEmail = email;
      renderTable();
      renderTicket();
    }
    return;
  }

  const resumeBtn = e.target.closest('#t-resume');
  if (resumeBtn && resumeBtn.dataset.id) {
    resume(resumeBtn.dataset.id);
    return;
  }

  const reloadBtn = e.target.closest('#t-reload');
  if (reloadBtn && reloadBtn.dataset.id) {
    reloadPage(reloadBtn.dataset.id);
    return;
  }

  const syncBtn = e.target.closest('[data-api-sync]');
  if (syncBtn) {
    if (syncBtn.disabled) return;
    syncBtn.disabled = true;
    syncGateway({ email: syncBtn.dataset.apiSync }).finally(() => { syncBtn.disabled = false; });
    return;
  }

  const gwBtn = e.target.closest('[data-gw-action]');
  if (gwBtn) {
    if (gwBtn.disabled) return;
    const action = gwBtn.dataset.gwAction;
    const id = gwBtn.dataset.id;
    const old = gwBtn.textContent;
    gwBtn.disabled = true;
    gwBtn.textContent = action === 'test' ? '测活中…' : '换票中…';
    fetch('/api/gateway/account-action', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ accountId: id, action }),
    })
      .then(async (r) => {
        const d = await r.json().catch(() => ({}));
        if (!r.ok || d.ok === false) throw new Error(d.error || `HTTP ${r.status}`);
        toast(action === 'test' ? `测活通过 ${d.latency_ms} ms：${d.reply || 'OK'}` : '换票成功');
      })
      .catch((err) => toast(`操作失败：${err.message}`))
      .finally(() => {
        gwBtn.disabled = false;
        gwBtn.textContent = old;
        loadGateway(true);
      });
    return;
  }

  const copyBtn = e.target.closest('[data-copy],[data-copy-target]');
  if (copyBtn) {
    let value = '';
    if (copyBtn.dataset.copyTarget) {
      value = $(copyBtn.dataset.copyTarget)?.textContent?.trim() || '';
    } else {
      const job = currentJob();
      value = copyBtn.dataset.copy === 'password' ? job?.password : job?.code;
    }
    if (!value) return;
    navigator.clipboard?.writeText(value).then(
      () => toast('已复制'),
      () => toast('复制失败，请手动选择')
    );
    return;
  }

  const row = e.target.closest('tr[data-email]');
  if (row) {
    state.selectedEmail = row.dataset.email;
    renderTable();
    renderTicket();
  }
});

$('search').addEventListener('input', (e) => {
  clearTimeout(searchTimer);
  const v = e.target.value;
  searchTimer = setTimeout(() => {
    state.query = v;
    state.page = 1;
    renderTable();
  }, 120);
});

$('tabs').addEventListener('click', (e) => {
  const tab = e.target.closest('.tab');
  if (!tab) return;
  state.filter = tab.dataset.filter;
  state.page = 1;
  document.querySelectorAll('.tab').forEach((t) => t.classList.toggle('is-active', t === tab));
  renderTable();
});

$('prev').addEventListener('click', () => {
  if (state.page > 1) { state.page -= 1; renderTable(); }
});
$('next').addEventListener('click', () => {
  const pages = Math.max(1, Math.ceil(filteredAccounts().length / state.perPage));
  if (state.page < pages) { state.page += 1; renderTable(); }
});

$('refresh').addEventListener('click', () => loadAccounts(true));

$('viewnav').addEventListener('click', (e) => {
  const tab = e.target.closest('.viewtab');
  if (tab) switchView(tab.dataset.view);
});

$('gw-refresh').addEventListener('click', () => {
  loadGateway(true);
  loadQuotas();
});

$('gw-refresh-quota').addEventListener('click', async () => {
  const btn = $('gw-refresh-quota');
  if (btn.disabled) return;
  btn.disabled = true;
  btn.textContent = '读取中…';
  try {
    await loadQuotas(true);
    toast('额度已更新');
  } finally {
    btn.disabled = false;
    btn.textContent = '刷新额度';
  }
});

$('gw-sync-all').addEventListener('click', async () => {
  const btn = $('gw-sync-all');
  if (btn.disabled) return;
  btn.disabled = true;
  btn.textContent = '同步中…';
  try { await syncGateway({ all: true }); }
  finally { btn.disabled = false; btn.textContent = '同步全部已登记'; }
});

/* ---------------------------------------------------------------- boot */

(async function boot() {
  await checkHealth();
  await loadAccounts(false);
  await pollJobs();
  pollTimer = setInterval(pollJobs, 1500);
  setInterval(checkHealth, 15000);
  setInterval(() => { if (state.view === 'api') loadGateway(true); }, 8000);
  setInterval(() => { if (state.view === 'api') loadQuotas(); }, 60000);
})();
