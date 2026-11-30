/* Distributed Job Scheduler UI — vanilla JS, no build step, read-only. */
(function () {
  'use strict';

  const DEFAULT_API = '/ui/api';
  const API_KEY = 'scheduler-ui.apiBaseUrl';
  const STATUS_KEY = 'scheduler-ui.statusUrl';
  const app = document.getElementById('app');

  /* ------------------------------------------------------------------ */
  /* Backend configuration                                              */
  /*                                                                    */
  /* Resolution order (highest priority first):                         */
  /*   1. ?apiBase= / ?statusUrl= query parameters                       */
  /*   2. values saved in the Health & Config form (localStorage)       */
  /*   3. config.js (checked-in defaults, override in the UI)           */
  /*   4. same-origin defaults, used when served by the scheduler       */
  /* ------------------------------------------------------------------ */

  function deployConfig() {
    return window.SCHEDULER_UI_CONFIG || {};
  }

  function queryValue(key) {
    try {
      return new URLSearchParams(location.search).get(key) || '';
    } catch (e) {
      return '';
    }
  }

  function storedValue(key) {
    try {
      return localStorage.getItem(key) || '';
    } catch (e) {
      return '';
    }
  }

  function storeValue(key, value) {
    try {
      if (value) localStorage.setItem(key, value);
      else localStorage.removeItem(key);
    } catch (e) {
      /* Private browsing / blocked storage: fall back to config.js. */
    }
  }

  function cleanBase(raw, fallback) {
    const value = String(raw || '').trim().replace(/\/+$/, '');
    return value || fallback;
  }

  function apiBase() {
    return cleanBase(queryValue('apiBase') || storedValue(API_KEY) ||
      deployConfig().apiBaseUrl, DEFAULT_API);
  }

  function statusUrl() {
    const configured = cleanBase(queryValue('statusUrl') || storedValue(STATUS_KEY) ||
      deployConfig().statusUrl, '');
    return configured || (location.origin + '/status');
  }

  function sendCredentials() {
    return deployConfig().withCredentials === true;
  }

  function apiConfigSource() {
    if (queryValue('apiBase')) return 'URL query parameter (?apiBase=)';
    if (storedValue(API_KEY)) return 'browser (Health & Config form)';
    if (deployConfig().apiBaseUrl) return 'config.js (deploy-time)';
    return 'default: same origin ' + DEFAULT_API;
  }


  let renderSeq = 0;
  let autoTimer = null;
  let lastRouteKey = '';

  /* ------------------------------------------------------------------ */
  /* Formatting helpers                                                  */
  /* ------------------------------------------------------------------ */

  function esc(value) {
    return String(value == null ? '' : value)
      .replace(/&/g, '&amp;')
      .replace(/</g, '&lt;')
      .replace(/>/g, '&gt;')
      .replace(/"/g, '&quot;')
      .replace(/'/g, '&#39;');
  }

  function dash() {
    return '<span class="muted">—</span>';
  }

  function fmtNumber(n) {
    if (n == null || Number.isNaN(Number(n))) return '0';
    return Number(n).toLocaleString();
  }

  function fmtTime(value) {
    if (!value) return dash();
    const d = new Date(value);
    if (isNaN(d.getTime())) return esc(value);
    return '<span title="' + esc(d.toISOString()) + '">' +
      esc(d.toLocaleString(undefined, {
        year: 'numeric', month: 'short', day: '2-digit',
        hour: '2-digit', minute: '2-digit', second: '2-digit'
      })) + '</span>';
  }

  function fmtShortTime(value) {
    if (!value) return dash();
    const d = new Date(value);
    if (isNaN(d.getTime())) return esc(value);
    return esc(d.toLocaleString(undefined, {
      month: 'short', day: '2-digit', hour: '2-digit', minute: '2-digit', second: '2-digit'
    }));
  }

  function relFromSeconds(sec) {
    const s = Math.abs(sec);
    if (s < 60) return Math.round(s) + 's';
    if (s < 3600) return Math.floor(s / 60) + 'm ' + Math.round(s % 60) + 's';
    if (s < 86400) return Math.floor(s / 3600) + 'h ' + Math.floor((s % 3600) / 60) + 'm';
    return Math.floor(s / 86400) + 'd ' + Math.floor((s % 86400) / 3600) + 'h';
  }

  function fmtWhen(value) {
    if (!value) return dash();
    const d = new Date(value);
    if (isNaN(d.getTime())) return esc(value);
    const sec = (Date.now() - d.getTime()) / 1000;
    let text;
    if (sec < 0) text = 'in ' + relFromSeconds(sec);
    else if (sec < 45) text = 'just now';
    else text = relFromSeconds(sec) + ' ago';
    return '<span title="' + esc(d.toISOString()) + '">' + esc(text) + '</span>';
  }

  function fmtUntil(value) {
    if (!value) return dash();
    const d = new Date(value);
    if (isNaN(d.getTime())) return esc(value);
    const sec = (d.getTime() - Date.now()) / 1000;
    if (sec < 0) return '<span class="text-danger">expired ' + esc(relFromSeconds(sec)) + ' ago</span>';
    return '<span class="text-ok">in ' + esc(relFromSeconds(sec)) + '</span>';
  }

  function fmtDurationSeconds(seconds) {
    if (seconds == null) return dash();
    return esc(relFromSeconds(seconds));
  }

  function fmtLatency(ms) {
    if (ms == null) return dash();
    if (ms < 1000) return esc(ms + ' ms');
    return esc((ms / 1000).toFixed(2) + ' s');
  }

  function shortId(id) {
    if (!id) return '';
    const s = String(id);
    if (s.length <= 15) return s;
    return s.slice(0, 8) + '…' + s.slice(-4);
  }

  function prettyJSON(text) {
    if (text == null || text === '') return '';
    const raw = String(text);
    try {
      return JSON.stringify(JSON.parse(raw), null, 2);
    } catch (e) {
      return raw;
    }
  }

  /* ------------------------------------------------------------------ */
  /* Small HTML components                                               */
  /* ------------------------------------------------------------------ */

  const STATUS_TONES = {
    SUCCEEDED: 'green',
    PUBLISHED: 'green',
    ACTIVE: 'green',
    READY: 'green',
    HEALTHY: 'green',
    healthy: 'green',
    PROCESSING: 'blue',
    PENDING: 'amber',
    DEGRADED: 'amber',
    degraded: 'amber',
    DISPATCHED: 'orange',
    EXPIRED: 'red',
    FAILED: 'red',
    DEAD: 'red',
    STRANDED: 'red',
    UNHEALTHY: 'red',
    unhealthy: 'red'
  };

  function badge(status) {
    if (!status) return dash();
    const tone = STATUS_TONES[String(status)] || 'gray';
    return '<span class="badge ' + tone + '">' + esc(status) + '</span>';
  }

  function codeCell(value) {
    if (value == null || value === '') return dash();
    return '<span class="mono">' + esc(value) + '</span>';
  }

  function link(href, text, title) {
    return '<a href="' + esc(href) + '"' +
      (title ? ' title="' + esc(title) + '"' : '') + '>' + text + '</a>';
  }

  function jobLink(id, text) {
    if (!id) return dash();
    return link('#/jobs/' + encodeURIComponent(id), esc(text || shortId(id)), id);
  }

  function workerLink(id, text) {
    if (!id) return dash();
    return link('#/workers/' + encodeURIComponent(id), esc(text || id), id);
  }

  function outboxLink(id, text) {
    if (!id) return dash();
    return link('#/publishing/' + encodeURIComponent(id), esc(text || shortId(id)), id);
  }

  function panel(title, body, meta, options) {
    const opts = options || {};
    return '<section class="panel">' +
      '<div class="panel-head"><h3 class="panel-title">' + esc(title) + '</h3>' +
      (meta ? '<span class="panel-meta">' + meta + '</span>' : '') +
      '</div>' +
      (opts.flush ? '<div class="panel-body flush">' + body + '</div>'
                  : '<div class="panel-body' + (opts.tight ? ' tight' : '') + '">' + body + '</div>') +
      '</section>';
  }

  function statCard(label, value, sub, tone) {
    return '<div class="stat-card ' + esc(tone || '') + '">' +
      '<div class="stat-label">' + esc(label) + '</div>' +
      '<div class="stat-value">' + value + '</div>' +
      (sub ? '<div class="stat-sub">' + sub + '</div>' : '') +
      '</div>';
  }

  function kvGrid(items) {
    return '<div class="kv-grid">' + items.map(function (item) {
      return '<div class="kv"><dt>' + esc(item[0]) + '</dt><dd>' + item[1] + '</dd></div>';
    }).join('') + '</div>';
  }

  function payloadBlock(text, emptyText) {
    const pretty = prettyJSON(text);
    if (!pretty) {
      return '<div class="empty">' + esc(emptyText || 'No payload') + '</div>';
    }
    return '<pre class="code">' + esc(pretty) + '</pre>';
  }

  function errorBlock(text) {
    if (!text) return '';
    return '<pre class="error-text">' + esc(text) + '</pre>';
  }

  function alertBox(kind, title, body, hint, action) {
    return '<div class="alert alert-' + kind + '">' +
      '<div class="alert-title">' + esc(title) + '</div>' +
      (body ? '<div class="alert-body">' + esc(body) + '</div>' : '') +
      (hint ? '<div class="alert-hint">' + esc(hint) + '</div>' : '') +
      (action ? '<div class="alert-actions">' + action + '</div>' : '') +
      '</div>';
  }

  function errorPage(err, titleHint) {
    const message = (err && err.message) ? err.message : String(err);
    const hint = (err && err.hint) ? err.hint : 'Check the scheduler logs, PostgreSQL connectivity, and the browser network tab.';
    return pageHead(titleHint || 'Unable to load scheduler data', 'The UI API returned an error.') +
      alertBox('error', titleHint || 'Failed to load data', message, hint,
        '<button class="btn" type="button" data-action="retry">Retry</button>');
  }

  function pageHead(title, subtitle, right) {
    return '<div class="page-head"><div><h2 class="page-title">' + esc(title) + '</h2>' +
      (subtitle ? '<p class="page-subtitle">' + subtitle + '</p>' : '') +
      '</div>' + (right ? '<div>' + right + '</div>' : '') + '</div>';
  }

  function emptyState(title, detail) {
    return '<div class="empty"><strong>' + esc(title) + '</strong>' + esc(detail || '') + '</div>';
  }

  function options(values, selected, placeholder) {
    let html = '<option value="">' + esc(placeholder) + '</option>';
    (values || []).forEach(function (value) {
      const v = String(value);
      html += '<option value="' + esc(v) + '"' + (v === selected ? ' selected' : '') + '>' + esc(v) + '</option>';
    });
    return html;
  }

  function statusBars(byStatus, total, order) {
    const statuses = order || ['PENDING', 'DISPATCHED', 'PROCESSING', 'SUCCEEDED', 'FAILED'];
    return '<div class="status-bars">' + statuses.map(function (status) {
      const count = (byStatus && byStatus[status]) || 0;
      const pct = total > 0 ? Math.max(count > 0 ? 1.5 : 0, (count / total) * 100) : 0;
      const tone = STATUS_TONES[status] || 'gray';
      return '<div class="status-row">' +
        badge(status) +
        '<div class="bar"><span class="' + tone + '" style="width:' + pct.toFixed(1) + '%"></span></div>' +
        '<span class="count">' + fmtNumber(count) + '</span>' +
        '</div>';
    }).join('') + '</div>';
  }

  function capabilitiesChips(caps) {
    if (!caps || !caps.length) return '<span class="muted">none</span>';
    return caps.map(function (c) {
      return '<span class="chip">' + esc(c) + '</span>';
    }).join('');
  }

  function jobCountChips(counts) {
    const order = ['PENDING', 'DISPATCHED', 'PROCESSING', 'SUCCEEDED', 'FAILED'];
    const html = order.filter(function (s) { return counts && counts[s]; }).map(function (s) {
      return badge(s) + ' <span class="mono">' + fmtNumber(counts[s]) + '</span>';
    }).join(' ');
    return html || '<span class="muted">no jobs</span>';
  }

  function leaseCell(job) {
    if (!job.lease_expiry) return dash();
    if (job.lease_expired) {
      return '<span class="text-danger">expired ' + esc(relFromSeconds((Date.now() - new Date(job.lease_expiry).getTime()) / 1000)) + ' ago</span>';
    }
    return '<span class="text-ok">' + fmtUntil(job.lease_expiry) + '</span>';
  }

  function retriesCell(attempt, max, remaining) {
    let html = '<span class="mono">' + fmtNumber(attempt) + '</span>';
    if (max != null) html += '<span class="muted"> / ' + fmtNumber(max) + '</span>';
    if (remaining != null) {
      html += '<div class="muted" style="font-size:11px">' + fmtNumber(remaining) + ' left</div>';
    }
    return html;
  }

  /* ------------------------------------------------------------------ */
  /* API access                                                          */
  /* ------------------------------------------------------------------ */

  async function api(path, params) {
    let url = apiBase() + path;
    if (params) {
      const usp = new URLSearchParams();
      Object.keys(params).forEach(function (key) {
        const v = params[key];
        if (v !== undefined && v !== null && String(v) !== '') usp.set(key, v);
      });
      const qs = usp.toString();
      if (qs) url += '?' + qs;
    }

    let response;
    try {
      const options = { headers: { Accept: 'application/json' } };
      if (sendCredentials()) options.credentials = 'include';
      response = await fetch(url, options);
    } catch (e) {
      const err = new Error('Network request failed: ' + e.message);
      err.hint = 'Check the backend API base URL on the Health & Config tab. It must be an HTTPS URL reachable from this browser, and the EC2 backend must allow this origin via CORS.';
      throw err;
    }

    let body;
    try {
      body = await response.json();
    } catch (e) {
      throw new Error('The server returned a non-JSON response (HTTP ' + response.status + ').');
    }

    if (!response.ok) {
      const err = new Error(body.error || ('HTTP ' + response.status));
      if (body.hint) err.hint = body.hint;
      throw err;
    }
    return body;
  }

  async function getFacets() {
    return api('/facets');
  }

  /* ------------------------------------------------------------------ */
  /* Route parsing and shell                                             */
  /* ------------------------------------------------------------------ */

  function parseRoute() {
    let raw = (location.hash || '').replace(/^#/, '');
    if (!raw) raw = '/overview';
    if (raw.charAt(0) !== '/') raw = '/' + raw;

    const qIndex = raw.indexOf('?');
    const path = qIndex === -1 ? raw : raw.slice(0, qIndex);
    const params = new URLSearchParams(qIndex === -1 ? '' : raw.slice(qIndex + 1));
    const parts = path.split('/').filter(Boolean);

    let name = parts[0] || 'overview';
    if (['overview', 'jobs', 'workers', 'publishing', 'errors', 'health'].indexOf(name) === -1) {
      name = 'overview';
    }
    return { name: name, parts: parts, params: params };
  }

  function tabForRoute(name) {
    return ['jobs', 'workers', 'publishing', 'errors', 'health'].indexOf(name) === -1 ? 'overview' : name;
  }

  function setActiveTab(name) {
    const active = tabForRoute(name);
    document.querySelectorAll('.tabs a[data-tab]').forEach(function (a) {
      a.classList.toggle('active', a.dataset.tab === active);
    });
  }

  function titleForRoute(route) {
    if (route.name === 'jobs' && route.parts[1]) return 'Job ' + shortId(decodeURIComponent(route.parts[1]));
    if (route.name === 'workers' && route.parts[1]) return 'Worker ' + decodeURIComponent(route.parts[1]);
    if (route.name === 'publishing' && route.parts[1]) return 'Outbox event ' + shortId(decodeURIComponent(route.parts[1]));
    const titles = {
      overview: 'Overview',
      jobs: 'Jobs',
      workers: 'Workers',
      publishing: 'Publishing',
      errors: 'Errors & Alerts',
      health: 'Health & Config'
    };
    return titles[route.name] || 'Overview';
  }

  function setLastUpdated(failed) {
    const el = document.getElementById('last-updated');
    if (!el) return;
    el.textContent = failed ? 'update failed' : 'Updated ' + new Date().toLocaleTimeString();
  }

  async function updateTopHealth() {
    const el = document.getElementById('top-health');
    if (!el) return;
    try {
      const h = await api('/health');
      const dbOk = h.database && h.database.status === 'healthy';
      const sched = h.scheduler || null;
      const schedStatus = sched ? sched.status : 'unreachable';
      const kafkaOk = sched && sched.kafka && sched.kafka.status === 'healthy';

      let cls = 'bad';
      let label = 'Unhealthy';
      if (dbOk && schedStatus === 'healthy' && kafkaOk) {
        cls = 'ok';
        label = 'Healthy';
      } else if (dbOk && schedStatus !== 'unhealthy') {
        cls = 'warn';
        label = schedStatus === 'degraded' ? 'Degraded' : 'Partial';
      } else if (dbOk) {
        cls = 'warn';
        label = 'Degraded';
      }

      const details = [];
      if (h.scheduler_error) details.push(h.scheduler_error);
      if (h.database && h.database.error) details.push('Database: ' + h.database.error);
      if (sched && sched.database && sched.database.error) details.push('Scheduler DB: ' + sched.database.error);
      if (sched && sched.kafka && sched.kafka.error) details.push('Kafka: ' + sched.kafka.error);

      el.className = 'health-pill ' + cls;
      el.textContent = label;
      el.title = details.length ? details.join('\n') : 'Database, scheduler, and Kafka checks are healthy';
    } catch (e) {
      el.className = 'health-pill bad';
      el.textContent = 'Status error';
      el.title = (e && e.message) ? e.message : String(e);
    }
  }

  function syncStatusLink() {
    const link = document.getElementById('status-link');
    if (link) link.href = statusUrl();
  }

  async function renderRoute() {
    const seq = ++renderSeq;
    const route = parseRoute();
    syncStatusLink();
    const key = route.name + '/' + (route.parts[1] || '') + '?' + route.params.toString();

    setActiveTab(route.name);
    document.title = titleForRoute(route) + ' · Job Scheduler';

    if (key !== lastRouteKey) {
      lastRouteKey = key;
      window.scrollTo(0, 0);
    }

    try {
      let html;
      switch (route.name) {
        case 'overview':
          html = await renderOverview();
          break;
        case 'jobs':
          html = route.parts[1]
            ? await renderJobDetail(decodeURIComponent(route.parts[1]))
            : await renderJobsList(route);
          break;
        case 'workers':
          html = route.parts[1]
            ? await renderWorkerDetail(decodeURIComponent(route.parts[1]))
            : await renderWorkersList();
          break;
        case 'publishing':
          html = route.parts[1]
            ? await renderOutboxDetail(decodeURIComponent(route.parts[1]))
            : await renderPublishing(route);
          break;
        case 'errors':
          html = await renderErrors();
          break;
        case 'health':
          html = await renderHealth();
          break;
        default:
          html = pageHead('Not found', 'Unknown UI route.') +
            alertBox('info', 'Unknown page', 'Use the tabs above to navigate.', '', '');
      }

      if (seq !== renderSeq) return;
      app.innerHTML = html;
      setLastUpdated(false);
    } catch (err) {
      if (seq !== renderSeq) return;
      app.innerHTML = errorPage(err, 'Unable to load ' + titleForRoute(route));
      setLastUpdated(true);
    }

    updateTopHealth();
  }

  /* ------------------------------------------------------------------ */
  /* Overview                                                            */
  /* ------------------------------------------------------------------ */

  async function renderOverview() {
    const data = await api('/overview');

    const jobs = data.jobs || {};
    const workers = data.workers || {};
    const outbox = data.outbox || {};
    const leases = data.leases || {};
    const retry = data.retry || {};
    const sched = data.scheduler || null;

    const jb = jobs.by_status || {};
    const wb = workers.by_status || {};
    const ob = outbox.by_status || {};

    const attention =
      (leases.expired_dispatched || 0) +
      (leases.expired_processing || 0) +
      (leases.stale_pending || 0) +
      (outbox.stranded || 0) +
      (outbox.last_errors || 0) +
      (wb.DEAD || 0);

    let html = pageHead('Overview',
      'Live snapshot of jobs, workers, and Kafka publishing. Data comes from PostgreSQL and the scheduler /status endpoint.',
      '<span class="muted">' + fmtTime(data.generated_at) + '</span>');

    if (data.scheduler_error) {
      html += alertBox('warn', 'Scheduler /status is unavailable', data.scheduler_error,
        'Database data below is still loaded directly from PostgreSQL. Start the scheduler to see in-memory worker registry and health details.');
    }
    if (attention > 0) {
      html += alertBox('warn', 'Attention needed',
        attention + ' item(s) need investigation',
        'Expired leases, stale pending jobs, outbox failures, or dead workers were detected.',
        '<a class="btn" href="#/errors">Open Errors &amp; Alerts</a>');
    }

    const activeRegistry = workers.in_memory_active != null
      ? workers.in_memory_active
      : (sched && sched.workers ? sched.workers.active_count : 0);

    html += '<div class="grid stats">' +
      statCard('Jobs', fmtNumber(jobs.total),
        (jb.SUCCEEDED || 0) + ' succeeded · ' + (jb.FAILED || 0) + ' failed · ' + (jb.PROCESSING || 0) + ' processing',
        (jb.FAILED || 0) > 0 ? 'warn' : 'info') +
      statCard('Active workers', fmtNumber(activeRegistry),
        fmtNumber(workers.total) + ' persisted · ' + (wb.DEAD || 0) + ' dead',
        (wb.DEAD || 0) > 0 ? 'warn' : 'ok') +
      statCard('Outbox pending', fmtNumber(ob.PENDING),
        fmtNumber(ob.PUBLISHED) + ' published · ' + fmtNumber(ob.FAILED) + ' failed',
        (ob.PENDING || 0) > 0 ? 'warn' : 'ok') +
      statCard('Attention items', fmtNumber(attention),
        (outbox.stranded || 0) + ' stranded · ' + (outbox.last_errors || 0) + ' publish error(s)',
        attention > 0 ? 'danger' : 'ok') +
      statCard('Retry policy', fmtNumber(retry.max_job_attempts) + '<span class="stat-value small"> attempts</span>',
        (retry.enabled ? 'Retries enabled' : 'Retries disabled') + ' · outbox max ' + fmtNumber(retry.outbox_max_retries),
        'info') +
      '</div>';

    const jobStatusPanel = panel('Job status distribution',
      '<div class="grid two">' +
        '<div>' + statusBars(jb, jobs.total || 0) + '</div>' +
        '<div>' + jobTypeBars(jobs.by_type || []) + '</div>' +
      '</div>',
      fmtNumber(jobs.total) + ' total jobs');

    const infraBody = '<div class="health-list">' +
      healthItem('Scheduler', sched ? badge(sched.status) : badge('unreachable'),
        sched ? 'uptime ' + esc(sched.uptime || '—') : esc(data.scheduler_error || '')) +
      healthItem('Database', sched && sched.database ? badge(sched.database.status) : dash(),
        sched && sched.database ? esc(String(sched.database.latency_ms || 0)) + ' ms' : '') +
      healthItem('Kafka', sched && sched.kafka ? badge(sched.kafka.status) : dash(),
        sched && sched.kafka ? esc(sched.kafka.brokers || '') : '') +
      healthItem('In-memory workers', fmtNumber(activeRegistry),
        'live registry') +
      healthItem('Expired dispatch leases', fmtNumber(leases.expired_dispatched),
        'DISPATCHED but not claimed') +
      healthItem('Expired processing leases', fmtNumber(leases.expired_processing),
        'worker lease lost') +
      healthItem('Stale PENDING jobs', fmtNumber(leases.stale_pending),
        'older than 2 minutes') +
      '</div>';

    const publishBody = '<div class="health-list">' +
      healthItem('PENDING', fmtNumber(ob.PENDING), 'awaiting Kafka publish') +
      healthItem('PUBLISHED', fmtNumber(ob.PUBLISHED), 'published successfully') +
      healthItem('FAILED', fmtNumber(ob.FAILED), (outbox.stranded || 0) + ' stranded after max retries') +
      healthItem('Last publish errors', fmtNumber(outbox.last_errors), 'outbox rows with last_error') +
      '</div>';

    html += jobStatusPanel;

    html += '<div class="grid two">' +
      panel('Scheduler & infrastructure', infraBody, '') +
      panel('Kafka publishing queue', publishBody, '') +
      '</div>';

    html += panel('Recent jobs', recentJobsTable(jobs.recent || []), 'latest 8', { flush: true });

    return html;
  }

  function healthItem(label, valueHtml, sub) {
    return '<div class="health-item"><span class="label">' + esc(label) + '</span>' +
      '<span class="value">' + valueHtml +
      (sub ? '<div class="muted" style="font-size:11px">' + sub + '</div>' : '') +
      '</span></div>';
  }

  function jobTypeBars(types) {
    if (!types.length) return emptyState('No jobs yet', 'Job types appear here after submissions.');
    const max = types.reduce(function (m, t) { return Math.max(m, t.count); }, 1);
    return '<div class="status-bars">' + types.map(function (t) {
      const pct = Math.max(2, (t.count / max) * 100);
      return '<div class="status-row" style="grid-template-columns:minmax(80px,120px) minmax(60px,1fr) 42px">' +
        '<span class="mono" title="' + esc(t.job_type) + '">' + esc(t.job_type) + '</span>' +
        '<div class="bar"><span class="blue" style="width:' + pct.toFixed(1) + '%"></span></div>' +
        '<span class="count">' + fmtNumber(t.count) + '</span>' +
        '</div>';
    }).join('') + '</div>';
  }

  function recentJobsTable(jobs) {
    if (!jobs.length) return emptyState('No jobs found', 'Submit a job to see it here.');
    return '<div class="table-wrap"><table class="data"><thead><tr>' +
      '<th>Status</th><th>Job ID</th><th>Type</th><th>Worker</th><th>Attempt</th><th>Updated</th>' +
      '</tr></thead><tbody>' + jobs.map(function (j) {
        return '<tr class="clickable" data-href="#/jobs/' + encodeURIComponent(j.job_id) + '">' +
          '<td>' + badge(j.status) + '</td>' +
          '<td>' + jobLink(j.job_id) + '</td>' +
          '<td>' + esc(j.job_type) + '</td>' +
          '<td>' + (j.worker_id ? workerLink(j.worker_id) : dash()) + '</td>' +
          '<td>' + retriesCell(j.attempt, j.max_attempts, j.retries_remaining) + '</td>' +
          '<td class="nowrap">' + fmtWhen(j.updated_at) + '</td>' +
          '</tr>';
      }).join('') + '</tbody></table></div>';
  }

  /* ------------------------------------------------------------------ */
  /* Jobs list                                                           */
  /* ------------------------------------------------------------------ */

  async function renderJobsList(route) {
    const params = route.params;
    const page = Math.max(1, parseInt(params.get('page') || '1', 10) || 1);
    const pageSize = params.get('page_size') || '25';

    const query = {
      status: params.get('status') || '',
      job_type: params.get('job_type') || '',
      worker: params.get('worker') || '',
      q: params.get('q') || '',
      sort: params.get('sort') || 'updated_at',
      dir: params.get('dir') || 'desc',
      page: page,
      page_size: pageSize
    };

    const results = await Promise.all([getFacets(), api('/jobs', query)]);
    const facets = results[0];
    const data = results[1];

    let html = pageHead('Jobs',
      'Browse job state, attempts, retry budget, workers, and leases.',
      '<span class="muted">' + fmtNumber(data.total) + ' matching jobs</span>');

    html += '<section class="panel"><div class="panel-head"><h3 class="panel-title">Filters</h3></div>' +
      '<div class="panel-body">' +
      '<form class="filters" data-filter="jobs" autocomplete="off">' +
        '<div class="field"><label for="f-status">Status</label><select id="f-status" name="status" class="auto-submit">' +
          options(facets.job_statuses || [], query.status, 'All statuses') + '</select></div>' +
        '<div class="field"><label for="f-type">Job type</label><select id="f-type" name="job_type" class="auto-submit">' +
          options(facets.job_types || [], query.job_type, 'All types') + '</select></div>' +
        '<div class="field"><label for="f-worker">Worker</label><select id="f-worker" name="worker" class="auto-submit">' +
          options(facets.workers || [], query.worker, 'All workers') + '</select></div>' +
        '<div class="field wide"><label for="f-q">Search</label>' +
          '<input id="f-q" type="search" name="q" value="' + esc(query.q) + '" placeholder="Job ID, type, or payload text">' +
        '</div>' +
        '<div class="field"><label for="f-sort">Sort</label><select id="f-sort" name="sort" class="auto-submit">' +
          '<option value="updated_at"' + (query.sort === 'updated_at' ? ' selected' : '') + '>Updated</option>' +
          '<option value="created_at"' + (query.sort === 'created_at' ? ' selected' : '') + '>Created</option>' +
          '<option value="attempt"' + (query.sort === 'attempt' ? ' selected' : '') + '>Attempt</option>' +
          '<option value="status"' + (query.sort === 'status' ? ' selected' : '') + '>Status</option>' +
          '<option value="job_type"' + (query.sort === 'job_type' ? ' selected' : '') + '>Job type</option>' +
          '</select></div>' +
        '<div class="field"><label for="f-dir">Order</label><select id="f-dir" name="dir" class="auto-submit">' +
          '<option value="desc"' + (query.dir === 'desc' ? ' selected' : '') + '>Newest first</option>' +
          '<option value="asc"' + (query.dir === 'asc' ? ' selected' : '') + '>Oldest first</option>' +
          '</select></div>' +
        '<div class="field"><label for="f-size">Page size</label><select id="f-size" name="page_size" class="auto-submit">' +
          ['25', '50', '100'].map(function (s) {
            return '<option value="' + s + '"' + (String(pageSize) === s ? ' selected' : '') + '>' + s + '</option>';
          }).join('') + '</select></div>' +
        '<div class="filter-actions">' +
          '<button class="btn btn-primary" type="submit">Apply</button>' +
          '<button class="btn" type="button" data-action="clear-filters" data-target="jobs">Clear</button>' +
        '</div>' +
      '</form></div></section>';

    let tableBody;
    if (!data.items || !data.items.length) {
      tableBody = emptyState('No jobs match these filters', 'Try clearing filters or submit a new job.');
    } else {
      tableBody = '<div class="table-wrap"><table class="data"><thead><tr>' +
        '<th>Status</th><th>Job ID</th><th>Type</th><th>Worker</th><th>Attempts</th><th>Lease</th><th>Created</th><th>Updated</th>' +
        '</tr></thead><tbody>' + data.items.map(function (j) {
          return '<tr class="clickable" data-href="#/jobs/' + encodeURIComponent(j.job_id) + '">' +
            '<td>' + badge(j.status) + '</td>' +
            '<td>' + jobLink(j.job_id) + '</td>' +
            '<td>' + esc(j.job_type) + '</td>' +
            '<td>' + (j.worker_id ? workerLink(j.worker_id) : dash()) + '</td>' +
            '<td>' + retriesCell(j.attempt, j.max_attempts, j.retries_remaining) + '</td>' +
            '<td class="nowrap">' + leaseCell(j) + '</td>' +
            '<td class="nowrap">' + fmtWhen(j.created_at) + '</td>' +
            '<td class="nowrap">' + fmtWhen(j.updated_at) + '</td>' +
            '</tr>';
        }).join('') + '</tbody></table></div>';
    }

    html += panel('Jobs', tableBody, fmtNumber(data.total) + ' results', { flush: true });
    html += pagination('jobs', params, data.page, data.page_size, data.total);

    return html;
  }

  function pagination(basePath, params, page, pageSize, total) {
    const pages = Math.max(1, Math.ceil(total / pageSize));
    const start = total === 0 ? 0 : (page - 1) * pageSize + 1;
    const end = Math.min(page * pageSize, total);

    function hrefFor(target) {
      const p = new URLSearchParams(params.toString());
      p.set('page', String(target));
      if (p.get('page') === '1') p.delete('page');
      const qs = p.toString();
      return '#/' + basePath + (qs ? '?' + qs : '');
    }

    return '<div class="pagination">' +
      '<span class="pagination-info">Showing ' + fmtNumber(start) + '–' + fmtNumber(end) +
        ' of ' + fmtNumber(total) + ' · page ' + fmtNumber(page) + ' of ' + fmtNumber(pages) + '</span>' +
      '<span class="page-links">' +
        '<a class="btn btn-small" href="' + esc(hrefFor(1)) + '"' + (page <= 1 ? ' aria-disabled="true"' : '') + '>First</a>' +
        '<a class="btn btn-small" href="' + esc(hrefFor(Math.max(1, page - 1))) + '"' + (page <= 1 ? ' aria-disabled="true"' : '') + '>Prev</a>' +
        '<a class="btn btn-small" href="' + esc(hrefFor(Math.min(pages, page + 1))) + '"' + (page >= pages ? ' aria-disabled="true"' : '') + '>Next</a>' +
        '<a class="btn btn-small" href="' + esc(hrefFor(pages)) + '"' + (page >= pages ? ' aria-disabled="true"' : '') + '>Last</a>' +
      '</span></div>';
  }

  /* ------------------------------------------------------------------ */
  /* Job detail                                                          */
  /* ------------------------------------------------------------------ */

  async function renderJobDetail(jobID) {
    const data = await api('/jobs/' + encodeURIComponent(jobID));
    const j = data.job;
    const outbox = data.outbox || [];

    let html = '<div class="breadcrumbs">' + link('#/jobs', 'Jobs') +
      '<span class="sep">/</span><span class="mono">' + esc(j.job_id) + '</span></div>';

    html += pageHead('Job ' + shortId(j.job_id),
      '<span class="mono">' + esc(j.job_id) + '</span>',
      badge(j.status));

    if (data.notes && data.notes.length) {
      html += data.notes.map(function (note) {
        return alertBox('warn', 'Note', note, '', '');
      }).join('');
    }

    if (j.lease_expired) {
      html += alertBox('error', 'Lease expired',
        'This job status is ' + j.status + ' but its lease expired at ' + (j.lease_expiry || 'unknown') + '.',
        'Lease recovery should retry or fail the job depending on the configured max attempts.',
        '<a class="btn" href="#/errors">View lease issues</a>');
    }

    const info = kvGrid([
      ['Job ID', codeCell(j.job_id)],
      ['Job type', esc(j.job_type)],
      ['Status', badge(j.status)],
      ['Attempt', retriesCell(j.attempt, j.max_attempts, j.retries_remaining)],
      ['Worker', j.worker_id ? workerLink(j.worker_id) : dash()],
      ['Assigned worker', j.assigned_worker ? workerLink(j.assigned_worker) : dash()],
      ['Attempt started', fmtTime(j.attempt_started_at)],
      ['Lease expiry', j.lease_expiry ? fmtTime(j.lease_expiry) + ' <span class="muted">(' + fmtUntil(j.lease_expiry) + ')</span>' : dash()],
      ['Created', fmtTime(j.created_at)],
      ['Updated', fmtTime(j.updated_at)]
    ]);

    html += panel('Job information', info);

    const publishEvents = outbox.length
      ? outbox.map(outboxEventCard).join('')
      : emptyState('No outbox events', 'No Kafka publish events are associated with this job.');

    const workerBody = data.worker
      ? kvGrid([
          ['Worker ID', workerLink(data.worker.worker_id)],
          ['Hostname', esc(data.worker.hostname)],
          ['Status', badge(data.worker.status) + (data.worker.live ? ' <span class="badge green">LIVE</span>' : '')],
          ['Concurrency', esc(String(data.worker.current_concurrency || 0)) + ' / ' + esc(String(data.worker.concurrency || 0))],
          ['Capabilities', capabilitiesChips(data.worker.capabilities)]
        ])
      : emptyState('Worker not found', 'The worker record may have been removed.');

    html += '<div class="grid two">' +
      panel('Worker', workerBody) +
      panel('Retry & lease summary',
        '<div class="health-list">' +
          healthItem('Attempt', esc(String(j.attempt)), '') +
          healthItem('Max attempts', esc(String(j.max_attempts)), '') +
          healthItem('Retries remaining', esc(String(j.retries_remaining)), '') +
          healthItem('Lease state', j.lease_expired ? badge('EXPIRED') : (j.lease_expiry ? badge('ACTIVE') : dash()), '') +
        '</div>') +
      '</div>';

    html += panel('Outbox / Kafka publish status', publishEvents,
      fmtNumber(outbox.length) + ' event(s)');

    html += panel('Job payload', payloadBlock(j.payload, 'This job has no payload.'), '', { flush: true });

    return html;
  }

  function outboxEventCard(event) {
    return '<div style="border:1px solid var(--border);margin-bottom:10px">' +
      '<div class="panel-head" style="background:#f7f9fb">' +
        '<div>' + badge(event.status) + ' ' +
          '<span class="mono">' + outboxLink(event.id, event.id) + '</span>' +
        '</div>' +
        '<span class="panel-meta">topic: <span class="mono">' + esc(event.topic) + '</span></span>' +
      '</div>' +
      kvGrid([
        ['Event ID', codeCell(event.id)],
        ['Job ID', jobLink(event.aggregate_id)],
        ['Retries', esc(String(event.retry_count)) + ' / ' + esc(String(event.max_retries)) + (event.is_stranded ? ' ' + badge('STRANDED') : '')],
        ['Created', fmtTime(event.created_at)],
        ['Published', event.published_at ? fmtTime(event.published_at) : dash()],
        ['Publish latency', fmtLatency(event.publish_latency_ms)],
        ['Next retry', event.next_retry_at ? fmtTime(event.next_retry_at) + ' <span class="muted">(' + fmtUntil(event.next_retry_at) + ')</span>' : dash()],
        ['Related job status', event.related_job_status ? badge(event.related_job_status) : dash()]
      ]) +
      (event.last_error ? '<div class="panel-body" style="border-top:1px solid var(--border)">' +
        '<div class="muted" style="font-size:11px;font-weight:700;text-transform:uppercase;letter-spacing:.5px;margin-bottom:5px">Last publish error</div>' +
        errorBlock(event.last_error) + '</div>' : '') +
      (event.payload ? '<div class="panel-body" style="border-top:1px solid var(--border)">' +
        '<div class="muted" style="font-size:11px;font-weight:700;text-transform:uppercase;letter-spacing:.5px;margin-bottom:5px">Published message payload</div>' +
        payloadBlock(event.payload) + '</div>' : '') +
      '</div>';
  }

  /* ------------------------------------------------------------------ */
  /* Workers list                                                        */
  /* ------------------------------------------------------------------ */

  async function renderWorkersList() {
    const data = await api('/workers');
    const workers = data.items || [];

    let html = pageHead('Workers',
      'Persisted worker registrations merged with the scheduler in-memory registry.',
      '<span class="muted">' + fmtNumber(data.registry_active_count || 0) + ' live / ' + fmtNumber(data.total) + ' persisted</span>');

    if (!data.registry_live) {
      html += alertBox('warn', 'In-memory registry unavailable',
        data.registry_error || 'The scheduler registry could not be read.',
        'Persisted worker rows are still shown, but live status and active job IDs may be missing.');
    }

    const body = workers.length
      ? '<div class="table-wrap"><table class="data"><thead><tr>' +
          '<th>Live</th><th>Worker ID</th><th>Hostname</th><th>Status</th><th>Concurrency</th><th>Capabilities</th><th>Jobs</th><th>Last seen</th><th>Updated</th>' +
        '</tr></thead><tbody>' + workers.map(function (w) {
          return '<tr class="clickable" data-href="#/workers/' + encodeURIComponent(w.worker_id) + '">' +
            '<td class="nowrap"><span class="dot ' + (w.live ? 'live' : '') + '" title="' +
              (w.live ? 'Present in in-memory registry' : 'Not in in-memory registry') + '"></span>' +
              (w.live ? '<span class="text-ok">live</span>' : '<span class="muted">offline</span>') + '</td>' +
            '<td>' + workerLink(w.worker_id) + '</td>' +
            '<td>' + esc(w.hostname) + '</td>' +
            '<td>' + badge(w.status) + '</td>' +
            '<td class="nowrap">' + esc(String(w.current_concurrency || 0)) + ' / ' + esc(String(w.concurrency || 0)) + '</td>' +
            '<td>' + capabilitiesChips(w.capabilities) + '</td>' +
            '<td>' + jobCountChips(w.job_counts || {}) + '</td>' +
            '<td class="nowrap">' + (w.last_seen ? fmtWhen(w.last_seen) : dash()) + '</td>' +
            '<td class="nowrap">' + fmtWhen(w.updated_at) + '</td>' +
            '</tr>';
        }).join('') + '</tbody></table></div>'
      : emptyState('No workers registered', 'Start a worker to register it with the scheduler.');

    html += panel('Workers', body, fmtNumber(workers.length) + ' workers', { flush: true });
    return html;
  }

  /* ------------------------------------------------------------------ */
  /* Worker detail                                                       */
  /* ------------------------------------------------------------------ */

  async function renderWorkerDetail(workerID) {
    const data = await api('/workers/' + encodeURIComponent(workerID));
    const w = data.worker;

    let html = '<div class="breadcrumbs">' + link('#/workers', 'Workers') +
      '<span class="sep">/</span><span class="mono">' + esc(w.worker_id) + '</span></div>';

    html += pageHead('Worker ' + w.worker_id,
      esc(w.hostname) + ' · ' + (w.live ? '<span class="text-ok">in memory registry</span>' : '<span class="muted">not in memory registry</span>'),
      badge(w.status) + (w.live ? ' <span class="badge green">LIVE</span>' : ''));

    if (!data.registry_live) {
      html += alertBox('warn', 'In-memory registry unavailable',
        data.registry_error || 'Live worker telemetry is unavailable.',
        'Persisted worker data is still shown.');
    }

    html += panel('Worker information', kvGrid([
      ['Worker ID', codeCell(w.worker_id)],
      ['Hostname', esc(w.hostname)],
      ['Version', w.version ? esc(w.version) : dash()],
      ['DB status', badge(w.status)],
      ['Registry status', w.registry_status ? badge(w.registry_status) : dash()],
      ['Concurrency', esc(String(w.current_concurrency || 0)) + ' active / ' + esc(String(w.concurrency || 0)) + ' max'],
      ['Registered', fmtTime(w.registered_at)],
      ['Updated', fmtTime(w.updated_at)],
      ['Last seen', w.last_seen ? fmtTime(w.last_seen) + ' <span class="muted">(' + fmtWhen(w.last_seen) + ')</span>' : dash()],
      ['Capabilities', capabilitiesChips(w.capabilities)]
    ]));

    html += '<div class="grid two">' +
      panel('Job counts', jobCountChips(w.job_counts || {}) + '<div style="margin-top:10px">' +
        '<a class="btn btn-small" href="#/jobs?worker=' + encodeURIComponent(w.worker_id) + '">View all jobs for this worker</a></div>') +
      panel('Active job IDs',
        w.active_job_ids && w.active_job_ids.length
          ? '<ul class="inline-list">' + w.active_job_ids.map(function (id) {
              return '<li>' + jobLink(id) + '</li>';
            }).join('') + '</ul>'
          : emptyState('No active jobs', 'The in-memory registry reports no jobs currently held by this worker.')) +
      '</div>';

    html += panel('Recent jobs', recentJobsTable(w.recent_jobs || []),
      fmtNumber((w.recent_jobs || []).length) + ' shown', { flush: true });

    html += panel('Worker metadata', payloadBlock(w.metadata, 'No metadata stored for this worker.'), '', { flush: true });

    return html;
  }

  /* ------------------------------------------------------------------ */
  /* Publishing / outbox                                                 */
  /* ------------------------------------------------------------------ */

  async function renderPublishing(route) {
    const params = route.params;
    const page = Math.max(1, parseInt(params.get('page') || '1', 10) || 1);
    const pageSize = params.get('page_size') || '25';

    const query = {
      status: params.get('status') || '',
      topic: params.get('topic') || '',
      q: params.get('q') || '',
      page: page,
      page_size: pageSize
    };

    const results = await Promise.all([getFacets(), api('/outbox', query)]);
    const facets = results[0];
    const data = results[1];

    let html = pageHead('Publishing',
      'The transactional outbox records every Kafka publish attempt for job assignments.',
      '<span class="muted">' + fmtNumber(data.total) + ' matching events</span>');

    html += alertBox('info', 'What am I looking at?',
      'When a job is dispatched or retried, the scheduler writes an outbox row and a background publisher sends it to Kafka. PENDING means not yet published, FAILED means the last publish attempt failed and may be retried, and STRANDED means retries were exhausted.',
      '', '');

    html += '<section class="panel"><div class="panel-head"><h3 class="panel-title">Filters</h3></div>' +
      '<div class="panel-body"><form class="filters" data-filter="publishing" autocomplete="off">' +
        '<div class="field"><label for="p-status">Publish status</label><select id="p-status" name="status" class="auto-submit">' +
          options(facets.outbox_statuses || [], query.status, 'All statuses') + '</select></div>' +
        '<div class="field"><label for="p-topic">Topic</label><select id="p-topic" name="topic" class="auto-submit">' +
          options(facets.outbox_topics || [], query.topic, 'All topics') + '</select></div>' +
        '<div class="field wide"><label for="p-q">Search</label>' +
          '<input id="p-q" type="search" name="q" value="' + esc(query.q) + '" placeholder="Job ID, event ID, or error text">' +
        '</div>' +
        '<div class="field"><label for="p-size">Page size</label><select id="p-size" name="page_size" class="auto-submit">' +
          ['25', '50', '100'].map(function (s) {
            return '<option value="' + s + '"' + (String(pageSize) === s ? ' selected' : '') + '>' + s + '</option>';
          }).join('') + '</select></div>' +
        '<div class="filter-actions">' +
          '<button class="btn btn-primary" type="submit">Apply</button>' +
          '<button class="btn" type="button" data-action="clear-filters" data-target="publishing">Clear</button>' +
        '</div>' +
      '</form></div></section>';

    const body = data.items && data.items.length
      ? '<div class="table-wrap"><table class="data"><thead><tr>' +
          '<th>Status</th><th>Event ID</th><th>Job ID</th><th>Topic</th><th>Retries</th><th>Last error</th><th>Created</th><th>Published</th>' +
        '</tr></thead><tbody>' + data.items.map(function (e) {
          const errorText = e.last_error
            ? '<span class="text-danger truncate" title="' + esc(e.last_error) + '">' + esc(e.last_error) + '</span>'
            : '<span class="muted">none</span>';
          return '<tr class="clickable" data-href="#/publishing/' + encodeURIComponent(e.id) + '">' +
            '<td>' + badge(e.status) + (e.is_stranded ? ' <span class="badge red">STRANDED</span>' : '') + '</td>' +
            '<td>' + outboxLink(e.id) + '</td>' +
            '<td>' + jobLink(e.aggregate_id) + '</td>' +
            '<td class="mono">' + esc(e.topic) + '</td>' +
            '<td>' + retriesCell(e.retry_count, e.max_retries, null) + '</td>' +
            '<td>' + errorText + '</td>' +
            '<td class="nowrap">' + fmtWhen(e.created_at) + '</td>' +
            '<td class="nowrap">' + (e.published_at ? fmtWhen(e.published_at) + '<div class="muted" style="font-size:11px">' + fmtLatency(e.publish_latency_ms) + '</div>' : dash()) + '</td>' +
            '</tr>';
        }).join('') + '</tbody></table></div>'
      : emptyState('No outbox events match these filters', 'Try clearing filters or dispatch a job.');

    html += panel('Outbox events', body, fmtNumber(data.total) + ' results', { flush: true });
    html += pagination('publishing', params, data.page, data.page_size, data.total);

    return html;
  }

  async function renderOutboxDetail(eventID) {
    const data = await api('/outbox/' + encodeURIComponent(eventID));
    const e = data.event;

    let html = '<div class="breadcrumbs">' + link('#/publishing', 'Publishing') +
      '<span class="sep">/</span><span class="mono">' + esc(e.id) + '</span></div>';

    html += pageHead('Outbox event ' + shortId(e.id),
      '<span class="mono">' + esc(e.id) + '</span>',
      badge(e.status) + (e.is_stranded ? ' <span class="badge red">STRANDED</span>' : ''));

    if (e.last_error) {
      html += alertBox('error', 'Publish error', e.last_error,
        'The scheduler will retry this event until retry_count reaches max_retries (' + e.max_retries + ').');
    }
    if (e.is_stranded) {
      html += alertBox('warn', 'Event is stranded',
        'This event exceeded the maximum outbox retries and will not be retried automatically.',
        'Investigate Kafka connectivity and the scheduler outbox publisher logs. Manual republish is not implemented in this UI.');
    }

    html += panel('Event information', kvGrid([
      ['Event ID', codeCell(e.id)],
      ['Aggregate type', esc(e.aggregate_type)],
      ['Aggregate ID', jobLink(e.aggregate_id)],
      ['Topic', codeCell(e.topic)],
      ['Status', badge(e.status)],
      ['Retries', esc(String(e.retry_count)) + ' / ' + esc(String(e.max_retries))],
      ['Created', fmtTime(e.created_at)],
      ['Published', e.published_at ? fmtTime(e.published_at) : dash()],
      ['Publish latency', fmtLatency(e.publish_latency_ms)],
      ['Next retry', e.next_retry_at ? fmtTime(e.next_retry_at) + ' <span class="muted">(' + fmtUntil(e.next_retry_at) + ')</span>' : dash()],
      ['Related job status', e.related_job_status ? badge(e.related_job_status) : dash()]
    ]));

    html += panel('Last publish error',
      e.last_error ? errorBlock(e.last_error) : emptyState('No publish error', 'This event has no recorded error.'),
      '', { flush: false });

    html += panel('Published message payload',
      payloadBlock(e.payload, 'No payload stored for this event.'), '', { flush: true });

    return html;
  }

  /* ------------------------------------------------------------------ */
  /* Errors & alerts                                                     */
  /* ------------------------------------------------------------------ */

  async function renderErrors() {
    const data = await api('/errors', { limit: 100 });

    const pubErrors = data.publication_errors || [];
    const leases = data.expired_leases || [];
    const failedJobs = data.failed_jobs || [];
    const deadWorkers = data.dead_workers || [];
    const stalePending = data.stale_pending || [];
    const missingLeases = data.missing_leases || [];
    const sched = data.scheduler || null;

    const issues = [];
    if (data.scheduler_error) {
      issues.push(alertBox('error', 'Scheduler /status unreachable', data.scheduler_error,
        'Health and in-memory registry views may be incomplete.', ''));
    }
    if (sched && sched.database && sched.database.error) {
      issues.push(alertBox('error', 'Scheduler database health error', sched.database.error, '', ''));
    }
    if (sched && sched.kafka && sched.kafka.error) {
      issues.push(alertBox('error', 'Kafka health error', sched.kafka.error,
        'Job assignment publishing and result consumption may be delayed.', ''));
    }

    let html = pageHead('Errors & Alerts',
      'Operational problems visible from the scheduler database and /status endpoint.',
      '<span class="muted">' + fmtTime(data.generated_at) + '</span>');

    html += issues.join('');

    const totalIssues = (data.publication_error_count || 0) + leases.length + failedJobs.length +
      deadWorkers.length + stalePending.length + missingLeases.length;

    html += '<div class="grid stats">' +
      statCard('Publish errors', fmtNumber(data.publication_error_count),
        fmtNumber(data.stranded_count) + ' stranded after max retries',
        (data.publication_error_count || 0) > 0 ? 'danger' : 'ok') +
      statCard('Expired leases', fmtNumber(leases.length),
        'DISPATCHED / PROCESSING lease expired',
        leases.length > 0 ? 'danger' : 'ok') +
      statCard('Failed jobs', fmtNumber(failedJobs.length),
        'terminal FAILED status',
        failedJobs.length > 0 ? 'warn' : 'ok') +
      statCard('Dead workers', fmtNumber(deadWorkers.length),
        'status DEAD in PostgreSQL',
        deadWorkers.length > 0 ? 'warn' : 'ok') +
      statCard('Stale pending', fmtNumber(stalePending.length),
        'PENDING for more than 2 minutes',
        stalePending.length > 0 ? 'danger' : 'ok') +
      statCard('Missing leases', fmtNumber(missingLeases.length),
        'DISPATCHED / PROCESSING without a lease',
        missingLeases.length > 0 ? 'danger' : 'ok') +
      '</div>';

    if (totalIssues === 0 && issues.length === 0) {
      html += alertBox('ok', 'No issues detected',
        'No publish errors, expired leases, failed jobs, dead workers, or stale pending jobs were found in the current window.',
        '', '');
    }

    // Publication errors
    html += panel('Outbox publish errors',
      pubErrors.length ? '<div class="table-wrap"><table class="data"><thead><tr>' +
        '<th>Status</th><th>Event</th><th>Job</th><th>Retries</th><th>Last error</th><th>Next retry</th>' +
        '</tr></thead><tbody>' + pubErrors.map(function (e) {
          return '<tr class="clickable" data-href="#/publishing/' + encodeURIComponent(e.id) + '">' +
            '<td>' + badge(e.status) + (e.is_stranded ? ' ' + badge('STRANDED') : '') + '</td>' +
            '<td>' + outboxLink(e.id) + '</td>' +
            '<td>' + jobLink(e.aggregate_id) + '</td>' +
            '<td>' + esc(String(e.retry_count)) + ' / ' + esc(String(e.max_retries)) + '</td>' +
            '<td><span class="text-danger truncate" title="' + esc(e.last_error || '') + '">' + esc(e.last_error || '') + '</span></td>' +
            '<td class="nowrap">' + (e.next_retry_at ? fmtWhen(e.next_retry_at) : dash()) + '</td>' +
            '</tr>';
        }).join('') + '</tbody></table></div>'
        : emptyState('No publish errors', 'Every outbox event is either pending or published.'),
      fmtNumber(pubErrors.length) + ' shown', { flush: true });

    // Expired leases
    html += panel('Expired job leases',
      leases.length ? '<div class="table-wrap"><table class="data"><thead><tr>' +
        '<th>Job</th><th>Type</th><th>Status</th><th>Worker</th><th>Attempt</th><th>Expired</th>' +
        '</tr></thead><tbody>' + leases.map(function (l) {
          return '<tr class="clickable" data-href="#/jobs/' + encodeURIComponent(l.job_id) + '">' +
            '<td>' + jobLink(l.job_id) + '</td>' +
            '<td>' + esc(l.job_type) + '</td>' +
            '<td>' + badge(l.status) + '</td>' +
            '<td>' + (l.assigned_worker ? workerLink(l.assigned_worker) : dash()) + '</td>' +
            '<td>' + esc(String(l.attempt)) + '</td>' +
            '<td class="nowrap"><span class="text-danger">' + fmtDurationSeconds(l.overdue_seconds) + ' ago</span></td>' +
            '</tr>';
        }).join('') + '</tbody></table></div>'
        : emptyState('No expired leases', 'No DISPATCHED or PROCESSING job has an expired lease.'),
      fmtNumber(leases.length) + ' shown', { flush: true });

    // Failed jobs
    html += panel('Terminal FAILED jobs',
      failedJobs.length ? '<div class="table-wrap"><table class="data"><thead><tr>' +
        '<th>Job</th><th>Type</th><th>Worker</th><th>Attempts</th><th>Last update</th>' +
        '</tr></thead><tbody>' + failedJobs.map(function (j) {
          return '<tr class="clickable" data-href="#/jobs/' + encodeURIComponent(j.job_id) + '">' +
            '<td>' + jobLink(j.job_id) + '</td>' +
            '<td>' + esc(j.job_type) + '</td>' +
            '<td>' + (j.worker_id ? workerLink(j.worker_id) : dash()) + '</td>' +
            '<td>' + retriesCell(j.attempt, j.max_attempts, j.retries_remaining) + '</td>' +
            '<td class="nowrap">' + fmtWhen(j.updated_at) + '</td>' +
            '</tr>';
        }).join('') + '</tbody></table></div>'
        : emptyState('No failed jobs', 'No job is in the terminal FAILED state.'),
      fmtNumber(failedJobs.length) + ' shown', { flush: true });

    if (failedJobs.length) {
      html += alertBox('info', 'About failed-job error text',
        'The scheduler currently persists only the FAILED status and attempt count for execution failures. The worker error text is not stored in PostgreSQL; check the scheduler logs or the job-results DLQ topic for the original message.',
        '', '');
    }

    // Dead workers
    html += panel('Dead workers',
      deadWorkers.length ? '<div class="table-wrap"><table class="data"><thead><tr>' +
        '<th>Worker</th><th>Hostname</th><th>Capabilities</th><th>Status</th><th>Updated</th>' +
        '</tr></thead><tbody>' + deadWorkers.map(function (w) {
          return '<tr class="clickable" data-href="#/workers/' + encodeURIComponent(w.worker_id) + '">' +
            '<td>' + workerLink(w.worker_id) + '</td>' +
            '<td>' + esc(w.hostname) + '</td>' +
            '<td>' + capabilitiesChips(w.capabilities) + '</td>' +
            '<td>' + badge(w.status) + '</td>' +
            '<td class="nowrap">' + fmtWhen(w.updated_at) + '</td>' +
            '</tr>';
        }).join('') + '</tbody></table></div>'
        : emptyState('No dead workers', 'No worker row is marked DEAD.'),
      fmtNumber(deadWorkers.length) + ' shown', { flush: true });

    // Stale pending
    html += panel('Stale PENDING jobs',
      stalePending.length ? '<div class="table-wrap"><table class="data"><thead><tr>' +
        '<th>Job</th><th>Type</th><th>Created</th><th>Age</th>' +
        '</tr></thead><tbody>' + stalePending.map(function (j) {
          return '<tr class="clickable" data-href="#/jobs/' + encodeURIComponent(j.job_id) + '">' +
            '<td>' + jobLink(j.job_id) + '</td>' +
            '<td>' + esc(j.job_type) + '</td>' +
            '<td class="nowrap">' + fmtWhen(j.created_at) + '</td>' +
            '<td class="nowrap"><span class="text-danger">' + fmtDurationSeconds((Date.now() - new Date(j.created_at).getTime()) / 1000) + '</span></td>' +
            '</tr>';
        }).join('') + '</tbody></table></div>'
        : emptyState('No stale pending jobs', 'No job has been PENDING for more than 2 minutes.'),
      fmtNumber(stalePending.length) + ' shown', { flush: true });

    // Missing leases
    html += panel('Jobs missing a lease',
      missingLeases.length ? '<div class="table-wrap"><table class="data"><thead><tr>' +
        '<th>Job</th><th>Type</th><th>Status</th><th>Updated</th>' +
        '</tr></thead><tbody>' + missingLeases.map(function (j) {
          return '<tr class="clickable" data-href="#/jobs/' + encodeURIComponent(j.job_id) + '">' +
            '<td>' + jobLink(j.job_id) + '</td>' +
            '<td>' + esc(j.job_type) + '</td>' +
            '<td>' + badge(j.status) + '</td>' +
            '<td class="nowrap">' + fmtWhen(j.updated_at) + '</td>' +
            '</tr>';
        }).join('') + '</tbody></table></div>'
        : emptyState('No missing leases', 'Every DISPATCHED or PROCESSING job has a lease expiry.'),
      fmtNumber(missingLeases.length) + ' shown', { flush: true });

    return html;
  }

  /* ------------------------------------------------------------------ */
  /* Health & config                                                     */
  /* ------------------------------------------------------------------ */

  async function renderHealth() {
    const results = await Promise.all([api('/health'), api('/config')]);
    const health = results[0];
    const config = results[1];
    const sched = health.scheduler || null;
    const ui = health.ui || {};
    const retry = config.retry || {};

    let html = pageHead('Health & Config',
      'Database, scheduler, Kafka, retry policy, and UI runtime configuration.',
      '<span class="muted">' + fmtTime(health.generated_at) + '</span>');

    if (health.scheduler_error) {
      html += alertBox('warn', 'Scheduler /status unavailable', health.scheduler_error,
        'The scheduler process may be down. Database-backed pages will still work if PostgreSQL is reachable.', '');
    }
    if (health.database && health.database.error) {
      html += alertBox('error', 'UI database health error', health.database.error,
        'Check DATABASE_URL and PostgreSQL availability.', '');
    }
    if (sched && sched.database && sched.database.error) {
      html += alertBox('error', 'Scheduler database health error', sched.database.error, '', '');
    }
    if (sched && sched.kafka && sched.kafka.error) {
      html += alertBox('error', 'Kafka health error', sched.kafka.error, '', '');
    }

    html += '<div class="grid stats">' +
      statCard('Database', health.database ? badge(health.database.status) : badge('unknown'),
        health.database ? String(health.database.latency_ms || 0) + ' ms latency · ' + fmtNumber(health.database.open_connections || 0) + ' open conns' : '',
        health.database && health.database.status === 'healthy' ? 'ok' : 'danger') +
      statCard('Scheduler', sched ? badge(sched.status) : badge('unreachable'),
        sched ? 'uptime ' + esc(sched.uptime || '—') : 'check /status',
        sched && sched.status === 'healthy' ? 'ok' : 'warn') +
      statCard('Kafka', sched && sched.kafka ? badge(sched.kafka.status) : badge('unknown'),
        sched && sched.kafka ? esc(sched.kafka.brokers || '') + ' · ' + String(sched.kafka.latency_ms || 0) + ' ms' : '',
        sched && sched.kafka && sched.kafka.status === 'healthy' ? 'ok' : 'danger') +
      statCard('In-memory workers', sched && sched.workers ? fmtNumber(sched.workers.active_count) : '0',
        'registered with scheduler', 'info') +
      statCard('Job retry limit', fmtNumber(retry.max_job_attempts),
        retry.enabled ? 'retries enabled' : 'retries disabled',
        retry.enabled ? 'info' : 'warn') +
      statCard('Outbox retry limit', fmtNumber(retry.outbox_max_retries),
        'max publish attempts', 'info') +
      '</div>';

    const schedulerInfo = sched
      ? kvGrid([
          ['Service', esc(sched.service || 'scheduler')],
          ['Status', badge(sched.status)],
          ['Version', esc(sched.version || '—')],
          ['Uptime', esc(sched.uptime || '—')],
          ['Started at', fmtTime(sched.started_at)],
          ['Reported at', fmtTime(sched.timestamp)],
          ['Database', badge(sched.database ? sched.database.status : 'unknown') + (sched.database && sched.database.error ? ' <span class="text-danger">' + esc(sched.database.error) + '</span>' : '')],
          ['Kafka', badge(sched.kafka ? sched.kafka.status : 'unknown') + (sched.kafka ? ' <span class="muted">' + esc(sched.kafka.brokers || '') + '</span>' : '')],
          ['gRPC port', sched.configuration ? esc(String(sched.configuration.grpc_port)) : dash()],
          ['HTTP port', sched.configuration ? esc(String(sched.configuration.http_port)) : dash()],
          ['Stranded outbox', sched.outbox ? fmtNumber(sched.outbox.stranded_count) : dash()]
        ])
      : emptyState('Scheduler status unavailable', health.scheduler_error || 'Start the scheduler to see runtime health.');

    const uiInfo = kvGrid([
      ['UI version', esc(ui.version || '—')],
      ['Read only', ui.read_only ? badge('YES') : badge('NO')],
      ['UI port', esc(String(ui.port || '—'))],
      ['Served at', '<span class="mono">' + esc(location.origin + location.pathname) + '</span>'],
      ['Browser API base', '<span class="mono">' + esc(apiBase()) + '</span>'],
      ['Config source', esc(apiConfigSource())],
      ['Database URL', '<span class="mono">' + esc(ui.database_url || '—') + '</span>'],
      ['Scheduler status URL', '<span class="mono">' + esc(ui.scheduler_status_url || '—') + '</span>'],
      ['Config path', '<span class="mono">' + esc(ui.config_path || '—') + '</span>']
    ]);

    const retryInfo = kvGrid([
      ['Retries enabled', retry.enabled ? badge('YES') : badge('NO')],
      ['Max job attempts', esc(String(retry.max_job_attempts))],
      ['Outbox max retries', esc(String(retry.outbox_max_retries))],
      ['Retry math', 'A job can be executed up to <strong>' + esc(String(retry.max_job_attempts)) + '</strong> times. attempt = current execution number.']
    ]);

    html += '<div class="grid two">' +
      panel('Scheduler health', schedulerInfo) +
      panel('UI configuration', uiInfo) +
      '</div>';

    html += panel('Retry configuration', retryInfo);

    const backendPanel = '<section class="panel">' +
      '<div class="panel-head"><h2 class="panel-title">Backend connection (browser side)</h2>' +
      '<span class="panel-meta">Overrides are saved in this browser only</span></div>' +
      '<div class="panel-body">' +
        '<form class="filters" data-backend-config>' +
          '<div class="field wide"><label for="backend-api-base">API base URL</label>' +
            '<input type="text" id="backend-api-base" name="apiBaseUrl" ' +
              'value="' + esc(apiBase()) + '" placeholder="https://scheduler.example.com/ui/api"></div>' +
          '<div class="field wide"><label for="backend-status-url">Scheduler status URL</label>' +
            '<input type="text" id="backend-status-url" name="statusUrl" ' +
              'value="' + esc(statusUrl()) + '" placeholder="https://scheduler.example.com/status"></div>' +
          '<div class="filter-actions"><button class="btn btn-primary" type="submit">Save</button>' +
            '<button class="btn" type="button" data-action="reset-backend">Reset</button></div>' +
        '</form>' +
        '<p class="muted" style="margin:10px 0 0;font-size:11.5px">' +
          'For GitHub Pages, use the public HTTPS URL of the EC2 scheduler. ' +
          'Current source: ' + esc(apiConfigSource()) + '. ' +
          'Query parameters (<span class="mono">?apiBase=...</span>) take precedence over saved values.' +
        '</p>' +
      '</div>' +
    '</section>';

    html += backendPanel;

    html += '<section class="panel">' +
      '<details class="raw" open><summary>Raw health JSON (/ui/api/health)</summary>' +
        payloadBlock(JSON.stringify(health, null, 2)) + '</details>' +
      '<details class="raw"><summary>Raw config JSON (/ui/api/config)</summary>' +
        payloadBlock(JSON.stringify(config, null, 2)) + '</details>' +
      '</section>';

    return html;
  }

  /* ------------------------------------------------------------------ */
  /* Events                                                              */
  /* ------------------------------------------------------------------ */

  document.addEventListener('click', function (event) {
    const actionEl = event.target.closest('[data-action]');
    if (actionEl) {
      const action = actionEl.dataset.action;
      if (action === 'refresh' || action === 'retry') {
        event.preventDefault();
        renderRoute();
        return;
      }
      if (action === 'clear-filters') {
        event.preventDefault();
        location.hash = '#/' + (actionEl.dataset.target || 'jobs');
        return;
      }
      if (action === 'reset-backend') {
        event.preventDefault();
        storeValue(API_KEY, '');
        storeValue(STATUS_KEY, '');
        /* Drop query overrides so config.js / same-origin defaults apply. */
        try {
          history.replaceState(null, '', location.pathname + location.hash);
        } catch (e) { /* history API may be unavailable in sandboxed frames */ }
        renderRoute();
        return;
      }
    }

    const row = event.target.closest('tr[data-href]');
    if (row && !event.target.closest('a,button,input,select,label')) {
      location.hash = row.dataset.href;
    }
  });

  document.addEventListener('submit', function (event) {
    const backendForm = event.target.closest('form[data-backend-config]');
    if (backendForm) {
      event.preventDefault();
      const apiInput = backendForm.elements.namedItem('apiBaseUrl');
      const statusInput = backendForm.elements.namedItem('statusUrl');
      storeValue(API_KEY, cleanBase(apiInput ? apiInput.value : '', ''));
      storeValue(STATUS_KEY, String(statusInput ? statusInput.value : '').trim());
      renderRoute();
      return;
    }

    const form = event.target.closest('form[data-filter]');
    if (!form) return;
    event.preventDefault();

    const params = new URLSearchParams();
    Array.prototype.slice.call(form.elements).forEach(function (el) {
      if (!el.name) return;
      const value = (el.value || '').trim();
      if (value) params.set(el.name, value);
    });
    params.delete('page');

    const qs = params.toString();
    location.hash = '#/' + form.dataset.filter + (qs ? '?' + qs : '');
  });

  document.addEventListener('change', function (event) {
    if (event.target.classList && event.target.classList.contains('auto-submit')) {
      if (event.target.form) event.target.form.requestSubmit();
    }
  });

  document.getElementById('auto-refresh').addEventListener('change', function (event) {
    if (autoTimer) {
      clearInterval(autoTimer);
      autoTimer = null;
    }
    if (event.target.checked) {
      autoTimer = setInterval(function () {
        const tag = document.activeElement && document.activeElement.tagName;
        if (tag === 'INPUT' || tag === 'SELECT' || tag === 'TEXTAREA') return;
        renderRoute();
      }, 15000);
    }
  });

  window.addEventListener('hashchange', function () {
    renderRoute();
  });

  // Initial render.
  renderRoute();
})();
