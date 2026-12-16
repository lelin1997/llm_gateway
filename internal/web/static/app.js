(() => {
  'use strict';

  const PAGE_TITLES = {
    overview: '1. 总览',
    models: '2. 模型与渠道',
    components: '3. 组件目录与 Schema',
    pipelines: '4. Pipeline 与 Hook 链',
    tenants: '5. 用户与租户',
    usage: '6. 用量与成本账本',
    traces: '7. 请求追踪与审计',
    cluster: '8. 集群状态与版本',
  };

  let sessionState = {
    authenticated: false,
    csrfToken: '',
    role: '',
    tenantId: '',
    subjectId: '',
  };
  let currentPage = 'overview';
  let pendingModalAction = null;

  const loginView = document.getElementById('login-view');
  const appShell = document.getElementById('app-shell');
  const loginForm = document.getElementById('login-form');
  const apiKeyInput = document.getElementById('api-key-input');
  const loginError = document.getElementById('login-error');
  const pageTitle = document.getElementById('page-title');
  const pageContent = document.getElementById('page-content');
  const banner = document.getElementById('banner');
  const sessionInfo = document.getElementById('session-info');
  const sidebarVersion = document.getElementById('sidebar-version');
  const modalOverlay = document.getElementById('modal-overlay');
  const modalTitle = document.getElementById('modal-title');
  const modalBody = document.getElementById('modal-body');

  function el(tag, className, text) {
    const node = document.createElement(tag);
    if (className) node.className = className;
    if (text !== undefined && text !== null) node.textContent = String(text);
    return node;
  }

  function showBanner(msg, isError) {
    banner.textContent = msg;
    banner.className = isError ? 'alert alert-error' : 'alert alert-ok';
  }

  function clearBanner() {
    banner.textContent = '';
    banner.className = 'alert hidden';
  }

  function openConfirmModal(title, message, onConfirm) {
    modalTitle.textContent = title;
    modalBody.textContent = message;
    pendingModalAction = onConfirm;
    modalOverlay.classList.remove('hidden');
  }

  function closeConfirmModal() {
    pendingModalAction = null;
    modalOverlay.classList.add('hidden');
  }

  document.getElementById('modal-cancel').addEventListener('click', closeConfirmModal);
  document.getElementById('modal-confirm').addEventListener('click', async () => {
    const fn = pendingModalAction;
    closeConfirmModal();
    if (fn) await fn();
  });

  async function apiFetch(path, options = {}) {
    const headers = Object.assign({}, options.headers || {});
    if (sessionState.csrfToken && options.method && options.method !== 'GET') {
      headers['X-CSRF-Token'] = sessionState.csrfToken;
    }
    const resp = await fetch(path, Object.assign({ credentials: 'same-origin' }, options, { headers }));
    const text = await resp.text();
    let data = {};
    try {
      data = text ? JSON.parse(text) : {};
    } catch (_) {
      data = { raw: text };
    }
    if (!resp.ok) {
      const msg = (data && data.error && data.error.message) ? data.error.message : ('HTTP ' + resp.status);
      throw new Error(msg);
    }
    return data;
  }

  function buildTable(headers, rows) {
    const wrap = el('div', 'table-wrap');
    const table = el('table');
    const thead = el('thead');
    const trH = el('tr');
    headers.forEach((h) => trH.appendChild(el('th', '', h)));
    thead.appendChild(trH);
    table.appendChild(thead);

    const tbody = el('tbody');
    if (rows.length === 0) {
      const trE = el('tr');
      const td = el('td', 'muted', '暂无数据');
      td.setAttribute('colspan', String(headers.length));
      trE.appendChild(td);
      tbody.appendChild(trE);
    } else {
      rows.forEach((cells) => {
        const tr = el('tr');
        cells.forEach((cell) => {
          const td = el('td');
          if (cell instanceof Node) {
            td.appendChild(cell);
          } else {
            td.textContent = cell === undefined || cell === null ? '-' : String(cell);
          }
          tr.appendChild(td);
        });
        tbody.appendChild(tr);
      });
    }
    table.appendChild(tbody);
    wrap.appendChild(table);
    return wrap;
  }

  function makeBadge(text, variant) {
    return el('span', 'badge ' + (variant || ''), text);
  }

  async function renderOverview() {
    const data = await apiFetch('/api/v1/overview');
    sidebarVersion.textContent = data.snapshot_version || 'v1.1';
    const grid = el('div', 'card-grid');
    const cards = [
      ['当前配置快照版本', data.snapshot_version],
      ['安全策略版本', data.policy_version],
      ['已编译 Pipeline 数', data.pipeline_count],
      ['累计上游尝试数', data.total_attempts],
      ['待对账记录数', data.pending_reconcile],
      ['当前租户作用域', data.tenant_scope + ' (' + data.role + ')'],
    ];
    cards.forEach(([label, val]) => {
      const card = el('div', 'card');
      card.appendChild(el('div', 'card-title', label));
      card.appendChild(el('div', 'card-value', val));
      grid.appendChild(card);
    });
    pageContent.replaceChildren(grid);
  }

  async function renderModels() {
    const data = await apiFetch('/api/v1/models');
    const card = el('div', 'card');
    card.appendChild(el('h3', 'section-title', '逻辑模型与渠道路由映射'));
    const rows = (data.models || []).map((m) => [
      m.pipeline_id,
      m.logical_model,
      m.target_model,
      m.channel,
      makeBadge(m.provider, 'badge-info'),
      m.strategy,
      m.endpoint_url,
    ]);
    card.appendChild(buildTable(['Pipeline', '逻辑模型', '目标模型', '渠道', 'Provider', '路由策略', 'Endpoint'], rows));
    pageContent.replaceChildren(card);
  }

  async function renderComponents() {
    const data = await apiFetch('/api/v1/components');
    const list = el('div', 'card-grid');
    (data.components || []).forEach((comp) => {
      const card = el('div', 'card');
      card.appendChild(el('h3', 'section-title', comp.type + ' @ ' + comp.version));
      card.appendChild(el('p', 'muted', comp.description || ''));
      const hooksDiv = el('div');
      (comp.mounted_hooks || []).forEach((h) => hooksDiv.appendChild(makeBadge(h, 'badge-info')));
      card.appendChild(hooksDiv);

      const fields = (comp.schema && comp.schema.fields) ? comp.schema.fields : [];
      if (fields.length > 0) {
        const fRows = fields.map((f) => [
          f.name,
          f.type,
          f.required ? '必填' : '可选',
          f.default !== undefined ? JSON.stringify(f.default) : '-',
        ]);
        card.appendChild(buildTable(['字段', '类型', '约束', '默认值'], fRows));
      }
      list.appendChild(card);
    });
    pageContent.replaceChildren(list);
  }

  async function renderPipelines() {
    const [pipesData, versionsData] = await Promise.all([
      apiFetch('/api/v1/pipelines'),
      sessionState.role === 'platform_admin' ? apiFetch('/api/v1/config/versions') : Promise.resolve({ versions: [] }),
    ]);

    const chainCard = el('div', 'card');
    chainCard.appendChild(el('h3', 'section-title', '真实生效 Hook 链（快照版本：' + pipesData.version + '）'));

    (pipesData.chains || []).forEach((ch) => {
      const sub = el('div');
      sub.appendChild(el('h4', '', 'Pipeline: ' + ch.pipeline_id));
      const hooksOrder = ch.hook_order || {};
      Object.keys(hooksOrder).sort().forEach((hk) => {
        const row = el('div', 'hook-row');
        row.appendChild(el('span', 'hook-id', hk));
        const members = hooksOrder[hk] || [];
        if (members.length === 0) {
          row.appendChild(el('span', 'muted', '（无挂载实例）'));
        } else {
          members.forEach((id) => row.appendChild(makeBadge(id, 'badge-info')));
        }
        sub.appendChild(row);
      });
      chainCard.appendChild(sub);
    });

    const nodes = [chainCard];

    if (sessionState.role === 'platform_admin') {
      const editorCard = el('div', 'card');
      editorCard.appendChild(el('h3', 'section-title', '通用 JSON / YAML 配置校验与热发布'));
      const toolbar = el('div', 'toolbar');
      const loadBtn = el('button', 'btn btn-secondary btn-sm', '加载当前生效配置');
      const valBtn = el('button', 'btn btn-secondary btn-sm', '校验配置 (Validate)');
      const pubBtn = el('button', 'btn btn-primary btn-sm', '热发布 (Publish)');
      toolbar.appendChild(loadBtn);
      toolbar.appendChild(valBtn);
      toolbar.appendChild(pubBtn);
      editorCard.appendChild(toolbar);

      const textarea = el('textarea', 'code-editor');
      textarea.setAttribute('id', 'config-editor-textarea');
      editorCard.appendChild(textarea);

      const loadActive = async () => {
        const active = await apiFetch('/api/v1/config/active');
        textarea.value = JSON.stringify(active.config, null, 2);
      };
      await loadActive();

      loadBtn.addEventListener('click', async () => {
        try {
          await loadActive();
          showBanner('已加载当前生效配置', false);
        } catch (err) {
          showBanner('加载配置失败：' + err.message, true);
        }
      });

      valBtn.addEventListener('click', async () => {
        try {
          const res = await apiFetch('/api/v1/config/validate', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: textarea.value,
          });
          showBanner('校验通过：版本 ' + res.version + '（共 ' + (res.chains || []).length + ' 条 Pipeline）', false);
        } catch (err) {
          showBanner('配置校验失败：' + err.message, true);
        }
      });

      pubBtn.addEventListener('click', async () => {
        try {
          const res = await apiFetch('/api/v1/config/publish', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: textarea.value,
          });
          showBanner('热发布成功：当前生效版本 ' + res.version, false);
          await renderCurrentPage();
        } catch (err) {
          showBanner('热发布失败：' + err.message, true);
        }
      });

      const verCard = el('div', 'card');
      verCard.appendChild(el('h3', 'section-title', '配置版本历史与一键回滚'));
      const verRows = (versionsData.versions || []).map((v) => {
        const btn = el('button', 'btn btn-secondary btn-sm', '回滚至此版本');
        btn.addEventListener('click', () => {
          openConfirmModal('确认回滚配置', '确定将网关配置回滚到版本 ' + v.version + ' 吗？', async () => {
            try {
              const r = await apiFetch('/api/v1/config/rollback', {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify({ version: v.version }),
              });
              showBanner('已回滚至版本 ' + r.version, false);
              await renderCurrentPage();
            } catch (err) {
              showBanner('回滚失败：' + err.message, true);
            }
          });
        });
        return [
          v.version,
          v.published_by,
          v.published_at,
          v.version === versionsData.active_version ? makeBadge('当前生效', 'badge-ok') : btn,
        ];
      });
      verCard.appendChild(buildTable(['版本号', '发布者', '发布时间', '操作'], verRows));
      nodes.push(editorCard, verCard);
    }

    pageContent.replaceChildren.apply(pageContent, nodes);
  }

  async function renderTenants() {
    const data = await apiFetch('/api/v1/tenants');
    const tCard = el('div', 'card');
    tCard.appendChild(el('h3', 'section-title', '租户列表'));
    const tRows = (data.tenants || []).map((t) => [
      t.id,
      t.default_pipeline_id,
      (t.allowed_pipelines || []).join(', '),
      (t.allowed_models || []).join(', '),
      (t.allowed_channels || []).join(', '),
    ]);
    tCard.appendChild(buildTable(['租户 ID', '默认 Pipeline', '授权 Pipeline', '授权模型', '授权渠道'], tRows));

    const kCard = el('div', 'card');
    kCard.appendChild(el('h3', 'section-title', 'API Keys（脱敏摘要）'));
    const kRows = (data.api_keys || []).map((k) => {
      const btn = el('button', 'btn btn-danger btn-sm', '撤销 Key');
      btn.addEventListener('click', () => {
        openConfirmModal('确认撤销 API Key', '撤销 Key "' + k.id + '" 后将立即拒绝其后续请求，是否继续？', async () => {
          try {
            await apiFetch('/api/v1/keys/revoke', {
              method: 'POST',
              headers: { 'Content-Type': 'application/json' },
              body: JSON.stringify({ key_id: k.id }),
            });
            showBanner('已撤销 API Key：' + k.id, false);
            await renderCurrentPage();
          } catch (err) {
            showBanner('撤销失败：' + err.message, true);
          }
        });
      });
      return [
        k.id,
        k.tenant_id,
        k.subject_id,
        makeBadge(k.role, 'badge-info'),
        k.key_digest_prefix,
        k.revoked ? makeBadge('已撤销', 'badge-danger') : makeBadge('有效', 'badge-ok'),
        k.revoked ? '-' : btn,
      ];
    });
    kCard.appendChild(buildTable(['Key ID', '租户', '主体', '角色', 'SHA-256 前缀', '状态', '操作'], kRows));

    pageContent.replaceChildren(tCard, kCard);
  }

  async function renderUsage() {
    const data = await apiFetch('/api/v1/usage/attempts');
    const card = el('div', 'card');
    card.appendChild(el('h3', 'section-title', '持久化 Attempt 用量账本'));
    const rows = (data.attempts || []).map((rec) => {
      const u = (rec.settlement && rec.settlement.usage) || {};
      let statusBadge = makeBadge(rec.status, 'badge-info');
      if (rec.status === 'settled') statusBadge = makeBadge('settled', 'badge-ok');
      if (rec.status === 'pending_reconcile') statusBadge = makeBadge('pending_reconcile', 'badge-warn');
      return [
        rec.intent.attempt_id,
        rec.intent.tenant_id,
        rec.intent.model,
        rec.intent.channel,
        rec.intent.provider,
        statusBadge,
        u.prompt_tokens || 0,
        u.completion_tokens || 0,
        u.cached_tokens || 0,
        u.unknown ? makeBadge('未知/待对账', 'badge-warn') : '已确认',
      ];
    });
    card.appendChild(buildTable(['Attempt ID', '租户', '模型', '渠道', 'Provider', '状态', 'Prompt', 'Completion', 'Cached', '用量状态'], rows));
    pageContent.replaceChildren(card);
  }

  async function renderTraces() {
    const data = await apiFetch('/api/v1/audit');
    const card = el('div', 'card');
    card.appendChild(el('h3', 'section-title', '脱敏请求与生命周期审计追踪'));
    const rows = (data.events || []).slice().reverse().map((ev) => [
      ev.timestamp,
      ev.request_id,
      ev.event_type,
      ev.tenant_id || '-',
      ev.pipeline_id || '-',
      ev.snapshot_version || '-',
      ev.model || '-',
      ev.outcome || '-',
      ev.error_code ? makeBadge(ev.error_code, 'badge-danger') : '-',
    ]);
    card.appendChild(buildTable(['时间', 'Request ID', '事件类型', '租户', 'Pipeline', '快照版本', '模型', '结果', '错误码'], rows));
    pageContent.replaceChildren(card);
  }

  async function renderCluster() {
    const [clusterData, auditData] = await Promise.all([
      apiFetch('/api/v1/cluster'),
      apiFetch('/api/v1/audit'),
    ]);
    const infoCard = el('div', 'card');
    infoCard.appendChild(el('h3', 'section-title', '节点运行状态与配置收敛'));
    const rows = [[
      clusterData.mode,
      clusterData.snapshot_version,
      clusterData.policy_version,
      clusterData.pipeline_count,
      clusterData.version_count,
      clusterData.uptime_seconds + 's',
      clusterData.compiled_at,
    ]];
    infoCard.appendChild(buildTable(['运行模式', '生效快照版本', '策略版本', 'Pipeline 数', '历史版本数', '运行时长', '编译时间'], rows));

    const secCard = el('div', 'card');
    secCard.appendChild(el('h3', 'section-title', '安全与鉴权异常审计摘要'));
    const secEvents = (auditData.events || []).filter((e) => e.error_code).slice().reverse();
    const sRows = secEvents.map((e) => [
      e.timestamp, e.request_id, e.event_type, e.tenant_id || '-', makeBadge(e.error_code, 'badge-danger'),
    ]);
    secCard.appendChild(buildTable(['时间', 'Request ID', '事件', '租户', '错误码'], sRows));

    pageContent.replaceChildren(infoCard, secCard);
  }

  async function renderCurrentPage() {
    clearBanner();
    pageTitle.textContent = PAGE_TITLES[currentPage] || currentPage;
    document.querySelectorAll('.nav-item').forEach((btn) => {
      if (btn.dataset.page === currentPage) btn.classList.add('active');
      else btn.classList.remove('active');
    });
    try {
      switch (currentPage) {
        case 'overview': await renderOverview(); break;
        case 'models': await renderModels(); break;
        case 'components': await renderComponents(); break;
        case 'pipelines': await renderPipelines(); break;
        case 'tenants': await renderTenants(); break;
        case 'usage': await renderUsage(); break;
        case 'traces': await renderTraces(); break;
        case 'cluster': await renderCluster(); break;
      }
    } catch (err) {
      showBanner('加载页面失败：' + err.message, true);
    }
  }

  function enterAuthenticatedUI() {
    loginView.classList.add('hidden');
    appShell.classList.remove('hidden');
    sessionInfo.textContent = sessionState.subjectId + ' (' + sessionState.role + ' / ' + sessionState.tenantId + ')';
    renderCurrentPage();
  }

  function showLoginUI() {
    sessionState = { authenticated: false, csrfToken: '', role: '', tenantId: '', subjectId: '' };
    appShell.classList.add('hidden');
    loginView.classList.remove('hidden');
    pageContent.replaceChildren();
  }

  loginForm.addEventListener('submit', async (ev) => {
    ev.preventDefault();
    loginError.classList.add('hidden');
    const keyVal = apiKeyInput.value.trim();
    apiKeyInput.value = '';
    try {
      const res = await apiFetch('/api/v1/auth/login', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ api_key: keyVal }),
      });
      sessionState = {
        authenticated: true,
        csrfToken: res.csrf_token || '',
        role: res.role || '',
        tenantId: res.tenant_id || '',
        subjectId: res.subject_id || '',
      };
      enterAuthenticatedUI();
    } catch (err) {
      loginError.textContent = '登录失败：' + err.message;
      loginError.classList.remove('hidden');
    }
  });

  document.getElementById('logout-btn').addEventListener('click', async () => {
    try {
      await apiFetch('/api/v1/auth/logout', { method: 'POST' });
    } catch (_) {}
    showLoginUI();
    window.location.href = '/ui/';
  });

  document.getElementById('refresh-btn').addEventListener('click', () => {
    renderCurrentPage();
  });

  document.getElementById('nav-tabs').addEventListener('click', (ev) => {
    const btn = ev.target.closest('.nav-item');
    if (!btn) return;
    currentPage = btn.dataset.page || 'overview';
    renderCurrentPage();
  });

  // Restore session if HttpOnly cookie is already active
  apiFetch('/api/v1/auth/me').then((res) => {
    sessionState = {
      authenticated: true,
      csrfToken: res.csrf_token || '',
      role: res.role || '',
      tenantId: res.tenant_id || '',
      subjectId: res.subject_id || '',
    };
    enterAuthenticatedUI();
  }).catch(() => {
    showLoginUI();
  });
})();
