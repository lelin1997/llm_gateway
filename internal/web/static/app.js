"use strict";

(function () {
  const state = {
    session: null,
    activeTab: "overview",
    subTab: {
      components: "instances",
      pipelines: "visual",
      tenants: "keys",
      traces: "gateway",
      cluster: "replicas"
    },
    expandedGroups: {
      routing: true,
      extensions: true,
      access: false,
      ops: true
    },
    selectedPipelineId: "",
    selectedPipelineStageIdx: 0,
    installNotice: null,
    overview: null,
    models: [],
    components: [],
    pipelinesData: null,
    activeConfig: null,
    versionsData: null,
    tenantsData: null,
    credentials: [],
    packages: [],
    workers: [],
    resources: [],
    replicas: [],
    attempts: [],
    auditEvents: [],
    cluster: null
  };

  let volatileLoginKey = "";

  const CALLER_NAV_TREE = [
    { id: "self-overview", label: "我的工作台", icon: "grid", tab: "self-overview" },
    { id: "self-models", label: "可用模型", icon: "route", tab: "self-models" },
    { id: "self-keys", label: "我的 API Keys", icon: "shield", tab: "self-keys" },
    { id: "self-usage", label: "个人用量", icon: "activity", tab: "self-usage" }
  ];

  const NAV_TREE = [
    { id: "overview", label: "概览", icon: "grid", tab: "overview" },
    {
      id: "routing",
      label: "流量路由",
      icon: "route",
      children: [
        { id: "models", label: "模型与渠道", tab: "models" },
        { id: "pipelines", label: "Pipeline 编排", tab: "pipelines" }
      ]
    },
    {
      id: "extensions",
      label: "组件扩展",
      icon: "blocks",
      children: [
        { id: "comp-instances", label: "已挂载实例", tab: "components", subTab: "instances" },
        { id: "comp-packages", label: "组件包与安装", tab: "components", subTab: "packages" },
        { id: "comp-market", label: "插件市场", tab: "components", subTab: "market" },
        { id: "comp-workers", label: "Worker 状态", tab: "components", subTab: "workers" }
      ]
    },
    {
      id: "access",
      label: "权限与安全",
      icon: "shield",
      children: [
        { id: "ten-keys", label: "API Keys", tab: "tenants", subTab: "keys" },
        { id: "ten-groups", label: "用户分组", tab: "tenants", subTab: "groups" },
        { id: "ten-tenants", label: "租户与配额", tab: "tenants", subTab: "tenants" },
        { id: "ten-creds", label: "外部凭证库", tab: "tenants", subTab: "credentials" },
        { id: "ten-res", label: "受信外部资源", tab: "tenants", subTab: "resources" }
      ]
    },
    {
      id: "ops",
      label: "观测与运维",
      icon: "activity",
      children: [
        { id: "usage", label: "用量与成本", tab: "usage" },
        { id: "traces", label: "请求追踪", tab: "traces" },
        { id: "cluster", label: "集群与审计", tab: "cluster" }
      ]
    }
  ];

  const HOOK_NAMES = {
    H01: "H01 请求头接收",
    H02: "H02 请求体就绪",
    H03: "H03 上游尝试前",
    H11: "H11 上游请求就绪",
    H04: "H04 上游响应头",
    H05: "H05 上游流式分片",
    H06: "H06 上游尝试结束",
    H07: "H07 下游响应头",
    H08: "H08 下游流式分片",
    H09: "H09 下游流式结束",
    H10: "H10 请求完成收尾"
  };

  const LIFECYCLE_STAGES = [
    { title: "入口与鉴权", subtitle: "请求接入、Schema 校验与主体核验", hooks: ["H01", "H02"] },
    { title: "预算与尝试准备", subtitle: "预估费用、限流与单次尝试前控制", hooks: ["H03"] },
    { title: "上游调度与请求", subtitle: "多渠道路由选择与上游建连", hooks: ["H11", "H04"] },
    { title: "上游流与单次结算", subtitle: "流式分片读取与 Attempt 结算", hooks: ["H05", "H06"] },
    { title: "下游响应与出站", subtitle: "缓冲、脱敏与逐级 SSE EOF 控制", hooks: ["H07", "H08", "H09"] },
    { title: "收尾与异步审计", subtitle: "全链路落盘与异步指标统计", hooks: ["H10"] }
  ];

  const ROLE_LABELS = {
    platform_admin: "平台管理员",
    tenant_admin: "租户管理员",
    caller: "调用方"
  };

  const COMPONENT_TITLES_ZH = {
    mandatory_guard: "强制安全护栏",
    router_catalog: "模型目录路由",
    router_basic: "基础候选路由",
    request_cost_predictor: "请求成本预估",
    model_ratelimit: "模型限流保护",
    quota_guard: "分布式配额守卫",
    telemetry_audit: "遥测与审计日志",
    secret_guard: "敏感信息检测 (DLP)",
    secret_guard_worker: "敏感信息检测 Worker",
    auto_model: "智能模型选择",
    task_interrupt: "长任务超时中断",
    traffic_canary: "内置灰度分流",
    canary_router_worker: "多模型灰度路由",
    cache_metrics: "缓存命中统计",
    cache_mock: "模拟响应缓存",
    sse_buffer_filter: "SSE 流式缓冲过滤",
    echo_guard: "多 Hook 示例组件",
    sse_buf_worker: "SSE 流式缓冲 Worker",
    noop_bench_worker: "IPC 基准测试组件"
  };

  function componentDisplayName(compType) {
    return COMPONENT_TITLES_ZH[compType] || compType || "-";
  }

  // ===== DOM 工具（严格禁止危险 HTML 注入，仅使用受控 DOM API）=====
  function $(id) {
    return document.getElementById(id);
  }

  function el(tag, className, text) {
    const node = document.createElement(tag);
    if (className) node.className = className;
    if (text !== undefined && text !== null) node.textContent = String(text);
    return node;
  }

  function clearEl(node) {
    if (node) node.replaceChildren();
  }

  function setHidden(node, hidden) {
    if (!node) return;
    node.classList.toggle("hidden", Boolean(hidden));
  }

  function isPlatformAdmin() {
    return Boolean(state.session && state.session.role === "platform_admin");
  }

  function isCaller() {
    return Boolean(state.session && state.session.role === "caller");
  }

  function activeNavTree() {
    return isCaller() ? CALLER_NAV_TREE : NAV_TREE;
  }

  function deepClone(obj) {
    return JSON.parse(JSON.stringify(obj));
  }

  function formatTime(iso) {
    if (!iso) return "-";
    const d = new Date(iso);
    if (Number.isNaN(d.getTime())) return String(iso);
    return d.toLocaleString("zh-CN", { hour12: false });
  }

  function bumpConfigVersion(currentVer) {
    const raw = String(currentVer || "cfg");
    const base = raw.split("+")[0].replace(/-(rev|ten|key)-\d+$/, "");
    return base + "+ui-" + String(Date.now());
  }

  function showToast(message, type) {
    const container = $("toast-container");
    if (!container) return;
    const item = el("div", "toast toast-" + (type || "info"), message);
    container.appendChild(item);
    window.setTimeout(function () {
      if (item.parentNode === container) {
        container.removeChild(item);
      }
    }, 3600);
  }

  // ===== 确认弹窗（替代浏览器原生弹窗）=====
  function showConfirm(opts) {
    return new Promise(function (resolve) {
      const overlay = $("modal-overlay");
      const titleEl = $("modal-title");
      const bodyEl = $("modal-body");
      const cancelBtn = $("modal-cancel");
      const confirmBtn = $("modal-confirm");

      titleEl.textContent = opts.title || "确认操作";
      bodyEl.textContent = opts.message || "";
      confirmBtn.textContent = opts.confirmText || "确认";
      confirmBtn.className = "btn " + (opts.danger ? "btn-danger" : "btn-primary");
      setHidden(overlay, false);

      function cleanup(result) {
        setHidden(overlay, true);
        cancelBtn.removeEventListener("click", onCancel);
        confirmBtn.removeEventListener("click", onConfirm);
        overlay.removeEventListener("click", onBackdrop);
        resolve(result);
      }
      function onCancel() {
        cleanup(false);
      }
      function onConfirm() {
        cleanup(true);
      }
      function onBackdrop(ev) {
        if (ev.target === overlay) cleanup(false);
      }

      cancelBtn.addEventListener("click", onCancel);
      confirmBtn.addEventListener("click", onConfirm);
      overlay.addEventListener("click", onBackdrop);
    });
  }

  // ===== 右侧滑出抽屉 =====
  function openDrawer(opts) {
    const overlay = $("drawer-overlay");
    const titleEl = $("drawer-title");
    const subEl = $("drawer-subtitle");
    const bodyEl = $("drawer-body");
    const footerEl = $("drawer-footer");

    titleEl.textContent = opts.title || "";
    if (opts.subtitle) {
      subEl.textContent = opts.subtitle;
      setHidden(subEl, false);
    } else {
      subEl.textContent = "";
      setHidden(subEl, true);
    }

    clearEl(bodyEl);
    if (typeof opts.renderBody === "function") {
      opts.renderBody(bodyEl);
    }

    clearEl(footerEl);
    if (typeof opts.renderFooter === "function") {
      opts.renderFooter(footerEl);
      setHidden(footerEl, false);
    } else {
      setHidden(footerEl, true);
    }

    setHidden(overlay, false);
  }

  function closeDrawer() {
    setHidden($("drawer-overlay"), true);
    clearEl($("drawer-body"));
    clearEl($("drawer-footer"));
  }

  // ===== API 请求封装 =====
  async function apiFetch(path, options) {
    const opts = Object.assign({ credentials: "same-origin" }, options || {});
    const headers = Object.assign({}, opts.headers || {});
    const method = (opts.method || "GET").toUpperCase();
    if (method !== "GET" && method !== "HEAD" && state.session && state.session.csrf_token) {
      headers["X-CSRF-Token"] = state.session.csrf_token;
    }
    if (opts.json !== undefined) {
      headers["Content-Type"] = "application/json";
      opts.body = JSON.stringify(opts.json);
      delete opts.json;
    }
    opts.headers = headers;

    const res = await fetch(path, opts);
    const contentType = res.headers.get("Content-Type") || "";
    const text = await res.text();
    let data = null;
    if (text && (contentType.includes("application/json") || text.trim().startsWith("{") || text.trim().startsWith("["))) {
      try {
        data = JSON.parse(text);
      } catch (_err) {
        data = { raw: text };
      }
    } else if (text) {
      data = { raw: text };
    }

    if (!res.ok) {
      if (res.status === 401 && path !== "/api/v1/auth/login" && path !== "/api/v1/auth/me") {
        enterLoginView("登录会话已失效，请重新登录。");
      }
      const errMsg = (data && data.error && data.error.message) || (data && data.raw) || ("HTTP " + res.status);
      const err = new Error(errMsg);
      err.status = res.status;
      err.payload = data;
      throw err;
    }
    return data;
  }

  // 配置变更通用闭环：拉取 active -> 克隆修改 -> validate -> publish
  async function mutateAndPublishConfig(mutatorFn, successMsg) {
    const activeRes = await apiFetch("/api/v1/config/active");
    const draft = deepClone(activeRes.config);
    mutatorFn(draft);
    draft.version = bumpConfigVersion(draft.version);

    await apiFetch("/api/v1/config/validate", {
      method: "POST",
      json: draft
    });
    const pub = await apiFetch("/api/v1/config/publish", {
      method: "POST",
      json: draft
    });
    state.activeConfig = draft;
    if (successMsg) showToast(successMsg, "success");
    return pub;
  }

  // ===== 通用控件构建 =====
  function buildStatusTag(text, kind) {
    return el("span", "status-tag status-" + (kind || "neutral"), text);
  }

  function buildTable(headers, rows, options) {
    const opts = options || {};
    const wrap = el("div", "table-wrap");
    if (!rows || rows.length === 0) {
      wrap.appendChild(el("div", "empty-state", opts.emptyText || "暂无数据"));
      return wrap;
    }
    const table = el("table");
    const thead = el("thead");
    const headRow = el("tr");
    headers.forEach(function (h) {
      headRow.appendChild(el("th", "", h));
    });
    thead.appendChild(headRow);
    table.appendChild(thead);

    const tbody = el("tbody");
    rows.forEach(function (rowSpec) {
      const cells = Array.isArray(rowSpec) ? rowSpec : rowSpec.cells;
      const tr = el("tr");
      if (!Array.isArray(rowSpec) && typeof rowSpec.onClick === "function") {
        tr.classList.add("clickable-row");
        tr.addEventListener("click", function (ev) {
          if (ev.target && ev.target.closest("button")) return;
          rowSpec.onClick();
        });
      }
      cells.forEach(function (cell) {
        const td = el("td");
        if (cell instanceof Node) {
          td.appendChild(cell);
        } else {
          td.textContent = cell === undefined || cell === null ? "-" : String(cell);
        }
        tr.appendChild(td);
      });
      tbody.appendChild(tr);
    });
    table.appendChild(tbody);
    wrap.appendChild(table);
    return wrap;
  }

  function buildSegmented(items, activeId, onChange) {
    const bar = el("div", "segmented");
    items.forEach(function (it) {
      const btn = el("button", "segmented-btn" + (it.id === activeId ? " active" : ""), it.label);
      btn.type = "button";
      btn.addEventListener("click", function () {
        if (it.id !== activeId) onChange(it.id);
      });
      bar.appendChild(btn);
    });
    return bar;
  }

  function buildTabBar(items, activeId, onChange, rightNode) {
    const bar = el("div", "tab-bar");
    const list = el("div", "tab-list");
    items.forEach(function (it) {
      const btn = el("button", "tab-btn" + (it.id === activeId ? " active" : ""), it.label);
      btn.type = "button";
      btn.addEventListener("click", function () {
        if (it.id !== activeId) onChange(it.id);
      });
      list.appendChild(btn);
    });
    bar.appendChild(list);
    if (rightNode) bar.appendChild(rightNode);
    return bar;
  }

  function buildMetricStrip(cells) {
    const strip = el("div", "metric-strip");
    cells.forEach(function (c) {
      const cell = el("div", "metric-cell");
      cell.appendChild(el("div", "metric-label", c.label));
      cell.appendChild(el("div", "metric-value", c.value));
      if (c.note) cell.appendChild(el("div", "metric-note", c.note));
      strip.appendChild(cell);
    });
    return strip;
  }

  function formatDuration(sec) {
    const n = Number(sec || 0);
    if (n < 60) return n + "s";
    if (n < 3600) return Math.floor(n / 60) + "m " + (n % 60) + "s";
    const h = Math.floor(n / 3600);
    const m = Math.floor((n % 3600) / 60);
    return h + "h " + m + "m";
  }

  function buildFormField(labelText, inputNode, hintText) {
    const group = el("div", "form-group");
    const lbl = el("label", "", labelText);
    group.appendChild(lbl);
    group.appendChild(inputNode);
    if (hintText) {
      group.appendChild(el("p", "field-hint", hintText));
    }
    return group;
  }

  function buildCredentialRefField(options) {
    const opts = options || {};
    const group = el("div", "form-group");
    group.appendChild(el("label", "", opts.labelText || "凭证引用 (credential_ref)"));

    const row = el("div", "field-row-inline");
    const sel = el("select");
    const toggleBtn = el("button", "btn btn-secondary btn-sm", "+ 新建外部凭证");
    toggleBtn.type = "button";
    row.appendChild(sel);
    row.appendChild(toggleBtn);
    group.appendChild(row);

    const customWrap = el("div", "hidden");
    const customInput = el("input");
    customInput.type = "text";
    customInput.placeholder = "输入自定义凭证引用名（仅标识，不填明文密钥）";
    customWrap.appendChild(customInput);
    group.appendChild(customWrap);

    function syncOptions(targetValue) {
      const creds = state.credentials || [];
      clearEl(sel);

      const emptyOpt = el("option", "", "不使用凭证 (留空)");
      emptyOpt.value = "";
      sel.appendChild(emptyOpt);

      creds.forEach(function (c) {
        const o = el("option", "", c.ref + " (" + c.tenant_id + ")");
        o.value = c.ref;
        sel.appendChild(o);
      });

      const customOpt = el("option", "", "手动输入其他引用名...");
      customOpt.value = "__custom__";
      sel.appendChild(customOpt);

      const v = String(targetValue || "").trim();
      if (!v) {
        sel.value = "";
        setHidden(customWrap, true);
      } else if (creds.some(function (c) { return c.ref === v; })) {
        sel.value = v;
        setHidden(customWrap, true);
      } else {
        sel.value = "__custom__";
        customInput.value = v;
        setHidden(customWrap, false);
      }
    }

    sel.addEventListener("change", function () {
      setHidden(customWrap, sel.value !== "__custom__");
    });

    const inlineBox = el("div", "inline-cred-box hidden");
    const tenants = (state.tenantsData && state.tenantsData.tenants) || [];
    const inlineTenantSel = el("select");
    if (tenants.length > 0) {
      tenants.forEach(function (t) {
        const o = el("option", "", "租户: " + t.id);
        o.value = t.id;
        inlineTenantSel.appendChild(o);
      });
    } else if (state.session && state.session.tenant_id) {
      const o = el("option", "", "租户: " + state.session.tenant_id);
      o.value = state.session.tenant_id;
      inlineTenantSel.appendChild(o);
    }
    if (!isPlatformAdmin() && state.session && state.session.tenant_id) {
      inlineTenantSel.value = state.session.tenant_id;
      inlineTenantSel.disabled = true;
    }

    const inlineRefInput = el("input");
    inlineRefInput.type = "text";
    inlineRefInput.placeholder = "凭证引用名（如 secretguard-llm-key）";

    const inlineSecretWrap = el("div", "input-with-action");
    const inlineSecretInput = el("input");
    inlineSecretInput.type = "password";
    inlineSecretInput.placeholder = "输入外部 API Secret / Token（AES-256-GCM 加密保存）";
    const inlineVisBtn = el("button", "btn-ghost-inline", "显示");
    inlineVisBtn.type = "button";
    inlineVisBtn.addEventListener("click", function () {
      if (inlineSecretInput.type === "password") {
        inlineSecretInput.type = "text";
        inlineVisBtn.textContent = "隐藏";
      } else {
        inlineSecretInput.type = "password";
        inlineVisBtn.textContent = "显示";
      }
    });
    inlineSecretWrap.appendChild(inlineSecretInput);
    inlineSecretWrap.appendChild(inlineVisBtn);

    const inlineErr = el("div", "alert alert-danger hidden");
    const inlineActions = el("div", "row-actions");
    const saveInlineBtn = el("button", "btn btn-primary btn-sm", "加密保存并选中");
    saveInlineBtn.type = "button";
    const cancelInlineBtn = el("button", "btn btn-secondary btn-sm", "收起");
    cancelInlineBtn.type = "button";
    inlineActions.appendChild(saveInlineBtn);
    inlineActions.appendChild(cancelInlineBtn);

    inlineBox.appendChild(el("div", "text-sm muted", "新增受信任加密凭证（仅受信任 Transport 层解密注入 Authorization Bearer）"));
    inlineBox.appendChild(inlineTenantSel);
    inlineBox.appendChild(inlineRefInput);
    inlineBox.appendChild(inlineSecretWrap);
    inlineBox.appendChild(inlineErr);
    inlineBox.appendChild(inlineActions);
    group.appendChild(inlineBox);

    toggleBtn.addEventListener("click", function () {
      setHidden(inlineBox, !inlineBox.classList.contains("hidden"));
      setHidden(inlineErr, true);
    });
    cancelInlineBtn.addEventListener("click", function () {
      setHidden(inlineBox, true);
    });

    saveInlineBtn.addEventListener("click", async function () {
      setHidden(inlineErr, true);
      const refVal = inlineRefInput.value.trim();
      const tenantVal = inlineTenantSel.value;
      const secretVal = inlineSecretInput.value;
      if (!refVal || !tenantVal || !secretVal.trim()) {
        inlineErr.textContent = "请填写凭证引用名、所属租户和明文密钥。";
        setHidden(inlineErr, false);
        return;
      }
      saveInlineBtn.disabled = true;
      try {
        await apiFetch("/api/v1/credentials/upsert", {
          method: "POST",
          json: { ref: refVal, tenant_id: tenantVal, secret: secretVal }
        });
        const credsRes = await apiFetch("/api/v1/credentials");
        state.credentials = credsRes.credentials || [];
        syncOptions(refVal);
        inlineRefInput.value = "";
        inlineSecretInput.value = "";
        setHidden(inlineBox, true);
        showToast("凭证 " + refVal + " 已加密保存并选中", "success");
      } catch (err) {
        inlineErr.textContent = err.message || String(err);
        setHidden(inlineErr, false);
      } finally {
        saveInlineBtn.disabled = false;
      }
    });

    syncOptions(opts.initialValue);
    if (opts.hintText) {
      group.appendChild(el("p", "field-hint", opts.hintText));
    }

    return {
      node: group,
      getValue: function () {
        if (sel.value === "__custom__") {
          return customInput.value.trim();
        }
        return sel.value;
      },
      setValue: function (nextVal) {
        syncOptions(nextVal);
      }
    };
  }

  function buildResourceRefField(options) {
    const opts = options || {};
    const reqType = opts.resourceType || "";
    const group = el("div", "form-group");
    group.appendChild(el("label", "", opts.labelText || "受信外部资源"));

    const row = el("div", "field-row-inline");
    const sel = el("select");
    const addBtn = el("button", "btn btn-secondary btn-sm", "+ 新增受信资源");
    addBtn.type = "button";
    row.appendChild(sel);
    row.appendChild(addBtn);
    group.appendChild(row);

    const customWrap = el("div", "hidden");
    const customInput = el("input");
    customInput.type = "text";
    customInput.placeholder = "输入已批准资源 ID";
    customWrap.appendChild(customInput);
    group.appendChild(customWrap);

    function syncOptions(targetValue) {
      const list = (state.resources || []).filter(function (r) {
        return !reqType || r.type === reqType;
      });
      clearEl(sel);

      const emptyOpt = el("option", "", "不选择 / none");
      emptyOpt.value = "";
      sel.appendChild(emptyOpt);

      list.forEach(function (r) {
        const tag = (r.approved && r.enabled) ? r.protocol : (r.protocol + "·已停用");
        const o = el("option", "", r.id + " — " + (r.name || r.endpoint_url) + " (" + tag + ")");
        o.value = r.id;
        sel.appendChild(o);
      });

      const customOpt = el("option", "", "手动输入资源 ID...");
      customOpt.value = "__custom__";
      sel.appendChild(customOpt);

      const v = String(targetValue || "").trim();
      if (!v) {
        sel.value = "";
        setHidden(customWrap, true);
      } else if (list.some(function (r) { return r.id === v; })) {
        sel.value = v;
        setHidden(customWrap, true);
      } else {
        sel.value = "__custom__";
        customInput.value = v;
        setHidden(customWrap, false);
      }
    }

    sel.addEventListener("change", function () {
      setHidden(customWrap, sel.value !== "__custom__");
    });

    const inlineBox = el("div", "inline-cred-box hidden");
    const rIdIn = el("input");
    rIdIn.type = "text";
    rIdIn.placeholder = "资源 ID（如 corp-secretguard-1）";
    const rNameIn = el("input");
    rNameIn.type = "text";
    rNameIn.placeholder = "资源名称（如 QwenGuard 安全模型）";
    const rProtoSel = el("select");
    [
      { v: "custom_http", l: "定制 DLP HTTP 服务 (custom_http)" },
      { v: "openai_compatible", l: "OpenAI 兼容安全模型 (openai_compatible)" }
    ].forEach(function (p) {
      const o = el("option", "", p.l);
      o.value = p.v;
      rProtoSel.appendChild(o);
    });
    const rEndpointIn = el("input");
    rEndpointIn.type = "text";
    rEndpointIn.placeholder = "Endpoint URL（如 http://127.0.0.1:18080/api/v1/health）";
    const rModelIn = el("input");
    rModelIn.type = "text";
    rModelIn.placeholder = "模型名称（如 qwen-guard）";
    const rModelWrap = el("div", "hidden");
    rModelWrap.appendChild(rModelIn);
    rProtoSel.addEventListener("change", function () {
      setHidden(rModelWrap, rProtoSel.value !== "openai_compatible");
    });
    const rPrivLbl = el("label", "checkbox-row");
    const rPrivCb = el("input");
    rPrivCb.type = "checkbox";
    rPrivCb.checked = true;
    rPrivLbl.appendChild(rPrivCb);
    rPrivLbl.appendChild(el("span", "", "允许访问私有地址 (allow_private)"));

    const rErr = el("div", "alert alert-danger hidden");
    const rActs = el("div", "row-actions");
    const saveResBtn = el("button", "btn btn-primary btn-sm", "审批保存并选中");
    saveResBtn.type = "button";
    const cancelResBtn = el("button", "btn btn-secondary btn-sm", "收起");
    cancelResBtn.type = "button";
    rActs.appendChild(saveResBtn);
    rActs.appendChild(cancelResBtn);

    inlineBox.appendChild(el("div", "text-sm muted", "快速注册受信外部资源（类型: " + (reqType || "detector") + "）"));
    inlineBox.appendChild(rIdIn);
    inlineBox.appendChild(rNameIn);
    inlineBox.appendChild(rProtoSel);
    inlineBox.appendChild(rEndpointIn);
    inlineBox.appendChild(rModelWrap);
    inlineBox.appendChild(rPrivLbl);
    inlineBox.appendChild(rErr);
    inlineBox.appendChild(rActs);
    group.appendChild(inlineBox);

    addBtn.addEventListener("click", function () {
      setHidden(inlineBox, !inlineBox.classList.contains("hidden"));
      setHidden(rErr, true);
    });
    cancelResBtn.addEventListener("click", function () {
      setHidden(inlineBox, true);
    });

    saveResBtn.addEventListener("click", async function () {
      setHidden(rErr, true);
      const rid = rIdIn.value.trim();
      const rep = rEndpointIn.value.trim();
      if (!rid || !rep) {
        rErr.textContent = "资源 ID 与 Endpoint URL 不能为空。";
        setHidden(rErr, false);
        return;
      }
      saveResBtn.disabled = true;
      try {
        await apiFetch("/api/v1/resources/upsert", {
          method: "POST",
          json: {
            id: rid,
            type: reqType || "detector",
            name: rNameIn.value.trim() || rid,
            tenant_id: isPlatformAdmin() ? "*" : (state.session ? state.session.tenant_id : "*"),
            protocol: rProtoSel.value,
            endpoint_url: rep,
            model: rModelIn.value.trim(),
            allow_private: Boolean(rPrivCb.checked),
            approved: true,
            enabled: true
          }
        });
        const rRes = await apiFetch("/api/v1/resources");
        state.resources = rRes.resources || [];
        syncOptions(rid);
        rIdIn.value = "";
        rNameIn.value = "";
        rEndpointIn.value = "";
        rModelIn.value = "";
        setHidden(inlineBox, true);
        showToast("受信资源 " + rid + " 已保存并选中", "success");
      } catch (err) {
        rErr.textContent = err.message || String(err);
        setHidden(rErr, false);
      } finally {
        saveResBtn.disabled = false;
      }
    });

    syncOptions(opts.initialValue);
    if (opts.hintText) {
      group.appendChild(el("p", "field-hint", opts.hintText));
    }

    return {
      node: group,
      getValue: function () {
        if (sel.value === "__custom__") return customInput.value.trim();
        return sel.value;
      },
      setValue: function (nextVal) {
        syncOptions(nextVal);
      }
    };
  }

  function setPrimaryCTA(label, onClick, disabled) {
    const slot = $("topbar-primary-slot");
    clearEl(slot);
    if (!label) return;
    const btn = el("button", "btn btn-primary btn-sm", label);
    btn.type = "button";
    btn.disabled = Boolean(disabled);
    if (!disabled && typeof onClick === "function") {
      btn.addEventListener("click", onClick);
    }
    slot.appendChild(btn);
  }

  // ===== 导航与登录状态切换 =====
  function closeMobileSidebar() {
    $("sidebar").classList.remove("open");
    setHidden($("sidebar-backdrop"), true);
  }

  function openMobileSidebar() {
    $("sidebar").classList.add("open");
    setHidden($("sidebar-backdrop"), false);
  }

  function createSvgEl(tag, attrs) {
    const node = document.createElementNS("http://www.w3.org/2000/svg", tag);
    Object.keys(attrs || {}).forEach(function (k) {
      node.setAttribute(k, String(attrs[k]));
    });
    return node;
  }

  function createNavIcon(name) {
    const svg = createSvgEl("svg", {
      viewBox: "0 0 16 16",
      fill: "none",
      stroke: "currentColor",
      "stroke-width": "1.5",
      "stroke-linecap": "round",
      "stroke-linejoin": "round",
      class: "nav-icon",
      "aria-hidden": "true"
    });
    if (name === "grid") {
      svg.appendChild(createSvgEl("rect", { x: 2, y: 2, width: 5, height: 5, rx: 1 }));
      svg.appendChild(createSvgEl("rect", { x: 9, y: 2, width: 5, height: 5, rx: 1 }));
      svg.appendChild(createSvgEl("rect", { x: 2, y: 9, width: 5, height: 5, rx: 1 }));
      svg.appendChild(createSvgEl("rect", { x: 9, y: 9, width: 5, height: 5, rx: 1 }));
    } else if (name === "route") {
      svg.appendChild(createSvgEl("circle", { cx: 3.5, cy: 4, r: 1.5 }));
      svg.appendChild(createSvgEl("circle", { cx: 12.5, cy: 12, r: 1.5 }));
      svg.appendChild(createSvgEl("path", { d: "M5 4h3.5a2 2 0 0 1 2 2v4a2 2 0 0 0 2 2" }));
      svg.appendChild(createSvgEl("path", { d: "M3.5 5.5v6.5" }));
    } else if (name === "blocks") {
      svg.appendChild(createSvgEl("path", { d: "M8 2 13.5 5v6L8 14 2.5 11V5L8 2z" }));
      svg.appendChild(createSvgEl("path", { d: "M2.5 5 8 8l5.5-3" }));
      svg.appendChild(createSvgEl("path", { d: "M8 8v6" }));
    } else if (name === "shield") {
      svg.appendChild(createSvgEl("path", { d: "M8 2 13 4.2v3.6c0 3.2-2.1 5.6-5 6.4-2.9-.8-5-3.2-5-6.4V4.2L8 2z" }));
    } else {
      svg.appendChild(createSvgEl("path", { d: "M2 9h2.5l1.8-4.5 2.4 7 1.8-3.5H14" }));
    }
    return svg;
  }

  function createChevronIcon() {
    const svg = createSvgEl("svg", {
      viewBox: "0 0 16 16",
      fill: "none",
      stroke: "currentColor",
      "stroke-width": "1.6",
      "stroke-linecap": "round",
      "stroke-linejoin": "round",
      class: "nav-chevron",
      "aria-hidden": "true"
    });
    svg.appendChild(createSvgEl("path", { d: "M6 4l4 4-4 4" }));
    return svg;
  }

  function isNavChildActive(child) {
    if (child.tab !== state.activeTab) return false;
    if (child.subTab) return state.subTab[child.tab] === child.subTab;
    return true;
  }

  function findActiveNavLocation() {
    const tree = activeNavTree();
    for (let i = 0; i < tree.length; i += 1) {
      const grp = tree[i];
      if (!grp.children && grp.tab === state.activeTab) {
        return { parent: grp, child: null };
      }
      if (grp.children) {
        for (let j = 0; j < grp.children.length; j += 1) {
          if (isNavChildActive(grp.children[j])) {
            return { parent: grp, child: grp.children[j] };
          }
        }
      }
    }
    return { parent: tree[0], child: null };
  }

  function syncPageHeadingAndNav() {
    const loc = findActiveNavLocation();
    if (loc.parent && loc.parent.children) {
      state.expandedGroups[loc.parent.id] = true;
    }
    const parentEl = $("page-parent");
    const sepEl = $("page-sep");
    const titleEl = $("page-title");
    if (loc.child) {
      if (parentEl) {
        parentEl.textContent = loc.parent.label;
        setHidden(parentEl, false);
      }
      if (sepEl) setHidden(sepEl, false);
      if (titleEl) titleEl.textContent = loc.child.label;
    } else {
      if (parentEl) {
        parentEl.textContent = "";
        setHidden(parentEl, true);
      }
      if (sepEl) setHidden(sepEl, true);
      if (titleEl) titleEl.textContent = loc.parent.label;
    }
    renderSidebar();
  }

  function renderSidebar() {
    const nav = $("nav-tabs");
    clearEl(nav);

    activeNavTree().forEach(function (grp) {
      const groupBox = el("div", "nav-group");

      if (!grp.children) {
        const isAct = state.activeTab === grp.tab;
        const btn = el("button", "nav-primary" + (isAct ? " active" : ""));
        btn.type = "button";
        btn.dataset.tab = grp.tab;
        const left = el("span", "nav-primary-left");
        left.appendChild(createNavIcon(grp.icon));
        left.appendChild(el("span", "", grp.label));
        btn.appendChild(left);
        btn.addEventListener("click", function () {
          closeMobileSidebar();
          selectTab(grp.tab);
        });
        groupBox.appendChild(btn);
        nav.appendChild(groupBox);
        return;
      }

      const hasActiveChild = grp.children.some(isNavChildActive);
      const isExpanded = Boolean(state.expandedGroups[grp.id]);
      const parentBtn = el(
        "button",
        "nav-primary" + (isExpanded ? " expanded" : "") + (hasActiveChild ? " has-active" : "")
      );
      parentBtn.type = "button";
      parentBtn.setAttribute("aria-expanded", String(isExpanded));
      const left = el("span", "nav-primary-left");
      left.appendChild(createNavIcon(grp.icon));
      left.appendChild(el("span", "", grp.label));
      parentBtn.appendChild(left);
      parentBtn.appendChild(createChevronIcon());

      parentBtn.addEventListener("click", function () {
        state.expandedGroups[grp.id] = !state.expandedGroups[grp.id];
        renderSidebar();
      });
      groupBox.appendChild(parentBtn);

      const childList = el("div", "nav-children" + (isExpanded ? "" : " hidden"));
      grp.children.forEach(function (child) {
        const active = isNavChildActive(child);
        const subBtn = el("button", "nav-sub-item" + (active ? " active" : ""), child.label);
        subBtn.type = "button";
        subBtn.dataset.tab = child.tab;
        if (child.subTab) subBtn.dataset.subtab = child.subTab;
        subBtn.addEventListener("click", function () {
          closeMobileSidebar();
          selectTab(child.tab, child.subTab);
        });
        childList.appendChild(subBtn);
      });
      groupBox.appendChild(childList);
      nav.appendChild(groupBox);
    });
  }

  function enterLoginView(errorMsg) {
    state.session = null;
    volatileLoginKey = "";
    closeDrawer();
    setHidden($("app-shell"), true);
    setHidden($("login-view"), false);
    const errBox = $("login-error");
    if (errorMsg) {
      errBox.textContent = errorMsg;
      setHidden(errBox, false);
    } else {
      errBox.textContent = "";
      setHidden(errBox, true);
    }
  }

  function enterAppView(sessionInfo) {
    state.session = sessionInfo;
    setHidden($("login-view"), true);
    setHidden($("app-shell"), false);
    $("session-subject").textContent = sessionInfo.subject_id || "user";
    $("session-role").textContent = ROLE_LABELS[sessionInfo.role] || sessionInfo.role || "-";
    $("session-tenant").textContent = "租户范围: " + (sessionInfo.tenant_id || "全局");
    if (sessionInfo.role === "caller") {
      if (!String(state.activeTab || "").startsWith("self-")) {
        state.activeTab = "self-overview";
      }
    } else if (String(state.activeTab || "").startsWith("self-")) {
      state.activeTab = "overview";
    }
    renderSidebar();
    selectTab(state.activeTab || (sessionInfo.role === "caller" ? "self-overview" : "overview"));
  }

  async function selectTab(tabId, subTabId) {
    state.activeTab = tabId;
    if (subTabId) {
      state.subTab[tabId] = subTabId;
    }
    setPrimaryCTA(null);
    syncPageHeadingAndNav();
    await loadCurrentTab();
  }

  async function loadCurrentTab() {
    const content = $("page-content");
    clearEl(content);
    content.appendChild(el("div", "panel muted", "正在加载数据..."));

    try {
      switch (state.activeTab) {
        case "self-overview":
          await renderSelfOverview();
          break;
        case "self-models":
          await renderSelfModels();
          break;
        case "self-keys":
          await renderSelfKeys();
          break;
        case "self-usage":
          await renderSelfUsage();
          break;
        case "overview":
          await renderOverview();
          break;
        case "models":
          await renderModels();
          break;
        case "components":
          await renderComponents();
          break;
        case "pipelines":
          await renderPipelines();
          break;
        case "tenants":
          await renderTenants();
          break;
        case "usage":
          await renderUsage();
          break;
        case "traces":
          await renderTraces();
          break;
        case "cluster":
          await renderCluster();
          break;
        default:
          await renderOverview();
      }
    } catch (err) {
      clearEl(content);
      const box = el("div", "alert alert-danger", "加载失败: " + (err && err.message ? err.message : String(err)));
      content.appendChild(box);
    }
  }

  // ===== 1. 概览 + 在线调试 Playground 抽屉 =====
  async function renderOverview() {
    const [ov, modelsRes, auditRes] = await Promise.all([
      apiFetch("/api/v1/overview"),
      apiFetch("/api/v1/models").catch(function () { return { models: [] }; }),
      apiFetch("/api/v1/audit")
    ]);
    state.overview = ov;
    state.models = (modelsRes && modelsRes.models) || [];
    state.auditEvents = auditRes.events || [];

    setPrimaryCTA("调试对话", openPlaygroundDrawer);

    const content = $("page-content");
    clearEl(content);

    const pendingReconcile = Number(ov.pending_reconcile || 0);
    content.appendChild(buildMetricStrip([
      {
        label: "已接入模型",
        value: String(state.models.length),
        note: "已配置的逻辑模型与上游渠道"
      },
      {
        label: "活跃线路",
        value: String(ov.pipeline_count || 0),
        note: "正在提供路由与治理的 Pipeline"
      },
      {
        label: "运行状态",
        value: pendingReconcile > 0 ? ("待对账 " + pendingReconcile) : "运行正常",
        note: pendingReconcile > 0 ? "可在用量与成本页面核查" : ("近期审计记录 " + state.auditEvents.length + " 条")
      }
    ]));

    const quickGrid = el("div", "quick-grid");
    [
      { title: "模型与渠道", desc: "管理逻辑模型映射、上游渠道与权重", fn: function () { selectTab("models"); } },
      { title: "组件扩展", desc: "挂载、配置与管理治理插件实例", fn: function () { selectTab("components", "market"); } },
      { title: "Pipeline 编排", desc: "编排处理链路顺序与线路授权", fn: function () { selectTab("pipelines"); } },
      { title: "权限与密钥", desc: "签发调用方 API Key 与配置租户", fn: function () { selectTab("tenants", "keys"); } }
    ].forEach(function (it) {
      const tile = el("button", "quick-tile");
      tile.type = "button";
      tile.appendChild(el("div", "quick-tile-title", it.title));
      tile.appendChild(el("div", "quick-tile-desc", it.desc));
      tile.addEventListener("click", it.fn);
      quickGrid.appendChild(tile);
    });
    content.appendChild(quickGrid);

    const recentPanel = el("div", "panel");
    const rHeader = el("div", "panel-header");
    rHeader.appendChild(el("h3", "panel-title", "最近动态"));
    const viewAllBtn = el("button", "btn btn-secondary btn-sm", "查看全部追踪");
    viewAllBtn.type = "button";
    viewAllBtn.addEventListener("click", function () { selectTab("traces"); });
    rHeader.appendChild(viewAllBtn);
    recentPanel.appendChild(rHeader);

    const recent = state.auditEvents.slice(-5).reverse();
    const rows = recent.map(function (ev) {
      const ok = !ev.error_code && ev.outcome !== "error" && ev.outcome !== "blocked";
      return {
        onClick: ev.request_id ? function () { openTraceTimelineDrawer(ev.request_id, null); } : null,
        cells: [
          el("span", "num text-sm muted", formatTime(ev.timestamp)),
          el("span", "mono", (ev.model || "-") + " / " + (ev.channel || "-")),
          ev.event_type || "-",
          buildStatusTag(ev.error_code || ev.outcome || "ok", ok ? "ok" : "danger")
        ]
      };
    });
    recentPanel.appendChild(buildTable(["时间", "模型 / 渠道", "事件类型", "状态"], rows, {
      emptyText: "暂无近期动态，可通过右上角「调试对话」发起一次测试请求。"
    }));
    content.appendChild(recentPanel);
  }

  function openPlaygroundDrawer(prefillModel) {
    openDrawer({
      title: "在线调试 Playground",
      subtitle: "直接调用网关数据面 POST /v1/chat/completions 进行真实端到端联调",
      renderBody: function (body) {
        const keyInput = el("input");
        keyInput.type = "text";
        keyInput.value = volatileLoginKey || "gw-demo-key";
        keyInput.placeholder = "调用方 API Key（如 gw-demo-key 或新签发的 gw-sk-...）";

        const modelInput = el("input");
        modelInput.type = "text";
        modelInput.value = (typeof prefillModel === "string" && prefillModel) ? prefillModel : "gpt-4o-mini";
        modelInput.placeholder = "如 gpt-4o-mini 或 gpt-mock";

        const sysInput = el("input");
        sysInput.type = "text";
        sysInput.placeholder = "可选 System Prompt";

        const promptArea = el("textarea");
        promptArea.rows = 4;
        promptArea.value = "你好，请简要确认 LLM Gateway 路由工作正常。";

        body.appendChild(buildFormField("调用方 API Key (Bearer Token)", keyInput, "数据面鉴权凭证，默认演示调用 Key 为 gw-demo-key（不持久化存储）。"));
        body.appendChild(buildFormField("目标模型 (Model)", modelInput));
        body.appendChild(buildFormField("System Prompt（可选）", sysInput));
        body.appendChild(buildFormField("用户消息 (User Message)", promptArea));

        const resultBox = el("div", "hidden");
        const runBtn = el("button", "btn btn-primary", "发送测试请求");
        runBtn.type = "button";

        runBtn.addEventListener("click", async function () {
          const callerKey = keyInput.value.trim();
          const model = modelInput.value.trim();
          const userText = promptArea.value.trim();
          if (!callerKey || !model || !userText) {
            showToast("请填写调用方 API Key、模型和消息内容", "warn");
            return;
          }
          const messages = [];
          if (sysInput.value.trim()) {
            messages.push({ role: "system", content: sysInput.value.trim() });
          }
          messages.push({ role: "user", content: userText });

          runBtn.disabled = true;
          runBtn.textContent = "请求发送中...";
          clearEl(resultBox);
          setHidden(resultBox, false);

          const started = performance.now();
          try {
            const res = await fetch("/v1/chat/completions", {
              method: "POST",
              headers: {
                "Content-Type": "application/json",
                "Authorization": "Bearer " + callerKey
              },
              body: JSON.stringify({ model: model, messages: messages, stream: false })
            });
            const latency = Math.round(performance.now() - started);
            const rawText = await res.text();
            let parsed = null;
            try {
              parsed = JSON.parse(rawText);
            } catch (_e) {
              parsed = null;
            }
            const statusBanner = el(
              "div",
              "alert " + (res.ok ? "alert-success" : "alert-danger"),
              "HTTP " + res.status + " · 耗时 " + latency + " ms"
            );
            resultBox.appendChild(statusBanner);

            if (parsed && parsed.choices && parsed.choices[0] && parsed.choices[0].message) {
              const replyPanel = el("div", "panel");
              replyPanel.appendChild(el("div", "kpi-label", "Assistant 回复"));
              replyPanel.appendChild(el("p", "", parsed.choices[0].message.content || "(空响应)"));
              resultBox.appendChild(replyPanel);
            }
            const pre = el("pre", "pre-box", parsed ? JSON.stringify(parsed, null, 2) : rawText);
            resultBox.appendChild(pre);
            if (res.ok && state.activeTab === "overview") {
              renderOverview();
            } else if (res.ok && state.activeTab === "self-overview") {
              renderSelfOverview();
            } else if (res.ok && state.activeTab === "self-usage") {
              renderSelfUsage();
            }
          } catch (err) {
            resultBox.appendChild(el("div", "alert alert-danger", "请求失败: " + (err.message || String(err))));
          } finally {
            runBtn.disabled = false;
            runBtn.textContent = "发送测试请求";
          }
        });

        body.appendChild(runBtn);
        body.appendChild(resultBox);
      }
    });
  }

  // ===== Caller 自助工作台 (4 个视图) =====
  async function copyTextWithToast(text, label) {
    try {
      if (navigator.clipboard && typeof navigator.clipboard.writeText === "function") {
        await navigator.clipboard.writeText(text);
        showToast((label || "内容") + "已复制到剪贴板", "success");
        return;
      }
    } catch (_e) {
      // ignore and fall through
    }
    showToast("当前浏览器上下文不支持一键复制，请手动选择文本复制", "info");
  }

  function formatBudgetUSD(microUSD) {
    const n = Number(microUSD || 0);
    if (!n) return "不限";
    return "$" + (n / 1000000).toFixed(2);
  }

  async function renderSelfOverview() {
    const prof = await apiFetch("/api/v1/self/profile");
    const ident = prof.identity || {};
    const models = prof.models || [];
    const summary = prof.summary || {};
    const quota = prof.tenant_quota || {};
    const groups = prof.groups || [];
    const firstModel = models.length > 0 ? models[0].logical_model : "gpt-4o-mini";

    setPrimaryCTA("调试对话", function () {
      openPlaygroundDrawer(firstModel);
    });

    const content = $("page-content");
    clearEl(content);

    content.appendChild(buildMetricStrip([
      {
        label: "可用模型",
        value: String(models.length),
        note: "当前账号与分组授权的可调用模型"
      },
      {
        label: "有效 API Keys",
        value: String(summary.active_keys || 0),
        note: summary.revoked_keys ? ("已吊销 " + summary.revoked_keys + " 个") : "个人自助密钥正常"
      },
      {
        label: "个人累计调用",
        value: String(summary.total_attempts || 0),
        note: "成功结算 " + (summary.settled_attempts || 0) + " 次"
      },
      {
        label: "个人 Token 消耗",
        value: String(summary.total_tokens || 0),
        note: "输入 " + (summary.prompt_tokens || 0) + " / 输出 " + (summary.completion_tokens || 0)
      }
    ]));

    const infoPanel = el("div", "panel");
    const infoHead = el("div", "panel-header");
    infoHead.appendChild(el("h3", "panel-title", "账号信息与接入配置"));
    const baseUrl = window.location.origin + "/v1";
    const copyBaseBtn = el("button", "btn btn-secondary btn-sm", "复制 Base URL");
    copyBaseBtn.type = "button";
    copyBaseBtn.addEventListener("click", function () {
      copyTextWithToast(baseUrl, "Base URL");
    });
    infoHead.appendChild(copyBaseBtn);
    infoPanel.appendChild(infoHead);

    const kv = el("div", "kv-grid");
    const groupText = groups.length > 0
      ? groups.map(function (g) { return g.name ? (g.name + " (" + g.id + ")") : g.id; }).join("、")
      : (ident.group_ids && ident.group_ids.length ? ident.group_ids.join("、") : "默认分组");
    const quotaText = [
      "RPM: " + (quota.rpm_limit || "不限"),
      "TPM: " + (quota.tpm_limit || "不限"),
      "并发: " + (quota.concurrency_limit || "不限"),
      "日预算: " + formatBudgetUSD(quota.daily_budget_micro_usd)
    ].join("  ·  ");

    [
      ["OpenAI Base URL", baseUrl],
      ["当前身份", (ident.subject_id || "-") + "  (" + (ident.api_key_id || "-") + ")"],
      ["所属租户 / 分组", (ident.tenant_id || "-") + " / " + groupText],
      ["默认处理线路", ident.default_pipeline_id || "系统默认"],
      ["租户配额策略", quotaText]
    ].forEach(function (pair) {
      kv.appendChild(el("div", "kv-label", pair[0]));
      kv.appendChild(el("div", "mono", pair[1]));
    });
    infoPanel.appendChild(kv);

    const snippet = [
      "curl -s " + baseUrl + "/chat/completions \\",
      "  -H \"Content-Type: application/json\" \\",
      "  -H \"Authorization: Bearer <YOUR_API_KEY>\" \\",
      "  -d '{\"model\":\"" + firstModel + "\",\"messages\":[{\"role\":\"user\",\"content\":\"你好\"}]}'"
    ].join("\n");
    const codeWrap = el("div", "stack-sm");
    codeWrap.style.marginTop = "14px";
    const codeHead = el("div", "row-between");
    codeHead.appendChild(el("span", "text-sm muted", "快速调用示例 (OpenAI SDK / curl 兼容)"));
    const copyCurlBtn = el("button", "btn btn-secondary btn-sm", "复制命令");
    copyCurlBtn.type = "button";
    copyCurlBtn.addEventListener("click", function () {
      copyTextWithToast(snippet, "curl 调用示例");
    });
    codeHead.appendChild(copyCurlBtn);
    codeWrap.appendChild(codeHead);
    codeWrap.appendChild(el("pre", "pre-box", snippet));
    infoPanel.appendChild(codeWrap);
    content.appendChild(infoPanel);

    const quickGrid = el("div", "quick-grid");
    [
      { title: "可用模型列表", desc: "查看授权模型与参考费率，直接发起对话试调", fn: function () { selectTab("self-models"); } },
      { title: "管理我的 API Keys", desc: "自主创建个人子密钥或立即吊销泄露密钥", fn: function () { selectTab("self-keys"); } },
      { title: "个人用量统计", desc: "按模型与个人密钥核查请求记录与 Token 消耗", fn: function () { selectTab("self-usage"); } },
      { title: "在线调试 Playground", desc: "免写代码直接测试当前路由与模型回复", fn: function () { openPlaygroundDrawer(firstModel); } }
    ].forEach(function (it) {
      const tile = el("button", "quick-tile");
      tile.type = "button";
      tile.appendChild(el("div", "quick-tile-title", it.title));
      tile.appendChild(el("div", "quick-tile-desc", it.desc));
      tile.addEventListener("click", it.fn);
      quickGrid.appendChild(tile);
    });
    content.appendChild(quickGrid);
  }

  async function renderSelfModels() {
    const prof = await apiFetch("/api/v1/self/profile");
    const models = prof.models || [];
    const content = $("page-content");
    clearEl(content);

    setPrimaryCTA("调试对话", function () {
      openPlaygroundDrawer(models.length > 0 ? models[0].logical_model : "gpt-4o-mini");
    });

    const panel = el("div", "panel");
    const head = el("div", "panel-header");
    head.appendChild(el("h3", "panel-title", "已授权可用模型 (" + models.length + ")"));
    head.appendChild(el("span", "text-sm muted", "仅展示当前账号授权的逻辑模型与计费参考，屏蔽底层渠道凭证与内部地址"));
    panel.appendChild(head);

    const rows = models.map(function (m) {
      const testBtn = el("button", "btn btn-secondary btn-sm", "试一试");
      testBtn.type = "button";
      testBtn.addEventListener("click", function () {
        openPlaygroundDrawer(m.logical_model);
      });
      return {
        cells: [
          el("span", "mono", m.logical_model || "-"),
          m.provider || "-",
          buildStatusTag(m.strategy || "catalog", "neutral"),
          el("span", "num", m.cost_per_1k_tokens ? ("$" + Number(m.cost_per_1k_tokens).toFixed(4)) : "-"),
          testBtn
        ]
      };
    });
    panel.appendChild(buildTable(["逻辑模型", "Provider", "路由策略", "参考单价 ($/1K)", "操作"], rows, {
      emptyText: "当前账号暂无授权模型，请联系管理员在模型目录或用户分组中配置。"
    }));
    content.appendChild(panel);
  }

  function openSelfCreateKeyDrawer() {
    openDrawer({
      title: "创建个人 API Key",
      subtitle: "新 Key 将严格继承当前账号的租户、分组与模型授权范围，明文仅展示一次",
      renderBody: function (body) {
        const idInput = el("input");
        idInput.type = "text";
        idInput.placeholder = "可选自定义 ID（如 key-dev-laptop，留空自动生成）";
        body.appendChild(buildFormField("密钥 ID（可选）", idInput, "仅用于标识用途，不能包含空格。"));

        const errBox = el("div", "alert alert-danger hidden");
        const revealBox = el("div", "secret-reveal-box hidden");
        const createBtn = el("button", "btn btn-primary", "确认生成 API Key");
        createBtn.type = "button";

        createBtn.addEventListener("click", async function () {
          setHidden(errBox, true);
          createBtn.disabled = true;
          createBtn.textContent = "生成中...";
          try {
            const res = await apiFetch("/api/v1/self/keys/create", {
              method: "POST",
              json: { id: idInput.value.trim() }
            });
            clearEl(revealBox);
            revealBox.appendChild(el("div", "kpi-label", "已生成密钥（仅展示这一次，请立即保存）"));
            const keyPre = el("pre", "pre-box", res.api_key || "");
            revealBox.appendChild(keyPre);
            const copyBtn = el("button", "btn btn-secondary btn-sm", "复制明文 Key");
            copyBtn.type = "button";
            copyBtn.addEventListener("click", function () {
              copyTextWithToast(res.api_key || "", "API Key");
            });
            revealBox.appendChild(copyBtn);
            setHidden(revealBox, false);
            volatileLoginKey = res.api_key || volatileLoginKey;
            showToast("个人 Key " + res.key_id + " 已创建", "success");
            renderSelfKeys();
          } catch (err) {
            errBox.textContent = err.message || String(err);
            setHidden(errBox, false);
          } finally {
            createBtn.disabled = false;
            createBtn.textContent = "确认生成 API Key";
          }
        });

        body.appendChild(createBtn);
        body.appendChild(errBox);
        body.appendChild(revealBox);
      }
    });
  }

  async function renderSelfKeys() {
    const res = await apiFetch("/api/v1/self/keys");
    const keys = res.api_keys || [];
    const maxKeys = res.max_active_keys || 10;
    const activeCount = keys.filter(function (k) { return !k.revoked; }).length;

    setPrimaryCTA("创建新 Key", openSelfCreateKeyDrawer);

    const content = $("page-content");
    clearEl(content);

    const panel = el("div", "panel");
    const head = el("div", "panel-header");
    head.appendChild(el("h3", "panel-title", "我的 API Keys（有效 " + activeCount + " / 上限 " + maxKeys + "）"));
    head.appendChild(el("span", "text-sm muted", "可自助轮换个人密钥；吊销当前登录密钥会立即使当前会话与在途请求失效"));
    panel.appendChild(head);

    const rows = keys.map(function (k) {
      const statusWrap = el("div", "row-actions");
      statusWrap.appendChild(buildStatusTag(k.revoked ? "已吊销" : "有效", k.revoked ? "danger" : "ok"));
      if (k.is_current) {
        statusWrap.appendChild(buildStatusTag("当前会话", "info"));
      }
      const revokeBtn = el("button", "btn btn-danger btn-sm", "吊销");
      revokeBtn.type = "button";
      revokeBtn.disabled = Boolean(k.revoked);
      revokeBtn.addEventListener("click", async function () {
        const msg = k.is_current
          ? ("确认吊销当前正在使用的密钥 " + k.id + "？吊销后将立即退出登录。")
          : ("确认吊销个人密钥 " + k.id + "？吊销后所有使用该密钥的请求将被立即拒绝。");
        const ok = await showConfirm({
          title: "吊销个人 API Key",
          message: msg,
          confirmText: "确认吊销",
          danger: true
        });
        if (!ok) return;
        try {
          const out = await apiFetch("/api/v1/self/keys/revoke", {
            method: "POST",
            json: { key_id: k.id }
          });
          showToast("密钥 " + k.id + " 已吊销", "success");
          if (out && out.self_revoked) {
            enterLoginView("当前使用的 API Key 已被吊销，请使用新密钥重新登录。");
            return;
          }
          renderSelfKeys();
        } catch (err) {
          showToast("吊销失败: " + (err.message || String(err)), "danger");
        }
      });

      return {
        cells: [
          el("span", "mono", k.id || "-"),
          statusWrap,
          (k.group_ids && k.group_ids.length) ? k.group_ids.join(", ") : "-",
          k.default_pipeline_id || "默认",
          revokeBtn
        ]
      };
    });

    panel.appendChild(buildTable(["Key ID", "状态", "所属分组", "默认线路", "操作"], rows, {
      emptyText: "暂无个人 API Key。"
    }));
    content.appendChild(panel);
  }

  async function renderSelfUsage() {
    const res = await apiFetch("/api/v1/self/usage");
    const summary = res.summary || {};
    const byModel = res.by_model || [];
    const attempts = res.attempts || [];

    setPrimaryCTA("刷新用量", renderSelfUsage);

    const content = $("page-content");
    clearEl(content);

    content.appendChild(buildMetricStrip([
      { label: "累计调用", value: String(summary.total_attempts || 0), note: "仅统计本人名下 API Keys" },
      { label: "成功结算", value: String(summary.settled_attempts || 0), note: "正常完成计费的请求" },
      { label: "失败 / 拦截", value: String(summary.failed_attempts || 0), note: "含风控拦截或上游异常" },
      {
        label: "累计 Tokens",
        value: String(summary.total_tokens || 0),
        note: "Prompt " + (summary.prompt_tokens || 0) + " · Completion " + (summary.completion_tokens || 0) + " · Cached " + (summary.cached_tokens || 0)
      }
    ]));

    const modelPanel = el("div", "panel");
    const mh = el("div", "panel-header");
    mh.appendChild(el("h3", "panel-title", "按模型用量分布"));
    modelPanel.appendChild(mh);
    const modelRows = byModel.map(function (m) {
      return {
        cells: [
          el("span", "mono", m.model || "-"),
          el("span", "num", String(m.attempts || 0)),
          el("span", "num", String(m.prompt_tokens || 0)),
          el("span", "num", String(m.completion_tokens || 0)),
          el("span", "num", String(m.cached_tokens || 0)),
          el("span", "num", String(m.total_tokens || 0))
        ]
      };
    });
    modelPanel.appendChild(buildTable(["模型", "调用次数", "输入 Tokens", "输出 Tokens", "缓存命中", "合计 Tokens"], modelRows, {
      emptyText: "暂无模型用量记录。"
    }));
    content.appendChild(modelPanel);

    const attPanel = el("div", "panel");
    const ah = el("div", "panel-header");
    ah.appendChild(el("h3", "panel-title", "个人近期调用记录 (" + attempts.length + ")"));
    attPanel.appendChild(ah);
    const attRows = attempts.map(function (a) {
      const isOk = a.outcome === "success" || (!a.error_code && a.status === "settled");
      return {
        cells: [
          el("span", "num text-sm muted", formatTime(a.created_at)),
          el("span", "mono", a.logical_model || "-"),
          el("span", "mono text-sm", a.api_key_id || "-"),
          el("span", "num", String(a.total_tokens || 0)),
          buildStatusTag(a.error_code || a.outcome || a.status || "-", isOk ? "ok" : "danger")
        ]
      };
    });
    attPanel.appendChild(buildTable(["时间", "模型", "API Key ID", "Tokens", "状态"], attRows, {
      emptyText: "暂无个人调用记录，可通过右上角「调试对话」发起请求。"
    }));
    content.appendChild(attPanel);
  }

  // ===== 2. 模型与渠道 (完整 CRUD) =====
  let modelsSearchQuery = "";
  let modelsPipelineFilter = "";

  async function renderModels() {
    const reqs = [
      apiFetch("/api/v1/models"),
      apiFetch("/api/v1/pipelines"),
      apiFetch("/api/v1/credentials"),
      apiFetch("/api/v1/tenants")
    ];
    if (isPlatformAdmin()) {
      reqs.push(apiFetch("/api/v1/config/active"));
    }
    const results = await Promise.all(reqs);
    state.models = results[0].models || [];
    state.pipelinesData = results[1];
    state.credentials = results[2].credentials || [];
    state.tenantsData = results[3];
    if (results[4]) {
      state.activeConfig = results[4].config;
    }

    setPrimaryCTA("+ 新增模型渠道", function () {
      openModelDrawer(null);
    }, !isPlatformAdmin());

    const content = $("page-content");
    clearEl(content);

    if (!isPlatformAdmin()) {
      content.appendChild(el("div", "alert alert-info", "当前为租户管理员视角，仅展示授权范围内的模型与渠道；平台管理员可执行增删改操作。"));
    }

    const filterBar = el("div", "filter-bar");
    const leftGrp = el("div", "toolbar-group");

    const searchInput = el("input", "search-input");
    searchInput.type = "text";
    searchInput.placeholder = "搜索模型、渠道或 Provider";
    searchInput.value = modelsSearchQuery;
    searchInput.addEventListener("input", function () {
      modelsSearchQuery = searchInput.value;
      updateModelsTable();
    });

    const pipeSel = el("select", "select-inline");
    const allOpt = el("option", "", "全部 Pipeline");
    allOpt.value = "";
    pipeSel.appendChild(allOpt);
    (state.pipelinesData.chains || []).forEach(function (ch) {
      const opt = el("option", "", ch.pipeline_id);
      opt.value = ch.pipeline_id;
      pipeSel.appendChild(opt);
    });
    pipeSel.value = modelsPipelineFilter;
    pipeSel.addEventListener("change", function () {
      modelsPipelineFilter = pipeSel.value;
      updateModelsTable();
    });

    leftGrp.appendChild(searchInput);
    leftGrp.appendChild(pipeSel);
    filterBar.appendChild(leftGrp);
    content.appendChild(filterBar);

    const tablePanel = el("div", "panel");
    content.appendChild(tablePanel);

    function updateModelsTable() {
      clearEl(tablePanel);
      const q = modelsSearchQuery.trim().toLowerCase();
      const filtered = state.models.filter(function (m) {
        if (modelsPipelineFilter) {
          if (m.scope === "global") {
            const ps = m.pipelines || [];
            if (ps.length > 0 && !ps.includes("*") && !ps.includes(modelsPipelineFilter)) {
              return false;
            }
          } else if (m.pipeline_id !== modelsPipelineFilter) {
            return false;
          }
        }
        if (!q) return true;
        return [
          m.logical_model, m.target_model, m.channel, m.provider,
          m.endpoint_url, m.pipeline_id, (m.pipelines || []).join(",")
        ].some(function (v) { return String(v || "").toLowerCase().includes(q); });
      });

      const rows = filtered.map(function (m) {
        const actionCell = el("div", "row-actions");
        if (isPlatformAdmin()) {
          const editBtn = el("button", "btn btn-secondary btn-sm", "编辑");
          editBtn.type = "button";
          editBtn.addEventListener("click", function () { openModelDrawer(m); });

          const delBtn = el("button", "btn btn-danger-outline btn-sm", "删除");
          delBtn.type = "button";
          delBtn.addEventListener("click", function () { confirmDeleteModelRoute(m); });

          actionCell.appendChild(editBtn);
          actionCell.appendChild(delBtn);
        } else {
          actionCell.appendChild(el("span", "muted text-sm", "只读"));
        }

        const modelCell = el("div", "cell-stack");
        modelCell.appendChild(el("span", "mono", m.logical_model || "-"));
        if (m.target_model && m.target_model !== m.logical_model) {
          modelCell.appendChild(el("span", "text-sm muted mono", "→ " + m.target_model));
        }

        const channelCell = el("div", "cell-stack");
        channelCell.appendChild(el("span", "mono", m.channel || "-"));
        channelCell.appendChild(el("span", "text-sm muted", m.provider || "-"));

        const endpointCell = el("div", "cell-ellipsis mono text-sm muted", m.endpoint_url || "-");
        if (m.endpoint_url) endpointCell.title = m.endpoint_url;

        let scopeText = "全局";
        if (m.scope === "global") {
          const ps = (m.pipelines || []).filter(function (x) { return x && x !== "*"; });
          if (ps.length > 0 && !(m.pipelines || []).includes("*")) {
            scopeText = ps.join(", ");
          }
        } else {
          scopeText = m.pipeline_id || "-";
        }

        return [
          modelCell,
          channelCell,
          el("span", "text-sm", m.strategy || "-"),
          endpointCell,
          el("span", "text-sm muted", scopeText),
          actionCell
        ];
      });

      tablePanel.appendChild(buildTable(
        ["模型", "渠道 / Provider", "策略", "Endpoint", "生效范围", "操作"],
        rows,
        { emptyText: "没有匹配条件的模型路由条目。" }
      ));
    }

    updateModelsTable();
  }

  function findRouterCandidate(cfg, entry) {
    if (!cfg || !cfg.pipelines || !entry) return null;
    const pipe = cfg.pipelines.find(function (p) { return p.id === entry.pipeline_id; });
    if (!pipe) return null;
    const comp = (pipe.components || []).find(function (c) { return c.id === entry.router_id; });
    if (!comp || comp.type !== "router_catalog") return null;
    const list = (comp.config && comp.config.routes && comp.config.routes[entry.logical_model]) || [];
    return list.find(function (cand) {
      return cand.model === entry.target_model && cand.channel === entry.channel;
    }) || null;
  }

  function findCatalogEntry(cfg, entry) {
    if (!cfg || !entry) return null;
    return (cfg.model_catalog || []).find(function (c) {
      if (entry.id && c.id) return c.id === entry.id;
      return c.logical_model === entry.logical_model && c.model === entry.target_model && c.channel === entry.channel;
    }) || null;
  }

  function openModelDrawer(existing) {
    const isEdit = Boolean(existing);
    const isLocalLegacy = isEdit && existing.scope === "pipeline";
    const cfg = state.activeConfig;
    const pipelines = (cfg && cfg.pipelines) || [];
    const existingCand = isEdit
      ? (isLocalLegacy ? findRouterCandidate(cfg, existing) : findCatalogEntry(cfg, existing))
      : null;

    openDrawer({
      title: isEdit ? "编辑模型渠道" : "新增模型渠道（全局模型目录）",
      subtitle: isLocalLegacy
        ? ("更新局部路由: " + existing.pipeline_id + " / " + existing.router_id)
        : "维护全局模型渠道池；所有带 router_catalog 的 Pipeline 自动复用，也可限定仅部分 Pipeline 使用。",
      renderBody: function (body) {
        const pipeSel = el("select");
        const routerSel = el("select");
        if (isLocalLegacy) {
          pipelines.forEach(function (p) {
            const opt = el("option", "", p.id);
            opt.value = p.id;
            pipeSel.appendChild(opt);
          });
          pipeSel.value = existing.pipeline_id || "";
          pipeSel.disabled = true;

          const rOpt = el("option", "", existing.router_id || "");
          rOpt.value = existing.router_id || "";
          routerSel.appendChild(rOpt);
          routerSel.value = existing.router_id || "";
          routerSel.disabled = true;

          const legacyRow = el("div", "form-row-2");
          legacyRow.appendChild(buildFormField("所在 Pipeline (局部覆盖)", pipeSel));
          legacyRow.appendChild(buildFormField("路由组件", routerSel));
          body.appendChild(legacyRow);
        }

        let shareAllCheck = null;
        const scopedPipeChecks = [];
        if (!isLocalLegacy) {
          const curScopes = (isEdit && existing.pipelines) ? existing.pipelines.filter(function (x) { return x && x !== "*"; }) : [];
          const isAllPipes = !isEdit || curScopes.length === 0 || (existing.pipelines || []).includes("*");

          const scopeSection = el("div", "form-group");
          scopeSection.appendChild(el("label", "", "生效范围（允许哪些 Pipeline 调用）"));

          const allLabel = el("label", "checkbox-row");
          shareAllCheck = el("input");
          shareAllCheck.type = "checkbox";
          shareAllCheck.checked = isAllPipes;
          allLabel.appendChild(shareAllCheck);
          allLabel.appendChild(el("span", "", "全部 Pipeline 共享（所有 Pipeline 默认可用，无需逐条绑定）"));
          scopeSection.appendChild(allLabel);

          const pipePickWrap = el("div");
          pipelines.forEach(function (p) {
            const lbl = el("label", "checkbox-row");
            const chk = el("input");
            chk.type = "checkbox";
            chk.checked = !isAllPipes && curScopes.includes(p.id);
            lbl.appendChild(chk);
            lbl.appendChild(el("span", "mono", p.id));
            pipePickWrap.appendChild(lbl);
            scopedPipeChecks.push({ id: p.id, chk: chk });
          });

          function syncPipePickVisibility() {
            setHidden(pipePickWrap, Boolean(shareAllCheck.checked));
          }
          shareAllCheck.addEventListener("change", syncPipePickVisibility);
          syncPipePickVisibility();
          scopeSection.appendChild(pipePickWrap);
          body.appendChild(scopeSection);
        }

        const logicalInput = el("input");
        logicalInput.type = "text";
        logicalInput.value = isEdit ? (existing.logical_model || "") : "gpt-4o-mini";
        logicalInput.placeholder = "例如 gpt-4o-mini 或通配符 *";

        const targetInput = el("input");
        targetInput.type = "text";
        targetInput.value = isEdit ? (existing.target_model || "") : "gpt-4o-mini";

        const channelInput = el("input");
        channelInput.type = "text";
        channelInput.value = isEdit ? (existing.channel || "") : "openai-primary";

        const providerSel = el("select");
        ["openai", "anthropic", "mock-openai"].forEach(function (pv) {
          const opt = el("option", "", pv);
          opt.value = pv;
          providerSel.appendChild(opt);
        });
        providerSel.value = isEdit && existing.provider ? existing.provider : "openai";

        const endpointInput = el("input");
        endpointInput.type = "text";
        endpointInput.value = isEdit ? (existing.endpoint_url || "") : resolveDefaultEndpointURL();
        endpointInput.placeholder = "https://api.openai.com/v1/chat/completions";

        const credField = buildCredentialRefField({
          labelText: "上游凭证引用 (credential_ref)",
          initialValue: (existingCand && existingCand.credential_ref) || (existing && existing.credential_ref) || "mock-upstream-key",
          hintText: "从加密凭证库选择或现场新建；仅受信任 Transport 层解密并注入请求头。"
        });

        const priorityInput = el("input");
        priorityInput.type = "number";
        priorityInput.value = String((existingCand && existingCand.priority) || (existing && existing.priority) || 1);

        const weightInput = el("input");
        weightInput.type = "number";
        weightInput.value = String((existingCand && existingCand.weight) || (existing && existing.weight) || 10);

        const costInput = el("input");
        costInput.type = "number";
        costInput.step = "0.0001";
        costInput.value = String((existingCand && existingCand.cost_per_1k_tokens) || (existing && existing.cost_per_1k_tokens) || 0.002);

        const privLabel = el("label", "checkbox-row");
        const privCheck = el("input");
        privCheck.type = "checkbox";
        privCheck.checked = existingCand ? Boolean(existingCand.allow_private) : (existing ? Boolean(existing.allow_private) : true);
        privLabel.appendChild(privCheck);
        privLabel.appendChild(el("span", "", "允许访问私有网络 / Mock 地址 (allow_private)"));

        const errBox = el("div", "alert alert-danger hidden");

        const row2 = el("div", "form-row-2");
        row2.appendChild(buildFormField("逻辑模型名称 (入参 model)", logicalInput));
        row2.appendChild(buildFormField("上游目标模型 (target model)", targetInput));
        body.appendChild(row2);

        const row3 = el("div", "form-row-2");
        row3.appendChild(buildFormField("渠道标识 (channel)", channelInput));
        row3.appendChild(buildFormField("Provider 协议", providerSel));
        body.appendChild(row3);

        body.appendChild(buildFormField("上游 Endpoint URL", endpointInput));
        body.appendChild(credField.node);

        const row4 = el("div", "form-row-2");
        row4.appendChild(buildFormField("优先级 (priority)", priorityInput));
        row4.appendChild(buildFormField("权重 (weight)", weightInput));
        body.appendChild(row4);

        body.appendChild(buildFormField("每千 Token 参考成本 (USD)", costInput));
        body.appendChild(privLabel);
        body.appendChild(errBox);

        body._submitHandler = async function () {
          setHidden(errBox, true);
          const logical = logicalInput.value.trim();
          const target = targetInput.value.trim();
          const channel = channelInput.value.trim();
          const endpoint = endpointInput.value.trim();
          const credRef = credField.getValue();
          if (!logical || !target || !channel || !endpoint) {
            errBox.textContent = "逻辑模型、目标模型、渠道和 Endpoint 不能为空。";
            setHidden(errBox, false);
            return;
          }

          if (isLocalLegacy) {
            const pid = pipeSel.value;
            const rid = routerSel.value;
            const newCand = {
              model: target,
              channel: channel,
              provider: providerSel.value,
              endpoint_url: endpoint,
              credential_ref: credRef || "mock-upstream-key",
              allow_private: Boolean(privCheck.checked),
              priority: Number(priorityInput.value) || 1,
              weight: Number(weightInput.value) || 10,
              cost_per_1k_tokens: Number(costInput.value) || 0.002
            };
            await mutateAndPublishConfig(function (draft) {
              const p = (draft.pipelines || []).find(function (item) { return item.id === pid; });
              if (!p) throw new Error("Pipeline 不存在: " + pid);
              const comp = (p.components || []).find(function (c) { return c.id === rid; });
              if (!comp) throw new Error("路由组件不存在: " + rid);
              if (comp.type === "router_basic") {
                comp.config = Object.assign({}, comp.config || {}, newCand);
                return;
              }
              if (!comp.config) comp.config = {};
              if (!comp.config.routes) comp.config.routes = {};
              if (existing.logical_model && comp.config.routes[existing.logical_model]) {
                comp.config.routes[existing.logical_model] = comp.config.routes[existing.logical_model].filter(function (c) {
                  return !(c.model === existing.target_model && c.channel === existing.channel);
                });
                if (comp.config.routes[existing.logical_model].length === 0) delete comp.config.routes[existing.logical_model];
              }
              const targetList = comp.config.routes[logical] || [];
              const idx = targetList.findIndex(function (c) {
                return c.model === newCand.model && c.channel === newCand.channel;
              });
              if (idx >= 0) targetList[idx] = newCand;
              else targetList.push(newCand);
              comp.config.routes[logical] = targetList;
            }, "模型渠道已更新并发布生效");
          } else {
            let scopedPipelines = [];
            if (!shareAllCheck.checked) {
              scopedPipelines = scopedPipeChecks.filter(function (sp) { return sp.chk.checked; }).map(function (sp) { return sp.id; });
              if (scopedPipelines.length === 0) {
                errBox.textContent = "取消「全部 Pipeline 共享」时，请至少勾选一条生效 Pipeline。";
                setHidden(errBox, false);
                return;
              }
            }
            const catalogEntry = {
              id: (existingCand && existingCand.id) || (existing && existing.id) || ("cat-" + String(Date.now()).slice(-6)),
              logical_model: logical,
              model: target,
              channel: channel,
              provider: providerSel.value,
              endpoint_url: endpoint,
              credential_ref: credRef || "mock-upstream-key",
              allow_private: Boolean(privCheck.checked),
              priority: Number(priorityInput.value) || 1,
              weight: Number(weightInput.value) || 10,
              cost_per_1k_tokens: Number(costInput.value) || 0.002,
              pipelines: scopedPipelines
            };
            await mutateAndPublishConfig(function (draft) {
              if (!Array.isArray(draft.model_catalog)) draft.model_catalog = [];
              if (isEdit) {
                const idx = draft.model_catalog.findIndex(function (c) {
                  if (existing.id && c.id) return c.id === existing.id;
                  return c.logical_model === existing.logical_model && c.model === existing.target_model && c.channel === existing.channel;
                });
                if (idx >= 0) {
                  draft.model_catalog[idx] = catalogEntry;
                } else {
                  draft.model_catalog.push(catalogEntry);
                }
              } else {
                const dupIdx = draft.model_catalog.findIndex(function (c) {
                  return c.logical_model === catalogEntry.logical_model && c.model === catalogEntry.model && c.channel === catalogEntry.channel;
                });
                if (dupIdx >= 0) {
                  draft.model_catalog[dupIdx] = catalogEntry;
                } else {
                  draft.model_catalog.push(catalogEntry);
                }
              }
            }, isEdit ? "全局模型渠道已更新并发布生效" : "新模型渠道已加入全局目录并发布生效");
          }

          closeDrawer();
          await renderModels();
        };
      },
      renderFooter: function (footer) {
        const cancelBtn = el("button", "btn btn-secondary", "取消");
        cancelBtn.type = "button";
        cancelBtn.addEventListener("click", closeDrawer);

        const saveBtn = el("button", "btn btn-primary", "校验并发布生效");
        saveBtn.type = "button";
        saveBtn.addEventListener("click", async function () {
          const body = $("drawer-body");
          saveBtn.disabled = true;
          saveBtn.textContent = "发布中...";
          try {
            if (body._submitHandler) await body._submitHandler();
          } catch (err) {
            const errBox = body.querySelector(".alert-danger");
            if (errBox) {
              errBox.textContent = "发布失败: " + (err.message || String(err));
              setHidden(errBox, false);
            } else {
              showToast("发布失败: " + (err.message || String(err)), "error");
            }
          } finally {
            saveBtn.disabled = false;
            saveBtn.textContent = "校验并发布生效";
          }
        });
        footer.appendChild(cancelBtn);
        footer.appendChild(saveBtn);
      }
    });
  }

  async function confirmDeleteModelRoute(entry) {
    if (entry.strategy === "basic") {
      showToast("router_basic 为单路由基础组件，请在组件中心调整或替换为 router_catalog", "warn");
      return;
    }
    const targetDesc = entry.scope === "global"
      ? "全局模型目录"
      : (entry.pipeline_id + " / " + entry.router_id);
    const ok = await showConfirm({
      title: "删除模型路由渠道",
      message: "确定从「" + targetDesc + "」中移除逻辑模型「" + entry.logical_model + "」到渠道「" + entry.channel + "」的路由吗？",
      confirmText: "确认删除",
      danger: true
    });
    if (!ok) return;

    try {
      await mutateAndPublishConfig(function (draft) {
        if (entry.scope === "global") {
          draft.model_catalog = (draft.model_catalog || []).filter(function (c) {
            if (entry.id && c.id) return c.id !== entry.id;
            return !(c.logical_model === entry.logical_model && c.model === entry.target_model && c.channel === entry.channel);
          });
          return;
        }
        const p = (draft.pipelines || []).find(function (item) { return item.id === entry.pipeline_id; });
        if (!p) throw new Error("Pipeline 不存在");
        const comp = (p.components || []).find(function (c) { return c.id === entry.router_id; });
        if (!comp || !comp.config || !comp.config.routes) throw new Error("路由表不存在");
        const list = comp.config.routes[entry.logical_model] || [];
        const next = list.filter(function (c) {
          return !(c.model === entry.target_model && c.channel === entry.channel);
        });
        if (next.length === 0) {
          delete comp.config.routes[entry.logical_model];
        } else {
          comp.config.routes[entry.logical_model] = next;
        }
      }, "已移除该模型渠道并热更新快照");
      await renderModels();
    } catch (err) {
      showToast("删除失败: " + (err.message || String(err)), "error");
    }
  }

  // ===== 3. 组件中心 (已挂载实例表 + 宽插件市场卡片 + Schema 动态表单抽屉) =====
  let componentSearchQuery = "";
  let componentCategoryFilter = "全部";

  function categorizeComponent(desc) {
    const t = String((desc && desc.type) || "");
    if (t.includes("guard") || t.includes("moderation") || t.includes("pii") || t.includes("injection")) {
      return "安全治理";
    }
    if (t.includes("router") || t.includes("rate_limit") || t.includes("circuit") || t.includes("timeout")) {
      return "路由与弹性";
    }
    if (t.includes("quota") || t.includes("cost") || t.includes("token")) {
      return "计费与配额";
    }
    if (t.includes("cache") || t.includes("alias") || t.includes("format")) {
      return "缓存与转换";
    }
    return "其他扩展";
  }

  function summarizeConfig(cfgObj) {
    if (!cfgObj || Object.keys(cfgObj).length === 0) return "默认配置";
    const keys = Object.keys(cfgObj);
    const preview = keys.slice(0, 3).map(function (k) {
      const val = cfgObj[k];
      if (Array.isArray(val)) return k + ": [" + val.length + "]";
      if (val && typeof val === "object") return k + ": {...}";
      return k + ": " + String(val);
    }).join(" · ");
    return keys.length > 3 ? preview + " (+" + (keys.length - 3) + ")" : preview;
  }

  async function renderComponents() {
    const reqs = [
      apiFetch("/api/v1/components"),
      apiFetch("/api/v1/pipelines"),
      apiFetch("/api/v1/credentials"),
      apiFetch("/api/v1/tenants"),
      apiFetch("/api/v1/packages"),
      apiFetch("/api/v1/workers"),
      apiFetch("/api/v1/resources")
    ];
    if (isPlatformAdmin()) {
      reqs.push(apiFetch("/api/v1/config/active"));
    }
    const results = await Promise.all(reqs);
    state.components = results[0].components || [];
    state.pipelinesData = results[1];
    state.credentials = results[2].credentials || [];
    state.tenantsData = results[3];
    state.packages = results[4].packages || [];
    state.workers = results[5].workers || [];
    state.resources = results[6].resources || [];
    syncPageHeadingAndNav();
    if (results[7]) {
      state.activeConfig = results[7].config;
    }

    const activePipelines = (state.activeConfig && state.activeConfig.pipelines) ||
      (state.pipelinesData && state.pipelinesData.chains) || [];
    if (!state.selectedPipelineId || !activePipelines.some(function (p) {
      return (p.id || p.pipeline_id) === state.selectedPipelineId;
    })) {
      state.selectedPipelineId = activePipelines[0] ? (activePipelines[0].id || activePipelines[0].pipeline_id) : "";
    }

    if (state.subTab.components === "packages") {
      setPrimaryCTA("上传组件包 (.zip)", openUploadPackageDrawer, !isPlatformAdmin());
    } else {
      setPrimaryCTA("+ 接入新组件", function () {
        selectTab("components", "market");
      }, !isPlatformAdmin());
    }

    const content = $("page-content");
    clearEl(content);

    if (!isPlatformAdmin()) {
      content.appendChild(el("div", "alert alert-info", "当前为租户管理员只读视图；平台管理员可上传组件包、审批安装、配置参数、启停或卸载组件。"));
    }

    if (state.subTab.components !== "workers") {
      const filterBar = el("div", "filter-bar");
      const leftGrp = el("div", "toolbar-group");
      if (state.subTab.components === "instances" || state.subTab.components === "market") {
        const pipeSel = el("select", "select-inline");
        activePipelines.forEach(function (p) {
          const pid = p.id || p.pipeline_id;
          const opt = el("option", "", "Pipeline: " + pid);
          opt.value = pid;
          pipeSel.appendChild(opt);
        });
        pipeSel.value = state.selectedPipelineId;
        pipeSel.addEventListener("change", function () {
          state.selectedPipelineId = pipeSel.value;
          renderComponentsBody();
        });
        leftGrp.appendChild(pipeSel);
      }

      const searchInput = el("input", "search-input");
      searchInput.type = "text";
      searchInput.placeholder = state.subTab.components === "packages"
        ? "搜索包 ID 或版本"
        : (state.subTab.components === "instances" ? "搜索实例 ID 或组件类型" : "搜索插件名称或说明");
      searchInput.value = componentSearchQuery;
      searchInput.addEventListener("input", function () {
        componentSearchQuery = searchInput.value;
        renderComponentsBody();
      });
      leftGrp.appendChild(searchInput);

      if (state.subTab.components === "market") {
        const catSel = el("select", "select-inline");
        ["全部", "安全治理", "路由与弹性", "计费与配额", "缓存与转换", "其他扩展"].forEach(function (cat) {
          const opt = el("option", "", cat === "全部" ? "全部分类" : cat);
          opt.value = cat;
          catSel.appendChild(opt);
        });
        catSel.value = componentCategoryFilter;
        catSel.addEventListener("change", function () {
          componentCategoryFilter = catSel.value;
          renderComponentsBody();
        });
        leftGrp.appendChild(catSel);
      }

      filterBar.appendChild(leftGrp);
      content.appendChild(filterBar);
    }

    const bodyBox = el("div");
    content.appendChild(bodyBox);

    function renderComponentsBody() {
      clearEl(bodyBox);
      if (state.installNotice && state.subTab.components === "packages") {
        const notice = state.installNotice;
        const banner = el("div", "alert alert-success");
        banner.appendChild(el("span", "", "组件「" + notice.id + "@" + notice.version + "」已安装，尚未挂载到任何 Pipeline。配置在挂载时按实例填写。 "));
        const goBtn = el("button", "btn btn-primary btn-sm", "去挂载");
        goBtn.type = "button";
        goBtn.addEventListener("click", function () {
          const d = getDescriptorMap()[notice.id];
          state.installNotice = null;
          if (d) {
            openComponentDrawer("add", state.selectedPipelineId, d, null);
          } else {
            state.subTab.components = "market";
            renderComponents();
          }
        });
        banner.appendChild(goBtn);
        const pkgRec = (state.packages || []).find(function (p) { return p.id === notice.id && p.version === notice.version; });
        if (pkgRec) {
          const defBtn2 = el("button", "btn btn-secondary btn-sm", "设置默认配置");
          defBtn2.type = "button";
          defBtn2.addEventListener("click", function () { openPackageDefaultConfigDrawer(pkgRec); });
          banner.appendChild(defBtn2);
        }
        const closeBtn = el("button", "btn btn-secondary btn-sm", "稍后");
        closeBtn.type = "button";
        closeBtn.addEventListener("click", function () {
          state.installNotice = null;
          renderComponentsBody();
        });
        banner.appendChild(closeBtn);
        bodyBox.appendChild(banner);
      }
      if (state.subTab.components === "instances") {
        renderMountedInstancesView(bodyBox);
      } else if (state.subTab.components === "packages") {
        renderPackagesView(bodyBox);
      } else if (state.subTab.components === "workers") {
        renderWorkersView(bodyBox);
      } else {
        renderPluginMarketView(bodyBox);
      }
    }

    renderComponentsBody();
  }

  function getDescriptorMap() {
    const map = {};
    (state.components || []).forEach(function (d) {
      map[d.type] = d;
    });
    return map;
  }

  function renderMountedInstancesView(container) {
    const descMap = getDescriptorMap();
    const mandatoryList = (state.activeConfig && state.activeConfig.mandatory_components) || ["mandatory_guard"];

    let instances = [];
    if (state.activeConfig && state.activeConfig.pipelines) {
      const pipe = state.activeConfig.pipelines.find(function (p) { return p.id === state.selectedPipelineId; });
      instances = (pipe && pipe.components) || [];
    } else {
      const chain = (state.pipelinesData && state.pipelinesData.chains || []).find(function (c) {
        return c.pipeline_id === state.selectedPipelineId;
      });
      instances = (chain && chain.components) || [];
    }

    const q = componentSearchQuery.trim().toLowerCase();
    const filtered = instances.filter(function (inst) {
      if (!q) return true;
      return String(inst.id || "").toLowerCase().includes(q) || String(inst.type || "").toLowerCase().includes(q);
    });

    const panel = el("div", "panel");
    const header = el("div", "panel-header");
    header.appendChild(el("h3", "panel-title", "Pipeline「" + (state.selectedPipelineId || "-") + "」已挂载实例 (" + filtered.length + ")"));
    panel.appendChild(header);

    const rows = filtered.map(function (inst) {
      const desc = descMap[inst.type];
      const isMandatory = mandatoryList.includes(inst.type);
      const isEnabled = inst.enabled !== false;

      const statusCell = el("div", "row-actions");
      statusCell.appendChild(buildStatusTag(isEnabled ? "已启用" : "已禁用", isEnabled ? "ok" : "neutral"));
      if (isMandatory) {
        statusCell.appendChild(buildStatusTag("强制", "mandatory"));
      }

      const hooks = (desc && desc.mounted_hooks) || inst.mounted_hooks || [];
      const hookText = hooks.length ? hooks.join(" · ") : "-";

      const actionCell = el("div", "row-actions");
      const detailBtn = el("button", "btn btn-secondary btn-sm", "详情 / 监控");
      detailBtn.type = "button";
      detailBtn.addEventListener("click", function () {
        openComponentDetailDrawer({
          component_id: inst.type,
          instance_id: inst.id,
          pipeline_id: state.selectedPipelineId,
          version: inst.version || (desc && desc.version) || "",
          inst: inst,
          desc: desc,
          initialTab: "dashboard"
        });
      });
      actionCell.appendChild(detailBtn);

      if (isPlatformAdmin()) {
        const editBtn = el("button", "btn btn-secondary btn-sm", "修改");
        editBtn.type = "button";
        editBtn.addEventListener("click", function () {
          if (!desc) {
            showToast("未找到组件元数据 Descriptor: " + inst.type, "error");
            return;
          }
          openComponentDrawer("edit", state.selectedPipelineId, desc, inst);
        });

        const toggleBtn = el("button", "btn btn-secondary btn-sm", isEnabled ? "禁用" : "启用");
        toggleBtn.type = "button";
        toggleBtn.disabled = isMandatory;
        if (isMandatory) {
          toggleBtn.title = "平台强制组件不可禁用";
        } else {
          toggleBtn.addEventListener("click", function () {
            toggleComponentInstance(state.selectedPipelineId, inst);
          });
        }

        const delBtn = el("button", "btn btn-danger-outline btn-sm", "删除");
        delBtn.type = "button";
        delBtn.disabled = isMandatory;
        if (isMandatory) {
          delBtn.title = "平台强制组件不可删除";
        } else {
          delBtn.addEventListener("click", function () {
            confirmDeleteComponent(state.selectedPipelineId, inst);
          });
        }

        actionCell.appendChild(editBtn);
        actionCell.appendChild(toggleBtn);
        actionCell.appendChild(delBtn);
      }

      const compCell = el("div", "cell-stack");
      compCell.appendChild(el("span", "", componentDisplayName(inst.type)));
      compCell.appendChild(el("span", "mono text-sm muted", inst.type));

      return [
        el("span", "mono", inst.id),
        compCell,
        statusCell,
        el("span", "mono text-sm muted", hookText),
        actionCell
      ];
    });

    panel.appendChild(buildTable(["实例 ID", "组件", "状态", "挂载 Hook", "操作"], rows, {
      emptyText: "当前 Pipeline 暂无匹配的组件实例，可前往「插件市场」接入新组件。"
    }));
    container.appendChild(panel);
  }

  function renderPluginMarketView(container) {
    const q = componentSearchQuery.trim().toLowerCase();
    const mandatoryList = (state.activeConfig && state.activeConfig.mandatory_components) || ["mandatory_guard"];
    const filtered = (state.components || []).filter(function (d) {
      const cat = categorizeComponent(d);
      if (componentCategoryFilter !== "全部" && cat !== componentCategoryFilter) return false;
      if (!q) return true;
      return String(d.type || "").toLowerCase().includes(q) ||
        componentDisplayName(d.type).toLowerCase().includes(q) ||
        String(d.description || "").toLowerCase().includes(q) ||
        cat.toLowerCase().includes(q);
    });

    if (filtered.length === 0) {
      container.appendChild(el("div", "panel empty-state", "没有匹配当前筛选条件的组件。"));
      return;
    }

    let pipeInsts = [];
    if (state.activeConfig && state.activeConfig.pipelines) {
      const p = state.activeConfig.pipelines.find(function (it) { return it.id === state.selectedPipelineId; });
      pipeInsts = (p && p.components) || [];
    } else {
      const ch = (state.pipelinesData && state.pipelinesData.chains || []).find(function (it) { return it.pipeline_id === state.selectedPipelineId; });
      pipeInsts = (ch && ch.components) || [];
    }

    const pkgByID = {};
    (state.packages || []).forEach(function (pkg) {
      if (!pkgByID[pkg.id] || pkg.status === "installed") {
        pkgByID[pkg.id] = pkg;
      }
    });

    const grid = el("div", "plugin-grid");
    filtered.forEach(function (d) {
      const card = el("div", "plugin-card");
      const top = el("div");
      const mountedInsts = pipeInsts.filter(function (it) { return it.type === d.type; });
      const isMandatory = mandatoryList.includes(d.type);
      const matchedPkg = d.source === "worker_zip" ? pkgByID[d.type] : null;

      const head = el("div", "plugin-head");
      const titleBox = el("div");
      titleBox.appendChild(el("h4", "plugin-name", componentDisplayName(d.type)));
      const srcLabel = d.source === "worker_zip" ? "Worker ZIP" : "内置";
      titleBox.appendChild(el("div", "plugin-type", d.type + " · v" + (d.version || "1") + " · " + categorizeComponent(d) + " · " + srcLabel));
      head.appendChild(titleBox);
      if (isMandatory) {
        head.appendChild(buildStatusTag("强制组件", "mandatory"));
      } else if (mountedInsts.length > 0) {
        head.appendChild(buildStatusTag("已挂载 " + mountedInsts.length, "ok"));
      } else if (d.source === "worker_zip") {
        head.appendChild(buildStatusTag("ZIP Worker", "neutral"));
      }
      top.appendChild(head);

      top.appendChild(el("p", "plugin-desc", d.description || "暂无组件说明"));

      const hookList = (d.mounted_hooks || []).map(function (hk) {
        return HOOK_NAMES[hk] || hk;
      });
      top.appendChild(el("div", "hook-line", "Hook: " + (hookList.length ? hookList.join(" · ") : "-")));
      if (mountedInsts.length > 0) {
        top.appendChild(el("div", "text-sm muted", "当前 Pipeline 实例: " + mountedInsts.map(function (it) { return it.id; }).join(", ")));
      }
      card.appendChild(top);

      const foot = el("div", "plugin-foot");
      const jsProps = (d.json_schema && d.json_schema.properties) || {};
      const fieldCount = Object.keys(jsProps).length || ((d.schema && d.schema.fields && d.schema.fields.length) || 0);
      foot.appendChild(el("span", "text-sm muted", fieldCount > 0 ? ("配置项 " + fieldCount + " 个") : "无额外配置项"));

      const btns = el("div", "row-actions");
      const schemaBtn = el("button", "btn btn-secondary btn-sm", "Schema");
      schemaBtn.type = "button";
      schemaBtn.addEventListener("click", function () { openSchemaDrawer(d); });
      btns.appendChild(schemaBtn);

      if (isPlatformAdmin()) {
        if (mountedInsts.length > 0) {
          const primaryInst = mountedInsts[0];
          const editBtn = el("button", "btn btn-secondary btn-sm", "修改");
          editBtn.type = "button";
          editBtn.addEventListener("click", function () {
            openComponentDrawer("edit", state.selectedPipelineId, d, primaryInst);
          });
          btns.appendChild(editBtn);

          if (!isMandatory) {
            const delBtn = el("button", "btn btn-danger-outline btn-sm", "删除");
            delBtn.type = "button";
            delBtn.addEventListener("click", function () {
              confirmDeleteComponent(state.selectedPipelineId, primaryInst);
            });
            btns.appendChild(delBtn);
          }

          const addMoreBtn = el("button", "btn btn-secondary btn-sm", "+ 新增");
          addMoreBtn.type = "button";
          addMoreBtn.addEventListener("click", function () {
            openComponentDrawer("add", state.selectedPipelineId, d, null);
          });
          btns.appendChild(addMoreBtn);
        } else {
          const addBtn = el("button", "btn btn-primary btn-sm", "接入到 Pipeline");
          addBtn.type = "button";
          addBtn.addEventListener("click", function () {
            openComponentDrawer("add", state.selectedPipelineId, d, null);
          });
          btns.appendChild(addBtn);
        }

        if (matchedPkg) {
          const defBtn = el("button", "btn btn-secondary btn-sm", "默认配置");
          defBtn.type = "button";
          defBtn.addEventListener("click", function () { openPackageDefaultConfigDrawer(matchedPkg); });
          btns.appendChild(defBtn);

          const uninstBtn = el("button", "btn btn-danger-outline btn-sm", "卸载包");
          uninstBtn.type = "button";
          uninstBtn.addEventListener("click", function () { confirmUninstallPackage(matchedPkg); });
          btns.appendChild(uninstBtn);
        }
      }

      foot.appendChild(btns);
      card.appendChild(foot);
      grid.appendChild(card);
    });
    container.appendChild(grid);
  }

  async function confirmUninstallPackage(pkg) {
    const ok = await showConfirm({
      title: "卸载组件安装包",
      message: "确定卸载组件包「" + pkg.id + "@" + pkg.version + "」吗？若当前快照仍在引用此包，操作将被安全拒绝。",
      confirmText: "确认卸载",
      danger: true
    });
    if (!ok) return;
    try {
      await apiFetch("/api/v1/packages/uninstall", { method: "POST", json: { id: pkg.id, version: pkg.version } });
      showToast("组件包 " + pkg.id + "@" + pkg.version + " 已卸载", "success");
      await renderComponents();
    } catch (err) {
      showToast("卸载失败: " + (err.message || String(err)), "error");
    }
  }

  function renderPackagesView(container) {
    const q = componentSearchQuery.trim().toLowerCase();
    const list = (state.packages || []).filter(function (p) {
      if (!q) return true;
      return [p.id, p.version, p.package_digest, p.status, p.manifest && p.manifest.description].some(function (v) {
        return String(v || "").toLowerCase().includes(q);
      });
    });

    const panel = el("div", "panel");
    const header = el("div", "panel-header");
    const hLeft = el("div");
    hLeft.appendChild(el("h3", "panel-title", "组件安装包仓库 (.zip)"));
    hLeft.appendChild(el("p", "panel-desc", "上传组件包 → 审批 → 安装后即可在插件市场挂载；未被引用的包支持随时卸载删除。"));
    header.appendChild(hLeft);
    if (isPlatformAdmin()) {
      const upBtn = el("button", "btn btn-primary btn-sm", "上传组件包 (.zip)");
      upBtn.type = "button";
      upBtn.addEventListener("click", openUploadPackageDrawer);
      header.appendChild(upBtn);
    }
    panel.appendChild(header);

    const rows = list.map(function (pkg) {
      const stTag = pkg.status === "installed"
        ? buildStatusTag("已安装", "ok")
        : (pkg.status === "approved" ? buildStatusTag("待安装", "warn") : buildStatusTag("待审批", "neutral"));

      const hooksText = ((pkg.manifest && pkg.manifest.hooks) || []).join(" · ") || "-";

      const act = el("div", "row-actions");
      const inspectBtn = el("button", "btn btn-secondary btn-sm", "详情 / 监控");
      inspectBtn.type = "button";
      inspectBtn.addEventListener("click", function () {
        openComponentDetailDrawer({
          component_id: pkg.id,
          version: pkg.version,
          pkg: pkg,
          desc: getDescriptorMap()[pkg.id] || null,
          initialTab: "dashboard"
        });
      });
      act.appendChild(inspectBtn);

      if (isPlatformAdmin()) {
        if (pkg.status === "uploaded") {
          const appBtn = el("button", "btn btn-secondary btn-sm", "批准");
          appBtn.type = "button";
          appBtn.addEventListener("click", async function () {
            try {
              await apiFetch("/api/v1/packages/approve", { method: "POST", json: { id: pkg.id, version: pkg.version } });
              showToast("组件包 " + pkg.id + "@" + pkg.version + " 已批准", "success");
              await renderComponents();
            } catch (err) {
              showToast("审批失败: " + (err.message || String(err)), "error");
            }
          });
          act.appendChild(appBtn);
        }
        if (pkg.status === "approved") {
          const instBtn = el("button", "btn btn-primary btn-sm", "安装");
          instBtn.type = "button";
          instBtn.addEventListener("click", async function () {
            instBtn.disabled = true;
            try {
              await apiFetch("/api/v1/packages/install", { method: "POST", json: { id: pkg.id, version: pkg.version } });
              showToast("组件包 " + pkg.id + "@" + pkg.version + " 安装成功", "success");
              state.installNotice = { id: pkg.id, version: pkg.version };
              await renderComponents();
            } catch (err) {
              showToast("安装失败: " + (err.message || String(err)), "error");
            } finally {
              instBtn.disabled = false;
            }
          });
          act.appendChild(instBtn);
        }
        if (pkg.status !== "uploaded") {
          const defBtn = el("button", "btn btn-secondary btn-sm", pkg.default_config ? "修改默认配置 ✓" : "修改默认配置");
          defBtn.type = "button";
          defBtn.addEventListener("click", function () { openPackageDefaultConfigDrawer(pkg); });
          act.appendChild(defBtn);
        }
        const delBtn = el("button", "btn btn-danger-outline btn-sm", "卸载删除");
        delBtn.type = "button";
        delBtn.addEventListener("click", function () { confirmUninstallPackage(pkg); });
        act.appendChild(delBtn);
      }

      const pkgCell = el("div", "cell-stack");
      pkgCell.appendChild(el("span", "mono", componentDisplayName(pkg.id) + " (" + pkg.id + "@" + pkg.version + ")"));
      if (pkg.manifest && pkg.manifest.description) {
        pkgCell.appendChild(el("span", "text-sm muted", pkg.manifest.description));
      }

      return [
        pkgCell,
        stTag,
        el("span", "mono text-sm", (pkg.manifest && pkg.manifest.platform) || "-"),
        el("span", "mono text-sm muted", hooksText),
        act
      ];
    });

    panel.appendChild(buildTable(
      ["组件包", "状态", "平台", "声明 Hook", "操作"],
      rows,
      { emptyText: "尚未上传任何 ZIP 组件包，可点击右上角「上传组件包 (.zip)」导入组件。" }
    ));
    container.appendChild(panel);
  }

  function renderWorkersView(container) {
    const panel = el("div", "panel");
    const header = el("div", "panel-header");
    const hLeft = el("div");
    hLeft.appendChild(el("h3", "panel-title", "独立 Worker 运行态监控 (UDS IPC)"));
    hLeft.appendChild(el("p", "panel-desc", "展示由 Gateway Master 监管的本地独立 Worker 子进程 PID、镜像摘要、热代次、活跃实例与异常恢复情况。"));
    header.appendChild(hLeft);
    panel.appendChild(header);

    const rows = (state.workers || []).map(function (w) {
      const wAct = el("button", "btn btn-secondary btn-sm", "日志 / 监控");
      wAct.type = "button";
      wAct.addEventListener("click", function () {
        openComponentDetailDrawer({
          component_id: w.component_id,
          version: w.version,
          desc: getDescriptorMap()[w.component_id] || null,
          initialTab: "logs"
        });
      });
      return [
        el("span", "mono", w.component_id + "@" + w.version),
        el("span", "mono num", String(w.pid || 0)),
        w.healthy ? buildStatusTag(w.state || "ready", "ok") : buildStatusTag(w.state || "degraded", "danger"),
        el("span", "num", String(w.active_instances || 0)),
        el("span", "num", String(w.restarts || 0)),
        el("span", "mono text-sm", w.digest ? w.digest.slice(0, 12) + "..." : "-"),
        el("span", "text-sm muted", w.last_error || "-"),
        wAct
      ];
    });

    panel.appendChild(buildTable(
      ["Worker 组件 @ 版本", "OS PID", "健康状态", "活跃实例数", "重启次数", "二进制摘要", "最近异常", "操作"],
      rows,
      { emptyText: "当前活跃 Pipeline 未挂载任何独立 Worker 组件。" }
    ));
    container.appendChild(panel);
  }

  // ===== v1.4 / v1.5 统一组件详情抽屉 (严格 3 Tab: 配置 / 组件日志 / 运营统计，零组件专用前端代码) =====
  function buildQueryString(params) {
    const usp = new URLSearchParams();
    Object.keys(params || {}).forEach(function (k) {
      const v = params[k];
      if (v !== undefined && v !== null && String(v).trim() !== "") {
        usp.set(k, String(v).trim());
      }
    });
    const qs = usp.toString();
    return qs ? ("?" + qs) : "";
  }

  function isSecretKeyName(key, schemaProps) {
    const low = String(key || "").toLowerCase();
    if (low.includes("secret") || low.includes("password") || low.includes("api_key") || low.includes("token")) {
      return true;
    }
    if (schemaProps && schemaProps[key] && schemaProps[key]["x-secret-ref"]) {
      return true;
    }
    return false;
  }

  function renderSvgTimeseries(series, unit) {
    const W = 560;
    const H = 120;
    const PAD = 16;
    const svgNS = "http://www.w3.org/2000/svg";
    const svg = document.createElementNS(svgNS, "svg");
    svg.setAttribute("viewBox", "0 0 " + W + " " + H);
    svg.setAttribute("class", "obs-svg-chart");

    for (let g = 0; g < 3; g++) {
      const gy = PAD + ((H - PAD * 2) * g) / 2;
      const line = document.createElementNS(svgNS, "line");
      line.setAttribute("x1", String(PAD));
      line.setAttribute("x2", String(W - PAD));
      line.setAttribute("y1", String(gy));
      line.setAttribute("y2", String(gy));
      line.setAttribute("class", "obs-svg-grid");
      svg.appendChild(line);
    }

    const vals = series.map(function (pt) { return Number(pt.value || 0); });
    let minV = Math.min.apply(null, vals);
    let maxV = Math.max.apply(null, vals);
    if (minV === maxV) {
      minV = minV > 0 ? 0 : minV - 1;
      maxV = maxV + 1;
    }
    const span = maxV - minV || 1;
    const pts = series.map(function (pt, idx) {
      const x = series.length === 1 ? W / 2 : (PAD + ((W - PAD * 2) * idx) / (series.length - 1));
      const norm = (Number(pt.value || 0) - minV) / span;
      const y = H - PAD - norm * (H - PAD * 2);
      return x.toFixed(1) + "," + y.toFixed(1);
    });

    if (pts.length === 1) {
      const c = document.createElementNS(svgNS, "circle");
      const xy = pts[0].split(",");
      c.setAttribute("cx", xy[0]);
      c.setAttribute("cy", xy[1]);
      c.setAttribute("r", "4");
      c.setAttribute("fill", "currentColor");
      svg.appendChild(c);
    } else {
      const poly = document.createElementNS(svgNS, "polyline");
      poly.setAttribute("points", pts.join(" "));
      poly.setAttribute("class", "obs-svg-line");
      svg.appendChild(poly);
    }

    const wrap = el("div");
    wrap.appendChild(svg);
    const lastPt = series[series.length - 1];
    const meta = el("div", "obs-card-meta");
    meta.appendChild(el("span", "", "最新: " + Number(lastPt.value || 0).toFixed(2) + (unit ? " " + unit : "")));
    meta.appendChild(el("span", "", "最小/最大: " + minV.toFixed(2) + " / " + maxV.toFixed(2)));
    meta.appendChild(el("span", "", "点数: " + series.length));
    wrap.appendChild(meta);
    return wrap;
  }

  function renderResolvedWidgetCard(w) {
    const isWide = w.type === "table" || w.type === "timeseries" || w.type === "steps";
    const card = el("div", "obs-card" + (isWide ? " obs-card-wide" : ""));

    const head = el("div", "obs-card-head");
    const tBox = el("div");
    tBox.appendChild(el("div", "obs-card-title", w.title || w.id));
    if (w.description) {
      tBox.appendChild(el("div", "text-sm muted", w.description));
    }
    head.appendChild(tBox);

    const badges = el("div", "row-actions");
    const srcMap = { config: "配置", metric: "指标", state: "状态" };
    badges.appendChild(el("span", "hook-chip", srcMap[w.source_kind] || w.source_kind || "-"));
    if (w.status === "no_data") {
      badges.appendChild(buildStatusTag("暂无数据", "neutral"));
    } else if (w.status === "unknown") {
      badges.appendChild(buildStatusTag("未知", "warn"));
    } else if (w.status === "unavailable") {
      badges.appendChild(buildStatusTag("不可用", "danger"));
    } else if (w.status === "unsupported") {
      badges.appendChild(buildStatusTag("不支持", "danger"));
    }
    head.appendChild(badges);
    card.appendChild(head);

    if (w.status !== "ok") {
      card.appendChild(el("div", "obs-empty-note", w.status_note || (w.status === "no_data" ? "暂无采样或上报数据" : "状态未知或当前不可用")));
      return card;
    }

    if (w.type === "number") {
      const valRow = el("div", "obs-card-num");
      const valTxt = typeof w.value === "number" ? (Number.isInteger(w.value) ? String(w.value) : w.value.toFixed(2)) : String(w.value === undefined ? "-" : w.value);
      valRow.appendChild(document.createTextNode(valTxt));
      if (w.unit) {
        valRow.appendChild(el("span", "obs-card-unit", w.unit));
      }
      card.appendChild(valRow);
    } else if (w.type === "timeseries") {
      const series = w.series || [];
      if (series.length === 0) {
        card.appendChild(el("div", "obs-empty-note", "当前时间窗口暂无时序数据点"));
      } else {
        card.appendChild(renderSvgTimeseries(series, w.unit));
      }
    } else if (w.type === "distribution") {
      const slices = w.distribution || [];
      if (slices.length === 0) {
        card.appendChild(el("div", "obs-empty-note", "暂无维度分布数据"));
      } else {
        const list = el("div", "obs-dist-list");
        const total = slices.reduce(function (acc, s) { return acc + Number(s.value || 0); }, 0);
        slices.forEach(function (s) {
          const row = el("div", "obs-dist-row");
          const labels = el("div", "obs-dist-labels");
          labels.appendChild(el("span", "mono", s.label || "default"));
          const val = Number(s.value || 0);
          const pct = Number(s.percent || 0);
          labels.appendChild(el("span", "num", val.toFixed(Number.isInteger(val) ? 0 : 2) + (w.unit ? " " + w.unit : "") + " / " + total.toFixed(Number.isInteger(total) ? 0 : 2) + " (" + pct.toFixed(1) + "%)"));
          row.appendChild(labels);
          const bar = document.createElement("progress");
          bar.className = "obs-progress-bar";
          bar.max = 100;
          bar.value = Math.max(0, Math.min(100, pct));
          row.appendChild(bar);
          list.appendChild(row);
        });
        card.appendChild(list);
      }
    } else if (w.type === "progress") {
      const p = w.progress || {};
      const progTop = el("div", "obs-dist-labels");
      const curTxt = p.current !== undefined && p.current !== null ? String(p.current) : "-";
      const totTxt = p.total !== undefined && p.total !== null ? String(p.total) : "-";
      const unitTxt = p.unit || w.unit || "";
      progTop.appendChild(el("span", "mono num", curTxt + " / " + totTxt + (unitTxt ? " " + unitTxt : "")));
      const pctRight = el("span", "row-actions");
      if (p.percent !== undefined && p.percent !== null) {
        pctRight.appendChild(el("span", "num", p.percent.toFixed(1) + "%"));
      } else {
        pctRight.appendChild(el("span", "muted", "百分比未知"));
      }
      if (p.out_of_range) {
        pctRight.appendChild(buildStatusTag("越界 / 分母异常", "warn"));
      }
      progTop.appendChild(pctRight);
      card.appendChild(progTop);

      const pBar = document.createElement("progress");
      pBar.className = "obs-progress-bar";
      pBar.max = 100;
      pBar.value = p.percent !== undefined && p.percent !== null ? Math.max(0, Math.min(100, p.percent)) : 0;
      card.appendChild(pBar);
    } else if (w.type === "status") {
      const sb = w.state_badge || { raw_status: String(w.value || "unknown"), label: String(w.value || "未知"), tone: "neutral" };
      const row = el("div", "row-actions");
      row.appendChild(buildStatusTag(sb.label || sb.raw_status, sb.tone || "neutral"));
      if (sb.raw_status && sb.label !== sb.raw_status) {
        row.appendChild(el("span", "mono text-sm muted", "(" + sb.raw_status + ")"));
      }
      card.appendChild(row);
    } else if (w.type === "steps") {
      const steps = w.steps || [];
      if (steps.length === 0) {
        card.appendChild(el("div", "obs-empty-note", "暂无阶段步骤数据"));
      } else {
        const list = el("div", "obs-steps");
        const symMap = { succeeded: "✓", running: "●", failed: "✕", skipped: "−", pending: "○" };
        const toneMap = { succeeded: "ok", running: "warn", failed: "danger", skipped: "neutral", pending: "neutral" };
        steps.forEach(function (st, idx) {
          const stKey = String(st.status || "pending").toLowerCase();
          const item = el("div", "obs-step obs-step-" + (symMap[stKey] ? stKey : "pending"));
          item.appendChild(el("span", "", (symMap[stKey] || "○") + " " + (idx + 1) + ". " + (st.label || st.id)));
          item.appendChild(buildStatusTag(stKey, toneMap[stKey] || "neutral"));
          list.appendChild(item);
        });
        card.appendChild(list);
      }
    } else if (w.type === "table") {
      if (w.histogram) {
        const h = w.histogram;
        const sumMeta = el("div", "obs-card-meta");
        const avgVal = h.count > 0 ? (Number(h.sum || 0) / h.count) : 0;
        sumMeta.appendChild(el("span", "num", "样本数: " + h.count));
        sumMeta.appendChild(el("span", "num", "均值: " + avgVal.toFixed(3) + (w.unit ? " " + w.unit : "")));
        sumMeta.appendChild(el("span", "num", "P50≈" + Number(h.approx_p50 || 0).toFixed(2)));
        sumMeta.appendChild(el("span", "num", "P95≈" + Number(h.approx_p95 || 0).toFixed(2)));
        sumMeta.appendChild(el("span", "num", "P99≈" + Number(h.approx_p99 || 0).toFixed(2)));
        card.appendChild(sumMeta);
        const bounds = h.bounds || [];
        const counts = h.counts || [];
        const bRows = counts.map(function (cnt, idx) {
          const leLabel = idx < bounds.length ? ("<= " + String(bounds[idx]) + (w.unit ? " " + w.unit : "")) : "+Inf";
          return [
            el("span", "mono num", leLabel),
            el("span", "num", String(cnt || 0))
          ];
        });
        card.appendChild(buildTable(["分桶上界 (le)", "分桶样本数"], bRows));
      } else if (w.per_replica && w.per_replica.length > 0) {
        const rRows = w.per_replica.map(function (r) {
          return [
            el("span", "mono", r.replica_id || "-"),
            el("span", "num", String(r.value)),
            el("span", "num text-sm", formatTime(r.bucket_start))
          ];
        });
        card.appendChild(buildTable(["Replica ID", "最新值", "采样时间"], rRows));
      } else if (Array.isArray(w.value)) {
        const tRows = w.value.map(function (item) {
          if (item && typeof item === "object") {
            return [el("span", "mono text-sm", JSON.stringify(item))];
          }
          return [el("span", "mono text-sm", String(item))];
        });
        card.appendChild(buildTable(["明细项"], tRows));
      } else if (w.value && typeof w.value === "object") {
        const oRows = Object.keys(w.value).map(function (k) {
          return [el("span", "mono", k), el("span", "mono text-sm", typeof w.value[k] === "object" ? JSON.stringify(w.value[k]) : String(w.value[k]))];
        });
        card.appendChild(buildTable(["字段", "当前值"], oRows));
      } else {
        card.appendChild(el("div", "mono text-sm", String(w.value !== undefined ? w.value : "-")));
      }
    }

    const metaRow = el("div", "obs-card-meta");
    if (w.meta) {
      if (w.meta.revision !== undefined) metaRow.appendChild(el("span", "", "Revision: #" + w.meta.revision));
      if (w.meta.release_id) metaRow.appendChild(el("span", "", "Release: " + w.meta.release_id));
      if (w.meta.updated_by_replica) metaRow.appendChild(el("span", "", "Replica: " + w.meta.updated_by_replica));
      if (w.meta.updated_at) metaRow.appendChild(el("span", "", "更新: " + formatTime(w.meta.updated_at)));
      if (w.meta.config_version) metaRow.appendChild(el("span", "", "Config: " + w.meta.config_version));
      if (w.meta.replica_count !== undefined) metaRow.appendChild(el("span", "", "副本数: " + w.meta.replica_count));
      if (w.meta.aggregation) metaRow.appendChild(el("span", "", "聚合: " + w.meta.aggregation));
    }
    if (metaRow.childNodes.length > 0) {
      card.appendChild(metaRow);
    }
    return card;
  }

  function openComponentDetailDrawer(opts) {
    let activeTab = opts.initialTab || "dashboard";
    let selectedVersion = opts.version || "";
    let dashSince = "1h";
    let logFilters = {
      level: "",
      source: "",
      trace_id: opts.traceFilter || "",
      include_candidate: false
    };

    openDrawer({
      title: "组件详情 · " + (opts.component_id || "-"),
      subtitle: (opts.instance_id ? ("实例: " + opts.instance_id + " · ") : "") +
        (opts.pipeline_id ? ("Pipeline: " + opts.pipeline_id + " · ") : "") +
        ("版本: " + (selectedVersion || "active")),
      renderBody: function (body) {
        const tabsSlot = el("div");
        const tabBody = el("div");
        body.appendChild(tabsSlot);
        body.appendChild(tabBody);

        function renderHeaderTabs() {
          clearEl(tabsSlot);
          tabsSlot.appendChild(buildTabBar([
            { id: "config", label: "配置" },
            { id: "logs", label: "组件日志" },
            { id: "dashboard", label: "运营统计" }
          ], activeTab, function (next) {
            activeTab = next;
            renderHeaderTabs();
            renderActiveTabBody();
          }));
        }

        async function renderConfigTab() {
          clearEl(tabBody);
          const desc = opts.desc || getDescriptorMap()[opts.component_id];
          const inst = opts.inst;
          const pkg = opts.pkg;

          const metaPanel = el("div", "panel");
          metaPanel.appendChild(el("div", "panel-title", "组件与运行契约摘要"));
          const kv = el("div", "kv-grid");
          [
            ["组件 ID", opts.component_id || "-"],
            ["实例 ID", opts.instance_id || "(包级视角)"],
            ["当前版本", selectedVersion || (desc && desc.version) || "-"],
            ["包摘要", (pkg && pkg.package_digest) || (desc && desc.digest) || "-"],
            ["挂载 Hook", ((desc && desc.mounted_hooks) || (pkg && pkg.manifest && pkg.manifest.hooks) || []).join(", ") || "-"]
          ].forEach(function (pair) {
            kv.appendChild(el("div", "text-sm muted", pair[0]));
            kv.appendChild(el("div", "mono text-sm", pair[1]));
          });
          metaPanel.appendChild(kv);

          if (inst && isPlatformAdmin() && desc) {
            const act = el("div", "row-actions");
            const editBtn = el("button", "btn btn-primary btn-sm", "编辑实例 Schema 配置");
            editBtn.type = "button";
            editBtn.addEventListener("click", function () {
              openComponentDrawer("edit", opts.pipeline_id || state.selectedPipelineId, desc, inst);
            });
            act.appendChild(editBtn);
            metaPanel.appendChild(act);
          } else if (pkg && isPlatformAdmin() && pkg.status !== "uploaded") {
            const act = el("div", "row-actions");
            const defBtn = el("button", "btn btn-secondary btn-sm", "编辑默认配置模板");
            defBtn.type = "button";
            defBtn.addEventListener("click", function () { openPackageDefaultConfigDrawer(pkg); });
            act.appendChild(defBtn);
            metaPanel.appendChild(act);
          }
          tabBody.appendChild(metaPanel);

          const cfgObj = (inst && inst.config) || (pkg && pkg.default_config) || {};
          const schemaProps = (desc && desc.json_schema && desc.json_schema.properties) || {};
          const cfgKeys = Object.keys(cfgObj);
          const cfgPanel = el("div", "panel");
          cfgPanel.appendChild(el("div", "panel-title", inst ? "当前生效配置 (只读脱敏视图)" : "组件包默认配置"));
          if (cfgKeys.length === 0) {
            cfgPanel.appendChild(el("div", "obs-empty-note", "暂无配置字段值"));
          } else {
            const cRows = cfgKeys.map(function (k) {
              const hiddenSecret = isSecretKeyName(k, schemaProps);
              const valStr = hiddenSecret ? "*** (敏感凭证已脱敏)" : (typeof cfgObj[k] === "object" ? JSON.stringify(cfgObj[k]) : String(cfgObj[k]));
              return [el("span", "mono", k), el("span", "mono text-sm", valStr)];
            });
            cfgPanel.appendChild(buildTable(["配置键", "配置值"], cRows));
          }
          tabBody.appendChild(cfgPanel);
        }

        async function renderLogsTab() {
          clearEl(tabBody);
          const filterBar = el("div", "obs-filter-bar");

          const srcSel = el("select", "select-inline");
          [
            { v: "", l: "全部来源" },
            { v: "component", l: "组件业务日志 (component)" },
            { v: "worker_stdio", l: "Worker Stdio (stdio)" },
            { v: "worker_lifecycle", l: "Worker 生命周期" }
          ].forEach(function (it) {
            const o = el("option", "", it.l);
            o.value = it.v;
            srcSel.appendChild(o);
          });
          srcSel.value = logFilters.source;

          const lvlSel = el("select", "select-inline");
          [
            { v: "", l: "全部级别" },
            { v: "debug", l: "debug" },
            { v: "info", l: "info" },
            { v: "warn", l: "warn" },
            { v: "error", l: "error" }
          ].forEach(function (it) {
            const o = el("option", "", it.l);
            o.value = it.v;
            lvlSel.appendChild(o);
          });
          lvlSel.value = logFilters.level;

          const traceIn = el("input", "search-input");
          traceIn.type = "text";
          traceIn.placeholder = "按 Trace ID / Request ID 过滤";
          traceIn.value = logFilters.trace_id;

          filterBar.appendChild(srcSel);
          filterBar.appendChild(lvlSel);
          filterBar.appendChild(traceIn);

          let candChk = null;
          if (isPlatformAdmin()) {
            const candLbl = el("label", "checkbox-row");
            candChk = el("input");
            candChk.type = "checkbox";
            candChk.checked = logFilters.include_candidate;
            candLbl.appendChild(candChk);
            candLbl.appendChild(el("span", "text-sm", "含 Candidate 预热日志"));
            filterBar.appendChild(candLbl);
          }

          const queryBtn = el("button", "btn btn-primary btn-sm", "刷新日志 (只读)");
          queryBtn.type = "button";
          filterBar.appendChild(queryBtn);
          tabBody.appendChild(filterBar);

          const logsSlot = el("div");
          const spansSlot = el("div");
          tabBody.appendChild(logsSlot);
          tabBody.appendChild(spansSlot);

          async function loadSpansForLog(lg) {
            clearEl(spansSlot);
            if (!lg.trace_id && !lg.invocation_id && !lg.request_id) {
              spansSlot.appendChild(el("div", "obs-span-box", "此日志无请求级 trace_id / invocation_id（非请求级 Stdio 或生命周期事件），无内部 Span。"));
              return;
            }
            const box = el("div", "obs-span-box");
            box.appendChild(el("div", "panel-title", "关联组件内部 Trace Span（Trace ID: " + (lg.trace_id || lg.request_id || "-") + "）"));
            const qs = buildQueryString({
              component_id: lg.component_id || opts.component_id,
              trace_id: lg.trace_id,
              request_id: lg.request_id,
              invocation_id: lg.invocation_id
            });
            try {
              const res = await apiFetch("/api/v1/components/traces" + qs);
              const spans = res.spans || [];
              if (spans.length === 0) {
                box.appendChild(el("div", "obs-empty-note", "未采集 / 无关联内部 Span（组件未开启 Trace 或未采样）。"));
              } else {
                const sRows = spans.map(function (sp) {
                  return [
                    el("span", "mono text-sm", sp.span_id),
                    el("span", "mono text-sm", sp.parent_span_id || "-"),
                    el("span", "mono", sp.name),
                    el("span", "num", String((sp.duration_micros || 0) + " us")),
                    buildStatusTag(sp.status || "ok", sp.status === "error" ? "danger" : "ok"),
                    el("span", "mono text-sm", sp.attrs ? JSON.stringify(sp.attrs) : "-")
                  ];
                });
                box.appendChild(buildTable(["Span ID", "Parent Span", "Span 名称", "内部耗时", "状态", "属性"], sRows));
              }
            } catch (err) {
              box.appendChild(el("div", "alert alert-danger", "加载 Span 失败: " + (err.message || String(err))));
            }
            spansSlot.appendChild(box);
          }

          async function fetchAndRenderLogs() {
            logFilters.source = srcSel.value;
            logFilters.level = lvlSel.value;
            logFilters.trace_id = traceIn.value;
            logFilters.include_candidate = Boolean(candChk && candChk.checked);
            clearEl(logsSlot);
            logsSlot.appendChild(el("div", "obs-empty-note", "加载组件日志中..."));
            const qs = buildQueryString({
              component_id: opts.component_id,
              instance_id: opts.instance_id,
              version: selectedVersion,
              source: logFilters.source,
              level: logFilters.level,
              trace_id: logFilters.trace_id,
              include_candidate: logFilters.include_candidate ? "true" : "",
              since: "24h",
              limit: 80
            });
            try {
              const res = await apiFetch("/api/v1/components/logs" + qs);
              clearEl(logsSlot);
              const logs = res.logs || [];
              const srcTone = { component: "ok", worker_stdio: "warn", worker_lifecycle: "neutral" };
              const lvlTone = { error: "danger", warn: "warn", info: "ok", debug: "neutral" };
              const rows = logs.map(function (lg) {
                const spanBtn = el("button", "btn btn-secondary btn-sm", "内部 Span");
                spanBtn.type = "button";
                spanBtn.addEventListener("click", function (ev) {
                  ev.stopPropagation();
                  loadSpansForLog(lg);
                });
                const srcWrap = el("div", "row-actions");
                srcWrap.appendChild(buildStatusTag(lg.source || "component", srcTone[lg.source] || "neutral"));
                if (lg.candidate) {
                  srcWrap.appendChild(buildStatusTag("Candidate", "warn"));
                }
                const msgBox = el("div");
                msgBox.appendChild(el("div", "text-sm", lg.message || ""));
                if (lg.attrs && Object.keys(lg.attrs).length > 0) {
                  msgBox.appendChild(el("div", "mono text-sm muted", JSON.stringify(lg.attrs)));
                }
                return [
                  el("span", "num text-sm", formatTime(lg.timestamp)),
                  srcWrap,
                  buildStatusTag(lg.level || "info", lvlTone[lg.level] || "neutral"),
                  el("span", "mono text-sm", (lg.component_version || "-") + " · " + (lg.replica_id || "-") + " (gen " + (lg.worker_generation || 0) + ")"),
                  el("span", "mono text-sm", lg.trace_id || lg.request_id || "-"),
                  msgBox,
                  spanBtn
                ];
              });
              logsSlot.appendChild(buildTable(
                ["时间", "来源", "级别", "版本 / 副本 / 代次", "Trace ID", "日志内容与属性", "链路"],
                rows,
                { emptyText: "当前过滤条件下暂无组件日志记录。" }
              ));
            } catch (err) {
              clearEl(logsSlot);
              logsSlot.appendChild(el("div", "alert alert-danger", "加载组件日志失败: " + (err.message || String(err))));
            }
          }

          queryBtn.addEventListener("click", fetchAndRenderLogs);
          await fetchAndRenderLogs();
        }

        async function renderDashboardTab() {
          clearEl(tabBody);
          const bar = el("div", "obs-filter-bar");

          const verSel = el("select", "select-inline");
          const optActive = el("option", "", "版本: " + (selectedVersion || "默认当前"));
          optActive.value = selectedVersion;
          verSel.appendChild(optActive);

          const sinceSel = el("select", "select-inline");
          ["15m", "1h", "6h", "24h"].forEach(function (w) {
            const o = el("option", "", "时间窗: 最近 " + w);
            o.value = w;
            sinceSel.appendChild(o);
          });
          sinceSel.value = dashSince;

          const refreshBtn = el("button", "btn btn-primary btn-sm", "刷新统计 (只读)");
          refreshBtn.type = "button";

          bar.appendChild(verSel);
          bar.appendChild(sinceSel);
          bar.appendChild(refreshBtn);
          bar.appendChild(el("span", "text-sm muted", "通用自描述渲染 · 只读查询不写配置、不触发 Reload"));
          tabBody.appendChild(bar);

          const rolloutSlot = el("div");
          const diagSlot = el("div");
          const gridSlot = el("div");
          tabBody.appendChild(rolloutSlot);
          tabBody.appendChild(diagSlot);
          tabBody.appendChild(gridSlot);

          async function loadRolloutControls() {
            clearEl(rolloutSlot);
            if (!opts.instance_id) return;
            try {
              const rQs = buildQueryString({ pipeline_id: opts.pipeline_id, instance_id: opts.instance_id });
              const rRes = await apiFetch("/api/v1/rollouts" + rQs);
              const list = rRes.rollouts || [];
              if (list.length === 0) return;
              const toneMap = { running: "warn", completed: "ok", paused: "neutral", rolled_back: "danger", draft: "neutral" };
              list.forEach(function (ro) {
                const box = el("div", "obs-diag-banner");
                if (ro.source_model || ro.rule_id) {
                  box.appendChild(el("strong", "mono", "模型: " + (ro.source_model || ro.rule_id)));
                }
                box.appendChild(buildStatusTag("发布单: " + ro.status, toneMap[ro.status] || "neutral"));
                box.appendChild(el("span", "mono num", "步进 " + (ro.current_step + 1) + "/" + ((ro.steps && ro.steps.length) || 1) + " · 权重 " + Number(ro.current_percent || 0).toFixed(2) + "%"));
                if (ro.last_eval_summary) {
                  box.appendChild(el("span", "mono text-sm muted", ro.last_eval_summary));
                }
                if (ro.last_reason) {
                  box.appendChild(el("span", "text-sm muted", "(" + ro.last_reason + ")"));
                }
                if (isPlatformAdmin()) {
                  const actBox = el("div", "row-actions");
                  const runAction = async function (ep, extra, msg) {
                    try {
                      await apiFetch("/api/v1/rollouts/" + ep, { method: "POST", json: Object.assign({ id: ro.id }, extra || {}) });
                      showToast(msg, "success");
                      await loadDashboard();
                      if (typeof refreshAfterComponentMutation === "function") {
                        refreshAfterComponentMutation();
                      }
                    } catch (err) {
                      showToast("灰度控制失败: " + (err.message || String(err)), "error");
                    }
                  };
                  if (ro.status === "draft") {
                    const b = el("button", "btn btn-primary btn-sm", "启动灰度");
                    b.type = "button";
                    b.addEventListener("click", function () { runAction("start", {}, "已启动灰度发布"); });
                    actBox.appendChild(b);
                  }
                  if (ro.status === "running") {
                    const b = el("button", "btn btn-secondary btn-sm", "暂停");
                    b.type = "button";
                    b.addEventListener("click", function () { runAction("pause", { reason: "UI manual pause" }, "已暂停推进（保持当前权重）"); });
                    actBox.appendChild(b);
                  }
                  if (ro.status === "paused") {
                    const b = el("button", "btn btn-primary btn-sm", "恢复");
                    b.type = "button";
                    b.addEventListener("click", function () { runAction("resume", { reason: "UI manual resume" }, "已恢复自动灰度"); });
                    actBox.appendChild(b);
                  }
                  if (ro.status === "running" || ro.status === "paused") {
                    const pBtn = el("button", "btn btn-secondary btn-sm", "推进下一步");
                    pBtn.type = "button";
                    pBtn.addEventListener("click", function () { runAction("promote", { full: false, reason: "UI promote step" }, "已推进至下一灰度阶梯"); });
                    actBox.appendChild(pBtn);

                    const fBtn = el("button", "btn btn-primary btn-sm", "全量完成");
                    fBtn.type = "button";
                    fBtn.addEventListener("click", async function () {
                      const ok = await showConfirm({ title: "确认全量完成", message: "确定将灰度流量直接推至 100% 吗？", confirmText: "全量 100%" });
                      if (ok) runAction("promote", { full: true, reason: "UI promote 100%" }, "已全量切流完成");
                    });
                    actBox.appendChild(fBtn);

                    const rbBtn = el("button", "btn btn-danger-outline btn-sm", "回滚至 0%");
                    rbBtn.type = "button";
                    rbBtn.addEventListener("click", async function () {
                      const ok = await showConfirm({ title: "确认灰度回滚", message: "确定立即将灰度权重切回 0%（恢复默认路由）吗？", confirmText: "立即回滚", danger: true });
                      if (ok) runAction("rollback", { reason: "UI manual rollback" }, "已回滚至 0%（默认路由）");
                    });
                    actBox.appendChild(rbBtn);
                  }
                  box.appendChild(actBox);
                }
                rolloutSlot.appendChild(box);
              });
            } catch (_ignore) {
              // Rollout controller optional
            }
          }

          async function loadDashboard() {
            selectedVersion = verSel.value;
            dashSince = sinceSel.value;
            clearEl(gridSlot);
            gridSlot.appendChild(el("div", "obs-empty-note", "加载组件运营统计与状态视图中..."));
            const qs = buildQueryString({
              component_id: opts.component_id,
              pipeline_id: opts.pipeline_id,
              instance_id: opts.instance_id,
              version: selectedVersion,
              since: dashSince
            });
            try {
              const [res] = await Promise.all([
                apiFetch("/api/v1/components/dashboard" + qs),
                loadRolloutControls()
              ]);
              // Populate version switcher from persisted descriptors
              const versions = res.versions || [];
              if (versions.length > 0) {
                clearEl(verSel);
                versions.forEach(function (d) {
                  const o = el("option", "", "版本: " + d.version);
                  o.value = d.version;
                  verSel.appendChild(o);
                });
                if (res.version && versions.some(function (d) { return d.version === res.version; })) {
                  verSel.value = res.version;
                }
              }

              clearEl(diagSlot);
              if (res.diagnostics) {
                const dg = res.diagnostics;
                const b = el("div", "obs-diag-banner");
                b.appendChild(el("span", "", "存储后端: " + (dg.storage_mode || "-")));
                b.appendChild(el("span", "num", "已刷盘批次: " + (dg.batches_flushed || 0)));
                b.appendChild(el("span", "num", "丢失(日志/Span/指标): " + (dg.dropped_logs || 0) + "/" + (dg.dropped_spans || 0) + "/" + (dg.dropped_metrics || 0)));
                b.appendChild(el("span", "num", "过期拒收: " + (dg.late_rejected || 0)));
                b.appendChild(el("span", "num", "刷盘错误: " + (dg.flush_errors || 0)));
                diagSlot.appendChild(b);
              }

              clearEl(gridSlot);
              const widgets = res.widgets || [];
              if (widgets.length === 0) {
                gridSlot.appendChild(el("div", "obs-empty-note", "当前组件包版本未声明 observability.metrics 或 dashboard 视图（仍可查看配置、审计与 Worker 日志）。"));
                return;
              }
              const grid = el("div", "obs-grid");
              widgets.forEach(function (w) {
                grid.appendChild(renderResolvedWidgetCard(w));
              });
              gridSlot.appendChild(grid);
            } catch (err) {
              clearEl(gridSlot);
              gridSlot.appendChild(el("div", "alert alert-danger", "加载组件 Dashboard 失败: " + (err.message || String(err))));
            }
          }

          refreshBtn.addEventListener("click", loadDashboard);
          verSel.addEventListener("change", loadDashboard);
          sinceSel.addEventListener("change", loadDashboard);
          await loadDashboard();
        }

        function renderActiveTabBody() {
          if (activeTab === "config") {
            renderConfigTab();
          } else if (activeTab === "logs") {
            renderLogsTab();
          } else {
            renderDashboardTab();
          }
        }

        renderHeaderTabs();
        renderActiveTabBody();
      }
    });
  }

  function openUploadPackageDrawer() {
    openDrawer({
      title: "上传组件包 (.zip)",
      subtitle: "符合 compctl 打包规范的独立 Worker 压缩包（含 manifest.yaml、config.schema.json 与 bin/<entrypoint>）",
      renderBody: function (body) {
        const fileIn = el("input");
        fileIn.type = "file";
        fileIn.accept = ".zip,application/zip";
        const errBox = el("div", "alert alert-danger hidden");
        const previewBox = el("div", "alert alert-info hidden");

        body.appendChild(buildFormField("选择 .zip 组件包 *", fileIn, "大小上限 32 MiB，自动执行路径穿越、符号链接、Zip Bomb、平台/协议与 Schema 校验；上传后不会自动运行。"));
        body.appendChild(previewBox);
        body.appendChild(errBox);

        body._submitHandler = async function () {
          setHidden(errBox, true);
          const f = fileIn.files && fileIn.files[0];
          if (!f) throw new Error("请先选择要上传的 .zip 文件");
          const fd = new FormData();
          fd.append("file", f);
          const res = await apiFetch("/api/v1/packages/upload", {
            method: "POST",
            body: fd
          });
          const pkg = res.package || {};
          showToast("组件包 " + pkg.id + "@" + pkg.version + " 上传校验成功（待审批）", "success");
          state.subTab.components = "packages";
          closeDrawer();
          await renderComponents();
        };
      },
      renderFooter: function (footer) {
        const cancelBtn = el("button", "btn btn-secondary", "取消");
        cancelBtn.type = "button";
        cancelBtn.addEventListener("click", closeDrawer);

        const upBtn = el("button", "btn btn-primary", "上传并校验");
        upBtn.type = "button";
        upBtn.addEventListener("click", async function () {
          const body = $("drawer-body");
          upBtn.disabled = true;
          upBtn.textContent = "上传校验中...";
          try {
            if (body._submitHandler) await body._submitHandler();
          } catch (err) {
            const errBox = body.querySelector(".alert-danger");
            if (errBox) {
              errBox.textContent = err.message || String(err);
              setHidden(errBox, false);
            }
          } finally {
            upBtn.disabled = false;
            upBtn.textContent = "上传并校验";
          }
        });
        footer.appendChild(cancelBtn);
        footer.appendChild(upBtn);
      }
    });
  }

  function openSchemaDrawer(desc) {
    openDrawer({
      title: "组件 JSON Schema 规范 · " + desc.type,
      subtitle: (desc.description || "") + (desc.version ? " (v" + desc.version + ")" : ""),
      renderBody: function (body) {
        const js = desc.json_schema || {};
        const props = js.properties || {};
        const reqSet = new Set(Array.isArray(js.required) ? js.required : []);
        const keys = Object.keys(props);
        const rows = keys.map(function (name) {
          const p = props[name] || {};
          const defText = p.default !== undefined ? JSON.stringify(p.default) : "-";
          const metaParts = [];
          if (p.minimum !== undefined) metaParts.push("min=" + p.minimum);
          if (p.maximum !== undefined) metaParts.push("max=" + p.maximum);
          if (Array.isArray(p.enum)) metaParts.push("enum=[" + p.enum.join(", ") + "]");
          if (p["x-resource-type"]) metaParts.push("x-resource-type=" + p["x-resource-type"]);
          if (p["x-secret-ref"]) metaParts.push("x-secret-ref=true");
          return [
            el("span", "mono", name),
            el("span", "mono", p.type || "-"),
            reqSet.has(name) ? buildStatusTag("必填", "warn") : el("span", "muted text-sm", "可选"),
            el("span", "mono", defText),
            el("span", "text-sm", (p.description || p.title || "-") + (metaParts.length ? " (" + metaParts.join(", ") + ")" : ""))
          ];
        });
        body.appendChild(buildTable(["字段名", "类型", "约束", "默认值", "说明"], rows, {
          emptyText: "该组件无需配置参数。"
        }));
      }
    });
  }

  // ===== 通用 JSON Schema 表单引擎（零组件特判）=====
  function buildJSONSchemaObjectEditor(schema, initialObj, options) {
    const opts = options || {};
    const props = (schema && schema.properties) || {};
    const reqSet = new Set(Array.isArray(schema && schema.required) ? schema.required : []);
    // Deterministic field ordering using x-order (falling back to schema property insertion order / alpha)
    const keys = Object.keys(props).sort(function (a, b) {
      const oa = props[a] && typeof props[a]["x-order"] === "number" ? props[a]["x-order"] : 9999;
      const ob = props[b] && typeof props[b]["x-order"] === "number" ? props[b]["x-order"] : 9999;
      if (oa !== ob) return oa - ob;
      return a.localeCompare(b);
    });
    const cur = initialObj && typeof initialObj === "object" ? initialObj : {};

    const container = el("div", opts.nested ? "schema-nested" : "");
    if (opts.title) {
      container.appendChild(el("div", "schema-nested-title", opts.title));
    }

    const readers = {};
    const writers = {};
    const nodesByKey = {};
    const valueGetters = {};
    const changeListeners = [];
    const sections = {};
    const sectionKeys = {};

    function getFieldParent(p, fieldName) {
      const secName = p["x-section"];
      if (!secName || opts.nested) {
        return container;
      }
      if (!sections[secName]) {
        const secCard = el("div", "schema-section");
        secCard.appendChild(el("div", "schema-section-title", secName));
        sections[secName] = secCard;
        sectionKeys[secName] = [];
        container.appendChild(secCard);
      }
      sectionKeys[secName].push(fieldName);
      return sections[secName];
    }

    function getLookupItems(kind) {
      const seen = {};
      const out = [];
      function add(val, lbl) {
        const v = String(val || "").trim();
        if (!v || seen[v]) return;
        seen[v] = true;
        out.push({ value: v, label: lbl || v });
      }
      const catalog = (state.activeConfig && state.activeConfig.model_catalog) || [];
      if (kind === "models") {
        catalog.forEach(function (m) { add(m.logical_model); add(m.model); });
        (state.models || []).forEach(function (m) { add(m.logical_model || m.id); add(m.model); });
        const mm = (state.activeConfig && state.activeConfig.model_mappings) || {};
        Object.keys(mm).forEach(function (k) { add(k); });
      } else if (kind === "channels") {
        catalog.forEach(function (m) { add(m.channel); });
        (state.models || []).forEach(function (m) { add(m.channel); });
      } else if (kind === "groups") {
        ((state.tenantsData && state.tenantsData.user_groups) || []).forEach(function (g) {
          add(g.id, g.name ? (g.name + " (" + g.id + ")") : g.id);
        });
      } else if (kind === "tenants") {
        ((state.tenantsData && state.tenantsData.tenants) || []).forEach(function (t) {
          add(t.id);
        });
      }
      return out;
    }

    function resolveLookupKind(p) {
      const dyn = p["x-lookup-by-field"];
      if (dyn && dyn.field && dyn.map && valueGetters[dyn.field]) {
        const fVal = String(valueGetters[dyn.field]());
        if (dyn.map[fVal]) return dyn.map[fVal];
      }
      return p["x-lookup"] || "";
    }

    function evalCondition(cond) {
      if (!cond || typeof cond !== "object") return true;
      if (Array.isArray(cond.all)) {
        return cond.all.every(evalCondition);
      }
      if (Array.isArray(cond.any)) {
        return cond.any.some(evalCondition);
      }
      if (!cond.field || !valueGetters[cond.field]) return true;
      const curVal = String(valueGetters[cond.field]());
      if (cond.equals !== undefined) return curVal === String(cond.equals);
      if (cond.not_equals !== undefined) return curVal !== String(cond.not_equals);
      if (Array.isArray(cond.in)) return cond.in.map(String).includes(curVal);
      if (Array.isArray(cond.not_in)) return !cond.not_in.map(String).includes(curVal);
      return true;
    }

    function notifyChange() {
      changeListeners.forEach(function (fn) { fn(); });
      if (opts && typeof opts.onChange === "function") {
        opts.onChange();
      }
    }

    keys.forEach(function (name) {
      const p = props[name] || {};
      if (p["x-hidden"]) {
        let hiddenVal = cur[name];
        readers[name] = function (out) {
          if (hiddenVal !== undefined && hiddenVal !== null && hiddenVal !== "") {
            out[name] = hiddenVal;
          }
        };
        writers[name] = function (obj) {
          hiddenVal = obj && obj[name] !== undefined ? obj[name] : undefined;
        };
        valueGetters[name] = function () { return hiddenVal !== undefined && hiddenVal !== null ? hiddenVal : ""; };
        return;
      }
      const title = p.title || name;
      const isReq = reqSet.has(name);
      const label = title === name ? name : (title + " (" + name + ")");
      const fullLabel = label + (isReq ? " *" : "");
      const initial = cur[name] !== undefined ? cur[name] : p.default;
      const parentBox = getFieldParent(p, name);

      const hints = [];
      if (p.description) hints.push(p.description);
      if (p.minimum !== undefined) hints.push("最小值: " + p.minimum);
      if (p.maximum !== undefined) hints.push("最大值: " + p.maximum);
      const hint = hints.join(" · ");

      // 1. x-resource-type -> 受信外部资源目录联动选择
      if (p["x-resource-type"]) {
        const resField = buildResourceRefField({
          labelText: fullLabel,
          resourceType: p["x-resource-type"],
          initialValue: initial !== undefined && initial !== null ? String(initial) : "",
          hintText: hint || "选择受管控的外部资源（密钥与地址统一隔离保管）"
        });
        nodesByKey[name] = resField.node;
        parentBox.appendChild(resField.node);
        readers[name] = function (out) {
          const val = resField.getValue();
          if (isReq && !val) throw new Error("字段 " + title + " 为必填项");
          if (val !== "" || isReq) out[name] = val;
        };
        writers[name] = function (obj) {
          const v = obj && obj[name] !== undefined ? obj[name] : p.default;
          resField.setValue(v !== undefined && v !== null ? String(v) : "");
        };
        valueGetters[name] = function () { return resField.getValue(); };
        return;
      }

      // 2. x-secret-ref -> 加密凭证库联动选择
      if (p["x-secret-ref"]) {
        const credField = buildCredentialRefField({
          labelText: fullLabel,
          initialValue: initial !== undefined && initial !== null ? String(initial) : "",
          hintText: hint || "从 AES-256-GCM 凭证库选择（不存储明文默认值）"
        });
        nodesByKey[name] = credField.node;
        parentBox.appendChild(credField.node);
        readers[name] = function (out) {
          const val = credField.getValue();
          if (isReq && !val) throw new Error("字段 " + title + " 为必填项");
          if (val !== "" || isReq) out[name] = val;
        };
        writers[name] = function (obj) {
          const v = obj && obj[name] !== undefined ? obj[name] : p.default;
          credField.setValue(v !== undefined && v !== null ? String(v) : "");
        };
        valueGetters[name] = function () { return credField.getValue(); };
        return;
      }

      // 3. boolean
      if (p.type === "boolean") {
        const boxWrap = el("label", "checkbox-row form-group");
        const cb = el("input");
        cb.type = "checkbox";
        cb.checked = Boolean(initial);
        cb.addEventListener("change", notifyChange);
        boxWrap.appendChild(cb);
        boxWrap.appendChild(el("span", "", fullLabel + (p.description ? " — " + p.description : "")));
        nodesByKey[name] = boxWrap;
        parentBox.appendChild(boxWrap);
        readers[name] = function (out) { out[name] = Boolean(cb.checked); };
        writers[name] = function (obj) {
          const v = obj && obj[name] !== undefined ? obj[name] : p.default;
          cb.checked = Boolean(v);
        };
        valueGetters[name] = function () { return Boolean(cb.checked); };
        return;
      }

      // 4. enum (supports x-enum-labels for readable UI labels)
      if (Array.isArray(p.enum) && p.enum.length > 0) {
        const sel = el("select");
        const lblMap = (p["x-enum-labels"] && typeof p["x-enum-labels"] === "object") ? p["x-enum-labels"] : {};
        p.enum.forEach(function (ev) {
          const keyStr = String(ev);
          const opt = el("option", "", lblMap[keyStr] || keyStr);
          opt.value = keyStr;
          sel.appendChild(opt);
        });
        if (initial !== undefined && initial !== null) sel.value = String(initial);
        sel.addEventListener("change", notifyChange);
        const grp = buildFormField(fullLabel, sel, hint);
        nodesByKey[name] = grp;
        parentBox.appendChild(grp);
        readers[name] = function (out) { out[name] = sel.value; };
        writers[name] = function (obj) {
          const v = obj && obj[name] !== undefined ? obj[name] : p.default;
          if (v !== undefined && v !== null) sel.value = String(v);
        };
        valueGetters[name] = function () { return sel.value; };
        return;
      }

      // 5. integer / number
      if (p.type === "integer" || p.type === "number") {
        const num = el("input");
        num.type = "number";
        if (p.type === "number") num.step = "any";
        if (p.minimum !== undefined) num.min = String(p.minimum);
        if (p.maximum !== undefined) num.max = String(p.maximum);
        if (initial !== undefined && initial !== null) num.value = String(initial);
        num.addEventListener("input", notifyChange);
        const grp = buildFormField(fullLabel, num, hint);
        nodesByKey[name] = grp;
        parentBox.appendChild(grp);
        readers[name] = function (out) {
          const raw = num.value.trim();
          if (raw === "") {
            if (isReq) throw new Error("字段 " + title + " 为必填项");
            return;
          }
          const parsed = p.type === "integer" ? parseInt(raw, 10) : parseFloat(raw);
          if (Number.isNaN(parsed)) throw new Error("字段 " + title + " 必须为数字");
          out[name] = parsed;
        };
        writers[name] = function (obj) {
          const v = obj && obj[name] !== undefined ? obj[name] : p.default;
          num.value = (v !== undefined && v !== null) ? String(v) : "";
        };
        valueGetters[name] = function () { return num.value; };
        return;
      }

      // 6. array (supports visual card list for object[], clickable x-lookup chips for string[])
      if (p.type === "array") {
        const itemType = p.items && p.items.type;
        if (itemType === "object" && p.items && p.items.properties) {
          const itemSchema = p.items;
          const wrap = el("div", "schema-array-wrap");
          const headBar = el("div", "schema-array-head");
          const headInfo = el("span", "text-sm muted", hint || ("配置" + title + "列表"));
          const addBtnLabel = p["x-add-label"] || ("+ 新增" + title);
          const addBtn = el("button", "btn btn-secondary btn-sm", addBtnLabel);
          addBtn.type = "button";
          headBar.appendChild(headInfo);
          headBar.appendChild(addBtn);
          wrap.appendChild(headBar);

          const cardsBox = el("div", "schema-array-list");
          wrap.appendChild(cardsBox);

          let cardEntries = [];
          const titleFields = Array.isArray(p["x-item-title-fields"]) ? p["x-item-title-fields"] : [];

          function formatCardTitle(idx, subEd) {
            const snap = subEd.readPartial ? subEd.readPartial() : {};
            const parts = titleFields.map(function (f) { return snap[f]; }).filter(function (v) {
              return v !== undefined && v !== null && String(v).trim() !== "";
            });
            return title + " #" + (idx + 1) + (parts.length > 0 ? " · " + parts.join(" → ") : "");
          }

          function refreshCardHeaders() {
            cardEntries.forEach(function (entry, idx) {
              entry.titleEl.textContent = formatCardTitle(idx, entry.editor);
            });
          }

          function addCard(itemVal, startCollapsed) {
            const card = el("div", "schema-array-card");
            const cardHead = el("div", "schema-array-card-head");
            const titleEl = el("span", "schema-array-card-title", title + " #" + (cardEntries.length + 1));
            const acts = el("div", "row-actions");
            let collapsed = Boolean(startCollapsed);
            const toggleBtn = el("button", "btn btn-secondary btn-sm", collapsed ? "展开" : "收起");
            toggleBtn.type = "button";
            const delBtn = el("button", "btn btn-danger-outline btn-sm", "删除");
            delBtn.type = "button";
            acts.appendChild(toggleBtn);
            acts.appendChild(delBtn);
            cardHead.appendChild(titleEl);
            cardHead.appendChild(acts);
            card.appendChild(cardHead);

            const bodyWrap = el("div", "schema-array-card-body");
            if (collapsed) setHidden(bodyWrap, true);

            const entryRef = { card: card, titleEl: titleEl, editor: null };
            const subEd = buildJSONSchemaObjectEditor(itemSchema, itemVal || {}, {
              nested: false,
              inArrayItem: true,
              onChange: function () {
                refreshCardHeaders();
                notifyChange();
              }
            });
            entryRef.editor = subEd;
            bodyWrap.appendChild(subEd.node);
            card.appendChild(bodyWrap);

            toggleBtn.addEventListener("click", function () {
              collapsed = !collapsed;
              setHidden(bodyWrap, collapsed);
              toggleBtn.textContent = collapsed ? "展开" : "收起";
            });
            delBtn.addEventListener("click", function () {
              const idx = cardEntries.indexOf(entryRef);
              if (idx >= 0) {
                cardEntries.splice(idx, 1);
                card.remove();
                refreshEmptyHint();
                refreshCardHeaders();
                notifyChange();
              }
            });

            cardEntries.push(entryRef);
            cardsBox.appendChild(card);
            refreshEmptyHint();
            refreshCardHeaders();
          }

          const emptyHint = el("div", "schema-array-empty", "暂无规则，点击右上角「" + addBtnLabel + "」添加。");
          cardsBox.appendChild(emptyHint);
          function refreshEmptyHint() {
            setHidden(emptyHint, cardEntries.length > 0);
          }

          function loadItems(arr) {
            cardEntries.forEach(function (e) { e.card.remove(); });
            cardEntries = [];
            let list = Array.isArray(arr) ? arr : [];
            if (list.length === 0 && p["x-default-one"]) {
              list = [{}];
            }
            if (list.length === 0) {
              refreshEmptyHint();
              return;
            }
            list.forEach(function (it, idx) {
              addCard(it, list.length > 2 && idx > 0);
            });
          }

          addBtn.addEventListener("click", function () {
            addCard({}, false);
            notifyChange();
          });

          loadItems(initial);

          const grp = buildFormField(fullLabel, wrap, "");
          nodesByKey[name] = grp;
          parentBox.appendChild(grp);
          readers[name] = function (out) {
            const arr = cardEntries.map(function (e) { return e.editor.read(); });
            if (isReq && arr.length === 0) throw new Error("字段 " + title + " 至少需要一项");
            out[name] = arr;
          };
          writers[name] = function (obj) {
            const v = obj && obj[name] !== undefined ? obj[name] : p.default;
            loadItems(v);
          };
          valueGetters[name] = function () {
            return cardEntries.map(function (e) { return e.editor.readPartial ? e.editor.readPartial() : {}; });
          };
          return;
        }
        const wrap = el("div");
        const ta = el("textarea");
        ta.rows = 3;
        if (itemType === "string") {
          ta.placeholder = "每行一个值（或英文逗号分隔），也可点击下方已有项快速勾选";
          if (Array.isArray(initial)) ta.value = initial.join("\n");
        } else {
          ta.className = "mono";
          ta.placeholder = "JSON 数组（如 []）";
          ta.value = Array.isArray(initial) ? JSON.stringify(initial, null, 2) : "[]";
        }
        wrap.appendChild(ta);

        let chipsRow = null;
        function renderArrayChips() {
          if (!chipsRow) return;
          clearEl(chipsRow);
          const lKind = resolveLookupKind(p);
          if (!lKind || itemType !== "string") return;
          const items = getLookupItems(lKind);
          if (items.length === 0) return;
          const activeSet = new Set(ta.value.split(/[\n,]/).map(function (s) { return s.trim(); }).filter(Boolean));
          items.forEach(function (it) {
            const on = activeSet.has(it.value);
            const btn = el("button", "lookup-chip" + (on ? " lookup-chip-active" : ""), (on ? "✓ " : "+ ") + it.label);
            btn.type = "button";
            btn.addEventListener("click", function () {
              const curArr = ta.value.split(/[\n,]/).map(function (s) { return s.trim(); }).filter(Boolean);
              const idx = curArr.indexOf(it.value);
              if (idx >= 0) {
                curArr.splice(idx, 1);
              } else {
                curArr.push(it.value);
              }
              ta.value = curArr.join("\n");
              renderArrayChips();
              notifyChange();
            });
            chipsRow.appendChild(btn);
          });
        }
        if (itemType === "string" && (p["x-lookup"] || p["x-lookup-by-field"])) {
          chipsRow = el("div", "lookup-chips");
          wrap.appendChild(chipsRow);
          ta.addEventListener("input", renderArrayChips);
          changeListeners.push(renderArrayChips);
          renderArrayChips();
        }
        ta.addEventListener("input", notifyChange);

        const grp = buildFormField(fullLabel + (itemType === "string" ? "" : " (JSON 数组)"), wrap, hint);
        nodesByKey[name] = grp;
        parentBox.appendChild(grp);
        readers[name] = function (out) {
          if (itemType === "string") {
            const items = ta.value.split(/[\n,]/).map(function (s) { return s.trim(); }).filter(Boolean);
            if (isReq && items.length === 0) throw new Error("字段 " + title + " 至少需要一项");
            if (items.length > 0 || isReq) out[name] = items;
          } else {
            const raw = ta.value.trim() || "[]";
            const parsed = JSON.parse(raw);
            if (!Array.isArray(parsed)) throw new Error("字段 " + title + " 必须是 JSON 数组");
            out[name] = parsed;
          }
        };
        writers[name] = function (obj) {
          const v = obj && obj[name] !== undefined ? obj[name] : p.default;
          if (itemType === "string") {
            ta.value = Array.isArray(v) ? v.join("\n") : "";
            renderArrayChips();
          } else {
            ta.value = Array.isArray(v) ? JSON.stringify(v, null, 2) : "[]";
          }
        };
        valueGetters[name] = function () { return ta.value; };
        return;
      }

      // 7. nested object
      if (p.type === "object") {
        if (p.properties && Object.keys(p.properties).length > 0) {
          const subEd = buildJSONSchemaObjectEditor(p, initial, { nested: true, title: fullLabel });
          nodesByKey[name] = subEd.node;
          parentBox.appendChild(subEd.node);
          readers[name] = function (out) { out[name] = subEd.read(); };
          writers[name] = function (obj) { subEd.write(obj ? obj[name] : undefined); };
          valueGetters[name] = function () { return subEd.read(); };
        } else {
          const ta = el("textarea");
          ta.rows = 4;
          ta.className = "mono";
          ta.value = initial !== undefined ? JSON.stringify(initial, null, 2) : "{}";
          const grp = buildFormField(fullLabel + " (JSON 对象)", ta, hint);
          nodesByKey[name] = grp;
          parentBox.appendChild(grp);
          readers[name] = function (out) {
            const raw = ta.value.trim() || "{}";
            const parsed = JSON.parse(raw);
            if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) {
              throw new Error("字段 " + title + " 必须是 JSON 对象");
            }
            out[name] = parsed;
          };
          writers[name] = function (obj) {
            const v = obj && obj[name] !== undefined ? obj[name] : (p.default || {});
            ta.value = JSON.stringify(v, null, 2);
          };
          valueGetters[name] = function () { return ta.value; };
        }
        return;
      }

      // 8. default string (supports x-lookup / x-lookup-by-field quick-select chips & datalist)
      const isLong = name.includes("prompt") || Boolean(p["x-multiline"]);
      const wrap = el("div");
      const inp = el(isLong ? "textarea" : "input");
      if (!isLong) {
        inp.type = "text";
      } else {
        inp.rows = 3;
      }
      if (p.placeholder) inp.placeholder = p.placeholder;
      if (initial !== undefined && initial !== null) inp.value = String(initial);
      inp.addEventListener("input", notifyChange);
      wrap.appendChild(inp);

      let strChipsRow = null;
      function renderStringChips() {
        if (!strChipsRow) return;
        clearEl(strChipsRow);
        const lKind = resolveLookupKind(p);
        if (!lKind) return;
        const items = getLookupItems(lKind);
        if (items.length === 0) return;
        items.forEach(function (it) {
          const active = inp.value.trim() === it.value;
          const btn = el("button", "lookup-chip" + (active ? " lookup-chip-active" : ""), it.label);
          btn.type = "button";
          btn.addEventListener("click", function () {
            inp.value = it.value;
            renderStringChips();
            notifyChange();
          });
          strChipsRow.appendChild(btn);
        });
      }
      if (!isLong && (p["x-lookup"] || p["x-lookup-by-field"])) {
        strChipsRow = el("div", "lookup-chips");
        wrap.appendChild(strChipsRow);
        inp.addEventListener("input", renderStringChips);
        changeListeners.push(renderStringChips);
        renderStringChips();
      }

      const grp = buildFormField(fullLabel, wrap, hint);
      nodesByKey[name] = grp;
      parentBox.appendChild(grp);
      readers[name] = function (out) {
        const val = inp.value.trim();
        if (isReq && !val) throw new Error("字段 " + title + " 为必填项");
        if (val !== "" || isReq) out[name] = val;
      };
      writers[name] = function (obj) {
        const v = obj && obj[name] !== undefined ? obj[name] : p.default;
        inp.value = (v !== undefined && v !== null) ? String(v) : "";
        renderStringChips();
      };
      valueGetters[name] = function () { return inp.value; };
    });

    // 通用声明式条件显隐（支持 equals / not_equals / in / not_in / all / any，并自动隐藏空区块）
    function syncVisibility() {
      keys.forEach(function (name) {
        const p = props[name] || {};
        const vw = p["x-visible-when"];
        if (vw && nodesByKey[name]) {
          setHidden(nodesByKey[name], !evalCondition(vw));
        }
      });
      Object.keys(sections).forEach(function (secName) {
        const childKeys = sectionKeys[secName] || [];
        const anyVisible = childKeys.some(function (ck) {
          return nodesByKey[ck] && !nodesByKey[ck].classList.contains("hidden");
        });
        setHidden(sections[secName], !anyVisible);
      });
    }
    changeListeners.push(syncVisibility);
    syncVisibility();

    return {
      node: container,
      readPartial: function () {
        const out = {};
        keys.forEach(function (k) {
          if (nodesByKey[k] && nodesByKey[k].classList.contains("hidden")) {
            return;
          }
          try {
            if (readers[k]) readers[k](out);
          } catch (_ignore) {
            if (valueGetters[k]) {
              const rawV = valueGetters[k]();
              if (rawV !== "" && rawV !== undefined && rawV !== null) out[k] = rawV;
            }
          }
        });
        return out;
      },
      read: function () {
        const out = {};
        keys.forEach(function (k) {
          if (nodesByKey[k] && nodesByKey[k].classList.contains("hidden")) {
            return;
          }
          if (readers[k]) readers[k](out);
        });
        return out;
      },
      write: function (obj) {
        keys.forEach(function (k) {
          if (writers[k]) writers[k](obj);
        });
        syncVisibility();
      }
    };
  }

  function openPackageDefaultConfigDrawer(pkg) {
    const schema = pkg.json_schema || {};
    const hasFields = schema.properties && Object.keys(schema.properties).length > 0;
    openDrawer({
      title: "默认配置模板 · " + pkg.id + "@" + pkg.version,
      subtitle: "可选。挂载新实例时自动带入这份配置，每个实例仍可单独修改。密钥请只填凭证引用名。",
      renderBody: function (body) {
        if (!hasFields) {
          body.appendChild(el("div", "empty-state", "该组件无配置字段，无需默认配置。"));
          return;
        }
        const formEditor = buildJSONSchemaObjectEditor(schema, pkg.default_config || {}, {});
        body.appendChild(formEditor.node);
        const errBox = el("div", "alert alert-danger hidden");
        body.appendChild(errBox);
        body._submitHandler = async function () {
          setHidden(errBox, true);
          await apiFetch("/api/v1/packages/default-config", {
            method: "POST",
            json: { id: pkg.id, version: pkg.version, config: formEditor.read() }
          });
          showToast("默认配置已保存", "success");
          closeDrawer();
          await refreshAfterPackageChange();
        };
        body._clearHandler = async function () {
          await apiFetch("/api/v1/packages/default-config", {
            method: "POST",
            json: { id: pkg.id, version: pkg.version, config: {} }
          });
          showToast("已清除默认配置", "success");
          closeDrawer();
          await refreshAfterPackageChange();
        };
      },
      renderFooter: function (footer) {
        const cancelBtn = el("button", "btn btn-secondary", "取消");
        cancelBtn.type = "button";
        cancelBtn.addEventListener("click", closeDrawer);
        footer.appendChild(cancelBtn);
        if (!hasFields) return;
        const clearBtn = el("button", "btn btn-danger-outline", "清除默认");
        clearBtn.type = "button";
        clearBtn.addEventListener("click", async function () {
          const body = $("drawer-body");
          try {
            if (body._clearHandler) await body._clearHandler();
          } catch (err) {
            showToast("清除失败: " + (err.message || String(err)), "error");
          }
        });
        footer.appendChild(clearBtn);
        const saveBtn = el("button", "btn btn-primary", "保存默认配置");
        saveBtn.type = "button";
        saveBtn.addEventListener("click", async function () {
          const body = $("drawer-body");
          saveBtn.disabled = true;
          try {
            if (body._submitHandler) await body._submitHandler();
          } catch (err) {
            const errBox = body.querySelector(".alert-danger");
            if (errBox) {
              errBox.textContent = err.message || String(err);
              setHidden(errBox, false);
            } else {
              showToast(err.message || String(err), "error");
            }
          } finally {
            saveBtn.disabled = false;
          }
        });
        footer.appendChild(saveBtn);
      }
    });
  }

  async function refreshAfterPackageChange() {
    if (state.activeTab === "components") {
      await renderComponents();
    } else {
      try {
        const r = await apiFetch("/api/v1/packages");
        state.packages = r.packages || [];
      } catch (_e) { /* non-admin or no bundle store */ }
    }
  }

  function findInstalledPackageForDescriptor(desc) {
    return (state.packages || []).find(function (p) {
      return p.id === desc.type && (!desc.version || p.version === desc.version);
    }) || null;
  }

  function openComponentDrawer(mode, defaultPipelineId, desc, existingInst) {
    const isEdit = mode === "edit" && existingInst;
    const pipelines = (state.activeConfig && state.activeConfig.pipelines) || [];
    const schema = desc.json_schema || {};
    const hasFields = schema.properties && Object.keys(schema.properties).length > 0;
    const pkgForDefaults = (!isEdit && desc.source === "worker_zip") ? findInstalledPackageForDescriptor(desc) : null;
    const currentCfg = (existingInst && existingInst.config) || (pkgForDefaults && pkgForDefaults.default_config) || {};

    openDrawer({
      title: isEdit ? ("编辑组件实例 · " + existingInst.id) : ("接入组件 · " + desc.type),
      subtitle: (desc.description || "按 JSON Schema 自动生成表单") + (desc.version ? " · v" + desc.version : ""),
      renderBody: function (body) {
        const pipeSel = el("select");
        pipelines.forEach(function (p) {
          const opt = el("option", "", p.id);
          opt.value = p.id;
          pipeSel.appendChild(opt);
        });
        pipeSel.value = defaultPipelineId || (pipelines[0] && pipelines[0].id) || "";
        if (isEdit) pipeSel.disabled = true;

        const idInput = el("input");
        idInput.type = "text";
        idInput.value = isEdit ? existingInst.id : (desc.type.replace(/[^a-z0-9]+/gi, "-") + "-" + String(Date.now()).slice(-4));
        if (isEdit) idInput.readOnly = true;

        const enabledLabel = el("label", "checkbox-row");
        const enabledCheck = el("input");
        enabledCheck.type = "checkbox";
        enabledCheck.checked = isEdit ? (existingInst.enabled !== false) : true;
        const mandatoryList = (state.activeConfig && state.activeConfig.mandatory_components) || ["mandatory_guard"];
        if (mandatoryList.includes(desc.type)) {
          enabledCheck.checked = true;
          enabledCheck.disabled = true;
        }
        enabledLabel.appendChild(enabledCheck);
        enabledLabel.appendChild(el("span", "", "挂载后立即启用该组件"));

        const topRow = el("div", "form-row-2");
        topRow.appendChild(buildFormField("目标 Pipeline", pipeSel));
        topRow.appendChild(buildFormField("实例 ID (Pipeline 内唯一)", idInput));
        body.appendChild(topRow);
        body.appendChild(enabledLabel);

        let editMode = hasFields ? "form" : "json";
        const formEditor = buildJSONSchemaObjectEditor(schema, currentCfg, {});
        const jsonArea = el("textarea", "json-editor-sm");
        jsonArea.value = JSON.stringify(currentCfg, null, 2);

        const headBar = el("div", "panel-header");
        headBar.appendChild(el("h4", "panel-title", "组件配置参数 (JSON Schema 自动适配)"));
        const modeBar = el("div");
        function renderModeToggle() {
          clearEl(modeBar);
          modeBar.appendChild(buildSegmented([
            { id: "form", label: "可视化表单" },
            { id: "json", label: "高级 JSON" }
          ], editMode, function (next) {
            if (next === "json" && editMode === "form") {
              try {
                jsonArea.value = JSON.stringify(formEditor.read(), null, 2);
              } catch (_e) {
                jsonArea.value = JSON.stringify(currentCfg, null, 2);
              }
            } else if (next === "form" && editMode === "json") {
              try {
                const parsed = JSON.parse(jsonArea.value || "{}");
                formEditor.write(parsed);
              } catch (err) {
                showToast("JSON 格式有误，无法同步回表单: " + err.message, "warn");
                return;
              }
            }
            editMode = next;
            renderModeToggle();
            setHidden(formWrap, editMode !== "form");
            setHidden(jsonWrap, editMode !== "json");
          }));
        }
        headBar.appendChild(modeBar);
        body.appendChild(headBar);
        renderModeToggle();

        const formWrap = el("div");
        if (!hasFields) {
          formWrap.appendChild(el("div", "empty-state", "该组件无配置字段，可直接保存挂载。"));
        } else {
          formWrap.appendChild(formEditor.node);
        }

        const jsonWrap = el("div");
        jsonWrap.appendChild(jsonArea);

        setHidden(formWrap, editMode !== "form");
        setHidden(jsonWrap, editMode !== "json");
        body.appendChild(formWrap);
        body.appendChild(jsonWrap);

        const errBox = el("div", "alert alert-danger hidden");
        body.appendChild(errBox);

        body._submitHandler = async function () {
          setHidden(errBox, true);
          const pid = pipeSel.value;
          const compId = idInput.value.trim();
          if (!pid || !compId) {
            throw new Error("目标 Pipeline 与实例 ID 不能为空");
          }
          let builtCfg = {};
          if (editMode === "json") {
            const raw = jsonArea.value.trim() || "{}";
            builtCfg = JSON.parse(raw);
          } else {
            builtCfg = formEditor.read();
          }

          await mutateAndPublishConfig(function (draft) {
            const p = (draft.pipelines || []).find(function (item) { return item.id === pid; });
            if (!p) throw new Error("Pipeline 不存在: " + pid);
            if (!p.components) p.components = [];

            if (isEdit) {
              let target = p.components.find(function (c) { return c.id === compId; });
              if (!target && draft.component_instances && draft.component_instances[compId]) {
                target = draft.component_instances[compId];
              }
              if (!target) throw new Error("未找到组件实例: " + compId);
              target.enabled = Boolean(enabledCheck.checked);
              target.config = builtCfg;
              if (desc.source === "worker_zip" && desc.version) {
                target.version = desc.version;
                target.digest = desc.digest;
              }
            } else {
              const hasRef = (p.component_refs || []).includes(compId);
              if (hasRef || p.components.some(function (c) { return c.id === compId; })) {
                throw new Error("实例 ID「" + compId + "」在该 Pipeline 中已存在，请更换。");
              }
              const newInst = {
                id: compId,
                type: desc.type,
                enabled: Boolean(enabledCheck.checked),
                config: builtCfg
              };
              if (desc.source === "worker_zip" && desc.version) {
                newInst.version = desc.version;
                newInst.digest = desc.digest;
              }
              p.components.push(newInst);
            }
          }, isEdit ? ("组件「" + compId + "」配置已更新") : ("组件「" + compId + "」已接入 Pipeline「" + pid + "」"));

          state.selectedPipelineId = pid;
          if (state.activeTab !== "pipelines") {
            state.subTab.components = "instances";
          }
          closeDrawer();
          await refreshAfterComponentMutation();
        };
      },
      renderFooter: function (footer) {
        const cancelBtn = el("button", "btn btn-secondary", "取消");
        cancelBtn.type = "button";
        cancelBtn.addEventListener("click", closeDrawer);

        const saveBtn = el("button", "btn btn-primary", "校验并保存发布");
        saveBtn.type = "button";
        saveBtn.addEventListener("click", async function () {
          const body = $("drawer-body");
          saveBtn.disabled = true;
          saveBtn.textContent = "提交校验中...";
          try {
            if (body._submitHandler) await body._submitHandler();
          } catch (err) {
            const errBox = body.querySelector(".alert-danger");
            if (errBox) {
              errBox.textContent = err.message || String(err);
              setHidden(errBox, false);
            } else {
              showToast(err.message || String(err), "error");
            }
          } finally {
            saveBtn.disabled = false;
            saveBtn.textContent = "校验并保存发布";
          }
        });
        footer.appendChild(cancelBtn);
        footer.appendChild(saveBtn);
      }
    });
  }

  async function refreshAfterComponentMutation() {
    if (state.activeTab === "pipelines") {
      await renderPipelines();
      return;
    }
    await renderComponents();
  }

  function findPipelineComponentConfig(pipelineCfg, cid) {
    if (!pipelineCfg) return null;
    const inline = (pipelineCfg.components || []).find(function (c) { return c.id === cid; });
    if (inline) return inline;
    const globalMap = state.activeConfig && state.activeConfig.component_instances;
    if (globalMap && globalMap[cid]) {
      return Object.assign({ id: cid }, globalMap[cid]);
    }
    return null;
  }

  function resolveDefaultEndpointURL() {
    const catalog = (state.activeConfig && state.activeConfig.model_catalog) || [];
    for (let i = 0; i < catalog.length; i += 1) {
      if (catalog[i] && typeof catalog[i].endpoint_url === "string" && /^https?:\/\//i.test(catalog[i].endpoint_url)) {
        return catalog[i].endpoint_url;
      }
    }
    const pipes = (state.activeConfig && state.activeConfig.pipelines) || [];
    for (let i = 0; i < pipes.length; i += 1) {
      const comps = pipes[i].components || [];
      for (let j = 0; j < comps.length; j += 1) {
        const cfg = comps[j].config || {};
        if (typeof cfg.endpoint_url === "string" && /^https?:\/\//i.test(cfg.endpoint_url)) {
          return cfg.endpoint_url;
        }
        if (cfg.routes && typeof cfg.routes === "object") {
          const modelKeys = Object.keys(cfg.routes);
          for (let m = 0; m < modelKeys.length; m += 1) {
            const arr = cfg.routes[modelKeys[m]];
            if (Array.isArray(arr)) {
              for (let r = 0; r < arr.length; r += 1) {
                if (arr[r] && typeof arr[r].endpoint_url === "string" && /^https?:\/\//i.test(arr[r].endpoint_url)) {
                  return arr[r].endpoint_url;
                }
              }
            }
          }
        }
      }
    }
    return window.location.origin + "/v1/chat/completions";
  }

  async function toggleComponentInstance(pipelineId, inst) {
    const nextEnabled = inst.enabled === false;
    try {
      await mutateAndPublishConfig(function (draft) {
        const p = (draft.pipelines || []).find(function (item) { return item.id === pipelineId; });
        if (!p) throw new Error("Pipeline 不存在");
        let target = (p.components || []).find(function (c) { return c.id === inst.id; });
        if (!target && draft.component_instances && draft.component_instances[inst.id]) {
          target = draft.component_instances[inst.id];
        }
        if (!target) throw new Error("组件实例不存在");
        target.enabled = nextEnabled;
      }, "组件「" + inst.id + "」已" + (nextEnabled ? "启用" : "禁用"));
      await refreshAfterComponentMutation();
    } catch (err) {
      showToast("操作失败: " + (err.message || String(err)), "error");
    }
  }

  async function confirmDeleteComponent(pipelineId, inst) {
    const ok = await showConfirm({
      title: "移除组件实例",
      message: "确定从 Pipeline「" + pipelineId + "」中移除组件实例「" + inst.id + " (" + inst.type + ")」吗？同时会清理其在 hook_order 中的排序条目。",
      confirmText: "确认移除",
      danger: true
    });
    if (!ok) return;

    try {
      await mutateAndPublishConfig(function (draft) {
        const p = (draft.pipelines || []).find(function (item) { return item.id === pipelineId; });
        if (!p) throw new Error("Pipeline 不存在");
        p.components = (p.components || []).filter(function (c) { return c.id !== inst.id; });
        if (Array.isArray(p.component_refs)) {
          p.component_refs = p.component_refs.filter(function (refId) { return refId !== inst.id; });
        }
        if (p.hook_order) {
          Object.keys(p.hook_order).forEach(function (hk) {
            p.hook_order[hk] = (p.hook_order[hk] || []).filter(function (cid) { return cid !== inst.id; });
            if (p.hook_order[hk].length === 0) delete p.hook_order[hk];
          });
        }
      }, "组件「" + inst.id + "」已移除并热更新快照");
      await refreshAfterComponentMutation();
    } catch (err) {
      showToast("移除失败: " + (err.message || String(err)), "error");
    }
  }

  // ===== 4. Pipeline 编排 (6 阶段生命周期流 + 源码编辑 + 回滚) =====
  async function renderPipelines() {
    const reqs = [apiFetch("/api/v1/pipelines"), apiFetch("/api/v1/components")];
    if (isPlatformAdmin()) {
      reqs.push(apiFetch("/api/v1/config/active"), apiFetch("/api/v1/config/versions"));
      reqs.push(apiFetch("/api/v1/packages").catch(function () { return { packages: [] }; }));
    }
    const results = await Promise.all(reqs);
    state.pipelinesData = results[0];
    state.components = results[1].components || [];
    if (results[4]) {
      state.packages = results[4].packages || [];
    }
    if (results[2]) {
      state.activeConfig = results[2].config;
    }
    if (results[3]) {
      state.versionsData = results[3];
    }

    const chains = (state.pipelinesData && state.pipelinesData.chains) || [];
    if (!state.selectedPipelineId || !chains.some(function (c) { return c.pipeline_id === state.selectedPipelineId; })) {
      state.selectedPipelineId = chains[0] ? chains[0].pipeline_id : "";
    }

    setPrimaryCTA("+ 新建 Pipeline", openNewPipelineDrawer, !isPlatformAdmin());

    const content = $("page-content");
    clearEl(content);

    const tabs = [
      { id: "visual", label: "可视化编排" },
      { id: "list", label: "Pipeline 列表 (" + chains.length + ")" }
    ];
    if (isPlatformAdmin()) {
      tabs.push({ id: "source", label: "源码配置" });
      tabs.push({ id: "versions", label: "版本历史" });
    }
    if (!tabs.some(function (t) { return t.id === state.subTab.pipelines; })) {
      state.subTab.pipelines = "visual";
    }

    content.appendChild(buildTabBar(tabs, state.subTab.pipelines, function (next) {
      state.subTab.pipelines = next;
      renderPipelines();
    }));

    const bodyBox = el("div", "dag-layout");
    content.appendChild(bodyBox);

    function renderPipelineBody() {
      clearEl(bodyBox);
      if (state.subTab.pipelines === "visual") {
        renderPipelineVisual(bodyBox);
      } else if (state.subTab.pipelines === "list") {
        renderPipelineListView(bodyBox);
      } else if (state.subTab.pipelines === "source") {
        renderPipelineSource(bodyBox);
      } else {
        renderPipelineVersions(bodyBox);
      }
    }

    renderPipelineBody();
  }

  function createArrowIcon(dir) {
    const svg = createSvgEl("svg", {
      viewBox: "0 0 16 16",
      fill: "none",
      stroke: "currentColor",
      "stroke-width": "1.6",
      "stroke-linecap": "round",
      "stroke-linejoin": "round",
      class: "dag-arrow",
      "aria-hidden": "true"
    });
    if (dir === "down") {
      svg.appendChild(createSvgEl("path", { d: "M8 3v10" }));
      svg.appendChild(createSvgEl("path", { d: "M4.5 9.5 8 13l3.5-3.5" }));
    } else {
      svg.appendChild(createSvgEl("path", { d: "M3 8h10" }));
      svg.appendChild(createSvgEl("path", { d: "M9.5 4.5 13 8l-3.5 3.5" }));
    }
    return svg;
  }

  function renderPipelineVisual(container) {
    const chains = (state.pipelinesData && state.pipelinesData.chains) || [];
    const chain = chains.find(function (c) { return c.pipeline_id === state.selectedPipelineId; });
    if (!chain) {
      container.appendChild(el("div", "panel empty-state", "暂无可展示的 Pipeline。"));
      return;
    }

    const descMap = getDescriptorMap();
    const compMap = {};
    (chain.components || []).forEach(function (c) { compMap[c.id] = c; });
    const mandatoryList = (state.activeConfig && state.activeConfig.mandatory_components) || ["mandatory_guard"];
    const rawPipe = state.activeConfig && (state.activeConfig.pipelines || []).find(function (p) {
      return p.id === chain.pipeline_id;
    });

    // 无框顶栏：Pipeline 选择、默认状态、授权概览与常用操作
    const filterBar = el("div", "filter-bar");
    const leftGrp = el("div", "toolbar-group");
    const pipeSel = el("select", "select-inline");
    chains.forEach(function (c) {
      const opt = el("option", "", "Pipeline: " + c.pipeline_id);
      opt.value = c.pipeline_id;
      pipeSel.appendChild(opt);
    });
    pipeSel.value = state.selectedPipelineId;
    pipeSel.addEventListener("change", function () {
      state.selectedPipelineId = pipeSel.value;
      clearEl(container);
      renderPipelineVisual(container);
    });
    leftGrp.appendChild(pipeSel);

    let isGlobalDef = false;
    let customHooks = [];
    if (isPlatformAdmin() && state.activeConfig) {
      isGlobalDef = state.activeConfig.default_pipeline_id === chain.pipeline_id;
      if (isGlobalDef) {
        leftGrp.appendChild(buildStatusTag("全局默认", "ok"));
      }
      const authGroups = (state.activeConfig.user_groups || []).filter(function (g) {
        return (g.allowed_pipelines || []).includes(chain.pipeline_id) || g.default_pipeline_id === chain.pipeline_id;
      });
      const authUsers = (state.activeConfig.api_keys || []).filter(function (k) {
        return !k.revoked && ((k.allowed_pipelines || []).includes(chain.pipeline_id) || k.default_pipeline_id === chain.pipeline_id);
      });
      customHooks = rawPipe && rawPipe.hook_order ? Object.keys(rawPipe.hook_order) : [];
      leftGrp.appendChild(el(
        "span",
        "text-sm muted",
        ((chain.components && chain.components.length) || 0) + " 个组件 · " +
        authGroups.length + " 个分组 / " + authUsers.length + " 个用户"
      ));
    }
    filterBar.appendChild(leftGrp);

    if (isPlatformAdmin()) {
      const rightGrp = el("div", "toolbar-group");
      if (!isGlobalDef && state.activeConfig) {
        const setDefBtn = el("button", "btn btn-secondary btn-sm", "设为默认");
        setDefBtn.type = "button";
        setDefBtn.addEventListener("click", async function () {
          try {
            await mutateAndPublishConfig(function (draft) {
              draft.default_pipeline_id = chain.pipeline_id;
            }, "已将「" + chain.pipeline_id + "」设为全局默认线路");
            await renderPipelines();
          } catch (err) {
            showToast("设置全局默认线路失败: " + (err.message || String(err)), "error");
          }
        });
        rightGrp.appendChild(setDefBtn);
      }
      if (customHooks.length > 0) {
        const resetOrderBtn = el("button", "btn btn-secondary btn-sm", "重置顺序");
        resetOrderBtn.type = "button";
        resetOrderBtn.addEventListener("click", async function () {
          try {
            await mutateAndPublishConfig(function (draft) {
              const p = (draft.pipelines || []).find(function (item) { return item.id === chain.pipeline_id; });
              if (p) delete p.hook_order;
            }, "已重置 Pipeline「" + chain.pipeline_id + "」的自定义 Hook 顺序");
            await renderPipelines();
          } catch (err) {
            showToast("重置失败: " + (err.message || String(err)), "error");
          }
        });
        rightGrp.appendChild(resetOrderBtn);
      }

      const addCompBtn = el("button", "btn btn-secondary btn-sm", "+ 添加组件");
      addCompBtn.type = "button";
      addCompBtn.addEventListener("click", function () {
        openAddComponentToPipelineDrawer(chain.pipeline_id);
      });
      rightGrp.appendChild(addCompBtn);

      const renamePipeBtn = el("button", "btn btn-secondary btn-sm", "重命名");
      renamePipeBtn.type = "button";
      renamePipeBtn.addEventListener("click", function () {
        openRenamePipelineDrawer(chain.pipeline_id);
      });
      rightGrp.appendChild(renamePipeBtn);

      const editPipeBtn = el("button", "btn btn-secondary btn-sm", "修改");
      editPipeBtn.type = "button";
      editPipeBtn.addEventListener("click", function () {
        openEditPipelineDrawer(chain.pipeline_id);
      });
      rightGrp.appendChild(editPipeBtn);

      const clonePipeBtn = el("button", "btn btn-secondary btn-sm", "复制");
      clonePipeBtn.type = "button";
      clonePipeBtn.addEventListener("click", function () {
        openClonePipelineDrawer(chain.pipeline_id);
      });
      rightGrp.appendChild(clonePipeBtn);

      const delPipeBtn = el("button", "btn btn-danger-outline btn-sm", "删除");
      delPipeBtn.type = "button";
      delPipeBtn.title = chains.length <= 1 ? "至少保留一条 Pipeline（点击查看说明）" : "删除当前 Pipeline";
      delPipeBtn.addEventListener("click", function () {
        confirmDeletePipeline(chain.pipeline_id);
      });
      rightGrp.appendChild(delPipeBtn);
      filterBar.appendChild(rightGrp);
    }
    container.appendChild(filterBar);

    if (state.selectedPipelineStageIdx < 0 || state.selectedPipelineStageIdx >= LIFECYCLE_STAGES.length) {
      state.selectedPipelineStageIdx = 0;
    }

    // 1. 水平 6 阶段有向生命周期 DAG
    const dagCanvas = el("div", "dag-canvas");
    const dagTrack = el("div", "dag-track");
    dagTrack.appendChild(el("span", "dag-terminal", "入口"));

    LIFECYCLE_STAGES.forEach(function (stage, sIdx) {
      dagTrack.appendChild(createArrowIcon("right"));

      const uniqueComps = {};
      stage.hooks.forEach(function (hid) {
        const ids = (chain.hook_order && chain.hook_order[hid]) || [];
        ids.forEach(function (cid) { uniqueComps[cid] = true; });
      });
      const compCount = Object.keys(uniqueComps).length;

      const nodeBtn = el("button", "dag-node" + (state.selectedPipelineStageIdx === sIdx ? " active" : ""));
      nodeBtn.type = "button";
      nodeBtn.dataset.stageIdx = String(sIdx);

      const topRow = el("div", "dag-node-top");
      topRow.appendChild(el("span", "dag-step-num", String(sIdx + 1)));
      topRow.appendChild(el("span", "muted", compCount > 0 ? (compCount + " 组件") : "空闲"));
      nodeBtn.appendChild(topRow);

      nodeBtn.appendChild(el("div", "dag-node-title", stage.title));
      nodeBtn.appendChild(el("div", "dag-node-hooks", stage.hooks.join(" · ")));

      nodeBtn.addEventListener("click", function () {
        state.selectedPipelineStageIdx = sIdx;
        clearEl(container);
        renderPipelineVisual(container);
      });
      dagTrack.appendChild(nodeBtn);
    });

    dagTrack.appendChild(createArrowIcon("right"));
    dagTrack.appendChild(el("span", "dag-terminal", "响应"));
    dagCanvas.appendChild(dagTrack);
    container.appendChild(dagCanvas);

    // 2. 当前选中阶段的 Hook 与内部组件链详情
    const activeStage = LIFECYCLE_STAGES[state.selectedPipelineStageIdx] || LIFECYCLE_STAGES[0];
    const inspector = el("div", "panel dag-inspector");
    const inspHead = el("div", "panel-header");
    const inspLeft = el("div");
    inspLeft.appendChild(el("h3", "panel-title", "阶段 " + (state.selectedPipelineStageIdx + 1) + " · " + activeStage.title));
    inspLeft.appendChild(el("p", "panel-desc", activeStage.subtitle));
    inspHead.appendChild(inspLeft);

    if (isPlatformAdmin()) {
      const quickAddBtn = el("button", "btn btn-secondary btn-sm", "+ 挂载组件到当前 Pipeline");
      quickAddBtn.type = "button";
      quickAddBtn.addEventListener("click", function () {
        openAddComponentToPipelineDrawer(chain.pipeline_id);
      });
      inspHead.appendChild(quickAddBtn);
    }
    inspector.appendChild(inspHead);

    const hooksStack = el("div", "dag-hooks-stack");
    activeStage.hooks.forEach(function (hookId, hIdx) {
      if (hIdx > 0) {
        const conn = el("div", "dag-hook-connector");
        conn.appendChild(createArrowIcon("down"));
        hooksStack.appendChild(conn);
      }

      const hookCard = el("div", "dag-hook-card");
      const hHead = el("div", "dag-hook-head");
      const titleWrap = el("div", "dag-hook-title-wrap");
      titleWrap.appendChild(el("span", "dag-hook-badge", hookId));
      const cleanName = (HOOK_NAMES[hookId] || hookId).replace(hookId + " ", "");
      titleWrap.appendChild(el("span", "dag-hook-name", cleanName));
      hHead.appendChild(titleWrap);

      const orderedIds = (chain.hook_order && chain.hook_order[hookId]) || [];
      hHead.appendChild(el("span", "text-sm muted", orderedIds.length > 0 ? (orderedIds.length + " 个组件按序执行") : "未挂载"));
      hookCard.appendChild(hHead);

      if (orderedIds.length === 0) {
        hookCard.appendChild(el("div", "text-sm muted", "此 Hook 暂未挂载组件"));
      } else {
        const compChain = el("div", "dag-comp-chain");
        orderedIds.forEach(function (cid, idx) {
          if (idx > 0) {
            const arrWrap = el("span", "dag-comp-arrow");
            arrWrap.appendChild(createArrowIcon("right"));
            compChain.appendChild(arrWrap);
          }

          const comp = compMap[cid];
          const compNode = el("div", "dag-comp-node");
          const topBlock = el("div");

          const cHead = el("div", "dag-comp-head");
          const idRow = el("div", "dag-comp-id-row");
          idRow.appendChild(el("span", "text-sm muted num", "#" + (idx + 1)));
          idRow.appendChild(el("span", "mono", cid));
          cHead.appendChild(idRow);

          if (comp && mandatoryList.includes(comp.type)) {
            cHead.appendChild(buildStatusTag("强制", "mandatory"));
          }
          topBlock.appendChild(cHead);
          topBlock.appendChild(el("div", "mono text-sm muted", comp ? comp.type : "-"));
          compNode.appendChild(topBlock);

          const actions = el("div", "dag-comp-actions");
          if (isPlatformAdmin() && orderedIds.length > 1) {
            const leftBtn = el("button", "btn btn-secondary btn-sm", "←");
            leftBtn.type = "button";
            leftBtn.title = "前移执行顺序";
            leftBtn.disabled = idx === 0;
            leftBtn.addEventListener("click", function () {
              reorderHookComponent(chain.pipeline_id, hookId, orderedIds, idx, idx - 1);
            });

            const rightBtn = el("button", "btn btn-secondary btn-sm", "→");
            rightBtn.type = "button";
            rightBtn.title = "后移执行顺序";
            rightBtn.disabled = idx === orderedIds.length - 1;
            rightBtn.addEventListener("click", function () {
              reorderHookComponent(chain.pipeline_id, hookId, orderedIds, idx, idx + 1);
            });

            actions.appendChild(leftBtn);
            actions.appendChild(rightBtn);
          }

          const rawInst = state.activeConfig && (state.activeConfig.pipelines || [])
            .find(function (p) { return p.id === chain.pipeline_id; });
          const inst = findPipelineComponentConfig(rawInst, cid);
          const d = comp && descMap[comp.type];

          const detailBtn = el("button", "btn btn-secondary btn-sm", "详情");
          detailBtn.type = "button";
          detailBtn.addEventListener("click", function () {
            openComponentDetailDrawer({
              component_id: comp ? comp.type : cid,
              instance_id: cid,
              pipeline_id: chain.pipeline_id,
              version: (inst && inst.version) || (d && d.version) || "",
              inst: inst,
              desc: d,
              initialTab: "dashboard"
            });
          });
          actions.appendChild(detailBtn);

          if (isPlatformAdmin()) {
            const cfgBtn = el("button", "btn btn-secondary btn-sm", "配置");
            cfgBtn.type = "button";
            cfgBtn.addEventListener("click", function () {
              if (d && inst) {
                openComponentDrawer("edit", chain.pipeline_id, d, inst);
              } else {
                showToast("未找到组件实例元数据", "warn");
              }
            });
            actions.appendChild(cfgBtn);

            if (comp && !mandatoryList.includes(comp.type)) {
              const rmBtn = el("button", "btn btn-danger-outline btn-sm", "移除");
              rmBtn.type = "button";
              rmBtn.title = "从该 Pipeline 中移除此组件实例";
              rmBtn.addEventListener("click", function () {
                confirmDeleteComponent(chain.pipeline_id, { id: cid, type: comp.type });
              });
              actions.appendChild(rmBtn);
            }
          }

          compNode.appendChild(actions);
          compChain.appendChild(compNode);
        });
        hookCard.appendChild(compChain);
      }

      hooksStack.appendChild(hookCard);
    });

    inspector.appendChild(hooksStack);
    container.appendChild(inspector);
  }

  async function reorderHookComponent(pipelineId, hookId, currentOrder, fromIdx, toIdx) {
    if (toIdx < 0 || toIdx >= currentOrder.length) return;
    const nextOrder = currentOrder.slice();
    const moved = nextOrder.splice(fromIdx, 1)[0];
    nextOrder.splice(toIdx, 0, moved);

    try {
      await mutateAndPublishConfig(function (draft) {
        const p = (draft.pipelines || []).find(function (item) { return item.id === pipelineId; });
        if (!p) throw new Error("Pipeline 不存在");
        if (!p.hook_order) p.hook_order = {};
        p.hook_order[hookId] = nextOrder;

        // 保证 H08 / H09 相对顺序不变式（Kernel 强制要求二者相对顺序一致）
        if (hookId === "H08" || hookId === "H09") {
          const siblingHook = hookId === "H08" ? "H09" : "H08";
          const sibOrder = p.hook_order[siblingHook];
          if (Array.isArray(sibOrder) && sibOrder.length > 1) {
            const rank = {};
            nextOrder.forEach(function (cid, i) { rank[cid] = i; });
            p.hook_order[siblingHook] = sibOrder.slice().sort(function (a, b) {
              const ra = rank[a] !== undefined ? rank[a] : 9999;
              const rb = rank[b] !== undefined ? rank[b] : 9999;
              return ra - rb;
            });
          }
        }
      }, "已调整 " + hookId + " 阶段顺序并发布快照");
      await renderPipelines();
    } catch (err) {
      showToast("调整顺序失败: " + (err.message || String(err)), "error");
    }
  }

  function renderPipelineSource(container) {
    const panel = el("div", "panel");
    const header = el("div", "panel-header");
    const hLeft = el("div");
    hLeft.appendChild(el("h3", "panel-title", "全量网关配置源码 (JSON / YAML)"));
    hLeft.appendChild(el("p", "panel-desc", "支持直接编辑 JSON 或粘贴 YAML 配置，发布前必须先通过内核静态门禁与 Schema 校验。"));
    header.appendChild(hLeft);
    panel.appendChild(header);

    const ta = el("textarea", "code-editor");
    ta.value = state.activeConfig ? JSON.stringify(state.activeConfig, null, 2) : "{}";
    panel.appendChild(ta);

    const statusBanner = el("div", "alert hidden");
    const btnBar = el("div", "toolbar-group");
    const valBtn = el("button", "btn btn-secondary", "校验配置 (Validate)");
    valBtn.type = "button";
    const pubBtn = el("button", "btn btn-primary", "发布并原子生效 (Publish)");
    pubBtn.type = "button";

    valBtn.addEventListener("click", async function () {
      setHidden(statusBanner, true);
      try {
        const res = await apiFetch("/api/v1/config/validate", {
          method: "POST",
          headers: { "Content-Type": "text/plain" },
          body: ta.value
        });
        statusBanner.className = "alert alert-success";
        statusBanner.textContent = "校验通过！目标版本: " + (res.version || "-") + "（包含 " + ((res.chains && res.chains.length) || 0) + " 条 Pipeline）";
        setHidden(statusBanner, false);
      } catch (err) {
        statusBanner.className = "alert alert-danger";
        statusBanner.textContent = "校验未通过: " + (err.message || String(err));
        setHidden(statusBanner, false);
      }
    });

    pubBtn.addEventListener("click", async function () {
      setHidden(statusBanner, true);
      try {
        const res = await apiFetch("/api/v1/config/publish", {
          method: "POST",
          headers: { "Content-Type": "text/plain" },
          body: ta.value
        });
        showToast("配置已发布生效，当前版本: " + (res.version || "-"), "success");
        await renderPipelines();
      } catch (err) {
        statusBanner.className = "alert alert-danger";
        statusBanner.textContent = "发布失败: " + (err.message || String(err));
        setHidden(statusBanner, false);
      }
    });

    btnBar.appendChild(valBtn);
    btnBar.appendChild(pubBtn);
    panel.appendChild(btnBar);
    panel.appendChild(statusBanner);
    container.appendChild(panel);
  }

  function renderPipelineVersions(container) {
    const panel = el("div", "panel");
    const activeVer = (state.versionsData && state.versionsData.active_version) || "";
    const list = ((state.versionsData && state.versionsData.versions) || []).slice().reverse();

    const rows = list.map(function (v) {
      const isActive = v.version === activeVer;
      const actionCell = el("div", "row-actions");
      if (isActive) {
        actionCell.appendChild(buildStatusTag("当前生效", "ok"));
      } else {
        const rbBtn = el("button", "btn btn-secondary btn-sm", "回滚到此版本");
        rbBtn.type = "button";
        rbBtn.addEventListener("click", async function () {
          const ok = await showConfirm({
            title: "回滚配置快照",
            message: "确定将网关热回滚至历史快照版本「" + v.version + "」吗？",
            confirmText: "确认回滚",
            danger: true
          });
          if (!ok) return;
          try {
            await apiFetch("/api/v1/config/rollback", {
              method: "POST",
              json: { version: v.version }
            });
            showToast("已回滚至版本 " + v.version, "success");
            await renderPipelines();
          } catch (err) {
            showToast("回滚失败: " + (err.message || String(err)), "error");
          }
        });
        actionCell.appendChild(rbBtn);
      }
      return [
        el("span", "mono", v.version),
        el("span", "num text-sm", formatTime(v.published_at)),
        v.published_by || "-",
        actionCell
      ];
    });

    panel.appendChild(buildTable(["快照版本号", "发布时间", "发布人", "状态 / 操作"], rows, {
      emptyText: "暂无历史快照记录。"
    }));
    container.appendChild(panel);
  }

  function openNewPipelineDrawer() {
    const groups = (state.activeConfig && state.activeConfig.user_groups) || [];
    openDrawer({
      title: "新建 Pipeline",
      subtitle: "自动挂载 mandatory_guard 与可选基础路由组件；默认不主动暴露给未授权用户，可按需设为全局默认或授权给用户组。",
      renderBody: function (body) {
        const idInput = el("input");
        idInput.type = "text";
        idInput.placeholder = "例如 pipe-prod";

        const includeRouterLabel = el("label", "checkbox-row");
        const includeRouter = el("input");
        includeRouter.type = "checkbox";
        includeRouter.checked = true;
        includeRouterLabel.appendChild(includeRouter);
        includeRouterLabel.appendChild(el("span", "", "同时挂载 router_catalog（自动复用全局模型与渠道目录）"));

        const setGlobalDefLabel = el("label", "checkbox-row");
        const setGlobalDefCheck = el("input");
        setGlobalDefCheck.type = "checkbox";
        setGlobalDefCheck.checked = false;
        setGlobalDefLabel.appendChild(setGlobalDefCheck);
        setGlobalDefLabel.appendChild(el("span", "", "创建后设为全局默认线路（所有用户默认改走此 Pipeline）"));

        const groupChecks = [];
        const groupBox = el("div", "form-group");
        if (groups.length > 0) {
          groupBox.appendChild(el("label", "", "可选：直接授权给用户组"));
          groups.forEach(function (g) {
            const lbl = el("label", "checkbox-row");
            const chk = el("input");
            chk.type = "checkbox";
            chk.checked = false;
            lbl.appendChild(chk);
            lbl.appendChild(el("span", "", (g.name || g.id) + " (" + g.id + ")"));
            groupBox.appendChild(lbl);
            groupChecks.push({ id: g.id, chk: chk });
          });
        }

        const errBox = el("div", "alert alert-danger hidden");
        body.appendChild(buildFormField("新 Pipeline ID", idInput, "建议使用小写字母、数字和连字符。"));
        body.appendChild(includeRouterLabel);
        body.appendChild(setGlobalDefLabel);
        if (groups.length > 0) body.appendChild(groupBox);
        body.appendChild(errBox);

        body._submitHandler = async function () {
          setHidden(errBox, true);
          const pid = idInput.value.trim();
          if (!pid || /\s/.test(pid)) {
            throw new Error("请输入不包含空格的 Pipeline ID");
          }
          const defaultEndpoint = resolveDefaultEndpointURL();
          await mutateAndPublishConfig(function (draft) {
            if ((draft.pipelines || []).some(function (p) { return p.id === pid; })) {
              throw new Error("Pipeline ID「" + pid + "」已存在");
            }
            const comps = [{
              id: pid + "-guard",
              type: "mandatory_guard",
              enabled: true,
              config: { policy_version: draft.policy_version || "v1", blocked_patterns: ["BLOCK_ME"] }
            }];
            if (includeRouter.checked) {
              const hasGlobalCatalog = Array.isArray(draft.model_catalog) && draft.model_catalog.length > 0;
              const routerCfg = { strategy: "priority", cooldown_seconds: 10 };
              if (!hasGlobalCatalog) {
                routerCfg.routes = {
                  "gpt-4o-mini": [{
                    model: "gpt-4o-mini",
                    channel: "openai-primary",
                    provider: "openai",
                    endpoint_url: defaultEndpoint,
                    credential_ref: "mock-upstream-key",
                    allow_private: true,
                    priority: 1,
                    weight: 10,
                    cost_per_1k_tokens: 0.002
                  }]
                };
              }
              comps.push({
                id: pid + "-router",
                type: "router_catalog",
                enabled: true,
                config: routerCfg
              });
            }
            draft.pipelines.push({ id: pid, components: comps });
            if (setGlobalDefCheck.checked) {
              draft.default_pipeline_id = pid;
            }
            const grantedGroups = {};
            groupChecks.forEach(function (gc) { if (gc.chk.checked) grantedGroups[gc.id] = true; });
            (draft.user_groups || []).forEach(function (g) {
              if (grantedGroups[g.id]) {
                g.allowed_pipelines = Array.from(new Set((g.allowed_pipelines || []).concat([pid])));
              }
            });
          }, "Pipeline「" + pid + "」已创建并生效");

          state.selectedPipelineId = pid;
          closeDrawer();
          await renderPipelines();
        };
      },
      renderFooter: function (footer) {
        const cancelBtn = el("button", "btn btn-secondary", "取消");
        cancelBtn.type = "button";
        cancelBtn.addEventListener("click", closeDrawer);

        const saveBtn = el("button", "btn btn-primary", "创建并发布");
        saveBtn.type = "button";
        saveBtn.addEventListener("click", async function () {
          const body = $("drawer-body");
          saveBtn.disabled = true;
          try {
            if (body._submitHandler) await body._submitHandler();
          } catch (err) {
            const errBox = body.querySelector(".alert-danger");
            if (errBox) {
              errBox.textContent = err.message || String(err);
              setHidden(errBox, false);
            }
          } finally {
            saveBtn.disabled = false;
          }
        });
        footer.appendChild(cancelBtn);
        footer.appendChild(saveBtn);
      }
    });
  }

  function parseCSVTokens(text) {
    return String(text || "")
      .split(/[,\n]+/)
      .map(function (s) { return s.trim(); })
      .filter(Boolean);
  }

  function replacePipelineIDInList(list, oldId, newId) {
    const out = [];
    (list || []).forEach(function (item) {
      const next = item === oldId ? newId : item;
      if (!out.includes(next)) out.push(next);
    });
    return out;
  }

  function renderPipelineListView(container) {
    const chains = (state.pipelinesData && state.pipelinesData.chains) || [];
    const active = state.activeConfig;
    const panel = el("div", "panel");
    const head = el("div", "panel-header");
    head.appendChild(el("h3", "panel-title", "全部 Pipeline 列表 (" + chains.length + ")"));
    if (isPlatformAdmin()) {
      const addBtn = el("button", "btn btn-primary btn-sm", "+ 新建 Pipeline");
      addBtn.type = "button";
      addBtn.addEventListener("click", openNewPipelineDrawer);
      head.appendChild(addBtn);
    }
    panel.appendChild(head);

    const rows = chains.map(function (chain) {
      const pid = chain.pipeline_id;
      const isGlobalDef = Boolean(active && active.default_pipeline_id === pid);
      const authGroups = active ? (active.user_groups || []).filter(function (g) {
        return (g.allowed_pipelines || []).includes(pid) || g.default_pipeline_id === pid;
      }).length : 0;
      const authUsers = active ? (active.api_keys || []).filter(function (k) {
        return !k.revoked && ((k.allowed_pipelines || []).includes(pid) || k.default_pipeline_id === pid);
      }).length : 0;

      const actions = el("div", "row-actions");
      const openBtn = el("button", "btn btn-secondary btn-sm", "编排");
      openBtn.type = "button";
      openBtn.addEventListener("click", function () {
        state.selectedPipelineId = pid;
        state.subTab.pipelines = "visual";
        renderPipelines();
      });
      actions.appendChild(openBtn);

      if (isPlatformAdmin()) {
        const renBtn = el("button", "btn btn-secondary btn-sm", "重命名");
        renBtn.type = "button";
        renBtn.addEventListener("click", function () { openRenamePipelineDrawer(pid); });
        actions.appendChild(renBtn);

        const editBtn = el("button", "btn btn-secondary btn-sm", "修改");
        editBtn.type = "button";
        editBtn.addEventListener("click", function () { openEditPipelineDrawer(pid); });
        actions.appendChild(editBtn);

        if (!isGlobalDef && active) {
          const defBtn = el("button", "btn btn-secondary btn-sm", "设为默认");
          defBtn.type = "button";
          defBtn.addEventListener("click", async function () {
            try {
              await mutateAndPublishConfig(function (draft) {
                draft.default_pipeline_id = pid;
              }, "已将「" + pid + "」设为全局默认线路");
              await renderPipelines();
            } catch (err) {
              showToast("设置全局默认线路失败: " + (err.message || String(err)), "error");
            }
          });
          actions.appendChild(defBtn);
        }

        const cloneBtn = el("button", "btn btn-secondary btn-sm", "复制");
        cloneBtn.type = "button";
        cloneBtn.addEventListener("click", function () { openClonePipelineDrawer(pid); });
        actions.appendChild(cloneBtn);

        const delBtn = el("button", "btn btn-danger-outline btn-sm", "删除");
        delBtn.type = "button";
        delBtn.addEventListener("click", function () { confirmDeletePipeline(pid); });
        actions.appendChild(delBtn);
      }

      return [
        el("span", "mono", pid),
        isGlobalDef ? buildStatusTag("全局默认", "ok") : el("span", "text-sm muted", "普通线路"),
        el("span", "num", String((chain.components && chain.components.length) || 0)),
        el("span", "text-sm muted", authGroups + " 分组 / " + authUsers + " 用户"),
        actions
      ];
    });

    panel.appendChild(buildTable(["Pipeline ID", "角色", "组件数", "授权范围", "操作"], rows, {
      emptyText: "暂无 Pipeline。"
    }));
    container.appendChild(panel);
  }

  function openRenamePipelineDrawer(pipelineId) {
    openDrawer({
      title: "重命名 Pipeline · " + pipelineId,
      subtitle: "更新 Pipeline ID 并自动同步更新全部默认绑定、授权与路由映射。",
      renderBody: function (body) {
        const curInput = el("input");
        curInput.type = "text";
        curInput.value = pipelineId;
        curInput.readOnly = true;

        const nextInput = el("input");
        nextInput.type = "text";
        nextInput.value = pipelineId;
        nextInput.placeholder = "输入新的 Pipeline ID（不能包含空格）";

        const errBox = el("div", "alert alert-danger hidden");
        body.appendChild(buildFormField("当前 Pipeline ID", curInput));
        body.appendChild(buildFormField("新 Pipeline ID *", nextInput, "字母、数字或连字符组合，且不能与已有 Pipeline 重复。"));
        body.appendChild(errBox);

        body._submitHandler = async function () {
          setHidden(errBox, true);
          const newId = nextInput.value.trim();
          if (!newId || /\s/.test(newId)) {
            throw new Error("Pipeline ID 不能为空且不能包含空格");
          }
          if (newId === pipelineId) {
            closeDrawer();
            return;
          }

          await mutateAndPublishConfig(function (draft) {
            const target = (draft.pipelines || []).find(function (p) { return p.id === pipelineId; });
            if (!target) throw new Error("未找到 Pipeline: " + pipelineId);
            if ((draft.pipelines || []).some(function (p) { return p.id === newId; })) {
              throw new Error("Pipeline ID「" + newId + "」已存在");
            }
            target.id = newId;

            if (draft.default_pipeline_id === pipelineId) {
              draft.default_pipeline_id = newId;
            }
            Object.keys(draft.entrypoint_mappings || {}).forEach(function (k) {
              if (draft.entrypoint_mappings[k] === pipelineId) draft.entrypoint_mappings[k] = newId;
            });
            Object.keys(draft.model_mappings || {}).forEach(function (k) {
              if (draft.model_mappings[k] === pipelineId) draft.model_mappings[k] = newId;
            });
            (draft.user_groups || []).forEach(function (g) {
              g.allowed_pipelines = replacePipelineIDInList(g.allowed_pipelines, pipelineId, newId);
              if (g.default_pipeline_id === pipelineId) g.default_pipeline_id = newId;
            });
            (draft.tenants || []).forEach(function (t) {
              t.allowed_pipelines = replacePipelineIDInList(t.allowed_pipelines, pipelineId, newId);
              if (t.default_pipeline_id === pipelineId) t.default_pipeline_id = newId;
            });
            (draft.api_keys || []).forEach(function (k) {
              k.allowed_pipelines = replacePipelineIDInList(k.allowed_pipelines, pipelineId, newId);
              if (k.default_pipeline_id === pipelineId) k.default_pipeline_id = newId;
            });
            if (Array.isArray(draft.model_catalog)) {
              draft.model_catalog.forEach(function (entry) {
                if (Array.isArray(entry.pipelines) && entry.pipelines.length > 0) {
                  entry.pipelines = replacePipelineIDInList(entry.pipelines, pipelineId, newId);
                }
              });
            }
          }, "已将 Pipeline「" + pipelineId + "」重命名为「" + newId + "」");

          state.selectedPipelineId = newId;
          closeDrawer();
          await renderPipelines();
        };
      },
      renderFooter: function (footer) {
        const cancelBtn = el("button", "btn btn-secondary", "取消");
        cancelBtn.type = "button";
        cancelBtn.addEventListener("click", closeDrawer);

        const saveBtn = el("button", "btn btn-primary", "确认重命名");
        saveBtn.type = "button";
        saveBtn.addEventListener("click", async function () {
          const body = $("drawer-body");
          saveBtn.disabled = true;
          saveBtn.textContent = "保存中...";
          try {
            if (body._submitHandler) await body._submitHandler();
          } catch (err) {
            const errBox = body.querySelector(".alert-danger");
            if (errBox) {
              errBox.textContent = err.message || String(err);
              setHidden(errBox, false);
            } else {
              showToast(err.message || String(err), "error");
            }
          } finally {
            saveBtn.disabled = false;
            saveBtn.textContent = "确认重命名";
          }
        });
        footer.appendChild(cancelBtn);
        footer.appendChild(saveBtn);
      }
    });
  }

  function openEditPipelineDrawer(pipelineId) {
    const active = state.activeConfig;
    const rawPipe = active && (active.pipelines || []).find(function (p) { return p.id === pipelineId; });
    if (!rawPipe) {
      showToast("未找到 Pipeline 配置: " + pipelineId, "warn");
      return;
    }

    const mandatoryList = (active && active.mandatory_components) || ["mandatory_guard"];
    const globalInstances = (active && active.component_instances) || {};
    const workingComps = [];
    (rawPipe.component_refs || []).forEach(function (refId) {
      const inst = globalInstances[refId];
      if (inst) {
        workingComps.push({
          refType: "ref",
          id: refId,
          type: inst.type,
          enabled: inst.enabled !== false,
          mandatory: mandatoryList.includes(inst.type),
          raw: deepClone(inst)
        });
      }
    });
    (rawPipe.components || []).forEach(function (c) {
      workingComps.push({
        refType: "inline",
        id: c.id,
        type: c.type,
        enabled: c.enabled !== false,
        mandatory: mandatoryList.includes(c.type),
        raw: deepClone(c)
      });
    });

    const initialEntryKeys = Object.keys(active.entrypoint_mappings || {}).filter(function (k) {
      return active.entrypoint_mappings[k] === pipelineId;
    });
    const initialModelKeys = Object.keys(active.model_mappings || {}).filter(function (k) {
      return active.model_mappings[k] === pipelineId;
    });

    openDrawer({
      title: "编辑 Pipeline · " + pipelineId,
      subtitle: "支持重命名 Pipeline、调整组件执行顺序/启停/移除、绑定租户授权及入口/模型路由映射。",
      renderBody: function (body) {
        const globalDefLabel = el("label", "checkbox-row");
        const globalDefCheck = el("input");
        globalDefCheck.type = "checkbox";
        globalDefCheck.checked = active.default_pipeline_id === pipelineId;
        globalDefLabel.appendChild(globalDefCheck);
        globalDefLabel.appendChild(el("span", "", "设为全局默认线路（所有用户默认走此 Pipeline）"));

        const idInput = el("input");
        idInput.type = "text";
        idInput.value = pipelineId;

        const entryInput = el("input");
        entryInput.type = "text";
        entryInput.placeholder = "例如 /v1/chat/completions, /v1/responses";
        entryInput.value = initialEntryKeys.join(", ");

        const modelMapInput = el("input");
        modelMapInput.type = "text";
        modelMapInput.placeholder = "例如 gpt-4o, claude-3-5-sonnet";
        modelMapInput.value = initialModelKeys.join(", ");

        const resetHookOrderLabel = el("label", "checkbox-row");
        const resetHookOrderCheck = el("input");
        resetHookOrderCheck.type = "checkbox";
        resetHookOrderCheck.checked = false;
        resetHookOrderLabel.appendChild(resetHookOrderCheck);
        resetHookOrderLabel.appendChild(el("span", "", "保存时清空自定义 Hook 顺序覆盖 (全部按下方组件顺序编译)"));

        body.appendChild(buildFormField("Pipeline ID (重命名将自动级联更新所有绑定引用)", idInput, "不能包含空格；同一网关快照内唯一。"));
        body.appendChild(globalDefLabel);

        const mapRow = el("div", "form-row-2");
        mapRow.appendChild(buildFormField("入口路径映射 (entrypoint_mappings)", entryInput, "多个路径用英文逗号分隔。"));
        mapRow.appendChild(buildFormField("模型直接映射 (model_mappings)", modelMapInput, "多个逻辑模型用英文逗号分隔。"));
        body.appendChild(mapRow);

        const compSection = el("div", "form-group");
        compSection.appendChild(el("label", "", "已挂载组件序列 (" + workingComps.length + ")"));
        const compListBox = el("div");
        compSection.appendChild(compListBox);
        compSection.appendChild(resetHookOrderLabel);
        body.appendChild(compSection);

        function renderCompRows() {
          clearEl(compListBox);
          if (workingComps.length === 0) {
            compListBox.appendChild(el("div", "empty-state", "当前无组件"));
            return;
          }
          const rows = workingComps.map(function (item, idx) {
            const enableCheck = el("input");
            enableCheck.type = "checkbox";
            enableCheck.checked = item.enabled;
            enableCheck.disabled = item.mandatory;
            enableCheck.addEventListener("change", function () {
              item.enabled = Boolean(enableCheck.checked);
            });

            const actBox = el("div", "row-actions");
            const upBtn = el("button", "btn btn-secondary btn-sm", "↑");
            upBtn.type = "button";
            upBtn.disabled = idx === 0;
            upBtn.addEventListener("click", function () {
              const moved = workingComps.splice(idx, 1)[0];
              workingComps.splice(idx - 1, 0, moved);
              resetHookOrderCheck.checked = true;
              renderCompRows();
            });

            const downBtn = el("button", "btn btn-secondary btn-sm", "↓");
            downBtn.type = "button";
            downBtn.disabled = idx === workingComps.length - 1;
            downBtn.addEventListener("click", function () {
              const moved = workingComps.splice(idx, 1)[0];
              workingComps.splice(idx + 1, 0, moved);
              resetHookOrderCheck.checked = true;
              renderCompRows();
            });
            actBox.appendChild(upBtn);
            actBox.appendChild(downBtn);

            if (!item.mandatory) {
              const rmBtn = el("button", "btn btn-danger-outline btn-sm", "移除");
              rmBtn.type = "button";
              rmBtn.addEventListener("click", function () {
                workingComps.splice(idx, 1);
                renderCompRows();
              });
              actBox.appendChild(rmBtn);
            }

            return [
              el("span", "mono", item.id),
              el("span", "text-sm", item.type + (item.refType === "ref" ? " [ref]" : "")),
              enableCheck,
              actBox
            ];
          });
          compListBox.appendChild(buildTable(["实例 ID", "组件类型", "启用", "顺序 / 移除"], rows));
        }
        renderCompRows();

        const groupControls = [];
        const groupSection = el("div", "form-group");
        groupSection.appendChild(el("label", "", "按用户组授权（组内成员自动获得权限）"));
        const userGroups = (active && active.user_groups) || [];
        if (userGroups.length === 0) {
          groupSection.appendChild(el("div", "text-sm muted", "暂无用户组，可在「用户与密钥 → 用户分组」创建。"));
        } else {
          const allKeys = (active && active.api_keys) || [];
          const gRows = userGroups.map(function (g) {
            const allowCheck = el("input");
            allowCheck.type = "checkbox";
            allowCheck.checked = (g.allowed_pipelines || []).includes(pipelineId) || g.default_pipeline_id === pipelineId;

            const defCheck = el("input");
            defCheck.type = "checkbox";
            defCheck.checked = g.default_pipeline_id === pipelineId;
            defCheck.addEventListener("change", function () { if (defCheck.checked) allowCheck.checked = true; });
            allowCheck.addEventListener("change", function () { if (!allowCheck.checked) defCheck.checked = false; });

            const memberCount = allKeys.filter(function (k) {
              return !k.revoked && (k.group_ids || []).includes(g.id);
            }).length;
            groupControls.push({ groupId: g.id, allowCheck: allowCheck, defCheck: defCheck });
            return [
              el("span", "mono", (g.name || g.id) + " (" + g.id + ")"),
              el("span", "num text-sm", memberCount + " 人"),
              allowCheck,
              defCheck
            ];
          });
          groupSection.appendChild(buildTable(["用户组", "成员数", "允许使用", "设为该组默认"], gRows));
        }
        body.appendChild(groupSection);

        const keyControls = [];
        const keySection = el("div", "form-group");
        keySection.appendChild(el("label", "", "按个人（用户 / API Key）授权"));
        const activeKeys = ((active && active.api_keys) || []).filter(function (k) { return !k.revoked; });
        if (activeKeys.length === 0) {
          keySection.appendChild(el("div", "text-sm muted", "暂无有效 API Key。"));
        } else {
          const kRows = activeKeys.map(function (k) {
            const allowCheck = el("input");
            allowCheck.type = "checkbox";
            allowCheck.checked = (k.allowed_pipelines || []).includes(pipelineId) || k.default_pipeline_id === pipelineId;

            const defCheck = el("input");
            defCheck.type = "checkbox";
            defCheck.checked = k.default_pipeline_id === pipelineId;
            defCheck.addEventListener("change", function () { if (defCheck.checked) allowCheck.checked = true; });
            allowCheck.addEventListener("change", function () { if (!allowCheck.checked) defCheck.checked = false; });

            keyControls.push({ keyId: k.id, allowCheck: allowCheck, defCheck: defCheck });
            return [
              el("span", "mono", k.subject_id + " (" + k.id + ")"),
              el("span", "text-sm muted", (k.group_ids && k.group_ids.length) ? k.group_ids.join(", ") : "-"),
              allowCheck,
              defCheck
            ];
          });
          keySection.appendChild(buildTable(["用户 (Key)", "所属分组", "允许使用", "设为个人默认"], kRows));
        }
        body.appendChild(keySection);

        const tenantControls = [];
        const tenantDetails = el("details", "form-group");
        const tenantSummary = el("summary", "text-sm muted", "高级：租户级授权覆盖（兼容多租户隔离）");
        tenantDetails.appendChild(tenantSummary);
        const tenants = (active && active.tenants) || [];
        if (tenants.length > 0) {
          const tRows = tenants.map(function (t) {
            const allowCheck = el("input");
            allowCheck.type = "checkbox";
            allowCheck.checked = (t.allowed_pipelines || []).includes(pipelineId) || t.default_pipeline_id === pipelineId;

            const defCheck = el("input");
            defCheck.type = "checkbox";
            defCheck.checked = t.default_pipeline_id === pipelineId;

            defCheck.addEventListener("change", function () {
              if (defCheck.checked) allowCheck.checked = true;
            });
            allowCheck.addEventListener("change", function () {
              if (!allowCheck.checked) defCheck.checked = false;
            });

            tenantControls.push({ tenantId: t.id, allowCheck: allowCheck, defCheck: defCheck });
            return [
              el("span", "mono", t.id),
              allowCheck,
              defCheck,
              el("span", "text-sm muted", t.default_pipeline_id || "-")
            ];
          });
          tenantDetails.appendChild(buildTable(["租户 ID", "允许使用", "设为默认", "原默认 Pipeline"], tRows));
        }
        body.appendChild(tenantDetails);

        const errBox = el("div", "alert alert-danger hidden");
        body.appendChild(errBox);

        body._submitHandler = async function () {
          setHidden(errBox, true);
          const newId = idInput.value.trim();
          if (!newId || /\s/.test(newId)) {
            throw new Error("Pipeline ID 不能为空且不能包含空格");
          }
          const nextEntries = parseCSVTokens(entryInput.value);
          const nextModels = parseCSVTokens(modelMapInput.value);

          await mutateAndPublishConfig(function (draft) {
            if (newId !== pipelineId && (draft.pipelines || []).some(function (p) { return p.id === newId; })) {
              throw new Error("目标 Pipeline ID「" + newId + "」已存在");
            }
            const p = (draft.pipelines || []).find(function (item) { return item.id === pipelineId; });
            if (!p) throw new Error("Pipeline 不存在: " + pipelineId);

            p.id = newId;
            const nextInline = [];
            const nextRefs = [];
            const activeIds = {};
            workingComps.forEach(function (item) {
              activeIds[item.id] = true;
              if (item.refType === "ref") {
                if (draft.component_instances && draft.component_instances[item.id]) {
                  draft.component_instances[item.id].enabled = Boolean(item.enabled);
                }
                nextRefs.push(item.id);
              } else {
                const cloned = deepClone(item.raw);
                cloned.enabled = Boolean(item.enabled);
                nextInline.push(cloned);
              }
            });
            p.components = nextInline;
            if (nextRefs.length > 0) {
              p.component_refs = nextRefs;
            } else {
              delete p.component_refs;
            }

            if (resetHookOrderCheck.checked) {
              delete p.hook_order;
            } else if (p.hook_order) {
              Object.keys(p.hook_order).forEach(function (hk) {
                p.hook_order[hk] = (p.hook_order[hk] || []).filter(function (cid) { return Boolean(activeIds[cid]); });
                if (p.hook_order[hk].length === 0) delete p.hook_order[hk];
              });
              if (Object.keys(p.hook_order).length === 0) delete p.hook_order;
            }

            // 同步入口与模型映射到新 Pipeline
            if (!draft.entrypoint_mappings) draft.entrypoint_mappings = {};
            Object.keys(draft.entrypoint_mappings).forEach(function (k) {
              if (draft.entrypoint_mappings[k] === pipelineId) {
                delete draft.entrypoint_mappings[k];
              }
            });
            nextEntries.forEach(function (ep) {
              const cur = draft.entrypoint_mappings[ep];
              if (cur && cur !== pipelineId && cur !== newId) {
                throw new Error("入口路径「" + ep + "」已绑定至 Pipeline「" + cur + "」，请先解绑");
              }
              draft.entrypoint_mappings[ep] = newId;
            });

            if (!draft.model_mappings) draft.model_mappings = {};
            Object.keys(draft.model_mappings).forEach(function (k) {
              if (draft.model_mappings[k] === pipelineId) {
                delete draft.model_mappings[k];
              }
            });
            nextModels.forEach(function (mk) {
              const cur = draft.model_mappings[mk];
              if (cur && cur !== pipelineId && cur !== newId) {
                throw new Error("逻辑模型「" + mk + "」已绑定至 Pipeline「" + cur + "」，请先解绑");
              }
              draft.model_mappings[mk] = newId;
            });

            // 同步全局默认线路、用户组权限、个人权限与租户权限（含重命名级联）
            if (globalDefCheck.checked) {
              draft.default_pipeline_id = newId;
            } else if (draft.default_pipeline_id === pipelineId) {
              draft.default_pipeline_id = "";
            }

            const ctrlByGroup = {};
            groupControls.forEach(function (ctrl) { ctrlByGroup[ctrl.groupId] = ctrl; });
            (draft.user_groups || []).forEach(function (g) {
              let allowed = replacePipelineIDInList(g.allowed_pipelines, pipelineId, newId);
              if (g.default_pipeline_id === pipelineId) {
                g.default_pipeline_id = newId;
              }
              const ctrl = ctrlByGroup[g.id];
              if (ctrl) {
                if (ctrl.allowCheck.checked) {
                  if (!allowed.includes(newId)) allowed.push(newId);
                } else {
                  allowed = allowed.filter(function (pid) { return pid !== newId; });
                }
                if (ctrl.defCheck.checked) {
                  g.default_pipeline_id = newId;
                  if (!allowed.includes(newId)) allowed.push(newId);
                } else if (g.default_pipeline_id === newId) {
                  g.default_pipeline_id = "";
                }
              }
              g.allowed_pipelines = allowed;
            });

            const ctrlByKey = {};
            keyControls.forEach(function (ctrl) { ctrlByKey[ctrl.keyId] = ctrl; });
            (draft.api_keys || []).forEach(function (k) {
              let allowed = replacePipelineIDInList(k.allowed_pipelines, pipelineId, newId);
              if (k.default_pipeline_id === pipelineId) {
                k.default_pipeline_id = newId;
              }
              const ctrl = ctrlByKey[k.id];
              if (ctrl) {
                if (ctrl.allowCheck.checked) {
                  if (!allowed.includes(newId)) allowed.push(newId);
                } else {
                  allowed = allowed.filter(function (pid) { return pid !== newId; });
                }
                if (ctrl.defCheck.checked) {
                  k.default_pipeline_id = newId;
                  if (!allowed.includes(newId)) allowed.push(newId);
                } else if (k.default_pipeline_id === newId) {
                  k.default_pipeline_id = "";
                }
              }
              k.allowed_pipelines = allowed;
            });

            const ctrlByTenant = {};
            tenantControls.forEach(function (ctrl) { ctrlByTenant[ctrl.tenantId] = ctrl; });
            (draft.tenants || []).forEach(function (t) {
              let allowed = replacePipelineIDInList(t.allowed_pipelines, pipelineId, newId);
              if (t.default_pipeline_id === pipelineId) {
                t.default_pipeline_id = newId;
              }
              const ctrl = ctrlByTenant[t.id];
              if (ctrl) {
                if (ctrl.allowCheck.checked) {
                  if (!allowed.includes(newId)) allowed.push(newId);
                } else {
                  allowed = allowed.filter(function (pid) { return pid !== newId; });
                }
                if (ctrl.defCheck.checked) {
                  t.default_pipeline_id = newId;
                  if (!allowed.includes(newId)) allowed.push(newId);
                } else if (t.default_pipeline_id === newId) {
                  t.default_pipeline_id = allowed[0] || "";
                }
              }
              t.allowed_pipelines = allowed;
            });

            if (newId !== pipelineId && Array.isArray(draft.model_catalog)) {
              draft.model_catalog.forEach(function (entry) {
                if (Array.isArray(entry.pipelines) && entry.pipelines.length > 0) {
                  entry.pipelines = replacePipelineIDInList(entry.pipelines, pipelineId, newId);
                }
              });
            }
          }, "Pipeline「" + newId + "」已保存并热更新生效");

          state.selectedPipelineId = newId;
          closeDrawer();
          await renderPipelines();
        };
      },
      renderFooter: function (footer) {
        const cancelBtn = el("button", "btn btn-secondary", "取消");
        cancelBtn.type = "button";
        cancelBtn.addEventListener("click", closeDrawer);

        const saveBtn = el("button", "btn btn-primary", "保存 Pipeline 并发布");
        saveBtn.type = "button";
        saveBtn.addEventListener("click", async function () {
          const body = $("drawer-body");
          saveBtn.disabled = true;
          saveBtn.textContent = "校验发布中...";
          try {
            if (body._submitHandler) await body._submitHandler();
          } catch (err) {
            const errBox = body.querySelector(".alert-danger");
            if (errBox) {
              errBox.textContent = err.message || String(err);
              setHidden(errBox, false);
            } else {
              showToast(err.message || String(err), "error");
            }
          } finally {
            saveBtn.disabled = false;
            saveBtn.textContent = "保存 Pipeline 并发布";
          }
        });
        footer.appendChild(cancelBtn);
        footer.appendChild(saveBtn);
      }
    });
  }

  async function mountWithDefaultConfig(pipelineId, desc) {
    const mandatoryList = (state.activeConfig && state.activeConfig.mandatory_components) || ["mandatory_guard"];
    const pkg = desc.source === "worker_zip" ? findInstalledPackageForDescriptor(desc) : null;
    const cfg = deepClone((pkg && pkg.default_config) || {});
    const instId = desc.type.replace(/[^a-z0-9]+/gi, "-") + "-" + String(Date.now()).slice(-4);
    await mutateAndPublishConfig(function (draft) {
      const p = (draft.pipelines || []).find(function (item) { return item.id === pipelineId; });
      if (!p) throw new Error("Pipeline 不存在: " + pipelineId);
      if (!p.components) p.components = [];
      const inst = { id: instId, type: desc.type, enabled: true, config: cfg };
      if (desc.source === "worker_zip" && desc.version) {
        inst.version = desc.version;
        inst.digest = desc.digest;
      }
      if (mandatoryList.includes(desc.type)) inst.enabled = true;
      p.components.push(inst);
    }, "组件「" + instId + "」已用默认配置挂载到 Pipeline「" + pipelineId + "」");
    closeDrawer();
    await refreshAfterComponentMutation();
  }

  function openAddComponentToPipelineDrawer(pipelineId) {
    let keyword = "";
    openDrawer({
      title: "为 Pipeline「" + pipelineId + "」添加组件",
      subtitle: "支持从内置治理组件与已安装的 Worker ZIP 插件包中挑选挂载，下一步自动适配 Schema 配置表单。",
      renderBody: function (body) {
        const search = el("input", "search-input");
        search.type = "search";
        search.placeholder = "搜索组件类型、版本或描述...";
        body.appendChild(buildFormField("筛选可用组件", search));

        const listBox = el("div");
        body.appendChild(listBox);

        function renderRows() {
          clearEl(listBox);
          const list = (state.components || []).filter(function (c) {
            if (!keyword) return true;
            return [c.type, c.version, c.description].some(function (x) {
              return String(x || "").toLowerCase().includes(keyword.toLowerCase());
            });
          });
          const rows = list.map(function (c) {
            const btnBox = el("div", "row-actions");
            const quickBtn = el("button", "btn btn-secondary btn-sm", "默认配置挂载");
            quickBtn.type = "button";
            quickBtn.title = "不弹表单，直接用默认配置模板（或 Schema 默认值）挂载，稍后可点「配置」修改";
            quickBtn.addEventListener("click", async function () {
              quickBtn.disabled = true;
              try {
                await mountWithDefaultConfig(pipelineId, c);
              } catch (err) {
                showToast("默认配置挂载失败: " + (err.message || String(err)) + "（可改用「挂载并配置」手填必填项）", "error");
              } finally {
                quickBtn.disabled = false;
              }
            });
            btnBox.appendChild(quickBtn);
            const btn = el("button", "btn btn-primary btn-sm", "挂载并配置");
            btn.type = "button";
            btn.addEventListener("click", function () {
              openComponentDrawer("create", pipelineId, c, null);
            });
            btnBox.appendChild(btn);
            const nameCell = el("div", "cell-stack");
            nameCell.appendChild(el("span", "", componentDisplayName(c.type)));
            nameCell.appendChild(el("span", "mono text-sm muted", c.type));
            return [
              nameCell,
              el("span", "mono text-sm", c.version || "-"),
              el("span", "text-sm muted", (c.mounted_hooks || []).join(", ") || "-"),
              c.description || "-",
              btnBox
            ];
          });
          listBox.appendChild(buildTable(["组件", "版本", "Hooks", "说明", "操作"], rows, {
            emptyText: "无匹配组件"
          }));
        }

        search.addEventListener("input", function () {
          keyword = search.value.trim();
          renderRows();
        });
        renderRows();
      },
      renderFooter: function (footer) {
        const closeBtn = el("button", "btn btn-secondary", "关闭");
        closeBtn.type = "button";
        closeBtn.addEventListener("click", closeDrawer);
        footer.appendChild(closeBtn);
      }
    });
  }

  function openClonePipelineDrawer(sourcePipelineId) {
    openDrawer({
      title: "复制 Pipeline · " + sourcePipelineId,
      subtitle: "深拷贝源 Pipeline 的全部组件实例、配置、component_refs 与 hook_order 到一条新 Pipeline。",
      renderBody: function (body) {
        const idInput = el("input");
        idInput.type = "text";
        idInput.value = sourcePipelineId + "-copy";

        const copyAuthLabel = el("label", "checkbox-row");
        const copyAuthCheck = el("input");
        copyAuthCheck.type = "checkbox";
        copyAuthCheck.checked = false;
        copyAuthLabel.appendChild(copyAuthCheck);
        copyAuthLabel.appendChild(el("span", "", "同步赋予相同用户组 / 租户对新 Pipeline 的访问权限"));

        const errBox = el("div", "alert alert-danger hidden");
        body.appendChild(buildFormField("目标新 Pipeline ID", idInput, "建议包含环境或实验标识，例如 " + sourcePipelineId + "-canary。"));
        body.appendChild(copyAuthLabel);
        body.appendChild(errBox);

        body._submitHandler = async function () {
          setHidden(errBox, true);
          const newId = idInput.value.trim();
          if (!newId || /\s/.test(newId)) {
            throw new Error("新 Pipeline ID 不能为空且不能包含空格");
          }
          await mutateAndPublishConfig(function (draft) {
            if ((draft.pipelines || []).some(function (p) { return p.id === newId; })) {
              throw new Error("Pipeline ID「" + newId + "」已存在");
            }
            const src = (draft.pipelines || []).find(function (p) { return p.id === sourcePipelineId; });
            if (!src) throw new Error("源 Pipeline 不存在: " + sourcePipelineId);
            const cloned = deepClone(src);
            cloned.id = newId;
            draft.pipelines.push(cloned);

            if (copyAuthCheck.checked) {
              (draft.user_groups || []).forEach(function (g) {
                if ((g.allowed_pipelines || []).includes(sourcePipelineId) || g.default_pipeline_id === sourcePipelineId) {
                  g.allowed_pipelines = Array.from(new Set((g.allowed_pipelines || []).concat([newId])));
                }
              });
              (draft.tenants || []).forEach(function (t) {
                if ((t.allowed_pipelines || []).includes(sourcePipelineId) || t.default_pipeline_id === sourcePipelineId) {
                  t.allowed_pipelines = Array.from(new Set((t.allowed_pipelines || []).concat([newId])));
                }
              });
            }
          }, "已从「" + sourcePipelineId + "」复制创建 Pipeline「" + newId + "」");

          state.selectedPipelineId = newId;
          closeDrawer();
          await renderPipelines();
        };
      },
      renderFooter: function (footer) {
        const cancelBtn = el("button", "btn btn-secondary", "取消");
        cancelBtn.type = "button";
        cancelBtn.addEventListener("click", closeDrawer);

        const saveBtn = el("button", "btn btn-primary", "复制并发布");
        saveBtn.type = "button";
        saveBtn.addEventListener("click", async function () {
          const body = $("drawer-body");
          saveBtn.disabled = true;
          try {
            if (body._submitHandler) await body._submitHandler();
          } catch (err) {
            const errBox = body.querySelector(".alert-danger");
            if (errBox) {
              errBox.textContent = err.message || String(err);
              setHidden(errBox, false);
            }
          } finally {
            saveBtn.disabled = false;
          }
        });
        footer.appendChild(cancelBtn);
        footer.appendChild(saveBtn);
      }
    });
  }

  async function confirmDeletePipeline(pipelineId) {
    const active = state.activeConfig;
    const pipelines = (active && active.pipelines) || [];
    if (pipelines.length <= 1) {
      showToast("网关至少需要保留一条 Pipeline，无法删除唯一链路。", "warn");
      return;
    }
    if (active.default_pipeline_id === pipelineId) {
      showToast("当前 Pipeline 是全局默认线路，请先将其他 Pipeline 设为全局默认后再删除。", "error");
      return;
    }
    const blockingGroups = (active.user_groups || []).filter(function (g) {
      return g.default_pipeline_id === pipelineId;
    }).map(function (g) { return "Group:" + (g.name || g.id); });
    const blockingTenants = (active.tenants || []).filter(function (t) {
      return t.default_pipeline_id === pipelineId;
    }).map(function (t) { return "Tenant:" + t.id; });
    const blockingKeys = (active.api_keys || []).filter(function (k) {
      return k.default_pipeline_id === pipelineId;
    }).map(function (k) { return "Key:" + k.id; });
    const blockers = blockingGroups.concat(blockingKeys, blockingTenants);
    if (blockers.length > 0) {
      showToast("请先取消默认线路绑定 (" + blockers.join(", ") + ") 后再删除。", "error");
      return;
    }

    const ok = await showConfirm({
      title: "删除 Pipeline",
      message: "确定永久删除 Pipeline「" + pipelineId + "」及其内联组件实例配置吗？系统会同步清理用户组、用户、租户权限和入口/模型映射。",
      confirmText: "确认删除并发布",
      danger: true
    });
    if (!ok) return;

    try {
      await mutateAndPublishConfig(function (draft) {
        if ((draft.pipelines || []).length <= 1) {
          throw new Error("至少保留一条 Pipeline");
        }
        if (draft.default_pipeline_id === pipelineId) {
          throw new Error("全局默认线路不可直接删除");
        }
        draft.pipelines = (draft.pipelines || []).filter(function (p) { return p.id !== pipelineId; });
        (draft.user_groups || []).forEach(function (g) {
          if (g.default_pipeline_id === pipelineId) g.default_pipeline_id = "";
          g.allowed_pipelines = (g.allowed_pipelines || []).filter(function (pid) { return pid !== pipelineId; });
        });
        (draft.tenants || []).forEach(function (t) {
          if (t.default_pipeline_id === pipelineId) {
            throw new Error("租户 " + t.id + " 仍将 " + pipelineId + " 作为默认 Pipeline");
          }
          t.allowed_pipelines = (t.allowed_pipelines || []).filter(function (pid) { return pid !== pipelineId; });
        });
        (draft.api_keys || []).forEach(function (k) {
          if (k.default_pipeline_id === pipelineId) {
            throw new Error("API Key " + k.id + " 仍将 " + pipelineId + " 作为默认 Pipeline");
          }
          if (Array.isArray(k.allowed_pipelines)) {
            k.allowed_pipelines = k.allowed_pipelines.filter(function (pid) { return pid !== pipelineId; });
          }
        });
        if (Array.isArray(draft.model_catalog)) {
          draft.model_catalog = draft.model_catalog.filter(function (entry) {
            if (!Array.isArray(entry.pipelines) || entry.pipelines.length === 0) return true;
            if (!entry.pipelines.includes(pipelineId)) return true;
            const next = entry.pipelines.filter(function (pid) { return pid !== pipelineId; });
            if (next.length === 0) return false;
            entry.pipelines = next;
            return true;
          });
        }
        if (draft.entrypoint_mappings) {
          Object.keys(draft.entrypoint_mappings).forEach(function (k) {
            if (draft.entrypoint_mappings[k] === pipelineId) delete draft.entrypoint_mappings[k];
          });
        }
        if (draft.model_mappings) {
          Object.keys(draft.model_mappings).forEach(function (k) {
            if (draft.model_mappings[k] === pipelineId) delete draft.model_mappings[k];
          });
        }
      }, "Pipeline「" + pipelineId + "」已删除并生效");

      const remain = (state.activeConfig && state.activeConfig.pipelines) || [];
      state.selectedPipelineId = remain[0] ? remain[0].id : "";
      await renderPipelines();
    } catch (err) {
      showToast("删除 Pipeline 失败: " + (err.message || String(err)), "error");
    }
  }

  // ===== 5. 租户与密钥 (创建 API Key 一次性明文展示 + 吊销 + 租户管理) =====
  let keySearchQuery = "";
  let keyStatusFilter = "all";

  async function renderTenants() {
    const reqs = [
      apiFetch("/api/v1/tenants"),
      apiFetch("/api/v1/pipelines"),
      apiFetch("/api/v1/credentials"),
      apiFetch("/api/v1/resources")
    ];
    const results = await Promise.all(reqs);
    state.tenantsData = results[0];
    state.pipelinesData = results[1];
    state.credentials = results[2].credentials || [];
    state.resources = results[3].resources || [];
    syncPageHeadingAndNav();

    if (state.subTab.tenants === "tenants") {
      setPrimaryCTA("+ 新建租户", function () { openTenantDrawer(null); }, !isPlatformAdmin());
    } else if (state.subTab.tenants === "groups") {
      setPrimaryCTA("+ 新建用户组", function () { openUserGroupDrawer(null); }, false);
    } else if (state.subTab.tenants === "credentials") {
      setPrimaryCTA("+ 新增外部凭证", function () { openCredentialDrawer(null); }, false);
    } else if (state.subTab.tenants === "resources") {
      setPrimaryCTA("+ 新增受信资源", function () { openResourceDrawer(null); }, false);
    } else {
      setPrimaryCTA("+ 创建 API Key", openCreateKeyDrawer, false);
    }

    const content = $("page-content");
    clearEl(content);

    if (state.subTab.tenants === "keys") {
      const filterBar = el("div", "filter-bar");
      const grp = el("div", "toolbar-group");
      const searchInput = el("input", "search-input");
      searchInput.type = "text";
      searchInput.placeholder = "搜索 Key ID、Subject 或租户";
      searchInput.value = keySearchQuery;
      searchInput.addEventListener("input", function () {
        keySearchQuery = searchInput.value;
        renderTenantsBody();
      });

      const statusSel = el("select", "select-inline");
      [
        { v: "all", l: "全部状态" },
        { v: "active", l: "仅有效" },
        { v: "revoked", l: "已吊销" }
      ].forEach(function (it) {
        const o = el("option", "", it.l);
        o.value = it.v;
        statusSel.appendChild(o);
      });
      statusSel.value = keyStatusFilter;
      statusSel.addEventListener("change", function () {
        keyStatusFilter = statusSel.value;
        renderTenantsBody();
      });

      grp.appendChild(searchInput);
      grp.appendChild(statusSel);
      filterBar.appendChild(grp);
      content.appendChild(filterBar);
    }

    const bodyBox = el("div");
    content.appendChild(bodyBox);

    function renderTenantsBody() {
      clearEl(bodyBox);
      if (state.subTab.tenants === "keys") {
        renderKeysTable(bodyBox);
      } else if (state.subTab.tenants === "groups") {
        renderUserGroupsTable(bodyBox);
      } else if (state.subTab.tenants === "credentials") {
        renderCredentialsTable(bodyBox);
      } else if (state.subTab.tenants === "resources") {
        renderResourcesTable(bodyBox);
      } else {
        renderTenantListTable(bodyBox);
      }
    }

    renderTenantsBody();
  }

  function renderKeysTable(container) {
    const keys = (state.tenantsData && state.tenantsData.api_keys) || [];
    const q = keySearchQuery.trim().toLowerCase();
    const filtered = keys.filter(function (k) {
      if (keyStatusFilter === "active" && k.revoked) return false;
      if (keyStatusFilter === "revoked" && !k.revoked) return false;
      if (!q) return true;
      return [k.id, k.tenant_id, k.subject_id, k.role].some(function (v) {
        return String(v || "").toLowerCase().includes(q);
      });
    });

    const globalDef = (state.tenantsData && state.tenantsData.default_pipeline_id) || "";
    const panel = el("div", "panel");
    if (globalDef) {
      panel.appendChild(el("div", "alert alert-info", "当前全局默认线路: " + globalDef + "（未单独设置分组/个人默认线路的用户将默认走该 Pipeline）"));
    }
    const rows = filtered.map(function (k) {
      const act = el("div", "row-actions");
      if (k.revoked) {
        act.appendChild(el("span", "muted text-sm", "已失效"));
      } else {
        const accessBtn = el("button", "btn btn-secondary btn-sm", "分组与线路");
        accessBtn.type = "button";
        accessBtn.addEventListener("click", function () { openEditKeyAccessDrawer(k); });
        act.appendChild(accessBtn);

        const revBtn = el("button", "btn btn-danger-outline btn-sm", "吊销密钥");
        revBtn.type = "button";
        revBtn.addEventListener("click", async function () {
          const ok = await showConfirm({
            title: "吊销 API Key",
            message: "确定立即吊销密钥「" + k.id + "」（主体: " + k.subject_id + "）吗？吊销后所有使用该密钥的数据面调用与后台会话将立即失效。",
            confirmText: "立即吊销",
            danger: true
          });
          if (!ok) return;
          try {
            await apiFetch("/api/v1/keys/revoke", {
              method: "POST",
              json: { key_id: k.id }
            });
            showToast("密钥 " + k.id + " 已吊销并实时生效", "success");
            await renderTenants();
          } catch (err) {
            showToast("吊销失败: " + (err.message || String(err)), "error");
          }
        });
        act.appendChild(revBtn);
      }

      const routeHint = k.default_pipeline_id
        ? (k.default_pipeline_id + " (个人)")
        : ((k.group_ids && k.group_ids.length) ? "按分组/默认" : (globalDef ? globalDef + " (全局)" : "继承租户"));
      return [
        el("span", "mono", k.id),
        el("span", "mono", k.tenant_id),
        k.subject_id || "-",
        el("span", "text-sm", (k.group_ids && k.group_ids.length) ? k.group_ids.join(", ") : "-"),
        el("span", "mono text-sm", routeHint),
        buildStatusTag(ROLE_LABELS[k.role] || k.role, k.role === "platform_admin" ? "warn" : "neutral"),
        el("span", "mono", k.key_digest_prefix || "-"),
        k.revoked ? buildStatusTag("已吊销", "danger") : buildStatusTag("有效", "ok"),
        act
      ];
    });

    panel.appendChild(buildTable(
      ["Key ID", "所属租户", "用户 (Subject)", "所属分组", "默认线路", "角色", "摘要前缀", "状态", "操作"],
      rows,
      { emptyText: "暂无匹配的 API Key。" }
    ));
    container.appendChild(panel);
  }

  function renderUserGroupsTable(container) {
    const groups = (state.tenantsData && state.tenantsData.user_groups) || [];
    const keys = (state.tenantsData && state.tenantsData.api_keys) || [];
    const globalDef = (state.tenantsData && state.tenantsData.default_pipeline_id) || "";
    const panel = el("div", "panel");
    const h = el("div", "panel-header");
    const hl = el("div");
    hl.appendChild(el("h3", "panel-title", "用户分组管理 (" + groups.length + ")"));
    hl.appendChild(el("p", "panel-desc", "将 API Key / 用户归类到不同分组，按组授予专属 Pipeline 权限及组默认线路。"));
    h.appendChild(hl);
    panel.appendChild(h);

    const rows = groups.map(function (g) {
      const members = keys.filter(function (k) {
        return !k.revoked && (k.group_ids || []).includes(g.id);
      });
      const act = el("div", "row-actions");
      const editBtn = el("button", "btn btn-secondary btn-sm", "编辑成员与线路");
      editBtn.type = "button";
      editBtn.addEventListener("click", function () { openUserGroupDrawer(g); });
      act.appendChild(editBtn);

      const delBtn = el("button", "btn btn-danger-outline btn-sm", "删除");
      delBtn.type = "button";
      delBtn.addEventListener("click", async function () {
        const ok = await showConfirm({
          title: "删除用户组",
          message: "确定删除用户组「" + (g.name || g.id) + " (" + g.id + ")」吗？组内成员将退回默认线路规则。",
          confirmText: "确认删除",
          danger: true
        });
        if (!ok) return;
        try {
          await apiFetch("/api/v1/groups/delete", { method: "POST", json: { id: g.id } });
          showToast("用户组 " + g.id + " 已删除", "success");
          await renderTenants();
        } catch (err) {
          showToast("删除失败: " + (err.message || String(err)), "error");
        }
      });
      act.appendChild(delBtn);

      return [
        el("span", "mono", g.id),
        g.name || "-",
        el("span", "mono text-sm", g.tenant_id || "全平台"),
        el("span", "text-sm", members.length ? (members.map(function (m) { return m.subject_id || m.id; }).join(", ") + " (" + members.length + ")") : "0 人"),
        el("span", "mono", g.default_pipeline_id || (globalDef ? "继承全局 (" + globalDef + ")" : "-")),
        el("span", "mono text-sm", (g.allowed_pipelines && g.allowed_pipelines.length) ? g.allowed_pipelines.join(", ") : "-"),
        act
      ];
    });

    panel.appendChild(buildTable(
      ["组 ID", "组名称", "作用域", "组内成员", "组默认线路", "额外授权 Pipeline", "操作"],
      rows,
      { emptyText: "暂无用户组，请点击右上角「+ 新建用户组」创建。" }
    ));
    container.appendChild(panel);
  }

  function openUserGroupDrawer(existing) {
    const isEdit = Boolean(existing);
    const tenants = (state.tenantsData && state.tenantsData.tenants) || [];
    const pipelines = (state.pipelinesData && state.pipelinesData.chains) || [];
    const allKeys = ((state.tenantsData && state.tenantsData.api_keys) || []).filter(function (k) { return !k.revoked; });

    openDrawer({
      title: isEdit ? ("编辑用户组 · " + existing.id) : "新建用户组",
      subtitle: "将用户归入分组并分配默认 Pipeline 与额外允许的 Pipeline；组成员自动继承组权限。",
      renderBody: function (body) {
        const idInput = el("input");
        idInput.type = "text";
        idInput.placeholder = "例如 group-vip";
        idInput.value = isEdit ? existing.id : "";
        if (isEdit) idInput.readOnly = true;

        const nameInput = el("input");
        nameInput.type = "text";
        nameInput.placeholder = "例如 VIP 业务线";
        nameInput.value = isEdit ? (existing.name || "") : "";

        const tenantSel = el("select");
        if (isPlatformAdmin()) {
          const allOpt = el("option", "", "全平台共享（不限租户）");
          allOpt.value = "";
          tenantSel.appendChild(allOpt);
        }
        tenants.forEach(function (t) {
          const opt = el("option", "", t.id);
          opt.value = t.id;
          tenantSel.appendChild(opt);
        });
        if (isEdit) {
          tenantSel.value = existing.tenant_id || "";
        } else if (!isPlatformAdmin() && state.session && state.session.tenant_id) {
          tenantSel.value = state.session.tenant_id;
          tenantSel.disabled = true;
        } else if (tenants[0]) {
          tenantSel.value = tenants[0].id;
        }

        const defPipeSel = el("select");
        const inhOpt = el("option", "", "不单独覆盖（走全局 / 租户默认）");
        inhOpt.value = "";
        defPipeSel.appendChild(inhOpt);
        pipelines.forEach(function (c) {
          const opt = el("option", "", c.pipeline_id);
          opt.value = c.pipeline_id;
          defPipeSel.appendChild(opt);
        });
        if (isEdit && existing.default_pipeline_id) {
          defPipeSel.value = existing.default_pipeline_id;
        }

        const descInput = el("input");
        descInput.type = "text";
        descInput.placeholder = "例如 高并发模型与严格审计分组";
        descInput.value = isEdit ? (existing.description || "") : "";

        const allowChecks = [];
        const allowBox = el("div", "form-group");
        allowBox.appendChild(el("label", "", "允许访问的 Pipeline（除全局默认外）"));
        const curAllowed = (isEdit && existing.allowed_pipelines) || [];
        pipelines.forEach(function (c) {
          const lbl = el("label", "checkbox-row");
          const chk = el("input");
          chk.type = "checkbox";
          chk.checked = curAllowed.includes(c.pipeline_id);
          lbl.appendChild(chk);
          lbl.appendChild(el("span", "mono", c.pipeline_id));
          allowBox.appendChild(lbl);
          allowChecks.push({ id: c.pipeline_id, chk: chk });
        });

        const memberChecks = [];
        const memberBox = el("div", "form-group");
        memberBox.appendChild(el("label", "", "组内成员 (用户 / API Keys)"));
        if (allKeys.length === 0) {
          memberBox.appendChild(el("div", "text-sm muted", "暂无有效 API Key"));
        } else {
          allKeys.forEach(function (k) {
            const lbl = el("label", "checkbox-row");
            const chk = el("input");
            chk.type = "checkbox";
            chk.checked = isEdit && (k.group_ids || []).includes(existing.id);
            lbl.appendChild(chk);
            lbl.appendChild(el("span", "", (k.subject_id || k.id) + " (" + k.id + " · " + k.tenant_id + ")"));
            memberBox.appendChild(lbl);
            memberChecks.push({ id: k.id, tenantId: k.tenant_id, chk: chk });
          });
        }

        const errBox = el("div", "alert alert-danger hidden");
        const r1 = el("div", "form-row-2");
        r1.appendChild(buildFormField("用户组 ID *", idInput));
        r1.appendChild(buildFormField("显示名称", nameInput));
        body.appendChild(r1);
        const r2 = el("div", "form-row-2");
        r2.appendChild(buildFormField("所属租户作用域", tenantSel));
        r2.appendChild(buildFormField("组默认 Pipeline", defPipeSel));
        body.appendChild(r2);
        body.appendChild(buildFormField("分组说明", descInput));
        body.appendChild(allowBox);
        body.appendChild(memberBox);
        body.appendChild(errBox);

        body._submitHandler = async function () {
          setHidden(errBox, true);
          const gid = idInput.value.trim();
          if (!gid || /\s/.test(gid)) {
            throw new Error("用户组 ID 不能为空且不能包含空格");
          }
          const allowed = allowChecks.filter(function (a) { return a.chk.checked; }).map(function (a) { return a.id; });
          const defPid = defPipeSel.value;
          if (defPid && !allowed.includes(defPid)) {
            allowed.push(defPid);
          }
          const members = memberChecks.filter(function (m) { return m.chk.checked; }).map(function (m) { return m.id; });
          await apiFetch("/api/v1/groups/upsert", {
            method: "POST",
            json: {
              id: gid,
              name: nameInput.value.trim() || gid,
              tenant_id: tenantSel.value,
              description: descInput.value.trim(),
              default_pipeline_id: defPid,
              allowed_pipelines: allowed,
              sync_members: true,
              member_key_ids: members
            }
          });
          showToast("用户组 " + gid + " 已保存并生效", "success");
          closeDrawer();
          await renderTenants();
        };
      },
      renderFooter: function (footer) {
        const cancelBtn = el("button", "btn btn-secondary", "取消");
        cancelBtn.type = "button";
        cancelBtn.addEventListener("click", closeDrawer);
        const saveBtn = el("button", "btn btn-primary", "保存用户组");
        saveBtn.type = "button";
        saveBtn.addEventListener("click", async function () {
          const body = $("drawer-body");
          saveBtn.disabled = true;
          try {
            if (body._submitHandler) await body._submitHandler();
          } catch (err) {
            const errBox = body.querySelector(".alert-danger");
            if (errBox) {
              errBox.textContent = err.message || String(err);
              setHidden(errBox, false);
            }
          } finally {
            saveBtn.disabled = false;
          }
        });
        footer.appendChild(cancelBtn);
        footer.appendChild(saveBtn);
      }
    });
  }

  function openEditKeyAccessDrawer(keyItem) {
    const groups = (state.tenantsData && state.tenantsData.user_groups) || [];
    const pipelines = (state.pipelinesData && state.pipelinesData.chains) || [];

    openDrawer({
      title: "配置用户分组与线路 · " + (keyItem.subject_id || keyItem.id),
      subtitle: "Key ID: " + keyItem.id + " · 优先级: 个人默认 > 分组默认 > 租户默认 > 全局默认",
      renderBody: function (body) {
        const groupChecks = [];
        const groupBox = el("div", "form-group");
        groupBox.appendChild(el("label", "", "所属用户组"));
        const eligibleGroups = groups.filter(function (g) {
          return !g.tenant_id || g.tenant_id === keyItem.tenant_id;
        });
        if (eligibleGroups.length === 0) {
          groupBox.appendChild(el("div", "text-sm muted", "暂无可用用户组"));
        } else {
          eligibleGroups.forEach(function (g) {
            const lbl = el("label", "checkbox-row");
            const chk = el("input");
            chk.type = "checkbox";
            chk.checked = (keyItem.group_ids || []).includes(g.id);
            lbl.appendChild(chk);
            lbl.appendChild(el("span", "", (g.name || g.id) + " (" + g.id + ")"));
            groupBox.appendChild(lbl);
            groupChecks.push({ id: g.id, chk: chk });
          });
        }
        body.appendChild(groupBox);

        const defSel = el("select");
        const inh = el("option", "", "继承用户组 / 租户 / 全局默认");
        inh.value = "";
        defSel.appendChild(inh);
        pipelines.forEach(function (c) {
          const opt = el("option", "", c.pipeline_id);
          opt.value = c.pipeline_id;
          defSel.appendChild(opt);
        });
        defSel.value = keyItem.default_pipeline_id || "";
        body.appendChild(buildFormField("个人专属默认 Pipeline", defSel));

        const allowChecks = [];
        const allowBox = el("div", "form-group");
        allowBox.appendChild(el("label", "", "额外直接授权给该用户的 Pipeline"));
        const curAllowed = keyItem.allowed_pipelines || [];
        pipelines.forEach(function (c) {
          const lbl = el("label", "checkbox-row");
          const chk = el("input");
          chk.type = "checkbox";
          chk.checked = curAllowed.includes(c.pipeline_id);
          lbl.appendChild(chk);
          lbl.appendChild(el("span", "mono", c.pipeline_id));
          allowBox.appendChild(lbl);
          allowChecks.push({ id: c.pipeline_id, chk: chk });
        });
        body.appendChild(allowBox);

        const errBox = el("div", "alert alert-danger hidden");
        body.appendChild(errBox);

        body._submitHandler = async function () {
          setHidden(errBox, true);
          const groupIds = groupChecks.filter(function (g) { return g.chk.checked; }).map(function (g) { return g.id; });
          const allowed = allowChecks.filter(function (a) { return a.chk.checked; }).map(function (a) { return a.id; });
          await apiFetch("/api/v1/keys/update", {
            method: "POST",
            json: {
              key_id: keyItem.id,
              update_groups: true,
              group_ids: groupIds,
              default_pipeline_id: defSel.value,
              update_pipelines: true,
              allowed_pipelines: allowed
            }
          });
          showToast("用户 " + keyItem.id + " 分组与线路授权已更新", "success");
          closeDrawer();
          await renderTenants();
        };
      },
      renderFooter: function (footer) {
        const cancelBtn = el("button", "btn btn-secondary", "取消");
        cancelBtn.type = "button";
        cancelBtn.addEventListener("click", closeDrawer);
        const saveBtn = el("button", "btn btn-primary", "保存生效");
        saveBtn.type = "button";
        saveBtn.addEventListener("click", async function () {
          const body = $("drawer-body");
          saveBtn.disabled = true;
          try {
            if (body._submitHandler) await body._submitHandler();
          } catch (err) {
            const errBox = body.querySelector(".alert-danger");
            if (errBox) {
              errBox.textContent = err.message || String(err);
              setHidden(errBox, false);
            }
          } finally {
            saveBtn.disabled = false;
          }
        });
        footer.appendChild(cancelBtn);
        footer.appendChild(saveBtn);
      }
    });
  }

  function renderTenantListTable(container) {
    const tenants = (state.tenantsData && state.tenantsData.tenants) || [];
    const panel = el("div", "panel");
    const rows = tenants.map(function (t) {
      const act = el("div", "row-actions");
      if (isPlatformAdmin()) {
        const editBtn = el("button", "btn btn-secondary btn-sm", "编辑策略");
        editBtn.type = "button";
        editBtn.addEventListener("click", function () { openTenantDrawer(t); });
        act.appendChild(editBtn);
      } else {
        act.appendChild(el("span", "muted text-sm", "只读"));
      }
      return [
        el("span", "mono", t.id),
        el("span", "mono", t.default_pipeline_id || "-"),
        el("span", "mono", (t.allowed_pipelines || []).join(", ") || "*"),
        el("span", "mono", (t.allowed_models || []).join(", ") || "*"),
        el("span", "mono", (t.allowed_channels || []).join(", ") || "*"),
        act
      ];
    });

    panel.appendChild(buildTable(
      ["Tenant ID", "默认 Pipeline", "允许 Pipeline", "允许模型", "允许渠道", "操作"],
      rows,
      { emptyText: "暂无租户记录。" }
    ));
    container.appendChild(panel);
  }

  function openCreateKeyDrawer() {
    const tenants = (state.tenantsData && state.tenantsData.tenants) || [];
    const pipelines = (state.pipelinesData && state.pipelinesData.chains) || [];

    openDrawer({
      title: "创建 API Key",
      subtitle: "服务端仅保存 SHA-256 摘要，创建成功后明文密钥仅展示一次。",
      renderBody: function (body) {
        const tenantSel = el("select");
        tenants.forEach(function (t) {
          const opt = el("option", "", t.id);
          opt.value = t.id;
          tenantSel.appendChild(opt);
        });
        if (!isPlatformAdmin() && state.session && state.session.tenant_id) {
          tenantSel.value = state.session.tenant_id;
          tenantSel.disabled = true;
        }

        const roleSel = el("select");
        const roles = isPlatformAdmin()
          ? [{ v: "caller", l: "调用方 (caller)" }, { v: "tenant_admin", l: "租户管理员 (tenant_admin)" }, { v: "platform_admin", l: "平台管理员 (platform_admin)" }]
          : [{ v: "caller", l: "调用方 (caller)" }, { v: "tenant_admin", l: "租户管理员 (tenant_admin)" }];
        roles.forEach(function (r) {
          const opt = el("option", "", r.l);
          opt.value = r.v;
          roleSel.appendChild(opt);
        });

        const keyIdInput = el("input");
        keyIdInput.type = "text";
        keyIdInput.placeholder = "留空则自动生成 key-xxxxxxxx";

        const subjectInput = el("input");
        subjectInput.type = "text";
        subjectInput.placeholder = "例如 service-order-bot";

        const defPipeSel = el("select");
        const inheritOpt = el("option", "", "继承分组 / 租户 / 全局默认");
        inheritOpt.value = "";
        defPipeSel.appendChild(inheritOpt);
        pipelines.forEach(function (c) {
          const opt = el("option", "", c.pipeline_id);
          opt.value = c.pipeline_id;
          defPipeSel.appendChild(opt);
        });

        const availGroups = (state.tenantsData && state.tenantsData.user_groups) || [];
        const keyGroupChecks = [];
        const keyGroupBox = el("div", "form-group");
        if (availGroups.length > 0) {
          keyGroupBox.appendChild(el("label", "", "加入用户组（可选）"));
          availGroups.forEach(function (g) {
            const lbl = el("label", "checkbox-row");
            const chk = el("input");
            chk.type = "checkbox";
            chk.checked = false;
            lbl.appendChild(chk);
            lbl.appendChild(el("span", "", (g.name || g.id) + " (" + g.id + ")"));
            keyGroupBox.appendChild(lbl);
            keyGroupChecks.push({ id: g.id, chk: chk });
          });
        }

        const modelsInput = el("input");
        modelsInput.type = "text";
        modelsInput.placeholder = "留空继承租户白名单，或逗号分隔如 gpt-4o-mini, gpt-mock";

        const errBox = el("div", "alert alert-danger hidden");

        const row1 = el("div", "form-row-2");
        row1.appendChild(buildFormField("所属租户 (Tenant)", tenantSel));
        row1.appendChild(buildFormField("密钥角色 (Role)", roleSel));
        body.appendChild(row1);

        const row2 = el("div", "form-row-2");
        row2.appendChild(buildFormField("主体标识 (Subject ID) *", subjectInput));
        row2.appendChild(buildFormField("自定义 Key ID（可选）", keyIdInput));
        body.appendChild(row2);

        if (availGroups.length > 0) body.appendChild(keyGroupBox);
        body.appendChild(buildFormField("专属默认 Pipeline（可选）", defPipeSel));
        body.appendChild(buildFormField("限定允许模型（可选）", modelsInput));
        body.appendChild(errBox);

        body._submitHandler = async function () {
          setHidden(errBox, true);
          const subjectId = subjectInput.value.trim();
          const tenantId = tenantSel.value;
          if (!tenantId || !subjectId) {
            throw new Error("所属租户与主体标识 (Subject ID) 不能为空");
          }
          const selectedGroupIds = keyGroupChecks.filter(function (g) { return g.chk.checked; }).map(function (g) { return g.id; });
          const payload = {
            id: keyIdInput.value.trim(),
            tenant_id: tenantId,
            subject_id: subjectId,
            role: roleSel.value,
            group_ids: selectedGroupIds,
            default_pipeline_id: defPipeSel.value
          };
          const mList = modelsInput.value.split(",").map(function (s) { return s.trim(); }).filter(Boolean);
          if (mList.length > 0) payload.allowed_models = mList;

          const created = await apiFetch("/api/v1/keys/create", {
            method: "POST",
            json: payload
          });
          showToast("API Key " + created.key_id + " 已签发", "success");
          showSecretRevealDrawer(created);
          await renderTenants();
        };
      },
      renderFooter: function (footer) {
        const cancelBtn = el("button", "btn btn-secondary", "取消");
        cancelBtn.type = "button";
        cancelBtn.addEventListener("click", closeDrawer);

        const createBtn = el("button", "btn btn-primary", "生成 API Key");
        createBtn.type = "button";
        createBtn.addEventListener("click", async function () {
          const body = $("drawer-body");
          createBtn.disabled = true;
          createBtn.textContent = "签发中...";
          try {
            if (body._submitHandler) await body._submitHandler();
          } catch (err) {
            const errBox = body.querySelector(".alert-danger");
            if (errBox) {
              errBox.textContent = err.message || String(err);
              setHidden(errBox, false);
            }
          } finally {
            createBtn.disabled = false;
            createBtn.textContent = "生成 API Key";
          }
        });
        footer.appendChild(cancelBtn);
        footer.appendChild(createBtn);
      }
    });
  }

  function showSecretRevealDrawer(created) {
    openDrawer({
      title: "API Key 创建成功",
      subtitle: "请立即保存以下明文密钥，关闭窗口后将无法再次查看。",
      renderBody: function (body) {
        const box = el("div", "secret-reveal-box");
        box.appendChild(el("div", "", "请妥善保管您的明文 API Key（服务端仅保存 SHA-256 哈希摘要）："));

        const codeRow = el("div", "secret-code-row");
        const keyCode = el("span", "mono", created.api_key || "");
        const copyBtn = el("button", "btn btn-secondary btn-sm", "复制密钥");
        copyBtn.type = "button";
        copyBtn.addEventListener("click", async function () {
          try {
            if (navigator.clipboard && navigator.clipboard.writeText) {
              await navigator.clipboard.writeText(created.api_key || "");
              copyBtn.textContent = "已复制";
              showToast("已复制到剪贴板", "success");
            } else {
              showToast("当前浏览器上下文不支持剪贴板 API，请手动选中复制", "warn");
            }
          } catch (_e) {
            showToast("请手动选中明文密钥进行复制", "warn");
          }
        });
        codeRow.appendChild(keyCode);
        codeRow.appendChild(copyBtn);
        box.appendChild(codeRow);

        const kv = el("div", "kv-grid");
        [
          ["Key ID", created.key_id],
          ["所属租户", created.tenant_id],
          ["主体 (Subject)", created.subject_id],
          ["角色", ROLE_LABELS[created.role] || created.role],
          ["生效版本", created.snapshot_version]
        ].forEach(function (pair) {
          kv.appendChild(el("div", "kv-label", pair[0]));
          kv.appendChild(el("div", "mono", pair[1] || "-"));
        });
        body.appendChild(box);
        body.appendChild(kv);
      },
      renderFooter: function (footer) {
        const doneBtn = el("button", "btn btn-primary", "我已妥善保存，关闭");
        doneBtn.type = "button";
        doneBtn.addEventListener("click", closeDrawer);
        footer.appendChild(doneBtn);
      }
    });
  }

  function openTenantDrawer(existing) {
    const isEdit = Boolean(existing);
    const pipelines = (state.pipelinesData && state.pipelinesData.chains) || [];

    openDrawer({
      title: isEdit ? ("编辑租户策略 · " + existing.id) : "新建租户",
      subtitle: "配置租户的默认 Pipeline 及模型 / 渠道访问白名单",
      renderBody: function (body) {
        const idInput = el("input");
        idInput.type = "text";
        idInput.value = isEdit ? existing.id : "";
        idInput.placeholder = "例如 tenant-team-a";
        if (isEdit) idInput.readOnly = true;

        const defPipeSel = el("select");
        pipelines.forEach(function (c) {
          const opt = el("option", "", c.pipeline_id);
          opt.value = c.pipeline_id;
          defPipeSel.appendChild(opt);
        });
        if (isEdit && existing.default_pipeline_id) {
          defPipeSel.value = existing.default_pipeline_id;
        }

        const allowPipeInput = el("input");
        allowPipeInput.type = "text";
        allowPipeInput.value = isEdit ? (existing.allowed_pipelines || []).join(", ") : (defPipeSel.value || "pipe-default");

        const allowModelInput = el("input");
        allowModelInput.type = "text";
        allowModelInput.value = isEdit ? (existing.allowed_models || []).join(", ") : "gpt-4o-mini, *";

        const allowChanInput = el("input");
        allowChanInput.type = "text";
        allowChanInput.value = isEdit ? (existing.allowed_channels || []).join(", ") : "*";

        const errBox = el("div", "alert alert-danger hidden");

        body.appendChild(buildFormField("Tenant ID *", idInput));
        body.appendChild(buildFormField("默认 Pipeline *", defPipeSel));
        body.appendChild(buildFormField("允许的 Pipelines（逗号分隔）", allowPipeInput));
        body.appendChild(buildFormField("允许的模型（逗号分隔，支持 *）", allowModelInput));
        body.appendChild(buildFormField("允许的渠道（逗号分隔，支持 *）", allowChanInput));
        body.appendChild(errBox);

        body._submitHandler = async function () {
          setHidden(errBox, true);
          const tid = idInput.value.trim();
          const defPipe = defPipeSel.value;
          if (!tid || !defPipe) throw new Error("Tenant ID 与默认 Pipeline 不能为空");

          const splitCSV = function (raw) {
            return raw.split(",").map(function (s) { return s.trim(); }).filter(Boolean);
          };

          const payload = {
            id: tid,
            default_pipeline_id: defPipe,
            allowed_pipelines: splitCSV(allowPipeInput.value),
            allowed_models: splitCSV(allowModelInput.value),
            allowed_channels: splitCSV(allowChanInput.value)
          };
          if (!payload.allowed_pipelines.includes(defPipe)) {
            payload.allowed_pipelines.unshift(defPipe);
          }

          await apiFetch("/api/v1/tenants/upsert", {
            method: "POST",
            json: payload
          });
          showToast(isEdit ? ("租户 " + tid + " 策略已更新") : ("租户 " + tid + " 已创建"), "success");
          closeDrawer();
          await renderTenants();
        };
      },
      renderFooter: function (footer) {
        const cancelBtn = el("button", "btn btn-secondary", "取消");
        cancelBtn.type = "button";
        cancelBtn.addEventListener("click", closeDrawer);

        const saveBtn = el("button", "btn btn-primary", "保存租户策略");
        saveBtn.type = "button";
        saveBtn.addEventListener("click", async function () {
          const body = $("drawer-body");
          saveBtn.disabled = true;
          try {
            if (body._submitHandler) await body._submitHandler();
          } catch (err) {
            const errBox = body.querySelector(".alert-danger");
            if (errBox) {
              errBox.textContent = err.message || String(err);
              setHidden(errBox, false);
            }
          } finally {
            saveBtn.disabled = false;
          }
        });
        footer.appendChild(cancelBtn);
        footer.appendChild(saveBtn);
      }
    });
  }

  function renderCredentialsTable(container) {
    const creds = state.credentials || [];
    const panel = el("div", "panel");
    const header = el("div", "panel-header");
    const hLeft = el("div");
    hLeft.appendChild(el("h3", "panel-title", "外部服务加密凭证库 (AES-256-GCM)"));
    hLeft.appendChild(el("p", "panel-desc", "供上游模型渠道与 SecretGuard 等组件引用（credential_ref）；密钥加密落盘且租户隔离，保存后永不回显明文。"));
    header.appendChild(hLeft);
    panel.appendChild(header);

    const rows = creds.map(function (c) {
      const act = el("div", "row-actions");
      const rotBtn = el("button", "btn btn-secondary btn-sm", "轮换密钥");
      rotBtn.type = "button";
      rotBtn.addEventListener("click", function () { openCredentialDrawer(c); });

      const delBtn = el("button", "btn btn-danger-outline btn-sm", "删除");
      delBtn.type = "button";
      delBtn.addEventListener("click", async function () {
        const ok = await showConfirm({
          title: "删除外部服务凭证",
          message: "确定删除凭证引用「" + c.ref + "」吗？删除后依赖该 credential_ref 的上游渠道或 SecretGuard 组件将鉴权失败。",
          confirmText: "确认删除",
          danger: true
        });
        if (!ok) return;
        try {
          await apiFetch("/api/v1/credentials/delete", {
            method: "POST",
            json: { ref: c.ref }
          });
          showToast("凭证 " + c.ref + " 已删除", "success");
          await renderTenants();
        } catch (err) {
          showToast("删除失败: " + (err.message || String(err)), "error");
        }
      });

      act.appendChild(rotBtn);
      act.appendChild(delBtn);
      return [
        el("span", "mono", c.ref),
        el("span", "mono", c.tenant_id),
        buildStatusTag("AES-256-GCM 已加密", "ok"),
        el("span", "num text-sm", formatTime(c.updated_at)),
        act
      ];
    });

    panel.appendChild(buildTable(
      ["凭证引用名 (ref)", "所属租户", "保护状态", "更新时间", "操作"],
      rows,
      { emptyText: "暂无加密凭证，请点击右上角「+ 新增外部凭证」添加。" }
    ));
    container.appendChild(panel);
  }

  function openCredentialDrawer(existing) {
    const isRotate = Boolean(existing);
    const tenants = (state.tenantsData && state.tenantsData.tenants) || [];

    openDrawer({
      title: isRotate ? ("轮换外部凭证 · " + existing.ref) : "新增外部服务凭证",
      subtitle: "用于配置 OpenAI / Anthropic 上游模型或 SecretGuard 外部安全模型的 API Key，使用 AES-256-GCM 绑定租户加密保存。",
      renderBody: function (body) {
        const tenantSel = el("select");
        tenants.forEach(function (t) {
          const o = el("option", "", t.id);
          o.value = t.id;
          tenantSel.appendChild(o);
        });
        if (isRotate) {
          tenantSel.value = existing.tenant_id;
          tenantSel.disabled = true;
        } else if (!isPlatformAdmin() && state.session && state.session.tenant_id) {
          tenantSel.value = state.session.tenant_id;
          tenantSel.disabled = true;
        }

        const refInput = el("input");
        refInput.type = "text";
        refInput.value = isRotate ? existing.ref : "";
        refInput.placeholder = "例如 secretguard-api-key 或 openai-prod-key";
        if (isRotate) refInput.readOnly = true;

        const secretWrap = el("div", "input-with-action");
        const secretInput = el("input");
        secretInput.type = "password";
        secretInput.placeholder = isRotate ? "输入新的明文密钥完成轮换" : "输入外部服务 API Key / Bearer Token";
        const visBtn = el("button", "btn-ghost-inline", "显示");
        visBtn.type = "button";
        visBtn.addEventListener("click", function () {
          if (secretInput.type === "password") {
            secretInput.type = "text";
            visBtn.textContent = "隐藏";
          } else {
            secretInput.type = "password";
            visBtn.textContent = "显示";
          }
        });
        secretWrap.appendChild(secretInput);
        secretWrap.appendChild(visBtn);

        const errBox = el("div", "alert alert-danger hidden");

        body.appendChild(buildFormField("所属租户 (Tenant) *", tenantSel));
        body.appendChild(buildFormField("凭证引用名 (credential_ref) *", refInput, "组件或模型渠道通过此名称引用密钥，不允许含空格。"));
        body.appendChild(buildFormField("明文密钥 (Secret) *", secretWrap, "提交后立即加密，任何列表接口都不会再次返回明文。"));
        body.appendChild(errBox);

        body._submitHandler = async function () {
          setHidden(errBox, true);
          const refVal = refInput.value.trim();
          const tenantVal = tenantSel.value;
          const secretVal = secretInput.value;
          if (!refVal || !tenantVal || !secretVal.trim()) {
            throw new Error("请完整填写租户、凭证引用名和明文密钥");
          }
          await apiFetch("/api/v1/credentials/upsert", {
            method: "POST",
            json: { ref: refVal, tenant_id: tenantVal, secret: secretVal }
          });
          showToast(isRotate ? ("凭证 " + refVal + " 密钥已轮换") : ("凭证 " + refVal + " 已加密保存"), "success");
          closeDrawer();
          await renderTenants();
        };
      },
      renderFooter: function (footer) {
        const cancelBtn = el("button", "btn btn-secondary", "取消");
        cancelBtn.type = "button";
        cancelBtn.addEventListener("click", closeDrawer);

        const saveBtn = el("button", "btn btn-primary", "加密保存");
        saveBtn.type = "button";
        saveBtn.addEventListener("click", async function () {
          const body = $("drawer-body");
          saveBtn.disabled = true;
          try {
            if (body._submitHandler) await body._submitHandler();
          } catch (err) {
            const errBox = body.querySelector(".alert-danger");
            if (errBox) {
              errBox.textContent = err.message || String(err);
              setHidden(errBox, false);
            }
          } finally {
            saveBtn.disabled = false;
          }
        });
        footer.appendChild(cancelBtn);
        footer.appendChild(saveBtn);
      }
    });
  }
  function renderResourcesTable(container) {
    const list = state.resources || [];
    const panel = el("div", "panel");
    const header = el("div", "panel-header");
    const hLeft = el("div");
    hLeft.appendChild(el("h3", "panel-title", "受信外部资源目录 (Detector / Model)"));
    hLeft.appendChild(el("p", "panel-desc", "供组件 Schema 中的 x-resource-type 字段授权引用（如 SecretGuard 检测服务），仅允许受控 SafeTransport 调用。"));
    header.appendChild(hLeft);
    panel.appendChild(header);

    const rows = list.map(function (r) {
      const act = el("div", "row-actions");
      const editBtn = el("button", "btn btn-secondary btn-sm", "编辑");
      editBtn.type = "button";
      editBtn.addEventListener("click", function () { openResourceDrawer(r); });

      const delBtn = el("button", "btn btn-danger-outline btn-sm", "删除");
      delBtn.type = "button";
      delBtn.addEventListener("click", async function () {
        const ok = await showConfirm({
          title: "删除受信外部资源",
          message: "确定删除受信资源「" + r.id + "」吗？删除后引用该资源的 SecretGuard 等安全组件将拒绝放行 (Fail-Closed)。",
          confirmText: "确认删除",
          danger: true
        });
        if (!ok) return;
        try {
          await apiFetch("/api/v1/resources/delete", { method: "POST", json: { id: r.id } });
          showToast("受信资源 " + r.id + " 已删除", "success");
          await renderTenants();
        } catch (err) {
          showToast("删除失败: " + (err.message || String(err)), "error");
        }
      });
      act.appendChild(editBtn);
      act.appendChild(delBtn);

      return [
        el("span", "mono", r.id),
        buildStatusTag(r.type || "detector", "neutral"),
        r.name || "-",
        el("span", "mono", r.tenant_id || "*"),
        el("span", "mono text-sm", r.protocol + (r.model ? " · " + r.model : "")),
        (r.approved && r.enabled) ? buildStatusTag("已审批启用", "ok") : buildStatusTag("已停用", "danger"),
        act
      ];
    });

    panel.appendChild(buildTable(
      ["资源 ID", "类型", "名称", "租户", "协议 / 模型", "状态", "操作"],
      rows,
      { emptyText: "暂无受信外部资源，请点击右上角「+ 新增受信资源」添加。" }
    ));
    container.appendChild(panel);
  }

  function openResourceDrawer(existing) {
    const isEdit = Boolean(existing);
    openDrawer({
      title: isEdit ? ("编辑受信资源 · " + existing.id) : "新增受信外部资源",
      subtitle: "绑定加密凭证并由 Master Kernel 统一执行 SSRF 防护与鉴权",
      renderBody: function (body) {
        const idIn = el("input");
        idIn.type = "text";
        idIn.value = isEdit ? existing.id : "";
        idIn.placeholder = "例如 approved-detector-prod";
        if (isEdit) idIn.readOnly = true;

        const nameIn = el("input");
        nameIn.type = "text";
        nameIn.value = isEdit ? (existing.name || "") : "";
        nameIn.placeholder = "展示名称（如 企业内容合规模型）";

        const typeSel = el("select");
        ["detector", "external_model", "webhook"].forEach(function (tp) {
          const o = el("option", "", tp);
          o.value = tp;
          typeSel.appendChild(o);
        });
        typeSel.value = (existing && existing.type) || "detector";

        const tenantIn = el("input");
        tenantIn.type = "text";
        tenantIn.value = isEdit ? (existing.tenant_id || "*") : (isPlatformAdmin() ? "*" : (state.session ? state.session.tenant_id : "*"));
        if (!isPlatformAdmin()) tenantIn.readOnly = true;

        const protoSel = el("select");
        ["custom_http", "openai_compatible"].forEach(function (pv) {
          const o = el("option", "", pv);
          o.value = pv;
          protoSel.appendChild(o);
        });
        protoSel.value = (existing && existing.protocol) || "custom_http";

        const epIn = el("input");
        epIn.type = "text";
        epIn.value = isEdit ? (existing.endpoint_url || "") : "";
        epIn.placeholder = "https://dlp.internal/v1/inspect 或 https://api.openai.com/v1/chat/completions";

        const modelIn = el("input");
        modelIn.type = "text";
        modelIn.value = isEdit ? (existing.model || "") : "";
        modelIn.placeholder = "qwen-guard / llama-guard-3 / gpt-4o-mini";
        const modelGrp = buildFormField("模型名称 (openai_compatible 必填)", modelIn);

        const sysPromptIn = el("textarea");
        sysPromptIn.rows = 3;
        sysPromptIn.value = isEdit ? (existing.system_prompt || "") : "";
        const promptGrp = buildFormField("System Prompt（可选）", sysPromptIn);

        function syncProto() {
          const isOA = protoSel.value === "openai_compatible";
          setHidden(modelGrp, !isOA);
          setHidden(promptGrp, !isOA);
        }
        protoSel.addEventListener("change", syncProto);
        syncProto();

        const credField = buildCredentialRefField({
          labelText: "关联加密凭证引用 (credential_ref)",
          initialValue: (existing && existing.credential_ref) || ""
        });

        const privLbl = el("label", "checkbox-row");
        const privCb = el("input");
        privCb.type = "checkbox";
        privCb.checked = existing ? Boolean(existing.allow_private) : true;
        privLbl.appendChild(privCb);
        privLbl.appendChild(el("span", "", "允许访问受授权内网端点 (allow_private)"));

        const enLbl = el("label", "checkbox-row");
        const enCb = el("input");
        enCb.type = "checkbox";
        enCb.checked = existing ? Boolean(existing.enabled && existing.approved) : true;
        enLbl.appendChild(enCb);
        enLbl.appendChild(el("span", "", "已审批并启用 (approved & enabled)"));

        const errBox = el("div", "alert alert-danger hidden");

        body.appendChild(buildFormField("资源 ID *", idIn));
        body.appendChild(buildFormField("显示名称", nameIn));
        body.appendChild(buildFormField("资源类型", typeSel));
        body.appendChild(buildFormField("作用域租户 (* 表示全平台)", tenantIn));
        body.appendChild(buildFormField("调用协议", protoSel));
        body.appendChild(buildFormField("Endpoint URL *", epIn));
        body.appendChild(modelGrp);
        body.appendChild(promptGrp);
        body.appendChild(credField.node);
        body.appendChild(privLbl);
        body.appendChild(enLbl);
        body.appendChild(errBox);

        body._submitHandler = async function () {
          setHidden(errBox, true);
          await apiFetch("/api/v1/resources/upsert", {
            method: "POST",
            json: {
              id: idIn.value.trim(),
              type: typeSel.value,
              name: nameIn.value.trim() || idIn.value.trim(),
              tenant_id: tenantIn.value.trim() || "*",
              protocol: protoSel.value,
              endpoint_url: epIn.value.trim(),
              model: modelIn.value.trim(),
              system_prompt: sysPromptIn.value.trim(),
              credential_ref: credField.getValue(),
              allow_private: Boolean(privCb.checked),
              approved: Boolean(enCb.checked),
              enabled: Boolean(enCb.checked)
            }
          });
          showToast("受信资源 " + idIn.value.trim() + " 已保存", "success");
          closeDrawer();
          await renderTenants();
        };
      },
      renderFooter: function (footer) {
        const cancelBtn = el("button", "btn btn-secondary", "取消");
        cancelBtn.type = "button";
        cancelBtn.addEventListener("click", closeDrawer);

        const saveBtn = el("button", "btn btn-primary", "保存资源");
        saveBtn.type = "button";
        saveBtn.addEventListener("click", async function () {
          const body = $("drawer-body");
          saveBtn.disabled = true;
          try {
            if (body._submitHandler) await body._submitHandler();
          } catch (err) {
            const errBox = body.querySelector(".alert-danger");
            if (errBox) {
              errBox.textContent = err.message || String(err);
              setHidden(errBox, false);
            }
          } finally {
            saveBtn.disabled = false;
          }
        });
        footer.appendChild(cancelBtn);
        footer.appendChild(saveBtn);
      }
    });
  }

  let usageStatusFilter = "";
  let usageSearchQuery = "";

  async function renderUsage() {
    const query = usageStatusFilter === "pending_reconcile" ? "/api/v1/usage/pending" : "/api/v1/usage/attempts";
    const data = await apiFetch(query);
    state.attempts = data.attempts || [];

    const content = $("page-content");
    clearEl(content);

    let totalTokens = 0;
    let settledCount = 0;
    let pendingCount = 0;
    state.attempts.forEach(function (a) {
      if (a.status === "settled") settledCount += 1;
      if (a.status === "pending_reconcile") pendingCount += 1;
      if (a.settlement && a.settlement.usage) {
        totalTokens += Number(a.settlement.usage.total_tokens || 0);
      }
    });

    content.appendChild(buildMetricStrip([
      { label: "调用记录", value: String(state.attempts.length), note: "已结算 " + settledCount + " 条" },
      { label: "累计 Token", value: totalTokens.toLocaleString("zh-CN"), note: "输入 + 输出 Token" },
      { label: "对账状态", value: pendingCount > 0 ? ("待对账 " + pendingCount) : "全部已结算", note: pendingCount > 0 ? "点击记录查看详情" : "账本状态健康" }
    ]));

    const filterBar = el("div", "filter-bar");
    const grp = el("div", "toolbar-group");

    const searchInput = el("input", "search-input");
    searchInput.type = "text";
    searchInput.placeholder = "搜索模型、渠道、租户或 Request ID";
    searchInput.value = usageSearchQuery;
    searchInput.addEventListener("input", function () {
      usageSearchQuery = searchInput.value;
      updateUsageTable();
    });

    const stSel = el("select", "select-inline");
    [
      { v: "", l: "全部状态" },
      { v: "settled", l: "已结算" },
      { v: "pending_reconcile", l: "待对账" },
      { v: "pending", l: "进行中" }
    ].forEach(function (it) {
      const o = el("option", "", it.l);
      o.value = it.v;
      stSel.appendChild(o);
    });
    stSel.value = usageStatusFilter;
    stSel.addEventListener("change", function () {
      usageStatusFilter = stSel.value;
      renderUsage();
    });

    grp.appendChild(searchInput);
    grp.appendChild(stSel);
    filterBar.appendChild(grp);
    filterBar.appendChild(el("span", "text-sm muted", "点击任意行查看完整明细"));
    content.appendChild(filterBar);

    const tablePanel = el("div", "panel");
    content.appendChild(tablePanel);

    function updateUsageTable() {
      clearEl(tablePanel);
      const q = usageSearchQuery.trim().toLowerCase();
      const filtered = state.attempts.slice().reverse().filter(function (a) {
        if (usageStatusFilter && usageStatusFilter !== "pending_reconcile" && a.status !== usageStatusFilter) {
          return false;
        }
        if (!q) return true;
        const intent = a.intent || {};
        return [intent.attempt_id, intent.request_id, intent.tenant_id, intent.model, intent.channel]
          .some(function (v) { return String(v || "").toLowerCase().includes(q); });
      });

      const rows = filtered.map(function (a) {
        const intent = a.intent || {};
        const set = a.settlement || {};
        const usage = set.usage || {};
        const statusKind = a.status === "settled" ? "ok" : (a.status === "pending_reconcile" ? "warn" : "neutral");

        return {
          onClick: function () { openAttemptDetailDrawer(a); },
          cells: [
            el("span", "num text-sm muted", formatTime(a.updated_at)),
            el("span", "mono", (intent.model || "-") + " / " + (intent.channel || "-")),
            el("span", "mono text-sm", intent.tenant_id || "-"),
            el("span", "num", (usage.prompt_tokens || 0) + " / " + (usage.completion_tokens || 0) + " (共 " + (usage.total_tokens || 0) + ")"),
            set.outcome ? buildStatusTag(set.outcome, set.outcome === "success" ? "ok" : "danger") : "-",
            buildStatusTag(a.status || "-", statusKind)
          ]
        };
      });

      tablePanel.appendChild(buildTable(
        ["时间", "模型 / 渠道", "租户", "Tokens (输入 / 输出)", "上游结果", "账本状态"],
        rows,
        { emptyText: "暂无匹配的用量记录。" }
      ));
    }

    updateUsageTable();
  }

  function openAttemptDetailDrawer(record) {
    const intent = record.intent || {};
    const set = record.settlement || {};
    const usage = set.usage || {};
    openDrawer({
      title: "Attempt 账本详情",
      subtitle: intent.attempt_id || "",
      renderBody: function (body) {
        const kv = el("div", "kv-grid");
        [
          ["Attempt ID", intent.attempt_id],
          ["Request ID", intent.request_id],
          ["租户 / Key", (intent.tenant_id || "-") + " / " + (intent.api_key_id || "-")],
          ["逻辑 -> 目标模型", (intent.logical_model || "-") + " -> " + (intent.model || "-")],
          ["渠道 / Provider", (intent.channel || "-") + " / " + (intent.provider || "-")],
          ["账本状态", record.status],
          ["结算结果", (set.outcome || "-") + (set.status_code ? " (HTTP " + set.status_code + ")" : "")],
          ["Token 明细", "Prompt " + (usage.prompt_tokens || 0) + " · Completion " + (usage.completion_tokens || 0) + " · Total " + (usage.total_tokens || 0)],
          ["是否估算 / 未知", "estimated=" + Boolean(usage.estimated) + ", unknown=" + Boolean(usage.unknown)],
          ["原因说明", set.reason || "-"]
        ].forEach(function (pair) {
          kv.appendChild(el("div", "kv-label", pair[0]));
          kv.appendChild(el("div", "mono", pair[1] || "-"));
        });
        body.appendChild(kv);
        body.appendChild(el("div", "kpi-label", "原始 JSON 记录"));
        body.appendChild(el("pre", "pre-box", JSON.stringify(record, null, 2)));
      }
    });
  }

  // ===== 7. 请求追踪 (v1.4 网关层 Trace 边界与授权下钻组件日志/Span) =====
  let tracesSearchQuery = "";
  let tracesOnlyError = false;

  async function renderTraces() {
    const [auditRes, attemptRes, traceRes] = await Promise.all([
      apiFetch("/api/v1/audit"),
      apiFetch("/api/v1/usage/attempts"),
      apiFetch("/api/v1/traces?since=24h&limit=100").catch(function () { return { traces: [] }; })
    ]);
    state.auditEvents = auditRes.events || [];
    state.attempts = attemptRes.attempts || [];
    state.gatewayTraces = traceRes.traces || [];

    const content = $("page-content");
    clearEl(content);

    content.appendChild(buildTabBar([
      { id: "gateway", label: "请求链路 (" + state.gatewayTraces.length + ")" },
      { id: "audit", label: "事件明细 (" + state.auditEvents.length + ")" }
    ], state.subTab.traces || "gateway", function (next) {
      state.subTab.traces = next;
      renderTraces();
    }));

    const filterBar = el("div", "filter-bar");
    const filterGroup = el("div", "toolbar-group");
    const searchInput = el("input", "search-input");
    searchInput.type = "text";
    searchInput.placeholder = "按 Trace ID、Request ID、模型或错误码检索";
    searchInput.value = tracesSearchQuery;
    searchInput.addEventListener("input", function () {
      tracesSearchQuery = searchInput.value;
      updateTracesTable();
    });

    const errLbl = el("label", "checkbox-row");
    const errCheck = el("input");
    errCheck.type = "checkbox";
    errCheck.checked = tracesOnlyError;
    errCheck.addEventListener("change", function () {
      tracesOnlyError = Boolean(errCheck.checked);
      updateTracesTable();
    });
    errLbl.appendChild(errCheck);
    errLbl.appendChild(el("span", "", "仅显示异常"));
    filterGroup.appendChild(searchInput);
    filterGroup.appendChild(errLbl);
    filterBar.appendChild(filterGroup);
    content.appendChild(filterBar);

    const tablePanel = el("div", "panel");
    content.appendChild(tablePanel);

    function updateTracesTable() {
      clearEl(tablePanel);
      const q = tracesSearchQuery.trim().toLowerCase();

      if ((state.subTab.traces || "gateway") === "gateway") {
        const filteredTraces = (state.gatewayTraces || []).filter(function (tr) {
          const isErr = Boolean(tr.error_code || (tr.outcome && tr.outcome !== "ok" && tr.outcome !== "succeeded"));
          if (tracesOnlyError && !isErr) return false;
          if (!q) return true;
          return [tr.trace_id, tr.request_id, tr.pipeline_id, tr.model, tr.channel, tr.error_code, tr.tenant_id]
            .some(function (v) { return String(v || "").toLowerCase().includes(q); });
        });
        const trRows = filteredTraces.map(function (tr) {
          const isErr = Boolean(tr.error_code || (tr.outcome && tr.outcome !== "ok" && tr.outcome !== "succeeded"));
          return {
            onClick: function () { openTraceTimelineDrawer(tr.request_id, tr); },
            cells: [
              el("span", "num text-sm muted", formatTime(tr.created_at)),
              el("span", "mono text-sm", tr.request_id || tr.trace_id || "-"),
              el("span", "mono text-sm", tr.pipeline_id || "-"),
              el("span", "mono text-sm", (tr.model || "-") + " / " + (tr.channel || "-")),
              buildStatusTag(tr.error_code || tr.outcome || "ok", isErr ? "danger" : "ok"),
              el("span", "num", (tr.duration_ms || 0) + " ms" + (tr.ttft_ms ? (" · TTFT " + tr.ttft_ms + "ms") : ""))
            ]
          };
        });
        tablePanel.appendChild(buildTable(
          ["时间", "Request ID", "Pipeline", "模型 / 渠道", "状态", "耗时"],
          trRows,
          { emptyText: "暂无采样请求链路记录。" }
        ));
        return;
      }

      const filtered = state.auditEvents.slice().reverse().filter(function (ev) {
        const isErr = Boolean(ev.error_code || ev.outcome === "error" || ev.outcome === "blocked");
        if (tracesOnlyError && !isErr) return false;
        if (!q) return true;
        return [ev.request_id, ev.event_type, ev.model, ev.channel, ev.error_code, ev.tenant_id]
          .some(function (v) { return String(v || "").toLowerCase().includes(q); });
      });

      const rows = filtered.map(function (ev) {
        const isErr = Boolean(ev.error_code || ev.outcome === "error" || ev.outcome === "blocked");
        const matchedTrace = (state.gatewayTraces || []).find(function (tr) { return tr.request_id === ev.request_id; }) || null;
        return {
          onClick: function () { openTraceTimelineDrawer(ev.request_id, matchedTrace); },
          cells: [
            el("span", "num text-sm muted", formatTime(ev.timestamp)),
            el("span", "mono text-sm", ev.request_id || "-"),
            ev.event_type || "-",
            ev.pipeline_id || "-",
            el("span", "mono text-sm", (ev.model || "-") + " / " + (ev.channel || "-")),
            buildStatusTag(ev.error_code || ev.outcome || "ok", isErr ? "danger" : "ok"),
            el("span", "num", ev.usage ? String(ev.usage.total_tokens || 0) : "-")
          ]
        };
      });

      tablePanel.appendChild(buildTable(
        ["时间", "Request ID", "事件类型", "Pipeline", "模型 / 渠道", "状态", "Tokens"],
        rows,
        { emptyText: "暂无匹配的事件明细。" }
      ));
    }

    updateTracesTable();
  }

  function openTraceTimelineDrawer(requestId, traceObj) {
    const events = state.auditEvents.filter(function (ev) { return ev.request_id === requestId; });
    const relatedAttempts = state.attempts.filter(function (a) {
      return a.intent && a.intent.request_id === requestId;
    });
    const traceRec = traceObj || (state.gatewayTraces || []).find(function (tr) { return tr.request_id === requestId; }) || null;

    openDrawer({
      title: "请求全链路时间线",
      subtitle: "Request ID: " + (requestId || "-") + (traceRec && traceRec.trace_id ? (" · Trace ID: " + traceRec.trace_id) : ""),
      renderBody: function (body) {
        if (traceRec) {
          body.appendChild(el("div", "panel-title", "网关层 Hook 边界摘要（Kernel 观测边界，非组件内部耗时）"));
          const hs = traceRec.hook_summary || [];
          const hRows = hs.map(function (h) {
            const jumpBtn = h.component_type ? el("button", "btn btn-secondary btn-sm", "下钻组件详情") : el("span", "muted text-sm", "-");
            if (h.component_type) {
              jumpBtn.type = "button";
              jumpBtn.addEventListener("click", function () {
                openComponentDetailDrawer({
                  component_id: h.component_type,
                  instance_id: h.instance_id,
                  pipeline_id: traceRec.pipeline_id,
                  version: h.version,
                  initialTab: "logs",
                  traceFilter: traceRec.trace_id || requestId
                });
              });
            }
            return [
              el("span", "hook-chip", h.hook),
              el("span", "mono", (h.instance_id || "-") + (h.component_type ? (" (" + h.component_type + ")") : "")),
              el("span", "num", String(h.count || 1)),
              el("span", "mono text-sm", h.last_action || "continue"),
              el("span", "num", String((h.duration_micros || 0) + " us")),
              jumpBtn
            ];
          });
          body.appendChild(buildTable(
            ["Hook", "组件实例", "调用次数", "末次 Action", "边界耗时", "组件联动"],
            hRows,
            { emptyText: "此请求无 Hook 执行记录。" }
          ));
        }

        body.appendChild(el("div", "panel-title", "审计事件序列 (" + events.length + ")"));
        const evRows = events.map(function (ev) {
          const isErr = Boolean(ev.error_code || ev.outcome === "error" || ev.outcome === "blocked");
          return [
            el("span", "num text-sm", formatTime(ev.timestamp)),
            ev.event_type || "-",
            buildStatusTag(ev.error_code || ev.outcome || "ok", isErr ? "danger" : "ok"),
            ev.metadata ? JSON.stringify(ev.metadata) : "-"
          ];
        });
        body.appendChild(buildTable(["时间", "事件", "结果", "Metadata"], evRows));

        body.appendChild(el("div", "panel-title", "关联 Attempt 结算记录 (" + relatedAttempts.length + ")"));
        const attRows = relatedAttempts.map(function (a) {
          const set = a.settlement || {};
          return [
            el("span", "mono", a.intent.attempt_id),
            (a.intent.model || "-") + " / " + (a.intent.channel || "-"),
            buildStatusTag(a.status, a.status === "settled" ? "ok" : "warn"),
            set.outcome || "-"
          ];
        });
        body.appendChild(buildTable(["Attempt ID", "模型 / 渠道", "账本状态", "结果"], attRows, {
          emptyText: "该请求未进入上游 Attempt 调度（可能在入口安全网关阶段即被拦截）。"
        }));

        // On-demand authorized drilldown into linked Component logs & internal spans
        const drillHead = el("div", "obs-filter-bar");
        drillHead.appendChild(el("div", "panel-title", "关联组件日志与内部 Span（独立组件遥测层）"));
        const loadCompBtn = el("button", "btn btn-secondary btn-sm", "加载关联组件日志 / Span");
        loadCompBtn.type = "button";
        drillHead.appendChild(loadCompBtn);
        body.appendChild(drillHead);

        const compBox = el("div", "obs-span-box");
        body.appendChild(compBox);

        async function loadLinkedComponentTelemetry() {
          clearEl(compBox);
          compBox.appendChild(el("div", "obs-empty-note", "正在按权限查询关联组件日志与 Span..."));
          const tID = (traceRec && traceRec.trace_id) || "";
          const qs = buildQueryString({ trace_id: tID, request_id: requestId, limit: 50 });
          try {
            const [cLogs, cSpans] = await Promise.all([
              apiFetch("/api/v1/components/logs" + qs),
              apiFetch("/api/v1/components/traces" + qs)
            ]);
            clearEl(compBox);
            const logs = cLogs.logs || [];
            const spans = cSpans.spans || [];
            if (logs.length === 0 && spans.length === 0) {
              compBox.appendChild(el("div", "obs-empty-note", "无可用详情 / 未采集（可能原因：组件未采集 Trace/日志，或当前租户无跨平台日志查看权限）。"));
              return;
            }
            if (spans.length > 0) {
              compBox.appendChild(el("div", "text-sm", "组件内部 Span (" + spans.length + ")"));
              const sRows = spans.map(function (sp) {
                return [
                  el("span", "mono text-sm", sp.component_id + "/" + (sp.instance_id || "-")),
                  el("span", "mono", sp.name),
                  el("span", "num", (sp.duration_micros || 0) + " us"),
                  buildStatusTag(sp.status || "ok", sp.status === "error" ? "danger" : "ok")
                ];
              });
              compBox.appendChild(buildTable(["组件", "Span 名称", "耗时", "状态"], sRows));
            }
            if (logs.length > 0) {
              compBox.appendChild(el("div", "text-sm", "组件关联日志 (" + logs.length + ")"));
              const lRows = logs.map(function (lg) {
                return [
                  el("span", "mono text-sm", lg.component_id + "/" + (lg.instance_id || "-")),
                  buildStatusTag(lg.level || "info", lg.level === "error" ? "danger" : "neutral"),
                  el("span", "text-sm", lg.message || "-")
                ];
              });
              compBox.appendChild(buildTable(["组件", "级别", "消息"], lRows));
            }
          } catch (err) {
            clearEl(compBox);
            compBox.appendChild(el("div", "obs-empty-note", "未采集或无权限查询关联组件详情: " + (err.message || String(err))));
          }
        }
        loadCompBtn.addEventListener("click", loadLinkedComponentTelemetry);
        loadLinkedComponentTelemetry();
      }
    });
  }

  // ===== 8. 集群与审计 (Prometheus /metrics 抽屉 + 多副本收敛状态 + 节点状态) =====
  async function renderCluster() {
    const [cl, auditRes, repRes] = await Promise.all([
      apiFetch("/api/v1/cluster"),
      apiFetch("/api/v1/audit"),
      apiFetch("/api/v1/replicas")
    ]);
    state.cluster = cl;
    state.auditEvents = auditRes.events || [];
    state.replicas = (repRes && repRes.replicas) || [];

    setPrimaryCTA("查看 /metrics", openMetricsDrawer);

    const content = $("page-content");
    clearEl(content);

    const readyReplicas = state.replicas.filter(function (r) { return r.ready; }).length;
    content.appendChild(buildMetricStrip([
      { label: "运行模式", value: cl.mode || "-", note: ROLE_LABELS[cl.role] || cl.role || "-" },
      { label: "在线副本", value: readyReplicas + " / " + state.replicas.length, note: "可用 Pipeline " + String(cl.pipeline_count || 0) + " 条" },
      { label: "运行时长", value: formatDuration(cl.uptime_seconds || 0), note: "历史配置 " + String(cl.version_count || 0) + " 个" }
    ]));

    content.appendChild(buildTabBar([
      { id: "replicas", label: "副本状态 (" + state.replicas.length + ")" },
      { id: "audit", label: "安全审计日志" }
    ], state.subTab.cluster || "replicas", function (next) {
      state.subTab.cluster = next;
      renderCluster();
    }));

    const bodyPanel = el("div", "panel");
    if ((state.subTab.cluster || "replicas") === "replicas") {
      const repRows = state.replicas.map(function (r) {
        return [
          el("span", "mono", r.replica_id || "-"),
          el("span", "mono text-sm", r.desired_version || "-"),
          el("span", "mono text-sm", r.active_version || "-"),
          r.ready ? buildStatusTag("Ready", "ok") : buildStatusTag("收敛中", "warn"),
          el("span", "num", String(r.worker_count || 0)),
          el("span", "num text-sm muted", formatTime(r.updated_at)),
          el("span", "text-sm muted", r.last_error || "-")
        ];
      });
      bodyPanel.appendChild(buildTable(["Replica ID", "期望版本", "生效版本", "就绪状态", "Worker 数", "更新时间", "异常"], repRows, {
        emptyText: "暂无副本状态记录。"
      }));
    } else {
      const rows = state.auditEvents.slice(-50).reverse().map(function (ev) {
        const isErr = Boolean(ev.error_code || ev.outcome === "error" || ev.outcome === "blocked");
        return [
          el("span", "num text-sm muted", formatTime(ev.timestamp)),
          el("span", "mono text-sm", ev.request_id || "-"),
          el("span", "mono text-sm", ev.tenant_id || "-"),
          ev.event_type || "-",
          buildStatusTag(ev.error_code || ev.outcome || "ok", isErr ? "danger" : "ok")
        ];
      });
      bodyPanel.appendChild(buildTable(["时间", "Request ID", "租户", "事件类型", "状态"], rows, {
        emptyText: "暂无审计日志。"
      }));
    }
    content.appendChild(bodyPanel);
  }

  async function openMetricsDrawer() {
    openDrawer({
      title: "Prometheus 实时指标 (/metrics)",
      subtitle: "需要管理员身份读取，反映请求总量、延迟与异常计数",
      renderBody: function (body) {
        const pre = el("pre", "pre-box", "正在读取 /metrics ...");
        body.appendChild(pre);
        apiFetch("/metrics").then(function (data) {
          pre.textContent = (data && data.raw) || "(空指标输出)";
        }).catch(function (err) {
          pre.textContent = "读取 /metrics 失败: " + (err.message || String(err));
        });
      }
    });
  }

  // ===== 初始化与事件绑定 =====
  async function boot() {
    $("login-form").addEventListener("submit", async function (ev) {
      ev.preventDefault();
      const errBox = $("login-error");
      setHidden(errBox, true);
      const apiKey = $("login-key").value.trim();
      if (!apiKey) {
        errBox.textContent = "请输入 API Key。";
        setHidden(errBox, false);
        return;
      }
      try {
        const res = await apiFetch("/api/v1/auth/login", {
          method: "POST",
          json: { api_key: apiKey }
        });
        volatileLoginKey = apiKey;
        $("login-key").value = "";
        enterAppView(res);
      } catch (err) {
        errBox.textContent = err.message || "登录失败";
        setHidden(errBox, false);
      }
    });

    $("toggle-key-vis").addEventListener("click", function () {
      const inp = $("login-key");
      const btn = $("toggle-key-vis");
      if (inp.type === "password") {
        inp.type = "text";
        btn.textContent = "隐藏";
      } else {
        inp.type = "password";
        btn.textContent = "显示";
      }
    });

    $("logout-btn").addEventListener("click", async function () {
      try {
        await apiFetch("/api/v1/auth/logout", { method: "POST" });
      } catch (_e) {
        // 即使会话已失效也平滑退回登录页
      }
      enterLoginView();
    });

    $("refresh-btn").addEventListener("click", loadCurrentTab);
    $("drawer-close-btn").addEventListener("click", closeDrawer);
    $("drawer-overlay").addEventListener("click", function (ev) {
      if (ev.target === $("drawer-overlay")) closeDrawer();
    });
    $("mobile-menu-btn").addEventListener("click", openMobileSidebar);
    $("sidebar-close-btn").addEventListener("click", closeMobileSidebar);
    $("sidebar-backdrop").addEventListener("click", closeMobileSidebar);

    document.addEventListener("keydown", function (ev) {
      if (ev.key === "Escape") {
        if (!$("drawer-overlay").classList.contains("hidden")) {
          closeDrawer();
        }
        closeMobileSidebar();
      }
    });

    try {
      const me = await apiFetch("/api/v1/auth/me");
      if (me && me.authenticated) {
        enterAppView(me);
        return;
      }
    } catch (_e) {
      // 未登录时直接展示登录页
    }
    enterLoginView();
  }

  document.addEventListener("DOMContentLoaded", boot);
})();
