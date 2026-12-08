import { $, $$, esc, num, options } from "../ui.js";

const roles = [
  ["join", "加入节点"],
  ["create", "创建节点"],
  ["manage", "管理自建节点"],
];

const authentication = {
  shared_password: {
    label: "共享网络密码",
    host: "管理员和成员的本机 TOML 均填写 network_name 和 network_secret。成员使用相同的网名和密码加入。更换密码后，所有成员都需要更新。",
    join: "在本机 TOML 中填写组建者提供的 network_name 和 network_secret，再填写该文件路径。",
  },
  credential: {
    label: "独立入网凭据",
    host: "管理员的本机 TOML 填写 network_name 和 network_secret。实例启动后，通过 EasyTier CLI 为每台设备签发带有效期的凭据，支持逐个撤销。",
    join: "在本机 TOML 中填写组建者提供的 network_name 和本机 credential，再填写该文件路径。",
  },
};

async function copyCommand(ctx, value, field) {
  if (field) {
    field.focus();
    field.select();
  }
  try {
    if (navigator.clipboard) await navigator.clipboard.writeText(value);
    else if (!field || !document.execCommand("copy")) throw Error();
    ctx.toast("启动命令已复制。");
  } catch {
    ctx.toast(field ? "命令已选中，可用系统快捷键复制。" : "复制失败。请打开配置复制启动命令。");
  }
}

function showNetworkList(ctx, root, result, navigate) {
  if (!result.supported) {
    root.textContent = "EasyTier 独立实例需要 Linux 网关主机。";
    return;
  }
  const networks = new Map(result.networks.map((network) => [network.id, network]));
  if (!networks.size) {
    root.innerHTML = '<p class="panel-note">本机尚未组建网络。</p>';
    return;
  }
  root.innerHTML = `<div id="easytier-network-list" role="list" aria-label="本机组建的网络">
    ${[...networks.values()].map((network) => `
      <article class="catalog-source-row" role="listitem" data-easytier-network="${esc(network.id)}">
        <div class="catalog-source-address"><strong>${esc(network.name)}</strong>
          <div class="panel-meta">${esc(authentication[network.auth_mode]?.label)}</div>
        </div>
        <div class="catalog-source-actions">
          <button type="button" class="button button-small" data-easytier-edit>查看或编辑</button>
          <button type="button" class="button button-small" data-easytier-copy ${network.command ? "" : "disabled"}>复制启动命令</button>
        </div>
      </article>`).join("")}
  </div>`;
  root.onclick = (event) => {
    const button = event.target.closest("[data-easytier-edit], [data-easytier-copy]");
    if (!button) return;
    const network = networks.get(button.closest("[data-easytier-network]").dataset.easytierNetwork);
    if (button.hasAttribute("data-easytier-edit")) navigate("manage", network.id);
    else if (network.command) copyCommand(ctx, network.command);
  };
}

export async function bindEasyTierSeed(ctx, panel, canManage) {
  const status = $("#easytier-state", panel);
  status.setAttribute("role", "status");
  const body = $(".panel-body", panel);
  if (!canManage) {
    status.textContent = "未接入";
    body.textContent = "当前容器未接入组网做种控制。";
    return;
  }

  body.innerHTML = `
    <div class="easytier-seed-row">
      <dl class="easytier-seed-facts">
        <div><dt>公开组网</dt><dd id="easytier-seed-network">—</dd></div>
        <div id="easytier-seed-endpoint" hidden>
          <dt>虚拟 BT 地址</dt><dd><code id="easytier-seed-address"></code></dd>
        </div>
      </dl>
      <button class="button button-primary" id="easytier-seed-toggle" type="button" disabled>开启组网</button>
    </div>
    <p id="easytier-seed-error" class="callout error-callout easytier-seed-error" role="alert" hidden></p>`;
  const network = $("#easytier-seed-network", panel);
  const endpoint = $("#easytier-seed-endpoint", panel);
  const address = $("#easytier-seed-address", panel);
  const button = $("#easytier-seed-toggle", panel);
  const errorOutput = $("#easytier-seed-error", panel);
  let state = null;
  let changing = false;
  let revision = 0;

  function showError(message) {
    errorOutput.textContent = message || "";
    errorOutput.hidden = !message;
  }

  function showState(next) {
    state = next;
    const { enabled, starting, ip, port, network_name, error } = next;
    const live = enabled && typeof ip === "string" && ip && Number.isInteger(port) && port > 0 && port <= 65535;
    status.textContent = error ? "运行异常"
      : starting ? "正在切换…" : live ? "做种中" : enabled ? "已启用，等待连接" : "已关闭";
    status.classList.toggle("easytier-seed-online", live && !error && !starting);
    network.textContent = network_name || "—";
    endpoint.hidden = !live;
    address.textContent = live ? `${ip.includes(":") ? "[" + ip + "]" : ip}:${port}` : "";
    button.textContent = enabled ? "关闭组网" : "开启组网";
    button.classList.toggle("button-primary", !enabled);
    button.disabled = changing || Boolean(starting);
    showError(error);
  }

  async function request(action, args = {}) {
    const current = ++revision;
    try {
      const next = await ctx.act(action, args);
      if (ctx.live() && current === revision) showState(next);
    } catch (exception) {
      if (!ctx.live() || current !== revision) return;
      status.textContent = "状态未确认";
      status.classList.remove("easytier-seed-online");
      endpoint.hidden = true;
      showError(exception.message);
    }
  }

  const refresh = () => request("easytier_seed_status");
  button.onclick = () => ctx.run(async () => {
    if (changing || !state || state.starting) return;
    const enabled = !state.enabled;
    changing = true;
    button.disabled = true;
    showError();
    status.classList.remove("easytier-seed-online");
    status.textContent = enabled ? "正在开启…" : "正在关闭…";
    try {
      await request("easytier_seed_set", { enabled });
    } finally {
      changing = false;
      if (ctx.live()) button.disabled = Boolean(state.starting);
    }
  });
  status.textContent = "读取中…";
  await refresh();
  if (ctx.live()) ctx.poll = refresh;
}

async function bindPublicJoin(ctx, workspace) {
  workspace.innerHTML = `
    <div class="action-row">
      <strong>FreeQuantDB 公开组网</strong>
      <span id="easytier-join-state" class="panel-meta">读取中…</span>
    </div>
    <p id="easytier-join-status" class="panel-note" role="status"></p>
    <p id="easytier-join-error" class="error-callout" role="alert" hidden></p>
    <div class="action-row">
      <button class="button button-primary" id="easytier-join-toggle" type="button" disabled>加入公开组网</button>
    </div>`;
  const status = $("#easytier-join-state", workspace);
  const details = $("#easytier-join-status", workspace);
  const error = $("#easytier-join-error", workspace);
  const button = $("#easytier-join-toggle", workspace);
  let enabled = false;
  let pending = false;
  let request = 0;

  function update(result) {
    enabled = result.enabled;
    status.textContent = result.error ? "组网连接失败"
      : result.connected ? "已加入" : enabled ? "正在加入" : "未加入";
    details.textContent = result.connected ? `可用做种节点 ${num(result.peers)} 个`
      : result.starting ? "正在准备组网组件。" : "";
    details.hidden = !details.textContent;
    error.textContent = result.error || "";
    error.hidden = !result.error;
    button.textContent = enabled ? "退出公开组网" : "加入公开组网";
    button.classList.toggle("button-primary", !enabled);
    button.disabled = pending;
  }

  async function refresh() {
    const current = ++request;
    const result = await ctx.act("easytier_public_status");
    if (ctx.live() && request === current) update(result);
  }

  button.onclick = () => ctx.run(async () => {
    if (pending) return;
    pending = button.disabled = true;
    const current = ++request;
    try {
      const result = await ctx.act("easytier_public_set", { enabled: !enabled });
      if (ctx.live() && request === current) update(result);
    } finally {
      pending = false;
      if (ctx.live()) button.disabled = false;
    }
  });
  await refresh();
  if (ctx.live()) ctx.poll = refresh;
}

export async function bindEasyTierSettings(ctx, panel, publicJoinOnly) {
  const requested = ctx.routeParams.get("mode");
  const mode = roles.some(([key]) => key === requested) ? requested : "join";
  const joining = mode === "join";
  const creating = mode === "create";
  const id = mode === "manage" && ctx.routeParams.get("network");
  const draftKey = id ? `network:${id}` : mode;
  const drafts = ctx.state.easytierDrafts ??= {};
  const navigate = (nextMode, network) => ctx.navigate("settings", {
    tab: "easytier", mode: nextMode, ...(network ? { network } : {}),
  });
  $(".panel-body", panel).innerHTML = `
      <div class="tabs easytier-modes" role="group" aria-label="EasyTier 组网方式">
        ${roles.map(([key, label]) => `
          <button class="tab${mode === key ? " active" : ""}" type="button" data-easytier-role="${key}"
            aria-pressed="${mode === key}">${label}</button>`).join("")}
      </div>
      <div id="easytier-workspace"></div>`;
  $$("[data-easytier-role]", panel).forEach((button) => {
    button.onclick = () => {
      const nextMode = button.dataset.easytierRole;
      if (nextMode !== mode || id) navigate(nextMode);
    };
  });
  const workspace = $("#easytier-workspace", panel);
  if (publicJoinOnly) {
    if (joining) return bindPublicJoin(ctx, workspace);
    workspace.innerHTML = `
      <p class="panel-note">${creating ? "请在 Linux 主机的 fqdb 工作台创建组网节点。"
        : "请在创建节点的 Linux 主机上管理自建节点。"}</p>
      <a class="text-link" href="https://github.com/FactorMatrix/FreeQuantDB/blob/main/docs/EASYTIER.md"
        target="_blank" rel="noopener">查看 EasyTier 配置说明</a>`;
    return;
  }
  if (mode === "manage" && !id) {
    const result = await ctx.act("easytier_network_list", {});
    if (ctx.live()) showNetworkList(ctx, workspace, result, navigate);
    return;
  }

  workspace.innerHTML = `
      ${id ? '<button class="text-link" type="button" id="easytier-back">返回网络列表</button>' : ""}
      <p id="easytier-notice" class="panel-note" hidden></p>
      <form id="easytier-form" class="form-grid" autocomplete="off">
        ${joining ? `
          <div class="full">
            <div class="tabs easytier-modes" role="group" aria-label="入网方式">
              <button class="tab" type="button" data-easytier-join="public">公开组网</button>
              <button class="tab" type="button" data-easytier-join="custom">自定义组网</button>
            </div>
            <p id="easytier-public-join-help" class="panel-note">自动获取入网配置和发现做种节点。保存后在网关主机的终端运行启动命令。</p>
          </div>` : ""}
        ${joining ? "" : '<label>网络名称<input name="name" required></label>'}
        <div class="full" data-easytier-custom>
          <label>认证方式<select name="auth_mode" aria-describedby="easytier-auth-help">${options(
            Object.entries(authentication).map(([key, value]) => [key, value.label]), "shared_password"
          )}</select></label>
          <p class="panel-note" id="easytier-auth-help"></p>
          <a class="text-link" id="easytier-auth-guide" href="https://github.com/FactorMatrix/FreeQuantDB/blob/main/docs/EASYTIER.md"
            target="_blank" rel="noopener" hidden>查看独立入网凭据命令</a>
        </div>
        <label data-easytier-custom>虚拟 IPv4 地址与前缀<input name="virtual_ip" placeholder="10.77.0.${joining ? 2 : 1}/24" required></label>
        <label>独立实例目录<input name="instance_dir" placeholder="/path/to/${joining ? "download" : "seed"}-instance" required></label>
        <div class="full">
          <label data-easytier-custom>手填组网入口（每行一个）<textarea name="bootstrap" rows="4" placeholder="tcp://bootstrap.example:11010" spellcheck="false" required></textarea></label>
          <div class="action-row">
            <label class="check" data-easytier-custom><input id="easytier-public-bootstrap" name="public_bootstrap" type="checkbox">使用公共备用节点</label>
            <button class="text-link" id="easytier-refresh-public" type="button">刷新公共节点</button>
          </div>
          <p id="easytier-public-status" class="panel-note" role="status"></p>
          <p id="easytier-public-error" class="error-callout" role="alert" hidden></p>
        </div>
        <label data-easytier-custom>本机认证文件路径（权限 0600）<input name="credentials" placeholder="/path/to/auth.toml" required></label>
        ${joining ? '<label data-easytier-custom>对端节点文件<input name="peer_file" placeholder="/path/to/seed-node.json" required></label>' : ""}
        <label>本地磁力目录快照（可选）<input name="catalog" placeholder="/path/to/catalog"></label>
        ${joining ? `
          <label>下载包的目录内相对路径（可选）<input name="package" placeholder="market/asset/data_type/frequency/YYYY/YYYY.parquet.json"></label>
        ` : ""}
        <div class="full action-row"><button id="easytier-save" class="button button-primary">${creating ? "保存新网络" : "保存配置"}</button></div>
      </form>
      <p class="panel-note" id="easytier-path-note" hidden>配置文件 <code id="easytier-path"></code>。相对路径以此文件所在目录为起点。</p>
      <div id="easytier-launch" hidden>
        <p class="panel-note">在网关主机的终端运行以下命令。配置在实例下次启动时生效。</p>
        <label>启动命令<textarea id="easytier-command" rows="2" readonly spellcheck="false"></textarea></label>
        <button class="button" id="easytier-copy" type="button">复制启动命令</button>
      </div>`;
  if (id) $("#easytier-back", panel).onclick = () => navigate("manage");
  const form = $("#easytier-form", panel);
  const usePublic = form.elements.public_bootstrap;
  const refreshPublic = $("#easytier-refresh-public", panel);
  const publicStatus = $("#easytier-public-status", panel);
  const publicError = $("#easytier-public-error", panel);
  const save = $("#easytier-save", panel);
  let publicConfig = null;
  let publicJoin = joining;
  let supported = false;
  let operation = null;

  const getProfile = () => id ? ctx.act("easytier_network_get", { id }) : ctx.act("easytier_profile_get", { role: "join" });

  function syncControls() {
    for (const element of $$("[data-easytier-custom]", form)) {
      element.hidden = publicJoin;
      for (const field of $$("[name]", element)) field.disabled = publicJoin || !supported;
    }
    for (const button of $$("[data-easytier-join]", form)) {
      const active = (button.dataset.easytierJoin === "public") === publicJoin;
      button.classList.toggle("active", active);
      button.setAttribute("aria-pressed", String(active));
      button.disabled = !supported || Boolean(operation);
    }
    const joinHelp = $("#easytier-public-join-help", form);
    if (joinHelp) joinHelp.hidden = !publicJoin;
    form.elements.bootstrap.required = !usePublic.checked;
    save.disabled = !supported || Boolean(operation);
    refreshPublic.disabled = !supported || Boolean(operation);
  }

  function showAuthentication() {
    const mode = form.elements.auth_mode.value;
    const auth = authentication[mode] || authentication.shared_password;
    $("#easytier-auth-help", panel).textContent = joining ? auth.join : auth.host;
    $("#easytier-auth-guide", panel).hidden = joining || mode !== "credential";
  }

  function showPublicConfig() {
    if (!publicConfig) {
      publicStatus.textContent = "暂无公共节点缓存";
      return;
    }
    const name = publicConfig.network_name ? ` · 公共网名：${publicConfig.network_name}` : "";
    publicStatus.textContent = `当前公共节点：${num(publicConfig.bootstrap.length)} 个${name}`;
    if (publicJoin && !publicConfig.join_supported) {
      publicStatus.textContent += " · 暂无可用的公开入网配置";
    }
  }

  function showProfile(result) {
    const draft = drafts[draftKey];
    const values = draft ?? result.profile ?? {};
    publicJoin = joining && (!draft && !result.profile || values.public_network === true);
    supported = result.supported;
    publicConfig = result.public_config ?? null;
    for (const field of form.querySelectorAll("[name]")) {
      const value = values[field.name] ?? (field.name === "name" ? result.name : undefined);
      if (field === usePublic) field.checked = value === true;
      else if (field.name === "auth_mode") field.value = value ?? result.auth_mode ?? "shared_password";
      else field.value = Array.isArray(value) ? value.join("\n") : value ?? "";
      field.disabled = !supported;
    }
    showPublicConfig();
    showAuthentication();
    syncControls();
    $("#easytier-path-note", panel).hidden = !result.path;
    $("#easytier-path", panel).textContent = result.path || "";
    $("#easytier-command", panel).value = result.command || "";
    $("#easytier-launch", panel).hidden = !result.supported || !result.command || !!draft;
    $("#easytier-state", panel).textContent = draft ? "有未保存的更改" : result.profile ? "配置已保存" : "尚未配置";
    const notice = $("#easytier-notice", panel);
    notice.textContent = result.error || (result.supported ? "" : "EasyTier 独立实例需要 Linux 网关主机。");
    notice.hidden = !notice.textContent;
  }

  function rememberDraft() {
    drafts[draftKey] = {
      ...Object.fromEntries($$("[name]", form).map((field) => [field.name, field.value])),
      public_network: publicJoin,
      public_bootstrap: usePublic.checked,
    };
    $("#easytier-state", panel).textContent = "有未保存的更改";
    $("#easytier-launch", panel).hidden = true;
    showAuthentication();
    syncControls();
  }
  form.oninput = rememberDraft;
  async function fetchPublicConfig() {
    publicError.hidden = true;
    publicStatus.textContent = "正在刷新公共节点…";
    const result = await ctx.act("easytier_public_refresh", {});
    if (ctx.live()) publicConfig = result.public_config;
  }
  async function refresh() {
    if (operation) return;
    operation = "refresh";
    syncControls();
    let refreshed = false;
    try {
      await fetchPublicConfig();
      if (!ctx.live()) return;
      refreshed = true;
      if ((publicJoin || usePublic.checked) && !creating && !drafts[draftKey]) {
        const profile = await getProfile();
        if (ctx.live()) showProfile(profile);
      }
    } catch (error) {
      if (!ctx.live()) return;
      const message = refreshed ? "公共节点已刷新。读取组网配置失败。" : "刷新公共节点失败。";
      publicError.textContent = message + error.message;
      publicError.hidden = false;
    } finally {
      operation = null;
      if (ctx.live()) {
        showPublicConfig();
        syncControls();
      }
    }
  }
  refreshPublic.onclick = () => ctx.run(refresh);
  for (const button of $$("[data-easytier-join]", form)) {
    button.onclick = () => {
      const next = button.dataset.easytierJoin === "public";
      if (next !== publicJoin) {
        publicJoin = next;
        rememberDraft();
        showPublicConfig();
      }
      if (next && !publicConfig?.join_supported) ctx.run(refresh);
    };
  }
  form.onsubmit = (event) => {
    event.preventDefault();
    if (operation) return;
    const profile = {};
    const name = form.elements.name?.value.trim();
    if (!joining && !name) return;
    for (const [key, value] of new FormData(form)) {
      if (key === "bootstrap") profile[key] = value.split(/\r?\n/).map((s) => s.trim()).filter(Boolean);
      else if (key !== "name" && key !== "public_bootstrap" && value.trim()) profile[key] = value.trim();
    }
    if (publicJoin) profile.public_network = true;
    else if (usePublic.checked) profile.public_bootstrap = true;
    const draft = drafts[draftKey];
    ctx.run(async () => {
      operation = "save";
      syncControls();
      form.inert = true;
      try {
        if (publicJoin && !publicConfig?.join_supported) {
          try {
            await fetchPublicConfig();
            if (!ctx.live()) return;
            if (!publicConfig?.join_supported) throw Error("目录未提供可用的公开入网配置。");
          } catch (error) {
            if (ctx.live()) {
              publicError.textContent = "暂时无法获取公开入网配置。" + error.message;
              publicError.hidden = false;
            }
            return;
          } finally {
            if (ctx.live()) showPublicConfig();
          }
        }
        const result = joining
          ? await ctx.act("easytier_profile_save", { role: "join", profile })
          : await ctx.act("easytier_network_save", { ...(id ? { id } : {}), name, profile });
        if (drafts[draftKey] === draft) delete drafts[draftKey];
        if (!ctx.live()) return;
        if (creating) navigate("manage", result.id);
        else showProfile(result);
        ctx.toast("EasyTier 配置已保存。");
      } finally {
        operation = null;
        form.inert = false;
        if (ctx.live()) syncControls();
      }
    });
  };
  $("#easytier-copy", panel).onclick = () => {
    const command = $("#easytier-command", panel);
    return copyCommand(ctx, command.value, command);
  };

  const result = await getProfile();
  if (!ctx.live()) return;
  showProfile(creating ? { supported: result.supported, public_config: result.public_config } : result);
}
