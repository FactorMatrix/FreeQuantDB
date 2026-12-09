import { renderMarkup } from "../vue-workbench.js";
import { $, esc, num, options, pill, table } from "../ui.js";

const PUBLIC = "public";
const AUTH_FILE_LIMIT = 64 * 1024;
const authModes = [["shared_password", "共享网络密码"], ["credential", "独立入网凭据"]];

function showError(output, message) {
  output.textContent = message || "";
  output.hidden = !message;
}

function seedTable(nodes) {
  return table([
    { title: "做种节点", render: ({ ip, port }) => `<code>${esc(ip)}:${esc(port)}</code>` },
    { title: "组网路径", render: ({ hops }) => hops === 1 ? "直达 · 1 跳" : hops > 1 ? `中继 · ${num(hops)} 跳` : "—" },
    { title: "往返延迟", n: true, render: ({ latency_ms }) => latency_ms == null ? "—" : `${num(latency_ms)} ms` },
    { title: "BT 连接", render: ({ active }) => pill(active ? "complete" : "available", active ? "已连接" : "未连接") },
  ], nodes, "暂未发现可用做种节点", "easytier-connections");
}

async function bindJoin(ctx, workspace, navigate, canIsolate) {
  renderMarkup(workspace, `
    <div class="easytier-connection-controls">
      <label>选择组网<select id="easytier-connection-profile" disabled></select></label>
      <button class="button button-primary" id="easytier-join-toggle" type="button" disabled>加入组网</button>
      <button class="button" id="easytier-join-leave" type="button" hidden>退出组网</button>
      <button class="button" id="easytier-client-new" type="button">新增连接配置</button>
      <button class="button" id="easytier-client-manage" type="button">管理连接配置</button>
      ${canIsolate ? '<button class="text-link" id="easytier-client-isolated" type="button">独立实例设置</button>' : ""}
    </div>
    <dl class="easytier-connection-facts">
      <div><dt>当前组网</dt><dd id="easytier-connection-network">—</dd></div>
      <div><dt>连接状态</dt><dd id="easytier-join-state" role="status">读取中…</dd></div>
      <div><dt>虚拟 IPv4</dt><dd id="easytier-connection-ip">—</dd></div>
      <div><dt>最近更新</dt><dd id="easytier-connection-updated">—</dd></div>
    </dl>
    <p id="easytier-join-status" class="easytier-connection-note panel-meta" hidden></p>
    <p id="easytier-join-error" class="error-callout" role="alert" hidden></p>
    <div id="easytier-seed-nodes" hidden></div>`);
  const selector = $("#easytier-connection-profile", workspace);
  const primary = $("#easytier-join-toggle", workspace);
  const leave = $("#easytier-join-leave", workspace);
  const status = $("#easytier-join-state", workspace);
  const network = $("#easytier-connection-network", workspace);
  const ip = $("#easytier-connection-ip", workspace);
  const updated = $("#easytier-connection-updated", workspace);
  const details = $("#easytier-join-status", workspace);
  const error = $("#easytier-join-error", workspace);
  const nodes = $("#easytier-seed-nodes", workspace);
  let profiles;
  let state;
  let pending = false;
  let revision = 0;

  function syncControls() {
    const same = selector.value === state?.profile_id;
    const connected = state?.enabled && same && !state.error;
    primary.textContent = pending ? "正在处理…" : connected ? "退出组网"
      : state?.enabled && !same ? "切换组网" : state?.enabled && state.error ? "重试连接" : "加入组网";
    primary.classList.toggle("button-primary", !connected);
    primary.disabled = !state || !selector.value || pending;
    leave.hidden = !state?.enabled || connected;
    leave.disabled = pending;
    selector.disabled = !state || pending;
  }

  function showStatus(result) {
    state = result;
    const label = result.error ? "连接失败" : result.connected ? "已加入"
      : result.waiting ? "等待组网节点" : result.enabled ? "正在加入" : "未加入";
    if (status.textContent !== label) status.textContent = label;
    status.classList.toggle("easytier-seed-online", result.connected && !result.error);
    const profile = profiles.find(({ id }) => id === result.profile_id);
    network.textContent = result.enabled ? profile?.name || "—" : "—";
    network.title = result.network_name || "";
    ip.textContent = result.virtual_ip || "—";
    updated.textContent = result.updated_at ? new Date(result.updated_at).toLocaleTimeString("zh-CN", { hour12: false }) : "—";
    details.textContent = result.connected ? `可用做种节点 ${num(result.peers)} 个` : "";
    details.hidden = !details.textContent;
    nodes.hidden = !result.connected;
    const nextTable = result.connected ? seedTable(result.seed_nodes || []) : "";
    if (nodes.innerHTML !== nextTable) renderMarkup(nodes, nextTable);
    showError(error, result.error);
    syncControls();
  }

  async function refresh() {
    const current = revision;
    try {
      const result = await ctx.act("easytier_public_status");
      if (ctx.live() && revision === current) showStatus(result);
    } catch (exception) {
      if (ctx.live() && revision === current) {
        status.textContent = "状态未确认";
        status.classList.remove("easytier-seed-online");
        showError(error, exception.message);
      }
    }
  }

  function change(enabled, profileId) {
    return ctx.run(async () => {
      if (pending) return;
      pending = true;
      ++revision;
      syncControls();
      showError(error);
      try {
        const result = await ctx.act("easytier_public_set", { enabled, ...(profileId ? { profile_id: profileId } : {}) });
        if (ctx.live()) showStatus(result);
      } catch (exception) {
        if (ctx.live()) showError(error, exception.message);
      } finally {
        pending = false;
        if (ctx.live()) syncControls();
      }
    });
  }

  selector.onchange = syncControls;
  primary.onclick = () => {
    const stop = state?.enabled && selector.value === state.profile_id && !state.error;
    return stop ? change(false) : change(true, selector.value);
  };
  leave.onclick = () => change(false);
  $("#easytier-client-new", workspace).onclick = () => navigate("join", null, "edit");
  $("#easytier-client-manage", workspace).onclick = () => navigate("join", null, "profiles");
  if (canIsolate) $("#easytier-client-isolated", workspace).onclick = () => navigate("join", null, "isolated");

  const [list, result] = await Promise.all([ctx.act("easytier_client_profiles"), ctx.act("easytier_public_status")]);
  if (!ctx.live()) return;
  profiles = list.profiles;
  const preferred = ctx.routeParams.get("network") || result.profile_id;
  renderMarkup(selector, options(profiles.map(({ id, name }) => [id, name]), preferred));
  if (!selector.value) selector.value = PUBLIC;
  showStatus(result);
  ctx.poll = refresh;
}

async function bindProfiles(ctx, workspace, navigate) {
  renderMarkup(workspace, `
    <div class="action-row">
      <button type="button" class="text-link" id="easytier-client-back">返回加入节点</button>
      <button type="button" class="button button-small" id="easytier-client-new">新增连接配置</button>
    </div>
    <p id="easytier-client-error" class="error-callout" role="alert" hidden></p>
    <div id="easytier-client-profiles" role="list" aria-label="组网连接配置"></div>`);
  const list = $("#easytier-client-profiles", workspace);
  const error = $("#easytier-client-error", workspace);
  let profiles = [];
  let state;
  $("#easytier-client-back", workspace).onclick = () => navigate("join");
  $("#easytier-client-new", workspace).onclick = () => navigate("join", null, "edit");

  function render() {
    renderMarkup(list, profiles.map(({ id, name, auth_mode, ipv4_subnet }) => {
      const builtin = id === PUBLIC;
      const active = state.enabled && id === state.profile_id;
      const auth = authModes.find(([key]) => key === auth_mode)?.[1];
      return `<article class="catalog-source-row" role="listitem" data-easytier-client-profile="${esc(id)}">
        <div class="catalog-source-address"><strong>${esc(name)}</strong>
          <div class="panel-meta">${esc((builtin ? ["内置配置"] : [auth, ipv4_subnet]).filter(Boolean).join(" · "))}
            ${active ? ' <span class="easytier-seed-online">· 当前组网</span>' : ""}</div>
        </div>
        <div class="catalog-source-actions">
          <button type="button" class="button button-small" data-client-action="join">选择组网</button>
          ${builtin ? "" : `
            <button type="button" class="button button-small" data-client-action="edit">编辑</button>
            <button type="button" class="button button-small button-danger" data-client-action="remove"
              ${active ? 'disabled title="退出该组网后可删除配置"' : ""}>删除</button>`}
        </div>
      </article>`;
    }).join(""));
  }

  list.onclick = (event) => {
    const button = event.target.closest("[data-client-action]");
    if (!button) return;
    const id = button.closest("[data-easytier-client-profile]").dataset.easytierClientProfile;
    const action = button.dataset.clientAction;
    if (action === "join") return navigate("join", id);
    if (action === "edit") return navigate("join", id, "edit");
    const { name } = profiles.find((profile) => profile.id === id);
    if (!window.confirm(`删除「${name}」的连接配置？`)) return;
    return ctx.run(async () => {
      list.inert = true;
      try {
        profiles = (await ctx.act("easytier_client_profile_remove", { id })).profiles;
        if (ctx.live()) {
          showError(error);
          render();
          ctx.toast("连接配置已删除。");
        }
      } catch (exception) {
        if (ctx.live()) showError(error, exception.message);
      } finally {
        list.inert = false;
      }
    });
  };

  const [result, status] = await Promise.all([ctx.act("easytier_client_profiles"), ctx.act("easytier_public_status")]);
  if (!ctx.live()) return;
  profiles = result.profiles;
  state = status;
  render();
}

async function bindProfileForm(ctx, workspace, id, navigate) {
  const saved = id ? (await ctx.act("easytier_client_profile_get", { id })).profile : {};
  if (!ctx.live()) return;
  const drafts = ctx.state.easytierClientDrafts ??= {};
  const key = id || "new";
  const values = drafts[key] || saved;
  renderMarkup(workspace, `
    <p id="easytier-client-error" class="error-callout" role="alert" hidden></p>
    <form id="easytier-client-form" class="form-grid" autocomplete="off">
      ${id ? "" : `<details class="full advanced">
        <summary>粘贴入网信息</summary>
        <label>入网信息<textarea id="easytier-client-invite" rows="3" spellcheck="false"></textarea></label>
        <button class="button button-small" id="easytier-client-import" type="button">填入组网参数</button>
      </details>`}
      <label>配置名称<input name="name" maxlength="100" required></label>
      <label>IPv4 子网<input name="ipv4_subnet" placeholder="10.77.0.0/24" spellcheck="false" required></label>
      <label>认证方式<select name="auth_mode">${options(authModes, values.auth_mode || "shared_password")}</select></label>
      <div>
        <label>入网认证文件<input type="file" id="easytier-client-auth-file" accept=".toml" aria-describedby="easytier-client-auth"></label>
        <span id="easytier-client-auth" class="panel-meta"></span>
        <div class="action-row" id="easytier-client-auth-selection" hidden>
          <button class="text-link" id="easytier-client-auth-clear" type="button">清除已选文件</button>
        </div>
      </div>
      <label class="full">组网入口（每行一个）<textarea name="bootstrap" rows="3" placeholder="tcp://bootstrap.example:11010" spellcheck="false" required></textarea></label>
      <details class="full advanced" ${(values.virtual_ip || values.peer_file) ? "open" : ""}>
        <summary>高级设置</summary>
        <div class="form-grid easytier-connection-advanced">
          <label>本机认证文件路径（可选）<input name="credentials" spellcheck="false"></label>
          <label>固定虚拟 IPv4（可选）<input name="virtual_ip" placeholder="10.77.0.5/24" spellcheck="false"></label>
          <label>做种节点文件（可选）<input name="peer_file" spellcheck="false"></label>
        </div>
      </details>
      <div class="full action-row">
        <button type="submit" class="button button-primary">${id ? "保存配置" : "创建连接配置"}</button>
        <button type="button" class="button" id="easytier-client-cancel">取消</button>
      </div>
    </form>`);
  const form = $("#easytier-client-form", workspace);
  const error = $("#easytier-client-error", workspace);
  const authHint = $("#easytier-client-auth", workspace);
  const authFile = $("#easytier-client-auth-file", form);
  const selection = $("#easytier-client-auth-selection", form);
  const authPath = form.elements.credentials;
  for (const field of form.querySelectorAll("[name]:not(select)")) {
    const value = values[field.name];
    field.value = Array.isArray(value) ? value.join("\n") : value ?? "";
  }
  function showAuthHint() {
    const credential = form.elements.auth_mode.value === "credential";
    authHint.textContent = authPath.value.trim() && !authFile.files.length
      ? "使用现有认证。可选择新的 TOML 文件替换。"
      : credential ? "选择收到的独立凭据 TOML 文件。" : "选择收到的共享认证 TOML 文件。";
  }
  function syncAuthFile() {
    const file = authFile.files[0];
    authPath.disabled = Boolean(file);
    authFile.required = !authPath.value.trim();
    selection.hidden = !file;
    authFile.setCustomValidity(file && (!/\.toml$/i.test(file.name) || file.size < 1 || file.size > AUTH_FILE_LIMIT)
      ? "请选择不超过 64 KiB 且有内容的 TOML 认证文件。" : "");
    showAuthHint();
  }
  function readValues() {
    const result = Object.fromEntries([...new FormData(form)].map(([name, value]) => [name, value.trim()]));
    result.bootstrap = result.bootstrap.split(/\r?\n/).map((line) => line.trim()).filter(Boolean);
    result.credentials = authPath.value.trim();
    return result;
  }
  form.oninput = () => {
    drafts[key] = readValues();
    syncAuthFile();
  };
  $("#easytier-client-auth-clear", form).onclick = () => {
    authFile.value = "";
    syncAuthFile();
    authFile.focus();
  };
  if (!id) {
    $("#easytier-client-import", form).onclick = () => {
      const input = $("#easytier-client-invite", form);
      try {
        const { name, ipv4_subnet, auth_mode, bootstrap } = JSON.parse(input.value);
        if (typeof name !== "string" || !name.trim() || typeof ipv4_subnet !== "string" || !ipv4_subnet.trim()
          || !authModes.some(([mode]) => mode === auth_mode) || !Array.isArray(bootstrap)
          || !bootstrap.length || bootstrap.some((entry) => typeof entry !== "string")) throw Error();
        form.elements.name.value = name;
        form.elements.ipv4_subnet.value = ipv4_subnet;
        form.elements.auth_mode.value = auth_mode;
        form.elements.bootstrap.value = bootstrap.join("\n");
        input.value = "";
        form.oninput();
        showError(error);
        authFile.focus();
        ctx.toast("已填入组网参数。请选择收到的认证文件。");
      } catch {
        showError(error, "入网信息格式有误，请复制组建者提供的完整内容。");
      }
    };
  }
  $("#easytier-client-cancel", form).onclick = () => {
    delete drafts[key];
    navigate("join", null, "profiles");
  };
  form.onsubmit = (event) => {
    event.preventDefault();
    if (form.inert) return;
    const args = readValues();
    const file = authFile.files[0];
    if (!args.virtual_ip) delete args.virtual_ip;
    if (!args.peer_file) delete args.peer_file;
    if (id) args.id = id;
    return ctx.run(async () => {
      form.inert = true;
      try {
        if (file) {
          try {
            args.auth_toml = new TextDecoder("utf-8", { fatal: true }).decode(await file.arrayBuffer());
          } catch {
            throw Error("无法读取认证文件，请选择有效的 UTF-8 TOML 文件。");
          }
          delete args.credentials;
        }
        if (!ctx.live()) return;
        const { profile } = await ctx.act("easytier_client_profile_save", args);
        delete drafts[key];
        if (ctx.live()) {
          ctx.toast("连接配置已保存。");
          if (id) navigate("join", null, "profiles");
          else navigate("join", profile.id);
        }
      } catch (exception) {
        if (ctx.live()) showError(error, exception.message);
      } finally {
        delete args.auth_toml;
        form.inert = false;
      }
    });
  };
  syncAuthFile();
}

export function bindEasyTierConnection(ctx, workspace, navigate, canIsolate) {
  const view = ctx.routeParams.get("connection");
  const id = ctx.routeParams.get("network");
  if (view === "profiles") return bindProfiles(ctx, workspace, navigate);
  if (view === "edit" && id !== PUBLIC) return bindProfileForm(ctx, workspace, id, navigate);
  return bindJoin(ctx, workspace, navigate, canIsolate);
}
