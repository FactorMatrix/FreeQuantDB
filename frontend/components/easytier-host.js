import { renderContent, renderMarkup } from "../vue-workbench.js";
import { $, esc, num, shortTime, table } from "../ui.js";

const states = {
  stopped: "已停止",
  starting: "正在启动",
  online: "做种中",
  stopping: "正在停止",
  error: "运行异常",
};

export function showHostState(element, host) {
  element.textContent = host?.state === "online" && !host.port ? "组网在线" : states[host?.state] || "状态未确认";
  element.classList.toggle("easytier-seed-online", host?.state === "online");
}

function downloadFile(name, contents, type) {
  const url = URL.createObjectURL(new Blob([contents], { type }));
  const link = document.createElement("a");
  link.href = url;
  link.download = name;
  link.click();
  setTimeout(() => URL.revokeObjectURL(url), 1000);
}

function downloadAuth(auth, field, name) {
  downloadFile(name, `network_name = ${JSON.stringify(auth.network_name)}\n${field} = ${JSON.stringify(auth[field])}\n`, "text/plain");
}

function bindHostInvitation(ctx, root, id, authMode) {
  const shared = authMode !== "credential";
  renderMarkup(root, `
    <div class="action-row">
      <button class="button button-small" type="button" id="easytier-host-invite">复制入网信息</button>
      ${shared ? '<button class="button button-small" type="button" id="easytier-host-shared-auth">下载共享认证文件</button>' : ""}
    </div>
    ${shared ? "" : `
      <details class="advanced" id="easytier-host-credentials" hidden>
        <summary>独立入网凭据</summary>
        <form id="easytier-host-issue-form" class="form-row easytier-connection-advanced">
          <label>有效期<select name="ttl">
            <option value="3600">1 小时</option><option value="86400" selected>1 天</option><option value="604800">7 天</option>
          </select></label>
          <label class="check"><input type="checkbox" name="reusable">允许重复使用</label>
          <button type="submit" class="button button-primary">签发并下载</button>
        </form>
        <div id="easytier-host-credential-list" class="easytier-connection-advanced"></div>
      </details>`}`);
  $("#easytier-host-invite", root).onclick = (event) => ctx.run(async () => {
    const button = event.currentTarget;
    button.disabled = true;
    try {
      const invitation = await ctx.act("easytier_host_invite", { id });
      if (!ctx.live()) return;
      const { name, network_name, bootstrap, ipv4_subnet, node, auth_mode } = invitation;
      const contents = JSON.stringify({ name, network_name, bootstrap, ipv4_subnet, node, auth_mode }, null, 2);
      try {
        await navigator.clipboard.writeText(contents);
        ctx.toast("入网信息已复制。");
      } catch {
        downloadFile("fqdb-network.json", contents, "application/json");
        ctx.toast("入网信息已下载。");
      }
    } finally {
      if (ctx.live()) button.disabled = false;
    }
  });
  if (shared) {
    $("#easytier-host-shared-auth", root).onclick = (event) => ctx.run(async () => {
      const button = event.currentTarget;
      button.disabled = true;
      try {
        const { auth } = await ctx.act("easytier_host_shared_auth", { id });
        if (ctx.live()) downloadAuth(auth, "network_secret", "fqdb-shared-auth.toml");
      } finally {
        if (ctx.live()) button.disabled = false;
      }
    });
    return null;
  }

  const section = $("#easytier-host-credentials", root);
  const form = $("#easytier-host-issue-form", root);
  const list = $("#easytier-host-credential-list", root);
  let busy = false;
  async function loadCredentials() {
    const { credentials } = await ctx.act("easytier_host_credential_list", { id });
    if (!ctx.live() || section.hidden) return;
    renderMarkup(list, table([
      { title: "凭据编号", key: "id" },
      { title: "到期时间", render: (credential) => esc(credential.expires_at ? shortTime(credential.expires_at) : "—") },
      { title: "重复使用", render: (credential) => credential.reusable == null ? "—" : credential.reusable ? "允许" : "单次" },
      { title: "操作", render: (credential) => `<button type="button" class="button button-small button-danger"
        data-easytier-revoke="${esc(credential.id)}">撤销</button>` },
    ], credentials, "暂无已签发的凭据"));
  }

  function apply(operation) {
    return ctx.run(async () => {
      if (busy || section.hidden) return;
      busy = section.inert = true;
      try {
        await operation();
        if (ctx.live() && !section.hidden) await loadCredentials();
      } finally {
        busy = section.inert = false;
      }
    });
  }
  section.ontoggle = () => {
    if (section.open && !section.hidden) return apply(() => {});
  };
  form.onsubmit = (event) => {
    event.preventDefault();
    const ttl = Number(form.elements.ttl.value);
    const reusable = form.elements.reusable.checked;
    return apply(async () => {
      const { auth } = await ctx.act("easytier_host_credential_issue", { id, ttl, reusable });
      if (ctx.live()) downloadAuth(auth, "credential", "fqdb-member-auth.toml");
    });
  };
  list.onclick = (event) => {
    const button = event.target.closest("[data-easytier-revoke]");
    if (!button || !window.confirm("撤销此入网凭据？")) return;
    return apply(() => ctx.act("easytier_host_credential_revoke", { id, credential_id: button.dataset.easytierRevoke }));
  };
  return (host) => {
    const hide = host?.state !== "online";
    if (section.hidden === hide) return;
    section.hidden = hide;
    if (hide) renderContent(list);
    else if (section.open) apply(() => {});
  };
}

export async function bindEasyTierHost(ctx, root, id, authMode, onState) {
  renderMarkup(root, `
    <div class="easytier-seed-row">
      <dl class="easytier-seed-facts">
        <div><dt>做种状态</dt><dd id="easytier-host-state" role="status">读取中…</dd></div>
        <div><dt>虚拟 IPv4</dt><dd><code id="easytier-host-ip">—</code></dd></div>
        <div><dt>虚拟 BT 地址</dt><dd><code id="easytier-host-address">—</code></dd></div>
        <div><dt>组网邻居</dt><dd id="easytier-host-peers">—</dd></div>
      </dl>
      <button type="button" class="button button-primary" id="easytier-host-toggle" disabled>启动做种</button>
    </div>
    <p id="easytier-host-error" class="callout error-callout easytier-seed-error" role="alert" hidden></p>
    <div id="easytier-host-sharing" class="easytier-connection-advanced"></div>`);
  const status = $("#easytier-host-state", root);
  const virtualIp = $("#easytier-host-ip", root);
  const address = $("#easytier-host-address", root);
  const peers = $("#easytier-host-peers", root);
  const button = $("#easytier-host-toggle", root);
  const error = $("#easytier-host-error", root);
  const updateInvitation = bindHostInvitation(ctx, $("#easytier-host-sharing", root), id, authMode);
  let state;
  let pending = false;
  let revision = 0;

  function showError(message) {
    error.textContent = message || "";
    error.hidden = !message;
  }

  function active() {
    return state?.state === "online" || state?.state === "starting";
  }

  function syncControls() {
    const running = active();
    button.textContent = pending ? "正在处理…" : running ? "停止做种" : state?.state === "error" ? "重试启动" : "启动做种";
    button.classList.toggle("button-primary", !running);
    button.disabled = !state || pending || state.state === "stopping";
  }

  function update(host) {
    state = host;
    showHostState(status, host);
    const ip = host?.virtual_ip;
    virtualIp.textContent = ip || "—";
    address.textContent = ip && host.port ? `${ip.includes(":") ? `[${ip}]` : ip}:${host.port}` : "—";
    peers.textContent = host?.connected_peers == null ? "—" : num(host.connected_peers);
    showError(host?.error);
    syncControls();
    updateInvitation?.(host);
    onState(host);
  }

  async function refresh() {
    const current = revision;
    try {
      const { host } = await ctx.act("easytier_host_status", { id });
      if (ctx.live() && current === revision) update(host);
    } catch (exception) {
      if (ctx.live() && current === revision) {
        update(null);
        showError(exception.message);
      }
    }
  }

  button.onclick = () => ctx.run(async () => {
    if (pending || !state) return;
    const action = active() ? "easytier_host_stop" : "easytier_host_start";
    pending = true;
    ++revision;
    syncControls();
    showError();
    try {
      const { host } = await ctx.act(action, { id });
      if (ctx.live()) update(host);
    } catch (exception) {
      if (ctx.live()) showError(exception.message);
    } finally {
      pending = false;
      if (ctx.live()) syncControls();
    }
  });
  await refresh();
  if (ctx.live()) ctx.poll = refresh;
}
