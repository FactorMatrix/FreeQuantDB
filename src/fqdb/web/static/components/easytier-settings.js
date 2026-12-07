import { $, $$, num } from "../ui.js";

const roles = [
  ["host", "开启组网"],
  ["join", "加入组网"],
];

export async function bindEasyTierSettings(ctx, panel) {
  const requested = ctx.routeParams.get("mode") ?? ctx.state.easytierRole;
  const role = requested === "join" ? "join" : "host";
  const joining = role === "join";
  const drafts = ctx.state.easytierDrafts ??= {};
  ctx.state.easytierRole = role;
  $(".panel-body", panel).innerHTML = `
      <div class="tabs easytier-modes" role="group" aria-label="EasyTier 组网方式">
        ${roles.map(([key, label]) => `
          <button class="tab${role === key ? " active" : ""}" type="button" data-easytier-role="${key}"
            aria-pressed="${role === key}">${label}</button>`).join("")}
      </div>
      <p id="easytier-notice" class="panel-note" hidden></p>
      <p class="panel-note">${joining ? "使用做种端提供的入网凭据和节点文件。" : "为本机已有数据做种，启动后会生成节点文件供下载端使用。"}</p>
      <form id="easytier-form" class="form-grid" autocomplete="off">
        <label>虚拟 IPv4 地址与前缀<input name="virtual_ip" placeholder="10.77.0.${joining ? 2 : 1}/24" required></label>
        <label>独立实例目录<input name="instance_dir" placeholder="/path/to/${joining ? "download" : "seed"}-instance" required></label>
        <div class="full">
          <label>手填组网入口（每行一个）<textarea name="bootstrap" rows="4" placeholder="tcp://bootstrap.example:11010" spellcheck="false" required></textarea></label>
          <div class="action-row">
            <label class="check"><input id="easytier-public-bootstrap" name="public_bootstrap" type="checkbox">使用公共备用节点</label>
            <button class="text-link" id="easytier-refresh-public" type="button">刷新公共节点</button>
          </div>
          <p id="easytier-public-status" class="panel-note" role="status"></p>
          <p id="easytier-public-error" class="error-callout" role="alert" hidden></p>
        </div>
        <label>入网凭据文件路径（权限 0600）<input name="credentials" placeholder="/path/to/auth.toml" required></label>
        ${joining ? '<label>对端节点文件<input name="peer_file" placeholder="/path/to/seed-node.json" required></label>' : ""}
        <label>本地磁力目录快照（可选）<input name="catalog" placeholder="/path/to/catalog"></label>
        ${joining ? `
          <label>下载包的目录内相对路径（可选）<input name="package" placeholder="market/asset/data_type/frequency/YYYY/YYYY.parquet.json"></label>
        ` : ""}
        <div class="full action-row"><button id="easytier-save" class="button button-primary">保存配置</button></div>
      </form>
      <p class="panel-note">配置文件 <code id="easytier-path"></code>。相对路径以此文件所在目录为起点。</p>
      <div id="easytier-launch" hidden>
        <p class="panel-note">在网关主机的终端运行以下命令。配置在实例下次启动时生效。</p>
        <label>启动命令<textarea id="easytier-command" rows="2" readonly spellcheck="false"></textarea></label>
        <button class="button" id="easytier-copy" type="button">复制启动命令</button>
      </div>`;
  const form = $("#easytier-form", panel);
  const usePublic = form.elements.public_bootstrap;
  const refreshPublic = $("#easytier-refresh-public", panel);
  const publicStatus = $("#easytier-public-status", panel);
  const publicError = $("#easytier-public-error", panel);
  const save = $("#easytier-save", panel);
  let publicConfig = null;
  let supported = false;
  let operation = null;

  $$("[data-easytier-role]", panel).forEach((button) => {
    button.onclick = () => {
      const mode = button.dataset.easytierRole;
      if (mode !== role) ctx.navigate("settings", { tab: "easytier", mode });
    };
  });

  function syncControls() {
    form.elements.bootstrap.required = !usePublic.checked;
    save.disabled = !supported || Boolean(operation);
    refreshPublic.disabled = !supported || Boolean(operation);
  }

  function showPublicConfig() {
    if (!publicConfig) {
      publicStatus.textContent = "暂无公共节点缓存";
      return;
    }
    const name = publicConfig.network_name ? ` · 公共网名：${publicConfig.network_name}` : "";
    publicStatus.textContent = `当前公共节点：${num(publicConfig.bootstrap.length)} 个${name}`;
  }

  function showProfile(result) {
    const draft = drafts[role];
    const values = draft ?? result.profile ?? {};
    supported = result.supported;
    publicConfig = result.public_config ?? null;
    for (const field of form.querySelectorAll("[name]")) {
      const value = values[field.name];
      if (field === usePublic) field.checked = value === true;
      else field.value = Array.isArray(value) ? value.join("\n") : value ?? "";
      field.disabled = !supported;
    }
    showPublicConfig();
    syncControls();
    $("#easytier-path", panel).textContent = result.path;
    $("#easytier-command", panel).value = result.command || "";
    $("#easytier-launch", panel).hidden = !result.supported || !result.command || !!draft;
    $("#easytier-state", panel).textContent = draft ? "有未保存的更改" : result.profile ? "配置已保存" : "尚未配置";
    const notice = $("#easytier-notice", panel);
    notice.textContent = result.error || (result.supported ? "" : "EasyTier 独立实例需要 Linux 网关主机。");
    notice.hidden = !notice.textContent;
  }

  form.oninput = () => {
    drafts[role] = {
      ...Object.fromEntries(new FormData(form)),
      public_bootstrap: usePublic.checked,
    };
    $("#easytier-state", panel).textContent = "有未保存的更改";
    $("#easytier-launch", panel).hidden = true;
    syncControls();
  };
  refreshPublic.onclick = () => ctx.run(async () => {
    if (operation) return;
    operation = "refresh";
    syncControls();
    publicError.hidden = true;
    publicStatus.textContent = "正在刷新公共节点…";
    let refreshed = false;
    try {
      const result = await ctx.act("easytier_public_refresh", {});
      if (!ctx.live()) return;
      publicConfig = result.public_config;
      refreshed = true;
      if (usePublic.checked && !drafts[role]) {
        const profile = await ctx.act("easytier_profile_get", { role });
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
  });
  form.onsubmit = (event) => {
    event.preventDefault();
    if (operation) return;
    const profile = {};
    for (const [name, value] of new FormData(form)) {
      if (name === "bootstrap") profile[name] = value.split(/\r?\n/).map((s) => s.trim()).filter(Boolean);
      else if (name !== "public_bootstrap" && value.trim()) profile[name] = value.trim();
    }
    if (usePublic.checked) profile.public_bootstrap = true;
    const draft = drafts[role];
    ctx.run(async () => {
      operation = "save";
      syncControls();
      form.inert = true;
      try {
        const result = await ctx.act("easytier_profile_save", { role, profile });
        if (drafts[role] === draft) delete drafts[role];
        if (!ctx.live()) return;
        showProfile(result);
        ctx.toast("EasyTier 配置已保存。");
      } finally {
        operation = null;
        form.inert = false;
        if (ctx.live()) syncControls();
      }
    });
  };
  $("#easytier-copy", panel).onclick = async () => {
    const command = $("#easytier-command", panel);
    command.focus();
    command.select();
    try {
      if (navigator.clipboard) await navigator.clipboard.writeText(command.value);
      else if (!document.execCommand("copy")) throw Error();
      ctx.toast("启动命令已复制。");
    } catch {
      ctx.toast("命令已选中，可用系统快捷键复制。");
    }
  };

  const result = await ctx.act("easytier_profile_get", { role });
  if (ctx.live()) showProfile(result);
}
