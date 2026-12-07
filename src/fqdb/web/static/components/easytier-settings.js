import { $, $$ } from "../ui.js";

const publicEntrypoints = [
  "tcp://225284.xyz:11010",
  "tcp://easytier.weiai.org.cn:11010",
  "tcp://et-cn-02.kivotos.online:11010",
  "tcp://et.sumnight.top:11010",
  "tcp://183.230.36.171:11010",
  "wss://eo.w0m.top",
  "wss://et.chinokou.cn",
];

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
          <label>组网入口（每行一个）<textarea name="bootstrap" rows="4" placeholder="tcp://bootstrap.example:11010" spellcheck="false" required></textarea></label>
          <button class="text-link" id="easytier-add-backups" type="button">添加公共备用入口</button>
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

  $$("[data-easytier-role]", panel).forEach((button) => {
    button.onclick = () => {
      const mode = button.dataset.easytierRole;
      if (mode !== role) ctx.navigate("settings", { tab: "easytier", mode });
    };
  });

  function showProfile(result) {
    const draft = drafts[role];
    const values = draft ?? result.profile ?? {};
    for (const field of form.querySelectorAll("[name]")) {
      const value = values[field.name];
      field.value = Array.isArray(value) ? value.join("\n") : value ?? "";
      field.disabled = !result.supported;
    }
    $("#easytier-save", panel).disabled = !result.supported;
    $("#easytier-add-backups", panel).disabled = !result.supported;
    $("#easytier-path", panel).textContent = result.path;
    $("#easytier-command", panel).value = result.command || "";
    $("#easytier-launch", panel).hidden = !result.supported || !result.command || !!draft;
    $("#easytier-state", panel).textContent = draft ? "有未保存的更改" : result.profile ? "配置已保存" : "尚未配置";
    const notice = $("#easytier-notice", panel);
    notice.textContent = result.error || (result.supported ? "" : "EasyTier 独立实例需要 Linux 网关主机。");
    notice.hidden = !notice.textContent;
  }

  form.oninput = () => {
    drafts[role] = Object.fromEntries(new FormData(form));
    $("#easytier-state", panel).textContent = "有未保存的更改";
    $("#easytier-launch", panel).hidden = true;
  };
  $("#easytier-add-backups", panel).onclick = () => {
    const input = form.elements.bootstrap;
    const existing = new Set(input.value.split(/\r?\n/).map((line) =>
      line.trim().toLowerCase().replace(/^(wss:\/\/[a-z0-9.-]+):0*443$/, "$1")
    ));
    const missing = publicEntrypoints.filter((uri) => !existing.has(uri));
    if (!missing.length) return ctx.toast("备用入口已全部添加。");
    input.value = [input.value.trimEnd(), ...missing].filter(Boolean).join("\n");
    input.dispatchEvent(new Event("input", { bubbles: true }));
  };
  form.onsubmit = (event) => {
    event.preventDefault();
    const profile = {};
    for (const [name, value] of new FormData(form)) {
      if (name === "bootstrap") profile[name] = value.split(/\r?\n/).map((s) => s.trim()).filter(Boolean);
      else if (value.trim()) profile[name] = value.trim();
    }
    const draft = drafts[role];
    ctx.run(async () => {
      form.inert = true;
      try {
        const result = await ctx.act("easytier_profile_save", { role, profile });
        if (drafts[role] === draft) delete drafts[role];
        if (!ctx.live()) return;
        showProfile(result);
        ctx.toast("EasyTier 配置已保存。");
      } finally {
        form.inert = false;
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
