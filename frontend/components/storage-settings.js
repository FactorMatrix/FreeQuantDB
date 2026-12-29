import { renderContent, renderMarkup } from "../vue-workbench.js";
import { $, esc, table } from "../ui.js";

const pathLabels = {
  data: "行情数据", catalog: "磁力目录", state: "运行状态",
  staging: "临时文件", imports: "导入工作区", logs: "日志",
};

export function bindStorageSettings(ctx, panel) {
  renderMarkup($(".panel-body", panel), `
    <form id="storage-form" class="form-grid">
      <div class="storage-root full">
        <dl class="fact">
          <dt id="storage-path-label">当前数据根目录</dt>
          <dd>
            <code id="storage-current"></code>
            <input name="path" required spellcheck="false" autocomplete="off"
              aria-labelledby="storage-path-label" aria-describedby="storage-hint" hidden disabled>
          </dd>
        </dl>
        <button class="button" type="button" id="storage-edit" hidden>编辑</button>
      </div>
      <p class="panel-note full" id="storage-hint" hidden></p>
      <div class="action-row full">
        <button class="button" type="button" id="storage-choose" hidden>选择文件夹</button>
        <button class="button button-primary" type="submit" id="storage-save" hidden>保存数据目录</button>
        <button class="button" type="button" id="storage-cancel" hidden>取消</button>
        <button class="button" type="button" id="storage-open">打开行情文件夹</button>
        <button class="button" type="button" id="layout-preview">刷新目录信息</button>
      </div>
      <div class="full" id="layout-result"></div>
    </form>
    <div id="smb-detect-banner" class="callout" role="status" hidden></div>
    <section class="execution-settings" id="execution-settings" aria-labelledby="execution-heading">
      <div class="execution-header">
        <h3 id="execution-heading">数据侧执行（SMB / SSH 加速）</h3>
        <span class="panel-meta" id="execution-location-meta"></span>
      </div>
      <p class="panel-note">针对 SMB / CIFS 远程挂载目录，可将整批目录扫描、SHA-256、BT 分片校验、磁力生成等任务下发到数据服务器本地执行；默认保持本地执行。远程执行失败时将明确报错，不会静默回退到 SMB 全量读取。</p>
      <form id="execution-form" class="form-grid">
        <label>执行模式
          <select name="execution_mode">
            <option value="local">本地执行（默认）</option>
            <option value="ssh">SSH 数据侧执行</option>
          </select>
        </label>
        <label>硬盘并发限制（1–8）
          <input name="io_concurrency" type="number" min="1" max="8" value="1">
        </label>
        <div class="full form-grid" id="execution-ssh-fields" hidden>
          <label>SSH 主机<input name="ssh_host" placeholder="例如 100.109.63.80" spellcheck="false" autocomplete="off"></label>
          <label>SSH 端口<input name="ssh_port" type="number" min="1" max="65535" value="22"></label>
          <label>SSH 用户名<input name="ssh_user" placeholder="例如 quant" spellcheck="false" autocomplete="off"></label>
          <label>SSH 私钥路径（可选）<input name="ssh_key_path" placeholder="留空则使用 SSH Agent 或默认密钥" spellcheck="false" autocomplete="off"></label>
          <label class="full check"><input name="ssh_use_agent" type="checkbox" checked>允许使用 SSH Agent</label>
          <label class="full">远程数据根目录（数据服务器本地真实路径）<input name="remote_root" placeholder="例如 /home/quant/colorful-data/FreeQuantDB-production" spellcheck="false" autocomplete="off"></label>
          <label>远程 Worker JAR 路径<input name="worker_path" placeholder="例如 /home/quant/.local/opt/fqdb/fqdb-core.jar" spellcheck="false" autocomplete="off"></label>
          <label>远程 Java 路径（可选）<input name="worker_java_path" placeholder="留空则使用 PATH 中的 java" spellcheck="false" autocomplete="off"></label>
        </div>
        <div class="action-row full">
          <button class="button button-primary" type="submit" id="execution-save">保存执行配置</button>
          <button class="button" type="button" id="execution-test">测试连接与路径</button>
          <button class="button" type="button" id="execution-install">安装 / 更新远程 Worker</button>
        </div>
      </form>
      <div id="execution-result" class="execution-result" role="status" hidden></div>
    </section>
    <dialog class="drawer" id="storage-browser" aria-labelledby="storage-browser-title">
      <div class="drawer-top"><h2 id="storage-browser-title"></h2><button class="button" type="button" id="storage-close">关闭</button></div>
      <div class="panel-body">
        <dl class="fact"><dt>当前文件夹</dt><dd><code id="storage-folder"></code></dd></dl>
        <div class="action-row">
          <button class="button" type="button" id="storage-parent">上一级</button>
          <button class="button button-primary" type="button" id="storage-use">使用这个文件夹</button>
        </div>
        <p class="panel-note" id="storage-list-status" role="status"></p><div id="storage-list"></div>
      </div>
    </dialog>`);
  const form = $("#storage-form", panel);
  const input = form.elements.path;
  const current = $("#storage-current", panel);
  const editButton = $("#storage-edit", panel);
  const save = $("#storage-save", panel);
  const cancel = $("#storage-cancel", panel);
  const hint = $("#storage-hint", panel);
  const dialog = $("#storage-browser", panel);
  const list = $("#storage-list", panel);
  const status = $("#storage-list-status", panel);
  const parent = $("#storage-parent", panel);
  const use = $("#storage-use", panel);
  const choose = $("#storage-choose", panel);
  const open = $("#storage-open", panel);
  let info, folder, choosing;
  let folderRequest = 0;

  input.oninput = () => {
    ctx.state.storageDraft = { root: info.data_dir, path: input.value };
  };
  function edit(value) {
    input.value = value;
    input.oninput();
  }

  function updateControls() {
    const editable = Boolean(info?.storage_can_switch);
    const editing = editable && ctx.state.storageDraft?.root === info.data_dir;
    const waiting = Boolean(ctx.state.storagePending);
    current.hidden = editing;
    editButton.hidden = !editable || editing;
    editButton.disabled = waiting;
    hint.hidden = !info || (editable && !editing);
    open.disabled = !editable || waiting;
    for (const control of [input, choose, save, cancel]) {
      control.hidden = !editing;
      control.disabled = !editing || waiting;
    }
  }

  async function inspectFolder(path) {
    const request = ++folderRequest;
    parent.disabled = true;
    use.disabled = true;
    list.inert = true;
    status.textContent = "正在读取文件夹…";
    try {
      const result = await ctx.act("storage_list", { path });
      if (!dialog.open || request !== folderRequest) return;
      folder = result;
      $("#storage-folder", panel).textContent = folder.path;
      const files = choosing ? [] : (folder.files ?? []);
      const rows = [
        ...folder.directories.map((name) => ({ name, directory: true })),
        ...files.map((name) => ({ name, directory: false })),
      ];
      renderMarkup(list, rows.length ? table([{
        title: "名称", render: (row) => row.directory
          ? `<button type="button" class="text-link" data-folder="${esc(row.name)}">${esc(row.name)}</button>`
          : esc(row.name),
      }], rows) : "");
      status.textContent = rows.length ? "" : (choosing ? "没有子文件夹，可选择当前文件夹。" : "没有可显示的文件或文件夹。");
    } catch (error) {
      if (dialog.open && request === folderRequest) status.textContent = error.message;
    } finally {
      if (request === folderRequest) {
        list.inert = false;
        parent.disabled = !folder?.parent;
        use.disabled = !folder;
      }
    }
  }

  function browse(select) {
    choosing = select;
    folder = null;
    use.hidden = !select;
    const path = select ? info.data_dir : info.paths.data.path;
    $("#storage-folder", panel).textContent = path;
    $("#storage-browser-title", panel).textContent = select ? "选择数据文件夹" : "行情文件夹";
    renderContent(list);
    dialog.showModal();
    return inspectFolder(path);
  }
  $("#storage-close", panel).onclick = () => dialog.close();
  use.onclick = () => { edit(folder.path); dialog.close(); input.focus(); };
  parent.onclick = () => inspectFolder(folder.parent);
  list.onclick = (event) => {
    const button = event.target.closest("[data-folder]");
    if (!button) return;
    const prefix = folder.path.endsWith(folder.separator) ? folder.path : folder.path + folder.separator;
    inspectFolder(prefix + button.dataset.folder);
  };

  async function perform(action) {
    if (ctx.state.storagePending || !info) return;
    const pending = ctx.run(action);
    ctx.state.storagePending = pending;
    updateControls();
    try { await pending; } finally {
      delete ctx.state.storagePending;
      updateControls();
    }
  }
  async function openFolder(select) {
    if (!(select ? info.desktop_choose : info.desktop_open)) return browse(select);
    let result;
    try {
      result = await ctx.act(select ? "storage_choose" : "storage_open", {});
    } catch (error) {
      if (!ctx.live() || panel.hidden) return;
      ctx.toast(error.message);
      return browse(select);
    }
    if (select && result.path !== null) edit(result.path);
  }
  editButton.onclick = () => {
    edit(info.data_dir);
    updateControls();
    input.focus();
  };
  cancel.onclick = () => {
    delete ctx.state.storageDraft;
    updateControls();
    editButton.focus();
  };
  choose.onclick = () => perform(() => openFolder(true));
  open.onclick = () => perform(() => openFolder(false));
  form.onsubmit = async (event) => {
    event.preventDefault();
    if (input.disabled) return;
    await perform(async () => {
      const result = await ctx.act("storage_switch", { path: input.value });
      delete ctx.state.storageDraft;
      if (!result.url) {
        input.value = result.data_dir;
        ctx.toast("数据目录已保存。");
        return;
      }
      const destination = new URL(result.url, location.href);
      destination.hostname = location.hostname;
      destination.hash = "/settings?tab=storage";
      location.assign(destination.href);
    });
    if (ctx.live() && !editButton.hidden) editButton.focus();
  };

  const execForm = $("#execution-form", panel);
  const execFields = $("#execution-ssh-fields", panel);
  const execLocation = $("#execution-location-meta", panel);
  const execResult = $("#execution-result", panel);
  const execTestBtn = $("#execution-test", panel);
  const execInstallBtn = $("#execution-install", panel);
  const smbBanner = $("#smb-detect-banner", panel);

  function syncExecFields() {
    const isSsh = execForm.elements.execution_mode.value === "ssh";
    execFields.hidden = !isSsh;
    execTestBtn.hidden = !isSsh;
    execInstallBtn.hidden = !isSsh;
  }

  function readExecPayload() {
    const el = execForm.elements;
    return {
      execution_mode: el.execution_mode.value,
      ssh_host: el.ssh_host.value.trim(),
      ssh_port: Number(el.ssh_port.value || 22),
      ssh_user: el.ssh_user.value.trim(),
      ssh_key_path: el.ssh_key_path.value.trim(),
      ssh_use_agent: Boolean(el.ssh_use_agent.checked),
      remote_root: el.remote_root.value.trim(),
      worker_path: el.worker_path.value.trim(),
      worker_java_path: el.worker_java_path.value.trim(),
      io_concurrency: Number(el.io_concurrency.value || 1),
    };
  }

  function showExecStatus(markup, isError = false) {
    execResult.hidden = false;
    execResult.className = isError ? "callout error-callout execution-result" : "callout execution-result";
    renderMarkup(execResult, markup);
  }

  execForm.elements.execution_mode.onchange = syncExecFields;
  execForm.onsubmit = (event) => {
    event.preventDefault();
    ctx.run(async () => {
      const payload = readExecPayload();
      await ctx.act("settings", payload);
      execLocation.textContent = payload.execution_mode === "ssh"
        ? `当前：ssh:${payload.ssh_user ? payload.ssh_user + "@" : ""}${payload.ssh_host}`
        : "当前：本地执行";
      ctx.toast("执行配置已保存。");
      await load();
    });
  };
  execTestBtn.onclick = () => {
    execTestBtn.disabled = true;
    ctx.run(async () => {
      try {
        showExecStatus("正在测试 SSH 连接、远程路径、数据根身份与 Worker 版本…");
        const r = await ctx.act("execution_test", readExecPayload());
        const items = [
          ["SSH 连接", r.ssh_ok ? "正常" : "失败"],
          ["平台架构", `本地 ${esc(r.local_platform || "—")} / 远程 ${esc(r.remote_platform || r.remote_os || "—")}${r.arch_compatible === false ? "（跨架构，需部署匹配 Worker JAR）" : ""}`],
          ["远程路径", r.remote_root_exists ? `存在（${esc(r.remote_root)}）` : "不存在"],
          ["数据根身份", r.root_id_matches ? "一致" : `不一致（本地 ${esc(r.local_root_id || "无")} / 远程 ${esc(r.remote_root_id || "无")}）`],
          ["远程 Java", r.java_version ? esc(r.java_version) : "未找到"],
          ["Worker JAR", r.worker_jar_exists ? "已存在" : "未安装"],
          ["Worker 版本", r.worker_version ? `v${esc(r.worker_version)}${r.version_matches ? "（匹配）" : `（期望 v${esc(r.expected_version)}）`}` : "未检测"],
        ];
        if (r.worker_jar_exists) {
          items.push(["远程编解码库", r.codecs_ok ? "正常（Snappy/Zstd）" : "异常（请检查架构匹配）"]);
        }
        if (r.worker_error) items.push(["Worker 错误", esc(r.worker_error)]);
        showExecStatus(table([
          { title: "检查项", render: (x) => esc(x[0]) },
          { title: "结果", render: (x) => x[1] },
        ], items), !r.ready);
      } catch (err) {
        showExecStatus(esc(err.message || "测试失败"), true);
      } finally {
        execTestBtn.disabled = false;
      }
    });
  };
  execInstallBtn.onclick = () => {
    execInstallBtn.disabled = true;
    ctx.run(async () => {
      try {
        showExecStatus("正在上传并校验远程 Worker JAR…");
        const r = await ctx.act("execution_install_worker", readExecPayload());
        showExecStatus(`远程 Worker 已安装：<code>${esc(r.worker_path)}</code> · v${esc(r.version)} · SHA-256 <code>${esc(String(r.sha256 || "").slice(0, 16))}…</code>`);
      } catch (err) {
        showExecStatus(esc(err.message || "安装失败"), true);
      } finally {
        execInstallBtn.disabled = false;
      }
    });
  };

  async function load() {
    if (ctx.state.storagePending) await ctx.state.storagePending;
    const result = await ctx.api("layout");
    if (!ctx.live()) return;
    info = result;
    current.textContent = info.data_dir;
    const draft = ctx.state.storageDraft;
    input.value = draft?.root === info.data_dir ? draft.path : info.data_dir;
    updateControls();
    hint.textContent = !info.storage_can_switch ? "当前工作台只能查看目录信息。"
      : "选择文件夹或输入网关主机上的绝对路径。";
    const mount = info.mount || {};
    const exec = info.execution || {};
    if (mount.smb && exec.execution_mode !== "ssh") {
      smbBanner.hidden = false;
      smbBanner.textContent = `检测到当前数据目录位于 SMB/CIFS 网络挂载（${mount.filesystem} @ ${mount.location}）。建议在下方配置 SSH 数据侧执行，以显著加速目录扫描、校验与磁力生成（系统不会自动连接远程主机）。`;
    } else if (mount.network && exec.execution_mode !== "ssh") {
      smbBanner.hidden = false;
      smbBanner.textContent = `检测到当前数据目录位于网络文件系统（${mount.filesystem} @ ${mount.location}），可按需配置 SSH 数据侧执行。`;
    } else {
      smbBanner.hidden = true;
    }
    const el = execForm.elements;
    el.execution_mode.value = exec.execution_mode === "ssh" ? "ssh" : "local";
    el.ssh_host.value = exec.ssh_host || "";
    el.ssh_port.value = exec.ssh_port || 22;
    el.ssh_user.value = exec.ssh_user || "";
    el.ssh_key_path.value = exec.ssh_key_path || "";
    el.ssh_use_agent.checked = exec.ssh_use_agent !== false;
    el.remote_root.value = exec.remote_root || "";
    el.worker_path.value = exec.worker_path || "";
    el.worker_java_path.value = exec.worker_java_path || "";
    el.io_concurrency.value = exec.io_concurrency || 1;
    execLocation.textContent = exec.execution_mode === "ssh"
      ? (exec.local_filesystem_bypass
          ? `当前：本机直连（数据目录在本机文件系统，自动跳过 SSH）· v${info.worker_version || "—"}`
          : `当前：${exec.location} · 本地版本 v${info.worker_version || "—"}`)
      : `当前：本地执行 · v${info.worker_version || "—"}`;
    syncExecFields();
    renderMarkup($("#layout-result", panel), table([
      { title: "用途", render: (r) => esc(pathLabels[r.name] || r.name) },
      { title: "目录", render: (r) => `<code>${esc(r.path)}</code>` },
      { title: "状态", render: (r) => r.exists ? "已创建" : "尚未创建" },
    ], Object.entries(info.paths).map(([name, path]) => ({ name, ...path }))));
  }
  updateControls();
  $("#layout-preview", panel).onclick = () => ctx.run(load);
  return load;
}
