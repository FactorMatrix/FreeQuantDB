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
