import { $, $$, esc, num } from "../ui.js";
import { catalogError, catalogRefreshMessage } from "./catalog-refresh.js";
import { waitJob } from "./jobs.js";

function sourceRow(source, index, canRemove) {
  return `<article class="catalog-source-row" role="listitem" data-catalog-source="${esc(source)}">
    <div class="catalog-source-info">
      <div class="catalog-source-address"><span>${esc(source)}</span>${index === 0 ? ' <span class="catalog-source-default">默认</span>' : ""}</div>
      <div class="catalog-source-result" data-source-result role="status"></div>
    </div>
    <div class="catalog-source-actions">
      <button type="button" class="button button-small" data-source-action="refresh" aria-label="刷新磁力链接">刷新</button>
      <details class="catalog-source-menu"><summary class="button button-small">更多</summary>
        <div class="catalog-source-menu-items">
          <button type="button" class="text-link" data-source-action="test">测试链接</button>
          <button type="button" class="text-link" data-source-action="edit">编辑地址</button>
          ${index ? '<button type="button" class="text-link" data-source-action="default">设为默认</button>' : ""}
          ${canRemove ? '<button type="button" class="text-link" data-source-action="remove">移除</button>' : ""}
        </div>
      </details>
    </div>
  </article>`;
}

function savedResult(check) {
  if (!check) return null;
  if (check.status === "catalog_available") return { message: catalogRefreshMessage(check.result || {}) };
  return { message: `上次刷新失败。${catalogError(check.error || "")}`, failed: true };
}

export async function mountCatalogSource(ctx, panel, onSettings) {
  const status = $("#catalog-source-status", panel);
  const body = $(".panel-body", panel);
  const add = $("#catalog-source-add", panel);
  const footer = $(".catalog-source-tools", panel);
  status.textContent = "正在读取…";
  let settings;
  try {
    settings = await ctx.api("settings");
  } catch {
    if (!ctx.live()) return;
    status.textContent = "磁力链接源读取失败";
    body.innerHTML = '<button type="button" class="button">重新读取</button>';
    $("button", body).onclick = (event) => {
      event.currentTarget.disabled = true;
      ctx.run(() => mountCatalogSource(ctx, panel, onSettings));
    };
    return;
  }
  if (!ctx.live()) return;
  body.innerHTML = `<div id="catalog-source-list" role="list" aria-label="磁力链接源列表"></div>
    <dialog id="catalog-source-editor" aria-labelledby="catalog-source-editor-title">
      <form id="source-form">
        <h2 id="catalog-source-editor-title"></h2>
        <label>磁力链接源地址<input name="source" required spellcheck="false" autocomplete="off"
          placeholder="本地目录或 HTTP(S) 地址"></label>
        <button type="button" class="text-link" id="catalog-source-default" hidden>填入默认地址</button>
        <p class="error-callout" id="catalog-source-form-status" role="alert" hidden></p>
        <div class="action-row">
          <button type="button" class="button" id="catalog-source-cancel">取消</button>
          <button type="submit" class="button button-primary">保存</button>
        </div>
      </form>
    </dialog>`;
  footer.insertAdjacentHTML("beforeend", `<details class="advanced"><summary>本地导入</summary>
      <form id="catalog-import-form" class="form-row">
        <label>本地路径<input name="source" required placeholder="catalog 目录或本地 JSON 文件"></label>
        <label>目录内相对路径<input name="relative" placeholder="导入单个说明文件时填写"></label>
        <button class="button">导入说明</button>
      </form>
    </details>`);
  const list = $("#catalog-source-list", panel);
  const editor = $("#catalog-source-editor", panel);
  const form = $("#source-form", panel);
  const field = form.elements.source;
  const submit = $("[type=submit]", form);
  const cancel = $("#catalog-source-cancel", form);
  const fillDefault = $("#catalog-source-default", form);
  const formStatus = $("#catalog-source-form-status", panel);
  const feedback = new Map();
  const pending = new Set();
  let previous, opener;
  let configuring = false;
  let refreshing = false;

  function show(row, result) {
    const output = $("[data-source-result]", row);
    output.textContent = result?.message || "";
    output.classList.toggle("is-error", result?.failed === true);
  }

  function showResult(source, result) {
    feedback.set(source, result);
    for (const row of list.children) {
      if (row.dataset.catalogSource === source) show(row, result);
    }
  }

  function syncControls() {
    add.disabled = field.disabled = submit.disabled = cancel.disabled = fillDefault.disabled = configuring;
    for (const button of $$("[data-source-action]", list)) {
      const source = button.closest("[data-catalog-source]").dataset.catalogSource;
      const action = button.dataset.sourceAction;
      button.disabled = pending.has(source) || (action === "refresh" ? refreshing : action !== "test" && configuring);
    }
  }

  function draw() {
    const { sources, source_checks: checks } = settings.settings;
    const fallback = settings.default_catalog_source;
    const configured = sources.length ? sources : fallback ? [fallback] : [];
    list.innerHTML = configured.map((source, index) => sourceRow(source, index, sources.length > 0)).join("");
    for (const row of list.children) {
      const source = row.dataset.catalogSource;
      show(row, feedback.get(source) || savedResult(checks?.[source]));
    }
    status.textContent = "";
    footer.hidden = false;
    syncControls();
    onSettings?.(settings);
  }

  function openEditor(source, trigger) {
    previous = source;
    opener = trigger;
    field.value = source || "";
    $("#catalog-source-editor-title", editor).textContent = source ? "编辑地址" : "添加来源";
    const fallback = settings.default_catalog_source;
    fillDefault.hidden = Boolean(source) || !fallback || settings.settings.sources.includes(fallback)
      || settings.settings.sources.length === 0;
    formStatus.hidden = true;
    editor.showModal();
    field.focus();
  }

  async function configure(action, args) {
    configuring = true;
    formStatus.hidden = true;
    syncControls();
    try {
      await ctx.act(action, args);
      if (!ctx.live()) return;
      settings = await ctx.api("settings");
      if (!ctx.live()) return;
      if (args.previous && args.previous !== args.source) feedback.delete(args.previous);
      if (action === "source_remove") feedback.delete(args.source);
      draw();
      if (editor.open) editor.close();
      ctx.toast(action === "source_remove" ? "来源已移除" : args.make_default ? "已设为默认来源" : "来源已保存");
    } catch (error) {
      if (!ctx.live()) return;
      if (editor.open) {
        formStatus.textContent = error.message;
        formStatus.hidden = false;
      } else {
        ctx.toast(error.message);
      }
    } finally {
      configuring = false;
      if (ctx.live()) syncControls();
    }
  }

  async function verifySource(source, action) {
    const refresh = action === "refresh";
    pending.add(source);
    if (refresh) refreshing = true;
    showResult(source, { message: refresh ? "正在刷新磁力链接…" : "正在测试链接…" });
    syncControls();
    let jobId, jobStatus;
    try {
      if (!refresh) {
        const result = await ctx.act("catalog_source_test", { source });
        if (ctx.live()) {
          const reachable = result.transport === "github_archive" ? "原地址读取失败，GitHub 仓库归档可用" : "链接正常";
          showResult(source, { message: `${reachable} · ${num(result.datasets)} 个数据集，${num(result.packages)} 个数据包` });
        }
        return;
      }
      const job = await ctx.act("job_submit", { kind: "catalog_refresh", args: { source } });
      jobId = job?.job_id;
      if (!jobId) throw Error("网关未返回作业编号。");
      const result = await waitJob(ctx, jobId, (row) => { jobStatus = row.status; });
      if (ctx.live()) showResult(source, { message: catalogRefreshMessage(result) });
      await ctx.reloadSummary();
    } catch (error) {
      if (!ctx.live()) return;
      const diagnosis = catalogError(error.message);
      let message;
      if (!refresh) message = `测试链接失败。${diagnosis || "无法读取或校验目录索引。"}`;
      else if (jobStatus === "complete") message = "目录已同步，页面刷新失败。请点击「刷新本地」重试。";
      else if (jobStatus === "paused" || jobStatus === "cancelled") message = "目录同步已中断。";
      else if (jobStatus === "failed") message = `刷新磁力链接失败。${diagnosis || "请在「传输 → 后台作业」查看。"}`;
      else message = jobId ? "已提交刷新。请在「传输 → 后台作业」查看结果。" : "无法确认刷新作业是否提交。";
      showResult(source, { message, failed: true });
    } finally {
      pending.delete(source);
      if (refresh) refreshing = false;
      if (ctx.live()) syncControls();
    }
  }

  form.onsubmit = (event) => {
    event.preventDefault();
    if (configuring) return;
    const source = field.value.trim();
    if (!source) return;
    const args = previous ? { source, previous } : { source };
    ctx.run(() => configure("catalog_source_save", args));
  };
  add.onclick = () => openEditor(undefined, add);
  cancel.onclick = () => editor.close();
  editor.oncancel = (event) => {
    if (configuring) event.preventDefault();
  };
  editor.onclose = () => (opener?.isConnected ? opener : add).focus();
  fillDefault.onclick = () => {
    field.value = settings.default_catalog_source;
    field.focus();
  };
  list.onclick = (event) => {
    const button = event.target.closest("[data-source-action]");
    if (!button || button.disabled) return;
    const row = button.closest("[data-catalog-source]");
    const source = row.dataset.catalogSource;
    const action = button.dataset.sourceAction;
    const menu = button.closest("details");
    if (menu) menu.open = false;
    if (action === "edit") openEditor(source, $("summary", menu));
    else if (action === "default") ctx.run(() => configure("catalog_source_save", { source, make_default: true }));
    else if (action === "remove") ctx.run(() => configure("source_remove", { source }));
    else ctx.run(() => verifySource(source, action));
  };
  panel.addEventListener("click", (event) => {
    for (const menu of $$(".catalog-source-menu[open]", list)) {
      if (!menu.contains(event.target)) menu.open = false;
    }
  });
  list.onkeydown = (event) => {
    const menu = event.target.closest(".catalog-source-menu[open]");
    if (!menu || event.key !== "Escape") return;
    event.preventDefault();
    menu.open = false;
    $("summary", menu).focus();
  };
  $("#catalog-import-form", panel).onsubmit = (event) => {
    event.preventDefault();
    const importForm = event.currentTarget;
    const importButton = $("button", importForm);
    if (importButton.disabled) return;
    const args = Object.fromEntries(new FormData(importForm));
    if (!args.relative) delete args.relative;
    importButton.disabled = true;
    ctx.run(async () => {
      try {
        const result = await ctx.act("catalog_import", args);
        await ctx.reloadSummary();
        if (ctx.live()) ctx.toast(`已导入 ${num(result.imported.length)} 个目录项`);
      } finally {
        importButton.disabled = false;
      }
    });
  };
  draw();
}
