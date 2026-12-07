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
      <button type="button" class="button button-small button-primary" data-source-action="refresh">刷新磁力链接</button>
      <button type="button" class="button button-small" data-source-action="test">测试链接</button>
      <details class="catalog-source-menu"><summary>管理</summary>
        <div class="catalog-source-menu-items">
          ${index ? '<button type="button" class="text-link" data-source-action="default">设为默认</button>' : ""}
          <button type="button" class="text-link" data-source-action="edit">编辑地址</button>
          ${canRemove ? '<button type="button" class="text-link" data-source-action="remove">移除</button>' : ""}
        </div>
      </details>
    </div>
  </article>`;
}

function savedResult(check) {
  if (!check) return { message: "尚未测试" };
  if (check.status === "catalog_available") return { message: catalogRefreshMessage(check.result || {}) };
  return { message: `上次刷新失败。${catalogError(check.error || "")}`, failed: true };
}

export async function mountCatalogSource(ctx, panel, onSettings, initialSettings) {
  const status = $("#catalog-source-status", panel);
  const body = $(".panel-body", panel);
  if (status) status.textContent = "正在读取…";
  let settings;
  try {
    settings = initialSettings ?? await ctx.api("settings");
  } catch {
    if (!ctx.live()) return;
    if (status) status.textContent = "数据源读取失败";
    body.innerHTML = '<button type="button" class="button">重新读取</button>';
    $("button", body).onclick = (event) => {
      event.currentTarget.disabled = true;
      ctx.run(() => mountCatalogSource(ctx, panel, onSettings));
    };
    return;
  }
  if (!ctx.live()) return;
  panel.classList.add("catalog-source");
  body.innerHTML = `<form id="source-form" class="form-row catalog-source-form">
      <label>数据源地址<input name="source" required spellcheck="false" placeholder="本地目录或 HTTP(S) 地址"></label>
      <button type="submit" class="button button-primary">添加数据源</button>
      <button type="button" class="button" id="catalog-source-cancel" hidden>取消编辑</button>
      <button type="button" class="text-link" id="catalog-source-default">填入默认地址</button>
    </form>
    <p class="panel-note" id="catalog-source-form-status" role="status" hidden></p>
    <div id="catalog-source-list" role="list" aria-label="数据源列表"></div>
    <details class="advanced" id="catalog-source-advanced"><summary>本地导入</summary>
      <form id="catalog-import-form" class="form-row">
        <label>本地路径<input name="source" required placeholder="catalog 目录或本地 JSON 文件"></label>
        <label>目录内相对路径<input name="relative" placeholder="导入单个说明文件时填写"></label>
        <button class="button">导入说明</button>
      </form>
    </details>`;
  const list = $("#catalog-source-list", panel);
  const form = $("#source-form", panel);
  const field = form.elements.source;
  const submit = $("[type=submit]", form);
  const cancel = $("#catalog-source-cancel", form);
  const fillDefault = $("#catalog-source-default", form);
  const formStatus = $("#catalog-source-form-status", panel);
  const feedback = new Map();
  const pending = new Set();
  let previous;
  let configuring = false;
  let refreshing = false;

  function show(row, result) {
    const output = $("[data-source-result]", row);
    output.textContent = result.message;
    output.classList.toggle("is-error", result.failed === true);
  }

  function showResult(source, result) {
    feedback.set(source, result);
    for (const row of list.children) {
      if (row.dataset.catalogSource === source) show(row, result);
    }
  }

  function syncControls() {
    field.disabled = submit.disabled = cancel.disabled = fillDefault.disabled = configuring;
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
    fillDefault.hidden = !fallback;
    list.innerHTML = configured.map((source, index) => sourceRow(source, index, sources.length > 0)).join("");
    for (const row of list.children) {
      const source = row.dataset.catalogSource;
      show(row, feedback.get(source) || savedResult(checks?.[source]));
    }
    if (status) status.textContent = "";
    syncControls();
    onSettings?.(settings);
  }

  function edit(source) {
    previous = source;
    field.value = source || "";
    submit.textContent = source ? "保存数据源" : "添加数据源";
    cancel.hidden = !source;
    formStatus.hidden = true;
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
      if ((action === "source_remove" && previous === args.source) ||
          (action === "catalog_source_save" && !args.make_default)) edit();
      draw();
      ctx.toast(action === "source_remove" ? "数据源已移除" : args.make_default ? "已设为默认数据源" : "数据源已保存");
    } catch (error) {
      if (!ctx.live()) return;
      formStatus.textContent = error.message;
      formStatus.hidden = false;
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
  cancel.onclick = () => edit();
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
    if (action === "edit") edit(source);
    else if (action === "default") ctx.run(() => configure("catalog_source_save", { source, make_default: true }));
    else if (action === "remove") ctx.run(() => configure("source_remove", { source }));
    else ctx.run(() => verifySource(source, action));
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
