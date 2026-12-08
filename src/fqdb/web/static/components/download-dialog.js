import { $, $$, esc, num, bytes, categoryLabel, datasetLabel, options, metric, pill, table, pager, bindPager } from "../ui.js";
import { bindPackages, packageColumns } from "./packages.js";

const modes = [["day", "单日"], ["month", "整月"], ["year", "整年"], ["range", "日期范围"]];
const unavailable = {
  empty: "所选日期已确认无数据，共 0 条。",
  non_session: "所选日期为非交易日，共 0 条。",
  not_provided: "发布者不提供所选日期的数据。",
  source_unpublished: "所选日期尚未发布。",
};

function dateInputs(mode, start, end) {
  if (mode === "day")
    return `<label>日期<input name="date" type="date" value="${esc(end)}" required></label>`;
  if (mode === "range")
    return `<label>开始日期<input name="start_date" type="date" value="${esc(start)}" required></label>
      <label>结束日期<input name="end_date" type="date" value="${esc(end)}" required></label>`;
  const year = `<label>年份<input name="year" type="number" min="1" max="9999" value="${esc(end.slice(0, 4))}" required></label>`;
  if (mode === "year") return year;
  return year + `<label>月份<select name="month" required>${options(
    Array.from({ length: 12 }, (_, i) => [i + 1, i + 1 + " 月"]), Number(end.slice(5, 7)), "选择月份",
  )}</select></label>`;
}

function readScope(form, mode, scope) {
  const values = new FormData(form);
  if (mode === "day") return { ...scope, start_date: values.get("date"), end_date: values.get("date") };
  if (mode === "range") return { ...scope, start_date: values.get("start_date"), end_date: values.get("end_date") };
  const year = Number(values.get("year"));
  return mode === "year" ? { ...scope, year } : { ...scope, year, month: Number(values.get("month")) };
}

function previewDetails(data) {
  return `<div class="panel-header"><h2>下载预览</h2><span class="panel-meta">${num(data.total)} 个数据包</span></div>
    <div class="metric-grid metrics-four">
      ${metric(num(data.ready), "本地已就绪")}${metric(num(data.to_download), "待下载", data.revision ? `${num(data.revision)} 个新版本` : "")}
      ${metric(bytes(data.bytes), "预计下载大小")}${metric(num(data.no_magnet), "无磁力链接")}
    </div>
    ${table([
      ...packageColumns.slice(0, 3).map((column) => ({ ...column, render: (r) => column.render(r.package) })),
      { title: "计划", render: (r) => ({
        ready: pill("local", "复用本地"), revision: pill("revision", "下载新版本"),
        verify_or_download: pill("missing", "下载"), no_magnet: pill("pending", "无磁力链接"),
      })[r.action] },
      { title: "大小", render: (r) => bytes(r.package.size_bytes) },
    ], data.items, unavailable[data.publication_status] || "本地目录中没有匹配的数据包。", "plan-table")}
    ${pager(data, "plan")}
    <div class="plan-footer"><button class="button button-primary" id="sync" ${data.to_download ? "" : "disabled"}>开始磁力下载 · ${num(data.to_download)} 个数据包</button></div>`;
}

export function mountDownloadDialog(ctx, dialog, onDownload) {
  let generation = 0;
  let trigger;
  dialog.onclose = () => { generation++; if (trigger?.isConnected) trigger.focus(); };
  return (row, preset = {}, opener = null) => {
    trigger = opener;
    const scope = { dataset: row.dataset, frequency: row.frequency };
    let mode = preset.month ? "month" : preset.year ? "year"
      : preset.start_date && preset.start_date === preset.end_date ? "day" : "range";
    const selected = ctx.scope();
    const same = selected.dataset === row.dataset && selected.frequency === row.frequency;
    let end = preset.end_date || (same && selected.end_date) || row.latest_published || row.end_date || "";
    let start = preset.start_date || (same && selected.start_date);
    if (!start && end) {
      const recent = new Date(end + "T00:00:00Z");
      recent.setUTCDate(recent.getUTCDate() - 30);
      start = [recent.toISOString().slice(0, 10), row.start_date || ""].sort().at(-1);
    }
    start ||= "";
    if (preset.year) end = `${String(preset.year).padStart(4, "0")}-${String(preset.month || 1).padStart(2, "0")}-01`;
    dialog.innerHTML = `<div class="drawer-top"><h2 id="download-title">下载数据</h2>
      <button class="button" id="close-download" type="button">关闭</button></div>
      <div class="panel-body ops-planner"><h3 id="download-scope">${esc(datasetLabel(row))} · ${esc(categoryLabel(row, "frequency"))}</h3>
      <div class="segmented" id="download-modes" aria-label="下载范围">${modes.map(([key, name]) =>
        `<button type="button" data-mode="${key}">${name}</button>`).join("")}</div>
      <form id="download-form"><div id="download-period" class="form-row"></div></form>
      <p id="download-error" class="panel-note" role="alert" hidden></p></div>
      <section class="ops-download-preview" id="download-plan" aria-label="下载预览" hidden></section>`;
    const form = $("#download-form", dialog);
    const panel = $("#download-plan", dialog);
    const error = $("#download-error", dialog);
    const showError = (err) => { error.textContent = err.message; error.hidden = false; };
    let confirming = false;
    function resetPreview() {
      generation++;
      panel.hidden = true;
      panel.replaceChildren();
      error.hidden = true;
    }
    function renderPeriod() {
      resetPreview();
      $$("[data-mode]", $("#download-modes", dialog)).forEach((button) => {
        button.classList.toggle("active", button.dataset.mode === mode);
        button.setAttribute("aria-pressed", String(button.dataset.mode === mode));
      });
      const period = $("#download-period", form);
      period.dataset.mode = mode;
      period.innerHTML = dateInputs(mode, start, end) + '<button class="button button-primary" id="plan" type="submit">预览下载计划</button>';
    }
    $("#close-download", dialog).onclick = () => dialog.close();
    $("#download-modes", dialog).onclick = (event) => {
      const button = event.target.closest("button[data-mode]");
      if (!button || button.dataset.mode === mode || confirming) return;
      const previous = readScope(form, mode, scope);
      if (previous.start_date) start = previous.start_date;
      if (previous.end_date) end = previous.end_date;
      if (previous.year > 0 && previous.year <= 9999) {
        const year = String(previous.year).padStart(4, "0");
        const month = String(previous.month || 1).padStart(2, "0");
        start = `${year}-${month}-01`;
        const until = new Date(start + "T00:00:00Z");
        until.setUTCMonth(previous.month || 12, 0);
        end = until.toISOString().slice(0, 10);
      }
      mode = button.dataset.mode;
      renderPeriod();
    };
    async function preview(offset = 0) {
      const ticket = ++generation;
      const range = readScope(form, mode, scope);
      error.hidden = true;
      try {
        const data = await ctx.request("/api/console/plan", { ...range, offset, limit: 25 });
        if (!ctx.live() || !dialog.open || ticket !== generation) return;
        panel.innerHTML = previewDetails(data);
        panel.hidden = false;
        bindPackages(ctx, panel);
        bindPager("plan", data, (page) => ctx.run(() => preview(page)));
        $("#sync", panel).onclick = (event) => {
          if (confirming || ticket !== generation || event.currentTarget.disabled) return;
          const button = event.currentTarget;
          button.disabled = confirming = true;
          ctx.run(async () => {
            try {
              const result = await ctx.act("sync", range);
              if (!ctx.live()) return;
              if (dialog.open && ticket === generation) dialog.close();
              ctx.toast(result.task_ids.length ? `已安排 ${num(result.task_ids.length)} 个数据包，请到「下载管理」查看。` : "已有数据已就绪，无需重复下载");
              await onDownload?.();
            } catch (err) {
              if (dialog.open && ticket === generation) showError(err);
            } finally {
              button.disabled = confirming = false;
            }
          });
        };
      } catch (err) {
        if (dialog.open && ticket === generation) showError(err);
      }
    }
    form.oninput = resetPreview;
    form.onsubmit = (event) => { event.preventDefault(); if (!confirming) ctx.run(() => preview()); };
    renderPeriod();
    dialog.showModal();
  };
}
