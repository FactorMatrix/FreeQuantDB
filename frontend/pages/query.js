import { renderMarkup } from "../vue-workbench.js";
import { mountCatalogTree } from "../components/catalog-tree.js";
import { bindInstrumentPicker } from "../components/instrument-picker.js";
import { $, $$, esc, empty, num, options, pill, scopeLabel, table, jsonDetails } from "../ui.js";

async function selectQueryData(ctx) {
  const selection = ctx.selection();
  if (ctx.routeParams.has("scope") || ctx.routeParams.has("dataset")) return ctx.api("dataset", selection);
  const rows = ctx.summary.datasets;
  const previous = ctx.state.querySelection;
  if (previous && rows.some((row) => (previous.scope && row.scope === previous.scope) || (row.dataset === previous.dataset && (row.frequency || "") === (previous.frequency || ""))))
    return ctx.api("dataset", previous);

  // Prefer a dataset with readable records over an empty selection.
  const local = rows.filter((row) => row.local).sort((a, b) => Number(!!b.latest_local) - Number(!!a.latest_local));
  let fallback;
  for (const row of local) {
    const req = { dataset: row.dataset || row.scope, frequency: row.frequency || "", scope: row.scope };
    const data = await ctx.api("dataset", req);
    if (!ctx.live()) return;
    if (data.schema.query_supported && (data.summary.latest_local || data.schema.instrument_optional)) return data;
    if (!fallback || (!fallback.schema.query_supported && data.schema.query_supported)) fallback = data;
  }
  return fallback || ctx.api("dataset", selection);
}

function updateQueryLink(selection, start, end) {
  const params = new URLSearchParams(selection);
  if (start) params.set("start", start);
  if (end) params.set("end", end);
  const hash = "#/query?" + params;
  if (location.hash !== hash) history.replaceState(history.state, "", hash);
}

function timestampFormatter(timezone) {
  if (!timezone) return null;
  try {
    return new Intl.DateTimeFormat("sv-SE", {
      timeZone: timezone, dateStyle: "short", timeStyle: "medium", hourCycle: "h23",
    });
  } catch (error) {
    if (error instanceof RangeError) return null;
    throw error;
  }
}

export async function query(ctx) {
  const view = $("#view");
  const requestedScope = ctx.routeParams.get("scope");
  const requestedDataset = ctx.routeParams.get("dataset");
  const requestedFrequency = ctx.routeParams.get("frequency");
  const rows = ctx.summary.datasets;
  const requested = rows.find(
    (row) =>
      (requestedScope && row.scope === requestedScope) ||
      (row.scope === requestedDataset) ||
      (row.dataset === requestedDataset && (!requestedFrequency || (row.frequency || "") === requestedFrequency)),
  );
  const byScope = new Map(rows.map((row) => [row.scope, row]));
  let activeScope = requested?.scope || "";
  const focusScope = ctx.state.queryTreeFocus;
  ctx.state.queryTreeFocus = null;
  renderMarkup(view, `
    <div${rows.length ? ' class="catalog-filter-layout"' : ""}>
      ${rows.length ? '<aside id="query-catalog-tree" aria-label="查询数据目录"></aside>' : ""}
      <section class="panel query-panel" aria-labelledby="query-scope">
        <div class="panel-header"><h2 id="query-scope">查询数据</h2></div>
        <div class="panel-body query-workspace" id="query-workspace"></div>
      </section>
    </div>`);
  const target = $("#query-workspace", view);
  const directory = $("#query-catalog-tree", view);
  const tree = directory && mountCatalogTree(directory, rows, activeScope, (path) => {
    const row = byScope.get(path);
    if (!row || path === activeScope) return;
    activeScope = path;
    ctx.state.queryTreeFocus = path;
    ctx.navigate("query", { dataset: row.dataset || row.scope, frequency: row.frequency || "", scope: row.scope });
  }, { leavesOnly: true });

  if (!rows.length || (requestedDataset && !requested)) {
    renderMarkup(target, `${empty(rows.length ? "目录中没有所选数据集或频率" : "本地目录暂无数据集")}<div class="action-row"><button type="button" id="query-catalog" class="button">查看数据集</button></div>`);
    $("#query-catalog").onclick = () => ctx.navigate("datasets");
    return;
  }
  renderMarkup(target, empty("正在读取数据集…"));
  let data;
  try {
    data = await selectQueryData(ctx);
  } catch (error) {
    if (ctx.live() && error.name !== "AbortError")
      renderMarkup(target, `<div class="callout error-callout">${esc(error.message)}</div>`);
    return;
  }
  if (!ctx.live()) return;
  const { scope } = data.summary;
  const dataset = data.summary.dataset || scope;
  const frequency = data.summary.frequency || "";
  ctx.setSelection(dataset, frequency, scope);
  ctx.state.querySelection = { dataset, frequency, scope };
  activeScope = scope;
  tree.select(scope);
  $("#query-scope", view).textContent = scopeLabel(data.summary);
  if (focusScope === scope) requestAnimationFrame(() => {
    if (ctx.live()) $('[aria-pressed="true"]', directory)?.focus({ preventScroll: true });
  });
  const selection = ctx.selection();
  updateQueryLink(selection, ctx.routeParams.get("start"), ctx.routeParams.get("end"));
  if (!data.summary.local || !data.schema.query_supported) {
    const title = data.summary.local ? "暂无可查询的本地数据" : "暂无本地数据";
    const note = "可在数据目录查看并下载所选频率的数据包。";
    renderMarkup(target, `${empty(title, note)}<div class="action-row"><button type="button" id="query-catalog" class="button">查看数据目录</button></div>`);
    $("#query-catalog").onclick = () => ctx.navigate("detail", { ...selection, tab: "coverage" });
    return;
  }
  const { schema } = data;
  const timeColumn = schema.time_column;
  const hasTimestamp = schema.time_filter_supported ?? schema.fields[timeColumn]?.startsWith("timestamp");
  const timeFormat = hasTimestamp ? timestampFormatter(schema.timezone) : null;
  const fields = schema.field_order || Object.keys(schema.fields);
  const savedFields = fields.filter((field) => ctx.state.queryFields?.includes(field));
  const chosen = savedFields.length ? savedFields : fields;
  const key = `${dataset}@${frequency}`;
  const saved = ctx.state.queryRange?.key === key ? ctx.state.queryRange : null;
  const initial = data.summary.latest_local || "";
  const start = ctx.routeParams.get("start") || saved?.start || initial || ctx.scope().start_date || "";
  const end = ctx.routeParams.get("end") || saved?.end || initial || ctx.scope().end_date || "";
  const timeFilters = hasTimestamp ? `<details id="query-time" class="query-time-filter">
    <summary>按时间筛选</summary><div class="form-row">
      <label>开始时间（含时区）<input name="start_time" placeholder="ISO8601，含时区偏移"></label>
      <label>结束时间（含时区）<input name="end_time" placeholder="ISO8601，含时区偏移"></label>
    </div></details>` : "";
  renderMarkup(target, `<form id="query-form">
      <div class="filter-bar query-controls">
        <div id="query-instrument-picker" class="query-instrument-picker">
          <label for="query-instrument-input">标的</label>
          <div class="query-instrument-control">
            <input id="query-instrument-input" name="ids" role="combobox" aria-label="查询标的"
              aria-autocomplete="list" aria-controls="query-instrument-options" aria-expanded="false"
              autocomplete="off" spellcheck="false" value="${esc(ctx.state.queryIds ?? "")}"
              placeholder="搜索代码，留空查全部">
            <button id="query-instrument-toggle" class="query-instrument-toggle" type="button" tabindex="-1"
              aria-label="展开标的列表" aria-controls="query-instrument-options" aria-expanded="false"></button>
          </div>
          <div class="query-instrument-popup" hidden>
            <ul id="query-instrument-options" role="listbox" aria-label="匹配标的"></ul>
            <p class="query-instrument-status" role="status" hidden></p>
          </div>
        </div>
        <label>开始<input id="query-start" name="start" type="date" value="${esc(start)}" required></label>
        <label>结束<input id="query-end" name="end" type="date" value="${esc(end)}" required></label>
        <button class="button button-primary" type="submit">查询</button>
        <button id="csv" type="button" class="button" disabled>导出本页 CSV</button>
      </div>
      <div class="filter-bar query-options">
        <details class="query-fields"><summary>字段 <span id="query-field-count">${chosen.length}</span></summary>
          <div class="field-checks">${fields.map((field) =>
            `<label><input type="checkbox" name="fields" value="${esc(field)}" ${chosen.includes(field) ? "checked" : ""}>${esc(field)}</label>`,
          ).join("")}</div>
        </details>
        ${timeFilters}
        <label>每页<select name="limit">${options(
          [5, 10, 25, 50, 100, 200].map((n) => [n, n + " 条"]), ctx.state.queryLimit || 50,
        )}</select></label>
        <span class="panel-meta filter-end">${esc([schema.timezone, "日期包含两端"].filter(Boolean).join(" · "))}</span>
      </div>
    </form>
    <div id="query-result">${empty("选择日期后查询")}</div>`);
  const readInstruments = bindInstrumentPicker(
    $("#query-instrument-picker", target), data.symbols, () => ctx.api("instruments", selection),
  );
  let last = null;
  let sequence = 0;
  function readForm() {
    const form = new FormData($("#query-form")),
      ids = readInstruments(),
      selectedFields = form.getAll("fields"),
      startDate = String(form.get("start") || ""),
      endDate = String(form.get("end") || "");
    if (!selectedFields.length) throw Error("请至少选择一个查询字段。");
    if (!startDate || !endDate) throw Error("请选择开始和结束日期。");
    if (startDate > endDate) throw Error("开始日期不能晚于结束日期。");
    ctx.state.queryIds = ids.join(",");
    ctx.state.queryFields = selectedFields;
    ctx.state.queryLimit = Number(form.get("limit"));
    ctx.state.queryRange = { key, start: startDate, end: endDate };
    updateQueryLink(selection, startDate, endDate);
    return {
      dataset,
      frequency,
      scope,
      instruments: ids,
      start_date: startDate,
      end_date: endDate,
      fields: selectedFields,
      limit: ctx.state.queryLimit,
      offset: 0,
      ...(form.get("start_time")
        ? { start_time: String(form.get("start_time")) }
        : {}),
      ...(form.get("end_time")
        ? { end_time: String(form.get("end_time")) }
        : {}),
    };
  }
  async function execute(request) {
    const { start_date: startDate, end_date: endDate, fields: selectedFields, offset } = request;
    const active = ++sequence;
    $("#csv").disabled = true;
    renderMarkup($("#query-result"), empty("查询中…"));
    let result;
    try {
      result = await ctx.request("/api/query", request);
    } catch (error) {
      if (!ctx.live() || active !== sequence) return;
      renderMarkup($("#query-result"), `<div class="callout error-callout">${esc(error.message)}</div>`);
      return;
    }
    if (!ctx.live() || active !== sequence) return;
    last = request;
    const next = result.next_offset;
    const rows = result.records;
    const columns = selectedFields.map((field) => ({
      title: field,
      render: (row) => {
        const value = row[field];
        if (value == null) return "—";
        if (field === timeColumn && timeFormat) {
          const stamp = new Date(value);
          if (!Number.isNaN(stamp.valueOf())) {
            const fraction = String(value).match(/\.(\d+)(?:Z|[+-]\d{2}:\d{2})$/)?.[1].replace(/0+$/, "");
            return esc(timeFormat.format(stamp) + (fraction ? `.${fraction}` : ""));
          }
        }
        return esc(typeof value === "object" ? JSON.stringify(value) : value);
      },
    }));
    renderMarkup($("#query-result"), `<div class="notice-line" id="query-meta"><span>${result.metadata.synthetic ? '<span class="tag synthetic">合成测试数据</span>' : ""} ${esc(startDate)} — ${esc(endDate)} · 本页 ${num(rows.length)} 条</span>${result.metadata.unconfirmed_records?.length ? pill("pending", `${num(result.metadata.unconfirmed_records.length)} 个标的日期缺少记录`) : ""}</div>${table(
        columns,
        rows,
        "所选标的和日期范围内没有记录，请核对查询条件。",
        "query-table",
      )}<div class="pagination"><span>第 ${Math.floor(offset / last.limit) + 1} 页 · 本页 ${rows.length} 条</span><div><button id="query-prev" class="button" ${offset === 0 ? "disabled" : ""}>上一页</button><button id="next" class="button" ${next === null ? "disabled" : ""}>下一页</button></div></div>${jsonDetails(result.metadata, "查询详情")}`);
    $("#csv").disabled = false;
    $("#query-prev").onclick = () =>
      ctx.run(() => execute({ ...request, offset: Math.max(0, offset - request.limit) }));
    $("#next").onclick = () => ctx.run(() => execute({ ...request, offset: next }));
  }
  $("#query-form").onsubmit = (e) => {
    e.preventDefault();
    ctx.run(() => execute(readForm()));
  };
  $$("[name=fields]").forEach(
    (input) =>
      (input.onchange = () => {
        $("#query-field-count").textContent = $$(
          "[name=fields]:checked",
        ).length;
      }),
  );
  $("#csv").onclick = () =>
    ctx.run(async () => {
      if (!last) return;
      const response = await fetch("/api/query", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ ...last, export: true }),
      });
      if (!response.ok) throw Error((await response.json()).error);
      const url = URL.createObjectURL(await response.blob()),
        a = document.createElement("a");
      a.href = url;
      a.download = `${(frequency ? `${dataset}-${frequency}` : dataset).replaceAll("/", "-")}.csv`;
      a.click();
      URL.revokeObjectURL(url);
    });
  if ((initial || schema.instrument_optional || ctx.state.queryIds) && start && end) ctx.run(() => execute(readForm()));
}
