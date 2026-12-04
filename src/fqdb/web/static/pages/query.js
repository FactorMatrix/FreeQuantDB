import { $, $$, esc, empty, num, options, pill, table, jsonDetails } from "../ui.js";

async function selectQueryData(ctx) {
  const selection = ctx.selection();
  if (ctx.routeParams.has("dataset")) return ctx.api("dataset", selection);
  const rows = ctx.summary.datasets;
  const previous = ctx.state.querySelection;
  if (previous && rows.some((row) => row.dataset === previous.dataset && row.frequency === previous.frequency))
    return ctx.api("dataset", previous);

  // A local file can still belong to an unregistered or incompatible schema.
  const local = rows.filter((row) => row.local).sort((a, b) => Number(!!b.latest_local) - Number(!!a.latest_local));
  let fallback;
  for (const { dataset, frequency } of local) {
    const data = await ctx.api("dataset", { dataset, frequency });
    if (!ctx.live()) return;
    if (data.schema.query_supported && data.symbols.length) return data;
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

export async function query(ctx) {
  const target = $("#view");
  const requestedDataset = ctx.routeParams.get("dataset");
  const requestedFrequency = ctx.routeParams.get("frequency");
  const rows = ctx.summary.datasets;
  if (!rows.length || (requestedDataset && !rows.some(
    (row) => row.dataset === requestedDataset && (!requestedFrequency || row.frequency === requestedFrequency),
  ))) {
    target.innerHTML = `<section class="panel panel-body">${empty(rows.length ? "目录中没有所选数据集或频率" : "本地目录暂无数据集")}<div class="action-row"><button type="button" id="query-catalog" class="button">查看数据集</button></div></section>`;
    $("#query-catalog").onclick = () => ctx.navigate("datasets");
    return;
  }
  const data = await selectQueryData(ctx);
  if (!ctx.live()) return;
  const { dataset, frequency } = data.summary;
  ctx.setSelection(dataset, frequency);
  ctx.state.querySelection = { dataset, frequency };
  const selection = ctx.selection();
  updateQueryLink(selection, ctx.routeParams.get("start"), ctx.routeParams.get("end"));
  if (!data.summary.local || !data.schema.query_supported) {
    const title = data.summary.local ? "此数据集尚未接入行情查询" : "暂无本地行情";
    const note = data.summary.local ? "可以在数据目录查看已登记的字段，或切换到其他数据集。" : "可在数据目录查看并下载所选频率的数据包。";
    target.innerHTML = `<section class="panel panel-body">${empty(title, note)}<div class="action-row"><button type="button" id="query-catalog" class="button">查看数据目录</button></div></section>`;
    $("#query-catalog").onclick = () => ctx.navigate("detail", { ...selection, tab: "coverage" });
    return;
  }
  const fields = Object.keys(data.schema.fields),
    savedFields = fields.filter((field) => ctx.state.queryFields?.includes(field)),
    chosen = savedFields.length ? savedFields : fields,
    key = `${data.summary.dataset}@${data.summary.frequency}`,
    saved = ctx.state.queryRange?.key === key ? ctx.state.queryRange : null,
    initial = data.summary.latest_local || "",
    start = ctx.routeParams.get("start") || saved?.start || initial || ctx.scope().start_date || "",
    end = ctx.routeParams.get("end") || saved?.end || initial || ctx.scope().end_date || "";
  target.innerHTML = `<section class="panel panel-body query-workspace"><form id="query-form"><div class="filter-bar query-controls"><label>标的<input name="ids" aria-label="查询标的" value="${esc(ctx.state.queryIds ?? data.symbols.slice(0, 1).join(","))}" placeholder="代码，逗号分隔" required list="symbol-options"><datalist id="symbol-options">${data.symbols.map((s) => `<option value="${esc(s)}">`).join("")}</datalist></label><label>开始<input id="query-start" name="start" type="date" value="${esc(start)}" required></label><label>结束<input id="query-end" name="end" type="date" value="${esc(end)}" required></label><button class="button button-primary" type="submit">查询</button><button id="csv" type="button" class="button" disabled>导出本页 CSV</button></div><div class="filter-bar query-options"><details class="query-fields"><summary>字段 <span id="query-field-count">${chosen.length}</span></summary><div class="field-checks">${fields.map((f) => `<label><input type="checkbox" name="fields" value="${esc(f)}" ${chosen.includes(f) ? "checked" : ""}>${esc(f)}</label>`).join("")}</div></details>${data.summary.frequency === "1m" ? '<details class="query-time-filter"><summary>分钟时间</summary><div class="form-row"><label>开始时间（含时区）<input name="start_time" placeholder="ISO8601，含时区偏移"></label><label>结束时间（含时区）<input name="end_time" placeholder="ISO8601，含时区偏移"></label></div></details>' : ""}<label>每页<select name="limit">${options(
    [5, 10, 25, 50, 100, 200].map((n) => [n, n + " 条"]),
    ctx.state.queryLimit || 50,
  )}</select></label><span class="panel-meta filter-end">${esc(data.schema.timezone)} · 日期包含两端</span></div></form><div id="query-result">${empty("输入标的和日期后查询")}</div></section>`;
  let last = null;
  let sequence = 0;
  function readForm() {
    const form = new FormData($("#query-form")),
      ids = String(form.get("ids"))
        .split(",")
        .map((s) => s.trim())
        .filter(Boolean),
      selectedFields = form.getAll("fields"),
      startDate = String(form.get("start") || ""),
      endDate = String(form.get("end") || "");
    if (!ids.length) throw Error("请输入至少一个标的代码。");
    if (!selectedFields.length) throw Error("请至少选择一个查询字段。");
    if (!startDate || !endDate) throw Error("请选择开始和结束日期。");
    if (startDate > endDate) throw Error("开始日期不能晚于结束日期。");
    ctx.state.queryIds = ids.join(",");
    ctx.state.queryFields = selectedFields;
    ctx.state.queryLimit = Number(form.get("limit"));
    ctx.state.queryRange = { key, start: startDate, end: endDate };
    updateQueryLink(selection, startDate, endDate);
    return {
      dataset: data.summary.dataset,
      instruments: ids,
      frequency: data.summary.frequency,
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
    $("#query-result").innerHTML = empty("查询中…");
    let result;
    try {
      result = await ctx.request("/api/query", request);
    } catch (error) {
      if (!ctx.live() || active !== sequence) return;
      $("#query-result").innerHTML = `<div class="callout error-callout">${esc(error.message)}</div>`;
      return;
    }
    if (!ctx.live() || active !== sequence) return;
    last = request;
    const next = result.next_offset;
    const rows = result.records.map((row) => {
      const value = { ...row };
      for (const key of ["trading_time"])
        if (value[key] != null)
          value[key] = new Date(value[key]).toLocaleString("sv-SE", {
            timeZone: data.schema.timezone || "UTC",
            hour12: false,
          });
      return value;
    });
    $("#query-result").innerHTML =
      `<div class="notice-line" id="query-meta"><span>${result.metadata.synthetic ? '<span class="tag synthetic">合成测试数据</span>' : ""} ${esc(startDate)} — ${esc(endDate)} · 本页 ${num(rows.length)} 条</span>${result.metadata.unconfirmed_records?.length ? pill("pending", `${num(result.metadata.unconfirmed_records.length)} 个标的日期缺少记录`) : ""}</div>${table(
        Object.keys(
          result.records[0] ||
            Object.fromEntries(selectedFields.map((f) => [f, ""])),
        ).map((k) => ({ title: k, key: k })),
        rows,
        "所选标的和日期范围内没有记录，请核对查询条件。",
        "query-table",
      )}<div class="pagination"><span>第 ${Math.floor(offset / last.limit) + 1} 页 · 本页 ${rows.length} 条</span><div><button id="query-prev" class="button" ${offset === 0 ? "disabled" : ""}>上一页</button><button id="next" class="button" ${next === null ? "disabled" : ""}>下一页</button></div></div>${jsonDetails(result.metadata, "查询详情")}`;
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
      a.download = "prices.csv";
      a.click();
      URL.revokeObjectURL(url);
    });
  if (data.symbols.length && start && end) await ctx.run(() => execute(readForm()));
}
