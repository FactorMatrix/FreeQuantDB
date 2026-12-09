import { renderMarkup } from "../vue-workbench.js";
import { bindDatasetLinks } from "../components/datasets.js";
import { matchesCatalogScope, mountCatalogTree } from "../components/catalog-tree.js";
import { transferButtons, transferDialogs, updateSubscribeButton } from "../components/dataset-transfer.js";
import { mountDeleteLocalDialog } from "../components/delete-local-dialog.js";
import { mountDownloadDialog } from "../components/download-dialog.js";
import { mountSubscriptionDialog } from "../components/subscriptions.js";
import { $, $$, bindPager, bytes, categoryLabel, categoryOptions, datasetLabel, datasetName, esc, label, num, options, pager, pill, shortTime } from "../ui.js";

const statuses = [
  ["", "全部"],
  ["local", "本地就绪"],
  ["missing", label("missing")],
  ["revision", label("revision")],
  ["anomaly", "异常"],
  ["downloading", "下载中"],
  ["no_peers", "等待节点"],
  ["pending", "待确认"],
];
const columns = [
  ["dataset", "数据集"],
  ["frequency", "频率"],
  ["", "状态"],
  ["local", "本地 / 目录包"],
  ["latest_local", "本地最新记录"],
  ["latest_magnet", "磁力数据最新记录"],
  ["bytes", "本地体积"],
  ["", "订阅情况"],
];
const pageSize = 30;
const matchesStatus = (row, key) => row.status === key || row.counts[key] > 0;

function scopeRows(catalog, subscriptions) {
  const rows = new Map(catalog.map((row) => [row.scope, row]));
  for (const { id, body: { dataset, frequency } } of subscriptions) {
    if (!dataset || !frequency || rows.has(id)) continue;
    const [market, asset, data_type] = dataset.split("/");
    rows.set(id, {
      dataset, frequency, market, asset, data_type, scope: id, subscriptionOnly: true,
      status: "pending", counts: {}, published: 0, local: 0, bytes: 0, local_ranges: [],
    });
  }
  return rows;
}

function subscriptionStatus(subscription) {
  if (!subscription) return '<span class="muted">未订阅</span>';
  const { body, next_run: next } = subscription;
  const start = body.start_date || (body.year
    ? `${body.year}${body.month ? "-" + String(body.month).padStart(2, "0") : ""}`
    : "跟进新发布");
  const note = body.enabled === false ? "已停用"
    : body.running_job ? "正在检查" : next > 0 ? `下次检查 ${shortTime(next * 1000)}` : "";
  return `<span>${esc(start)}</span>${note ? `<small class="scope-meta">${esc(note)}</small>` : ""}`;
}

function localRanges(ranges) {
  if (!ranges.length) return "";
  const labels = ranges.map(({ start_date, end_date }) =>
    esc(start_date === end_date ? start_date : `${start_date} 至 ${end_date}`),
  );
  return `<details class="scope-local-ranges">
    <summary>已有数据范围</summary><ul>${labels.map((range) => `<li>${range}</li>`).join("")}</ul>
  </details>`;
}

function datasetRows(rows) {
  return rows.map((row) => `
    <tr data-scope="${esc(row.scope)}">
      <td>${row.subscriptionOnly
        ? `<strong class="catalog-dataset-name">${esc(datasetLabel(row))}</strong>`
        : `<button type="button" class="text-link catalog-dataset-name" data-open-dataset="${esc(row.dataset)}" data-frequency="${esc(row.frequency)}">${esc(datasetLabel(row))}</button>`}
        <span class="cell-sub catalog-code">${esc(row.dataset)}</span></td>
      <td class="catalog-frequency">${esc(categoryLabel(row, "frequency"))}</td>
      <td>${pill(row.status, row.status === "no_peers" ? "等待节点" : undefined)}</td>
      <td><div class="catalog-row-coverage">${row.published > 0 ? `<progress max="${row.published}" value="${row.local}" aria-label="本地数据包占目录数据包"></progress>` : ""}<span>${num(row.local)} / ${num(row.published)}</span></div></td>
      <td class="catalog-date scope-transfer-coverage">${esc(row.latest_local || "—")}${localRanges(row.local_ranges)}</td>
      <td class="catalog-date">${esc(row.latest_magnet || "—")}</td>
      <td class="numeric">${bytes(row.bytes)}</td>
      <td class="scope-subscription-start"></td>
      <td class="catalog-transfer-cell">${transferButtons}</td>
    </tr>`).join("");
}

function sortValue(row, key) {
  if (key === "dataset") return datasetLabel(row);
  if (key === "frequency") return categoryLabel(row, "frequency");
  return row[key];
}

function compare(a, b, { sort, direction }) {
  const first = sortValue(a, sort);
  const second = sortValue(b, sort);
  if (first == null && second != null) return 1;
  if (second == null && first != null) return -1;
  const order = typeof first === "number" ? first - second : (first || "").localeCompare(second || "", "zh-CN");
  return direction * order || datasetLabel(a).localeCompare(datasetLabel(b), "zh-CN");
}

export async function datasets(ctx) {
  const settings = await ctx.api("settings");
  if (!ctx.live()) return;
  const byScope = scopeRows(ctx.summary.datasets, settings.subscriptions);
  const rows = [...byScope.values()];
  const filters = (ctx.state.datasetFilters ||= {
    treeScope: "",
    search: "",
    market: "",
    asset: "",
    frequency: "",
    status: "",
    sort: "dataset",
    direction: 1,
    offset: 0,
  });
  const availableStatuses = statuses.filter(([key]) => !key || rows.some((r) => matchesStatus(r, key)));
  const linkedStatus = ctx.routeParams.get("status");
  if (ctx.routeChanged && linkedStatus) {
    Object.assign(filters, { treeScope: "", search: "", market: "", asset: "", frequency: "", status: linkedStatus, offset: 0 });
  }
  if (!availableStatuses.some(([key]) => key === filters.status)) filters.status = "";
  const rowsInScope = () => rows.filter((row) => matchesCatalogScope(row, filters.treeScope || ""));
  let scopedRows = rowsInScope();
  if (!scopedRows.length && filters.treeScope) {
    Object.assign(filters, { treeScope: "", market: "", asset: "", frequency: "", offset: 0 });
    scopedRows = rows;
  }
  const assets = () => categoryOptions(scopedRows.filter((r) => !filters.market || r.market === filters.market), "asset");
  const view = $("#view");
  renderMarkup(view, `
    <div${rows.length ? ' class="catalog-filter-layout"' : ""}>
    ${rows.length ? '<aside id="dataset-tree" aria-label="数据目录筛选"></aside>' : ""}
    <section class="panel catalog-list">
      <div class="catalog-toolbar">
        <label class="catalog-search">
          <input id="dataset-search" type="search" placeholder="搜索名称、市场、资产或频率" value="${esc(filters.search)}" aria-label="搜索数据集" autocomplete="off">
        </label>
        <div class="catalog-selects" role="group" aria-label="数据范围">
          <label>市场<select id="market-filter" aria-label="市场筛选">${options(categoryOptions(scopedRows, "market"), filters.market, "全部市场")}</select></label>
          <label>资产<select id="asset-filter" aria-label="资产筛选">${options(assets(), filters.asset, "全部资产")}</select></label>
          <label>频率<select id="frequency-filter" aria-label="频率筛选">${options(categoryOptions(scopedRows, "frequency"), filters.frequency, "全部频率")}</select></label>
        </div>
        <span class="panel-meta" id="dataset-count"></span>
      </div>
      <div class="catalog-status-bar" id="dataset-status" role="group" aria-label="状态筛选">
        ${availableStatuses.map(([key, title]) => `<button class="catalog-chip" type="button" data-dataset-status="${key}">${title}<span></span></button>`).join("")}
      </div>
      <div class="table-scroll" id="dataset-list">
        <table id="dataset-table" aria-label="数据集">
          <thead><tr>${columns.map(([key, title]) =>
            key ? `<th scope="col" ${key === "bytes" ? 'class="numeric"' : ""}><button type="button" class="sort-button" data-dataset-sort="${key}">${title}<span aria-hidden="true"></span></button></th>`
              : `<th scope="col">${title}</th>`,
          ).join("")}<th scope="col" class="catalog-transfer-cell">操作</th></tr></thead>
          <tbody></tbody>
        </table>
      </div>
      <div id="dataset-pages"></div>
    </section>
    </div>
    ${transferDialogs}`);

  const list = $("#dataset-list", view);
  const downloadDialog = $("#download-dialog", view);
  const subscriptionDialog = $("#subscription-editor", view);
  const deleteDialog = $("#delete-local-dialog", view);
  async function refreshData() {
    await ctx.reloadSummary();
    if (ctx.live()) await ctx.render();
  }
  const download = mountDownloadDialog(ctx, downloadDialog, refreshData);
  const deleteLocal = mountDeleteLocalDialog(ctx, deleteDialog, refreshData);
  const subscription = mountSubscriptionDialog(ctx, subscriptionDialog, refreshSubscriptions);
  let subscriptions = new Map();
  let canDeleteLocal;

  function paintActions() {
    for (const element of $$("[data-scope]", list)) {
      const scope = element.dataset.scope;
      const plan = subscriptions.get(scope);
      updateSubscribeButton($("[data-subscribe]", element), plan);
      renderMarkup($(".scope-subscription-start", element), subscriptionStatus(plan));
      $("[data-delete-local]", element).hidden = !canDeleteLocal;
      $("[data-download]", element).disabled = Boolean(byScope.get(scope).subscriptionOnly);
    }
  }

  function readSubscriptions(result) {
    subscriptions = new Map(result.subscriptions.map((row) => [row.id, row]));
    canDeleteLocal = result.local_data_can_delete === true;
    subscription.update(result.subscriptions, result.settings.sources[0] ?? result.default_catalog_source);
  }

  async function refreshSubscriptions() {
    const result = await ctx.api("settings");
    if (!ctx.live()) return;
    readSubscriptions(result);
    if (rows.some((row) => row.subscriptionOnly && !subscriptions.has(row.scope))) await ctx.render();
    else paintActions();
  }

  readSubscriptions(settings);
  list.onclick = (event) => {
    const button = event.target.closest("[data-delete-local], [data-subscribe], [data-download]");
    if (!button || button.disabled || downloadDialog.open || subscriptionDialog.open || deleteDialog.open) return;
    const row = byScope.get(button.closest("[data-scope]").dataset.scope);
    if (button.hasAttribute("data-download")) download(row, {}, button);
    else if (button.hasAttribute("data-subscribe")) subscription.open(row, button);
    else if (canDeleteLocal) deleteLocal({ ...row, subscription: subscriptions.get(row.scope) }, button);
  };

  function paint() {
    const search = filters.search.trim().toLowerCase().split(/\s+/).filter(Boolean);
    const matching = scopedRows.filter((r) => {
      if (filters.market && r.market !== filters.market) return false;
      if (filters.asset && r.asset !== filters.asset) return false;
      if (filters.frequency && r.frequency !== filters.frequency) return false;
      const description = `${datasetLabel(r)} ${r.dataset} ${datasetName(r)} ${r.frequency} ${categoryLabel(r, "frequency")}`.toLowerCase();
      return search.every((term) => description.includes(term));
    });
    const filtered = matching.filter((r) => !filters.status || matchesStatus(r, filters.status));
    filtered.sort((a, b) => compare(a, b, filters));
    filters.offset = Math.min(filters.offset, Math.max(0, Math.ceil(filtered.length / pageSize) - 1) * pageSize);
    const result = { total: filtered.length, offset: filters.offset, limit: pageSize };
    const subset = filtered.slice(filters.offset, filters.offset + pageSize);
    $("#dataset-count", view).textContent = `${num(filtered.length)} 个数据范围`;
    renderMarkup($("#dataset-table tbody", view), subset.length ? datasetRows(subset)
      : `<tr><td colspan="${columns.length + 1}" class="empty-cell">${rows.length ? "没有匹配的数据集" : "目录为空。更新磁力链接后可浏览数据集。"}</td></tr>`);
    renderMarkup($("#dataset-pages", view), filtered.length > pageSize ? pager(result, "datasets") : "");
    $("#dataset-status", view).hidden = availableStatuses.length < 3 && !filters.status;
    $$("[data-dataset-status]", view).forEach((button) => {
      const key = button.dataset.datasetStatus;
      button.setAttribute("aria-pressed", String(filters.status === key));
      $("span", button).textContent = num(key ? matching.filter((r) => matchesStatus(r, key)).length : matching.length);
    });
    $$("[data-dataset-sort]", view).forEach((button) => {
      const active = filters.sort === button.dataset.datasetSort;
      button.parentElement.setAttribute("aria-sort", active ? filters.direction === 1 ? "ascending" : "descending" : "none");
      $("span", button).textContent = active ? filters.direction === 1 ? "↑" : "↓" : "";
    });
    bindPager("datasets", result, (offset) => {
      filters.offset = offset;
      paint();
    });
    paintActions();
    bindDatasetLinks(ctx, list);
  }
  function filter(key, value) {
    filters[key] = value;
    filters.offset = 0;
    paint();
  }
  if (rows.length) {
    mountCatalogTree($("#dataset-tree", view), rows, filters.treeScope || "", (path) => {
      Object.assign(filters, { treeScope: path, market: "", asset: "", frequency: "", offset: 0 });
      scopedRows = rowsInScope();
      renderMarkup($("#market-filter", view), options(categoryOptions(scopedRows, "market"), "", "全部市场"));
      renderMarkup($("#asset-filter", view), options(assets(), "", "全部资产"));
      renderMarkup($("#frequency-filter", view), options(categoryOptions(scopedRows, "frequency"), "", "全部频率"));
      paint();
    });
  }
  $("#dataset-search", view).oninput = (event) => filter("search", event.target.value);
  $("#market-filter", view).onchange = (event) => {
    filters.market = event.target.value;
    const current = assets();
    if (!current.some(([asset]) => asset === filters.asset)) filters.asset = "";
    renderMarkup($("#asset-filter", view), options(current, filters.asset, "全部资产"));
    filter("market", filters.market);
  };
  $("#asset-filter", view).onchange = (event) => filter("asset", event.target.value);
  $("#frequency-filter", view).onchange = (event) => filter("frequency", event.target.value);
  $$("[data-dataset-status]", view).forEach((button) => {
    button.onclick = () => filter("status", button.dataset.datasetStatus);
  });
  $$("[data-dataset-sort]", view).forEach((button) => {
    button.onclick = () => {
      const sort = button.dataset.datasetSort;
      filters.direction = sort === filters.sort ? -filters.direction : (["dataset", "frequency"].includes(sort) ? 1 : -1);
      filter("sort", sort);
    };
  });
  paint();
}
