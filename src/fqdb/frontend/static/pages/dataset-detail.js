import {
  $, $$, bindPager, bytes, categoryLabel, datasetLabel, datasetName, esc, metric, num, options, pager, pill, table,
} from "../ui.js";
import { bindPackages, packageColumns } from "../components/packages.js";
import { buildCatalogTree } from "../components/catalog-tree.js";
import { mountDownloadDialog } from "../components/download-dialog.js";

const statusKeys = ["local", "missing", "revision", "downloading", "no_peers", "anomaly", "pending"];
const statusText = (ctx, status) => status === "no_peers" ? "等待节点" : ctx.label(status);

function treeMarkup(ctx) {
  const selected = ctx.selection();
  function render(branch) {
    return [...branch.values()].map((node) => {
      if (node.row) {
        const { dataset, frequency } = node.row;
        const match = selected.dataset === dataset && selected.frequency === frequency;
        return `<button type="button" data-tree-frequency="${esc(frequency)}" data-dataset="${esc(dataset)}" aria-current="${match ? "page" : "false"}" class="${match ? "selected" : ""}">${esc(node.label)}</button>`;
      }
      const open = selected.dataset === node.path || selected.dataset.startsWith(node.path + "/");
      return `<details data-tree-level="${node.level}" ${open ? "open" : ""}>
        <summary>${esc(node.label)}</summary>
        <div class="catalog-branches">${render(node.children)}</div>
      </details>`;
    }).join("");
  }
  return `<div class="tree-title">数据目录</div>${render(buildCatalogTree(ctx.summary.datasets))}`;
}

function dateRange(summary) {
  if (!summary.start_date || !summary.end_date) return "暂无覆盖日期";
  if (summary.start_date === summary.end_date) return summary.start_date;
  return `${summary.start_date} 至 ${summary.end_date}`;
}

function monthButtons(year, month, years) {
  const months = years[year] || [];
  if (!months.length) return "";
  return `<div class="catalog-months" role="group" aria-label="月份">${["", ...months].map((key) =>
    `<button type="button" class="catalog-chip" data-month="${esc(key)}" aria-pressed="${(month || "") === key}">${key ? `${Number(key)} 月` : "全年"}</button>`,
  ).join("")}</div>`;
}

function packageStatusBar(ctx, summary) {
  const items = statusKeys.filter((status) => summary.counts[status]);
  if (items.length < 2) return "";
  return `<div class="catalog-package-stats" aria-label="数据集目录包状态">${items.map((status) =>
    `<span><i class="catalog-marker ${status}" aria-hidden="true"></i>${statusText(ctx, status)}<b>${num(summary.counts[status])}</b></span>`,
  ).join("")}</div>`;
}

async function distribution(ctx, target, summary) {
  const { year, month, catalogStatus, catalogOffset } = ctx.state;
  const browsing = await ctx.api("browse", {
    ...ctx.selection(), year, month, status: catalogStatus, limit: 30, offset: catalogOffset || 0,
  });
  if (!ctx.live()) return;
  target.innerHTML = `
    <div class="catalog-layout">
      <aside class="catalog-tree" aria-label="数据目录层级">${treeMarkup(ctx)}</aside>
      <section class="panel catalog-packages">
        <div class="panel-header catalog-package-heading">
          <div><h2>数据包</h2><span class="panel-meta catalog-date">${esc(dateRange(summary))}</span></div>
          <button type="button" class="button button-primary" id="catalog-range-download"><svg class="ui-icon" aria-hidden="true"><use href="/static/icons.svg#download"/></svg>预览下载</button>
        </div>
        ${packageStatusBar(ctx, summary)}
        <div class="catalog-toolbar catalog-period-toolbar">
          <select id="catalog-year" aria-label="年份">${options(
            browsing.years.map((value) => [value, `${value} 年`]), year, "全部年份",
          )}</select>
          ${monthButtons(year, month, browsing.year_months)}
          <select id="catalog-status" aria-label="包状态筛选">${options(
            statusKeys.map((s) => [s, statusText(ctx, s)]),
            catalogStatus, "全部状态",
          )}</select>
          <span class="panel-meta" id="catalog-count">${num(browsing.total)} 个数据包</span>
        </div>
        ${table(packageColumns, browsing.items, "没有匹配的数据包", "distribution-table")}
        ${browsing.total > browsing.limit ? pager(browsing, "catalog") : ""}
      </section>
    </div>
  `;
  function selectPeriod(nextYear, nextMonth) {
    ctx.state.year = nextYear || null;
    ctx.state.month = nextMonth || null;
    ctx.state.catalogOffset = 0;
    ctx.render();
  }
  $$("[data-tree-frequency]", target).forEach((button) =>
    (button.onclick = () => ctx.navigate("detail", {
      dataset: button.dataset.dataset, frequency: button.dataset.treeFrequency, tab: "coverage",
    })),
  );
  $("#catalog-year", target).onchange = (event) => selectPeriod(event.target.value, null);
  $$("button[data-month]", target).forEach((button) =>
    (button.onclick = () => selectPeriod(year, button.dataset.month)),
  );
  $("#catalog-status", target).onchange = (event) => {
    ctx.state.catalogStatus = event.target.value;
    ctx.state.catalogOffset = 0;
    ctx.render();
  };
  const download = mountDownloadDialog(ctx, $("#download-dialog"), async () => {
    await ctx.reloadSummary();
    if (ctx.live()) await ctx.render();
  });
  $("#catalog-range-download", target).onclick = (event) => download(summary, {
    ...(year ? { year: Number(year) } : {}),
    ...(month ? { month: Number(month) } : {}),
  }, event.currentTarget);
  bindPager("catalog", browsing, (offset) => {
    ctx.state.catalogOffset = offset;
    ctx.render();
  });
  bindPackages(ctx, target);
}

export async function detail(ctx) {
  const data = await ctx.api("dataset", ctx.selection());
  if (!ctx.live()) return;
  const { schema, summary } = data;
  const tab = ctx.state.detailTab || "coverage";
  const heading = datasetLabel(summary);
  const categoryPath = datasetName(summary);
  $("#title").textContent = heading;
  $("#view").innerHTML = `
    <div class="dataset-identity">
      ${categoryPath !== heading ? `<span>${esc(categoryPath)}</span>` : ""}
      <span class="catalog-frequency">${esc(categoryLabel(summary, "frequency"))}</span>
      <code class="catalog-code">${esc(summary.scope)}</code>${pill(summary.status, statusText(ctx, summary.status))}
      <button type="button" class="button button-small" id="detail-query">查询数据</button>
    </div>
    <section class="metric-grid metrics-four catalog-detail-metrics" aria-label="数据集关键指标">
      ${metric(`${num(summary.local)} / ${num(summary.published)}`, "本地 / 目录数据包")}
      ${metric(summary.latest_local || "—", "本地最新记录")}
      ${metric(summary.latest_magnet || "—", "磁力数据最新记录")}
      ${metric(bytes(summary.bytes), "本地体积")}
    </section>
    <section class="panel dataset-workbench">
      <div class="tabs" role="tablist" aria-label="数据集工作区">${[
        ["coverage", "数据目录"], ["fields", "字段"],
      ].map(([id, title]) => `<button class="tab ${tab === id ? "active" : ""}" data-detail-tab="${id}" role="tab" aria-selected="${tab === id}">${title}</button>`).join("")}</div>
      <div id="detail-body" class="tab-body"></div>
    </section>
    <dialog id="download-dialog" class="drawer" aria-labelledby="download-title"></dialog>`;
  $("#detail-query").onclick = () => ctx.navigate("query", ctx.selection());
  $$("[data-detail-tab]").forEach((button) =>
    (button.onclick = () => ctx.navigate("detail", { tab: button.dataset.detailTab })),
  );
  const target = $("#detail-body");
  if (tab === "fields") {
    target.innerHTML = `
      <dl class="facts">
        <div class="fact"><dt>目录记录行数</dt><dd>${num(summary.published_rows)}</dd></div>
        <div class="fact"><dt>标的数</dt><dd>${summary.published_instruments == null ? "见单包" : num(summary.published_instruments)}</dd></div>
        <div class="fact"><dt>标的列</dt><dd>${esc(schema.instrument_column)}</dd></div>
        <div class="fact"><dt>时间列</dt><dd>${esc(schema.time_column)}</dd></div>
      </dl>
      ${table([
        { title: "字段", key: "field" },
        { title: "类型", render: (row) => esc(row.type || "待核对") },
      ], (schema.field_order || Object.keys(schema.fields)).map((field) => ({ field, type: schema.fields[field] })))}
    `;
  } else {
    await distribution(ctx, target, summary);
  }
}
