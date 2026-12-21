import { renderMarkup, workbench } from "../vue-workbench.js";
import {
  $, $$, bindPager, bytes, esc, metric, num, options, pager, pill, scopeLabel, table,
} from "../ui.js";
import { bindPackages, packageColumns } from "../components/packages.js";
import { mountDetailTree } from "../components/catalog-tree.js";
import { mountDownloadDialog } from "../components/download-dialog.js";

const statusKeys = ["local", "missing", "revision", "downloading", "no_peers", "anomaly", "pending"];
const statusText = (ctx, status) => status === "no_peers" ? "等待节点" : ctx.label(status);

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
  renderMarkup(target, `
    <div class="catalog-layout">
      <aside class="catalog-tree" aria-label="数据目录层级"></aside>
      <section class="panel catalog-packages">
        <div class="panel-header catalog-package-heading">
          <div><h2>数据包</h2><span class="panel-meta catalog-date">${esc(dateRange(summary))}</span></div>
          <button type="button" class="button button-primary" id="catalog-range-download"><svg class="ui-icon" aria-hidden="true"><use href="/static/icons.svg#download"/></svg>批量下载</button>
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
  `);
  function selectPeriod(nextYear, nextMonth) {
    ctx.state.year = nextYear || null;
    ctx.state.month = nextMonth || null;
    ctx.state.catalogOffset = 0;
    ctx.render();
  }
  mountDetailTree($(".catalog-tree", target), ctx.summary.datasets, ctx.selection(), (dataset, frequency) => {
    ctx.navigate("detail", { dataset, frequency, tab: "coverage" });
  });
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

function fieldChildren(field) {
  const list = Array.isArray(field.fields) ? [...field.fields] : [];
  if (field.items) list.push(field.items);
  return list;
}

function collectExpandablePaths(fields, out = new Set()) {
  for (const field of fields) {
    const children = fieldChildren(field);
    if (children.length) {
      out.add(field.path);
      collectExpandablePaths(children, out);
    }
  }
  return out;
}

function filterFieldTree(fields, query) {
  if (!query) return fields;
  const q = query.toLowerCase();
  const kept = [];
  for (const field of fields) {
    const haystack = [
      field.name, field.path, field.type, field.logical_type,
      field.description, field.unit, field.group_label,
    ].filter(Boolean).join(" ").toLowerCase();
    const matchedSelf = haystack.includes(q);
    const filteredChildren = Array.isArray(field.fields)
      ? filterFieldTree(field.fields, query)
      : null;
    const filteredItems = field.items
      ? (filterFieldTree([field.items], query)[0] || null)
      : null;
    if (matchedSelf || (filteredChildren && filteredChildren.length) || filteredItems) {
      kept.push({
        ...field,
        fields: matchedSelf ? field.fields : filteredChildren,
        items: matchedSelf ? field.items : filteredItems,
      });
    }
  }
  return kept;
}

function formatFieldType(field) {
  const base = field.type || field.physical_type || "待核对";
  const logical = field.logical_type ? ` <span class="pill">${esc(field.logical_type)}</span>` : "";
  const mismatch = field.type_verified === false
    ? ` <span class="pill is-failed" title="物理类型：${esc(field.physical_type || "")}">类型不一致</span>`
    : "";
  return `<code>${esc(base)}</code>${logical}${mismatch}`;
}

function renderFieldRows(fields, depth, expanded, forceExpand) {
  let html = "";
  for (const field of fields) {
    const children = fieldChildren(field);
    const hasChildren = children.length > 0;
    const isExpanded = forceExpand || expanded.has(field.path);
    const indent = depth * 18;
    const toggle = hasChildren
      ? `<button type="button" class="text-link schema-toggle" data-schema-toggle="${esc(field.path)}" aria-expanded="${isExpanded}">${isExpanded ? "▾" : "▸"}</button> `
      : `<span class="schema-leaf-spacer"></span>`;
    const defaultCell = field.default_value === true ? "true" : field.default_value === false ? "false" : "—";
    html += `<tr data-schema-depth="${depth}">
      <td style="padding-left:${12 + indent}px">${toggle}<code>${esc(field.name)}</code></td>
      <td>${formatFieldType(field)}</td>
      <td>${esc(field.description || "—")}</td>
      <td>${esc(field.unit || "—")}</td>
      <td>${defaultCell === "—" ? "—" : `<code>${defaultCell}</code>`}</td>
    </tr>`;
    if (hasChildren && isExpanded) {
      html += renderFieldRows(children, depth + 1, expanded, forceExpand);
    }
  }
  return html;
}

function renderSchemaSection(target, ctx, schema, summary, definition) {
  const allFields = Array.isArray(definition?.fields) && definition.fields.length
    ? definition.fields
    : (schema.field_order || Object.keys(schema.fields)).map((field) => ({
        name: field,
        path: field,
        type: schema.fields[field] || null,
        physical_type: schema.fields[field] || null,
        description: null,
        unit: null,
        default_value: null,
      }));
  const groups = definition?.groups || {};
  const groupKeys = Object.keys(groups);
  const hasGroups = groupKeys.length > 0;
  const expandable = collectExpandablePaths(allFields);
  for (const key of groupKeys) expandable.add(`group:${key}`);

  const uiState = (ctx.state.schemaTree ??= { expanded: new Set(), initialized: false, query: "" });
  if (!uiState.initialized) {
    for (const key of expandable) uiState.expanded.add(key);
    uiState.initialized = true;
  }

  const paint = () => {
    const query = uiState.query.trim();
    const forceExpand = Boolean(query);
    const filtered = filterFieldTree(allFields, query);
    let bodyHtml = "";
    if (!filtered.length) {
      bodyHtml = `<tr><td colspan="5" class="muted">未找到匹配的字段</td></tr>`;
    } else if (hasGroups) {
      const grouped = new Map();
      const ungrouped = [];
      for (const f of filtered) {
        if (f.group && groups[f.group]) {
          if (!grouped.has(f.group)) grouped.set(f.group, []);
          grouped.get(f.group).push(f);
        } else {
          ungrouped.push(f);
        }
      }
      for (const key of groupKeys) {
        const members = grouped.get(key);
        if (!members || !members.length) continue;
        const gPath = `group:${key}`;
        const open = forceExpand || uiState.expanded.has(gPath);
        bodyHtml += `<tr class="schema-group-row">
          <td colspan="5">
            <button type="button" class="text-link schema-toggle" data-schema-toggle="${esc(gPath)}" aria-expanded="${open}">${open ? "▾" : "▸"} <strong>${esc(groups[key])}</strong></button>
            <span class="muted">（${members.length} 个字段）</span>
          </td>
        </tr>`;
        if (open) bodyHtml += renderFieldRows(members, 1, uiState.expanded, forceExpand);
      }
      if (ungrouped.length) bodyHtml += renderFieldRows(ungrouped, 0, uiState.expanded, forceExpand);
    } else {
      bodyHtml = renderFieldRows(filtered, 0, uiState.expanded, forceExpand);
    }

    const statusNotices = [];
    if (definition?.error) statusNotices.push(`<div class="callout error-callout">${esc(definition.error)}</div>`);
    if (definition?.status === "missing") statusNotices.push(`<p class="panel-note">当前数据集未提供 schema.json，以下展示来自 index.json 的基础字段列表。</p>`);
    if (!definition?.physical_verified) statusNotices.push(`<p class="panel-note">本地暂无已校验 Parquet，当前仅展示目录声明，尚未核对物理类型。</p>`);
    if (Array.isArray(definition?.warnings) && definition.warnings.length) {
      statusNotices.push(`<div class="callout">${definition.warnings.map((w) => `<div>${esc(w)}</div>`).join("")}</div>`);
    }

    renderMarkup(target, `
      <dl class="facts">
        <div class="fact"><dt>目录记录行数</dt><dd>${num(summary.published_rows)}</dd></div>
        <div class="fact"><dt>标的数</dt><dd>${summary.published_instruments == null ? "见单包" : num(summary.published_instruments)}</dd></div>
        <div class="fact"><dt>标的列</dt><dd>${esc(schema.instrument_column)}</dd></div>
        <div class="fact"><dt>时间列</dt><dd>${esc(schema.time_column)}</dd></div>
      </dl>
      ${statusNotices.join("")}
      <div class="action-row" style="margin: 12px 0;">
        <input id="schema-search" type="search" placeholder="搜索字段名、说明、类型或单位…" value="${esc(uiState.query)}" style="flex:1; max-width:360px;">
        <button type="button" class="button button-small" id="schema-expand-all">全部展开</button>
        <button type="button" class="button button-small" id="schema-collapse-all">全部折叠</button>
      </div>
      <div class="table-wrap">
        <table class="data-table schema-tree-table">
          <thead><tr><th>字段名称</th><th>数据类型</th><th>字段说明</th><th>单位</th><th>默认值</th></tr></thead>
          <tbody>${bodyHtml}</tbody>
        </table>
      </div>
    `);
    const search = $("#schema-search", target);
    search.oninput = () => {
      const pos = search.selectionStart;
      uiState.query = search.value;
      paint();
      const next = $("#schema-search", target);
      if (next) {
        next.focus();
        try { next.setSelectionRange(pos, pos); } catch {}
      }
    };
    $("#schema-expand-all", target).onclick = () => {
      uiState.expanded = new Set(expandable);
      paint();
    };
    $("#schema-collapse-all", target).onclick = () => {
      uiState.expanded = new Set();
      paint();
    };
    $$("[data-schema-toggle]", target).forEach((btn) => {
      btn.onclick = () => {
        const key = btn.dataset.schemaToggle;
        if (uiState.expanded.has(key)) uiState.expanded.delete(key);
        else uiState.expanded.add(key);
        paint();
      };
    });
  };
  paint();
}

export async function detail(ctx) {
  const data = await ctx.api("dataset", ctx.selection());
  if (!ctx.live()) return;
  const { schema, schema_definition: schemaDefinition, summary } = data;
  const tab = ctx.state.detailTab || "coverage";
  workbench.title = scopeLabel(summary);
  renderMarkup($("#view"), `
    <div class="dataset-identity">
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
    <dialog id="download-dialog" class="drawer" aria-labelledby="download-title"></dialog>`);
  $("#detail-query").onclick = () => ctx.navigate("query", ctx.selection());
  $$("[data-detail-tab]").forEach((button) =>
    (button.onclick = () => ctx.navigate("detail", { tab: button.dataset.detailTab })),
  );
  const target = $("#detail-body");
  if (tab === "fields") {
    renderSchemaSection(target, ctx, schema, summary, schemaDefinition);
  } else {
    await distribution(ctx, target, summary);
  }
}
