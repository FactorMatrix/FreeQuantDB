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
  const sel = ctx.selection();
  const browsing = await ctx.api("browse", {
    scope: sel.scope, year, month, status: catalogStatus, limit: 30, offset: catalogOffset || 0,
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
  mountDetailTree($(".catalog-tree", target), ctx.summary.datasets, ctx.selection(), (dataset, frequency, scope) => {
    ctx.navigate("detail", { dataset, frequency, scope, tab: "coverage" });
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
  if (field.keys) list.push(field.keys);
  if (field.values) list.push(field.values);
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

function collectGroupPaths(groups, prefix = "", out = new Set()) {
  if (!groups || typeof groups !== "object") return out;
  for (const [key, spec] of Object.entries(groups)) {
    const path = prefix ? `${prefix}.${key}` : key;
    out.add(`group:${path}`);
    if (spec && typeof spec === "object" && spec.groups) {
      collectGroupPaths(spec.groups, path, out);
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
      field.name, field.path, field.label, field.type, field.logical_type,
      field.description, field.unit, field.group_label, field.group,
    ].filter(Boolean).join(" ").toLowerCase();
    const matchedSelf = haystack.includes(q);
    const filteredChildren = Array.isArray(field.fields)
      ? filterFieldTree(field.fields, query)
      : null;
    const filteredItems = field.items
      ? (filterFieldTree([field.items], query)[0] || null)
      : null;
    const filteredKeys = field.keys
      ? (filterFieldTree([field.keys], query)[0] || null)
      : null;
    const filteredValues = field.values
      ? (filterFieldTree([field.values], query)[0] || null)
      : null;
    if (matchedSelf || (filteredChildren && filteredChildren.length) || filteredItems || filteredKeys || filteredValues) {
      kept.push({
        ...field,
        fields: matchedSelf ? field.fields : filteredChildren,
        items: matchedSelf ? field.items : filteredItems,
        keys: matchedSelf ? field.keys : filteredKeys,
        values: matchedSelf ? field.values : filteredValues,
      });
    }
  }
  return kept;
}

function formatFieldType(field) {
  const base = field.type || field.physical_type || "未知";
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
    const nullableText = field.nullable === true ? "是" : field.nullable === false ? "否" : "—";
    const defaultCell = field.default_value === true ? "true" : field.default_value === false ? "false" : "—";
    html += `<tr data-schema-depth="${depth}">
      <td style="padding-left:${12 + indent}px">${toggle}<code title="${esc(field.path)}">${esc(field.name)}</code></td>
      <td>${esc(field.label || "—")}</td>
      <td>${formatFieldType(field)}</td>
      <td>${esc(field.unit || "—")}</td>
      <td>${nullableText}</td>
      <td>${esc(field.description || "—")}</td>
      <td>${defaultCell === "—" ? "—" : `<code>${defaultCell}</code>`}</td>
    </tr>`;
    if (hasChildren && isExpanded) {
      html += renderFieldRows(children, depth + 1, expanded, forceExpand);
    }
  }
  return html;
}

function renderGroupTree(groups, fieldsByGroup, prefix, depth, expanded, forceExpand) {
  let html = "";
  for (const [key, rawSpec] of Object.entries(groups || {})) {
    const path = prefix ? `${prefix}.${key}` : key;
    const label = typeof rawSpec === "string" ? rawSpec : (rawSpec?.label || key);
    const desc = typeof rawSpec === "object" ? rawSpec?.description : null;
    const subGroups = typeof rawSpec === "object" ? rawSpec?.groups : null;
    const directMembers = fieldsByGroup.get(path) || [];
    const hasSubMatch = subGroups && hasGroupMembers(subGroups, fieldsByGroup, path);
    if (!directMembers.length && !hasSubMatch) continue;
    const gPath = `group:${path}`;
    const open = forceExpand || expanded.has(gPath);
    const indent = depth * 18;
    html += `<tr class="schema-group-row" data-schema-depth="${depth}">
      <td colspan="7" style="padding-left:${12 + indent}px">
        <button type="button" class="text-link schema-toggle" data-schema-toggle="${esc(gPath)}" aria-expanded="${open}">${open ? "▾" : "▸"} <strong>${esc(label)}</strong></button>
        ${desc ? `<span class="muted"> — ${esc(desc)}</span>` : ""}
      </td>
    </tr>`;
    if (open) {
      if (directMembers.length) {
        html += renderFieldRows(directMembers, depth + 1, expanded, forceExpand);
      }
      if (subGroups) {
        html += renderGroupTree(subGroups, fieldsByGroup, path, depth + 1, expanded, forceExpand);
      }
    }
  }
  return html;
}

function hasGroupMembers(groups, fieldsByGroup, prefix) {
  for (const [key, spec] of Object.entries(groups || {})) {
    const path = `${prefix}.${key}`;
    if ((fieldsByGroup.get(path) || []).length) return true;
    if (spec && typeof spec === "object" && spec.groups && hasGroupMembers(spec.groups, fieldsByGroup, path)) {
      return true;
    }
  }
  return false;
}

function renderSchemaSection(target, ctx, schema, summary, definition) {
  const allFields = Array.isArray(definition?.fields) && definition.fields.length
    ? definition.fields
    : (schema.field_order || Object.keys(schema.fields)).map((field) => ({
        name: field,
        path: `/${field}`,
        label: null,
        type: schema.fields[field] || null,
        physical_type: schema.fields[field] || null,
        description: null,
        unit: null,
        nullable: null,
        default_value: null,
      }));
  const groups = definition?.groups || {};
  const hasGroups = Object.keys(groups).length > 0;
  const expandable = collectExpandablePaths(allFields);
  collectGroupPaths(groups, "", expandable);

  const uiState = (ctx.state.schemaTree ??= {
    expanded: new Set(), initialized: false, query: "", viewMode: hasGroups ? "group" : "raw",
  });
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
      bodyHtml = `<tr><td colspan="7" class="muted">未找到匹配的字段</td></tr>`;
    } else if (hasGroups && uiState.viewMode === "group") {
      const fieldsByGroup = new Map();
      const ungrouped = [];
      for (const f of filtered) {
        if (f.group && definition?.group_labels?.[f.group]) {
          if (!fieldsByGroup.has(f.group)) fieldsByGroup.set(f.group, []);
          fieldsByGroup.get(f.group).push(f);
        } else {
          ungrouped.push(f);
        }
      }
      bodyHtml = renderGroupTree(groups, fieldsByGroup, "", 0, uiState.expanded, forceExpand);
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
        <div class="fact"><dt>标的列</dt><dd>${esc(schema.instrument_column || "无")}</dd></div>
        <div class="fact"><dt>时间列</dt><dd>${esc(schema.time_column || "无")}</dd></div>
      </dl>
      ${statusNotices.join("")}
      <div class="action-row" style="margin: 12px 0;">
        <input id="schema-search" type="search" placeholder="搜索字段路径、名称、说明、类型或单位…" value="${esc(uiState.query)}" style="flex:1; max-width:360px;">
        ${hasGroups ? `<button type="button" class="button button-small" id="schema-view-toggle">${uiState.viewMode === "group" ? "按原始字段" : "按分组展示"}</button>` : ""}
        <button type="button" class="button button-small" id="schema-expand-all">全部展开</button>
        <button type="button" class="button button-small" id="schema-collapse-all">全部折叠</button>
      </div>
      <div class="table-wrap">
        <table class="data-table schema-tree-table">
          <thead><tr><th>字段路径</th><th>名称</th><th>类型</th><th>单位</th><th>可空</th><th>说明</th><th>默认值</th></tr></thead>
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
    const viewBtn = $("#schema-view-toggle", target);
    if (viewBtn) {
      viewBtn.onclick = () => {
        uiState.viewMode = uiState.viewMode === "group" ? "raw" : "group";
        paint();
      };
    }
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
  const data = await ctx.api("dataset", { scope: ctx.selection().scope });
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
  $("#detail-query").onclick = () => ctx.navigate("query", { scope: ctx.selection().scope });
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
