import { h, renderContent, renderMarkup } from "../vue-workbench.js";
import { $, $$, coverageStatusLabels, empty, esc, num, scopeLabel, scopeOfRow } from "../ui.js";
import { matchesCatalogScope, mountCatalogTree } from "./catalog-tree.js";

const revisionLabel = coverageStatusLabels.revision;
export const coverageLegend = [
  ["ready", "local"], ["missing", "missing"], ["downloading", "downloading"],
  ["revision", "revision"], ["empty", "empty"], ["no_data", "no-data"],
]
  .map(([status, mark]) => `<span class="coverage-key">
    <i class="coverage-mark is-${mark}" aria-hidden="true"></i>${esc(coverageStatusLabels[status])}
  </span>`).join("");
const coverageLevels = [["year", "年", "往年"], ["month", "月", "本年"], ["day", "日", "本月"]];
const PIN_STORAGE_KEY = "fqdb:coverage-pins";
const PAGE_SIZE_STORAGE_KEY = "fqdb:coverage-page-size";
const DEFAULT_COVERAGE_PAGE_SIZE = 10;
const COVERAGE_PAGE_SIZES = [5, 10, 20, 50, 0];
const PIN_COLORS = [
  { key: "red", label: "红色", rank: 0 },
  { key: "amber", label: "橙色", rank: 1 },
  { key: "blue", label: "蓝色", rank: 2 },
  { key: "green", label: "绿色", rank: 3 },
];
const PIN_COLOR_MAP = new Map(PIN_COLORS.map((item) => [item.key, item]));
const PIN_ICON_SVG = `<svg class="coverage-pin-icon" viewBox="0 0 16 16" aria-hidden="true"><path d="M9.8 1.7a1 1 0 0 1 1.4 0l3.1 3.1a1 1 0 0 1-.2 1.6l-1.9.9-2.1 2.1.5 2.7a.7.7 0 0 1-1.2.6L6.6 9.9l-3.7 3.7-.8-.8 3.7-3.7-2.8-2.8a.7.7 0 0 1 .6-1.2l2.7.5 2.1-2.1.9-1.9a1 1 0 0 1 .5-.5z"/></svg>`;

function loadCoveragePins() {
  try {
    const raw = localStorage.getItem(PIN_STORAGE_KEY);
    if (!raw) return {};
    const parsed = JSON.parse(raw);
    if (!parsed || typeof parsed !== "object") return {};
    const cleaned = {};
    for (const [scope, color] of Object.entries(parsed)) {
      if (PIN_COLOR_MAP.has(color)) cleaned[scope] = color;
    }
    return cleaned;
  } catch {
    return {};
  }
}

function saveCoveragePins(pins) {
  try {
    localStorage.setItem(PIN_STORAGE_KEY, JSON.stringify(pins));
  } catch {
    /* Ignore storage quota or private-mode failures. */
  }
}

function loadCoveragePageSize() {
  try {
    const raw = localStorage.getItem(PAGE_SIZE_STORAGE_KEY);
    if (raw == null) return DEFAULT_COVERAGE_PAGE_SIZE;
    const parsed = Number(raw);
    return COVERAGE_PAGE_SIZES.includes(parsed) ? parsed : DEFAULT_COVERAGE_PAGE_SIZE;
  } catch {
    return DEFAULT_COVERAGE_PAGE_SIZE;
  }
}

function saveCoveragePageSize(limit) {
  try {
    localStorage.setItem(PAGE_SIZE_STORAGE_KEY, String(limit));
  } catch {
    /* Ignore storage quota or private-mode failures. */
  }
}
const awaitingCoverage = (result) => result.catalog_ready === false || result.verification === "pending";
const nativeKinds = { year: "年包", month: "月包", day: "日包" };
const count = (counts) => Object.values(counts).reduce((total, value) => total + value, 0);
const periodDate = (period) => [period.slice(0, 4), period.slice(4, 6), period.slice(6)].filter(Boolean).join("-");
const timelineCellLabel = ({ period, status, revision }) =>
  [periodDate(period), coverageStatusLabels[status] || (revision && "含需替换的数据包")].filter(Boolean).join(" · ");

async function openCoveragePackage(ctx, path) {
  const { openPackage } = await import("./packages.js");
  if (ctx.live()) await openPackage(ctx, path, { coverage: true });
}

function coverageYearBounds(row, currentYear) {
  const dates = [row.start_date, row.provided_range?.start_date, ...Object.keys(row.period_states || {})];
  const earliest = dates.reduce((year, date) => date ? Math.min(year, Number(date.slice(0, 4))) : year, currentYear);
  const first = Math.max(earliest, currentYear - 99, 1);
  return { first_year: String(first).padStart(4, "0"), last_year: String(currentYear).padStart(4, "0") };
}

function timelineTick(period) {
  return periodDate(period).replaceAll("-", ".");
}

function syncTimelineRange(strip) {
  const slots = Array.from(strip.children);
  const start = strip.scrollLeft;
  const end = start + strip.clientWidth;
  const first = slots.find((slot) => slot.offsetLeft + slot.offsetWidth > start);
  const last = slots.findLast((slot) => slot.offsetLeft < end);
  if (!first || !last) return;
  const periods = [first, last].map((slot) => slot.dataset.coveragePeriod || slot.dataset.period);
  const range = strip.previousElementSibling;
  $$("time", range).forEach((time, i) => {
    const period = periods[i];
    time.dateTime = periodDate(period);
    time.textContent = timelineTick(period);
  });
  const singlePeriod = first === last;
  $(".coverage-range-end", range).hidden = singlePeriod;
  const caption = (singlePeriod ? periods.slice(0, 1) : periods).map(timelineTick).join(" -> ");
  const name = `${range.dataset.label} · ${caption}`;
  range.setAttribute("aria-label", name);
  range.title = name;
}

function timelineCell(row, level, title) {
  const units = row.coverage_timeline[level];
  if (!units.length) return `<td data-coverage-level="${level}"><span class="muted">—</span></td>`;
  const axis = units.map(({ period }) => period);

  const byPeriod = new Map(units.map((unit) => [unit.period, unit]));
  const lastPeriod = units.at(-1).period;
  const cells = axis.map((period) => {
    const unit = byPeriod.get(period);
    if (!unit) return `<span class="coverage-timeline-spacer" aria-hidden="true" data-period="${esc(period)}"></span>`;
    const detail = timelineCellLabel(unit);
    return `<button type="button" class="coverage-timeline-cell" data-coverage-period="${esc(period)}"
      ${unit.status ? `data-coverage-status="${esc(unit.status)}"` : ""} ${unit.revision ? "data-coverage-revision" : ""}
      ${period === lastPeriod ? "" : 'tabindex="-1"'} aria-haspopup="dialog" aria-controls="coverage-details"
      aria-label="${esc(detail)}" title="${esc(detail)}"></button>`;
  }).join("");
  const name = `${scopeLabel(row)} · ${title}`;
  return `<td data-coverage-level="${level}">
    <div class="coverage-timeline-group">
      <button class="coverage-timeline-range" type="button" data-coverage-group="${level}"
        data-coverage-target="${esc(lastPeriod)}" data-label="${esc(name)}"
        aria-haspopup="dialog" aria-controls="coverage-details" aria-label="${esc(name)}">
        <time></time><span class="coverage-range-end"> <span class="coverage-range-arrow">-&gt;</span> <time></time></span>
      </button>
      <div class="coverage-timeline" role="group" aria-label="${esc(name)}">${cells}</div>
    </div>
  </td>`;
}

function recordCountText(state, rows) {
  if (state === "empty") return "0 条";
  return state && state !== "no_data" && rows > 0 ? `${num(rows)} 条` : "";
}

function periodButton(row, level, focus, today, select) {
  const { period, rows, data_status: data, download_status: download } = row;
  const date = periodDate(period);
  const number = Number(date.slice(-2));
  const dateText = level === "month" ? `${number}月` : level === "day" ? number : date;
  const state = level === "day" ? download || data : row.archive_status;
  const recordCount = level === "day" ? rows : row.archive_rows;
  const records = recordCountText(state, recordCount);
  const status = coverageStatusLabels[state];
  const summary = records ? `${date} · ${records}` : date;
  const detail = status ? `${summary} · ${status}` : summary;
  const parts = records.split(",");
  return h("button", {
    key: period,
    class: "coverage-period",
    type: "button",
    [`data-coverage-${level}`]: period,
    "data-data-status": data ?? "",
    "data-download-status": download || null,
    "data-coverage-status": state || null,
    "data-coverage-summary": level === "day" ? summary : null,
    "data-complete": level !== "day" ? String(row.complete) : null,
    "data-needs-overwrite": row.revision_paths?.length ? "" : null,
    "aria-current": date === today ? "date" : null,
    "aria-pressed": String(focus === period),
    "aria-label": detail,
    title: detail,
    onClick: () => select(row, summary),
  }, [h("strong", dateText), records ? h("span", { class: "coverage-period-records" },
    parts.flatMap((part, i) => i < parts.length - 1 ? [part + ",", h("wbr", { key: i })] : [part])) : null]);
}

function panel(level, title, rows, focus, context, today, select, note) {
  const contextId = level === "year" ? "coverage-selected-year" : `coverage-${level}-context`;
  const headingId = `coverage-${level}-heading`;
  let weekdays = [];
  if (level === "day" && rows.length) {
    const firstWeekday = new Date(`${periodDate(rows[0].period)}T00:00:00Z`).getUTCDay();
    weekdays = [
      ...["一", "二", "三", "四", "五", "六", "日"].map((day) =>
        h("span", { key: day, class: "coverage-weekday", "aria-hidden": "true" }, `周${day}`)),
      ...Array.from({ length: (firstWeekday + 6) % 7 }, (_, key) =>
        h("span", { key, class: "coverage-day-spacer", "aria-hidden": "true" })),
    ];
  }
  const selected = rows.find((row) => row.period === focus);
  const coverage = selected?.complete ? "逐日齐全"
    : selected?.data_status === "data" && selected.missing_days ? `缺 ${num(selected.missing_days)} 天` : "";
  return h("section", {
    key: level, class: "coverage-level coverage-stage", "data-coverage-stage": level,
    "aria-labelledby": headingId, "aria-describedby": contextId,
  }, [
    h("div", { class: "coverage-level-heading" }, [
      h("h3", { id: headingId }, title),
      h("span", { class: "coverage-stage-context", id: contextId }, context),
      coverage ? h("span", { class: "coverage-stage-context", "data-coverage-completeness": "" }, coverage) : null,
    ]),
    h("div", { class: `coverage-periods coverage-periods-${level}` }, [
      ...weekdays, ...rows.map((row) => periodButton(row, level, focus, today, select)),
    ]),
    level === "day" ? h("p", { id: "coverage-day-detail", class: "panel-note", "aria-live": "polite" }, note) : null,
  ]);
}

function revisionActions(paths, period, openPackage) {
  if (!paths?.length) return null;
  const packageName = (path) => {
    const key = path.split("/").at(-1).split(".")[0];
    const kind = { 4: "year", 6: "month", 8: "day" }[key.length];
    return `${periodDate(key)} ${nativeKinds[kind]}`;
  };
  const action = (path, name) => h("button", {
    key: path, class: "button", type: "button", "data-coverage-revision": path, onClick: () => openPackage(path),
  }, name);
  if (paths.length === 1) return h("div", { key: period, class: "coverage-revisions" }, [
    h("strong", packageName(paths[0]) + revisionLabel), action(paths[0], "查看并下载新版"),
  ]);
  return h("details", { key: period, class: "coverage-revisions" }, [
    h("summary", `${period}数据包${revisionLabel}（${num(paths.length)} 个）`),
    h("div", { class: "coverage-revision-actions" }, paths.map((path) => action(path, packageName(path)))),
  ]);
}

export function bindOverviewCoverage(ctx, root) {
  let rows = ctx.summary.datasets;
  const matrix = $("#coverage-matrix-wrap", root);
  const pagination = $("#coverage-pagination", root);
  const pinPopover = $("#coverage-pin-popover", root);
  const footer = $(".coverage-matrix-footer", root);
  const view = $("#coverage-view", root);
  const details = $("#coverage-details", root);
  if (!rows.length) {
    renderMarkup(matrix, empty("暂无数据集", "更新磁力链接后可查看数据包覆盖。"));
    if (pagination) pagination.hidden = true;
    footer.hidden = true;
    return;
  }

  let pins = loadCoveragePins();
  let pageSize = ctx.state.overviewCoveragePageSize ?? loadCoveragePageSize();
  ctx.state.overviewCoveragePageSize = pageSize;
  let pageOffset = ctx.state.overviewCoverageOffset || 0;
  let openPinScope = null;
  let openPinTrigger = null;
  let pinCloseTimer = null;

  let byScope = new Map(rows.map((row) => [row.scope, row]));
  const currentYear = Number(ctx.summary.today?.slice(0, 4)) || new Date().getFullYear();
  const tree = $("#coverage-catalog-tree", root);
  const coverageTotal = $("#coverage-total", root);
  const body = $(".coverage-details-body", details);
  const status = $("#coverage-status", root);
  const heading = $("#coverage-selected-name", root);
  const summary = $("#coverage-summary", root);
  const detailTotal = $("#coverage-detail-total", root);
  const latest = $("#coverage-latest", root);
  let current, trigger, displayed, activeRequest, reconciling, checkTimer;
  let checkDelay = 250;
  let refreshPending = false;
  const reads = new Map();
  const cachedWindows = new Map();
  const downloadKey = () => ctx.overviewActivity?.ids.join(",") ?? (ctx.summary.task_counts.downloading ? null : "");
  const generation = (value = ctx.summary) => value.snapshot?.generation;
  let downloadIds = downloadKey();
  let displayedSummary = ctx.summary;
  const rangeObserver = new ResizeObserver((entries, observer) => {
    for (const { target } of entries) {
      if (target.isConnected) syncTimelineRange(target);
      else observer.unobserve(target);
    }
  });

  function sortRowsByPins(list) {
    return [...list].sort((a, b) => {
      const ca = PIN_COLOR_MAP.get(pins[a.scope])?.rank ?? 99;
      const cb = PIN_COLOR_MAP.get(pins[b.scope])?.rank ?? 99;
      return ca - cb;
    });
  }

  function cancelPinClose() {
    if (pinCloseTimer) {
      clearTimeout(pinCloseTimer);
      pinCloseTimer = null;
    }
  }

  function schedulePinClose() {
    cancelPinClose();
    pinCloseTimer = setTimeout(() => {
      pinCloseTimer = null;
      closePinPopover();
    }, 180);
  }

  function closePinPopover({ restoreFocus = false } = {}) {
    cancelPinClose();
    if (!pinPopover || pinPopover.hidden) return;
    pinPopover.hidden = true;
    if (openPinTrigger?.isConnected) {
      openPinTrigger.setAttribute("aria-expanded", "false");
      if (restoreFocus) openPinTrigger.focus({ preventScroll: true });
    }
    openPinScope = null;
    openPinTrigger = null;
  }

  function openPinMenu(scope, button) {
    if (!pinPopover) return;
    cancelPinClose();
    if (!pinPopover.hidden && openPinScope === scope) return;
    closePinPopover();
    openPinScope = scope;
    openPinTrigger = button;
    button.setAttribute("aria-expanded", "true");
    const activeColor = pins[scope] || null;
    renderMarkup(pinPopover, `
      <div class="coverage-pin-colors" role="group" aria-label="选择图钉颜色置顶">
        ${PIN_COLORS.map(({ key, label }) => `
          <button type="button" class="coverage-pin-choice pin-${key}${activeColor === key ? " is-selected" : ""}"
            data-pin-color="${key}" aria-pressed="${String(activeColor === key)}"
            aria-label="${activeColor === key ? `取消${label}置顶` : `${label}置顶`}"
            title="${activeColor === key ? `点击取消${label}置顶` : `${label}置顶`}">
            ${PIN_ICON_SVG}
          </button>
        `).join("")}
      </div>
    `);
    pinPopover.hidden = false;
    const rect = button.getBoundingClientRect();
    const popRect = pinPopover.getBoundingClientRect();
    const gap = 6;
    const right = rect.right + gap;
    const left = right + popRect.width <= window.innerWidth - 8
      ? right
      : Math.max(8, rect.left - popRect.width - gap);
    const centeredTop = rect.top + (rect.height - popRect.height) / 2;
    const top = Math.max(8, Math.min(centeredTop, window.innerHeight - popRect.height - 8));
    pinPopover.style.left = `${Math.round(left)}px`;
    pinPopover.style.top = `${Math.round(top)}px`;

    $$("[data-pin-color]", pinPopover).forEach((choice) => {
      choice.onclick = (e) => {
        e.stopPropagation();
        const chosen = choice.dataset.pinColor;
        if (pins[scope] === chosen) {
          delete pins[scope];
        } else {
          pins[scope] = chosen;
          pageOffset = 0;
          ctx.state.overviewCoverageOffset = 0;
        }
        saveCoveragePins(pins);
        closePinPopover();
        drawMatrix(ctx.state.overviewCoverageScope);
      };
    });
  }

  function renderCoveragePagination(total, pinnedTotal) {
    if (!pagination) return;
    if (!total) {
      pagination.hidden = true;
      renderMarkup(pagination, "");
      return;
    }
    const effectiveLimit = pageSize > 0 ? pageSize : total;
    if (pageOffset >= total) {
      pageOffset = Math.max(0, Math.floor((total - 1) / effectiveLimit) * effectiveLimit);
      ctx.state.overviewCoverageOffset = pageOffset;
    }
    const start = pageOffset + 1;
    const end = Math.min(total, pageOffset + effectiveLimit);
    const totalPages = Math.max(1, Math.ceil(total / effectiveLimit));
    const currentPage = Math.floor(pageOffset / effectiveLimit) + 1;
    const pinNote = pinnedTotal > 0 ? ` · 已置顶 ${num(pinnedTotal)}` : "";
    pagination.hidden = false;
    renderMarkup(pagination, `
      <span>共 ${num(total)} 个数据集 · ${num(start)}–${num(end)}${pinNote}</span>
      <div class="coverage-pager-controls">
        <label class="coverage-limit-select">
          <span>每页</span>
          <select id="coverage-page-limit" aria-label="每页显示数据集数量">
            ${COVERAGE_PAGE_SIZES.map((size) => `<option value="${size}"${size === pageSize ? " selected" : ""}>${size === 0 ? "全部" : `${size} 个`}</option>`).join("")}
          </select>
        </label>
        <span class="coverage-page-count">第 ${num(currentPage)} / ${num(totalPages)} 页</span>
        <button class="button" type="button" data-coverage-step="prev"${pageOffset === 0 ? " disabled" : ""}>上一页</button>
        <button class="button" type="button" data-coverage-step="next"${pageOffset + effectiveLimit >= total ? " disabled" : ""}>下一页</button>
      </div>
    `);
    const select = $("#coverage-page-limit", pagination);
    if (select) {
      select.onchange = () => {
        pageSize = Number(select.value);
        if (!COVERAGE_PAGE_SIZES.includes(pageSize)) pageSize = DEFAULT_COVERAGE_PAGE_SIZE;
        pageOffset = 0;
        ctx.state.overviewCoveragePageSize = pageSize;
        ctx.state.overviewCoverageOffset = 0;
        saveCoveragePageSize(pageSize);
        drawMatrix(ctx.state.overviewCoverageScope);
      };
    }
    $$("[data-coverage-step]", pagination).forEach((btn) => {
      btn.onclick = () => {
        const step = btn.dataset.coverageStep === "next" ? effectiveLimit : -effectiveLimit;
        pageOffset = Math.max(0, Math.min(pageOffset + step, Math.max(0, (totalPages - 1) * effectiveLimit)));
        ctx.state.overviewCoverageOffset = pageOffset;
        drawMatrix(ctx.state.overviewCoverageScope);
      };
    });
  }

  function showCoverageTotal(filteredRows) {
    const published = filteredRows.reduce((sum, row) => sum + row.published, 0);
    const ready = filteredRows.reduce((sum, row) => sum + (row.counts.local || 0), 0);
    coverageTotal.textContent =
      `${num(filteredRows.length)} 个数据范围 · ${num(ready)} / ${num(published)} 个包就绪`;
  }

  function pinButtonMarkup(row) {
    const color = pins[row.scope] || null;
    const colorInfo = color ? PIN_COLOR_MAP.get(color) : null;
    const label = colorInfo
      ? `${scopeLabel(row)} · 已用${colorInfo.label}图钉置顶（点击更改颜色或取消）`
      : `置顶 ${scopeLabel(row)}`;
    return `<button class="coverage-pin-btn${color ? ` is-pinned pin-${color}` : ""}" type="button"
      data-coverage-pin="${esc(row.scope)}" aria-haspopup="dialog" aria-expanded="false"
      aria-label="${esc(label)}" title="${esc(label)}">${PIN_ICON_SVG}</button>`;
  }

  function rowProgressMarkup(row) {
    const published = Number(row.published || 0);
    const local = Number(row.local || 0);
    if (published <= 0) return "";
    const pct = Math.min(100, Math.max(0, Math.round((local * 100) / published)));
    return `<div class="coverage-row-progress" title="本地 ${num(local)} / 目录 ${num(published)} (${pct}%)">
      <progress class="coverage-row-bar" max="${published}" value="${local}" aria-label="${esc(scopeLabel(row))} 本地覆盖进度"></progress>
      <span class="coverage-row-pct">${num(local)}/${num(published)}</span>
    </div>`;
  }

  function drawMatrix(scope) {
    closePinPopover();
    rangeObserver.disconnect();
    const filteredRows = sortRowsByPins(rows.filter((row) => matchesCatalogScope(row, scope)));
    showCoverageTotal(filteredRows);
    footer.hidden = !filteredRows.length;
    if (!filteredRows.length) {
      if (pagination) pagination.hidden = true;
      renderMarkup(matrix, rows.length ? empty("没有匹配的数据集") : empty("暂无数据集", "更新磁力链接后可查看数据包覆盖。"));
      return;
    }
    const pinnedCount = filteredRows.filter((row) => PIN_COLOR_MAP.has(pins[row.scope])).length;
    renderCoveragePagination(filteredRows.length, pinnedCount);
    const effectiveLimit = pageSize > 0 ? pageSize : filteredRows.length;
    const pageRows = filteredRows.slice(pageOffset, pageOffset + effectiveLimit);
    renderMarkup(matrix, `<table class="coverage-matrix" id="coverage-matrix" aria-label="各数据集的年月日覆盖进度">
      <thead><tr><th class="coverage-row-name" scope="col">数据集</th>
      ${coverageLevels.map(([, title, period]) => `<th scope="col">${title}<span class="coverage-period-caption">（${period}）</span></th>`).join("")}</tr></thead>
      <tbody>${pageRows.map((row) => {
        const pinColor = pins[row.scope] || "";
        return `<tr data-coverage-row="${esc(row.scope)}"${pinColor ? ` data-pin-color="${esc(pinColor)}"` : ""}>
          <th scope="row" class="coverage-row-name">
            <div class="coverage-row-head">
              <div class="coverage-row-top">
                <button class="coverage-row-button" type="button" data-coverage-select="${esc(row.scope)}"
                  aria-haspopup="dialog" aria-controls="coverage-details">
                  <strong>${esc(scopeLabel(row))}</strong>
                </button>
                ${pinButtonMarkup(row)}
              </div>
              <span class="coverage-row-meta">${esc(row.scope)}</span>
              ${rowProgressMarkup(row)}
            </div>
          </th>
          ${coverageLevels.map(([level, title]) => timelineCell(row, level, title)).join("")}
        </tr>`;
      }).join("")}</tbody></table>`);
    $$(".coverage-timeline", matrix).forEach((strip) => {
      strip.onscroll = () => syncTimelineRange(strip);
      strip.scrollLeft = strip.scrollWidth;
      syncTimelineRange(strip);
      rangeObserver.observe(strip);
    });
  }

  function refreshMatrix(datasets) {
    const treeChanged = rows.length !== datasets.length || datasets.some((row, i) =>
      row.scope !== rows[i].scope || scopeLabel(row) !== scopeLabel(rows[i]));
    const periodsChanged = treeChanged || datasets.some((row, i) =>
      coverageLevels.some(([level]) => {
        const before = rows[i].coverage_timeline[level];
        const after = row.coverage_timeline[level];
        return before.length !== after.length || after.some((unit, j) => unit.period !== before[j].period);
      }));
    rows = datasets;
    byScope = new Map(rows.map((row) => [row.scope, row]));
    if (treeChanged) drawTree();
    if (periodsChanged) {
      drawMatrix(ctx.state.overviewCoverageScope);
      return;
    }
    const filteredAll = sortRowsByPins(rows.filter((row) => matchesCatalogScope(row, ctx.state.overviewCoverageScope)));
    for (const tr of $$("[data-coverage-row]", matrix)) {
      const row = byScope.get(tr.dataset.coverageRow);
      if (!row) continue;
      const bar = $(".coverage-row-bar", tr);
      const pctEl = $(".coverage-row-pct", tr);
      const wrap = $(".coverage-row-progress", tr);
      if (bar && pctEl && wrap && row.published > 0) {
        const local = Number(row.local || 0);
        const published = Number(row.published || 0);
        const pct = Math.min(100, Math.max(0, Math.round((local * 100) / published)));
        bar.max = published;
        bar.value = local;
        pctEl.textContent = `${num(local)}/${num(published)}`;
        wrap.title = `本地 ${num(local)} / 目录 ${num(published)} (${pct}%)`;
      }
      for (const cell of $$("[data-coverage-level]", tr)) {
        const units = new Map(row.coverage_timeline[cell.dataset.coverageLevel].map((unit) => [unit.period, unit]));
        for (const button of $$("[data-coverage-period]", cell)) {
          const unit = units.get(button.dataset.coveragePeriod);
          if (!unit) continue;
          if (unit.status) button.dataset.coverageStatus = unit.status;
          else delete button.dataset.coverageStatus;
          button.toggleAttribute("data-coverage-revision", Boolean(unit.revision));
          button.title = timelineCellLabel(unit);
          button.setAttribute("aria-label", button.title);
        }
      }
    }
    showCoverageTotal(filteredAll);
  }

  function drawDetail(result, focus) {
    const pending = awaitingCoverage(result);
    const total = pending ? current.published : result.years.reduce((sum, row) => sum + count(row.counts), 0);
    const ready = pending ? current.counts.local || 0 : result.years.reduce((sum, row) => sum + (row.counts.local || 0), 0);
    detailTotal.textContent = total ? `${num(ready)} / ${num(total)} 个包就绪` : "暂无收录";
    latest.textContent = [
      result.latest_local && `本地数据最新日期 ${result.latest_local}`,
      result.provided_range?.start_date && result.provided_range?.end_date
        ? `目录范围 ${result.provided_range.start_date} — ${result.provided_range.end_date}`
        : result.latest_published && `目录收录至 ${result.latest_published}`,
    ].filter(Boolean).join(" · ");
    summary.hidden = !result.years.length;
    if (!result.years.length) {
      displayed = null;
      renderMarkup(view, empty("暂无已收录数据包"));
      return;
    }
    displayed = result;
    const month = result.year + result.month;
    const yearScope = `${result.year} 年`;
    const monthScope = `${yearScope} ${Number(result.month)} 月`;
    const monthRevisions = result.months.find((row) => row.period === month)?.revision_paths;
    const yearRevisions = result.years.find((row) => row.period === result.year)?.revision_paths;
    const today = result.today || ctx.summary.today || "";
    const previousMonth = $("#coverage-day-context", view)?.textContent;
    const previousMonthScroll = $(".coverage-periods-month", view)?.scrollLeft || 0;
    const chosenDay = result.days.find((row) => row.period === focus.day);
    let note = chosenDay ? [periodDate(chosenDay.period), recordCountText(chosenDay.data_status, chosenDay.rows)]
      .filter(Boolean).join(" · ") : "";
    const openPackage = (path) => ctx.run(() => openCoveragePackage(ctx, path));
    const choosePeriod = ({ period, revision_paths: revisions }) => {
      const requestedMonth = period.slice(4);
      const selector = `[data-coverage-${requestedMonth ? "month" : "year"}="${period}"]`;
      return load({ year: period.slice(0, 4), month: requestedMonth }, selector, !requestedMonth && !!revisions?.length);
    };
    const chooseDay = (day, text) => {
      if (focus.day !== day.period) {
        focus.day = day.period;
        note = text;
        paint();
      }
      if (day.path) openPackage(day.path);
    };
    const openDataset = () => {
      ctx.state.year = result.year;
      ctx.state.month = null;
      ctx.state.catalogStatus = null;
      ctx.state.catalogOffset = 0;
      closeDetails();
      ctx.navigate("detail", {
        scope: scopeOfRow(current),
        year: result.year,
        month: focus.month ? result.month : "",
      });
    };
    function paint() {
      renderContent(view, [
        monthRevisions?.length ? revisionActions(monthRevisions, monthScope, openPackage)
          : revisionActions(yearRevisions, yearScope, openPackage),
        h("div", { key: "stages", class: "coverage-stages" }, [
          panel("year", "年", result.years, result.year, yearScope, today, choosePeriod),
          panel("month", "月", result.months, month, monthScope, today, choosePeriod),
          panel("day", "日", result.days, focus.day || today.replaceAll("-", ""), monthScope, today, chooseDay, note),
        ]),
        h("div", { key: "footer", class: "coverage-footer" }, [h("button", {
          class: "text-link", id: "coverage-open-dataset", type: "button", onClick: openDataset,
        }, "查看数据集详情 →")]),
      ], "coverage-details");
    }
    paint();
    const months = $(".coverage-periods-month", view);
    months.scrollLeft = previousMonth?.startsWith(yearScope) ? previousMonthScroll : 0;
    const selectedMonth = $("[aria-pressed=true]", months);
    if (selectedMonth) {
      const visible = months.getBoundingClientRect();
      const tile = selectedMonth.getBoundingClientRect();
      months.scrollLeft += Math.min(0, tile.left - visible.left) + Math.max(0, tile.right - visible.right);
    }
  }

  // The overview already contains catalog-derived timeline states. Paint the
  // calendar immediately; leave periods without evidence uncolored until the
  // detailed response arrives rather than inventing a data or download state.
  function provisionalCoverage(row, focus, { first_year: first, last_year: last }) {
    const today = ctx.summary.today || new Date().toISOString().slice(0, 10);
    const selectedYear = Number(focus.year || currentYear);
    const selectedMonth = Number(focus.month || (selectedYear === currentYear ? today.slice(5, 7) : 12));
    const timeline = row.coverage_timeline;
    const years = new Map(timeline.year.map((item) => [item.period, item]));
    const months = new Map(timeline.month.map((item) => [item.period, item]));
    const days = new Map(timeline.day.map((item) => [item.period, item]));
    const pad = (n) => String(n).padStart(2, "0");
    const year = String(selectedYear).padStart(4, "0");
    const month = pad(selectedMonth);
    const archive = (period, item) => ({ period, counts: {}, archive_status: item?.status || null,
      revision_paths: [], complete: false });
    const yearRows = Array.from({ length: Number(last) - Number(first) + 1 }, (_, i) => {
      const period = String(Number(first) + i).padStart(4, "0");
      return archive(period, years.get(period));
    });
    const monthLimit = selectedYear === currentYear ? Number(today.slice(5, 7)) : 12;
    const monthRows = Array.from({ length: monthLimit }, (_, i) => {
      const period = year + pad(i + 1);
      return archive(period, selectedYear === currentYear ? months.get(period) : null);
    });
    const currentMonth = year + month === today.slice(0, 7).replace("-", "");
    const daysInMonth = new Date(Date.UTC(selectedYear, selectedMonth, 0)).getUTCDate();
    const dayRows = Array.from({ length: daysInMonth }, (_, i) => {
      const period = year + month + pad(i + 1);
      const state = currentMonth ? days.get(period)?.status : null;
      const data = state === "empty" || state === "no_data" ? state : state ? "data" : null;
      return { period, rows: null, data_status: data, download_status: data === "data" ? state : null };
    });
    return { catalog_ready: false, today, year, month, years: yearRows, months: monthRows, days: dayRows,
      provided_range: focus.provided_range || row.provided_range, latest_local: row.latest_local,
      latest_published: row.latest_published };
  }

  function readCoverage(year, month, request) {
    const args = { scope: scopeOfRow(current), ...request.bounds, year, month };
    const key = JSON.stringify([args, request.generation]);
    if (!reads.has(key)) reads.set(key, {
      activity: downloadKey(), response: ctx.api("coverage", args).finally(() => reads.delete(key)),
    });
    const { activity, response } = reads.get(key);
    return response.then((data) => {
      if (isCurrent(request) && activity !== downloadKey()) refreshPending = true;
      return data;
    });
  }

  function windowKey(year, month) {
    return JSON.stringify([current.scope, year || "", month || "", generation()]);
  }

  function isCurrent(request) {
    return ctx.live() && details.open && activeRequest === request && request.generation === generation();
  }

  function stopCheck() {
    clearTimeout(checkTimer);
    checkTimer = undefined;
  }

  function scheduleCheck(request) {
    if (checkTimer !== undefined || !isCurrent(request)) return;
    checkTimer = setTimeout(() => {
      checkTimer = undefined;
      if (isCurrent(request)) void reconcile().catch(() => scheduleCheck(request));
    }, checkDelay);
    checkDelay = Math.min(2 * checkDelay, 5000);
  }

  function cacheWindow(key, data) {
    cachedWindows.set(key, data);
    if (cachedWindows.size > 128) cachedWindows.delete(cachedWindows.keys().next().value);
  }

  function showWindow(data, request) {
    const key = windowKey(data.year, data.month);
    const cached = cachedWindows.get(key);
    if (data.catalog_ready === false) {
      if (cached !== displayed) drawDetail(cached || provisionalCoverage(current, data, request.bounds), request.focus);
    } else {
      cacheWindow(key, data);
      cacheWindow(windowKey(request.window.year, request.window.month), data);
      drawDetail(data, request.focus);
    }
    if (awaitingCoverage(data) || refreshPending) scheduleCheck(request);
  }

  async function readDetail({ year, month }, request) {
    const data = await readCoverage(year, month, request);
    if (!isCurrent(request) || awaitingCoverage(data) || !request.preferRevision) return data;
    request.preferRevision = false;
    const latestRevision = !request.focus.day && data.months.findLast((row) => row.revision_paths?.length);
    return latestRevision && latestRevision.period !== data.year + data.month
      ? readCoverage(year, latestRevision.period.slice(4), request) : data;
  }

  async function reconcile() {
    const request = activeRequest;
    if (!request || !isCurrent(request) || reconciling === request || !displayed || request.loading) return;
    stopCheck();
    reconciling = request;
    refreshPending = false;
    const window = displayed.catalog_ready === false ? request.window : displayed;
    try {
      const result = await readDetail(window, request);
      if (!isCurrent(request)) return;
      const active = document.activeElement;
      const key = ["year", "month", "day", "revision"].map((part) => `data-coverage-${part}`)
        .find((part) => active?.hasAttribute(part));
      const selector = view.contains(active) && (key
        ? `[${key}="${CSS.escape(active.getAttribute(key))}"]`
        : active.id ? `#${CSS.escape(active.id)}` : null);
      showWindow(result, request);
      if (selector) $(selector, view)?.focus({ preventScroll: true });
    } finally {
      if (reconciling === request) reconciling = undefined;
    }
  }

  async function load(focus, returnFocus, preferRevision = false, window = focus) {
    const request = activeRequest = {
      focus, window, generation: generation(), preferRevision, loading: true, bounds: coverageYearBounds(current, currentYear),
    };
    const retrying = status.contains(document.activeElement);
    stopCheck();
    checkDelay = 250;
    refreshPending = false;
    renderContent(status);
    if (!details.open) {
      details.showModal();
      heading.focus({ preventScroll: true });
      body.scrollTop = 0;
    } else if (retrying) heading.focus({ preventScroll: true });
    const key = windowKey(window.year, window.month);
    drawDetail(cachedWindows.get(key) || provisionalCoverage(current, window, request.bounds), focus);
    let retry;
    try {
      const data = await readDetail(window, request);
      if (!isCurrent(request)) return;
      showWindow(data, request);
    } catch (error) {
      if (!isCurrent(request)) return;
      renderContent(status, [error.message + " ", h("button", {
        type: "button", class: "button button-small", onClick: () => load(focus, returnFocus, preferRevision, window),
      }, "重试")]);
      retry = $("button", status);
    } finally {
      if (isCurrent(request)) {
        request.loading = false;
        const active = document.activeElement;
        if (retry && (!details.contains(active) || active === heading)) retry.focus({ preventScroll: true });
        else if (returnFocus && (!details.contains(active) || (retrying && active === heading))) {
          $(returnFocus, view)?.focus({ preventScroll: true });
        }
      }
    }
  }

  function openDetails(row, button) {
    current = row;
    trigger = button;
    displayed = null;
    heading.textContent = scopeLabel(row);
    summary.hidden = true;
    renderContent(view);
    const period = button.dataset.coveragePeriod || button.dataset.coverageTarget || String(currentYear);
    const focus = { year: period.slice(0, 4), month: period.slice(4, 6) };
    if (period.length === 8) focus.day = period;
    return load(focus, undefined, period.length === 4 && button.hasAttribute("data-coverage-revision"));
  }

  function closeDetails() {
    details.close();
    (trigger?.isConnected ? trigger : matrix).focus({ preventScroll: true });
  }

  matrix.addEventListener("pointerover", (event) => {
    const pinBtn = event.target.closest("[data-coverage-pin]");
    if (pinBtn) openPinMenu(pinBtn.dataset.coveragePin, pinBtn);
  });
  matrix.addEventListener("pointerout", (event) => {
    const pinBtn = event.target.closest("[data-coverage-pin]");
    if (!pinBtn) return;
    const related = event.relatedTarget;
    if (related && (pinBtn.contains(related) || pinPopover?.contains(related))) return;
    schedulePinClose();
  });
  if (pinPopover) {
    pinPopover.addEventListener("pointerenter", cancelPinClose);
    pinPopover.addEventListener("pointerleave", (event) => {
      const related = event.relatedTarget;
      if (related && openPinTrigger?.contains(related)) return;
      schedulePinClose();
    });
  }
  matrix.onclick = (event) => {
    const pinBtn = event.target.closest("[data-coverage-pin]");
    if (pinBtn) {
      event.stopPropagation();
      const scope = pinBtn.dataset.coveragePin;
      if (pins[scope]) {
        delete pins[scope];
        saveCoveragePins(pins);
        closePinPopover();
        drawMatrix(ctx.state.overviewCoverageScope);
      } else if (!pinPopover.hidden && openPinScope === scope) {
        closePinPopover({ restoreFocus: true });
      } else {
        openPinMenu(scope, pinBtn);
      }
      return;
    }
    const button = event.target.closest("[data-coverage-select], [data-coverage-period], [data-coverage-group]")
      || event.target.closest(".coverage-timeline-group")?.querySelector("[data-coverage-group]");
    if (!button) return;
    closePinPopover();
    const row = byScope.get(button.closest("[data-coverage-row]").dataset.coverageRow);
    if (row && !details.open) void openDetails(row, button);
  };
  root.addEventListener("click", (event) => {
    if (pinPopover && !pinPopover.hidden && !pinPopover.contains(event.target) && !event.target.closest("[data-coverage-pin]")) {
      closePinPopover();
    }
  });
  document.addEventListener("click", (event) => {
    if (!root.isConnected) return;
    if (pinPopover && !pinPopover.hidden && !root.contains(event.target)) {
      closePinPopover();
    }
  });
  root.addEventListener("keydown", (event) => {
    if (event.key === "Escape" && pinPopover && !pinPopover.hidden) {
      event.stopPropagation();
      closePinPopover({ restoreFocus: true });
    }
  });
  matrix.onfocusin = (event) => {
    const cell = event.target.closest("[data-coverage-period]");
    if (!cell) return;
    const previous = $("[data-coverage-period]:not([tabindex='-1'])", cell.parentElement);
    if (previous && previous !== cell) previous.tabIndex = -1;
    cell.tabIndex = 0;
  };
  matrix.onkeydown = (event) => {
    const current = event.target.closest("[data-coverage-period]");
    if (!current || !["ArrowLeft", "ArrowRight", "Home", "End"].includes(event.key)) return;
    const cells = $$("[data-coverage-period]", current.parentElement);
    const index = cells.indexOf(current);
    const next = event.key === "Home" ? 0 : event.key === "End" ? cells.length - 1
      : index + (event.key === "ArrowLeft" ? -1 : 1);
    event.preventDefault();
    cells[next]?.focus();
  };
  $("#coverage-close-details", root).onclick = closeDetails;
  details.oncancel = (event) => event.preventDefault();
  details.onclose = () => {
    if (details.open) return;
    activeRequest = null;
    stopCheck();
    renderContent(status);
  };
  const refreshCoverage = async () => {
    const nextIds = downloadKey();
    if (!ctx.live()) return;
    const downloadsChanged = nextIds !== downloadIds;
    if (downloadsChanged && !ctx.summary.snapshot && displayedSummary === ctx.summary) {
      await ctx.readSummary();
      if (!ctx.live()) return;
    }
    const summaryChanged = displayedSummary !== ctx.summary;
    const generationChanged = generation(displayedSummary) !== generation();
    if (summaryChanged) {
      displayedSummary = ctx.summary;
      refreshMatrix(displayedSummary.datasets);
    }
    downloadIds = nextIds;
    if (!details.open) return;
    if (summaryChanged) {
      const row = byScope.get(current.scope);
      if (!row) {
        closeDetails();
        return;
      }
      current = row;
      heading.textContent = scopeLabel(row);
      if (generationChanged) {
        const focus = activeRequest.focus;
        const { first_year, last_year } = coverageYearBounds(row, currentYear);
        const nextFocus = focus.year >= first_year && focus.year <= last_year ? focus : { year: last_year };
        const window = nextFocus === focus && displayed?.catalog_ready !== false
          ? displayed ?? undefined : undefined;
        void load(nextFocus, undefined, activeRequest.preferRevision, window);
        return;
      }
    }
    if (downloadsChanged || summaryChanged) refreshPending = true;
    if (refreshPending) {
      const request = activeRequest;
      try {
        await reconcile();
      } catch (error) {
        if (isCurrent(request)) scheduleCheck(request);
      }
    }
  };
  function drawTree() {
    const savedScope = ctx.state.overviewCoverageScope || "";
    const activeScope = rows.some((row) => matchesCatalogScope(row, savedScope)) ? savedScope : "";
    ctx.state.overviewCoverageScope = activeScope;
    tree.hidden = !rows.length;
    mountCatalogTree(tree, rows, activeScope, (scope) => {
      ctx.state.overviewCoverageScope = scope;
      pageOffset = 0;
      ctx.state.overviewCoverageOffset = 0;
      drawMatrix(scope);
    });
  }
  drawTree();
  drawMatrix(ctx.state.overviewCoverageScope);
  return refreshCoverage;
}
