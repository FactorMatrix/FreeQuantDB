import { $, $$, categoryLabel, coverageStatusLabels, datasetLabel, empty, esc, num } from "../ui.js";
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
const nativeKinds = { year: "年包", month: "月包", day: "日包" };
const count = (counts) => Object.values(counts).reduce((total, value) => total + value, 0);
const periodDate = (period) => [period.slice(0, 4), period.slice(4, 6), period.slice(6)].filter(Boolean).join("-");
const timelineCellLabel = ({ period, status, revision }) =>
  [periodDate(period), coverageStatusLabels[status] || (revision && "含需替换的数据包")].filter(Boolean).join(" · ");

async function openCoveragePackage(ctx, path) {
  const { openPackage } = await import("./packages.js");
  if (ctx.live()) await openPackage(ctx, path, { coverage: true });
}

function coverageYears(row, currentYear) {
  const dates = [row.start_date, row.provided_range?.start_date, ...Object.keys(row.period_states || {})];
  const earliest = dates.reduce((year, date) => date ? Math.min(year, Number(date.slice(0, 4))) : year, currentYear);
  const first = Math.max(earliest, currentYear - 99, 1);
  return Array.from({ length: currentYear - first + 1 }, (_, i) => String(first + i).padStart(4, "0"));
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

function timelineCell(row, level, title, yearAxis) {
  const units = row.coverage_timeline[level];
  if (!units.length) return `<td data-coverage-level="${level}"><span class="muted">—</span></td>`;
  const axis = level === "year" ? yearAxis : units.map(({ period }) => period);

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
  const name = `${datasetLabel(row)} · ${categoryLabel(row, "frequency")} · ${title}`;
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

function periodButton(row, level, focus, today) {
  const { period, rows, data_status: data, download_status: download } = row;
  const date = periodDate(period);
  const number = Number(date.slice(-2));
  const dateText = level === "month" ? `${number}月` : level === "day" ? number : date;
  const state = level === "day" ? download || data : row.archive_status;
  const recordCount = level === "day" ? rows : row.archive_rows;
  const records = state && recordCount > 0 ? `${num(recordCount)} 条` : "";
  const status = coverageStatusLabels[state];
  const summary = records ? `${date} · ${records}` : date;
  const detail = status ? `${summary} · ${status}` : summary;
  return `<button class="coverage-period" type="button" data-coverage-${level}="${esc(period)}"
    data-data-status="${esc(data)}" ${download ? `data-download-status="${esc(download)}"` : ""}
    ${state ? `data-coverage-status="${esc(state)}"` : ""}
    ${level === "day" ? `data-coverage-summary="${esc(summary)}"` : `data-complete="${row.complete}"`}
    ${row.revision_paths?.length ? "data-needs-overwrite" : ""}
    ${date === today ? 'aria-current="date"' : ""}
    aria-pressed="${focus === period}" aria-label="${esc(detail)}" title="${esc(detail)}">
    <strong>${dateText}</strong>
    ${records ? `<span class="coverage-period-records">${esc(records).replaceAll(",", ",<wbr>")}</span>` : ""}
  </button>`;
}

function panel(level, title, rows, focus, context, today) {
  const contextId = level === "year" ? "coverage-selected-year" : `coverage-${level}-context`;
  let weekdays = "";
  if (level === "day" && rows.length) {
    const firstWeekday = new Date(`${periodDate(rows[0].period)}T00:00:00Z`).getUTCDay();
    weekdays = ["一", "二", "三", "四", "五", "六", "日"].map(
      (day) => `<span class="coverage-weekday" aria-hidden="true">周${day}</span>`,
    ).join("") + '<span class="coverage-day-spacer" aria-hidden="true"></span>'.repeat((firstWeekday + 6) % 7);
  }
  const selected = rows.find((row) => row.period === focus);
  const coverage = selected?.complete ? "逐日齐全"
    : selected?.data_status === "data" && selected.missing_days ? `缺 ${num(selected.missing_days)} 天` : "";
  const tiles = rows.map((row) => periodButton(row, level, focus, today));
  return `<section class="coverage-level coverage-stage" data-coverage-stage="${level}" aria-labelledby="coverage-${level}-heading" aria-describedby="${contextId}">
    <div class="coverage-level-heading"><h3 id="coverage-${level}-heading">${esc(title)}</h3>
    <span class="coverage-stage-context" id="${contextId}">${esc(context)}</span>
    ${coverage ? `<span class="coverage-stage-context" data-coverage-completeness>${coverage}</span>` : ""}</div>
    <div class="coverage-periods coverage-periods-${level}">${weekdays}${tiles.join("")}</div>
    ${level === "day" ? '<p id="coverage-day-detail" class="panel-note" aria-live="polite"></p>' : ""}
  </section>`;
}

function revisionActions(paths, period) {
  if (!paths?.length) return "";
  const packageName = (path) => {
    const key = path.split("/").at(-1).split(".")[0];
    const kind = { 4: "year", 6: "month", 8: "day" }[key.length];
    return `${periodDate(key)} ${nativeKinds[kind]}`;
  };
  const action = (path, name) => `<button class="button" type="button" data-coverage-revision="${esc(path)}">${esc(name)}</button>`;
  if (paths.length === 1) return `<div class="coverage-revisions">
    <strong>${esc(packageName(paths[0]))}${revisionLabel}</strong>${action(paths[0], "查看并下载新版")}</div>`;
  return `<details class="coverage-revisions">
    <summary>${esc(period)}数据包${revisionLabel}（${num(paths.length)} 个）</summary>
    <div class="coverage-revision-actions">${paths.map((path) => action(path, packageName(path))).join("")}</div>
  </details>`;
}

export function bindOverviewCoverage(ctx, root) {
  let rows = ctx.summary.datasets;
  const matrix = $("#coverage-matrix-wrap", root);
  const footer = $(".coverage-matrix-footer", root);
  const view = $("#coverage-view", root);
  const details = $("#coverage-details", root);
  if (!rows.length) {
    matrix.innerHTML = empty("暂无数据集", "更新磁力链接后可查看数据包覆盖。");
    footer.hidden = true;
    return;
  }

  let byScope = new Map(rows.map((row) => [row.scope, row]));
  const currentYear = Number(ctx.summary.today?.slice(0, 4)) || new Date().getFullYear();
  const firstYear = rows.reduce(
    (first, row) => Math.min(first, Number(row.coverage_timeline.year[0]?.period || currentYear)), currentYear,
  );
  const yearAxis = Array.from({ length: currentYear - firstYear }, (_, i) => String(firstYear + i).padStart(4, "0"));
  const coverageTotal = $("#coverage-total", root);
  const status = $("#coverage-status", root);
  const heading = $("#coverage-selected-name", root);
  const summary = $("#coverage-summary", root);
  const detailTotal = $("#coverage-detail-total", root);
  const latest = $("#coverage-latest", root);
  let current, trigger, displayed, sequence = 0;
  const downloadKey = () => ctx.overviewActivity?.ids.join(",") ?? (ctx.summary.task_counts.downloading ? null : "");
  let downloadIds = downloadKey();
  let displayedSummary = ctx.summary;
  const rangeObserver = new ResizeObserver((entries, observer) => {
    for (const { target } of entries) {
      if (target.isConnected) syncTimelineRange(target);
      else observer.unobserve(target);
    }
  });

  function rowLabel(row, separator = " · ") {
    return `${datasetLabel(row)}${separator}${categoryLabel(row, "frequency")}`;
  }

  function showCoverageTotal(filteredRows) {
    const published = filteredRows.reduce((sum, row) => sum + row.published, 0);
    const ready = filteredRows.reduce((sum, row) => sum + (row.counts.local || 0), 0);
    coverageTotal.textContent =
      `${num(filteredRows.length)} 个数据范围 · ${num(ready)} / ${num(published)} 个包就绪`;
  }

  function drawMatrix(scope) {
    rangeObserver.disconnect();
    const filteredRows = rows.filter((row) => matchesCatalogScope(row, scope));
    showCoverageTotal(filteredRows);
    footer.hidden = !filteredRows.length;
    if (!filteredRows.length) {
      matrix.innerHTML = empty("没有匹配的数据集");
      return;
    }
    matrix.innerHTML = `<table class="coverage-matrix" id="coverage-matrix" aria-label="各数据集的年月日覆盖进度">
      <thead><tr><th class="coverage-row-name" scope="col">数据集</th>
      ${coverageLevels.map(([, title, period]) => `<th scope="col">${title}<span class="coverage-period-caption">（${period}）</span></th>`).join("")}</tr></thead>
      <tbody>${filteredRows.map((row) => `<tr data-coverage-row="${esc(row.scope)}">
          <th scope="row" class="coverage-row-name">
            <button class="coverage-row-button" type="button" data-coverage-select="${esc(row.scope)}"
              aria-haspopup="dialog" aria-controls="coverage-details">
              <strong>${esc(rowLabel(row, " / "))}</strong>
              <span class="coverage-row-meta">${esc(row.scope)}</span>
            </button>
          </th>
          ${coverageLevels.map(([level, title]) => timelineCell(row, level, title, yearAxis)).join("")}
        </tr>`).join("")}</tbody></table>`;
    $$(".coverage-timeline", matrix).forEach((strip) => {
      strip.onscroll = () => syncTimelineRange(strip);
      strip.scrollLeft = strip.scrollWidth;
      syncTimelineRange(strip);
      rangeObserver.observe(strip);
    });
  }

  function refreshMatrix(datasets) {
    rows = datasets;
    byScope = new Map(rows.map((row) => [row.scope, row]));
    const visible = [];
    for (const tr of $$("[data-coverage-row]", matrix)) {
      const row = byScope.get(tr.dataset.coverageRow);
      if (!row) continue;
      visible.push(row);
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
    showCoverageTotal(visible);
  }

  function drawDetail(result, focus) {
    const total = result.years.reduce((sum, row) => sum + count(row.counts), 0);
    const ready = result.years.reduce((sum, row) => sum + (row.counts.local || 0), 0);
    detailTotal.textContent = total
      ? `${num(ready)} / ${num(total)} 个包就绪`
      : "暂无收录";
    latest.textContent = [
      result.latest_local && `本地数据最新日期 ${result.latest_local}`,
      result.latest_published && `目录收录至 ${result.latest_published}`,
    ].filter(Boolean).join(" · ");
    summary.hidden = !result.years.length;
    if (!result.years.length) {
      displayed = null;
      view.innerHTML = empty("暂无已收录数据包");
      return;
    }
    displayed = { year: result.year, month: result.month, focus };
    const month = result.year + result.month;
    const yearScope = `${result.year} 年`;
    const monthScope = `${yearScope} ${Number(result.month)} 月`;
    const monthRevisions = result.months.find((row) => row.period === month)?.revision_paths;
    const yearRevisions = result.years.find((row) => row.period === result.year)?.revision_paths;
    const today = result.today || ctx.summary.today || "";
    const previousMonth = $("#coverage-day-context", view)?.textContent;
    const previousMonthScroll = $(".coverage-periods-month", view)?.scrollLeft || 0;
    view.innerHTML = `
      ${monthRevisions?.length ? revisionActions(monthRevisions, monthScope) : revisionActions(yearRevisions, yearScope)}
      <div class="coverage-stages">
        ${panel("year", "年", result.years, result.year, yearScope, today)}
        ${panel("month", "月", result.months, month, monthScope, today)}
        ${panel("day", "日", result.days, focus.day || today.replaceAll("-", ""), monthScope, today)}
      </div>
      <div class="coverage-footer">
        <button class="text-link" id="coverage-open-dataset" type="button">查看数据集详情 →</button>
      </div>`;
    $$('[data-coverage-revision]', view).forEach((button) => {
      button.onclick = () => ctx.run(() => openCoveragePackage(ctx, button.dataset.coverageRevision));
    });
    const months = $(".coverage-periods-month", view);
    months.scrollLeft = previousMonth?.startsWith(yearScope) ? previousMonthScroll : 0;
    const selectedMonth = $("[aria-pressed=true]", months);
    if (selectedMonth) {
      const visible = months.getBoundingClientRect();
      const tile = selectedMonth.getBoundingClientRect();
      months.scrollLeft += Math.min(0, tile.left - visible.left) + Math.max(0, tile.right - visible.right);
    }
    $$("[data-coverage-year], [data-coverage-month]", view).forEach((button) => {
      const period = button.dataset.coverageYear || button.dataset.coverageMonth;
      const month = period.slice(4);
      const selector = `[data-coverage-${month ? "month" : "year"}="${period}"]`;
      button.onclick = () => ctx.run(() => load({ year: period.slice(0, 4), month }, selector, !month && button.hasAttribute("data-needs-overwrite")));
    });
    const dayDetail = $("#coverage-day-detail", view);
    $$("[data-coverage-day]", view).forEach((button) => {
      button.onclick = () => {
        const day = result.days.find((item) => item.period === button.dataset.coverageDay);
        for (const item of $$("[data-coverage-day]", view)) item.setAttribute("aria-pressed", String(item === button));
        focus.day = day.period;
        dayDetail.textContent = button.dataset.coverageSummary;
        if (day.path) ctx.run(() => openCoveragePackage(ctx, day.path));
      };
    });
    const selectedDay = $("[data-coverage-day][aria-pressed=true]", view);
    if (focus.day && selectedDay) dayDetail.textContent = selectedDay.dataset.coverageSummary;
    $("#coverage-open-dataset", view).onclick = () => {
      ctx.state.year = result.year;
      ctx.state.month = null;
      ctx.state.catalogStatus = null;
      ctx.state.catalogOffset = 0;
      details.close();
      ctx.navigate("detail", {
        dataset: current.dataset, frequency: current.frequency, year: result.year, month: focus.month ? result.month : "",
      });
    };
  }

  function readCoverage(year, month) {
    const years = coverageYears(current, currentYear);
    return ctx.api("coverage", {
      dataset: current.dataset, frequency: current.frequency, first_year: years[0], last_year: years.at(-1), year, month,
    });
  }

  async function load(focus = {}, returnFocus, preferRevision = false) {
    const request = ++sequence;
    view.inert = true;
    status.textContent = "正在读取覆盖…";
    try {
      let data = await readCoverage(focus.year, focus.month);
      if (!ctx.live() || !details.open || sequence !== request) return;
      const latestRevision = preferRevision && data.months.findLast((row) => row.revision_paths?.length);
      if (latestRevision && latestRevision.period !== data.year + data.month)
        data = await readCoverage(focus.year, latestRevision.period.slice(4));
      if (!ctx.live() || !details.open || sequence !== request) return;
      drawDetail(data, focus);
      status.textContent = "";
    } catch (error) {
      if (ctx.live() && details.open && sequence === request) status.textContent = error.message;
    } finally {
      if (ctx.live() && details.open && sequence === request) {
        view.inert = false;
        if (returnFocus) $(returnFocus, view)?.focus({ preventScroll: true });
      }
    }
  }

  function openDetails(row, button) {
    current = row;
    trigger = button;
    displayed = null;
    heading.textContent = rowLabel(row);
    summary.hidden = true;
    view.replaceChildren();
    details.showModal();
    heading.focus();
    $(".coverage-details-body", details).scrollTop = 0;
    const period = button.dataset.coveragePeriod || button.dataset.coverageTarget || String(currentYear);
    const focus = { year: period.slice(0, 4), month: period.slice(4, 6) };
    if (period.length === 8) focus.day = period;
    return load(focus, undefined, period.length === 4 && button.hasAttribute("data-coverage-revision"));
  }

  matrix.onclick = (event) => {
    const button = event.target.closest("[data-coverage-select], [data-coverage-period], [data-coverage-group]")
      || event.target.closest(".coverage-timeline-group")?.querySelector("[data-coverage-group]");
    if (!button) return;
    const row = byScope.get(button.closest("[data-coverage-row]").dataset.coverageRow);
    ctx.run(() => openDetails(row, button));
  };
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
  $("#coverage-close-details", root).onclick = () => details.close();
  details.oncancel = (event) => event.preventDefault();
  details.onclose = () => {
    if (details.open) return;
    sequence++;
    view.inert = false;
    trigger?.focus({ preventScroll: true });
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
    if (summaryChanged) {
      displayedSummary = ctx.summary;
      refreshMatrix(displayedSummary.datasets);
    }
    if (!downloadsChanged && !summaryChanged) return;
    if (details.open && displayed && !view.inert) {
      const { year, month, focus } = displayed;
      const request = sequence;
      const result = await readCoverage(year, month);
      if (ctx.live() && details.open && request === sequence) {
        const active = document.activeElement;
        const key = ["year", "month", "day", "revision"].map((part) => `data-coverage-${part}`)
          .find((part) => active?.hasAttribute(part));
        const selector = view.contains(active) && (key
          ? `[${key}="${CSS.escape(active.getAttribute(key))}"]`
          : active.id ? `#${CSS.escape(active.id)}` : null);
        drawDetail(result, focus);
        if (selector) $(selector, view)?.focus({ preventScroll: true });
      }
    }
    downloadIds = nextIds;
  };
  const savedScope = ctx.state.overviewCoverageScope || "";
  const activeScope = rows.some((row) => matchesCatalogScope(row, savedScope)) ? savedScope : "";
  mountCatalogTree($("#coverage-catalog-tree", root), rows, activeScope, (scope) => {
    ctx.state.overviewCoverageScope = scope;
    drawMatrix(scope);
  });
  drawMatrix(activeScope);
  return refreshCoverage;
}
