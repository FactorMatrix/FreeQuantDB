import { $, $$, categoryLabel, datasetLabel, empty, esc, label, num } from "../ui.js";
import { matchesCatalogScope, mountCatalogTree } from "./catalog-tree.js";
import { openPackage } from "./packages.js";

const statusOrder = ["local", "missing", "downloading", "no_peers", "revision", "anomaly", "pending"];
const periodLabels = {
  bundled: ["包内日期待核实", "待核实"],
  empty: ["无增量", "无增量"],
  unpublished: ["尚未发布", "未发布"],
  not_provided: ["不提供", "不提供"],
  declared: ["有日期声明", "已声明"],
  not_listed: ["未知", "未知"],
  outside_range: ["未知", "未知"],
};
const calendarLabels = {
  ready: "就绪",
  downloading: "下载中",
  no_increment: "无增量",
  revision: label("revision"),
  unknown: "未知",
  not_downloaded: "未下载",
};
export const coverageLegend = [
  ["ready", "is-local"],
  ["downloading", "is-downloading"],
  ["no_increment", "is-no-data"],
  ["unknown", ""],
  ["not_downloaded", "is-missing"],
  ["revision", "is-revision"],
].map(([state, mark]) =>
  `<span class="coverage-key"><i class="coverage-mark ${mark}" aria-hidden="true"></i>${esc(calendarLabels[state])}</span>`,
).join("");
const daySourceLabels = {
  covered: "数据源已覆盖",
  unpublished: "数据源尚未发布",
  not_provided: "数据源不提供",
};
const downloadDetails = {
  no_peers: "暂无可用节点",
  anomaly: "文件异常",
};
const coverageLevels = [["year", "年", "往年"], ["month", "月", "本年"], ["day", "日", "本月"]];
const nativeKinds = { year: "年包", month: "月包", day: "日包" };
const count = (counts) => Object.values(counts).reduce((total, value) => total + value, 0);
const periodDate = (period) => [period.slice(0, 4), period.slice(4, 6), period.slice(6)].filter(Boolean).join("-");

function coverageYears(row, currentYear) {
  const dates = [row.start_date, row.provided_range?.start_date, ...Object.keys(row.period_states || {})];
  const earliest = dates.reduce((year, date) => date ? Math.min(year, Number(date.slice(0, 4))) : year, currentYear);
  const first = Math.max(earliest, currentYear - 99, 1);
  return Array.from({ length: currentYear - first + 1 }, (_, i) => String(first + i).padStart(4, "0"));
}

function countDescription(counts) {
  return statusOrder.filter((status) => counts[status]).map(
    (status) => `${label(status)} ${num(counts[status])}`,
  ).join("，");
}

function packageMarks(counts) {
  const total = count(counts);
  if (total > 18) return packageProgress(counts, total);
  return `<span class="coverage-marks" aria-hidden="true">${statusOrder.map((status) =>
    `<i class="coverage-mark is-${status}"></i>`.repeat(counts[status] || 0)
  ).join("")}</span>`;
}

function packageProgress(counts, total) {
  const ready = counts.local || 0;
  if (!counts.revision)
    return `<progress class="coverage-progress" value="${ready}" max="${total || 1}" aria-hidden="true"></progress>`;
  return `<span class="coverage-progress-stack" aria-hidden="true">
    <progress class="coverage-progress coverage-progress-revised" value="${ready + counts.revision}" max="${total}"></progress>
    <progress class="coverage-progress coverage-progress-front" value="${ready}" max="${total}"></progress>
  </span>`;
}

function progressCell(row, years, level, title) {
  const counts = {};
  let lastYear = "";
  let latestRevisionYear = "";
  let firstPeriod = "", lastPeriod = "";
  for (const year of years) {
    const bucket = row.progress_by_year?.[year]?.[level] || {};
    if (bucket.revision) latestRevisionYear = year;
    for (const [state, value] of Object.entries(bucket)) {
      counts[state] = (counts[state] || 0) + value;
      lastYear = year;
    }
    const span = row.progress_spans_by_year?.[year]?.[level];
    if (span) {
      firstPeriod ||= span[0];
      lastPeriod = span[1];
    }
  }
  const total = count(counts);
  const ready = counts.local || 0;
  const revisions = counts.revision || 0;
  const ratio = total ? `${num(ready)}/${num(total)}` : "—";
  const status = total ? `${ratio} 就绪 · ${countDescription(counts)}` : "暂无单独收录的数据包";
  const firstDate = periodDate(firstPeriod);
  const lastDate = periodDate(lastPeriod);
  const dates = firstDate === lastDate ? [firstDate] : [firstDate, lastDate];
  const range = dates.join(" 至 ");
  const rangeMarkup = dates.map((date) => `<time datetime="${esc(date)}">${esc(date)}</time>`)
    .join('<span aria-hidden="true">–</span>');
  const summary = [datasetLabel(row), categoryLabel(row, "frequency"), title, range, status].filter(Boolean).join(" · ");
  return `<td><button type="button" class="coverage-progress-button${total ? "" : " is-empty"}"
    data-coverage-level="${level}" data-coverage-focus-year="${esc(latestRevisionYear || lastYear)}"
    ${revisions ? `data-revision-count="${revisions}"` : ""}
    aria-haspopup="dialog" aria-controls="coverage-details" aria-label="${esc(summary)}" title="${esc(summary)}">
    ${range ? `<span class="coverage-progress-range">${rangeMarkup}</span>` : ""}
    <span class="coverage-progress-count">${ratio}</span>
    ${revisions ? `<span class="coverage-revision-count">${calendarLabels.revision} ${num(revisions)}</span>` : ""}
    ${packageProgress(counts, total)}
  </button></td>`;
}

function periodButton(row, level, focus, today) {
  const { period, counts, state, source_status: source, package_status: packageStatus,
    calendar_status: calendarStatus = "unknown" } = row;
  const total = count(counts);
  const isDay = level === "day";
  const needsOverwrite = isDay ? calendarStatus === "revision" : Boolean(row.revision_paths?.length);
  const exact = Number.isInteger(row.rows);
  const periodState = !isDay && state === "bundled" && exact
    ? ["已由归档覆盖", "归档内"]
    : periodLabels[state] || periodLabels.not_listed;
  const noData = isDay ? calendarStatus === "no_increment" : state === "empty" && row.rows === 0;
  const packages = countDescription(counts);
  const kinds = ["year", "month", "day"].filter((kind) => row.kinds?.[kind]).map(
    (kind) => `${num(row.kinds[kind])} ${nativeKinds[kind]}`,
  ).join(" · ");
  const date = periodDate(period);
  const records = exact
    ? `${num(row.rows)} 条`
    : (!isDay && (total || state === "bundled") ? "条数未知" : "");
  const text = isDay ? calendarLabels[calendarStatus] : total ? `${num(counts.local || 0)}/${num(total)} 包` : periodState[1];
  const detail = [date, records, isDay && text, noData && state === "non_session" && "非交易日",
    daySourceLabels[source], downloadDetails[packageStatus], !isDay && needsOverwrite && calendarLabels.revision,
    !isDay && !total && !needsOverwrite && periodState[0],
    packages, kinds].filter(Boolean).join(" · ");
  const dayAttributes = isDay
    ? `data-calendar-status="${esc(calendarStatus)}" data-source-status="${esc(source || "unknown")}"
       data-package-status="${esc(packageStatus || "")}"`
    : "";
  const dateText = isDay ? Number(date.slice(-2)) : level === "month" ? `${Number(date.slice(-2))}月` : date;
  return `<button class="coverage-period${noData ? " is-no-data" : ""}" type="button"
    data-coverage-${level}="${esc(period)}" ${dayAttributes} ${needsOverwrite ? "data-needs-overwrite" : ""}
    ${isDay && date === today ? 'aria-current="date"' : ""}
    aria-pressed="${focus === period}" aria-label="${esc(detail)}" title="${esc(detail)}">
    <strong>${dateText}</strong>
    ${records ? `<span class="coverage-period-records">${esc(records).replaceAll(",", ",<wbr>")}</span>` : ""}
    <span class="coverage-period-state">${esc(!isDay && needsOverwrite && !total ? calendarLabels.revision : text)}</span>
    ${!isDay && needsOverwrite && total ? `<span class="coverage-period-state">${calendarLabels.revision}</span>` : ""}
    ${!isDay && total ? packageMarks(counts) : ""}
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
  return `<section class="coverage-level coverage-stage" data-coverage-stage="${level}" aria-labelledby="coverage-${level}-heading" aria-describedby="${contextId}">
    <div class="coverage-level-heading"><h3 id="coverage-${level}-heading">${esc(title)}</h3>
    <span class="coverage-stage-context" id="${contextId}">${esc(context)}</span></div>
    <div class="coverage-periods coverage-periods-${level}">${weekdays}${rows.map((row) => periodButton(row, level, focus, today)).join("")}</div>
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
    <strong>${esc(packageName(paths[0]))}${calendarLabels.revision}</strong>${action(paths[0], "查看并下载新版")}</div>`;
  return `<details class="coverage-revisions">
    <summary>${esc(period)}数据包${calendarLabels.revision}（${num(paths.length)} 个）</summary>
    <div class="coverage-revision-actions">${paths.map((path) => action(path, packageName(path))).join("")}</div>
  </details>`;
}

export function bindOverviewCoverage(ctx, root) {
  const rows = ctx.summary.datasets;
  const matrix = $("#coverage-matrix-wrap", root);
  const footer = $(".coverage-matrix-footer", root);
  const view = $("#coverage-view", root);
  const details = $("#coverage-details", root);
  if (!rows.length) {
    matrix.innerHTML = empty("暂无数据集", "更新磁力链接后可查看数据包覆盖。");
    footer.hidden = true;
    return;
  }

  const byScope = new Map(rows.map((row) => [row.scope, row]));
  const currentYear = Number(ctx.summary.today?.slice(0, 4)) || new Date().getFullYear();
  const coverageTotal = $("#coverage-total", root);
  const status = $("#coverage-status", root);
  const heading = $("#coverage-selected-name", root);
  const summary = $("#coverage-summary", root);
  const detailTotal = $("#coverage-detail-total", root);
  const latest = $("#coverage-latest", root);
  let current, trigger, sequence = 0;

  function rowLabel(row) {
    return `${datasetLabel(row)} · ${categoryLabel(row, "frequency")}`;
  }

  function drawMatrix(scope) {
    const filteredRows = rows.filter((row) => matchesCatalogScope(row, scope));
    const published = filteredRows.reduce((sum, row) => sum + row.published, 0);
    const ready = filteredRows.reduce((sum, row) => sum + (row.counts.local || 0), 0);
    coverageTotal.textContent =
      `${num(filteredRows.length)} 个数据范围 · ${num(ready)} / ${num(published)} 个包就绪`;
    footer.hidden = !filteredRows.length;
    if (!filteredRows.length) {
      matrix.innerHTML = empty("没有匹配的数据集");
      return;
    }
    matrix.innerHTML = `<table class="coverage-matrix" id="coverage-matrix" aria-label="各数据集的年月日覆盖进度">
      <thead><tr><th class="coverage-row-name" scope="col">数据集</th>
      ${coverageLevels.map(([, title, period]) => `<th scope="col">${title}<span class="coverage-period-caption">（${period}）</span></th>`).join("")}</tr></thead>
      <tbody>${filteredRows.map((row) => {
        const years = coverageYears(row, currentYear);
        return `<tr data-coverage-row="${esc(row.scope)}">
          <th scope="row" class="coverage-row-name">
            <button class="coverage-row-button" type="button" data-coverage-select="${esc(row.scope)}"
              aria-haspopup="dialog" aria-controls="coverage-details">
              <strong>${esc(datasetLabel(row))}</strong>
              <span class="coverage-row-meta">${esc(categoryLabel(row, "frequency"))}${row.latest_published ? ` · <span class="coverage-row-date">目录至 <time>${esc(row.latest_published)}</time></span>` : ""}</span>
            </button>
          </th>
          ${coverageLevels.map(([level, title]) => progressCell(row, years, level, title)).join("")}
        </tr>`;
      }).join("")}</tbody></table>`;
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
      view.innerHTML = empty("暂无已收录数据包");
      return;
    }
    const month = result.year + result.month;
    const yearScope = `${result.year} 年`;
    const monthScope = `${yearScope} ${Number(result.month)} 月`;
    const monthRevisions = result.months.find((row) => row.period === month)?.revision_paths;
    const yearRevisions = result.years.find((row) => row.period === result.year)?.revision_paths;
    const today = result.today || ctx.summary.today || "";
    const previousMonth = $("#coverage-day-context", view)?.textContent;
    const scroll = ["year", "month"].map((level) => $(`.coverage-periods-${level}`, view)?.scrollLeft);
    view.innerHTML = `
      ${monthRevisions?.length ? revisionActions(monthRevisions, monthScope) : revisionActions(yearRevisions, yearScope)}
      <div class="coverage-stages">
        ${panel("year", "年", result.years, result.year, yearScope, today)}
        ${panel("month", "月", result.months, month, monthScope, today)}
        ${panel("day", "日", result.days, today.replaceAll("-", ""), monthScope, today)}
      </div>
      <div class="coverage-footer">
        <button class="text-link" id="coverage-open-dataset" type="button">查看数据集详情 →</button>
      </div>`;
    $$('[data-coverage-revision]', view).forEach((button) => {
      button.onclick = () => ctx.run(() => openPackage(ctx, button.dataset.coverageRevision));
    });
    for (const [index, level] of ["year", "month"].entries()) {
      const list = $(`.coverage-periods-${level}`, view);
      list.scrollLeft = (level === "year" || previousMonth?.startsWith(yearScope)) ? scroll[index] || 0 : 0;
      const selected = $("[aria-pressed=true]", list);
      if (selected) {
        const visible = list.getBoundingClientRect();
        const tile = selected.getBoundingClientRect();
        list.scrollLeft += Math.min(0, tile.left - visible.left) + Math.max(0, tile.right - visible.right);
      }
    }
    $$("[data-coverage-year], [data-coverage-month]", view).forEach((button) => {
      const period = button.dataset.coverageYear || button.dataset.coverageMonth;
      const month = period.slice(4);
      const selector = `[data-coverage-${month ? "month" : "year"}="${period}"]`;
      button.onclick = () => ctx.run(() => load({ year: period.slice(0, 4), month }, selector, !month && button.hasAttribute("data-needs-overwrite")));
    });
    $$("[data-coverage-day]", view).forEach((button) => {
      button.onclick = () => {
        const day = result.days.find((item) => item.period === button.dataset.coverageDay);
        for (const item of $$("[data-coverage-day]", view)) item.setAttribute("aria-pressed", String(item === button));
        $("#coverage-day-detail", view).textContent = button.getAttribute("aria-label");
        if (day.path) ctx.run(() => openPackage(ctx, day.path));
      };
    });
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

  async function load(focus = {}, returnFocus, preferRevision = false) {
    const request = ++sequence;
    view.inert = true;
    status.textContent = "正在读取覆盖…";
    try {
      const years = coverageYears(current, currentYear);
      const params = {
        dataset: current.dataset, frequency: current.frequency, first_year: years[0], last_year: years.at(-1), ...focus,
      };
      let data = await ctx.api("coverage", params);
      if (!ctx.live() || !details.open || sequence !== request) return;
      const latestRevision = preferRevision && data.months.findLast((row) => row.revision_paths?.length);
      if (latestRevision && latestRevision.period !== data.year + data.month)
        data = await ctx.api("coverage", { ...params, month: latestRevision.period.slice(4) });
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
    heading.textContent = rowLabel(row);
    summary.hidden = true;
    view.replaceChildren();
    details.showModal();
    heading.focus();
    $(".coverage-details-body", details).scrollTop = 0;
    return load({ year: button.dataset.coverageFocusYear || String(currentYear) }, undefined, button.hasAttribute("data-revision-count"));
  }

  matrix.onclick = (event) => {
    const button = event.target.closest("[data-coverage-select], [data-coverage-level]");
    if (!button) return;
    const row = byScope.get(button.closest("[data-coverage-row]").dataset.coverageRow);
    ctx.run(() => openDetails(row, button));
  };
  $("#coverage-close-details", root).onclick = () => details.close();
  details.oncancel = (event) => event.preventDefault();
  details.onclose = () => {
    if (details.open) return;
    sequence++;
    view.inert = false;
    trigger?.focus({ preventScroll: true });
  };
  const savedScope = ctx.state.overviewCoverageScope || "";
  const activeScope = rows.some((row) => matchesCatalogScope(row, savedScope)) ? savedScope : "";
  mountCatalogTree($("#coverage-catalog-tree", root), rows, activeScope, (scope) => {
    ctx.state.overviewCoverageScope = scope;
    drawMatrix(scope);
  });
  drawMatrix(activeScope);
}
