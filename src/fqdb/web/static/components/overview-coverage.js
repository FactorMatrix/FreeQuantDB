import { $, $$, datasetLabel, empty, esc, human, label, num } from "../ui.js";
import { openPackage } from "./packages.js";

const statusOrder = ["local", "missing", "downloading", "no_peers", "revision", "anomaly", "pending"];
const dayLabels = {
  observed: ["就绪", "就绪"],
  listed: ["已收录", "已收录"],
  bundled: ["包内日期待核实", "待核实"],
  non_session: ["无 · 非交易日", "休市"],
  calendar_gap: ["交易日缺记录", "缺记录"],
  empty: ["无 · 确认无数据", "无数据"],
  unpublished: ["尚未发布", "未发布"],
  not_provided: ["不提供", "不提供"],
  declared: ["有日期声明", "已声明"],
  not_listed: ["数据源未声明", "未声明"],
  outside_range: ["数据源未声明", "未声明"],
};
const daySourceLabels = {
  covered: "数据源已覆盖",
  unpublished: "数据源尚未发布",
  not_provided: "数据源不提供",
  unknown: "数据源未声明",
};
const downloadLabels = {
  local: ["就绪", "就绪"],
  missing: ["本地缺失", "缺包"],
  downloading: ["下载中", "下载中"],
  pending: ["待处理", "待处理"],
  no_peers: ["待处理 · 暂无可用节点", "待处理"],
  revision: ["需处理 · 有新版本", "需处理"],
  anomaly: ["需处理 · 文件异常", "需处理"],
};
const coverageLevels = [["year", "年", "往年"], ["month", "月", "本年"], ["day", "日", "本月"]];
const nativeKinds = { year: "年包", month: "月包", day: "日包" };
const count = (counts) => Object.values(counts).reduce((total, value) => total + value, 0);
const periodDate = (period) => [period.slice(0, 4), period.slice(4, 6), period.slice(6)].filter(Boolean).join("-");

function displayPreference(root, scope, value) {
  if (!root) return value || {};
  const key = "fqdb:coverage:" + root + ":" + scope;
  try {
    if (value) localStorage.setItem(key, JSON.stringify(value));
    const saved = JSON.parse(localStorage.getItem(key) || "{}");
    return {
      first_year: typeof saved?.first_year === "string" ? saved.first_year : "",
      last_year: typeof saved?.last_year === "string" ? saved.last_year : "",
    };
  } catch {
    return value || {};
  }
}

function yearWindow(saved, currentYear) {
  const last = Math.min(Number(saved.last_year) || currentYear, currentYear);
  const first = Math.min(Number(saved.first_year) || Math.max(1, last - 9), currentYear);
  if (!Number.isInteger(first) || !Number.isInteger(last) || first < 1 || last < first || last - first >= 100) {
    return yearWindow({}, currentYear);
  }
  return Array.from({ length: last - first + 1 }, (_, index) => String(first + index).padStart(4, "0"));
}

function countDescription(counts) {
  return statusOrder.filter((status) => counts[status]).map(
    (status) => `${label(status)} ${num(counts[status])}`,
  ).join("，");
}

function packageMarks(counts) {
  const total = count(counts);
  if (total > 18) return `<progress class="coverage-progress" value="${counts.local || 0}" max="${total}" aria-hidden="true"></progress>`;
  return `<span class="coverage-marks" aria-hidden="true">${statusOrder.map((status) =>
    `<i class="coverage-mark is-${status}"></i>`.repeat(counts[status] || 0)
  ).join("")}</span>`;
}

function progressCell(row, years, level, title) {
  const counts = {};
  let lastYear = "";
  let firstPeriod = "", lastPeriod = "";
  for (const year of years) {
    const bucket = row.progress_by_year?.[year]?.[level] || {};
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
  const ratio = total ? `${num(ready)}/${num(total)}` : "—";
  const status = total ? `${ratio} 就绪 · ${countDescription(counts)}` : "显示范围内无单列数据";
  const firstDate = periodDate(firstPeriod);
  const lastDate = periodDate(lastPeriod);
  const dates = firstDate === lastDate ? [firstDate] : [firstDate, lastDate];
  const range = dates.join(" 至 ");
  const rangeMarkup = dates.map((date) => `<time datetime="${esc(date)}">${esc(date)}</time>`)
    .join('<span aria-hidden="true">–</span>');
  const summary = [datasetLabel(row), human(row.frequency), title, range, status].filter(Boolean).join(" · ");
  return `<td><button type="button" class="coverage-progress-button${total ? "" : " is-empty"}"
    data-coverage-level="${level}" data-coverage-focus-year="${esc(lastYear)}"
    aria-haspopup="dialog" aria-controls="coverage-details" aria-label="${esc(summary)}" title="${esc(summary)}">
    ${range ? `<span class="coverage-progress-range">${rangeMarkup}</span>` : ""}
    <span class="coverage-progress-count">${ratio}</span>
    <progress class="coverage-progress" value="${ready}" max="${total || 1}" aria-hidden="true"></progress>
  </button></td>`;
}

function periodButton(row, level, focus, today) {
  const { period, counts, state, source_status: source, package_status: packageStatus } = row;
  const total = count(counts);
  const isDay = level === "day";
  const exact = Number.isInteger(row.rows);
  const periodState = !isDay && state === "bundled" && exact
    ? ["已由归档覆盖", "归档内"]
    : dayLabels[state] || dayLabels.not_listed;
  const showDateState = ["empty", "non_session", "calendar_gap"].includes(state)
    || (state === "bundled" && packageStatus === "local");
  const [dayState, dayShort] = (!showDateState && downloadLabels[packageStatus]) || periodState;
  const packages = countDescription(counts);
  const kinds = ["year", "month", "day"].filter((kind) => row.kinds?.[kind]).map(
    (kind) => `${num(row.kinds[kind])} ${nativeKinds[kind]}`,
  ).join(" · ");
  const date = periodDate(period);
  const records = exact
    ? `${num(row.rows)} 条`
    : (source === "covered" || total || state === "bundled" ? "条数待核实" : "");
  const text = total ? `${num(counts.local || 0)}/${num(total)} 包` : periodState[1];
  const detail = [date, records, isDay && dayState, isDay && state === "observed" && "本地有数据",
    daySourceLabels[source], !isDay && !total && periodState[0], packages, kinds].filter(Boolean).join(" · ");
  const dayAttributes = isDay
    ? `data-source-status="${esc(source || "unknown")}" data-day-state="${esc(state)}"
       data-package-status="${esc(showDateState ? "" : packageStatus || "")}"`
    : "";
  const dateText = isDay ? Number(date.slice(-2)) : level === "month" ? `${Number(date.slice(-2))}月` : date;
  return `<button class="coverage-period ${state === "observed" ? "has-observation" : ""}" type="button"
    data-coverage-${level}="${esc(period)}" ${dayAttributes}
    ${isDay && date === today ? 'aria-current="date"' : ""}
    aria-pressed="${focus === period}" aria-label="${esc(detail)}" title="${esc(detail)}">
    <strong>${dateText}</strong>
    ${records ? `<span class="coverage-period-records">${esc(records).replaceAll(",", ",<wbr>")}</span>` : ""}
    <span class="coverage-period-state">${isDay
      ? `<span class="coverage-period-state-full">${esc(dayState)}</span><span class="coverage-period-state-short" aria-hidden="true">${esc(dayShort)}</span>`
      : esc(text)}</span>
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

export async function bindOverviewCoverage(ctx, root) {
  const rows = ctx.summary.datasets;
  const matrix = $("#coverage-matrix-wrap", root);
  const view = $("#coverage-view", root);
  const details = $("#coverage-details", root);
  const packageDialog = $("#package-detail");
  if (!rows.length) {
    matrix.innerHTML = empty("暂无数据集", "更新磁力链接后可查看数据包覆盖。");
    $(".coverage-matrix-footer", root).hidden = true;
    return;
  }

  const byScope = new Map(rows.map((row) => [row.scope, row]));
  let dataRoot;
  try {
    dataRoot = (await ctx.request("/api/health")).data_dir;
  } catch {
    // A transient failure does not prevent displaying the current catalog summary.
  }
  if (!ctx.live()) return;
  const preferences = new Map(rows.map((row) => [row.scope, displayPreference(dataRoot, row.scope)]));
  const { published } = ctx.summary.totals;
  const currentYear = Number(ctx.summary.today?.slice(0, 4)) || new Date().getFullYear();
  const ready = rows.reduce((sum, row) => sum + (row.counts.local || 0), 0);
  $("#coverage-total", root).textContent =
    `${num(rows.length)} 个数据范围 · ${num(ready)} / ${num(published)} 个包就绪`;

  const first = $("#coverage-first-year", root);
  const last = $("#coverage-last-year", root);
  first.max = last.max = String(currentYear);
  const dialog = $("#coverage-settings-dialog", root);
  const form = $("#coverage-options-form", root);
  const settingsStatus = $("#coverage-settings-status", root);
  const status = $("#coverage-status", root);
  const heading = $("#coverage-selected-name", root);
  const summary = $("#coverage-summary", root);
  const detailTotal = $("#coverage-detail-total", root);
  const latest = $("#coverage-latest", root);
  let current, trigger, editing, sequence = 0;
  let detailPointer, detailPointerInside, closeOnPointerExit;

  function rowLabel(row) {
    return `${datasetLabel(row)} · ${human(row.frequency)}`;
  }

  function drawMatrix() {
    matrix.innerHTML = `<table class="coverage-matrix" id="coverage-matrix" aria-label="各数据集的年月日覆盖进度">
      <thead><tr><th class="coverage-row-name" scope="col">数据集</th>
      ${coverageLevels.map(([, title, period]) => `<th scope="col">${title}<span class="coverage-period-caption">（${period}）</span></th>`).join("")}</tr></thead>
      <tbody>${rows.map((row) => {
        const years = yearWindow(preferences.get(row.scope), currentYear);
        return `<tr data-coverage-row="${esc(row.scope)}">
          <th scope="row" class="coverage-row-name">
            <div class="coverage-row-heading">
              <button class="coverage-row-button" type="button" data-coverage-select="${esc(row.scope)}"
                aria-haspopup="dialog" aria-controls="coverage-details">
                <strong>${esc(datasetLabel(row))}</strong>
                <span class="coverage-row-meta">${esc(human(row.frequency))}${row.latest_published ? ` · <span class="coverage-row-date">目录至 <time>${esc(row.latest_published)}</time></span>` : ""}</span>
              </button>
              <button class="coverage-row-settings" type="button" data-coverage-settings="${esc(row.scope)}"
                aria-haspopup="dialog" aria-controls="coverage-settings-dialog"
                aria-label="${esc(rowLabel(row))} · 设置显示范围" title="设置显示范围">
                <svg class="ui-icon" aria-hidden="true"><use href="/static/icons.svg#settings"></use></svg>
              </button>
            </div>
          </th>
          ${coverageLevels.map(([level, title]) => progressCell(row, years, level, title)).join("")}
        </tr>`;
      }).join("")}</tbody></table>`;
  }

  function drawDetail(result, focus) {
    const total = result.years.reduce((sum, row) => sum + count(row.counts), 0);
    const ready = result.years.reduce((sum, row) => sum + (row.counts.local || 0), 0);
    detailTotal.textContent = total
      ? `显示范围内 ${num(ready)} / ${num(total)} 个包就绪`
      : "显示范围内暂无收录";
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
    const today = result.today || ctx.summary.today || "";
    const previousMonth = $("#coverage-day-context", view)?.textContent;
    const scroll = ["year", "month"].map((level) => $(`.coverage-periods-${level}`, view)?.scrollLeft);
    view.innerHTML = `
      <div class="coverage-stages">
        ${panel("year", "年", result.years, result.year, yearScope, today)}
        ${panel("month", "月", result.months, month, monthScope, today)}
        ${panel("day", "日", result.days, today.replaceAll("-", ""), monthScope, today)}
      </div>
      <div class="coverage-footer">
        <button class="text-link" id="coverage-open-dataset" type="button">查看数据集详情 →</button>
      </div>`;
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
      button.onclick = () => ctx.run(() => load({ year: period.slice(0, 4), month }, selector));
    });
    $$("[data-coverage-day]", view).forEach((button) => {
      button.onclick = () => {
        const day = result.days.find((item) => item.period === button.dataset.coverageDay);
        for (const item of $$("[data-coverage-day]", view)) item.setAttribute("aria-pressed", String(item === button));
        $("#coverage-day-detail", view).textContent = button.getAttribute("aria-label");
        if (day.path) openCoveragePackage(day.path);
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

  function openCoveragePackage(path) {
    detailPointer = null;
    detailPointerInside = false;
    return ctx.run(() => openPackage(ctx, path));
  }

  function coverage(row, { first_year, last_year }, focus = {}) {
    return ctx.api("coverage", { dataset: row.dataset, frequency: row.frequency, first_year, last_year, ...focus });
  }

  async function load(focus = {}, returnFocus) {
    const request = ++sequence;
    view.inert = true;
    status.textContent = "正在读取覆盖…";
    try {
      const years = yearWindow(preferences.get(current.scope), currentYear);
      const data = await coverage(current, { first_year: years[0], last_year: years.at(-1) }, focus);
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

  function openDetails(row, button, event) {
    current = row;
    trigger = button;
    closeOnPointerExit = event.pointerType === "mouse";
    detailPointer = closeOnPointerExit ? [event.clientX, event.clientY] : null;
    detailPointerInside = false;
    heading.textContent = rowLabel(row);
    summary.hidden = true;
    view.replaceChildren();
    details.showModal();
    heading.focus();
    $(".coverage-details-body", details).scrollTop = 0;
    const year = button.dataset.coverageFocusYear;
    return load(year ? { year } : {});
  }

  function trackDetailsPointer(event) {
    if (!closeOnPointerExit || event.pointerType !== "mouse" || !details.open || packageDialog.open) return;
    // Native dialog backdrops also target the dialog, so compare its visible bounds.
    const { left, top, right, bottom } = details.getBoundingClientRect();
    const inside = ([x, y]) => x >= left && x < right && y >= top && y < bottom;
    const next = event.type === "pointerleave" ? null : [event.clientX, event.clientY];
    // A coverage response can resize the dialog between pointer events.
    const wasInside = detailPointerInside || (detailPointer && inside(detailPointer));
    detailPointerInside = Boolean(next && inside(next));
    detailPointer = next;
    if (wasInside && !detailPointerInside) details.close();
  }

  function openSettings(row) {
    editing = row;
    const saved = preferences.get(row.scope);
    const years = yearWindow(saved, currentYear);
    first.value = saved.first_year || "";
    last.value = saved.last_year || "";
    first.placeholder = years[0] || "";
    last.placeholder = years.at(-1) || "";
    $("#coverage-settings-scope", dialog).textContent = rowLabel(row);
    settingsStatus.textContent = "";
    dialog.showModal();
  }

  async function saveSettings(changes) {
    if (form.inert) return;
    const row = editing;
    form.inert = true;
    settingsStatus.textContent = "正在保存…";
    try {
      const data = await coverage(row, changes);
      if (!ctx.live()) return;
      displayPreference(data.data_dir, row.scope, changes);
      preferences.set(row.scope, changes);
      drawMatrix();
      dialog.close();
      ctx.toast("显示范围已保存。");
    } catch (error) {
      if (ctx.live()) settingsStatus.textContent = error.message;
    } finally {
      form.inert = false;
    }
  }

  matrix.onclick = (event) => {
    const settings = event.target.closest("[data-coverage-settings]");
    if (settings) {
      openSettings(byScope.get(settings.dataset.coverageSettings));
      return;
    }
    const button = event.target.closest("[data-coverage-select], [data-coverage-level]");
    if (!button) return;
    const row = byScope.get(button.closest("[data-coverage-row]").dataset.coverageRow);
    ctx.run(() => openDetails(row, button, event));
  };
  $("#coverage-close-details", root).onclick = () => details.close();
  details.onpointermove = trackDetailsPointer;
  details.onpointerleave = trackDetailsPointer;
  details.onclose = () => {
    if (details.open) return;
    sequence++;
    view.inert = false;
    trigger?.focus({ preventScroll: true });
  };
  form.onsubmit = (event) => {
    event.preventDefault();
    ctx.run(() => saveSettings({ first_year: first.value, last_year: last.value }));
  };
  $("#coverage-reset", root).onclick = () => {
    ctx.run(() => saveSettings({ first_year: "", last_year: "" }));
  };
  $("#coverage-close-settings", root).onclick = () => dialog.close();
  dialog.oncancel = (event) => {
    if (form.inert) event.preventDefault();
  };
  dialog.onclose = () => {
    $$("[data-coverage-settings]", matrix).find((button) => button.dataset.coverageSettings === editing?.scope)?.focus();
  };
  drawMatrix();
}
