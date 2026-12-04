import { $, $$, datasetLabel, empty, esc, human, label, num, options, table } from "../ui.js";
import { openPackage } from "./packages.js";

const statusOrder = ["local", "missing", "downloading", "no_peers", "revision", "anomaly", "pending"];
const dayLabels = {
  observed: "本地有数据",
  listed: "已收录",
  bundled: "归档包范围 · 未列出当日记录",
  non_session: "非交易日",
  calendar_gap: "预期日未收录",
  not_listed: "未收录",
  outside_range: "目录范围外",
};
const modes = [["auto", "自动"], ["calendar", "年月日"], ["event", "事件"]];
const nativeKinds = { year: "年包", month: "月包", day: "日包" };
const count = (counts) => Object.values(counts).reduce((total, value) => total + value, 0);
const periodDate = (period) => [period.slice(0, 4), period.slice(4, 6), period.slice(6)].filter(Boolean).join("-");
const yearPageSize = 12;

function displayPreference(root, scope, value) {
  if (!root) return value || {};
  const key = "fqdb:coverage:" + root + ":" + scope;
  try {
    if (value) localStorage.setItem(key, JSON.stringify(value));
    const saved = JSON.parse(localStorage.getItem(key) || "{}");
    return {
      first_year: typeof saved?.first_year === "string" ? saved.first_year : "",
      last_year: typeof saved?.last_year === "string" ? saved.last_year : "",
      mode: modes.some(([mode]) => mode === saved?.mode) ? saved.mode : "auto",
    };
  } catch {
    return value || {};
  }
}

function yearWindow(row, saved) {
  const latest = Number(row.latest_published?.slice(0, 4));
  if (!latest) return [];
  const first = Number(saved.first_year) || Math.max(1, (Number(saved.last_year) || latest) - 9);
  const last = Number(saved.last_year) || Math.max(first, latest);
  if (!Number.isInteger(first) || !Number.isInteger(last) || first < 1 || last > 9999 || last < first || last - first >= 100) {
    return yearWindow(row, {});
  }
  return Array.from({ length: last - first + 1 }, (_, index) => String(first + index).padStart(4, "0"));
}

function countDescription(counts) {
  return statusOrder.filter((status) => counts[status]).map(
    (status) => `${label(status)} ${num(counts[status])}`,
  ).join("，");
}

function coverageKinds(kinds = {}) {
  return ["year", "month", "day"].filter((kind) => kinds[kind]).map(
    (kind) => `${num(kinds[kind])} ${nativeKinds[kind]}`,
  ).join(" · ");
}

function packageMarks(counts) {
  const total = count(counts);
  if (total > 18) return `<progress class="coverage-progress" value="${counts.local || 0}" max="${total}" aria-hidden="true"></progress>`;
  return `<span class="coverage-marks" aria-hidden="true">${statusOrder.map((status) =>
    `<i class="coverage-mark is-${status}"></i>`.repeat(counts[status] || 0)
  ).join("")}</span>`;
}

function yearCell(row, year, inWindow, active) {
  const counts = row.years?.[year] ?? {};
  const total = count(counts);
  const ready = counts.local || 0;
  const name = datasetLabel(row);
  if (!inWindow) {
    const note = total ? "显示范围外" : "未收录";
    return `<td><span class="coverage-year-empty" title="${esc(note)}" aria-label="${esc(year + " · " + note)}">—</span></td>`;
  }
  const state = total ? ready === total ? "is-ready" : counts.missing === total ? "is-missing" : "is-mixed" : "is-empty";
  const summary = `${name} · ${year} 年 · ${countDescription(counts) || "未收录"}`;
  return `<td><button type="button" class="coverage-year-cell ${state}" data-coverage-year="${esc(year)}"
    aria-pressed="${active}" aria-controls="coverage-details" aria-label="${esc(summary)}" title="${esc(summary)}">
    <span class="coverage-year-ratio">${total ? `${num(ready)}/${num(total)}` : "—"}</span>
    ${total ? packageMarks(counts) : ""}
  </button></td>`;
}

function periodButton(row, level, focus) {
  const { period, counts, state } = row;
  const total = count(counts);
  const dayState = dayLabels[state];
  const packages = total ? statusOrder.filter((status) => counts[status]).map(
    (status) => `${label(status)} ${num(counts[status])}`,
  ).join("，") : "";
  const kinds = ["year", "month", "day"].filter((kind) => row.kinds?.[kind]).map(
    (kind) => `${num(row.kinds[kind])} ${nativeKinds[kind]}`,
  ).join(" · ");
  const detail = [level === "day" && dayState, packages, kinds].filter(Boolean).join(" · ");
  const date = periodDate(period);
  const ratio = `${num(counts.local || 0)}/${num(total)}`;
  const text = total
    ? (state === "observed" && !counts.local ? `有本地记录 · ${ratio} 包` : ratio)
    : (dayState || "未收录");
  return `<button class="coverage-period ${state === "observed" ? "has-observation" : ""}" type="button"
    data-coverage-${level}="${esc(period)}" aria-pressed="${focus === period}" aria-label="${esc(date + " · " + (detail || dayState || "未收录"))}">
    <strong>${esc(level === "year" ? date : date.slice(-2))}${level === "month" ? "月" : level === "day" ? "日" : ""}</strong>
    <span class="coverage-period-state">${esc(text)}</span>
    ${total ? packageMarks(counts) : ""}
    ${level === "year" && kinds ? `<span class="coverage-period-state">${esc(kinds)}</span>` : ""}
  </button>`;
}

function panel(level, title, rows, focus, description) {
  return `<section class="coverage-level" aria-labelledby="coverage-${level}-heading">
    <div class="coverage-level-heading"><h3 id="coverage-${level}-heading">${esc(title)}</h3>
    <span class="panel-meta">${esc(description)}</span></div>
    <div class="coverage-periods coverage-periods-${level}">${rows.map((row) => periodButton(row, level, focus)).join("")}</div>
  </section>`;
}

function eventTable(result) {
  const rows = result.events || [];
  return `<section class="coverage-level" aria-labelledby="coverage-event-heading">
    <div class="coverage-level-heading"><h3 id="coverage-event-heading">${esc(result.year || "")} 年收录事件</h3>
      <span class="panel-meta">${num(result.event_total || 0)} 个目录包</span></div>
    <p class="panel-note">按目录已收录的日期显示。含多日的包只显示其起止范围。</p>
    ${table([
      { title: "日期或包内范围", render: (row) => esc(row.start_date === row.end_date ? row.start_date : `${row.start_date} — ${row.end_date}`) },
      { title: "分包", render: (row) => esc(nativeKinds[row.period_kind]) },
      { title: "状态", render: (row) => esc(label(row.status)) },
      { title: "", render: (row) => `<button type="button" class="text-link" data-coverage-package="${esc(row.path)}">查看包</button>` },
    ], rows, "所选年份未收录事件包。")}
    ${rows.length < result.event_total ? '<p class="panel-note">此处显示最新收录的包。可打开数据集查看全部。</p>' : ""}
  </section>`;
}

export async function bindOverviewCoverage(ctx, root) {
  const rows = ctx.summary.datasets;
  const matrix = $("#coverage-matrix-wrap", root);
  const pages = $("#coverage-year-pages", root);
  const view = $("#coverage-view", root);
  const details = $("#coverage-details", root);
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
  const ready = rows.reduce((sum, row) => sum + (row.counts.local || 0), 0);
  $("#coverage-total", root).textContent =
    `${num(rows.length)} 个数据范围 · ${num(ready)} / ${num(published)} 个包就绪`;

  const first = $("#coverage-first-year", root);
  const last = $("#coverage-last-year", root);
  const mode = $("#coverage-mode", root);
  mode.innerHTML = options(modes, "auto");
  const dialog = $("#coverage-settings-dialog", root);
  const form = $("#coverage-options-form", root);
  const settingsStatus = $("#coverage-settings-status", root);
  const status = $("#coverage-status", root);
  const heading = $("#coverage-selected-name", root);
  let current, result, editing, sequence = 0, yearPage = 0;
  let focusMonth = "";

  function rowLabel(row) {
    return `${datasetLabel(row)} · ${human(row.frequency)}`;
  }

  function drawMatrix() {
    const windows = new Map(rows.map((row) => [row.scope, new Set(yearWindow(row, preferences.get(row.scope)))]));
    const allYears = [...new Set([...windows.values()].flatMap((years) => [...years]))].sort().reverse();
    const pageCount = Math.ceil(allYears.length / yearPageSize);
    yearPage = Math.min(yearPage, Math.max(0, pageCount - 1));
    const yearSlice = allYears.slice(yearPage * yearPageSize, (yearPage + 1) * yearPageSize);
    matrix.innerHTML = `<table class="coverage-matrix" id="coverage-matrix" aria-label="各数据范围的年度数据包">
      <thead><tr><th class="coverage-row-name" scope="col">数据集</th>
      <th scope="col" class="coverage-window-label"><span>就绪 / 收录</span><small>显示范围内</small></th>
      ${yearSlice.map((year) => `<th scope="col">${year}</th>`).join("")}</tr></thead>
      <tbody>${rows.map((row) => {
        const years = windows.get(row.scope);
        const selected = !details.hidden && row.scope === current?.scope;
        let done = 0, total = 0;
        for (const year of years) {
          const counts = row.years?.[year] ?? {};
          done += counts.local || 0;
          total += count(counts);
        }
        return `<tr data-coverage-row="${esc(row.scope)}" class="${selected ? "coverage-selected-row" : ""}">
          <th scope="row" class="coverage-row-name">
            <div class="coverage-row-heading">
              <button class="coverage-row-button" type="button" data-coverage-select="${esc(row.scope)}"
                aria-expanded="${selected}" aria-controls="coverage-details">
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
          <td class="coverage-row-total" title="该数据集的显示范围">${total ? `${num(done)}/${num(total)}` : "—"}</td>
          ${yearSlice.map((year) => yearCell(row, year, years.has(year), selected && result?.year === year)).join("")}
        </tr>`;
      }).join("")}</tbody></table>`;
    pages.innerHTML = pageCount > 1 ? `
      <button type="button" class="text-link" data-year-step="-1" ${yearPage ? "" : "disabled"}>较新年份</button>
      <span class="panel-meta">${yearSlice.at(-1)}–${yearSlice[0]}</span>
      <button type="button" class="text-link" data-year-step="1" ${yearPage + 1 < pageCount ? "" : "disabled"}>较旧年份</button>` : "";
  }

  function drawDetail() {
    const displayMode = preferences.get(current.scope).mode;
    const isEvent = displayMode === "event" || (displayMode !== "calendar" && result.event_dataset);
    const total = result.years.reduce((sum, row) => sum + count(row.counts), 0);
    const ready = result.years.reduce((sum, row) => sum + (row.counts.local || 0), 0);
    $("#coverage-detail-total", root).textContent = total
      ? `显示范围内 ${num(ready)} / ${num(total)} 个包就绪`
      : "显示范围内暂无收录";
    $("#coverage-latest", root).textContent = [
      result.latest_local && `本地包记录最晚日期 ${result.latest_local}`,
      result.latest_published && `目录收录至 ${result.latest_published}`,
    ].filter(Boolean).join(" · ");
    const yearly = result.years.find((row) => row.period === result.year);
    $("#coverage-selected-year", root).textContent = yearly
      ? [`${yearly.period} 年`, coverageKinds(yearly.kinds)].filter(Boolean).join(" · ")
      : "";
    if (!result.years.length) {
      view.innerHTML = empty("暂无已收录数据包");
      return;
    }
    const month = result.year ? result.year + result.month : "";
    const observed = result.days.filter((day) => day.state === "observed").length;
    const unpublished = result.days.filter((day) => day.state === "calendar_gap").length;
    const daySummary = [periodDate(month), observed && `本地有记录 ${num(observed)} 天`,
      unpublished && `预期日未收录 ${num(unpublished)} 天`].filter(Boolean).join(" · ");
    view.innerHTML = `
      ${isEvent ? eventTable(result) : `
        ${panel("month", "月", result.months, month, `${result.year} 年 · 月包和日包`)}
        ${panel("day", "日", result.days, "", daySummary)}
        <p id="coverage-day-detail" class="panel-note" aria-live="polite"></p>
      `}
      <div class="coverage-footer">
        <button class="text-link" id="coverage-open-dataset" type="button">查看数据集详情 →</button>
      </div>`;
    $$("[data-coverage-month]", view).forEach((button) => {
      button.onclick = () => ctx.run(() => load(current, { year: result.year, month: button.dataset.coverageMonth.slice(-2) }));
    });
    $$("[data-coverage-day]", view).forEach((button) => {
      button.onclick = () => {
        const day = result.days.find((item) => item.period === button.dataset.coverageDay);
        for (const item of $$("[data-coverage-day]", view)) item.setAttribute("aria-pressed", String(item === button));
        $("#coverage-day-detail", view).textContent = button.getAttribute("aria-label");
        if (day.path) ctx.run(() => openPackage(ctx, day.path));
      };
    });
    $$("[data-coverage-package]", view).forEach((button) => {
      button.onclick = () => ctx.run(() => openPackage(ctx, button.dataset.coveragePackage));
    });
    $("#coverage-open-dataset", view).onclick = () => {
      ctx.state.year = result.year;
      ctx.state.month = null;
      ctx.state.catalogStatus = null;
      ctx.state.catalogOffset = 0;
      ctx.navigate("detail", {
        dataset: current.dataset, frequency: current.frequency, year: result.year, month: focusMonth,
      });
    };
  }

  function coverage(row, { first_year, last_year }, focus = {}) {
    return ctx.api("coverage", { dataset: row.dataset, frequency: row.frequency, first_year, last_year, ...focus });
  }

  function showDetail(data, focus) {
    result = data;
    focusMonth = focus.month ? data.month : "";
    status.textContent = "";
    view.inert = false;
    drawDetail();
  }

  async function load(row, focus = {}, open = false) {
    const request = ++sequence;
    if (current !== row) {
      result = null;
      view.innerHTML = "";
      $("#coverage-selected-year", root).textContent = "";
      $("#coverage-detail-total", root).textContent = "";
      $("#coverage-latest", root).textContent = "";
    }
    current = row;
    details.hidden = false;
    view.inert = true;
    status.textContent = "正在读取覆盖…";
    heading.textContent = rowLabel(row);
    try {
      const years = yearWindow(row, preferences.get(row.scope));
      const data = await coverage(row, { first_year: years[0], last_year: years.at(-1) }, focus);
      if (!ctx.live() || sequence !== request) return;
      showDetail(data, focus);
      drawMatrix();
      if (!dialog.open) {
        if (focus.month) $(`[data-coverage-month="${data.year}${data.month}"]`, view)?.focus();
        else if (open) heading.focus();
      }
    } catch (error) {
      if (!ctx.live() || sequence !== request) return;
      status.textContent = error.message;
    } finally {
      if (ctx.live() && sequence === request) view.inert = false;
    }
  }

  function openSettings(row) {
    editing = row;
    const saved = preferences.get(row.scope);
    const years = yearWindow(row, saved);
    first.value = saved.first_year || "";
    last.value = saved.last_year || "";
    first.placeholder = years[0] || "";
    last.placeholder = years.at(-1) || "";
    mode.value = saved.mode || "auto";
    $("#coverage-settings-scope", dialog).textContent = rowLabel(row);
    settingsStatus.textContent = "";
    dialog.showModal();
  }

  async function saveSettings(changes) {
    if (form.inert) return;
    const row = editing;
    const focus = !details.hidden && current === row && yearWindow(row, changes).includes(result?.year)
      ? { year: result.year, month: focusMonth }
      : {};
    form.inert = true;
    settingsStatus.textContent = "正在保存…";
    try {
      const data = await coverage(row, changes, focus);
      if (!ctx.live()) return;
      displayPreference(data.data_dir, row.scope, changes);
      preferences.set(row.scope, changes);
      if (!details.hidden && current === row) {
        sequence++;
        showDetail(data, focus);
      }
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
    const button = event.target.closest("[data-coverage-select], [data-coverage-year]");
    if (!button) return;
    const row = byScope.get(button.closest("[data-coverage-row]").dataset.coverageRow);
    const year = button.dataset.coverageYear;
    ctx.run(() => load(row, year ? { year } : {}, true));
  };
  pages.onclick = (event) => {
    const button = event.target.closest("[data-year-step]");
    if (!button) return;
    yearPage += Number(button.dataset.yearStep);
    matrix.scrollLeft = 0;
    drawMatrix();
    $("button:not([disabled])", pages)?.focus();
  };
  $("#coverage-close-details", root).onclick = () => {
    sequence++;
    details.hidden = true;
    view.inert = false;
    drawMatrix();
    $$("[data-coverage-select]", matrix).find((button) => button.dataset.coverageSelect === current?.scope)?.focus();
  };
  form.onsubmit = (event) => {
    event.preventDefault();
    ctx.run(() => saveSettings({ first_year: first.value, last_year: last.value, mode: mode.value }));
  };
  $("#coverage-reset", root).onclick = () => {
    ctx.run(() => saveSettings({ first_year: "", last_year: "", mode: "auto" }));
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
