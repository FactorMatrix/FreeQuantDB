import { $, $$, datasetLabel, empty, esc, human, label, num, options, table } from "../ui.js";
import { openPackage } from "./packages.js";

const statusOrder = ["local", "missing", "downloading", "no_peers", "revision", "anomaly", "pending"];
const dayLabels = {
  observed: "本地有数据",
  listed: "已收录",
  bundled: "归档包范围 · 逐日未核实",
  non_session: "非交易日",
  calendar_gap: "预期日未收录",
  not_listed: "未收录",
  outside_range: "目录范围外",
};
const modes = [["auto", "自动"], ["calendar", "年月日"], ["event", "事件"]];
const nativeKinds = { year: "年包", month: "月包", day: "日包" };
const count = (counts) => Object.values(counts).reduce((total, value) => total + value, 0);
const periodDate = (period) => [period.slice(0, 4), period.slice(4, 6), period.slice(6)].filter(Boolean).join("-");

function displayPreference(root, scope, value) {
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

function packageMarks(counts) {
  const total = count(counts);
  if (total > 18) return `<progress class="coverage-progress" value="${counts.local || 0}" max="${total}" aria-hidden="true"></progress>`;
  return `<span class="coverage-marks" aria-hidden="true">${statusOrder.map((status) =>
    `<i class="coverage-mark is-${status}"></i>`.repeat(counts[status] || 0)
  ).join("")}</span>`;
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
  const view = $("#coverage-view", root);
  if (!rows.length) {
    view.innerHTML = empty("暂无数据集", "更新磁力链接后可查看数据包覆盖。");
    return;
  }
  const selector = $("#coverage-scope", root);
  const newest = rows.reduce((best, row) => (row.end_date || "") > (best.end_date || "") ? row : best, rows[0]);
  selector.innerHTML = options(
    rows.map((row) => [row.scope, `${datasetLabel(row)} · ${human(row.frequency)}`]),
    rows.some((row) => row.scope === ctx.state.coverageScope) ? ctx.state.coverageScope : newest.scope,
  );
  const first = $("#coverage-first-year", root);
  const last = $("#coverage-last-year", root);
  const mode = $("#coverage-mode", root);
  mode.innerHTML = options(modes, "auto");
  const status = $("#coverage-status", root);
  let current, result, sequence = 0;
  let focusDay = "", focusMonth = "";
  const folders = ctx.state.coverageWindows ||= {};
  const windowParams = ({ first_year, last_year } = {}) => ({ first_year, last_year });

  function draw() {
    const isEvent = mode.value === "event" || (mode.value !== "calendar" && result.event_dataset);
    const total = result.years.reduce((sum, row) => sum + count(row.counts), 0);
    const ready = result.years.reduce((sum, row) => sum + (row.counts.local || 0), 0);
    $("#coverage-total", root).textContent = total
      ? `显示范围内 ${num(ready)} / ${num(total)} 个包就绪`
      : "显示范围内暂无收录";
    $("#coverage-latest", root).textContent = [
      result.latest_local && `本地包记录最晚日期 ${result.latest_local}`,
      result.latest_published && `目录收录至 ${result.latest_published}`,
    ].filter(Boolean).join(" · ");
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
      ${panel("year", "年", result.years, result.year, "年内实际分包 · 就绪 / 收录")}
      ${isEvent ? eventTable(result) : `
        ${panel("month", "月", result.months, month, `${result.year} 年 · 月包和日包`)}
        ${panel("day", "日", result.days, focusDay, daySummary)}
        <p id="coverage-day-detail" class="panel-note" aria-live="polite"></p>
      `}
      <div class="coverage-footer">
        <span class="coverage-key"><i class="coverage-mark is-local"></i>就绪</span>
        <span class="coverage-key"><i class="coverage-mark is-missing"></i>本地缺失</span>
        <span class="coverage-key"><i class="coverage-mark is-downloading"></i>下载中</span>
        <span class="coverage-key"><i class="coverage-mark is-anomaly"></i>需处理</span>
        <button class="text-link" id="coverage-open-dataset" type="button">查看数据集详情 →</button>
      </div>`;
    $$("[data-coverage-year]", view).forEach((button) => {
      button.onclick = () => ctx.run(() => load({ year: button.dataset.coverageYear }));
    });
    $$("[data-coverage-month]", view).forEach((button) => {
      button.onclick = () => ctx.run(() => load({ year: result.year, month: button.dataset.coverageMonth.slice(-2) }));
    });
    $$("[data-coverage-day]", view).forEach((button) => {
      button.onclick = () => {
        const period = button.dataset.coverageDay;
        const day = result.days.find((item) => item.period === period);
        focusDay = period;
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

  async function load(focus = {}, changes) {
    const row = rows.find((item) => item.scope === selector.value);
    if (!row) return;
    const request = ++sequence;
    const params = { dataset: row.dataset, frequency: row.frequency };
    status.textContent = "正在读取覆盖…";
    view.inert = true;
    try {
      let saved = changes || folders[row.scope];
      let data = await ctx.api("coverage", { ...params, ...windowParams(saved), ...focus });
      if (!ctx.live() || sequence !== request) return;
      if (!saved) {
        saved = displayPreference(data.data_dir, row.scope);
        if (saved.first_year || saved.last_year) data = await ctx.api("coverage", { ...params, ...windowParams(saved), ...focus });
      }
      if (!ctx.live() || sequence !== request) return;
      if (changes) displayPreference(data.data_dir, row.scope, changes);
      focusDay = "";
      focusMonth = focus.month ? data.month : "";
      result = data;
      current = row;
      folders[row.scope] = saved;
      ctx.state.coverageScope = row.scope;
      first.value = saved.first_year || "";
      last.value = saved.last_year || "";
      first.placeholder = data.window_start || "";
      last.placeholder = data.window_end || "";
      mode.value = saved.mode || "auto";
      status.textContent = changes ? "显示范围已保存。" : "";
      draw();
      if (focus.month) $(`[data-coverage-month="${data.year}${data.month}"]`, view)?.focus();
      else if (focus.year) $(`[data-coverage-year="${data.year}"]`, view)?.focus();
    } catch (error) {
      if (ctx.live() && sequence === request) {
        status.textContent = error.message;
        if (current && selector.value !== current.scope) selector.value = current.scope;
      }
    } finally {
      if (ctx.live() && sequence === request) view.inert = false;
    }
  }

  selector.onchange = () => ctx.run(() => load());
  $("#coverage-options-form", root).onsubmit = (event) => {
    event.preventDefault();
    ctx.run(() => load({}, { first_year: first.value, last_year: last.value, mode: mode.value }));
  };
  $("#coverage-reset", root).onclick = () =>
    ctx.run(() => load({}, { first_year: "", last_year: "", mode: "auto" }));
  await load();
}
