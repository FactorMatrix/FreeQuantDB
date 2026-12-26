import { renderMarkup } from "../vue-workbench.js";
import { datasetCols, bindDatasetLinks } from "../components/datasets.js";
import { bindOverviewCoverage, coverageLegend } from "../components/overview-coverage.js";
import { $, $$, bindPager, bytes, esc, metric, num, packagePeriod, pager, pill, scopeLabel, shortTime, table } from "../ui.js";

const idleTaskStates = new Set(["complete", "cancelled", "failed", "paused"]);
const previewLength = 8;
const missingPageSize = 30;

function dailyMetric(daily, missing) {
  const note = daily ? dailyProgress(daily) : "暂无日更新";
  if (!missing) return metric(daily?.date || "—", "最新日磁力链接", note);
  return `<article class="metric-card">
    <span>最新日磁力链接</span><strong>${esc(daily.date)}</strong>
    <small>${esc(note)} · <button type="button" class="text-link daily-missing-toggle"
      id="daily-missing-toggle" aria-haspopup="dialog" aria-controls="daily-missing-details">缺 ${num(missing)}</button></small>
  </article>`;
}

function dailyProgress(daily) {
  const progress = `${daily.no_increment ? "已更新" : "已录入"} ${num(daily.available + daily.no_increment)} / ${num(daily.expected)}`;
  return daily.no_increment ? `${progress} · 无增量 ${num(daily.no_increment)}` : progress;
}

function bindDailyMissing(view, datasets, scopes) {
  if (!scopes.length) return;
  const toggle = $("#daily-missing-toggle", view);
  const dialog = $("#daily-missing-details", view);
  const search = $("#daily-missing-search", dialog);
  const list = $("#daily-missing-list", dialog);
  const empty = $("#daily-missing-empty", dialog);
  const navigation = $("#daily-missing-pager", dialog);
  let entries;

  function render(offset = 0) {
    const query = search?.value.trim().toLowerCase() || "";
    const matched = query ? entries.filter((entry) => entry.search.includes(query)) : entries;
    renderMarkup(list, matched.slice(offset, offset + missingPageSize).map(({ scope, name }) =>
      `<li data-scope="${esc(scope)}">${esc(name)}</li>`,
    ).join(""));
    list.scrollTop = 0;
    empty.hidden = matched.length > 0;
    renderMarkup(navigation, matched.length > missingPageSize
      ? pager({ total: matched.length, offset, limit: missingPageSize }, "daily-missing")
      : "");
    bindPager("daily-missing", { total: matched.length, offset, limit: missingPageSize }, render);
  }

  toggle.onclick = () => {
    if (!entries) {
      const byScope = new Map(datasets.map((row) => [row.scope, row]));
      entries = scopes.map((scope) => {
        const name = scopeLabel(byScope.get(scope) || { scope });
        return { scope, name, search: `${name} ${scope} ${byScope.get(scope)?.name || ""}`.toLowerCase() };
      });
    }
    if (search) search.value = "";
    render();
    dialog.showModal();
  };
  if (search) search.oninput = () => render();
  $("#daily-missing-close", dialog).onclick = () => dialog.close();
  dialog.onclose = () => toggle.focus();
}

export function overview(ctx) {
  const { datasets, issues, latest_daily_magnets: daily, latest_task, task_counts, totals } = ctx.summary;
  const active = Object.entries(task_counts)
    .filter(([status]) => !idleTaskStates.has(status))
    .reduce((sum, [, count]) => sum + count, 0);
  const missingScopes = daily?.missing_scopes || [];
  const view = $("#view");
  renderMarkup(view, `
    <section class="metric-grid metrics-four overview-metrics" id="stats" aria-label="目录与下载指标">
      ${metric(num(totals.registered), "目录数据集", `${num(totals.published)} 个数据包`)}
      ${metric(bytes(totals.bytes), "本地存储", `${num(totals.local_files)} 个文件`)}
      ${dailyMetric(daily, missingScopes.length)}
      ${metric(num(active), "下载活动")}
    </section>
    ${missingScopes.length ? `
      <dialog id="daily-missing-details" class="daily-missing-details" aria-labelledby="daily-missing-title">
        <div class="panel-header">
          <div><h2 id="daily-missing-title">日更新缺项</h2><p class="panel-meta"><time datetime="${esc(daily.date)}">${esc(daily.date)}</time> · ${num(missingScopes.length)} 个数据范围</p></div>
          <button type="button" id="daily-missing-close" class="button">关闭</button>
        </div>
        <div class="daily-missing-body">
          ${missingScopes.length > 1 ? '<input type="search" id="daily-missing-search" aria-label="筛选缺项" placeholder="搜索数据集或频率" autocomplete="off" autofocus>' : ""}
          <ul id="daily-missing-list" aria-label="缺项数据集"></ul>
          <p id="daily-missing-empty" class="muted" hidden>没有匹配的缺项</p>
          <div id="daily-missing-pager"></div>
        </div>
      </dialog>
    ` : ""}
    <section class="panel overview-coverage" id="overview-coverage" aria-labelledby="overview-coverage-heading">
      <div class="panel-header">
        <h2 id="overview-coverage-heading">数据包覆盖</h2>
        <span class="panel-meta" id="coverage-total" aria-live="polite"></span>
      </div>
      <div${datasets.length ? ' class="catalog-filter-layout"' : ""}>
        ${datasets.length ? '<aside id="coverage-catalog-tree" aria-label="按数据目录筛选覆盖"></aside>' : ""}
        <div class="coverage-matrix-content">
          <div id="coverage-matrix-wrap" class="coverage-matrix-wrap" role="region" aria-label="各数据集的年月日覆盖" tabindex="0"></div>
          <div id="coverage-pagination" class="pagination coverage-pagination" hidden></div>
          <div class="coverage-footer coverage-matrix-footer" role="group" aria-label="覆盖状态图例">${coverageLegend}</div>
        </div>
      </div>
      <div id="coverage-pin-popover" class="coverage-pin-popover" role="dialog" aria-label="图钉置顶与颜色设置" hidden></div>
      <dialog id="coverage-details" class="coverage-details" aria-labelledby="coverage-selected-name">
        <div class="panel-header">
          <h2 id="coverage-selected-name" tabindex="-1"></h2>
          <div class="coverage-header-legend" role="group" aria-label="覆盖状态图例">${coverageLegend}</div>
          <button id="coverage-close-details" class="button" type="button">关闭</button>
        </div>
        <div class="coverage-details-body">
          <p class="panel-note coverage-status" id="coverage-status" role="status"></p>
          <div id="coverage-view"></div>
          <div class="coverage-controls" id="coverage-summary" hidden>
            <p class="panel-meta" id="coverage-detail-total"></p>
            <p class="panel-meta coverage-latest" id="coverage-latest"></p>
          </div>
        </div>
      </dialog>
    </section>
    <section class="overview-activity" aria-labelledby="overview-downloads-heading">
        <h2 id="overview-downloads-heading">最近下载</h2>
        <div class="overview-latest-task">
          ${latest_task ? `
            <div>${pill(latest_task.status)} <strong>${esc(packagePeriod(latest_task) || "数据包")}</strong></div>
            ${latest_task.updated_at ? `<time datetime="${esc(latest_task.updated_at)}">${esc(shortTime(latest_task.updated_at))}</time>` : ""}
          ` : '<span class="muted">暂无下载记录</span>'}
        </div>
        <button class="text-link" data-go="jobs" type="button">查看任务 →</button>
    </section>
    <section class="overview-attention" id="overview-attention" aria-labelledby="overview-attention-heading" hidden>
      <h2 id="overview-attention-heading">需要处理</h2>
      <div class="chips">
        <button class="overview-alert" data-go="jobs" data-status="failed" type="button"></button>
      </div>
    </section>
    <section class="panel">
      <div class="panel-header">
        <h2>数据集</h2>
        <div class="action-row">
          <button class="text-link" data-go="datasets" type="button">全部数据集 →</button>
        </div>
      </div>
      <div id="overview-table"></div>
    </section>
    ${issues.length ? `<section class="panel" id="overview-issues"><div class="panel-header"><h2>目录异常</h2></div>${table([
      { title: "路径", render: (r) => esc(r.path || "catalog") },
      { title: "原因", render: (r) => esc(r.message || r.error || r.code || "目录无效") },
    ], issues)}</section>` : ""}
  `);

  const area = $("#overview-table", view);
  renderMarkup(area, table(datasetCols, datasets.slice(0, previewLength), "本地目录暂无数据集。", "overview-datasets"));
  bindDatasetLinks(ctx, area);
  let displayedDatasets = datasets;
  function refreshDatasetPreview() {
    const nextDatasets = ctx.summary.datasets;
    if (nextDatasets === displayedDatasets) return;
    const before = displayedDatasets.slice(0, previewLength);
    const rows = nextDatasets.slice(0, previewLength);
    const focused = area.contains(document.activeElement) ? document.activeElement : null;
    if (rows.length === before.length && rows.every((row, i) => row.scope === before[i].scope)) {
      const renderedRows = $$("tbody tr", area);
      rows.forEach((row, i) => {
        datasetCols.forEach(({ render }, column) => {
          const markup = render(row);
          if (markup !== render(before[i])) renderMarkup(renderedRows[i].cells[column], markup);
        });
      });
    } else {
      renderMarkup(area, table(datasetCols, rows, "本地目录暂无数据集。", "overview-datasets"));
    }
    bindDatasetLinks(ctx, area);
    if (focused && !focused.isConnected) {
      $$('[data-open-dataset]', area).find(({ dataset }) => dataset.openDataset === focused.dataset.openDataset &&
        dataset.frequency === focused.dataset.frequency)?.focus({ preventScroll: true });
    }
    displayedDatasets = nextDatasets;
  }
  bindDailyMissing(view, datasets, missingScopes);
  $$("[data-go]", view).forEach((button) => (button.onclick = () => {
    const { go, status } = button.dataset;
    if (go === "jobs") ctx.navigate(go, { dataset: "", frequency: "", status });
    else ctx.navigate(go);
  }));
  const refreshCoverage = bindOverviewCoverage(ctx, $("#overview-coverage", view));
  const attention = $("#overview-attention", view);
  let displayedFailed;
  function showFailedDownloads() {
    const total = ctx.overviewActivity?.failed ?? ctx.summary.task_counts.failed ?? 0;
    if (total === displayedFailed) return;
    displayedFailed = total;
    if (!total && attention.contains(document.activeElement)) {
      $(".overview-activity [data-go='jobs']", view).focus({ preventScroll: true });
    }
    attention.hidden = !total;
    if (total) renderMarkup($(".overview-alert", attention), `${pill("failed", `下载失败 ${num(total)}`)}<span aria-hidden="true">→</span>`);
  }
  showFailedDownloads();
  ctx.poll = async () => {
    showFailedDownloads();
    refreshDatasetPreview();
    await refreshCoverage?.();
  };
}
