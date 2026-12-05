import { datasetCols, bindDatasetLinks } from "../components/datasets.js";
import { bindOverviewCoverage } from "../components/overview-coverage.js";
import { $, $$, bytes, esc, metric, num, packagePeriod, pill, shortTime, table } from "../ui.js";

const idleTaskStates = new Set(["complete", "cancelled", "failed", "paused"]);
const previewLength = 8;

export async function overview(ctx) {
  const { datasets, issue_count, issues, latest_task, task_counts, totals } = ctx.summary;
  const active = Object.entries(task_counts)
    .filter(([status]) => !idleTaskStates.has(status))
    .reduce((sum, [, count]) => sum + count, 0);
  const latest = datasets.reduce((found, row) => row.latest_published > found ? row.latest_published : found, "");
  const alerts = [
    ["anomaly", issue_count, "目录异常", ""],
    ["anomaly", totals.anomaly, "文件异常", "datasets"],
    ["revision", totals.revision, "有新版本", "datasets"],
    ["missing", totals.missing, "本地缺失", "datasets"],
    ["no_peers", totals.no_peers, "等待节点", "downloads"],
    ["failed", task_counts.failed, "下载失败", "downloads"],
  ].filter(([, count]) => count > 0);

  const view = $("#view");
  view.innerHTML = `
    <section class="metric-grid metrics-four overview-metrics" id="stats" aria-label="目录与下载指标">
      ${metric(num(totals.registered), "目录数据集", `${num(totals.published)} 个数据包`)}
      ${metric(bytes(totals.bytes), "本地存储", `${num(totals.local_files)} 个文件`)}
      ${metric(latest || "—", "最新日期")}
      ${metric(num(active), "活动下载")}
    </section>
    <section class="panel overview-coverage" id="overview-coverage" aria-labelledby="overview-coverage-heading">
      <div class="panel-header">
        <h2 id="overview-coverage-heading">数据包覆盖</h2>
        <span class="panel-meta" id="coverage-total"></span>
      </div>
      <div id="coverage-matrix-wrap" class="coverage-matrix-wrap" role="region" aria-label="各数据集的年月日覆盖" tabindex="0"></div>
      <div class="coverage-footer coverage-matrix-footer">
        <span class="coverage-key"><i class="coverage-mark is-local"></i>就绪 / 收录</span>
      </div>
      <dialog id="coverage-details" class="coverage-details" aria-labelledby="coverage-selected-name">
        <div class="panel-header">
          <h2 id="coverage-selected-name" tabindex="-1"></h2>
          <button id="coverage-close-details" class="button" type="button">关闭</button>
        </div>
        <div class="coverage-details-body">
          <p class="panel-note coverage-status" id="coverage-status" role="status"></p>
          <div id="coverage-view"></div>
          <div class="coverage-controls" id="coverage-summary" hidden>
            <p class="panel-meta" id="coverage-detail-total"></p>
            <p class="panel-meta coverage-latest" id="coverage-latest"></p>
            <div class="coverage-footer">
              <span class="coverage-key"><i class="coverage-mark is-local"></i>就绪</span>
              <span class="coverage-key"><i class="coverage-mark is-no-data"></i>无数据</span>
              <span class="coverage-key"><i class="coverage-mark is-missing"></i>本地缺失</span>
              <span class="coverage-key"><i class="coverage-mark is-downloading"></i>下载中</span>
              <span class="coverage-key"><i class="coverage-mark is-anomaly"></i>需处理</span>
            </div>
          </div>
        </div>
      </dialog>
      <dialog id="coverage-settings-dialog" class="coverage-settings-dialog" aria-labelledby="coverage-settings-title" aria-describedby="coverage-settings-scope">
        <h2 id="coverage-settings-title">显示范围</h2>
        <p id="coverage-settings-scope" class="panel-meta"></p>
        <form id="coverage-options-form">
          <div class="coverage-settings-fields">
            <label>起始年<input id="coverage-first-year" type="number" min="1" max="9999" step="1" autofocus></label>
            <label>结束年<input id="coverage-last-year" type="number" min="1" max="9999" step="1"></label>
          </div>
          <p id="coverage-settings-status" class="panel-meta" role="status"></p>
          <div class="action-row">
            <button class="text-link" id="coverage-reset" type="button">恢复默认</button>
            <button class="button" id="coverage-close-settings" type="button">取消</button>
            <button class="button button-primary" type="submit">保存显示范围</button>
          </div>
        </form>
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
        <button class="text-link" data-go="downloads" type="button">查看任务 →</button>
    </section>
    ${alerts.length ? `
      <section class="overview-attention" aria-labelledby="overview-attention-heading">
        <h2 id="overview-attention-heading">需要处理</h2>
        <div class="chips">
          ${alerts.map(([state, count, title, page]) => `
            <button class="overview-alert" data-go="${page}" data-status="${state}" type="button">${pill(state, `${title} ${num(count)}`)}<span aria-hidden="true">→</span></button>
          `).join("")}
        </div>
      </section>
    ` : ""}
    <section class="panel">
      <div class="panel-header">
        <h2>数据集</h2>
        <div class="action-row">
          <button class="text-link" data-go="datasets" type="button">全部数据集 →</button>
        </div>
      </div>
      <div id="overview-table"></div>
    </section>
    ${issues.length ? `<section class="panel" id="overview-issues"><div class="panel-header"><h2 tabindex="-1">目录异常</h2></div>${table([
      { title: "路径", render: (r) => esc(r.path || "catalog") },
      { title: "原因", render: (r) => esc(r.message || r.error || r.code || "目录无效") },
    ], issues)}</section>` : ""}
  `;

  const area = $("#overview-table", view);
  area.innerHTML = table(datasetCols, datasets.slice(0, previewLength), "本地目录暂无数据集。", "overview-datasets");
  bindDatasetLinks(ctx, area);
  $$("[data-go]", view).forEach((button) => (button.onclick = () => {
    const { go, status } = button.dataset;
    if (go) ctx.navigate(go, go === "datasets" && status ? { status } : {});
    else $("#overview-issues h2", view)?.focus();
  }));
  await bindOverviewCoverage(ctx, $("#overview-coverage", view));
}
