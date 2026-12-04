import { datasetCols, bindDatasetLinks } from "../components/datasets.js";
import { $, $$, bytes, esc, human, label, metric, num, packagePeriod, pill, shortTime, table } from "../ui.js";

const idleTaskStates = new Set(["complete", "cancelled", "failed", "paused"]);
const previewLength = 8;
const assetGroup = (dataset) => `${dataset.market}/${dataset.asset}`;
const coverageLabels = {
  ready: "本地就绪", partial: "部分就绪", missing: "待下载",
  moving: "下载中", attention: "需处理", empty: "未收录",
};

function coverageGroups(datasets) {
  const groups = new Map();
  const years = new Set();
  for (const dataset of datasets) {
    if (!dataset.published) continue;
    const key = assetGroup(dataset);
    if (!groups.has(key)) {
      groups.set(key, {
        name: `${human(dataset.market)} · ${human(dataset.asset)}`,
        published: 0, ready: 0, byYear: new Map(),
      });
    }
    const group = groups.get(key);
    group.published += dataset.published;
    group.ready += dataset.counts.local || 0;
    for (const [year, counts] of Object.entries(dataset.years ?? {})) {
      years.add(year);
      if (!group.byYear.has(year)) group.byYear.set(year, { counts: {}, datasets: [] });
      const cell = group.byYear.get(year);
      cell.datasets.push(dataset);
      for (const [state, count] of Object.entries(counts)) {
        cell.counts[state] = (cell.counts[state] || 0) + count;
      }
    }
  }
  return { groups, years: [...years].sort() };
}

function coverageCell(groupKey, group, year) {
  const cell = group.byYear.get(year);
  const name = esc(`${group.name} · ${year}`);
  if (!cell) return `<td><span class="coverage-tile empty" title="${name} · 未收录" aria-label="未收录"></span></td>`;
  const counts = cell.counts;
  const total = Object.values(counts).reduce((sum, count) => sum + count, 0);
  let state = "missing";
  if (counts.anomaly || counts.revision || counts.pending || counts.no_peers) state = "attention";
  else if (counts.downloading) state = "moving";
  else if (counts.local === total) state = "ready";
  else if (counts.local) state = "partial";
  const details = Object.entries(counts).map(([key, count]) => `${label(key)} ${num(count)}`).join("，");
  const description = `${name} · ${esc(details)}`;
  return `<td><button type="button" class="coverage-tile ${state}" data-coverage-group="${esc(groupKey)}"
      data-coverage-year="${esc(year)}" title="${description}" aria-label="${description}"></button></td>`;
}

function coverageMatrix(groups, years) {
  if (!years.length) {
    return `<p class="overview-empty">${groups.size ? "年度覆盖暂不可用。" : "暂无数据包，更新磁力链接后可查看覆盖。"}</p>`;
  }
  return `
    <div class="coverage-scroll">
      <table class="coverage-matrix" aria-label="各市场资产的年度数据包状态">
        <thead><tr><th scope="col">市场 / 资产</th>${years.map((year) => `<th scope="col">${esc(year)}</th>`).join("")}<th scope="col">就绪 / 收录</th></tr></thead>
        <tbody>${[...groups].map(([key, group]) => `<tr>
          <th scope="row"><button class="coverage-group" type="button" data-overview-group="${esc(key)}"
            aria-pressed="false" aria-controls="overview-table">${esc(group.name)}</button></th>
          ${years.map((year) => coverageCell(key, group, year)).join("")}
          <td class="coverage-count">${num(group.ready)} / ${num(group.published)}</td>
        </tr>`).join("")}</tbody>
      </table>
    </div>
    <div class="overview-legend" aria-label="数据包状态图例">
      ${Object.entries(coverageLabels).map(([state, title]) => `<span><i class="coverage-tile ${state}" aria-hidden="true"></i>${title}</span>`).join("")}
    </div>`;
}

export async function overview(ctx) {
  const { datasets, issue_count, issues, latest_task, task_counts, totals } = ctx.summary;
  const active = Object.entries(task_counts)
    .filter(([status]) => !idleTaskStates.has(status))
    .reduce((sum, [, count]) => sum + count, 0);
  const { groups, years } = coverageGroups(datasets);
  const ready = [...groups.values()].reduce((sum, group) => sum + group.ready, 0);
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
      ${metric(totals.latest_local || (totals.local_files ? "待核对" : "—"), "本地最新交易日")}
      ${metric(num(active), "活动下载")}
    </section>
      <section class="panel overview-coverage" aria-labelledby="overview-coverage-heading">
        <div class="panel-header">
          <h2 id="overview-coverage-heading">数据包覆盖</h2>
          <span class="panel-meta">${num(ready)} / ${num(totals.published)} 个就绪</span>
        </div>
        ${coverageMatrix(groups, years)}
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
        <h2>数据集 <span class="panel-meta" id="overview-filter-label"></span></h2>
        <div class="action-row">
          <button class="text-link" id="clear-overview-group" type="button" hidden>清除筛选</button>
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

  const clearGroup = $("#clear-overview-group", view);
  const groupButtons = $$("[data-overview-group]", view);
  let activeGroup = "";
  function openYear(dataset, frequency, year) {
    ctx.state.month = null;
    ctx.state.catalogStatus = null;
    ctx.state.catalogOffset = 0;
    ctx.navigate("detail", { dataset, frequency, tab: "coverage", year });
  }
  function showDatasets(group = "", year = "") {
    activeGroup = group;
    clearGroup.hidden = !group;
    $("#overview-filter-label", view).textContent = group ? [groups.get(group).name, year].filter(Boolean).join(" · ") : "";
    for (const button of groupButtons) {
      button.setAttribute("aria-pressed", String(button.dataset.overviewGroup === group));
    }
    const items = group ? datasets.filter((row) => assetGroup(row) === group && (!year || row.years?.[year])) : datasets;
    const visible = year ? items : items.slice(0, previewLength);
    const area = $("#overview-table", view);
    area.innerHTML = table(datasetCols, visible, "本地目录暂无数据集。", "overview-datasets");
    if (items.length > visible.length) {
      area.insertAdjacentHTML(
        "beforeend", `<p class="overview-table-note">显示 ${num(previewLength)} / ${num(items.length)} 个数据集</p>`,
      );
    }
    if (year) {
      for (const button of $$("[data-open-dataset]", area)) {
        button.onclick = () => openYear(button.dataset.openDataset, button.dataset.frequency, year);
      }
    } else {
      bindDatasetLinks(ctx, area);
    }
  }
  for (const button of groupButtons) {
    button.onclick = () => showDatasets(activeGroup === button.dataset.overviewGroup ? "" : button.dataset.overviewGroup);
  }
  for (const button of $$(".coverage-matrix [data-coverage-year]", view)) {
    button.onclick = () => {
      const { coverageGroup: group, coverageYear: year } = button.dataset;
      const matching = groups.get(group).byYear.get(year).datasets;
      if (matching.length === 1) {
        const { dataset, frequency } = matching[0];
        openYear(dataset, frequency, year);
      } else {
        showDatasets(group, year);
        $("#overview-table", view).scrollIntoView({ block: "nearest" });
      }
    };
  }
  clearGroup.onclick = () => showDatasets();
  $$("[data-go]", view).forEach((button) => (button.onclick = () => {
    const { go, status } = button.dataset;
    if (go) ctx.navigate(go, go === "datasets" && status ? { status } : {});
    else $("#overview-issues h2", view)?.focus();
  }));
  showDatasets();
}
