import { matchesCatalogScope, mountCatalogTree } from "../components/catalog-tree.js";
import { mountDownloadDialog } from "../components/download-dialog.js";
import { mountSubscriptionDialog } from "../components/subscriptions.js";
import { transferButtons, transferDialogs, updateSubscribeButton } from "../components/dataset-transfer.js";
import { $, esc, num, empty, categoryLabel, datasetLabel, label, shortTime } from "../ui.js";

const keyOf = ({ dataset, frequency }) => `${dataset}/${frequency}`;
const transferStates = [
  "downloading", "fetching_metadata", "preparing", "checking", "validating", "moving", "queued",
  "retry_wait", "waiting_metadata_peers", "waiting_peers", "paused", "failed", "cancelled", "complete",
];

function scopeRows(datasets, subscriptions) {
  const rows = new Map(datasets.map((row) => {
    const key = keyOf(row);
    return [key, { ...row, key }];
  }));
  for (const item of subscriptions) {
    const { dataset, frequency } = item.body;
    if (!dataset || !frequency) continue;
    const key = keyOf(item.body);
    const [market, asset, data_type] = dataset.split("/");
    const row = rows.get(key) || { dataset, frequency, market, asset, data_type, scope: key, key };
    rows.set(key, { ...row, subscription: item });
  }
  return rows;
}

function scopeProgress(groups) {
  const progress = new Map();
  for (const group of groups) {
    const key = keyOf(group);
    const total = progress.get(key) || { count: 0, byCount: 0, size: 0, bySize: 0, counts: {}, sized: true };
    total.count += group.total;
    total.byCount += group.progress * group.total;
    total.sized &&= group.size != null;
    const weight = Math.max(group.size || 0, 1);
    total.size += weight;
    total.bySize += group.progress * weight;
    for (const [state, count] of Object.entries(group.counts))
      total.counts[state] = (total.counts[state] || 0) + count;
    progress.set(key, total);
  }
  return progress;
}

function subscriptionStart(subscription) {
  if (!subscription) return '<span class="muted">未订阅</span>';
  const { body, next_run: next } = subscription;
  const start = body.start_date || (body.year
    ? `${body.year}${body.month ? "-" + String(body.month).padStart(2, "0") : ""}`
    : "跟进新发布");
  const note = body.enabled === false ? "已停用"
    : body.running_job ? "正在检查" : next > 0 ? `下次检查 ${shortTime(next * 1000)}` : "";
  return `<span>${esc(start)}</span>${note ? `<small class="scope-meta">${esc(note)}</small>` : ""}`;
}

function transferProgress(total, ready, error) {
  if (!total?.count) return `<span class="muted">${error ? "进度暂不可用" : ready ? "暂无下载任务" : "正在读取进度…"}</span>`;
  const ratio = Math.max(0, Math.min(1, total.sized ? total.bySize / total.size : total.byCount / total.count));
  const state = transferStates.find((key) => total.counts[key]);
  const done = total.counts.complete || 0;
  const detail = state === "complete" || total.count === 1 ? label(state)
    : `${label(state)} · ${num(done)} / ${num(total.count)} 项完成`;
  const note = error ? `${detail} · 等待刷新` : detail;
  return `<div class="progress-cell"><progress max="1" value="${ratio}" aria-label="下载进度"></progress>
    <span>${Math.round(ratio * 100)}%</span></div><small class="scope-meta">${esc(note)}</small>`;
}

export async function downloads(ctx) {
  const preset = ctx.state.downloadPreset;
  ctx.state.downloadPreset = null;
  const presetKey = preset ? keyOf(preset) : "";
  const presetRow = ctx.summary.datasets.find((row) => row.scope === presetKey);
  if (presetRow && !matchesCatalogScope(presetRow, ctx.state.transferTreeScope))
    ctx.state.transferTreeScope = presetKey;

  $("#view").innerHTML = `
    <div id="transfer-catalog-layout">
      <aside id="transfer-catalog-tree" aria-label="按数据目录筛选传输" hidden></aside>
      <section class="panel" aria-labelledby="transfer-list-title">
        <div class="panel-header"><h2 id="transfer-list-title">数据订阅</h2>
          <div class="action-row"><span class="panel-meta" id="transfer-scope-count" aria-live="polite"></span>
            <button class="button button-small" id="transfer-catalog-schedule" type="button" disabled
              aria-haspopup="dialog" aria-controls="subscription-editor">定时同步目录</button>
            <a class="button button-small" id="transfer-task-link" href="#/jobs">下载管理</a>
          </div></div>
        <div id="transfer-datasets">
          <table class="scope-transfer-table">
            <thead><tr><th scope="col">数据集</th><th scope="col">订阅起始</th>
              <th scope="col">下载状态</th><th scope="col">操作</th></tr></thead>
            <tbody></tbody>
          </table>
          <div id="transfer-empty"></div>
        </div>
      </section>
    </div>
    ${transferDialogs}`;

  const list = $("#transfer-datasets");
  const table = $("table", list);
  const body = $("tbody", table);
  const emptyState = $("#transfer-empty", list);
  const layout = $("#transfer-catalog-layout");
  const tree = $("#transfer-catalog-tree");
  const scopeCount = $("#transfer-scope-count");
  const schedule = $("#transfer-catalog-schedule");
  const elements = new Map();
  let rows = new Map();
  let treeSnapshot;
  let subscriptions = [];
  let subscriptionsReady = false;
  let subscriptionsRequest;
  let progress = new Map();
  let progressReady = false;
  let progressError = false;
  let progressRequest;
  const download = mountDownloadDialog(ctx, $("#download-dialog"), refreshProgress);
  const subscription = mountSubscriptionDialog(ctx, $("#subscription-editor"), async () => {
    if (subscriptionsRequest) await subscriptionsRequest.catch(() => {});
    await refreshSubscriptions();
  });

  function refreshSubscriptions() {
    subscriptionsRequest ||= ctx.api("settings").then((result) => {
      if (!ctx.live()) return;
      subscriptions = result.subscriptions;
      subscription.update(subscriptions, result.settings.sources[0] ?? result.default_catalog_source);
      subscriptionsReady = true;
      schedule.disabled = false;
      drawRows();
    }).finally(() => { subscriptionsRequest = null; });
    return subscriptionsRequest;
  }

  function refreshProgress() {
    progressRequest ||= ctx.api("tasks", { limit: 1 }).then((result) => {
      if (!ctx.live()) return;
      progress = scopeProgress(result.groups);
      progressReady = true;
      progressError = false;
      drawRows();
    }).catch(() => {
      if (ctx.live()) {
        progressError = true;
        drawRows();
      }
    }).finally(() => { progressRequest = null; });
    return progressRequest;
  }

  function createRow(row) {
    const el = document.createElement("tr");
    el.className = "transfer-dataset-row";
    el.dataset.scope = row.key;
    el.innerHTML = `
      <td class="scope-transfer-identity"><strong class="scope-name"></strong><small class="scope-meta scope-frequency"></small></td>
      <td class="scope-subscription-start"></td>
      <td class="scope-transfer-progress"></td>
      <td class="scope-transfer-actions">${transferButtons}</td>`;
    elements.set(row.key, el);
    return el;
  }

  function drawRows() {
    rows = scopeRows(ctx.summary.datasets, subscriptions);
    const scopes = [...rows.values()];
    const savedScope = ctx.state.transferTreeScope || "";
    const activeScope = scopes.some((row) => matchesCatalogScope(row, savedScope)) ? savedScope : "";
    if (subscriptionsReady && activeScope !== savedScope) ctx.state.transferTreeScope = activeScope;
    const snapshot = JSON.stringify(scopes.map(({ key, labels }) => [key, labels]));
    if (treeSnapshot !== snapshot) {
      treeSnapshot = snapshot;
      layout.classList.toggle("catalog-filter-layout", rows.size > 0);
      tree.hidden = !rows.size;
      if (rows.size) mountCatalogTree(tree, scopes, activeScope, (path) => {
        ctx.state.transferTreeScope = path;
        drawRows();
      });
    }
    const visibleRows = new Map(scopes.filter((row) => matchesCatalogScope(row, activeScope)).map((row) => [row.key, row]));
    const countText = visibleRows.size ? `${num(visibleRows.size)} 个数据范围` : "";
    if (scopeCount.textContent !== countText) scopeCount.textContent = countText;
    for (const [key, el] of elements) {
      if (visibleRows.has(key)) continue;
      el.remove();
      elements.delete(key);
    }
    table.hidden = !rows.size;
    emptyState.hidden = Boolean(rows.size);
    if (!rows.size) {
      emptyState.innerHTML = empty("暂无可订阅的数据", "设置磁力链接源并同步目录后，可在这里订阅或下载。");
      return;
    }
    let next = body.firstElementChild;
    for (const row of visibleRows.values()) {
      const el = elements.get(row.key) || createRow(row);
      if (el === next) next = next.nextElementSibling;
      else body.insertBefore(el, next);
      $(".scope-name", el).textContent = datasetLabel(row);
      const frequency = $(".scope-frequency", el);
      frequency.textContent = categoryLabel(row, "frequency");
      frequency.title = row.key;
      updateSubscribeButton($("[data-subscribe]", el), row.subscription, subscriptionsReady);
      $(".scope-subscription-start", el).innerHTML = subscriptionsReady
        ? subscriptionStart(row.subscription) : '<span class="muted">正在读取订阅…</span>';
      $(".scope-transfer-progress", el).innerHTML = transferProgress(progress.get(row.key), progressReady, progressError);
    }
  }

  list.onclick = (event) => {
    const button = event.target.closest("[data-subscribe], [data-download]");
    if (!button) return;
    const row = rows.get(button.closest("[data-scope]").dataset.scope);
    if (!row) return;
    if (button.hasAttribute("data-subscribe")) subscription.open(row, button);
    else download(row, {}, button);
  };
  schedule.onclick = () => subscription.open(null, schedule);
  drawRows();
  ctx.run(refreshSubscriptions);
  ctx.run(refreshProgress);
  if (presetKey && elements.has(presetKey))
    download(rows.get(presetKey), preset, $("[data-download]", elements.get(presetKey)));
  ctx.poll = () => Promise.all([refreshSubscriptions(), refreshProgress()]);
}
