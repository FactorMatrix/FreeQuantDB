import { mountCatalogSource } from "../components/catalog-source.js";
import { mountDownloadDialog } from "../components/download-dialog.js";
import { mountSubscriptionDialog } from "../components/subscriptions.js";
import { bindPackages } from "../components/packages.js";
import { $, $$, esc, num, bytes, rate, label, table, options, pager, bindPager, empty,
  datasetLabel, human, packageKind, packagePeriod, reasonText, tone } from "../ui.js";

const workingStates = ["queued", "preparing", "fetching_metadata", "validating", "downloading", "checking", "moving", "retry_wait"];
const waitingStates = ["waiting_metadata_peers", "waiting_peers"];
const taskFilters = [
  ...workingStates,
  ...waitingStates,
  "complete",
  "failed",
  "paused",
  "cancelled",
];
const progress = (value) =>
  `<div class="progress-cell"><progress max="1" value="${value}" aria-label="下载进度"></progress><span>${(value * 100).toFixed(0)}%</span></div>`;
const taskLabel = (state) =>
  ({ waiting_metadata_peers: "等待种子节点", waiting_peers: "等待数据节点" })[state] || label(state);
const statusText = (state, text = taskLabel(state)) =>
  `<span class="ops-state ${tone(state)}"><i class="dot" aria-hidden="true"></i>${esc(text)}</span>`;

function taskActions(task) {
  const allowed = ["failed", "cancelled"].includes(task.status)
    ? [["retry", "重试"]]
    : task.status === "paused"
      ? [
          ["resume", "恢复"],
          ["cancel", "取消"],
        ]
      : ["complete"].includes(task.status)
        ? []
        : [
            ["pause", "暂停"],
            ["cancel", "取消"],
          ];
  return `<div class="row-actions">${allowed.map(([op, text]) => `<button class="text-link" data-task="${task.id}" data-operation="${op}">${text}</button>`).join("") || '<span class="muted">—</span>'}</div>`;
}
const taskTable = (tasks) =>
  table(
    [
      {
        title: "交易日 / 数据包",
        render: (r) => {
          const name = esc(packagePeriod(r)) + " · " + packageKind(r);
          const link = r.catalog_path
            ? `<button class="text-link" data-package="${esc(r.catalog_path)}">${name}</button>`
            : name;
          return link + (r.origin === "subscription" ? '<span class="cell-sub">订阅下载</span>' : "");
        }
      },
      { title: "状态", render: (r) => statusText(r.status) },
      { title: "进度", render: (r) => progress(r.progress) },
      {
        title: "下载 / 上传",
        render: (r) =>
          `${r.metrics.download_rate == null ? "—" : rate(r.metrics.download_rate)}<span class="cell-sub">↑ ${r.metrics.upload_rate == null ? "—" : rate(r.metrics.upload_rate)}</span>`,
      },
      {
        title: "节点",
        render: (r) => (r.metrics.peers == null ? "—" : num(r.metrics.peers)),
        n: true,
      },
      {
        title: "原因",
        render: (r) =>
          r.reason
            ? `<span class="truncate" title="${esc(reasonText(r.reason)[1])}">${esc(reasonText(r.reason)[0])}</span>`
            : "—",
      },
      { title: "操作", render: taskActions },
    ],
    tasks,
    "暂无符合条件的任务",
  );
function bindTasks(ctx, root, refresh) {
  $$("[data-task]", root).forEach(
    (b) =>
      (b.onclick = () =>
        ctx.run(async () => {
          await ctx.act("task", {
            id: b.dataset.task,
            operation: b.dataset.operation,
          });
          await refresh();
        })),
  );
  bindPackages(ctx, root);
}

const keyOf = ({ dataset, frequency }) => `${dataset}/${frequency}`;

function scopeRows(datasets, groups, subscriptions) {
  const rows = new Map();
  function rowFor(scope) {
    const key = keyOf(scope);
    if (!rows.has(key)) rows.set(key, {
      ...scope, key, total: 0, counts: {}, hasSizes: true, bytes: 0, weighted: 0, byCount: 0,
    });
    return rows.get(key);
  }
  for (const dataset of datasets) rowFor(dataset);
  for (const group of groups) {
    if (!group.dataset || !group.frequency) continue;
    const row = rowFor({ dataset: group.dataset, frequency: group.frequency });
    row.total += group.total;
    row.byCount += group.progress * group.total;
    if (group.size == null) row.hasSizes = false;
    const weight = Math.max(group.size || 0, 1);
    row.weighted += group.progress * weight;
    row.bytes += weight;
    for (const [state, count] of Object.entries(group.counts))
      row.counts[state] = (row.counts[state] || 0) + count;
  }
  for (const item of subscriptions) {
    const { dataset, frequency } = item.body;
    if (dataset && frequency) rowFor({ dataset, frequency }).subscription = item;
  }
  return rows;
}

export async function downloads(ctx) {
  const preset = ctx.state.downloadPreset;
  ctx.state.downloadPreset = null;
  const settingsOpen = ctx.state.transferSettingsOpen;
  $("#view").innerHTML = `
    <section class="panel catalog-source" aria-labelledby="catalog-source-title">
      <div class="panel-header"><h2 id="catalog-source-title">数据源</h2><div class="action-row">
        <span class="panel-meta" id="catalog-source-status" role="status"></span>
        <button class="text-link" id="catalog-schedule" type="button" disabled>定时同步目录</button></div></div>
      <div class="panel-body"></div>
    </section>
    <section class="panel" aria-labelledby="transfer-list-title">
      <div class="panel-header"><h2 id="transfer-list-title">数据传输</h2></div>
      <div id="transfer-datasets"></div>
    </section>
    <details class="panel ops-transfer-settings" id="transfer-settings" ${settingsOpen ? "open" : ""}>
      <summary class="panel-header"><h2>共享与限速</h2></summary>
      <div class="panel-body" id="transfer-settings-content"></div>
    </details>
    <dialog id="download-dialog" class="drawer" aria-labelledby="download-title"></dialog>
    <dialog id="subscription-editor" class="drawer" aria-labelledby="subscription-title"></dialog>`;

  const list = $("#transfer-datasets");
  const catalogSchedule = $("#catalog-schedule");
  const elements = new Map();
  let rows = new Map();
  let groups = [];
  let subscriptions = [];
  let subscriptionsReady = false;
  let tasksReady = false;
  let taskError = false;
  let historyScope = "";
  let historyStatus = "";
  let historyOffset = 0;
  let historyRequest = 0;
  let historySnapshot;
  let tasksRequest = 0;
  let catalogSchedulePending = ctx.routeChanged && ctx.routeParams.get("tab") === "catalog-schedule";
  const download = mountDownloadDialog(ctx, $("#download-dialog"), refreshTasks);
  const subscription = mountSubscriptionDialog(ctx, $("#subscription-editor"), async () => {
    const result = await ctx.api("settings");
    if (ctx.live()) updateSubscriptions(result);
  });
  function updateSubscriptions(result) {
    subscriptions = result.subscriptions;
    subscription.update(subscriptions, result.settings.sources[0]);
    subscriptionsReady = true;
    catalogSchedule.disabled = false;
    drawRows();
    if (catalogSchedulePending) {
      catalogSchedulePending = false;
      subscription.open(null, catalogSchedule);
    }
  }
  catalogSchedule.onclick = () => subscription.open(null, catalogSchedule);

  function createRow(row) {
    const el = document.createElement("article");
    el.className = "transfer-dataset-row";
    el.dataset.scope = row.key;
    el.innerHTML = `<div class="scope-transfer-main">
      <div class="scope-transfer-identity"><strong class="scope-name"></strong><small class="scope-frequency"></small></div>
      <div class="scope-transfer-progress"></div>
      <div class="scope-transfer-actions"><button type="button" class="button" data-subscribe>订阅</button>
        <button type="button" class="button button-primary" data-download>下载</button></div>
      <button type="button" class="text-link scope-history-toggle" data-tasks aria-expanded="false"></button>
    </div><div class="scope-task-history" hidden></div>`;
    elements.set(row.key, el);
    list.append(el);
    return el;
  }
  function drawRows() {
    rows = scopeRows(ctx.summary.datasets, groups, subscriptions);
    for (const [key, el] of elements) {
      if (rows.has(key)) continue;
      if (historyScope === key) clearHistory();
      el.remove();
      elements.delete(key);
    }
    list.querySelector(":scope > .empty-state")?.remove();
    if (!rows.size) {
      list.innerHTML = tasksReady ? empty("暂无可传输的数据", "设置数据源并同步目录后，可在这里订阅或下载。")
        : empty(taskError ? "暂时无法读取传输记录" : "正在读取传输记录…");
      return;
    }
    for (const row of rows.values()) {
      const el = elements.get(row.key) || createRow(row);
      $(".scope-name", el).textContent = datasetLabel(row);
      const frequency = $(".scope-frequency", el);
      frequency.textContent = human(row.frequency);
      frequency.title = row.key;
      const subscribe = $("[data-subscribe]", el);
      const subscribed = Boolean(row.subscription && row.subscription.body.enabled !== false);
      subscribe.disabled = !subscriptionsReady;
      subscribe.textContent = subscribed ? "已订阅" : "订阅";
      subscribe.classList.toggle("is-subscribed", subscribed);
      subscribe.title = subscriptionsReady ? "设置订阅" : "请先读取数据源设置";
      const total = row.total;
      const summary = Object.entries(row.counts).map(([s, n]) => `${taskLabel(s)} ${num(n)}`).join(" · ");
      const display = total ? progress(row.hasSizes ? row.weighted / row.bytes : row.byCount / total)
        + `<small>${esc(summary)}</small>` : `<small>${tasksReady ? "暂无下载任务" : taskError ? "任务记录暂时不可用" : "正在读取任务…"}</small>`;
      const stats = $(".scope-transfer-progress", el);
      if (stats.dataset.snapshot !== display) {
        stats.innerHTML = display;
        stats.dataset.snapshot = display;
      }
      const history = $("[data-tasks]", el);
      history.textContent = `任务 ${num(total)}`;
      history.disabled = !total && historyScope !== row.key;
      history.hidden = history.disabled;
    }
  }
  function clearHistory() {
    historyRequest++;
    const el = elements.get(historyScope);
    if (el) {
      $("[data-tasks]", el).setAttribute("aria-expanded", "false");
      const area = $(".scope-task-history", el);
      area.hidden = true;
      area.replaceChildren();
    }
    historyScope = "";
    historyStatus = "";
    historyOffset = 0;
    historySnapshot = undefined;
  }
  function openHistory(key) {
    const wasOpen = key === historyScope;
    clearHistory();
    if (wasOpen) return;
    historyScope = key;
    const el = elements.get(key);
    $("[data-tasks]", el).setAttribute("aria-expanded", "true");
    const area = $(".scope-task-history", el);
    area.hidden = false;
    area.innerHTML = `<label class="scope-status-filter">任务状态<select id="task-status">${options(
      taskFilters.map((k) => [k, taskLabel(k)]), "", "全部状态",
    )}</select></label><div id="task-board"></div>`;
    $("#task-status", area).onchange = (event) => {
      historyStatus = event.target.value;
      historyOffset = 0;
      ctx.run(refreshHistory);
    };
    ctx.run(refreshHistory);
  }
  async function refreshHistory() {
    const row = rows.get(historyScope);
    if (!row) return;
    const ticket = ++historyRequest;
    const data = await ctx.api("tasks", { dataset: row.dataset, frequency: row.frequency,
      status: historyStatus, offset: historyOffset, limit: 20 });
    if (!ctx.live() || ticket !== historyRequest) return;
    if (historyOffset && historyOffset >= data.total) {
      historyOffset = Math.max(0, (Math.ceil(data.total / data.limit) - 1) * data.limit);
      return refreshHistory();
    }
    const snapshot = JSON.stringify([data.items, data.offset, data.total]);
    if (snapshot === historySnapshot) return;
    historySnapshot = snapshot;
    const board = $("#task-board", elements.get(historyScope));
    board.innerHTML = taskTable(data.items) + pager(data, "task-history");
    bindPager("task-history", data, (offset) => { historyOffset = offset; ctx.run(refreshHistory); });
    bindTasks(ctx, board, refreshTasks);
  }
  async function refreshTasks() {
    const ticket = ++tasksRequest;
    let result;
    try {
      result = await ctx.api("tasks", { limit: 1 });
    } catch (err) {
      if (ctx.live() && ticket === tasksRequest) {
        taskError = true;
        drawRows();
      }
      throw err;
    }
    if (!ctx.live() || ticket !== tasksRequest) return;
    groups = result.groups;
    tasksReady = true;
    taskError = false;
    drawRows();
    await refreshHistory();
  }
  list.onclick = (event) => {
    const button = event.target.closest("[data-subscribe], [data-download], [data-tasks]");
    if (!button) return;
    const row = rows.get(button.closest("[data-scope]").dataset.scope);
    if (!row) return;
    if (button.hasAttribute("data-subscribe")) subscription.open(row, button);
    else if (button.hasAttribute("data-download")) download(row, {}, button);
    else openHistory(row.key);
  };
  drawRows();
  ctx.run(() => mountCatalogSource(ctx, $(".catalog-source"), updateSubscriptions));
  if (preset && rows.has(keyOf(preset))) {
    const key = keyOf(preset);
    download(rows.get(key), preset, $("[data-download]", elements.get(key)));
  }
  const settings = $("#transfer-settings");
  let refreshSettings;
  let settingsRequest;
  async function updateSettings() {
    if (!settings.open || !ctx.live()) return;
    if (settingsRequest) return settingsRequest;
    settingsRequest = (async () => {
      if (refreshSettings) await refreshSettings();
      else {
        const { mountTransferSettings } = await import("../components/transfer-settings.js");
        if (ctx.live() && settings.open)
          refreshSettings = await mountTransferSettings(ctx, $("#transfer-settings-content", settings));
      }
    })();
    try { await settingsRequest; } finally { settingsRequest = null; }
  }
  settings.ontoggle = () => {
    ctx.state.transferSettingsOpen = settings.open;
    if (settings.open) ctx.run(updateSettings);
  };
  if (settingsOpen) ctx.run(updateSettings);
  ctx.run(refreshTasks);
  ctx.poll = () => Promise.all([refreshTasks(), updateSettings()]);
}
