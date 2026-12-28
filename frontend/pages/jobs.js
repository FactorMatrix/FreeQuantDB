import { renderMarkup } from "../vue-workbench.js";
import { openPackage } from "../components/packages.js";
import { mountSubscriptionDialog } from "../components/subscriptions.js";
import {
  $,
  $$,
  bindPager,
  bytes,
  empty,
  esc,
  jsonDetails,
  label,
  num,
  options,
  packageKind,
  packagePeriod,
  pager,
  pill,
  rate,
  reasonText,
  scopeLabel,
  shortTime,
  table,
} from "../ui.js";

const filters = [
  ["all", "全部"],
  ["active", "未完成"],
  ["complete", "已完成"],
  ["failed", "失败"],
  ["cancelled", "已取消"],
];
const finishedStates = new Set(["complete", "failed", "cancelled"]);
const queueLimit = 20;
const scopeKey = (row) => [row.dataset, row.frequency].filter(Boolean).join("/");
const taskLabel = (state) => ({ waiting_metadata_peers: "等待种子节点", waiting_peers: "等待数据节点" })[state] || label(state);

function taskActions(task) {
  const operations = [];
  if (finishedStates.has(task.status)) {
    if (task.status !== "complete") operations.push(["retry", "重试"]);
    operations.push(["remove-history", "删除记录"]);
  } else {
    operations.push(task.status === "paused" ? ["resume", "继续"] : ["pause", "暂停"], ["cancel", "取消"]);
  }
  return operations.map(([operation, title]) =>
    `<button type="button" class="button button-small" data-task="${esc(task.id)}" data-operation="${operation}">${title}</button>`,
  ).join("");
}

function fillTask(row, task, scope, pending) {
  const period = packagePeriod(task);
  const title = `${period ? period + " · " : ""}${packageKind(task)}`;
  const metadata = [
    scopeLabel(scope || task),
    task.version > 1 ? `版本 ${task.version}` : "",
    task.origin === "subscription" ? "订阅下载" : "",
  ].filter(Boolean).join(" · ");
  const progress = task.status === "complete" ? 1 : Math.min(1, Math.max(0, Number(task.progress) || 0));
  const reason = task.reason ? reasonText(task.reason) : null;
  const speed = task.metrics?.download_rate;
  const liveRate = speed > 0 || (speed === 0 && task.status === "downloading");
  const cells = [
    `<svg class="ui-icon" aria-hidden="true"><use href="/static/icons.svg#package"/></svg><div>
      ${task.catalog_path ? `<button type="button" class="text-link" data-package="${esc(task.catalog_path)}">${esc(title)}</button>` : `<strong>${esc(title)}</strong>`}
      <small>${esc(metadata)}</small>
    </div>`,
    `${pill(task.status, taskLabel(task.status))}${reason ? `<small title="${esc(reason[1])}">${esc(reason[0])}</small>` : ""}`,
    `<div class="progress-cell"><progress max="1" value="${progress}" aria-label="下载进度"></progress><span>${Math.floor(progress * 100)}%</span></div>`,
    `<span>${task.size == null ? "—" : bytes(task.size)}</span><small>${liveRate ? rate(speed) : "—"}</small>`,
    taskActions(task),
  ];
  row.dataset.taskStatus = task.status;
  [...row.children].forEach((element, index) => {
    if (element.dataset.content !== cells[index]) {
      renderMarkup(element, cells[index]);
      element.dataset.content = cells[index];
    }
  });
  $$("[data-operation]", row).forEach((button) => { button.disabled = pending; });
}

function newTaskRow(identity) {
  const row = document.createElement("li");
  row.className = "download-task-row";
  row.dataset.taskId = identity;
  renderMarkup(row, `<div class="download-task-name"></div>
    <div class="download-task-state"></div><div class="download-task-progress"></div>
    <div class="download-task-size"></div><div class="download-task-actions"></div>`);
  return row;
}

async function downloadQueue(ctx, panel) {
  const scopes = new Map(ctx.summary.datasets.map((row) => [scopeKey(row), row]));
  const requested = { dataset: ctx.routeParams.get("dataset"), frequency: ctx.routeParams.get("frequency") };
  let scope = requested.dataset ? scopeKey(requested) : "";
  if (scope && !scopes.has(scope)) scopes.set(scope, requested);
  const requestedStatus = ctx.routeParams.get("status");
  let filter = filters.some(([key]) => key === requestedStatus) ? requestedStatus : "all";
  let offset = 0;
  let request = 0;
  let loading = 0;
  const elements = new Map();
  const pending = new Set();
  renderMarkup(panel, `
    <section id="download-queue" class="panel" aria-labelledby="download-list-title">
      <div class="panel-header"><h2 id="download-list-title">下载任务</h2><div class="action-row">
        <button type="button" class="button button-small" id="clear-download-history">清空已结束记录</button>
        <a class="text-link" href="#/datasets">发起下载</a>
      </div></div>
      <div class="download-queue-tools">
        <div class="download-queue-filters" role="group" aria-label="下载状态">
          ${filters.map(([key, title]) => `<button type="button" class="button button-small" data-download-filter="${key}" aria-pressed="${key === filter}">${title}</button>`).join("")}
        </div>
        <label for="download-queue-scope" class="download-queue-scope">数据范围<select id="download-queue-scope">${options(
          [...scopes].map(([key, row]) => [key, scopeLabel(row)]), scope, "全部数据集",
        )}</select></label>
      </div>
      <div id="download-queue-content">
        <div class="download-queue-columns" aria-hidden="true" hidden><span>数据包</span><span>状态</span><span>进度</span><span>大小 / 速度</span><span>操作</span></div>
        <ul id="download-task-list" class="download-task-list" aria-label="下载任务"></ul>
        <div id="download-queue-empty">${empty("正在读取下载任务…")}</div>
        <div id="download-queue-pages"></div>
      </div>
    </section>`);
  const content = $("#download-queue-content", panel);
  const list = $("#download-task-list", panel);
  const pages = $("#download-queue-pages", panel);
  const toolbar = $(".download-queue-filters", panel);
  const source = $("#download-queue-scope", panel);
  const headings = $(".download-queue-columns", panel);
  const blank = $("#download-queue-empty", panel);
  const clearHistory = $("#clear-download-history", panel);

  async function paint() {
    const generation = ++request;
    const selected = scopes.get(scope);
    const status = filter === "active" ? { status_group: "active" }
      : filter === "all" ? {} : { status: filter };
    const data = await ctx.api("tasks", {
      dataset: selected?.dataset,
      frequency: selected?.frequency,
      ...status,
      offset,
      limit: queueLimit,
    });
    if (!ctx.live() || generation !== request) return;
    if (offset && offset >= data.total) {
      offset = Math.max(0, Math.ceil(data.total / data.limit) - 1) * data.limit;
      return paint();
    }
    const visible = new Set(data.items.map(({ id }) => id));
    for (const [identity, row] of elements) {
      if (!visible.has(identity)) {
        row.remove();
        elements.delete(identity);
      }
    }
    let next = list.firstElementChild;
    for (const task of data.items) {
      const row = elements.get(task.id) || newTaskRow(task.id);
      elements.set(task.id, row);
      if (row === next) next = next.nextElementSibling;
      else list.insertBefore(row, next);
      fillTask(row, task, scopes.get(scopeKey(task)), pending.has(task.id));
    }
    const hasRows = data.items.length > 0;
    headings.hidden = !hasRows;
    blank.hidden = hasRows;
    if (!hasRows) renderMarkup(blank, empty(filter === "all" && !scope ? "暂无下载任务" : "没有符合条件的下载任务"));
    const pagination = data.total > data.limit ? pager(data, "download-queue") : "";
    if (pages.dataset.snapshot !== pagination) {
      renderMarkup(pages, pagination);
      pages.dataset.snapshot = pagination;
      bindPager("download-queue", data, (value) => {
        offset = value;
        refreshSection();
      });
    }
  }

  function refreshSection() {
    ++loading;
    content.inert = true;
    return ctx.run(async () => {
      try {
        await paint();
      } finally {
        if (--loading === 0) content.inert = false;
      }
    });
  }
  toolbar.onclick = (event) => {
    const button = event.target.closest("[data-download-filter]");
    if (!button || button.dataset.downloadFilter === filter) return;
    filter = button.dataset.downloadFilter;
    offset = 0;
    $$("[data-download-filter]", toolbar).forEach((item) => item.setAttribute("aria-pressed", String(item === button)));
    refreshSection();
  };
  source.onchange = () => {
    scope = source.value;
    offset = 0;
    refreshSection();
  };
  clearHistory.onclick = () => {
    if (!window.confirm("清空所有已结束的下载记录？")) return;
    clearHistory.disabled = true;
    ctx.run(async () => {
      try {
        const result = await ctx.act("task_history_clear", {});
        if (ctx.live()) {
          await Promise.all([paint(), ctx.reloadSummary()]);
          ctx.toast(result.removed ? `已清除 ${result.removed} 条下载记录` : "没有可清除的下载记录");
        }
      } finally {
        clearHistory.disabled = false;
      }
    });
  };
  list.onclick = (event) => {
    const target = event.target.closest("[data-task], [data-package]");
    if (!target) return;
    if (target.dataset.package) return openPackage(ctx, target.dataset.package);
    const { task: identity, operation } = target.dataset;
    const removeHistory = operation === "remove-history";
    if (pending.has(identity) || (removeHistory && !window.confirm("删除这条下载记录？"))) return;
    const hadFocus = document.activeElement === target;
    pending.add(identity);
    ++request;
    $$("[data-operation]", elements.get(identity)).forEach((button) => { button.disabled = true; });
    ctx.run(async () => {
      try {
        if (removeHistory) await ctx.act("task_history_remove", { id: identity });
        else await ctx.act("task", { id: identity, operation });
        if (ctx.live()) {
          if (removeHistory) await Promise.all([paint(), ctx.reloadSummary()]);
          else await paint();
        }
      } finally {
        pending.delete(identity);
        const row = elements.get(identity);
        if (row) {
          const buttons = $$("[data-operation]", row);
          buttons.forEach((button) => { button.disabled = false; });
          if (hadFocus && document.activeElement === document.body) buttons[0]?.focus({ preventScroll: true });
        } else if (removeHistory && hadFocus && ctx.live() && document.activeElement === document.body) {
          clearHistory.focus({ preventScroll: true });
        }
      }
    });
  };
  await paint();
  ctx.poll = paint;
}

async function sharingSettings(ctx, panel) {
  const { mountTransferSettings } = await import("../components/transfer-settings.js");
  if (ctx.live()) ctx.poll = await mountTransferSettings(ctx, panel);
}

async function backgroundJobs(ctx, panel) {
  renderMarkup(panel, '<section class="panel"><div class="panel-header"><h2>后台作业</h2></div><div id="jobs-list"></div></section>');
  const listEl = $("#jobs-list", panel);
  let snapshot;

  function renderJobDetail(row, field, title) {
    if (row[`${field}_omitted`]) {
      const size = row[`${field}_bytes`];
      return `<details class="advanced" data-job-detail="${esc(row.id)}" data-job-field="${field}"><summary>${esc(title)}${size ? `（${esc(bytes(size))}）` : ""}</summary><pre>展开后按需加载…</pre></details>`;
    }
    if (field === "result") return row.result ? jsonDetails(row.result, title) : "";
    return jsonDetails(row.args, title);
  }

  listEl.addEventListener("toggle", (event) => {
    const details = event.target;
    if (!(details instanceof HTMLDetailsElement) || !details.open) return;
    const id = details.dataset.jobDetail;
    const field = details.dataset.jobField;
    if (!id || !field || details.dataset.loaded) return;
    details.dataset.loaded = "loading";
    const pre = $("pre", details);
    pre.textContent = "正在加载详情…";
    ctx.act("job_status", { id }).then((full) => {
      if (!ctx.live()) return;
      details.dataset.loaded = "done";
      pre.textContent = JSON.stringify(full?.[field] ?? null, null, 2);
    }).catch((err) => {
      if (!ctx.live()) return;
      delete details.dataset.loaded;
      pre.textContent = `加载失败：${err.message || err}`;
    });
  }, true);

  async function paint() {
    const limit = 10;
    const requestedOffset = Math.max(0, ctx.state.jobOffset || 0);
    const data = await ctx.act("jobs", { offset: requestedOffset, limit });
    if (!ctx.live()) return;
    const total = Number.isFinite(data.total) ? data.total : data.jobs.length;
    const offset = Number.isFinite(data.offset)
      ? data.offset
      : Math.min(requestedOffset, Math.max(0, Math.ceil(total / limit) - 1) * limit);
    ctx.state.jobOffset = offset;
    const page = { total, offset, limit };
    const rows = Number.isFinite(data.total) ? data.jobs : data.jobs.slice(offset, offset + limit);
    const next = JSON.stringify([page, rows]);
    if (snapshot === next) return;
    snapshot = next;
    renderMarkup(listEl, table(
        [
          {
            title: "类型",
            render: (r) => esc({
              check: "质量校验",
              publish: "本地发布",
              scan: "扫描登记",
              source_fetch: "上游获取",
              catalog_refresh: "手动目录同步",
              subscription_check: "定时目录同步",
              transfer_prepare: "准备本地分片",
              download_validate: "验证下载文件",
            }[r.kind] || r.kind),
          },
          { title: "状态", render: (r) => pill(r.status) },
          {
            title: "进度与说明",
            render: (r) => r.status === "complete" ? "完成"
              : r.status === "paused" ? (r.kind === "subscription_check" ? "定时同步已中断" : "等待手动重新提交")
              : esc(r.detail || "等待执行"),
          },
          { title: "最近更新", render: (r) => shortTime(r.updated_at) },
          {
            title: "结果 / 原因",
            render: (r) =>
              `${r.error ? `<span class="bad-text">${esc(r.error)}</span>` : ""}${renderJobDetail(r, "result", "查看结果")}${["queued", "running"].includes(r.status) ? `<button type="button" class="text-link" data-cancel-job="${esc(r.id)}">请求取消</button>` : ""}${renderJobDetail(r, "args", "范围与参数")}`,
          },
        ],
        rows,
        "暂无后台作业。",
      ) + pager(page, "jobs"));
    bindPager("jobs", page, (value) => {
      ctx.state.jobOffset = value;
      ctx.run(paint);
    });
    $$("[data-cancel-job]", panel).forEach((button) => {
      button.onclick = () => ctx.run(async () => {
        button.disabled = true;
        try {
          await ctx.act("job_cancel", { id: button.dataset.cancelJob });
          await paint();
        } finally {
          button.disabled = false;
        }
      });
    });
  }
  await paint();
  ctx.poll = paint;
}

async function subscriptionsTab(ctx, panel) {
  renderMarkup(panel, `
    <section class="panel" aria-labelledby="subscriptions-title">
      <div class="panel-header">
        <h2 id="subscriptions-title">已订阅</h2>
        <div class="action-row">
          <button type="button" class="button button-small" id="subscriptions-refresh">刷新</button>
          <a class="text-link" href="#/datasets">添加订阅</a>
        </div>
      </div>
      <div class="panel-body action-row" id="subscriptions-batch" hidden>
        <span class="muted" id="subscriptions-selected-count"></span>
        <button type="button" class="button button-small" id="sub-batch-enable">批量启用</button>
        <button type="button" class="button button-small" id="sub-batch-disable">批量停用</button>
        <button type="button" class="button button-small" id="sub-batch-delete">批量删除</button>
        <button type="button" class="text-link" id="sub-batch-clear">取消选择</button>
      </div>
      <div id="subscriptions-list"></div>
    </section>
    <dialog class="drawer" id="jobs-subscription-dialog" aria-labelledby="subscription-title"></dialog>`);
  const listEl = $("#subscriptions-list", panel);
  const refreshBtn = $("#subscriptions-refresh", panel);
  const batchBar = $("#subscriptions-batch", panel);
  const selectedCount = $("#subscriptions-selected-count", panel);
  const dialogEl = $("#jobs-subscription-dialog", panel);
  const scopes = new Map(
    (ctx.summary?.datasets || []).map((row) => [scopeKey(row), row]),
  );
  let subscriptions = [];
  const selected = new Set();
  let snapshot;

  const dialog = mountSubscriptionDialog(ctx, dialogEl, () => {
    snapshot = undefined;
    return paint();
  });

  function scheduleText(body) {
    if (body?.at) return `每天 ${body.at}${body.timezone ? ` (${body.timezone})` : ""}`;
    const seconds = Number(body?.interval) || 10800;
    const hours = seconds / 3600;
    return `每 ${Number.isInteger(hours) ? hours : hours.toFixed(1)} 小时`;
  }

  function statusPill(body) {
    if (body?.enabled === false) return pill("paused", "已停用");
    if (body?.running_job) return pill("running", "检查中");
    return pill("complete", "已启用");
  }

  function resultText(row) {
    const body = row.body || {};
    const parts = [];
    if (row.next_run > 0 && body.enabled !== false) parts.push(`下次 ${shortTime(row.next_run * 1000)}`);
    if (body.last_error) parts.push(body.last_error);
    else if (body.last_result) {
      const { added, updated, task_ids } = body.last_result;
      if (Number.isInteger(added) && Number.isInteger(updated)) {
        parts.push(added + updated ? `${num(added + updated)} 项更新` : "无更新");
      }
      if (task_ids?.length) parts.push(`${num(task_ids.length)} 个任务`);
    } else if (body.last_check) {
      parts.push(`上次 ${shortTime(body.last_check)}`);
    }
    return parts.join(" · ") || "等待首次检查";
  }

  function syncBatchBar() {
    const valid = new Set(subscriptions.map((r) => r.id));
    for (const id of [...selected]) if (!valid.has(id)) selected.delete(id);
    batchBar.hidden = selected.size === 0;
    selectedCount.textContent = `已选 ${num(selected.size)} 项`;
    const allBox = $("#sub-select-all", listEl);
    if (allBox) {
      allBox.checked = subscriptions.length > 0 && selected.size === subscriptions.length;
      allBox.indeterminate = selected.size > 0 && selected.size < subscriptions.length;
    }
  }

  async function paint() {
    const data = await ctx.api("settings");
    if (!ctx.live()) return;
    subscriptions = Array.isArray(data.subscriptions) ? data.subscriptions : [];
    const currentSource = data.settings?.sources?.[0] ?? data.default_catalog_source;
    dialog.update(subscriptions, currentSource);
    const next = JSON.stringify([subscriptions, [...selected].sort()]);
    if (snapshot === next) return;
    snapshot = next;
    renderMarkup(listEl, `<div class="table-scroll"><table>
      <thead><tr>
        <th scope="col"><input type="checkbox" id="sub-select-all" aria-label="全选订阅"></th>
        <th scope="col">订阅范围</th>
        <th scope="col">状态</th>
        <th scope="col">检查计划</th>
        <th scope="col">最近情况</th>
        <th scope="col">操作</th>
      </tr></thead>
      <tbody>${subscriptions.length ? subscriptions.map((r) => {
        const body = r.body || {};
        const key = body.scope || [body.dataset, body.frequency].filter(Boolean).join("/") || r.id;
        const scopeText = r.id === "catalog" || !body.dataset
          ? "仅同步目录"
          : scopeLabel(scopes.get(key) || { ...body, scope: key });
        const disabled = body.enabled === false;
        return `<tr>
          <td><input type="checkbox" data-sub-select="${esc(r.id)}" ${selected.has(r.id) ? "checked" : ""} aria-label="选择 ${esc(scopeText)}"></td>
          <td>${esc(scopeText)}</td>
          <td>${statusPill(body)}</td>
          <td>${esc(scheduleText(body))}</td>
          <td>${esc(resultText(r))}</td>
          <td><div class="action-row">
            <button type="button" class="button button-small" data-sub-edit="${esc(r.id)}">编辑</button>
            <button type="button" class="button button-small" data-sub-toggle="${esc(r.id)}">${disabled ? "启用" : "停用"}</button>
            <button type="button" class="button button-small" data-sub-delete="${esc(r.id)}">删除</button>
          </div></td>
        </tr>`;
      }).join("") : '<tr><td colspan="6" class="empty-cell">暂无已订阅项目。可在「数据集」页面订阅数据。</td></tr>'}</tbody>
    </table></div>`);
    syncBatchBar();
  }

  async function runBatch(action) {
    const targets = subscriptions.filter((r) => selected.has(r.id));
    if (!targets.length) return;
    if (action === "delete" && !window.confirm(`确定删除选中的 ${targets.length} 条订阅？`)) return;
    batchBar.inert = true;
    try {
      for (const row of targets) {
        if (action === "delete") await ctx.act("unsubscribe", { id: row.id });
        else await ctx.act("subscribe", { ...row.body, enabled: action === "enable" });
      }
      if (action === "delete") selected.clear();
      snapshot = undefined;
      await paint();
      ctx.toast(action === "delete" ? `已删除 ${targets.length} 条订阅`
        : action === "enable" ? `已启用 ${targets.length} 条订阅` : `已停用 ${targets.length} 条订阅`);
    } finally {
      batchBar.inert = false;
    }
  }

  listEl.onchange = (event) => {
    const target = event.target;
    if (target.id === "sub-select-all") {
      selected.clear();
      if (target.checked) subscriptions.forEach((r) => selected.add(r.id));
      $$("[data-sub-select]", listEl).forEach((box) => { box.checked = target.checked; });
      syncBatchBar();
      return;
    }
    const id = target.dataset?.subSelect;
    if (!id) return;
    if (target.checked) selected.add(id);
    else selected.delete(id);
    syncBatchBar();
  };

  $("#sub-batch-enable", panel).onclick = () => ctx.run(() => runBatch("enable"));
  $("#sub-batch-disable", panel).onclick = () => ctx.run(() => runBatch("disable"));
  $("#sub-batch-delete", panel).onclick = () => ctx.run(() => runBatch("delete"));
  $("#sub-batch-clear", panel).onclick = () => {
    selected.clear();
    $$("[data-sub-select]", listEl).forEach((box) => { box.checked = false; });
    syncBatchBar();
  };

  listEl.onclick = (event) => {
    const btn = event.target.closest("[data-sub-edit], [data-sub-toggle], [data-sub-delete]");
    if (!btn) return;
    const id = btn.dataset.subEdit || btn.dataset.subToggle || btn.dataset.subDelete;
    const row = subscriptions.find((item) => item.id === id);
    if (!row) return;
    if (btn.dataset.subEdit) {
      const body = row.body || {};
      const key = body.scope || [body.dataset, body.frequency].filter(Boolean).join("/") || row.id;
      const selectedScope = row.id === "catalog" || !body.dataset
        ? null
        : (scopes.get(key) || { dataset: body.dataset, frequency: body.frequency || "", scope: key });
      dialog.open(selectedScope, btn);
      return;
    }
    if (btn.dataset.subDelete) {
      if (!window.confirm("确定删除这条订阅？")) return;
      btn.disabled = true;
      ctx.run(async () => {
        try {
          await ctx.act("unsubscribe", { id });
          selected.delete(id);
          snapshot = undefined;
          await paint();
          ctx.toast("订阅已删除");
        } finally {
          btn.disabled = false;
        }
      });
      return;
    }
    btn.disabled = true;
    ctx.run(async () => {
      try {
        await ctx.act("subscribe", { ...row.body, enabled: row.body?.enabled === false });
        snapshot = undefined;
        await paint();
      } finally {
        btn.disabled = false;
      }
    });
  };
  refreshBtn.onclick = () => {
    snapshot = undefined;
    ctx.run(paint);
  };

  await paint();
  ctx.poll = null;
}

export async function jobs(ctx) {
  const tabs = [
    { id: null, href: "#/jobs", label: "下载任务", render: downloadQueue },
    { id: "subscriptions", href: "#/jobs?tab=subscriptions", label: "已订阅", render: subscriptionsTab },
    { id: "background", href: "#/jobs?tab=background", label: "后台作业", render: backgroundJobs },
    { id: "sharing", href: "#/jobs?tab=sharing", label: "共享与限速", render: sharingSettings },
  ];
  const requested = ctx.routeParams.get("tab");
  const active = tabs.find((tab) => tab.id === requested) ?? tabs[0];
  renderMarkup($("#view"), `
    <nav class="download-manager-nav" aria-label="下载管理分类">
      ${tabs.map((tab) => `<a href="${tab.href}"${tab === active ? ' aria-current="page"' : ""}>${tab.label}</a>`).join("")}
    </nav>
    <div id="download-manager-page"></div>`);
  await active.render(ctx, $("#download-manager-page"));
}
