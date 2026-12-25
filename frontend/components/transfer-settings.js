import { renderMarkup } from "../vue-workbench.js";
import { $, bytes, esc, label, num, rate, reasonText, scopeLabel, table } from "../ui.js";

const BYTES_PER_MB = 1_000_000;
const provisionStates = {
  no_data: "暂无可共享数据",
  waiting_peers: "等待节点",
  ready: "节点已连接，等待请求",
  sharing: "正在上传",
  preparing: "正在准备本地数据",
  checking: "正在校验分片",
  missing_files: "暂无可共享数据",
  invalid_data: "本地文件异常",
  pending_metadata: "缺少种子元数据",
};
const issueLabels = {
  missing_torrent_metadata: "缺少种子元数据",
  invalid_torrent_metadata: "种子元数据校验未通过",
  file_changed_during_check: "文件在校验期间发生变化",
  catalog_invalid: "本地清单校验未通过",
  data_invalid: "分片或文件校验未通过",
  active_download: "同一数据包正在下载",
};

function issueLabel(issue) {
  if (issue.reason === "published_but_local_missing") {
    return issue.entry?.magnet ? label("missing") : "暂无本地文件";
  }
  return issueLabels[issue.reason] || reasonText(issue.reason)[0];
}

const mb = (value) => (Number(value) || 0) / BYTES_PER_MB;

function formatMbRate(value) {
  const n = mb(value);
  if (n <= 0) return "0 MB/s";
  return `${n < 0.1 ? n.toFixed(3) : n.toFixed(2)} MB/s`;
}

function peerDataLabel(row, scopes) {
  const scopeInfo = row.scope ? scopes.get(row.scope) || { scope: row.scope } : null;
  const scopeText = scopeInfo ? scopeLabel(scopeInfo) : "";
  const fileText = row.name || (row.identity ? row.identity.slice(0, 12) : "本地数据包");
  return scopeText ? `${scopeText} · ${fileText}` : fileText;
}

export async function mountTransferSettings(ctx, view) {
  const initial = await ctx.api("runtime");
  if (!ctx.live()) return;
  const scopes = new Map(
    (ctx.summary?.datasets || []).map((row) => [[row.dataset, row.frequency].filter(Boolean).join("/"), row]),
  );
  renderMarkup(view, `
    <div class="ops-workspace ops-provision">
      <section class="panel" id="provider-status" aria-label="共享设置">
        <div class="panel-header">
          <div class="ops-provider-state"><h2><i class="dot" aria-hidden="true"></i><span id="provider-state"></span></h2><p id="provider-message" class="muted"></p></div>
          <button class="button" type="button" id="provider-toggle" aria-describedby="provider-sharing-note"></button>
        </div>
        <div class="metric-grid" id="provider-metrics">
          <article class="metric-card"><span>下载速度</span><strong id="metric-download-rate">0 MB/s</strong></article>
          <article class="metric-card"><span>上传速度</span><strong id="metric-upload-rate">0 MB/s</strong></article>
          <article class="metric-card"><span>可共享数据包</span><strong id="metric-eligible">0</strong></article>
        </div>
        <div class="panel-body ops-provider-limit">
          <form id="provider-limit" class="form-row">
            <label>总下载上限（MB/s）<input name="download_limit" type="number" min="0" max="2147.483647" step="0.000001" required aria-describedby="provider-limit-note"></label>
            <label>纯做种总上传上限（MB/s）<input name="limit" type="number" min="0" max="2147.483647" step="0.000001" required aria-describedby="provider-limit-note"></label>
            <button class="button button-primary">保存限速</button>
          </form>
          <small id="provider-limit-note" class="muted">0 表示不限速</small>
          <small>当前总上传上限 <strong id="effective-upload-limit"></strong></small>
          <small id="provider-sharing-note" class="muted">提示：下载基于BT协议，限制上传速度会影响当前和后续的下载速度，建议保持上传，下载后继续做种。</small>
        </div>
      </section>
      <section class="panel ops-ip-rules">
        <div class="panel-header"><h2>IP 上传优先</h2></div>
        <div class="panel-body">
          <form id="provider-priority" class="form-row">
            <label>节点 IP<input name="ip" required autocomplete="off" placeholder="IPv4 或 IPv6"></label>
            <button class="button button-primary">添加优先 IP</button>
          </form>
        </div>
        <div id="provider-rules"></div>
        <p class="panel-note" id="priority-note">规则变更在节点重连后生效。</p>
      </section>
    </div>
    <section class="panel" id="provider-peers-panel" aria-label="下载节点看板">
      <div class="panel-header">
        <div>
          <h2>下载节点看板</h2>
          <p class="muted" id="provider-peers-summary">按需查看当前正在从本机下载数据的机器、速度与数据包（未展开时不请求后台）。</p>
        </div>
        <div class="action-row">
          <button class="button button-small" type="button" id="provider-peers-refresh" hidden>刷新节点</button>
          <button class="button button-small" type="button" id="provider-peers-toggle" aria-expanded="false">查看下载节点</button>
        </div>
      </div>
      <div id="provider-peers-body" hidden></div>
    </section>
    <section class="panel" id="provider-issues" hidden>
      <div class="panel-header"><h2>共享检查</h2><span id="provider-issue-count" class="panel-meta"></span></div>
      <div id="provider-issue-list"></div>
    </section>`);

  const toggle = $("#provider-toggle", view);
  const limitForm = $("#provider-limit", view);
  const limitInput = limitForm.elements.limit;
  const downloadInput = limitForm.elements.download_limit;
  const priorityForm = $("#provider-priority", view);
  const rules = $("#provider-rules", view);
  const issuePanel = $("#provider-issues", view);
  const issueList = $("#provider-issue-list", issuePanel);
  const downloadRateEl = $("#metric-download-rate", view);
  const uploadRateEl = $("#metric-upload-rate", view);
  const eligibleEl = $("#metric-eligible", view);
  const peersToggle = $("#provider-peers-toggle", view);
  const peersRefresh = $("#provider-peers-refresh", view);
  const peersSummary = $("#provider-peers-summary", view);
  const peersBody = $("#provider-peers-body", view);
  let enabled = false;
  let toggling = false;
  let editingLimit = false;
  let peersOpen = false;
  let loadingPeers = false;
  let lastRules;
  let lastIssues;
  let lastPeers;

  function setText(element, value) {
    if (element.textContent !== value) element.textContent = value;
  }

  function paint(current) {
    if (!ctx.live()) return;
    const { provision, settings } = current;
    enabled = current.provider;
    const paused = !enabled && settings.auto_seed === false;
    setText($("#provider-state", view), enabled
      ? "后台共享已开启"
      : paused
        ? "后台共享已暂停"
        : "后台共享未开启");
    const message = $("#provider-message", view);
    const messageText = paused
      ? current.upload_rate > 0 ? "下载任务仍可分享已下载的分片。" : ""
      : provisionStates[provision.status] || provision.message || "";
    setText(message, messageText);
    message.hidden = !messageText;
    const indicator = $("#provider-status .dot", view);
    const nextDot = `dot ${enabled ? "good" : "neutral"}`;
    if (indicator.className !== nextDot) indicator.className = nextDot;

    setText(downloadRateEl, formatMbRate(current.download_rate));
    setText(uploadRateEl, formatMbRate(current.upload_rate));
    setText(eligibleEl, num(provision.eligible));

    setText(toggle, enabled ? "暂停共享" : "开启共享");
    toggle.classList.toggle("button-primary", !enabled);
    toggle.disabled = toggling;
    if (!editingLimit) {
      limitInput.value = mb(settings.upload_limit);
      downloadInput.value = mb(settings.download_limit);
    }
    const downloading = current.upload_limit_mode === "downloading";
    const uploadLimit = current.effective_upload_limit;
    setText($("#effective-upload-limit", view), downloading
      ? "不限速（下载中）"
      : uploadLimit === 0 ? "不限速" : `${mb(uploadLimit)} MB/s`);

    const rulesContent = table(
      [
        { title: "IP 地址", render: (r) => `<code>${esc(r.ip)}</code>` },
        { title: "优先级", render: (r) => !r.enabled ? "已停用" : r.level === "high" ? "高" : "普通" },
        {
          title: "操作",
          render: (r) =>
            `<button class="text-link" type="button" data-remove-ip="${esc(r.ip)}" aria-label="删除 ${esc(r.ip)}">删除</button>`,
        },
      ],
      settings.priority_rules,
      "暂无优先 IP",
    );
    if (rulesContent !== lastRules) {
      renderMarkup(rules, rulesContent);
      lastRules = rulesContent;
    }
    const priorityNote = downloading
      ? "下载期间，IP 优先效果可能不明显。"
      : uploadLimit === 0 ? "设置上传总限速后，优先级参与带宽分配。" : "";
    setText($("#priority-note", view), priorityNote + "规则变更在节点重连后生效。");

    const issues = [
      ...(Array.isArray(provision?.issues) ? provision.issues : []),
      ...(Array.isArray(current.provider_issues) ? current.provider_issues : []),
    ];
    const uniqueIssues = [...new Map(issues.map((issue) => [
      `${issue.entry?.info_hash || issue.file || ""}/${issue.reason}`,
      issue,
    ])).values()];
    issuePanel.hidden = uniqueIssues.length === 0;
    setText($("#provider-issue-count", issuePanel), uniqueIssues.length > 50
      ? `共 ${num(uniqueIssues.length)} 项，显示前 50 项`
      : "");
    const issuesContent = uniqueIssues.length
      ? table(
          [
            { title: "文件", render: (r) => esc(r.entry?.file || r.file || "本地数据包") },
            { title: "状态", render: (r) => esc(issueLabel(r)) },
          ],
          uniqueIssues.slice(0, 50),
        )
      : "";
    if (issuesContent !== lastIssues) {
      renderMarkup(issueList, issuesContent);
      lastIssues = issuesContent;
    }
  }

  function paintPeers(data) {
    if (!ctx.live() || !peersOpen) return;
    const rows = Array.isArray(data?.peers) ? data.peers : [];
    const summaryText = rows.length
      ? `当前 ${num(data.machine_count)} 台机器 · ${num(data.connection_count)} 条连接 · 合计上传 ${rate(data.total_upload_rate)}`
      : "当前暂无正在下载本机数据的节点。";
    setText(peersSummary, summaryText);
    const markup = table(
      [
        { title: "下载机器", render: (r) => `<code>${esc(r.endpoint || r.ip)}</code>` },
        { title: "下载数据", render: (r) => esc(peerDataLabel(r, scopes)) },
        { title: "上传速度", n: true, render: (r) => esc(rate(r.upload_rate)) },
        { title: "已上传", n: true, render: (r) => esc(bytes(r.uploaded)) },
        { title: "对方进度", n: true, render: (r) => `${Math.floor(Math.min(1, Math.max(0, Number(r.progress) || 0)) * 100)}%` },
      ],
      rows,
      "当前没有活跃的下载节点。",
    );
    if (markup !== lastPeers) {
      renderMarkup(peersBody, markup);
      lastPeers = markup;
    }
  }

  async function refreshPeers() {
    if (!peersOpen || loadingPeers) return;
    loadingPeers = true;
    peersRefresh.disabled = true;
    try {
      const data = await ctx.api("upload_peers");
      paintPeers(data);
    } finally {
      loadingPeers = false;
      peersRefresh.disabled = false;
    }
  }

  async function refresh() {
    const tasks = [ctx.api("runtime").then((current) => paint(current))];
    if (peersOpen) tasks.push(refreshPeers());
    await Promise.all(tasks);
  }

  peersToggle.onclick = () => {
    peersOpen = !peersOpen;
    peersToggle.setAttribute("aria-expanded", String(peersOpen));
    setText(peersToggle, peersOpen ? "收起下载节点" : "查看下载节点");
    peersRefresh.hidden = !peersOpen;
    peersBody.hidden = !peersOpen;
    if (peersOpen) {
      lastPeers = undefined;
      renderMarkup(peersBody, '<div class="empty-state"><strong>正在读取活跃节点…</strong></div>');
      ctx.run(refreshPeers);
    } else {
      setText(peersSummary, "按需查看当前正在从本机下载数据的机器、速度与数据包（未展开时不请求后台）。");
    }
  };
  peersRefresh.onclick = () => ctx.run(refreshPeers);

  toggle.onclick = () => ctx.run(async () => {
    const action = enabled ? "provider_stop" : "provider_start";
    toggling = toggle.disabled = true;
    try {
      await ctx.act(action, enabled ? {} : { auto: true });
    } finally {
      toggling = toggle.disabled = false;
    }
    await refresh();
  });
  limitForm.oninput = () => { editingLimit = true; };
  limitForm.onsubmit = (event) => {
    event.preventDefault();
    ctx.run(async () => {
      await ctx.act("settings", {
        upload_limit: Math.round(limitInput.valueAsNumber * BYTES_PER_MB),
        download_limit: Math.round(downloadInput.valueAsNumber * BYTES_PER_MB),
      });
      editingLimit = false;
      await refresh();
      ctx.toast("传输限速已保存。");
    });
  };
  priorityForm.onsubmit = (event) => {
    event.preventDefault();
    ctx.run(async () => {
      await ctx.act("priority_set", { ip: priorityForm.elements.ip.value.trim() });
      priorityForm.reset();
      await refresh();
    });
  };
  rules.onclick = (event) => {
    const button = event.target.closest("[data-remove-ip]");
    if (!button) return;
    ctx.run(async () => {
      await ctx.act("priority_remove", { ip: button.dataset.removeIp });
      await refresh();
    });
  };

  paint(initial);
  return refresh;
}
