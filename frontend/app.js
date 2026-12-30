// FreeQuantDB routing and actions. UI shell patterns follow CNEquity's console;
// every mutation below still uses the existing FreeQuantDB Owner action API.
import {
  $,
  $$,
  esc,
  label,
  empty,
  scopeLabel,
} from "./ui.js";
import { routes } from "./routes.js";
import { mountWorkbench, renderContent, renderMarkup, shallowReactive, workbench } from "./vue-workbench.js";
import { createUpgradeDialog } from "./components/upgrade-dialog.js";

mountWorkbench($("#fqdb-workbench"));

const state = shallowReactive({
  summary: null,
  selection: { scope: "" },
  start: "",
  end: "",
  page: "overview",
  seq: 0,
  busy: 0,
});
let current = null,
  toastTimer = null,
  controller = null,
  polling = false,
  nextPoll = 0,
  summaryRequest = null,
  overviewSnapshot = null,
  overviewActivity = null,
  summaryRenderPending = false;
const overviewReads = new Map();
let gatewaySession = new URLSearchParams(location.search).get("session"),
  gatewayClosed = false,
  gatewayConnection = null,
  heartbeatRequest = null,
  gatewayFallbackAt = Infinity;
const shutdownDialog = $("#shutdown-dialog");
const confirmShutdown = $("#confirm-shutdown");
const cancelShutdown = $("#cancel-shutdown");
const shutdownError = $("#shutdown-error");
const localRestart = `fqdb gateway --background --port ${location.port || "80"}`;
const shutdownChannel = typeof BroadcastChannel === "function"
  ? new BroadcastChannel("fqdb-shutdown") : null;
let sendingShutdown = false;

$(".skip-link").onclick = (event) => {
  event.preventDefault();
  $("#title").focus();
};

function setConnection(message, online = false) {
  workbench.connection = message;
  workbench.online = online;
}

function gatewayEnded(shutdownState) {
  gatewayClosed = true;
  gatewayConnection?.close();
  controller?.abort();
  state.seq++;
  current = null;
  const message = shutdownState || "管理界面已退出";
  setConnection(message);
  $("#summary-status").hidden = true;
  $("#exit-gateway").disabled = true;
  const view = $("#view");
  view.removeAttribute("aria-busy");
  view.inert = false;
  if (shutdownState) {
    if (shutdownDialog.open) shutdownDialog.close();
    $(".heading-tools").hidden = true;
    $("#error").hidden = true;
    $("#catalog-refresh-result").hidden = true;
    workbench.title = message;
    renderMarkup(view, `<section class="panel shutdown-result"><p>下次在终端启动工作台</p><pre><code id="restart-command"></code></pre><p class="panel-note">启动后刷新此页。</p></section>`);
    $("#restart-command", view).textContent = localRestart;
  } else {
    renderMarkup(view, empty(message, "再次进入请运行 fqdb gateway。"));
  }
}

let serviceVersion = null;

function applyUpgradeHint(hint) {
  if (!hint || typeof hint !== "object") return;
  if (hint.current_version) serviceVersion = hint.current_version;
  workbench.updateAvailable = Boolean(hint.update_available);
  workbench.latestVersion = hint.latest_version || null;
  workbench.upgradeState = hint.progress?.state || hint.state || "idle";
}

const upgradeDialog = createUpgradeDialog({ onStateChange: applyUpgradeHint, request, toast });
const connectionButton = $("#connection");
if (connectionButton) connectionButton.onclick = () => upgradeDialog.open();
const upgradeTrigger = $("#upgrade-trigger");
if (upgradeTrigger) upgradeTrigger.onclick = () => upgradeDialog.open();

let reopeningGateway = null;

function attachGatewayStream(sessionId) {
  gatewayConnection?.close();
  gatewayFallbackAt = performance.now() + 10000;
  gatewayConnection = new EventSource("/api/gateway/" + sessionId);
  gatewayConnection.onopen = () => { gatewayFallbackAt = Infinity; };
  gatewayConnection.onmessage = (event) => updateGateway(JSON.parse(event.data));
  gatewayConnection.onerror = () => {
    gatewayFallbackAt = 0;
    if (!gatewayClosed) setConnection(upgradeDialog.isUpgrading() ? "正在升级并重启服务…" : "服务连接中断");
  };
}

function reopenGatewayLease() {
  if (reopeningGateway || gatewayClosed || sendingShutdown) return reopeningGateway;
  reopeningGateway = request("/api/action/gateway_open", {})
    .then((reopened) => {
      if (gatewayClosed || sendingShutdown) return;
      if (reopened?.active && reopened.session_id) {
        gatewaySession = reopened.session_id;
        attachGatewayStream(gatewaySession);
        updateGateway(reopened);
      } else if (upgradeDialog.isUpgrading()) {
        setConnection("正在升级并重启服务…", false);
      } else {
        gatewayEnded();
      }
    })
    .catch(() => {
      if (gatewayClosed || sendingShutdown) return;
      if (upgradeDialog.isUpgrading()) setConnection("正在升级并重启服务…", false);
      else gatewayEnded();
    })
    .finally(() => { reopeningGateway = null; });
  return reopeningGateway;
}

function updateGateway(session) {
  if (gatewayClosed || sendingShutdown) return;
  if (session.version) serviceVersion = session.version;
  if (session.update) applyUpgradeHint(session.update);
  if (session.active) setConnection(serviceVersion ? `v${serviceVersion} · 本地服务在线` : "本地服务在线", true);
  else if (upgradeDialog.isUpgrading()) setConnection("正在升级并重启服务…", false);
  else void reopenGatewayLease();
}

async function heartbeatGateway() {
  if (gatewayClosed) return;
  if (!heartbeatRequest) {
    heartbeatRequest = request("/api/action/gateway_heartbeat", {
      session_id: gatewaySession,
      browser: true,
    }).then(updateGateway).finally(() => { heartbeatRequest = null; });
  }
  return heartbeatRequest;
}

if (shutdownChannel) shutdownChannel.onmessage = ({ data }) => {
  if (data === "stopping" || data === "stopped") {
    gatewayEnded(data === "stopped" ? "后台服务已关闭" : "正在关闭后台服务…");
  }
};

$("#exit-gateway").onclick = async () => {
  shutdownError.hidden = true;
  confirmShutdown.disabled = true;
  confirmShutdown.hidden = false;
  $("#shutdown-container-note").hidden = true;
  $("#shutdown-restart-preview").textContent = localRestart;
  shutdownDialog.showModal();
  try {
    const status = await request("/api/health");
    if (!shutdownDialog.open) return;
    if (status.container) {
      $("#shutdown-container-note").hidden = false;
      $("#shutdown-restart-preview").textContent =
        "docker compose up -d --wait fqdb\ndocker compose exec fqdb fqdb gateway --url-only";
      confirmShutdown.hidden = true;
    } else confirmShutdown.disabled = false;
  } catch (error) {
    if (!shutdownDialog.open) return;
    shutdownError.textContent = error.message;
    shutdownError.hidden = false;
  }
};
cancelShutdown.onclick = () => shutdownDialog.close();
shutdownDialog.oncancel = (event) => {
  if (sendingShutdown) event.preventDefault();
};
$("#shutdown-form").onsubmit = async (event) => {
  event.preventDefault();
  if (sendingShutdown || confirmShutdown.disabled) return;
  sendingShutdown = confirmShutdown.disabled = cancelShutdown.disabled = true;
  shutdownError.hidden = true;
  try {
    const result = await request("/api/action/shutdown", {});
    if (result.status !== "stopping") throw Error("未能确认后台服务正在关闭。");
  } catch (error) {
    shutdownError.textContent = error.message;
    shutdownError.hidden = false;
    return;
  } finally {
    sendingShutdown = confirmShutdown.disabled = cancelShutdown.disabled = false;
  }
  gatewayEnded("正在关闭后台服务…");
  shutdownChannel?.postMessage("stopping");
  for (let attempt = 0; attempt < 20; attempt++) {
    try {
      await fetch("/api/health", { cache: "no-store", signal: AbortSignal.timeout(1000) });
    } catch (error) {
      if (error instanceof TypeError) {
        gatewayEnded("后台服务已关闭");
        shutdownChannel?.postMessage("stopped");
        break;
      }
    }
    await new Promise((resolve) => setTimeout(resolve, 400));
  }
};

window.addEventListener("pagehide", () => {
  if (
    gatewaySession &&
    !gatewayClosed &&
    gatewayConnection?.readyState !== EventSource.OPEN
  )
    navigator.sendBeacon(
      "/api/action/gateway_close",
      new Blob([JSON.stringify({ session_id: gatewaySession, grace: 3 })], {
        type: "application/json",
      }),
    );
});
window.addEventListener("pageshow", (event) => {
  if (event.persisted && gatewaySession && gatewayConnection?.readyState !== EventSource.OPEN)
    heartbeatGateway().catch(showError);
});

async function request(path, body, signal) {
  const response = await fetch(
    path,
    body === undefined
      ? { signal }
      : {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify(body),
          signal,
        },
  );
  let data;
  try {
    data = await response.json();
  } catch {
    throw Object.assign(Error(`服务未返回有效结果（HTTP ${response.status}）。`), {
      httpStatus: response.status,
      invalidJson: true,
    });
  }
  if (!response.ok)
    throw Object.assign(
      Error(data?.error || data?.detail || `请求失败（HTTP ${response.status}）。`),
      { httpStatus: response.status },
    );
  return data;
}
const params = (object) =>
  new URLSearchParams(
    Object.entries(object || {}).filter(
      ([, v]) => v !== undefined && v !== null && v !== "",
    ),
  );
function toast(text) {
  $("#toast").textContent = text;
  $("#toast").hidden = false;
  clearTimeout(toastTimer);
  toastTimer = setTimeout(() => ($("#toast").hidden = true), 4500);
}
function showError(error) {
  if (gatewayClosed || error.name === "AbortError") return;
  let message = error.message || String(error);
  if (
    error instanceof TypeError &&
    /failed to fetch|load failed|networkerror/i.test(message)
  )
    message = "无法连接到服务，请检查服务是否正在运行后重试。";
  else if (
    error instanceof TypeError ||
    error instanceof ReferenceError ||
    error instanceof RangeError ||
    error instanceof SyntaxError
  )
    message = "页面渲染或数据格式异常，请刷新重试；若仍出现请反馈问题详情。";
  else if (
    message.includes("Missing=") ||
    message.includes("needs verification") ||
    message.includes("Record gaps=")
  )
    message =
      "所选范围的本地数据尚不可完整查询。可在数据集详情查看可下载的数据包和校验状态。\n" +
      message;
  if (message.includes("No local records"))
    message =
      "所选标的没有可确认的本地记录，请核对代码、日期和覆盖信息。\n" + message;
  $("#error").hidden = false;
  $("#error").textContent = message;
}
async function run(fn) {
  state.busy++;
  $("#error").hidden = true;
  try {
    await fn();
  } catch (e) {
    showError(e);
  } finally {
    state.busy--;
  }
}
function selection() {
  return { ...state.selection };
}
function scope() {
  return {
    ...selection(),
    start_date: state.start || null,
    end_date: state.end || null,
  };
}
function defaultRange(row) {
  const end = row.latest_local || row.latest_published || row.end_date || "";
  let start = row.start_date || "";
  if (end && start) {
    const recent = new Date(end + "T12:00:00Z");
    recent.setUTCDate(recent.getUTCDate() - 30);
    const from = recent.toISOString().slice(0, 10);
    start = start > from ? start : from;
  }
  state.start = start;
  state.end = end;
}
function setSelection(scopeOrDataset, _unused, explicitScope) {
  const target = explicitScope || scopeOrDataset;
  const row = state.summary?.datasets.find((r) => r.scope === target);
  if (!row) return;
  const changed = row.scope !== state.selection.scope;
  state.selection = { scope: row.scope };
  if (changed) {
    defaultRange(row);
    state.queryIds = null;
    state.queryFields = null;
    state.year = null;
    state.month = null;
    state.catalogOffset = 0;
  }
}
function setRange(start, end) {
  state.start = start || "";
  state.end = end || "";
}
function acceptSummary(data) {
  state.summary = data;
  if (!data.datasets.some((r) => state.selection.scope && r.scope === state.selection.scope)) {
    const row =
      data.datasets.find((r) => r.local) ||
      data.datasets.find((r) => r.published) ||
      data.datasets[0];
    if (row) setSelection(row.scope);
    else {
      state.selection = { scope: "" };
      setRange("", "");
    }
  }
  const running = Object.entries(data.task_counts)
    .filter(([s]) => !["complete", "failed", "cancelled", "paused"].includes(s))
    .reduce((n, [, v]) => n + v, 0);
  workbench.runningTasks = running;
}
function summaryStatus(message, progress = null) {
  const notice = $("#summary-status");
  if (!message) {
    notice.hidden = true;
    notice.textContent = "";
    notice.classList.remove("summary-status-progress");
    return;
  }
  notice.hidden = false;
  if (!progress) {
    notice.classList.remove("summary-status-progress");
    if (notice.textContent !== message) notice.textContent = message;
    return;
  }
  notice.classList.add("summary-status-progress");
  const total = Number(progress.total || 0);
  const done = Number(progress.done || 0);
  const percent = total > 0 ? Math.min(100, Math.max(0, Number(progress.percent ?? Math.round((done * 100) / total)))) : null;
  let textEl = notice.querySelector(".summary-progress-text");
  let barEl = notice.querySelector(".summary-progress-bar");
  let metaEl = notice.querySelector(".summary-progress-meta");
  if (!textEl || !barEl || !metaEl) {
    notice.textContent = "";
    const row = document.createElement("div");
    row.className = "summary-progress-row";
    textEl = document.createElement("span");
    textEl.className = "summary-progress-text";
    metaEl = document.createElement("span");
    metaEl.className = "summary-progress-meta";
    row.append(textEl, metaEl);
    barEl = document.createElement("progress");
    barEl.className = "summary-progress-bar";
    barEl.max = 100;
    notice.append(row, barEl);
  }
  textEl.textContent = message;
  if (percent === null) {
    barEl.removeAttribute("value");
    metaEl.textContent = "";
  } else {
    barEl.value = percent;
    metaEl.textContent = `${done} / ${total} (${percent}%)`;
  }
}

function progressMessage(base, progress) {
  if (!progress) return base;
  const prefix = progress.queued ? "已排队（当前正在运行上一轮校验）· " : "";
  const phase = progress.phase;
  if (phase === "adopting") {
    const file = progress.current ? ` · ${progress.current}` : "";
    return `${prefix}正在校验本地数据${file}`;
  }
  if (phase === "aggregating") return `${prefix}正在检查并自动聚合本地归档包…`;
  if (phase === "cleaning") return `${prefix}正在清理已被覆盖的冗余旧包…`;
  if (phase === "scanning") return `${prefix}正在汇总看板目录状态…`;
  return base;
}

function showSnapshotStatus() {
  if (!overviewSnapshot || overviewSnapshot.state === "ready") {
    summaryStatus("");
  } else if (overviewSnapshot.state === "refreshing") {
    const base = state.summary ? "正在更新看板数据，当前显示上次结果。" : "正在生成看板数据…";
    const progress = overviewSnapshot.progress || null;
    summaryStatus(progressMessage(base, progress), progress);
  } else if (state.summary && state.page !== "overview") {
    summaryStatus("");
  } else if (overviewSnapshot.state === "failed" || overviewSnapshot.error) {
    summaryStatus(state.summary ? "看板更新失败，当前显示上次结果。" :
      overviewSnapshot.error || "无法生成看板数据。可点击「校验本地数据」重试。");
  } else {
    const base = state.summary ? "正在更新看板数据，当前显示上次结果。" : "正在生成看板数据…";
    const progress = overviewSnapshot.progress || null;
    summaryStatus(progressMessage(base, progress), progress);
  }
}

function acceptSnapshot(snapshot) {
  const wasRefreshing = overviewSnapshot?.state === "refreshing";
  overviewSnapshot = snapshot;
  if (snapshot?.state === "refreshing") nextPoll = Math.min(nextPoll, performance.now() + 1000);
  else if (wasRefreshing && state.summary) postponeOverviewPoll();
  showSnapshotStatus();
}

function acceptSummaryResponse(data) {
  const snapshot = data.snapshot ?? null;
  if (!snapshot || snapshot.generation != null) {
    summaryRenderPending ||= !state.summary || snapshot?.generation !== state.summary.snapshot?.generation;
    acceptSummary(data);
  }
  overviewActivity = snapshot?.activity ?? data.activity ?? overviewActivity;
  acceptSnapshot(snapshot);
  return data;
}

function readSummary() {
  if (!summaryRequest) {
    summaryRequest = request("/api/console/summary?include_runtime=false")
      .then(acceptSummaryResponse)
      .finally(() => { summaryRequest = null; });
  }
  return summaryRequest;
}

function readOverview(path) {
  if (!overviewReads.has(path)) {
    overviewReads.set(path, request(path).finally(() => overviewReads.delete(path)));
  }
  return overviewReads.get(path);
}

function readOverviewStatus() {
  const query = params({
    activity: state.page === "overview" ? "true" : null,
    generation: state.summary?.snapshot?.generation ?? "none",
  });
  return readOverview("/api/console/overview_status?" + query);
}

function acceptOverviewStatus({ summary, activity, ...snapshot }) {
  if (summary) acceptSummaryResponse({ ...summary, snapshot });
  else acceptSnapshot(snapshot);
  overviewActivity = activity ?? overviewActivity;
}

function overviewPollDelay() {
  return state.summary && overviewSnapshot?.state !== "refreshing" ? 5000 : 1000;
}

function postponeOverviewPoll() {
  nextPoll = Math.max(nextPoll, performance.now() + overviewPollDelay());
}

async function reloadSummary({ force = false, body = {} } = {}) {
  if (force && !overviewSnapshot && !state.summary) await gatewayInitialization;
  if (gatewayClosed) return;
  if (!overviewSnapshot) {
    const data = await readSummary();
    postponeOverviewPoll();
    return data;
  }
  // A status read already running before a mutation may describe the previous catalog.
  if (!force) await Promise.allSettled(overviewReads.values());
  const requested = force ? await request("/api/action/overview_refresh", body || {}) : await readOverviewStatus();
  let result = requested;
  acceptOverviewStatus(result);
  while (!gatewayClosed && result.completed < requested.request) {
    await new Promise((resolve) => setTimeout(resolve, 1000));
    if (gatewayClosed) return;
    result = await readOverviewStatus();
    acceptOverviewStatus(result);
  }
  if (gatewayClosed) return;
  if (force && result === requested && !result.error) {
    await Promise.allSettled(overviewReads.values());
    result = await readOverviewStatus();
    acceptOverviewStatus(result);
  }
  if (result.state === "failed" || result.error) throw Error(result.error || "无法校验本地数据。");
  postponeOverviewPoll();
  return state.summary;
}

async function syncOverview(canApply) {
  if (overviewSnapshot) {
    const status = await readOverviewStatus();
    if (canApply()) acceptOverviewStatus(status);
  } else if (state.summary) {
    const activity = await readOverview("/api/console/coverage_downloads?activity=true");
    if (canApply()) overviewActivity = activity;
  } else await readSummary();
}

async function pollSummary() {
  try {
    await syncOverview(() => !state.busy && !gatewayClosed);
  } catch {
    if (!state.summary && !gatewayClosed) summaryStatus("暂时无法读取看板数据，正在重试…");
  }
  if (!summaryRenderPending || state.busy || gatewayClosed || document.hidden || $("dialog[open]")) return;
  if (!current || (["overview", "datasets"].includes(state.page) &&
      !$("#view").hasAttribute("aria-busy") &&
      !$("#view").contains(document.activeElement))) {
    await render();
  }
}
function navigate(page, values = {}) {
  if (values.scope) setSelection(values.scope);
  const query = params({ ...selection(), ...values }).toString();
  const hash = "#/" + page + (query ? "?" + query : "");
  if (location.hash === hash) render();
  else location.hash = hash;
}
async function render() {
  if (!state.summary || gatewayClosed) return;
  summaryRenderPending = false;
  controller?.abort();
  controller = new AbortController();
  const { signal } = controller;
  const seq = ++state.seq;
  const parsed = new URL(
    location.hash.replace(/^#/, "") || "/overview",
    "http://local",
  );
  let requested = parsed.pathname.slice(1) || "overview";
  if (requested === "validation" || (requested === "detail" && parsed.searchParams.get("tab") === "data")) {
    requested = requested === "validation" ? "overview" : "query";
    if (requested === "overview") parsed.search = "";
    else parsed.searchParams.delete("tab");
    history.replaceState(null, "", `#/${requested}${parsed.search}`);
  }
  const previousPage = state.page;
  state.page = Object.hasOwn(routes, requested) ? requested : "overview";
  showSnapshotStatus();
  const route = routes[state.page];
  const changedRoute = state.lastHash !== location.hash;
  if (changedRoute) window.scrollTo(0, 0);
  state.lastHash = location.hash;
  if (changedRoute && state.page === "detail")
    state.detailTab = parsed.searchParams.get("tab") === "fields" ? "fields" : "coverage";
  if (changedRoute && parsed.searchParams.get("scope"))
    setSelection(parsed.searchParams.get("scope"));
  if (changedRoute && parsed.searchParams.get("year"))
    state.year = parsed.searchParams.get("year");
  if (changedRoute && parsed.searchParams.get("month"))
    state.month = parsed.searchParams.get("month");
  workbench.activePage = route.parent || state.page;
  workbench.title = route.title;
  const refreshMagnets = $("#refresh-magnets");
  refreshMagnets.hidden = !route.catalogAction;
  $(".page-heading").classList.toggle(
    "dataset-heading",
    state.page === "detail",
  );
  document.title = `${route.title} · FreeQuantDB`;
  renderMarkup($("#heading-actions"), route.headingAction
    ? `<button class="button" data-heading="datasets">${route.headingAction}</button>`
    : "");
  $$("[data-heading]").forEach(
    (b) => (b.onclick = () => navigate(b.dataset.heading)),
  );
  $("#error").hidden = true;
  const view = $("#view");
  if (changedRoute) renderContent(view);
  view.setAttribute("aria-busy", "true");
  view.inert = true;
  const ctx = {
    state,
    routeParams: parsed.searchParams,
    routeChanged: changedRoute,
    get summary() {
      return state.summary;
    },
    get overviewActivity() {
      return overviewActivity;
    },
    label,
    selection,
    scope,
    setSelection,
    setRange,
    navigate,
    render,
    run,
    toast,
    readSummary,
    reloadSummary,
    live: () => seq === state.seq,
    request: (path, body) => request(path, body),
    api: (view, args) =>
      request(
        "/api/console/" + view + (args ? "?" + params(args) : ""),
        undefined,
        signal,
      ),
    act: (action, args = {}) => request("/api/action/" + action, args),
    poll: null,
  };
  current = ctx;
  refreshMagnets.onclick = route.catalogAction ? () => {
    if (refreshMagnets.disabled) return;
    refreshMagnets.disabled = true;
    return run(async () => {
      try {
        const { refreshCatalog } = await import("./components/catalog-refresh.js");
        await refreshCatalog(ctx, refreshMagnets);
      } finally {
        refreshMagnets.disabled = false;
      }
    });
  } : null;
  try {
    if (state.page === "overview" && previousPage !== "overview") {
      try {
        await Promise.allSettled(overviewReads.values());
        if (!ctx.live()) return;
        await syncOverview(ctx.live);
      } catch {
        // The previous snapshot can still render after a failed refresh.
      }
      if (!ctx.live()) return;
      summaryRenderPending = false;
      postponeOverviewPoll();
    }
    if (!state.selection.scope && state.page === "detail")
      renderMarkup(view, empty(
        "本地目录没有数据集",
        "更新磁力链接，或将数据集索引和包说明放入本地 catalog。",
      ));
    else await route.render(ctx);
  } catch (e) {
    if (e.name !== "AbortError" && ctx.live()) {
      showError(e);
      renderMarkup(view, empty(
        "当前页面尚未加载完成",
        "修正范围或检查服务后，可点击刷新重试。",
      ));
    }
  } finally {
    if (ctx.live()) {
      view.removeAttribute("aria-busy");
      view.inert = false;
    }
  }
}
async function triggerRefresh(body = {}) {
  const button = $("#refresh");
  if (button.hasAttribute("aria-busy")) return;
  const view = current;
  const hash = location.hash;
  button.setAttribute("aria-busy", "true");
  return run(async () => {
    try {
      await reloadSummary({ force: true, body });
      if (current === view && location.hash === hash && !$("dialog[open]") &&
          !$("#view").contains(document.activeElement)) await render();
    } finally {
      button.removeAttribute("aria-busy");
    }
  });
}

function closeRefreshMenu() {
  const menu = $("#refresh-menu");
  const toggle = $("#refresh-menu-toggle");
  if (menu) menu.hidden = true;
  if (toggle) toggle.setAttribute("aria-expanded", "false");
}

function updateRefreshScopeSummary() {
  const allBox = $("#refresh-scope-all");
  const count = $("#refresh-scope-count");
  const apply = $("#refresh-menu-apply");
  const boxes = $$('input[name="refresh-scope"]');
  const granBoxes = $$('input[name="refresh-granularity"]');
  const checkedCount = boxes.filter((b) => b.checked).length;
  const granChecked = granBoxes.filter((b) => b.checked).length;
  if (allBox) {
    allBox.checked = boxes.length > 0 && checkedCount === boxes.length;
    allBox.indeterminate = checkedCount > 0 && checkedCount < boxes.length;
  }
  if (count) {
    count.textContent = boxes.length && checkedCount === boxes.length
      ? `全部（${boxes.length}）`
      : `已选 ${checkedCount} / ${boxes.length}`;
  }
  if (apply) {
    apply.disabled = (boxes.length > 0 && checkedCount === 0) || (granBoxes.length > 0 && granChecked === 0);
  }
}

function populateRefreshScopes() {
  const list = $("#refresh-scope-list");
  if (!list) return;
  const previous = $$('input[name="refresh-scope"]');
  const hadSelection = previous.length > 0;
  const prevChecked = new Set(previous.filter((b) => b.checked).map((b) => b.value));
  const rows = state.summary?.datasets || [];
  if (!rows.length) {
    list.innerHTML = '<div class="refresh-scope-empty">暂无数据集</div>';
    updateRefreshScopeSummary();
    return;
  }
  list.innerHTML = rows.map((row) => {
    const checked = !hadSelection || prevChecked.has(row.scope) ? "checked" : "";
    return `<label class="refresh-scope-item">
      <input type="checkbox" name="refresh-scope" value="${esc(row.scope)}" ${checked}>
      <span class="refresh-scope-text">
        <span class="refresh-scope-name">${esc(scopeLabel(row))}</span>
        <span class="refresh-scope-path">${esc(row.scope)}</span>
      </span>
    </label>`;
  }).join("");
  $$('input[name="refresh-scope"]').forEach((box) => {
    box.onchange = updateRefreshScopeSummary;
  });
  updateRefreshScopeSummary();
}

$("#refresh").onclick = () => {
  closeRefreshMenu();
  return triggerRefresh({});
};

const refreshScopeAll = $("#refresh-scope-all");
if (refreshScopeAll) {
  refreshScopeAll.onchange = () => {
    const checked = refreshScopeAll.checked;
    $$('input[name="refresh-scope"]').forEach((box) => { box.checked = checked; });
    updateRefreshScopeSummary();
  };
}
const refreshMenuToggle = $("#refresh-menu-toggle");
if (refreshMenuToggle) {
  refreshMenuToggle.onclick = (event) => {
    event.stopPropagation();
    const menu = $("#refresh-menu");
    if (!menu) return;
    const willOpen = menu.hidden;
    if (willOpen) {
      populateRefreshScopes();
      menu.hidden = false;
      refreshMenuToggle.setAttribute("aria-expanded", "true");
    } else {
      closeRefreshMenu();
    }
  };
}
$$('input[name="refresh-granularity"]').forEach((box) => {
  box.onchange = updateRefreshScopeSummary;
});
const refreshMenuReset = $("#refresh-menu-reset");
if (refreshMenuReset) {
  refreshMenuReset.onclick = () => {
    $$('input[name="refresh-scope"]').forEach((box) => { box.checked = true; });
    $$('input[name="refresh-granularity"]').forEach((box) => { box.checked = true; });
    updateRefreshScopeSummary();
  };
}
const refreshMenuApply = $("#refresh-menu-apply");
if (refreshMenuApply) {
  refreshMenuApply.onclick = () => {
    const allBoxes = $$('input[name="refresh-scope"]');
    const selectedScopes = allBoxes.filter((b) => b.checked).map((b) => b.value);
    const granBoxes = $$('input[name="refresh-granularity"]');
    const granularities = granBoxes.filter((b) => b.checked).map((b) => b.value);
    if ((allBoxes.length && !selectedScopes.length) || (granBoxes.length && !granularities.length)) return;
    const body = {};
    if (allBoxes.length && selectedScopes.length < allBoxes.length) {
      body.scopes = selectedScopes;
    }
    if (granBoxes.length && granularities.length < granBoxes.length) {
      body.granularities = granularities;
    }
    closeRefreshMenu();
    return triggerRefresh(body);
  };
}
document.addEventListener("click", (event) => {
  const wrap = $(".split-refresh");
  if (wrap && !wrap.contains(event.target)) closeRefreshMenu();
});
document.addEventListener("keydown", (event) => {
  if (event.key === "Escape") closeRefreshMenu();
});
$("#close-package").onclick = () => $("#package-detail").close();
$("#package-detail").onclick = (e) => {
  if (
    e.target === $("#package-detail") &&
    e.clientX < $("#package-detail").getBoundingClientRect().left
  )
    $("#package-detail").close();
};
window.addEventListener("hashchange", () => run(render));
setInterval(async () => {
  const now = performance.now();
  if (gatewayClosed || polling || now < nextPoll) return;
  nextPoll = now + overviewPollDelay();
  polling = true;
  try {
    if (gatewaySession && now >= gatewayFallbackAt && gatewayConnection?.readyState !== EventSource.OPEN) {
      try {
        await heartbeatGateway();
      } catch {
        if (!gatewayClosed) setConnection(upgradeDialog.isUpgrading() ? "正在升级并重启服务…" : "服务连接中断");
        return;
      }
    }
    if (gatewayClosed || state.busy || document.hidden) return;
    const needSummaryPoll =
      (gatewaySession && !state.summary) ||
      state.page === "overview" ||
      overviewSnapshot?.state === "refreshing";
    if (needSummaryPoll) {
      await pollSummary();
    }
    const ctx = current;
    if (gatewayClosed || state.busy || document.hidden || !ctx?.poll) return;
    try {
      await ctx.poll();
    } catch (e) {
      if (ctx.live() && !state.busy && e.name !== "AbortError") showError(e);
    }
  } finally {
    polling = false;
  }
}, 1000);
const gatewayInitialization = run(async () => {
  if (!gatewaySession) {
    const session = await request("/api/action/gateway_open", {});
    gatewaySession = session.session_id;
    updateGateway(session);
    if (!session.background) {
      const address = new URL(location.href);
      address.searchParams.set("session", gatewaySession);
      history.replaceState(null, "", address);
    }
  } else await heartbeatGateway();
  if (gatewayClosed) return;
  attachGatewayStream(gatewaySession);
  await readSummary();
  await render();
  postponeOverviewPoll();
});
