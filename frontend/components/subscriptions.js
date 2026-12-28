import { renderMarkup } from "../vue-workbench.js";
import { $, num, scopeLabel, shortTime } from "../ui.js";

const SECONDS_PER_HOUR = 3600;
const DEFAULT_INTERVAL = 3 * SECONDS_PER_HOUR;
const advancedOptions = ["source", "year", "month", "granularity", "allow_daily_fallback"];
const subscriptionOptions = [
  "dataset", "frequency", "start_date", "end_date", "interval", "at", "timezone", "download", ...advancedOptions,
];

function savedOptions(body, names) {
  return Object.fromEntries(names.filter((key) => body[key] != null).map((key) => [key, body[key]]));
}

function lastCheck(row) {
  if (!row) return "";
  const body = row.body;
  const parts = [body.enabled === false ? "已停用" : body.running_job ? "正在检查" :
    row.next_run > 0 ? `下次检查 ${shortTime(row.next_run * 1000)}` : "等待首次检查"];
  if (body.last_check) parts.push(`上次检查 ${shortTime(body.last_check)}`);
  if (body.last_error) parts.push(body.last_error);
  else if (body.last_result) {
    const { added, updated, task_ids } = body.last_result;
    if (Number.isInteger(added) && Number.isInteger(updated)) {
      parts.push(added + updated ? `${num(added + updated)} 项新增或更新` : "无新增或更新");
    }
    if (task_ids?.length) parts.push(`${num(task_ids.length)} 个下载任务`);
  }
  return parts.join(" · ");
}

export function mountSubscriptionDialog(ctx, dialog, onChange) {
  renderMarkup(dialog, `
    <div class="drawer-top">
      <h2 id="subscription-title"></h2>
      <button class="button" id="subscribe-close" type="button">关闭</button>
    </div>
    <div class="panel-body">
      <form id="subscribe-form">
        <strong id="subscription-scope"></strong>
        <div class="form-row">
          <label>检查方式<select name="schedule"><option value="interval">按间隔检查</option><option value="daily">每天固定时间</option></select></label>
          <label id="subscribe-interval">间隔（小时）<input name="interval" type="number" min="${10 / SECONDS_PER_HOUR}" step="any"></label>
          <label id="subscribe-at" hidden>每天时间<input name="at" type="time" step="1"></label>
          <label id="subscribe-timezone" hidden>时区<input name="timezone" placeholder="如 Asia/Shanghai"></label>
        </div>
        <p class="panel-note"><span id="subscribe-source-label"></span> · <span id="subscribe-source"></span></p>
        <p id="subscribe-scope-note" class="panel-note"></p>
        <label class="check" id="subscribe-existing-download" hidden><input name="download" type="checkbox">自动下载此范围的数据包</label>
        <details class="subscription-range" hidden>
          <summary>回补日期范围（可选）</summary>
          <div class="form-row">
            <label>开始日期<input name="start_date" id="subscription-start" type="date"></label>
            <label>结束日期<input name="end_date" id="subscription-end" type="date"></label>
          </div>
          <small class="muted" id="subscribe-range-note"></small>
        </details>
        <p class="panel-note" id="subscribe-status" hidden></p>
        <p class="error-callout" id="subscribe-error" role="alert" hidden></p>
        <div class="action-row">
          <button class="button button-primary" id="subscribe-submit" type="submit"></button>
          <button class="button" id="subscribe-toggle" type="button" hidden></button>
          <button class="button" id="subscribe-delete" type="button" hidden>删除订阅</button>
        </div>
      </form>
    </div>`);
  const form = $("#subscribe-form", dialog);
  const fields = form.elements;
  const range = $(".subscription-range", form);
  const toggle = $("#subscribe-toggle", form);
  const remove = $("#subscribe-delete", form);
  const close = $("#subscribe-close", dialog);
  const error = $("#subscribe-error", form);
  let rows = new Map();
  let source, scope, id, trigger;

  function showSchedule() {
    const daily = fields.schedule.value === "daily";
    $("#subscribe-interval", form).hidden = fields.interval.disabled = daily;
    $("#subscribe-at", form).hidden = fields.at.disabled = !daily;
    $("#subscribe-timezone", form).hidden = fields.timezone.disabled = !daily;
    fields.interval.required = !daily;
    fields.at.required = fields.timezone.required = daily;
  }

  function showRange() {
    const downloads = Boolean(scope && fields.download.checked);
    range.hidden = fields.start_date.disabled = fields.end_date.disabled = !downloads;
    const note = $("#subscribe-scope-note", form);
    note.hidden = !scope || !$("#subscribe-existing-download", form).hidden;
    note.textContent = "目录有新包或修订时，自动下载此范围的数据。";
  }

  function showSavedState() {
    const row = rows.get(id);
    const body = row?.body ?? {};
    $("#subscribe-source-label", form).textContent = body.source ? "任务指定数据源" : "当前数据源";
    $("#subscribe-source", form).textContent = body.source || scope?.subscription_source || source || "默认数据源";
    $("#subscribe-submit", form).textContent = row ? "保存修改" : scope ? "保存订阅" : "保存定时同步";
    toggle.hidden = remove.hidden = !row;
    toggle.textContent = body.enabled === false ? "启用" : "停用";
    remove.textContent = scope ? "删除订阅" : "删除定时任务";
    const status = $("#subscribe-status", form);
    status.hidden = !row;
    status.textContent = lastCheck(row);
    $("#subscribe-existing-download", form).hidden = !scope || !row;
    showRange();
  }

  function open(selectedScope, button) {
    scope = selectedScope;
    id = scope ? (scope.scope || [scope.dataset, scope.frequency].filter(Boolean).join("/")) : "catalog";
    trigger = button;
    const body = rows.get(id)?.body ?? {};
    dialog.dataset.scope = id;
    $("#subscription-title", dialog).textContent = scope ? "数据订阅" : "定时同步目录";
    $("#subscription-scope", form).textContent = scope
      ? scopeLabel(scope) : "仅同步目录";
    fields.schedule.value = body.at ? "daily" : "interval";
    fields.interval.value = (body.interval ?? DEFAULT_INTERVAL) / SECONDS_PER_HOUR;
    fields.at.value = body.at || "";
    fields.timezone.value = body.timezone || Intl.DateTimeFormat().resolvedOptions().timeZone || "UTC";
    fields.download.checked = Boolean(scope && (body.download ?? true));
    fields.start_date.value = body.start_date || "";
    fields.end_date.value = body.end_date || "";
    range.open = Boolean(body.start_date || body.end_date || body.year);
    $("#subscribe-range-note", form).textContent = body.year
      ? `限定 ${body.year} 年${body.month ? ` ${body.month} 月` : ""}` : "日期留空时跟进新发布。";
    error.hidden = true;
    showSchedule();
    showSavedState();
    dialog.showModal();
    fields.schedule.focus();
  }

  function formOptions() {
    const body = rows.get(id)?.body ?? {};
    const args = {
      ...savedOptions(body, advancedOptions),
      enabled: body.enabled !== false,
      download: Boolean(scope && fields.download.checked),
    };
    if (scope) {
      args.dataset = scope.dataset;
      args.frequency = scope.frequency;
      if (fields.start_date.value) args.start_date = fields.start_date.value;
      if (fields.end_date.value) args.end_date = fields.end_date.value;
    }
    if (fields.schedule.value === "daily") {
      args.at = fields.at.value;
      args.timezone = fields.timezone.value.trim();
      if (body.interval != null) args.interval = body.interval;
    } else {
      args.interval = Math.round(fields.interval.valueAsNumber * SECONDS_PER_HOUR);
      if (body.timezone) args.timezone = body.timezone;
    }
    return args;
  }

  async function change(operation) {
    if (form.inert) return;
    const row = rows.get(id);
    if (operation !== "save" && !row) return;
    form.inert = close.disabled = true;
    error.hidden = true;
    try {
      if (operation === "remove") {
        await ctx.act("unsubscribe", { id });
        rows.delete(id);
      } else {
        const args = operation === "save" ? formOptions() : {
          ...savedOptions(row.body, subscriptionOptions), enabled: row.body.enabled === false,
        };
        const result = await ctx.act("subscribe", args);
        rows.set(id, { ...row, id, body: args, next_run: result.next_run });
      }
      if (operation === "toggle") showSavedState();
      else dialog.close();
    } catch (failure) {
      error.textContent = failure.message;
      error.hidden = false;
      return;
    } finally {
      form.inert = close.disabled = false;
    }
    await ctx.run(onChange);
  }

  fields.schedule.onchange = showSchedule;
  fields.download.onchange = showRange;
  form.onsubmit = (event) => { event.preventDefault(); change("save"); };
  toggle.onclick = () => change("toggle");
  remove.onclick = () => change("remove");
  close.onclick = () => dialog.close();
  dialog.oncancel = (event) => { if (form.inert) event.preventDefault(); };
  dialog.onclose = () => { if (!dialog.open) trigger?.focus({ preventScroll: true }); };
  return {
    open,
    update(subscriptions, currentSource) {
      rows = new Map(subscriptions.map((row) => [row.id, row]));
      source = currentSource;
      if (dialog.open) showSavedState();
    },
  };
}
