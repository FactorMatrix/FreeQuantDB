import { $, $$, bytes, esc, label, num, packageKind, packagePeriod, pill, table, empty } from "../ui.js";

const values = {
  start_date: ["开始日期", (value) => value],
  end_date: ["结束日期", (value) => value],
  rows: ["记录行数", num],
  instruments: ["标的数", num],
  trading_days: ["有记录天数", num],
  size_bytes: ["文件大小", bytes],
  fields: ["字段", (value) => Array.isArray(value) ? value.join("、") : value],
};

const magnetLabels = {
  available: "有磁力链接",
  missing: "无磁力链接",
  invalid: "磁力链接无效",
};
const localLabels = {
  available: "本地已有",
  missing: "未下载",
  invalid: "文件异常",
  new_version: "本地有旧版本",
};
export const coverageStatusLabels = {
  ready: "就绪", missing: "未下载", downloading: "正在下载",
  revision: label("revision"), empty: "无增量", no_data: "无数据",
};
const formatValue = (field, value) => {
  if (value == null) return "—";
  return (values[field]?.[1] || String)(value);
};
function downloadButton(row, inDrawer = false, readyText = "已在本地") {
  let label = row.version_status === "new_version" ? "下载新版并覆盖" : "下载";
  let disabled = true;
  if (row.version_status === "current") label = row.local_status === "invalid" ? "文件异常" : readyText;
  else if (row.magnet_status !== "available") label = magnetLabels[row.magnet_status] || magnetLabels.invalid;
  else if (["waiting_peers", "waiting_metadata_peers"].includes(row.task?.status)) label = "等待节点";
  else if (row.status === "downloading") label = "进行中";
  else disabled = false;
  const select = inDrawer ? 'id="package-download"' : `data-package-download="${esc(row.path)}"`;
  const style = inDrawer ? "button-primary" : "button-small catalog-download";
  return `<button type="button" class="button ${style}" ${select} ${disabled ? "disabled" : ""}>${label}</button>`;
}
const fileLabel = (r) => packagePeriod({ ...r, trading_date: r.period_kind === "day" ? r.start_date : null });
const packageDateRange = ({ start_date: start, end_date: end }) => {
  if (!start || !end) return "—";
  return start === end ? start : `${start} — ${end}`;
};
const missingDates = (dates) => Array.isArray(dates) && dates.length
  ? `<p class="panel-note">未覆盖日期 · ${dates.map(esc).join("、")}</p>` : "";

function showHashResult(target, result) {
  const method = result.method === "sha256" ? "SHA-256" : "BT 分片哈希";
  const messages = {
    verified: `${method}一致。`,
    mismatch: `${method}不一致。`,
    missing: "本地文件不存在。",
    unavailable: "缺少可用于比对的文件哈希或种子元数据。",
  };
  target.classList.toggle("warn", result.status !== "verified");
  target.innerHTML = `${esc(messages[result.status])}${result.expected && result.actual ? `
    <dl class="facts">
      <div class="fact"><dt>参考 SHA-256</dt><dd><code>${esc(result.expected)}</code></dd></div>
      <div class="fact"><dt>本地 SHA-256</dt><dd><code>${esc(result.actual)}</code></dd></div>
    </dl>` : ""}`;
}

export const packageColumns = [
  {
    title: "数据包",
    render: (r) => `<button class="text-link" data-package="${esc(r.path)}">${esc(fileLabel(r))}</button><span class="cell-sub">${packageKind(r)}</span>`,
  },
  {
    title: "日期范围",
    render: (r) => esc(packageDateRange(r)),
  },
  { title: "行数", render: (r) => formatValue("rows", r.rows), n: true },
  { title: "标的", render: (r) => formatValue("instruments", r.instruments), n: true },
  { title: "大小", render: (r) => formatValue("size_bytes", r.size_bytes), n: true },
  {
    title: "状态",
    render: (r) => `${pill(r.status, r.status === "no_peers" ? "等待节点" : undefined)}<span class="cell-sub">${esc(magnetLabels[r.magnet_status] || magnetLabels.invalid)}</span>`,
  },
  {
    title: "操作",
    render: (r) => downloadButton(r),
  },
];

export function bindPackages(ctx, root = document) {
  $$("[data-package]", root).forEach((button) =>
    (button.onclick = () => openPackage(ctx, button.dataset.package)),
  );
  $$("[data-package-download]", root).forEach((button) =>
    (button.onclick = () => downloadPackage(ctx, button.dataset.packageDownload, button)),
  );
}
export function downloadPackage(ctx, path, button) {
  button.disabled = true;
  return ctx.run(async () => {
    try {
      const result = await ctx.act("download_package", { catalog_path: path });
      const ids = result.task_ids || [];
      ctx.toast(ids.length ? "数据包已加入下载任务" : "本地已就绪");
      await ctx.reloadSummary();
      await ctx.render();
    } finally {
      if (button.isConnected) button.disabled = false;
    }
  });
}

let activePath = null;

export async function openPackage(ctx, path, { coverage = false } = {}) {
  const dialog = $("#package-detail");
  const target = $("#package-body");
  activePath = path;
  target.innerHTML = empty("正在读取数据包…");
  if (!dialog.open) dialog.showModal();
  try {
    const data = await ctx.request("/api/console/package?" + new URLSearchParams({ catalog_path: path }));
    if (!dialog.open || activePath !== path) return;
    const expected = data.expected || data;
    const observed = data.observed || {};
    const checks = Object.keys(values).map((field) => ({
      field,
      expected: expected[field],
      actual: observed[field],
    }));
    const messages = Array.isArray(data.issues) ? data.issues : [];
    const coverageStatus = data.coverage_download_status || "no_data";
    const fileStatus = coverage ? coverageStatusLabels[coverageStatus]
      : data.local_status === "missing" && data.magnet_status === "available"
        ? label("missing") : localLabels[data.local_status];
    const statusLabel = coverage ? coverageStatusLabels[coverageStatus]
      : data.status === "no_peers" ? "暂未发现可用节点" : undefined;
    const statusTone = coverage ? (coverageStatus === "ready" ? "local" : coverageStatus) : data.status;
    target.innerHTML = `
      <div class="section-heading"><div><h2>${esc(fileLabel(data))} · ${packageKind(data)}</h2><p>${esc(data.scope)}</p></div>${pill(statusTone, statusLabel)}</div>
      <div class="action-row package-actions">${downloadButton(data, true, coverage ? coverageStatusLabels.ready : undefined)}<button class="button" id="package-check" type="button" ${data.local_status === "missing" ? "disabled" : ""}>校验本地哈希</button>${data.query_supported ? `<button class="button" id="package-query">查询本地数据</button>` : ""}</div>
      ${data.version_status === "new_version" ? '<p class="panel-note">新版通过校验后会替换本地旧文件。</p>' : ""}
      <div id="package-hash-result" class="callout" role="status" hidden></div>
      ${data.magnet_status === "available" ? `<details class="advanced package-magnet"><summary><svg class="ui-icon" aria-hidden="true"><use href="/static/icons.svg#magnet"/></svg> 磁力链接</summary><label>磁力链接<input readonly value="${esc(data.magnet)}"></label></details>` : ""}
      <dl class="facts">${[
        ["磁力状态", magnetLabels[data.magnet_status]],
        ["本地文件", fileStatus],
        ["版本", data.version_status === "new_version" ? "有新版本" : data.version_status === "current" ? "当前版本" : "—"],
        ["目录路径", "catalog/" + data.path],
        ["数据路径", data.file || data.data_file],
      ].map(([title, value]) => `<div class="fact"><dt>${title}</dt><dd>${esc(value || "—")}</dd></div>`).join("")}</dl>
      ${table([
        { title: "项目", render: (r) => esc(values[r.field][0]) },
        { title: "目录记录", render: (r) => esc(formatValue(r.field, r.expected)) },
        { title: "本地记录", render: (r) => esc(formatValue(r.field, r.actual)) },
      ], checks)}
      ${messages.map((r) => `<div class="callout warn">${esc(values[r.code]?.[0] || r.message || r.code)}${values[r.code] ? ` · 预期 ${esc(formatValue(r.code, r.expected))} · 实测 ${esc(formatValue(r.code, r.observed))}` : ""}</div>`).join("")}
      ${missingDates(data.missing_dates || observed.missing_dates)}
      ${data.task?.reason ? `<p class="panel-note">${esc(data.task.reason === "no_available_peers" ? "暂未发现可用节点" : data.task.reason)}</p>` : ""}
    `;
    const download = $("#package-download");
    download.onclick = async () => {
      await downloadPackage(ctx, path, download);
      if (dialog.open && activePath === path) await openPackage(ctx, path, { coverage });
    };
    $("#package-check").onclick = (event) => ctx.run(async () => {
      const button = event.currentTarget;
      const output = $("#package-hash-result", target);
      button.disabled = true;
      output.hidden = false;
      output.classList.remove("warn");
      output.textContent = "正在校验本地文件…";
      try {
        const result = await ctx.act("catalog_verify_hash", { catalog_path: path });
        if (dialog.open && button.isConnected) showHashResult(output, result);
      } catch (error) {
        if (dialog.open && button.isConnected) {
          output.classList.add("warn");
          output.textContent = error.message;
        }
      } finally {
        if (button.isConnected) button.disabled = false;
      }
    });
    if ($("#package-query")) $("#package-query").onclick = () => {
      dialog.close();
      const start = observed.start_date || data.start_date;
      const end = observed.end_date || data.end_date;
      ctx.navigate("query", { dataset: data.dataset, frequency: data.frequency, start, end });
    };
  } catch (error) {
    if (dialog.open && activePath === path)
      target.innerHTML = `<div class="callout error-callout">${esc(error.message)}</div>`;
  }
}
