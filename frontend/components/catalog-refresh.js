import { renderMarkup } from "../vue-workbench.js";
import { $, esc, num } from "../ui.js";
import { waitJob } from "./jobs.js";

export function catalogError(message) {
  // Report recognized diagnostics without copying request URLs, paths or credentials into the page.
  const status = message.match(/(?:HTTP\s+|(?:Client|Server) error ')([45]\d{2})\b/i);
  if (status) return `目录源返回 HTTP ${status[1]}。`;
  if (/UNEXPECTED_EOF_WHILE_READING|EOF occurred in violation of protocol|Remote host terminated the handshake|SSL peer shut down incorrectly/i.test(message))
    return "目录源的 TLS 连接中断（EOF）。";
  if (/CERTIFICATE_VERIFY_FAILED|certificate verify failed|PKIX path building failed|unable to find valid certification path/i.test(message)) return "目录源的 TLS 校验失败（CERTIFICATE_VERIFY_FAILED）。";
  if (/timed?\s*out/i.test(message)) return "读取目录源超时。";
  if (/No such file or directory|WinError 2\b/i.test(message)) return "找不到目录源文件。";
  if (/Cannot read catalog object/i.test(message)) return "无法读取目录源文件。";
  if (/Catalog index|Invalid .*path|Invalid package|Expected version/i.test(message)) return "目录内容校验失败。";
  return "";
}

export function catalogRefreshMessage(result) {
  const count = (key) => Array.isArray(result[key]) ? result[key].length : result[key];
  const parts = [
    ["added", "新增"], ["updated", "更新"],
    ["hidden", "手工隐藏"], ["removed", "撤下"],
  ].filter(([key]) => count(key) > 0).map(([key, label]) => `${label} ${num(count(key))}`);
  const synced = result.transport === "github_archive" ? "目录已通过 GitHub 仓库归档同步" : "目录已同步";
  return parts.length ? `${synced} · ${parts.join("，")}` : `${synced}，无变更`;
}

function safeErrorDetail(message) {
  if (!message) return "";
  return String(message)
    .replace(/https?:\/\/\S+/gi, "[目录源]")
    .replace(/[A-Za-z]:\\[^\s"']+/g, "[本地路径]")
    .replace(/\s+/g, " ")
    .trim()
    .slice(0, 320);
}

export async function refreshCatalog(ctx, button) {
  const output = $("#catalog-refresh-result");
  output.hidden = false;
  output.classList.remove("error-callout");
  let jobId, jobStatus;
  let lastDetail = "";
  let lastPercent = null;

  function showProgress(message, percent) {
    output.classList.add("summary-status-progress");
    let textEl = output.querySelector(".summary-progress-text");
    let barEl = output.querySelector(".summary-progress-bar");
    let metaEl = output.querySelector(".summary-progress-meta");
    if (!textEl || !barEl || !metaEl) {
      output.textContent = "";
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
      output.append(row, barEl);
    }
    textEl.textContent = message;
    if (percent === null || Number.isNaN(percent)) {
      barEl.removeAttribute("value");
      metaEl.textContent = "";
    } else {
      const clamped = Math.min(100, Math.max(0, Math.round(percent)));
      barEl.value = clamped;
      metaEl.textContent = `${clamped}%`;
    }
  }

  showProgress("正在提交目录同步任务…", null);
  try {
    const job = await ctx.act("job_submit", { kind: "catalog_refresh", args: {} });
    jobId = job?.job_id;
    if (!jobId) throw Error("网关未返回作业编号。");
    const result = await waitJob(ctx, jobId, (row) => {
      jobStatus = row.status;
      if (row.detail && row.detail !== "completed") lastDetail = row.detail;
      if (typeof row.progress === "number" && Number.isFinite(row.progress)) {
        lastPercent = Math.min(100, Math.max(0, Math.round(row.progress * 100)));
      }
      if (row.status === "queued") {
        showProgress("已排队，等待开始同步磁力目录…", 0);
      } else if (row.status === "running") {
        showProgress(lastDetail ? `正在同步目录 · ${lastDetail}` : "正在同步目录…", lastPercent);
      }
    });
    showProgress("正在刷新页面数据…", 100);
    await ctx.reloadSummary();
    await ctx.render();
    showResult(catalogRefreshMessage(result));
  } catch (error) {
    output.classList.remove("summary-status-progress");
    output.classList.add("error-callout");
    if (jobStatus === "complete") {
      showResult("目录已同步，页面刷新失败。请点击「校验本地数据」重试。");
    } else if (jobStatus === "failed") {
      const retained = ctx.summary.datasets.length ? "继续使用本地目录。" : "本地目录为空。";
      const isIndexError = /^(Catalog index:|Cannot read catalog object index\.json:)/i.test(error.message);
      const stepPrefix = lastDetail ? `（卡在：${lastDetail}）` : "";
      let detail;
      if (isIndexError && !lastDetail) {
        detail = "读取或校验目录索引 index.json 时出错。";
      } else if (isIndexError) {
        detail = `步骤：${lastDetail}。读取或校验目录索引 index.json 时出错。`;
      } else {
        const sanitized = safeErrorDetail(error.message);
        detail = [
          lastDetail ? `失败步骤：${lastDetail}` : "",
          sanitized ? `原因：${sanitized}` : "",
          "可在「下载管理 → 后台作业」查看本次同步记录。",
        ].filter(Boolean).join(" · ");
      }
      showResult(`同步失败${stepPrefix}。${catalogError(error.message)}${retained}`, detail);
    } else if (jobStatus === "paused" || jobStatus === "cancelled") {
      const stepNote = lastDetail ? `（停在：${lastDetail}）` : "";
      showResult((jobStatus === "paused" ? "目录同步已暂停" : "目录同步已取消") + `${stepNote}。`);
    } else {
      const step = jobId ? "查询同步进度" : "提交同步作业";
      const detail = error.httpStatus ? `${step}时，网关返回 HTTP ${error.httpStatus}。` : `${step}时，暂未取得网关响应。`;
      showResult(jobId
        ? "同步作业已提交，暂时无法读取进度。可在「下载管理 → 后台作业」查看。"
        : "暂时无法确认同步作业是否提交。可在「下载管理 → 后台作业」查看。", detail);
    }
  }

  function showResult(message, detail) {
    output.classList.remove("summary-status-progress");
    renderMarkup(output, `
      <div class="catalog-result-line">
        <span>${esc(message)}</span>
        <button type="button" class="icon-button" aria-label="关闭同步提示">×</button>
      </div>
      ${detail ? `<details><summary>错误详情</summary><p>${esc(detail)}</p></details>` : ""}`);
    $("button", output).onclick = () => {
      output.hidden = true;
      button.focus();
    };
  }
}
