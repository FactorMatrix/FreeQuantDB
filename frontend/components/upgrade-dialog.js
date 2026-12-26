import { $, esc } from "../ui.js";
import { renderMarkup } from "../vue-workbench.js";

const MODE_LABELS = {
  pip: "Python (pip)",
  docker: "Docker",
  source: "源码运行",
  jar: "独立 JAR",
};

const ACTIVE_STATES = new Set([
  "starting", "stopping", "verifying", "installing", "restarting", "verifying_health", "rolling_back",
]);

function formatTime(iso) {
  if (!iso) return "尚未检查";
  try {
    return new Date(iso).toLocaleString("zh-CN", { hour12: false });
  } catch {
    return iso;
  }
}

export function isUpgradeActive(state) {
  return Boolean(state && ACTIVE_STATES.has(state));
}

export function createUpgradeDialog({ onStateChange, request, toast }) {
  const dialog = $("#upgrade-dialog");
  const body = $("#upgrade-body");
  let pollTimer = null;
  let current = null;
  let upgrading = false;

  function stopPolling() {
    if (pollTimer) {
      clearInterval(pollTimer);
      pollTimer = null;
    }
  }

  function modeLabel(data) {
    if (data.install_mode === "docker" && data.helper_connected) {
      return "Docker（已接入宿主机升级助手）";
    }
    return MODE_LABELS[data.install_mode] || data.install_mode || "未知";
  }

  function renderDialog(data) {
    current = data;
    const progress = data.progress || null;
    const pState = progress?.state || "idle";
    const active = isUpgradeActive(pState);
    const hasUpdate = Boolean(data.update_available && data.latest_version);
    const canSelf = Boolean(data.can_self_upgrade);

    const statusText = active
      ? (progress?.message || "正在升级…")
      : pState === "succeeded"
        ? (progress?.message || `已升级至 v${data.current_version}`)
        : pState === "failed"
          ? (progress?.error || progress?.message || "升级失败")
          : hasUpdate
            ? `发现新版本 v${data.latest_version}`
            : data.check_error
              ? data.check_error
              : "当前已是最新版本";

    const statusClass = pState === "failed" || data.check_error
      ? "callout error-callout"
      : active || hasUpdate
        ? "callout"
        : "callout";

    const commandBlock = !canSelf && hasUpdate && data.upgrade_command
      ? `<div class="upgrade-command-box">
           <p class="panel-note">当前安装方式需在宿主机/终端执行升级命令：</p>
           <pre><code id="upgrade-command-text"></code></pre>
           <button id="upgrade-copy-cmd" class="button" type="button">复制升级命令</button>
         </div>`
      : "";

    const notesBlock = data.release_notes
      ? `<div class="upgrade-notes">
           <h3>更新说明</h3>
           <pre id="upgrade-notes-text"></pre>
         </div>`
      : "";

    const logBlock = data.log_tail
      ? `<details class="upgrade-logs">
           <summary>升级日志</summary>
           <pre id="upgrade-log-text"></pre>
         </details>`
      : "";

    const releaseLink = data.release_url
      ? `<a id="upgrade-release-link" class="button button-ghost" target="_blank" rel="noopener noreferrer">查看 Release</a>`
      : "";

    const startBtn = canSelf && hasUpdate && !active
      ? `<button id="upgrade-start-btn" class="button button-primary" type="button">立即升级到 v${esc(data.latest_version)}</button>`
      : "";

    renderMarkup(body, `
      <div class="${statusClass}" id="upgrade-status-banner" role="status"></div>
      <dl class="facts upgrade-facts">
        <div><dt>当前版本</dt><dd>v${esc(data.current_version || "—")}</dd></div>
        <div><dt>最新版本</dt><dd>${data.latest_version ? `v${esc(data.latest_version)}` : "—"}</dd></div>
        <div><dt>安装方式</dt><dd>${esc(modeLabel(data))}</dd></div>
        <div><dt>上次检查</dt><dd>${esc(formatTime(data.checked_at))}</dd></div>
      </dl>
      <div class="upgrade-options">
        <label class="upgrade-field">
          <span>更新渠道</span>
          <select id="upgrade-channel-select"${active ? " disabled" : ""}>
            <option value="stable"${data.channel !== "beta" ? " selected" : ""}>稳定版 (Stable)</option>
            <option value="beta"${data.channel === "beta" ? " selected" : ""}>测试版 (Beta)</option>
          </select>
        </label>
        <label class="upgrade-toggle">
          <input id="upgrade-auto-toggle" type="checkbox"${data.auto_upgrade ? " checked" : ""}${active || !canSelf ? " disabled" : ""}>
          <span>空闲时自动升级</span>
        </label>
      </div>
      ${commandBlock}
      ${notesBlock}
      ${logBlock}
      <div class="action-row upgrade-actions">
        ${releaseLink}
        <button id="upgrade-check-btn" class="button" type="button"${active ? " disabled" : ""}>检查更新</button>
        ${startBtn}
      </div>
    `);

    const banner = $("#upgrade-status-banner", body);
    if (banner) banner.textContent = statusText;
    const cmdText = $("#upgrade-command-text", body);
    if (cmdText) cmdText.textContent = data.upgrade_command || "";
    const notesText = $("#upgrade-notes-text", body);
    if (notesText) notesText.textContent = data.release_notes || "";
    const logText = $("#upgrade-log-text", body);
    if (logText) logText.textContent = data.log_tail || "";
    const link = $("#upgrade-release-link", body);
    if (link && data.release_url) link.href = data.release_url;

    const copyBtn = $("#upgrade-copy-cmd", body);
    if (copyBtn) {
      copyBtn.onclick = async () => {
        try {
          await navigator.clipboard.writeText(data.upgrade_command || "");
          toast("已复制升级命令");
        } catch {
          toast("复制失败，请手动选择命令复制");
        }
      };
    }

    const checkBtn = $("#upgrade-check-btn", body);
    if (checkBtn) {
      checkBtn.onclick = async () => {
        checkBtn.disabled = true;
        checkBtn.textContent = "检查中…";
        try {
          const updated = await request("/api/action/upgrade_check", {});
          onStateChange?.(updated);
          renderDialog(updated);
        } catch (err) {
          toast(err.message || "检查更新失败");
          checkBtn.disabled = false;
          checkBtn.textContent = "检查更新";
        }
      };
    }

    const channelSelect = $("#upgrade-channel-select", body);
    if (channelSelect) {
      channelSelect.onchange = async () => {
        try {
          const updated = await request("/api/action/upgrade_settings", { channel: channelSelect.value });
          const refreshed = await request("/api/action/upgrade_check", {});
          onStateChange?.(refreshed || updated);
          renderDialog(refreshed || updated);
        } catch (err) {
          toast(err.message || "保存更新渠道失败");
        }
      };
    }

    const autoToggle = $("#upgrade-auto-toggle", body);
    if (autoToggle) {
      autoToggle.onchange = async () => {
        try {
          const updated = await request("/api/action/upgrade_settings", { auto_upgrade: autoToggle.checked });
          onStateChange?.(updated);
          renderDialog(updated);
        } catch (err) {
          toast(err.message || "保存自动升级设置失败");
        }
      };
    }

    const startButton = $("#upgrade-start-btn", body);
    if (startButton) {
      startButton.onclick = async () => {
        startButton.disabled = true;
        startButton.textContent = "正在启动升级…";
        try {
          let initialPid = null;
          try {
            const pre = await request("/api/health");
            initialPid = pre?.pid ?? null;
          } catch { /* best-effort PID capture */ }
          const result = await request("/api/action/upgrade_start", {
            version: data.latest_version,
            channel: data.channel,
          });
          upgrading = Boolean(result.started);
          onStateChange?.(result);
          renderDialog(result);
          if (result.started) startPolling(data.latest_version, initialPid);
        } catch (err) {
          toast(err.message || "启动升级失败");
          startButton.disabled = false;
          startButton.textContent = `立即升级到 v${data.latest_version}`;
        }
      };
    }
  }

  function startPolling(targetVersion, initialPid = null) {
    stopPolling();
    const expected = targetVersion ? targetVersion.replace(/^v/, "") : null;
    pollTimer = setInterval(async () => {
      try {
        const health = await fetch("/api/health", { cache: "no-store" });
        if (health.ok) {
          const info = await health.json();
          const actual = info.version ? String(info.version).replace(/^v/, "") : null;
          if (expected && actual && actual === expected && (initialPid == null || info.pid !== initialPid)) {
            stopPolling();
            upgrading = false;
            toast(`已升级至 v${actual}，即将刷新页面`);
            setTimeout(() => location.reload(), 800);
            return;
          }
        }
        const status = await request("/api/console/upgrade");
        onStateChange?.(status);
        renderDialog(status);
        const st = status.progress?.state;
        if (st && !isUpgradeActive(st)) {
          stopPolling();
          upgrading = false;
          if (st === "succeeded") {
            toast("升级完成，即将刷新页面");
            setTimeout(() => location.reload(), 800);
          }
        }
      } catch {
        // Temporary disconnect during service restart is expected while upgrading.
        const banner = $("#upgrade-status-banner", body);
        if (banner) banner.textContent = "服务重启中，正在等待新版本恢复…";
      }
    }, 1500);
  }

  async function open() {
    if (!dialog.open) dialog.showModal();
    renderMarkup(body, '<p class="panel-note">正在读取版本信息…</p>');
    try {
      const data = await request("/api/console/upgrade");
      onStateChange?.(data);
      renderDialog(data);
      if (isUpgradeActive(data.progress?.state)) {
        upgrading = true;
        startPolling(data.progress?.target_version);
      }
    } catch (err) {
      renderMarkup(body, `<div class="callout error-callout">${esc(err.message || "无法读取版本信息")}</div>`);
    }
  }

  const closeBtn = $("#close-upgrade");
  if (closeBtn) closeBtn.onclick = () => {
    stopPolling();
    dialog.close();
  };
  dialog.addEventListener("close", () => {
    if (!upgrading) stopPolling();
  });

  return {
    open,
    isUpgrading: () => upgrading || isUpgradeActive(current?.progress?.state),
  };
}
