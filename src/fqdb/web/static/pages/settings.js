import {
  $,
  $$,
  esc,
  pill,
  table,
} from "../ui.js";
import { bindEasyTierSettings } from "../components/easytier-settings.js";
import { bindStorageSettings } from "../components/storage-settings.js";

export async function settings(ctx) {
  const tab = ctx.routeParams.get("tab");
  if (tab === "sources") {
    const params = new URLSearchParams(ctx.routeParams);
    params.delete("tab");
    location.replace("#/downloads" + (params.size ? "?" + params : ""));
    return;
  }
  const r = await ctx.api("settings");
  if (!ctx.live()) return;
  const cfg = r.settings;
  $("#view").innerHTML = `
    <nav class="detail-tabs tabs" id="settings-tabs" aria-label="设置分类">${[
      ["transfer", "任务参数"],
      ["nodes", "下载节点"],
      ["easytier", "EasyTier"],
      ["storage", "存储"],
    ]
      .map(
        ([k, t]) =>
          `<button type="button" data-settings-tab="${k}" class="tab">${t}</button>`,
      )
      .join("")}</nav>
    <section class="panel" data-settings-section="transfer"><div class="panel-header"><h2>任务参数</h2></div><div class="panel-body"><form id="settings-form" class="form-grid">${[
      ["max_active", "并发下载数", 1],
      ["connections_limit", "连接上限", 1],
      ["peer_timeout", "停滞超时（秒）", 1],
      ["max_retries", "失败重试次数", 0],
    ]
      .map(
        ([k, t, min]) =>
          `<label>${t}<input name="${k}" type="number" value="${cfg[k]}" min="${min}"></label>`,
      )
      .join(
        "",
      )}<div class="full action-row"><button class="button button-primary">保存设置</button></div></form></div></section>
    <section class="panel" data-settings-section="nodes">
      <div class="panel-header"><h2>下载节点</h2><span class="panel-meta">自动发现${cfg.discovery ? "已开启" : "已关闭"}</span></div>
      <div id="peer-nodes"></div>
      <div class="panel-body"><form id="peer-node-form" class="form-grid">
        <label>下载节点 IP<input name="ip" required placeholder="IPv4 / IPv6"></label>
        <label>端口<input name="port" type="number" min="1" max="65535" required></label>
        <label>备注<input name="note" maxlength="240"></label>
        <label>状态<select name="enabled"><option value="true">启用</option><option value="false">停用</option></select></label>
        <div class="full action-row"><button class="button" id="peer-node-save">添加下载节点</button><button class="button" type="button" id="peer-node-reset" hidden>取消编辑</button></div>
      </form></div>
    </section>
    <section class="panel" data-settings-section="easytier" hidden>
      <div class="panel-header"><h2>EasyTier 组网下载</h2><span class="panel-meta" id="easytier-state"></span></div>
      <div class="panel-body"><p class="panel-note">正在读取本地配置…</p></div>
    </section>
    <section class="panel" data-settings-section="storage"><div class="panel-header"><h2>数据位置</h2></div><div class="panel-body"></div></section>`;
  const loadEasyTier = bindEasyTierSettings(ctx, $('[data-settings-section="easytier"]'));
  const loadStorage = bindStorageSettings(ctx, $('[data-settings-section="storage"]'));
  async function selectSettings(tab, snapshot) {
    ctx.state.settingsTab = tab;
    $$("[data-settings-tab]").forEach((b) => {
      b.classList.toggle("active", b.dataset.settingsTab === tab);
      b.setAttribute("aria-selected", String(b.dataset.settingsTab === tab));
    });
    $$("[data-settings-section]").forEach((panel) => {
      panel.hidden = panel.dataset.settingsSection !== tab;
    });
    if (tab === "storage") await loadStorage();
    if (tab === "nodes") await nodes(snapshot?.settings.peer_nodes);
    if (tab === "easytier") await loadEasyTier();
  }
  $$("[data-settings-tab]").forEach((b) => {
    b.onclick = () => ctx.run(() => selectSettings(b.dataset.settingsTab));
  });
  const nodeForm = $("#peer-node-form");
  let nodeRows = [];
  function resetNode() {
    nodeForm.reset();
    nodeForm.elements.ip.readOnly = false;
    nodeForm.elements.port.readOnly = false;
    $("#peer-node-save").textContent = "添加下载节点";
    $("#peer-node-reset").hidden = true;
  }
  async function nodes(initial) {
    const rows = initial ?? (await ctx.act("peers_list")).nodes;
    if (!ctx.live()) return;
    nodeRows = rows;
    $("#peer-nodes").innerHTML = table(
      [
        {
          title: "下载节点",
          render: (n) =>
            `<code>${esc(n.ip.includes(":") ? "[" + n.ip + "]" : n.ip)}:${esc(n.port)}</code>`,
        },
        {
          title: "状态",
          render: (n) =>
            pill(
              n.enabled ? "queued" : "paused",
              n.enabled ? "后续连接已启用" : "已停用",
            ),
        },
        { title: "备注", key: "note" },
        {
          title: "操作",
          render: (n) =>
            `<div class="row-actions"><button type="button" class="text-link" data-node-op="edit" data-node-index="${nodeRows.indexOf(n)}">编辑</button><button type="button" class="text-link" data-node-op="toggle" data-node-index="${nodeRows.indexOf(n)}">${n.enabled ? "停用" : "启用"}</button><button type="button" class="text-link" data-node-op="remove" data-node-index="${nodeRows.indexOf(n)}">删除</button></div>`,
        },
      ],
      nodeRows,
      "暂无下载节点",
    );
  }
  $("#peer-nodes").onclick = (e) => {
    const button = e.target.closest("[data-node-op]");
    if (!button) return;
    const node = nodeRows[Number(button.dataset.nodeIndex)];
    if (!node) return;
    if (button.dataset.nodeOp === "edit") {
      for (const field of ["ip", "port", "enabled", "note"])
        nodeForm.elements[field].value = String(node[field] ?? "");
      nodeForm.elements.ip.readOnly = true;
      nodeForm.elements.port.readOnly = true;
      $("#peer-node-save").textContent = "保存下载节点";
      $("#peer-node-reset").hidden = false;
      nodeForm.elements.note.focus();
      return;
    }
    ctx.run(async () => {
      await ctx.act(
        button.dataset.nodeOp === "remove" ? "peers_remove" : "peers_enable",
        { ip: node.ip, port: node.port, enabled: !node.enabled },
      );
      resetNode();
      await nodes();
      ctx.toast("下载节点已更新。");
    });
  };
  nodeForm.onsubmit = (e) => {
    e.preventDefault();
    ctx.run(async () => {
      const v = new FormData(nodeForm);
      await ctx.act("peers_add", {
        ip: String(v.get("ip")).trim(),
        port: Number(v.get("port")),
        enabled: v.get("enabled") === "true",
        note: v.get("note") || "",
      });
      resetNode();
      await nodes();
      ctx.toast("下载节点已保存。");
    });
  };
  $("#peer-node-reset").onclick = resetNode;
  $("#settings-form").onsubmit = (e) => {
    e.preventDefault();
    ctx.run(async () => {
      await ctx.act(
        "settings",
        Object.fromEntries(
          [...new FormData(e.target)].map(([k, v]) => [k, Number(v)]),
        ),
      );
      ctx.toast("任务参数已保存。");
    });
  };
  const selected = ctx.routeChanged && tab ? tab : ctx.state.settingsTab;
  const available = $$("[data-settings-tab]").some((button) => button.dataset.settingsTab === selected);
  await selectSettings(available ? selected : "transfer", r);
  ctx.poll = async () => {
    if (ctx.state.settingsTab === "nodes") await nodes();
  };
}
