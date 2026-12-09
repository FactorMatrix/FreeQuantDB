import { renderMarkup } from "../vue-workbench.js";
import {
  $,
  $$,
  esc,
  pill,
  table,
} from "../ui.js";
import { mountCatalogSource } from "../components/catalog-source.js";
import { bindEasyTierSeed, bindEasyTierSettings } from "../components/easytier-settings.js";
import { bindStorageSettings } from "../components/storage-settings.js";
import { mountSubscriptionDialog } from "../components/subscriptions.js";

const tabs = [
  ["transfer", "任务参数"],
  ["sources", "磁力链接源"],
  ["nodes", "下载节点"],
  ["easytier", "EasyTier"],
  ["storage", "存储"],
];

export async function settings(ctx) {
  const requested = ctx.routeParams.get("tab") || ctx.state.settingsTab;
  const selected = tabs.some(([key]) => key === requested) ? requested : "transfer";
  ctx.state.settingsTab = selected;
  const r = selected === "sources" ? null : await ctx.api("settings");
  if (!ctx.live()) return;
  const cfg = r?.settings;
  renderMarkup($("#view"), `
    <nav class="detail-tabs tabs" id="settings-tabs" aria-label="设置分类">${tabs
      .map(
        ([k, t]) =>
          `<button type="button" data-settings-tab="${k}" class="tab${k === selected ? " active" : ""}" aria-selected="${k === selected}">${t}</button>`,
      )
      .join("")}</nav>
    <section class="panel" data-settings-section="transfer" ${selected === "transfer" ? "" : "hidden"}><div class="panel-header"><h2>任务参数</h2></div><div class="panel-body"><form id="settings-form" class="form-grid">${[
      ["max_active", "并发下载数", 1],
      ["connections_limit", "连接上限", 1],
      ["peer_timeout", "停滞超时（秒）", 1],
      ["max_retries", "失败重试次数", 0],
    ]
      .map(
        ([k, t, min]) =>
          `<label>${t}<input name="${k}" type="number" value="${cfg?.[k] ?? ""}" min="${min}"></label>`,
      )
      .join(
        "",
      )}<div class="full action-row"><button class="button button-primary">保存设置</button></div></form></div></section>
    <section class="panel catalog-source" data-settings-section="sources" ${selected === "sources" ? "" : "hidden"} aria-labelledby="catalog-source-title">
      <div class="panel-header"><h2 id="catalog-source-title">磁力链接源</h2><div class="action-row">
        <span class="panel-meta" id="catalog-source-status" role="status"></span>
        <button class="button button-small button-primary" id="catalog-source-add" type="button" disabled>添加来源</button></div></div>
      <div class="panel-body"></div>
      <div class="catalog-source-tools" hidden>
        <button class="text-link" id="catalog-schedule" type="button" disabled>定时同步目录</button>
      </div>
    </section>
    <section class="panel" data-settings-section="nodes" ${selected === "nodes" ? "" : "hidden"}>
      <div class="panel-header"><h2>下载节点</h2><span class="panel-meta">自动发现${cfg?.discovery ? "已开启" : "已关闭"}</span></div>
      <div id="peer-nodes"></div>
      <div class="panel-body"><form id="peer-node-form" class="form-grid">
        <label>下载节点 IP<input name="ip" required placeholder="IPv4 / IPv6"></label>
        <label>端口<input name="port" type="number" min="1" max="65535" required></label>
        <label>备注<input name="note" maxlength="240"></label>
        <label>状态<select name="enabled"><option value="true">启用</option><option value="false">停用</option></select></label>
        <div class="full action-row"><button class="button" id="peer-node-save">添加下载节点</button><button class="button" type="button" id="peer-node-reset" hidden>取消编辑</button></div>
      </form></div>
    </section>
    <section class="panel" data-settings-section="easytier" ${selected === "easytier" ? "" : "hidden"}>
      <div class="panel-header"><h2>EasyTier 组网</h2><span class="panel-meta" id="easytier-state"></span></div>
      <div class="panel-body"><p class="panel-note">正在读取本地配置…</p></div>
    </section>
    <section class="panel" data-settings-section="storage" ${selected === "storage" ? "" : "hidden"}><div class="panel-header"><h2>数据位置</h2></div><div class="panel-body"></div></section>
    <dialog id="subscription-editor" class="drawer" aria-labelledby="subscription-title"></dialog>`);
  $$("[data-settings-tab]").forEach((b) => {
    b.onclick = () => {
      if (b.dataset.settingsTab !== selected) ctx.navigate("settings", { tab: b.dataset.settingsTab });
    };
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
    renderMarkup($("#peer-nodes"), table(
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
    ));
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
  if (selected === "sources") {
    const schedule = $("#catalog-schedule");
    let autoOpenSchedule = ctx.routeChanged && ctx.routeParams.get("schedule") === "1";
    const subscription = mountSubscriptionDialog(ctx, $("#subscription-editor"), async () => {
      updateSchedule(await ctx.api("settings"));
    });
    function updateSchedule(result) {
      if (!ctx.live()) return;
      subscription.update(result.subscriptions, result.settings.sources[0] ?? result.default_catalog_source);
      schedule.disabled = false;
      if (autoOpenSchedule) {
        autoOpenSchedule = false;
        subscription.open(null, schedule);
      }
    }
    schedule.onclick = () => subscription.open(null, schedule);
    ctx.run(() => mountCatalogSource(ctx, $(".catalog-source"), updateSchedule));
  } else if (selected === "storage") {
    await bindStorageSettings(ctx, $('[data-settings-section="storage"]'))();
  } else if (selected === "easytier") {
    const panel = $('[data-settings-section="easytier"]');
    if (r.easytier_can_manage_seed === true) {
      await bindEasyTierSeed(ctx, panel, true);
    } else if (r.easytier_can_manage === false) {
      const { container } = await ctx.request("/api/health");
      if (!ctx.live()) return;
      if (container) await bindEasyTierSeed(ctx, panel, false);
      else $(".panel-body", panel).textContent = "请在宿主机的本机工作台管理 EasyTier。";
    } else {
      await bindEasyTierSettings(ctx, panel, {
        canJoin: r.easytier_can_join_public === true,
        canHost: r.easytier_can_host === true,
        canIsolate: r.easytier_can_isolate === true,
      });
    }
  } else if (selected === "nodes") {
    await nodes(cfg.peer_nodes);
    ctx.poll = () => nodes();
  }
}
