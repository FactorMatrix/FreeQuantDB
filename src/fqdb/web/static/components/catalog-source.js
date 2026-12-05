import { $, $$, esc, num, table } from "../ui.js";

const officialSource = "https://raw.githubusercontent.com/FactorMatrix/FreeQuantDB/main/catalog/index.json";

export async function mountCatalogSource(ctx, panel, onSettings) {
  const status = $("#catalog-source-status", panel);
  const body = $(".panel-body", panel);
  status.textContent = "正在读取…";
  let result;
  try {
    result = await ctx.api("settings");
  } catch {
    if (!ctx.live()) return;
    status.textContent = "目录设置读取失败";
    body.innerHTML = '<button type="button" class="button">重新读取</button>';
    $("button", body).onclick = (event) => {
      event.currentTarget.disabled = true;
      ctx.run(() => mountCatalogSource(ctx, panel, onSettings));
    };
    return;
  }
  if (!ctx.live()) return;
  const sources = result.settings.sources;
  onSettings?.(result);
  const mirrors = sources.map((source, index) => ({ source, first: index === 0 }));
  body.innerHTML = `<form id="source-form" class="form-row">
        <input name="source" aria-label="数据源地址" required spellcheck="false"
          placeholder="本地目录或 HTTP(S) 地址" value="${esc(sources[0] ?? officialSource)}">
        <button type="button" class="button" id="catalog-source-default">填入 GitHub 默认地址</button>
        <button class="button button-primary" type="submit">验证并设为默认</button>
      </form>
      <details class="advanced" id="catalog-source-advanced"><summary>镜像管理与本地导入</summary>
        ${table([
          { title: "镜像地址", render: (r) => esc(r.source) },
          { title: "顺序", render: (r) => r.first ? "当前数据源" : "备用镜像" },
          { title: "操作", render: (r) => `<button type="button" class="text-link" data-remove-source="${esc(r.source)}">移除</button>` },
        ], mirrors, "没有自定义镜像")}
        <form id="catalog-import-form" class="form-row">
          <label>本地路径<input name="source" required placeholder="catalog 目录或本地 JSON 文件"></label>
          <label>目录内相对路径<input name="relative" placeholder="仅单个包说明需要填写"></label>
          <button class="button">导入说明</button>
        </form>
      </details>`;
  const form = $("#source-form", panel);
  const field = form.elements.source;
  const github = $("#catalog-source-default", panel);
  const saved = sources[0] ?? officialSource;
  const updateStatus = () => {
    status.textContent = field.value.trim() !== saved ? "尚未保存"
      : sources.length ? "已设为默认" : "当前数据源为 GitHub 官方目录。";
  };
  updateStatus();
  field.oninput = updateStatus;
  github.onclick = () => {
    field.value = officialSource;
    updateStatus();
    field.focus();
  };
  form.onsubmit = (event) => {
    event.preventDefault();
    const submit = form.querySelector("[type=submit]");
    if (submit.disabled) return;
    const source = field.value.trim();
    submit.disabled = github.disabled = field.disabled = true;
    status.textContent = "正在验证并同步目录…";
    ctx.run(async () => {
      try {
        await ctx.act("source", { source });
        if (!ctx.live()) return;
        await ctx.reloadSummary();
        if (!ctx.live()) return;
        await ctx.render();
        ctx.toast("目录已同步并设为默认");
      } finally {
        submit.disabled = github.disabled = field.disabled = false;
        updateStatus();
      }
    });
  };
  $$("[data-remove-source]", panel).forEach((button) => {
    button.onclick = () => ctx.run(async () => {
      button.disabled = true;
      try {
        await ctx.act("source_remove", { source: button.dataset.removeSource });
        if (ctx.live()) await ctx.render();
      } finally {
        button.disabled = false;
      }
    });
  });
  $("#catalog-import-form", panel).onsubmit = (event) => {
    event.preventDefault();
    const form = event.currentTarget;
    const submit = form.querySelector("button");
    if (submit.disabled) return;
    const args = Object.fromEntries(new FormData(form));
    if (!args.relative) delete args.relative;
    submit.disabled = true;
    ctx.run(async () => {
      try {
        const result = await ctx.act("catalog_import", args);
        if (!ctx.live()) return;
        await ctx.reloadSummary();
        if (ctx.live()) await ctx.render();
        ctx.toast(`已导入 ${num(result.imported.length)} 个目录项`);
      } finally {
        submit.disabled = false;
      }
    });
  };
}
