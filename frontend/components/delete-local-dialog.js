import { renderContent, renderMarkup } from "../vue-workbench.js";
import { $, $$, bytes, categoryLabel, datasetLabel, esc, num, packageKind, packagePeriod } from "../ui.js";

const packageLabel = (item) => `${packagePeriod(item)} ${packageKind(item)}`;

export function mountDeleteLocalDialog(ctx, dialog, onDelete) {
  let trigger;
  dialog.onclose = () => { if (!dialog.open && trigger?.isConnected) trigger.focus({ preventScroll: true }); };

  return (row, opener) => {
    trigger = opener;
    const scope = { dataset: row.dataset, frequency: row.frequency };
    const automatic = row.subscription?.body.enabled !== false && row.subscription?.body.download;
    renderMarkup(dialog, `
      <div class="drawer-top">
        <h2 id="delete-local-title">删除本地数据</h2>
        <button class="button" id="delete-local-close" type="button">关闭</button>
      </div>
      <div class="panel-body">
        <h3>${esc(datasetLabel(row))} · ${esc(categoryLabel(row, "frequency"))}</h3>
        <p id="delete-local-description">勾选要从本机删除的数据包。同一时期的本地旧版本也会删除，需要时可重新下载。</p>
        ${automatic ? '<p class="muted">此数据集已启用自动下载订阅，后续检查时可能再次下载。</p>' : ""}
        <form id="delete-local-form" aria-describedby="delete-local-description">
          <div id="delete-local-packages"><p role="status" class="muted">正在读取本地数据包…</p></div>
          <p id="delete-local-error" class="error-callout" role="alert" hidden></p>
          <div class="action-row delete-local-actions">
            <span id="delete-local-selection" class="panel-meta" aria-live="polite"></span>
            <button class="button button-danger" id="delete-local-confirm" type="submit" disabled>确认删除</button>
          </div>
        </form>
      </div>`);
    const form = $("#delete-local-form", dialog);
    const panel = $("#delete-local-packages", form);
    const error = $("#delete-local-error", form);
    const close = $("#delete-local-close", dialog);
    const confirm = $("#delete-local-confirm", form);
    const selection = $("#delete-local-selection", form);
    let items = new Map();
    let deleting = false;
    const live = () => ctx.live() && dialog.open && form.isConnected;
    const packages = () => $$("input[name=package]", panel);
    const selected = () => packages().filter((input) => input.checked).map((input) => items.get(input.value));

    function showError(failure) {
      error.textContent = failure.message;
      error.hidden = false;
    }

    function updateSelection() {
      const chosen = selected();
      const all = $("#delete-local-select-all", panel);
      if (all) {
        all.checked = chosen.length === items.size;
        all.indeterminate = chosen.length > 0 && !all.checked;
      }
      selection.textContent = items.size ? `已选 ${num(chosen.length)} 个数据包${chosen.length
        ? ` · ${bytes(chosen.reduce((total, item) => total + item.size_bytes, 0))}` : ""}` : "";
      confirm.disabled = deleting || !chosen.length;
    }

    close.onclick = () => { if (!deleting) dialog.close(); };
    dialog.oncancel = (event) => { if (deleting) event.preventDefault(); };
    panel.onchange = (event) => {
      if (event.target.id === "delete-local-select-all") {
        packages().forEach((input) => { input.checked = event.target.checked; });
      }
      updateSelection();
    };
    form.onsubmit = (event) => {
      event.preventDefault();
      const chosen = selected();
      if (deleting || !chosen.length) return;
      deleting = close.disabled = form.inert = true;
      confirm.textContent = "正在删除…";
      error.hidden = true;
      ctx.run(async () => {
        try {
          const result = await ctx.act("local_delete", { ...scope, ids: chosen.map((item) => item.id) });
          if (!live()) return;
          dialog.close();
          const cleanup = result.cleanup_pending ? "部分文件仍被占用，关闭占用程序并重启服务后会释放空间。" : "";
          ctx.toast(`已删除 ${num(result.deleted)} 个本地数据包。${cleanup}`);
          await onDelete();
        } catch (failure) {
          if (live()) showError(failure);
          else if (ctx.live()) throw failure;
        } finally {
          deleting = close.disabled = form.inert = false;
          confirm.textContent = "确认删除";
          updateSelection();
        }
      });
    };
    dialog.showModal();
    ctx.run(async () => {
      try {
        const result = await ctx.act("local_delete_preview", scope);
        if (!live()) return;
        items = new Map(result.items.map((item) => [item.id, item]));
        renderMarkup(panel, items.size ? `<div class="table-scroll delete-local-list"><table>
          <thead><tr><th scope="col"><input type="checkbox" id="delete-local-select-all" aria-label="全选数据包"></th>
            <th scope="col">数据包</th><th scope="col">本地大小</th></tr></thead>
          <tbody>${[...items.values()].map((item) => `<tr>
            <td><input type="checkbox" name="package" value="${esc(item.id)}" aria-label="选择 ${esc(packageLabel(item))}"></td>
            <td>${esc(packageLabel(item))}${item.start_date && item.start_date !== item.end_date
              ? `<small class="scope-meta">${esc(item.start_date)} 至 ${esc(item.end_date)}</small>` : ""}</td>
            <td>${bytes(item.size_bytes)}</td></tr>`).join("")}</tbody>
          </table></div>` : '<p class="muted">暂无可删除的本地数据包。</p>');
        updateSelection();
      } catch (failure) {
        if (!live()) return;
        renderContent(panel);
        showError(failure);
      }
    });
  };
}
