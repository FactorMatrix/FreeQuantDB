import { $, esc, scopeLabel } from "../ui.js";

// Page-local scope controls keep filters next to the action they affect.
export function scopeControls(ctx, id, dates = false) {
  const selected = ctx.selection(),
    range = ctx.scope();
  const choices = ctx.summary.datasets
    .map((row) => `<option value="${esc(row.scope)}"${row.scope === selected.scope ? " selected" : ""}>${esc(scopeLabel(row))}</option>`)
    .join("");
  return `<div class="form-row local-scope" data-scope="${id}"><label>数据集<select id="${id}-scope" aria-label="数据集">${choices}</select></label>${dates ? `<label>开始日期<input id="${id}-start" type="date" value="${esc(range.start_date || "")}"></label><label>结束日期<input id="${id}-end" type="date" value="${esc(range.end_date || "")}"></label>` : ""}</div>`;
}
export function bindScope(ctx, id, dates = false) {
  $(`#${id}-scope`).onchange = (e) => {
    ctx.setSelection("", "", e.target.value);
    ctx.render();
  };
  if (dates)
    for (const side of ["start", "end"])
      $(`#${id}-${side}`).onchange = () => {
        ctx.setRange($(`#${id}-start`).value, $(`#${id}-end`).value);
      };
}
