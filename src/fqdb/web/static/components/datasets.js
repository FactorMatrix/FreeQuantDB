import { $$, esc, num, bytes, pill, human, datasetLabel } from "../ui.js";

const referenceTiers = new Map([
  ["instrument", "L0 基础参考"],
  ["finance", "L3 基本面"],
  ["financial", "L3 基本面"],
  ["constituents", "L5 结构行业"],
]);
const priceAssets = new Set(["stock", "index", "etf", "lof", "fund", "spot"]);
const derivativeAssets = new Set(["future", "option", "contract"]);

export function datasetTier({ asset, data_type }) {
  if (data_type === "base") {
    if (derivativeAssets.has(asset)) return "L9 衍生品";
    if (priceAssets.has(asset)) return "L1 行情";
  }
  return referenceTiers.get(data_type) || "未分类";
}

const dsLink = (row) =>
  `<button class="text-link" type="button" data-open-dataset="${esc(row.dataset)}" data-frequency="${esc(row.frequency)}">${esc(datasetLabel(row))}</button><span class="cell-sub">${esc(row.dataset)} · ${esc(human(row.frequency))}</span>`;
export const datasetCols = [
  { title: "数据集", render: dsLink },
  { title: "数据层", render: datasetTier },
  { title: "状态", render: (r) => pill(r.status) },
  { title: "本地 / 目录", render: (r) => `${num(r.local)} / ${num(r.published)}`, n: true },
  { title: "目录日期范围", render: (r) => `${esc(r.start_date || "—")} — ${esc(r.end_date || "—")}` },
  { title: "目录行数", render: (r) => num(r.published_rows), n: true },
  { title: "标的数", render: (r) => r.published_instruments == null && r.published > 1 ? "见单包" : num(r.published_instruments), n: true },
  { title: "本地体积", render: (r) => bytes(r.bytes), n: true },
];

export function bindDatasetLinks(ctx, root = document) {
  $$("[data-open-dataset]", root).forEach(
    (button) => (button.onclick = () => ctx.navigate("detail", {
      dataset: button.dataset.openDataset, frequency: button.dataset.frequency, tab: "coverage",
    })),
  );
}
