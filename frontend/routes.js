import { overview } from "./pages/overview.js";

const page = (load, name) => async (ctx) => {
  const render = (await load())[name];
  if (ctx.live()) await render(ctx);
};

export const routes = {
  overview: { title: "看板", render: overview, catalogAction: true },
  datasets: { title: "数据集", render: page(() => import("./pages/datasets.js"), "datasets"), catalogAction: true },
  detail: {
    title: "数据集详情",
    render: page(() => import("./pages/dataset-detail.js"), "detail"),
    parent: "datasets",
    catalogAction: true,
    headingAction: "← 返回数据集",
  },
  query: { title: "查询", render: page(() => import("./pages/query.js"), "query") },
  jobs: { title: "下载管理", render: page(() => import("./pages/jobs.js"), "jobs") },
  settings: { title: "设置", render: page(() => import("./pages/settings.js"), "settings") },
};
