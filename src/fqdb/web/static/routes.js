const page = (module, name = module) => async (ctx) => {
  const render = (await import(`./pages/${module}.js`))[name];
  if (ctx.live()) await render(ctx);
};

export const routes = {
  overview: { title: "看板", render: page("overview"), catalogAction: true },
  datasets: { title: "数据集", render: page("datasets"), catalogAction: true },
  detail: {
    title: "数据集详情",
    render: page("dataset-detail", "detail"),
    parent: "datasets",
    catalogAction: true,
    headingAction: "← 返回数据集",
  },
  query: { title: "查询", render: page("query") },
  downloads: { title: "数据订阅", render: page("downloads"), catalogAction: true },
  jobs: { title: "下载管理", render: page("jobs") },
  settings: { title: "设置", render: page("settings") },
};
