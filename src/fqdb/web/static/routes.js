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
  query: { title: "查询", render: page("query"), scope: "identity" },
  downloads: { title: "传输", render: page("downloads"), tab: "下载任务", catalogAction: true },
  schedules: {
    title: "定时任务",
    render: page("schedules"),
    parent: "downloads",
    tab: "定时任务",
  },
  jobs: {
    title: "后台作业",
    render: page("jobs"),
    parent: "downloads",
    tab: "后台作业",
  },
  settings: { title: "设置", render: page("settings") },
};

export function sectionTabs(section) {
  return Object.entries(routes).filter(
    ([name, route]) => route.tab && (route.parent || name) === section,
  );
}
