import { h, nextTick, renderContent, shallowReactive } from "../vue-workbench.js";
import { categoryLabel } from "../ui.js";

const levels = ["market", "asset", "data_type", "frequency"];
let treeId = 0;

export function matchesCatalogScope(row, path) {
  return !path || row.scope === path || row.scope.startsWith(`${path}/`);
}

export function buildCatalogTree(rows) {
  const roots = new Map();
  for (const row of rows) {
    let branch = roots;
    let path = "";
    for (const level of levels) {
      const part = row[level];
      const label = categoryLabel(row, level);
      path = path ? `${path}/${part}` : part;
      if (!branch.has(part)) {
        branch.set(part, { label, level, path, children: new Map(), row: level === "frequency" ? row : null });
      }
      const node = branch.get(part);
      if (node.label === part) node.label = label;
      branch = node.children;
    }
  }
  return roots;
}

export function mountCatalogTree(root, rows, selectedPath, onSelect, { leavesOnly = false } = {}) {
  const tree = buildCatalogTree(rows);
  const prefix = `catalog-filter-tree-${++treeId}`;
  const ids = new Map();
  const choices = new Set(leavesOnly ? [] : [""]);
  const state = shallowReactive({
    selected: null,
    expanded: new Set(tree.size === 1 ? tree.keys() : []),
  });
  function index(branch) {
    for (const { path, children } of branch.values()) {
      ids.set(path, `${prefix}-${ids.size + 1}`);
      if (!leavesOnly || !children.size) choices.add(path);
      index(children);
    }
  }
  index(tree);

  function select(path) {
    const selected = choices.has(path) ? path : leavesOnly ? null : "";
    state.selected = selected;
    if (!selected) return "";
    const expanded = new Set(state.expanded);
    let ancestor = "";
    for (const part of selected.split("/")) {
      ancestor = ancestor ? `${ancestor}/${part}` : part;
      expanded.add(ancestor);
    }
    state.expanded = expanded;
    if (leavesOnly) {
      nextTick(() => {
        if (state.selected !== selected) return;
        const active = root.querySelector('[data-catalog-select][aria-pressed="true"]');
        if (!active) return;
        const offset = active.getBoundingClientRect().top - root.getBoundingClientRect().top;
        if (offset < 0) root.scrollTop += offset;
        else if (offset + active.offsetHeight > root.clientHeight)
          root.scrollTop += offset + active.offsetHeight - root.clientHeight;
      });
    }
    return selected;
  }

  function choice(path, label) {
    return h("button", {
      type: "button",
      class: ["catalog-filter-choice", { "catalog-filter-root": !path }],
      "data-catalog-select": path,
      "aria-pressed": String(state.selected === path),
      onClick: () => onSelect(select(path)),
    }, label);
  }

  function renderBranch(branch) {
    return [...branch.values()].map(({ label, path, level, children }) => {
      const expandable = children.size > 0;
      const expanded = state.expanded.has(path);
      const id = ids.get(path);
      return h("li", { key: path, "data-catalog-level": level }, [
        h("div", { class: "catalog-filter-item" }, [
          expandable && h("button", {
            type: "button",
            class: ["catalog-filter-toggle", { "catalog-filter-branch": leavesOnly }],
            "data-catalog-toggle": path,
            "aria-label": `${expanded ? "收起" : "展开"} ${label}`,
            "aria-controls": id,
            "aria-expanded": String(expanded),
            onClick: () => {
              const next = new Set(state.expanded);
              if (state.expanded.has(path)) next.delete(path);
              else next.add(path);
              state.expanded = next;
            },
          }, leavesOnly ? h("span", label) : null),
          choices.has(path) && choice(path, label),
        ]),
        expandable && h("ul", { id, "data-catalog-children": path, hidden: !expanded }, renderBranch(children)),
      ]);
    });
  }

  select(selectedPath);
  const CatalogFilterTree = {
    name: "CatalogFilterTree",
    setup: () => () => [
      h("div", { class: "catalog-filter-title" }, "数据目录"),
      !leavesOnly && choice("", "全部数据"),
      h("ul", renderBranch(tree)),
    ],
  };
  root.classList.add("catalog-filter-tree");
  renderContent(root, [h(CatalogFilterTree)], "catalog-filter-tree");
  return { select };
}

export function mountDetailTree(root, rows, selected, onSelect) {
  function renderBranch(branch) {
    return [...branch.values()].map((node) => {
      if (node.row) {
        const { dataset, frequency } = node.row;
        const active = selected.dataset === dataset && selected.frequency === frequency;
        return h("button", {
          key: node.path,
          type: "button",
          "data-tree-frequency": frequency,
          "data-dataset": dataset,
          "aria-current": active ? "page" : "false",
          class: { selected: active },
          onClick: () => onSelect(dataset, frequency),
        }, node.label);
      }
      const open = selected.dataset === node.path || selected.dataset.startsWith(`${node.path}/`);
      return h("details", { key: node.path, "data-tree-level": node.level, open }, [
        h("summary", node.label),
        h("div", { class: "catalog-branches" }, renderBranch(node.children)),
      ]);
    });
  }
  const DetailCatalogTree = {
    name: "DetailCatalogTree",
    setup: () => () => [
      h("div", { class: "tree-title" }, "数据目录"),
      ...renderBranch(buildCatalogTree(rows)),
    ],
  };
  renderContent(root, [h(DetailCatalogTree)], "detail-catalog-tree");
}
