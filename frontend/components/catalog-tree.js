import { h, nextTick, renderContent, shallowReactive } from "../vue-workbench.js";
import { breadcrumbItems, scopeOfRow } from "../ui.js";

let treeId = 0;

export function matchesCatalogScope(row, path) {
  const scope = scopeOfRow(row);
  return !path || scope === path || scope.startsWith(`${path}/`);
}

export function buildCatalogTree(rows) {
  const roots = new Map();
  for (const row of rows) {
    const scope = scopeOfRow(row);
    const items = breadcrumbItems(row, scope);
    if (!items.length) continue;
    let branch = roots;
    for (let i = 0; i < items.length; i++) {
      const { path, name, label } = items[i];
      const isDataset = i === items.length - 1;
      if (!branch.has(name)) {
        branch.set(name, { label, name, path, depth: i + 1, children: new Map(), row: isDataset ? row : null });
      }
      const node = branch.get(name);
      if (node.label === name && label !== name) node.label = label;
      if (isDataset) node.row = row;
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
    for (const { path, row, children } of branch.values()) {
      ids.set(path, `${prefix}-${ids.size + 1}`);
      if (!leavesOnly || row || !children.size) choices.add(path);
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
    return [...branch.values()].map(({ label, path, depth, row, children }) => {
      const expandable = children.size > 0;
      const expanded = state.expanded.has(path);
      const id = ids.get(path);
      const selectable = choices.has(path);
      return h("li", { key: path, "data-catalog-depth": depth, "data-catalog-dataset": row ? "true" : "false" }, [
        h("div", { class: "catalog-filter-item" }, [
          expandable && h("button", {
            type: "button",
            class: ["catalog-filter-toggle", { "catalog-filter-branch": leavesOnly && !row }],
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
          }, leavesOnly && !row ? h("span", label) : null),
          selectable && choice(path, label),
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
  const selectedScope = selected.scope || [selected.dataset, selected.frequency].filter(Boolean).join("/");
  function datasetButton(node) {
    const scope = scopeOfRow(node.row);
    const dataset = node.row.dataset || scope;
    const frequency = node.row.frequency || "";
    const active = selectedScope === scope || (selected.dataset === dataset && (selected.frequency || "") === frequency);
    return h("button", {
      key: `${node.path}:dataset`,
      type: "button",
      "data-tree-scope": scope,
      "data-tree-frequency": frequency,
      "data-dataset": dataset,
      "aria-current": active ? "page" : "false",
      class: { selected: active },
      onClick: () => onSelect(dataset, frequency, scope),
    }, node.label);
  }
  function renderBranch(branch) {
    return [...branch.values()].map((node) => {
      if (node.row && node.children.size === 0) {
        return datasetButton(node);
      }
      const open = selectedScope === node.path || selectedScope.startsWith(`${node.path}/`);
      return h("details", { key: node.path, "data-tree-depth": node.depth, open }, [
        h("summary", node.label),
        h("div", { class: "catalog-branches" }, [
          node.row ? datasetButton(node) : null,
          ...renderBranch(node.children),
        ]),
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
