import { $$, categoryLabel, esc } from "../ui.js";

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
  const labels = new Map();
  const children = new Map();
  let branchId = 0;

  function render(branch) {
    return [...branch.values()].map((node) => {
      const { label, path, level, children: descendants } = node;
      const pathAttr = esc(path);
      const id = `${prefix}-${++branchId}`;
      const expandable = descendants.size > 0;
      labels.set(path, label);
      return `<li data-catalog-level="${level}"><div class="catalog-filter-item">
        ${expandable ? `<button type="button" class="catalog-filter-toggle${leavesOnly ? " catalog-filter-branch" : ""}" data-catalog-toggle="${pathAttr}"
          aria-label="展开 ${esc(label)}" aria-controls="${id}" aria-expanded="false">${leavesOnly ? `<span>${esc(label)}</span>` : ""}</button>` : ""}
        ${leavesOnly && expandable ? "" : `<button type="button" class="catalog-filter-choice" data-catalog-select="${pathAttr}" aria-pressed="false">${esc(label)}</button>`}
        </div>${expandable ? `<ul id="${id}" data-catalog-children="${pathAttr}" hidden>${render(descendants)}</ul>` : ""}</li>`;
    }).join("");
  }

  root.classList.add("catalog-filter-tree");
  root.innerHTML = `<div class="catalog-filter-title">数据目录</div>
    ${leavesOnly ? "" : '<button type="button" class="catalog-filter-choice catalog-filter-root" data-catalog-select="" aria-pressed="false">全部数据</button>'}
    <ul>${render(tree)}</ul>`;
  for (const list of $$("[data-catalog-children]", root)) children.set(list.dataset.catalogChildren, list);
  const choices = new Map($$("[data-catalog-select]", root).map((button) => [button.dataset.catalogSelect, button]));
  const toggles = new Map($$("[data-catalog-toggle]", root).map((button) => [button.dataset.catalogToggle, button]));
  let active;

  function expand(path, expanded) {
    const toggle = toggles.get(path);
    if (!toggle) return;
    toggle.setAttribute("aria-expanded", String(expanded));
    toggle.setAttribute("aria-label", `${expanded ? "收起" : "展开"} ${labels.get(path)}`);
    children.get(path).hidden = !expanded;
  }

  function select(path) {
    active?.setAttribute("aria-pressed", "false");
    active = choices.get(path) || choices.get("");
    if (!active) return "";
    active.setAttribute("aria-pressed", "true");
    const selected = active.dataset.catalogSelect;
    let ancestor = "";
    for (const part of selected.split("/")) {
      ancestor = ancestor ? `${ancestor}/${part}` : part;
      expand(ancestor, true);
    }
    if (leavesOnly) {
      const offset = active.getBoundingClientRect().top - root.getBoundingClientRect().top;
      if (offset < 0) root.scrollTop += offset;
      else if (offset + active.offsetHeight > root.clientHeight)
        root.scrollTop += offset + active.offsetHeight - root.clientHeight;
    }
    return selected;
  }

  if (tree.size === 1) expand(tree.keys().next().value, true);
  select(selectedPath);
  root.onclick = (event) => {
    const button = event.target.closest("[data-catalog-toggle], [data-catalog-select]");
    if (!button) return;
    if (button.hasAttribute("data-catalog-toggle")) {
      expand(button.dataset.catalogToggle, button.getAttribute("aria-expanded") === "false");
      return;
    }
    onSelect(select(button.dataset.catalogSelect));
  };
  return { select };
}
