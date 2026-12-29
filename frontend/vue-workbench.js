import {
  createApp, createCommentVNode, createStaticVNode, createTextVNode, Fragment, h, nextTick, render, shallowReactive, version,
} from "./vendor/vue.runtime.esm-browser.prod.js";

export { h, nextTick, shallowReactive };

export const workbench = shallowReactive({
  activePage: null,
  title: "看板",
  connection: "连接服务中",
  online: false,
  runningTasks: 0,
  updateAvailable: false,
  latestVersion: null,
  upgradeState: "idle",
  sharingNotice: false,
});

function vnode(node, shell = false) {
  if (node.nodeType === Node.TEXT_NODE) return createTextVNode(node.nodeValue);
  if (node.nodeType === Node.COMMENT_NODE) return createCommentVNode(node.nodeValue);
  const props = Object.fromEntries(Array.from(node.attributes, ({ name, value }) => [name, value]));
  if (shell) {
    if (node.id === "title") return h(node.localName, props, workbench.title);
    if (node.id === "connection") return h(node.localName, {
      ...props,
      class: [props.class, { online: workbench.online }],
      title: `${workbench.connection}（点击查看版本与更新）`,
    }, workbench.connection);
    if (node.id === "upgrade-trigger") {
      const active = ["starting", "stopping", "verifying", "installing", "restarting", "verifying_health", "rolling_back"].includes(workbench.upgradeState);
      const visible = active || workbench.updateAvailable;
      const label = active ? "升级中…" : workbench.latestVersion ? `可更新 v${workbench.latestVersion}` : "可更新";
      return h(node.localName, {
        ...props,
        hidden: !visible,
        class: [props.class, { active }],
        title: label,
      }, label);
    }
    if (node.id === "sharing-onboarding") {
      return h(
        node.localName,
        { ...props, hidden: !workbench.sharingNotice },
        Array.from(node.childNodes, (child) => vnode(child, shell)),
      );
    }
    if (node.id === "nav-task-count") return h(node.localName, {
      ...props, hidden: !workbench.runningTasks,
    }, workbench.runningTasks ? String(workbench.runningTasks) : "");
    if (props["data-page"]) {
      if (workbench.activePage) {
        const active = props["data-page"] === workbench.activePage;
        props.class = [props.class, { active }];
        props["aria-current"] = active ? "page" : "false";
      }
      props.onClick = (event) => {
        if (event.button !== 0 || event.altKey || event.ctrlKey || event.metaKey || event.shiftKey) return;
        event.preventDefault();
        if (location.hash !== props.href) location.hash = props.href;
      };
    }
  }
  return h(node.localName, props, Array.from(node.childNodes, (child) => vnode(child, shell)));
}

export function mountWorkbench(root) {
  const layout = Array.from(root.childNodes);
  createApp({
    name: "FreeQuantDBWorkbench",
    setup: () => () => layout.map((node) => vnode(node, true)),
  }).mount(root);
  root.dataset.vueVersion = version;
}

const rendered = new WeakSet();

export function renderContent(target, children = [], key = Symbol()) {
  if (!children.length) {
    if (rendered.has(target)) render(null, target);
    rendered.delete(target);
    target.replaceChildren();
    return;
  }
  if (!rendered.has(target)) {
    target.replaceChildren();
    rendered.add(target);
  }
  render(h(Fragment, { key }, children), target);
}

export function renderMarkup(target, markup) {
  // These controls bind imperatively and can change text between renders.
  if (rendered.has(target)) renderContent(target);
  const fragment = document.createDocumentFragment();
  if (markup) render(createStaticVNode(markup, 1), fragment);
  target.replaceChildren(fragment);
}

export function appendMarkup(target, markup) {
  const fragment = document.createDocumentFragment();
  renderMarkup(fragment, markup);
  target.append(fragment);
}
