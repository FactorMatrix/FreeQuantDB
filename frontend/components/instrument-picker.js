import { renderMarkup } from "../vue-workbench.js";
import { $, esc } from "../ui.js";

const visibleLimit = 30;

function segment(input) {
  const value = input.value;
  const caret = input.selectionStart ?? value.length;
  const leading = value.slice(0, caret);
  const start = Math.max(leading.lastIndexOf(","), leading.lastIndexOf("，")) + 1;
  const next = value.slice(caret).search(/[,，]/);
  const end = next < 0 ? value.length : caret + next;
  return { start, end, text: value.slice(start, end).trim() };
}

export function bindInstrumentPicker(root, initialSymbols, fetchSymbols) {
  const input = $("input", root);
  const trigger = $("#query-instrument-toggle", root);
  const popup = $(".query-instrument-popup", root);
  const list = $("#query-instrument-options", root);
  const status = $(".query-instrument-status", root);
  let codes = new Set(initialSymbols);
  let options = [];
  let active = -1;
  let showAll = false;
  let loading = false;
  let loaded = false;
  let failed = false;

  function setActive(index, scroll = false) {
    list.children[active]?.setAttribute("aria-selected", "false");
    active = index;
    const option = list.children[active];
    if (option) {
      option.setAttribute("aria-selected", "true");
      input.setAttribute("aria-activedescendant", option.id);
      if (scroll) option.scrollIntoView({ block: "nearest" });
    } else {
      input.removeAttribute("aria-activedescendant");
    }
  }

  function render() {
    const needle = showAll ? "" : segment(input).text.toUpperCase();
    const prefix = [];
    const contains = [];
    for (const symbol of codes) {
      const code = symbol.toUpperCase();
      if (code.startsWith(needle)) prefix.push(symbol);
      else if (code.includes(needle)) contains.push(symbol);
    }
    const previouslyActive = options[active];
    options = [...prefix, ...contains].slice(0, visibleLimit);
    renderMarkup(list, options.map((symbol, index) =>
      `<li id="query-instrument-option-${index}" role="option" aria-selected="false" data-index="${index}">${esc(symbol)}</li>`,
    ).join(""));
    list.hidden = !options.length;
    setActive(options.indexOf(previouslyActive));

    let message = "";
    if (loading) message = "正在读取本地标的…";
    else if (failed) message = "暂时无法读取标的列表，可手动输入代码";
    else if (!codes.size) message = "暂无可选标的，可手动输入代码";
    else if (!options.length) message = "没有匹配的标的";
    else if (prefix.length + contains.length > visibleLimit) message = "继续输入代码可缩小范围";
    status.textContent = message;
    status.hidden = !message;
  }

  async function load() {
    if (loaded || loading) return;
    loading = true;
    failed = false;
    try {
      const { symbols } = await fetchSymbols();
      codes = new Set(symbols);
      loaded = true;
    } catch (error) {
      failed = error.name !== "AbortError";
    } finally {
      loading = false;
      if (root.isConnected && !popup.hidden) render();
    }
  }

  function setOpen(open) {
    popup.hidden = !open;
    input.setAttribute("aria-expanded", String(open));
    trigger.setAttribute("aria-expanded", String(open));
    trigger.setAttribute("aria-label", open ? "收起标的列表" : "展开标的列表");
    if (!open) setActive(-1);
  }

  function open(all) {
    const wasClosed = popup.hidden;
    showAll = all;
    setOpen(true);
    if (wasClosed) void load();
    render();
  }

  function choose(symbol) {
    const { start, end } = segment(input);
    input.setRangeText(symbol, start, end, "end");
    setOpen(false);
    input.focus();
  }

  input.addEventListener("focus", () => open(true));
  input.addEventListener("click", () => {
    if (popup.hidden) open(true);
  });
  input.addEventListener("input", (event) => {
    if (event.isComposing) return;
    if (!input.value.trim()) {
      setOpen(false);
      return;
    }
    setActive(-1);
    open(false);
  });
  input.addEventListener("keydown", (event) => {
    if (event.isComposing) return;
    if (event.key === "Escape" && !popup.hidden) {
      event.preventDefault();
      setOpen(false);
      return;
    }
    if (event.key === "Enter" && !popup.hidden && options[active]) {
      event.preventDefault();
      choose(options[active]);
      return;
    }
    if (event.key !== "ArrowDown" && event.key !== "ArrowUp") return;
    event.preventDefault();
    if (popup.hidden) open(false);
    if (!options.length) return;
    const index = event.key === "ArrowDown"
      ? Math.min(active + 1, options.length - 1)
      : active < 0 ? options.length - 1 : Math.max(active - 1, 0);
    setActive(index, true);
  });
  trigger.addEventListener("mousedown", (event) => event.preventDefault());
  trigger.addEventListener("click", () => {
    const expand = popup.hidden;
    input.focus();
    if (expand) open(true);
    else setOpen(false);
  });
  list.addEventListener("mousedown", (event) => event.preventDefault());
  list.addEventListener("click", (event) => {
    const option = event.target.closest("[role=option]");
    if (option) choose(options[Number(option.dataset.index)]);
  });
  root.addEventListener("focusout", (event) => {
    if (!root.contains(event.relatedTarget)) setOpen(false);
  });

  function canonical(code) {
    if (codes.has(code)) return code;
    const uppercase = code.toUpperCase();
    let match;
    for (const symbol of codes) {
      if (symbol.toUpperCase() !== uppercase) continue;
      if (match) return code;
      match = symbol;
    }
    return match ?? code;
  }

  return () => input.value.split(/[,，]/).map((code) => code.trim()).filter(Boolean).map(canonical);
}
