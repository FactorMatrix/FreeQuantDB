(() => {
  const key = "fqdb:theme";
  const root = document.documentElement;
  const system = window.matchMedia("(prefers-color-scheme: dark)");
  let preference;
  try {
    preference = localStorage.getItem(key);
  } catch {
    // The appearance control also works when browser storage is unavailable.
  }
  if (preference !== "light" && preference !== "dark") preference = null;

  let button;
  function apply() {
    const theme = preference || (system.matches ? "dark" : "light");
    root.dataset.theme = theme;
    if (!button) return;
    const toLight = theme === "dark";
    const action = toLight ? "切换到浅色" : "切换到深色";
    const icon = toLight ? "sun" : "moon";
    button.querySelector(".theme-toggle-label").textContent = action;
    button.querySelector("use").setAttribute("href", `/static/icons.svg#${icon}`);
    button.setAttribute("aria-label", action);
    button.title = action;
  }

  apply();
  system.addEventListener("change", () => {
    if (!preference) apply();
  });
  document.addEventListener("DOMContentLoaded", () => {
    button = document.getElementById("theme-toggle");
    apply();
    button.hidden = false;
    button.addEventListener("click", () => {
      preference = root.dataset.theme === "dark" ? "light" : "dark";
      apply();
      try {
        localStorage.setItem(key, preference);
      } catch {
        // Keep the selected appearance for this page even if it cannot be saved.
      }
    });
  }, { once: true });
})();
