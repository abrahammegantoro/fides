// Reloads the main part of a page that asks for it, without moving the reader.
// Everything works without this script; pages just don't update themselves.
(() => {
  const stale = document.querySelector(".stale");
  const busy = () => {
    const main = document.querySelector("main");
    return document.hidden || main.contains(document.activeElement) || !getSelection().isCollapsed;
  };
  const tick = async () => {
    const main = document.querySelector("main[data-refresh]");
    if (!main) return;
    if (!busy()) {
      try {
        const res = await fetch(location.href, { signal: AbortSignal.timeout(15000) });
        if (!res.ok) throw new Error(res.status);
        const next = new DOMParser().parseFromString(await res.text(), "text/html").querySelector("main");
        if (!busy()) main.replaceWith(next);
        stale.hidden = true;
      } catch {
        stale.hidden = false;
      }
    }
    setTimeout(tick, main.dataset.refresh * 1000);
  };
  const first = document.querySelector("main[data-refresh]");
  if (first) setTimeout(tick, first.dataset.refresh * 1000);
})();

// Shows the copy buttons only where copying can work.
for (const button of document.querySelectorAll("[data-copy]")) {
  if (!navigator.clipboard) break;
  const label = button.textContent;
  button.hidden = false;
  button.addEventListener("click", async () => {
    try {
      await navigator.clipboard.writeText(document.querySelector(button.dataset.copy).textContent);
      button.textContent = "Copied";
    } catch {
      button.textContent = "Couldn't copy";
    }
    setTimeout(() => (button.textContent = label), 2000);
  });
}
