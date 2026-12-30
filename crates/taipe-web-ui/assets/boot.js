import init, { boot } from "./app.js";

async function main() {
  await init();
  boot();
}

main().catch((err) => {
  const root = document.getElementById("taipe-app");
  if (root) {
    const pre = document.createElement("pre");
    pre.className = "boot-error";
    pre.textContent = `Failed to start taipe Web UI: ${err instanceof Error ? err.message : String(err)}`;
    root.replaceChildren(pre);
  }
});
