"use strict";

const $ = (id) => document.getElementById(id);

chrome.storage.local.get(
  {
    daemonUrl: "http://127.0.0.1:47219",
    token: "",
    useNativeHost: true,
    interceptDownloads: false,
  },
  (cfg) => {
    $("daemonUrl").value = cfg.daemonUrl;
    $("token").value = cfg.token;
    $("useNativeHost").checked = cfg.useNativeHost;
    $("interceptDownloads").checked = cfg.interceptDownloads;
  }
);

const ALLOWED_LOOPBACK_HOSTS = new Set(["127.0.0.1", "localhost", "[::1]", "::1"]);

function validateLoopbackDaemonUrl(raw) {
  let parsed;
  try {
    parsed = new URL(raw || "http://127.0.0.1:47219");
  } catch (_) {
    return null;
  }
  if (parsed.protocol !== "http:" && parsed.protocol !== "https:") {
    return null;
  }
  if (!ALLOWED_LOOPBACK_HOSTS.has(parsed.hostname)) {
    return null;
  }
  return parsed.origin;
}

$("saveBtn").addEventListener("click", async () => {
  const safeBase = validateLoopbackDaemonUrl($("daemonUrl").value.trim());
  if (!safeBase) {
    $("status").textContent = "Error: Daemon URL must be a local http(s)://127.0.0.1 or localhost URL.";
    return;
  }
  await chrome.storage.local.set({
    daemonUrl: safeBase,
    token: $("token").value.trim(),
    useNativeHost: $("useNativeHost").checked,
    interceptDownloads: $("interceptDownloads").checked,
  });
  $("daemonUrl").value = safeBase;
  $("status").textContent = "Settings saved.";
});

$("openUiBtn").addEventListener("click", () => {
  const safeBase = validateLoopbackDaemonUrl($("daemonUrl").value.trim());
  if (!safeBase) {
    $("status").textContent = "Error: Refusing to open non-loopback WebUI URL.";
    return;
  }
  const tok = $("token").value.trim();
  const url = tok ? `${safeBase}/#token=${encodeURIComponent(tok)}` : `${safeBase}/`;
  chrome.tabs.create({ url });
});

$("sendBtn").addEventListener("click", () => {
  const url = $("quickUrl").value.trim();
  if (!url) return;
  chrome.runtime.sendMessage({ action: "add", url }, (resp) => {
    $("status").textContent = resp && resp.ok
      ? `Enqueued transfer #${resp.id}`
      : `Error: ${(resp && resp.message) || "failed"}`;
  });
});
