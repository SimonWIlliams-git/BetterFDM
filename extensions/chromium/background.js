"use strict";

const NATIVE_HOST = "com.betterfdm.host";

const ALLOWED_LOOPBACK_HOSTS = new Set(["127.0.0.1", "localhost", "[::1]", "::1"]);
const ALLOWED_ACTIONS = new Set(["ping", "status", "add", "refresh"]);

chrome.runtime.onInstalled.addListener(() => {
  chrome.contextMenus.removeAll(() => {
    chrome.contextMenus.create({
      id: "betterfdm-send-link",
      title: "Download with BetterFDM v2",
      contexts: ["link"],
    });
  });
});

function validateDaemonBaseUrl(rawUrl) {
  let parsed;
  try {
    parsed = new URL(rawUrl);
  } catch (_) {
    throw new Error("Invalid BetterFDM daemon URL.");
  }
  if (parsed.protocol !== "http:" && parsed.protocol !== "https:") {
    throw new Error("Daemon URL must use http:// or https://.");
  }
  if (!ALLOWED_LOOPBACK_HOSTS.has(parsed.hostname)) {
    throw new Error("Refusing to send Bearer token to non-loopback daemon host.");
  }
  return parsed.origin;
}

async function getSettings() {
  const res = await chrome.storage.local.get({
    daemonUrl: "http://127.0.0.1:47219",
    token: "",
    useNativeHost: true,
    interceptDownloads: false,
  });
  return res;
}

async function sendToBetterFdm(payload) {
  if (!payload || typeof payload !== "object" || !ALLOWED_ACTIONS.has(payload.action)) {
    throw new Error("Unsupported BetterFDM action.");
  }

  const cfg = await getSettings();
  if (cfg.useNativeHost) {
    try {
      const nativeResp = await chrome.runtime.sendNativeMessage(NATIVE_HOST, payload);
      if (nativeResp && nativeResp.ok) {
        return nativeResp;
      }
      if (!cfg.token) {
        throw new Error((nativeResp && nativeResp.message) || "Native host request failed.");
      }
      // Fall through to authenticated localhost HTTP API when Bearer token is configured.
    } catch (err) {
      if (!cfg.token) {
        throw err;
      }
      // Fallback to authenticated localhost HTTP API if native host is not registered.
    }
  }

  if (!cfg.token) {
    throw new Error("Configure your BetterFDM Bearer token in the extension popup.");
  }

  const base = validateDaemonBaseUrl(cfg.daemonUrl);
  const headers = {
    "Content-Type": "application/json",
    Authorization: `Bearer ${cfg.token}`,
  };

  if (payload.action === "add") {
    const resp = await fetch(`${base}/v1/transfers`, {
      method: "POST",
      headers,
      body: JSON.stringify({
        primary_url: payload.url,
        output_filename: payload.filename || null,
        headers: payload.headers || [],
        apply_rules: true,
      }),
    });
    const body = await resp.json().catch(() => ({}));
    if (!resp.ok) throw new Error(body.error || `HTTP ${resp.status}`);
    return { ok: true, id: body.id };
  }

  if (payload.action === "refresh") {
    const transferId = Number(payload.id);
    if (!Number.isSafeInteger(transferId) || transferId < 0) {
      throw new Error("Invalid transfer ID.");
    }
    const resp = await fetch(`${base}/v1/transfers/${transferId}/refresh`, {
      method: "POST",
      headers,
      body: JSON.stringify({
        id: transferId,
        updated_url: payload.url || null,
        updated_headers: payload.headers || [],
      }),
    });
    const body = await resp.json().catch(() => ({}));
    if (!resp.ok) throw new Error(body.error || `HTTP ${resp.status}`);
    return { ok: true, message: body.message };
  }

  const resp = await fetch(`${base}/v1/health`, { headers });
  const body = await resp.json().catch(() => ({}));
  if (!resp.ok) throw new Error(body.error || `HTTP ${resp.status}`);
  return { ok: true, data: body };
}

chrome.contextMenus.onClicked.addListener(async (info) => {
  if (info.menuItemId === "betterfdm-send-link" && info.linkUrl) {
    try {
      await sendToBetterFdm({ action: "add", url: info.linkUrl });
    } catch (err) {
      console.error("BetterFDM handoff failed:", err);
    }
  }
});

chrome.downloads.onDeterminingFilename.addListener((item, suggest) => {
  getSettings().then(async (cfg) => {
    if (!cfg.interceptDownloads || !item.finalUrl || !/^https?:\/\//i.test(item.finalUrl)) {
      suggest();
      return;
    }
    try {
      const res = await sendToBetterFdm({
        action: "add",
        url: item.finalUrl,
        filename: item.filename || null,
      });
      if (res && res.ok) {
        chrome.downloads.cancel(item.id, () => {
          chrome.downloads.erase({ id: item.id });
        });
      } else {
        suggest();
      }
    } catch (_) {
      suggest();
    }
  });
  return true;
});

chrome.runtime.onMessage.addListener((msg, sender, sendResponse) => {
  if (sender.id !== chrome.runtime.id) {
    sendResponse({ ok: false, message: "Unauthorized message sender." });
    return false;
  }
  sendToBetterFdm(msg)
    .then((res) => sendResponse(res))
    .catch((err) => sendResponse({ ok: false, message: String(err) }));
  return true;
});
