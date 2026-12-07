(() => {
  "use strict";

  const STORAGE_KEY = "betterfdm_token";
  let token = sessionStorage.getItem(STORAGE_KEY) || "";
  let ws = null;
  let wsReconnectTimer = null;
  let wsBackoffMs = 1000;
  let toastTimer = null;
  let transfers = new Map();
  let speedHistory = new Array(36).fill(0);
  let lastZipEntries = [];
  let refreshTargetId = null;

  // Support opening WebUI via `#token=<HEX>` fragment without leaking to Referer/logs.
  if (location.hash.startsWith("#token=")) {
    try {
      const fragToken = decodeURIComponent(location.hash.slice("#token=".length)).trim();
      if (fragToken) {
        token = fragToken;
        sessionStorage.setItem(STORAGE_KEY, token);
      }
    } catch (_) {
      // Ignore malformed percent-encoding in hash fragment.
    }
    history.replaceState(null, "", location.pathname + location.search);
  }

  const $ = (id) => document.getElementById(id);

  function toast(msg) {
    const el = $("toast");
    el.textContent = msg;
    el.classList.remove("hidden");
    if (toastTimer) clearTimeout(toastTimer);
    toastTimer = setTimeout(() => {
      el.classList.add("hidden");
      toastTimer = null;
    }, 3000);
  }

  function fmtBytes(n) {
    if (!Number.isFinite(n) || n <= 0) return "0 B";
    const units = ["B", "KiB", "MiB", "GiB", "TiB"];
    let i = 0;
    let v = n;
    while (v >= 1024 && i < units.length - 1) {
      v /= 1024;
      i++;
    }
    return `${v.toFixed(i === 0 ? 0 : 2)} ${units[i]}`;
  }

  function fmtSpeed(bps) {
    return `${(Math.max(0, bps || 0) / (1024 * 1024)).toFixed(2)} MB/s`;
  }

  function fmtMinute(m) {
    const h = String(Math.floor(m / 60)).padStart(2, "0");
    const min = String(m % 60).padStart(2, "0");
    return `${h}:${min}`;
  }

  async function api(method, path, body) {
    const opts = {
      method,
      headers: { Authorization: `Bearer ${token}` },
    };
    if (body !== undefined) {
      opts.headers["Content-Type"] = "application/json";
      opts.body = JSON.stringify(body);
    }
    const resp = await fetch(path, opts);
    if (resp.status === 401) {
      showAuth("Unauthorized: check your Bearer token.");
      throw new Error("Unauthorized");
    }
    const data = await resp.json().catch(() => ({}));
    if (!resp.ok) {
      throw new Error(data.error || `HTTP ${resp.status}`);
    }
    return data;
  }

  function showAuth(errMsg) {
    $("auth-overlay").classList.remove("hidden");
    const errEl = $("auth-error");
    if (errMsg) {
      errEl.textContent = errMsg;
      errEl.classList.remove("hidden");
    } else {
      errEl.classList.add("hidden");
    }
  }

  function hideAuth() {
    $("auth-overlay").classList.add("hidden");
  }

  function connectWs() {
    if (wsReconnectTimer) {
      clearTimeout(wsReconnectTimer);
      wsReconnectTimer = null;
    }
    if (ws) {
      ws.onclose = null;
      try { ws.close(); } catch (_) {}
    }
    if (!token) return;
    const proto = location.protocol === "https:" ? "wss:" : "ws:";
    const url = `${proto}//${location.host}/v1/events?token=${encodeURIComponent(token)}`;
    ws = new WebSocket(url);

    ws.onopen = () => {
      wsBackoffMs = 1000;
      const el = $("hdr-ws");
      el.textContent = "Live";
      el.className = "status-on";
    };

    ws.onclose = () => {
      const el = $("hdr-ws");
      el.textContent = "Disconnected";
      el.className = "status-off";
      if (token) {
        const delay = wsBackoffMs;
        wsBackoffMs = Math.min(wsBackoffMs * 2, 15000);
        wsReconnectTimer = setTimeout(() => {
          wsReconnectTimer = null;
          if (token) connectWs();
        }, delay);
      }
    };

    ws.onmessage = (ev) => {
      let msg;
      try { msg = JSON.parse(ev.data); } catch (_) { return; }
      if (msg.type === "snapshot") {
        transfers.clear();
        for (const t of msg.transfers || []) transfers.set(t.id, t);
        renderTransfers(false);
      } else if (msg.type === "progress") {
        const cur = transfers.get(msg.id) || {
          id: msg.id,
          filename: `transfer-${msg.id}`,
          state: msg.state,
          bytes_downloaded: 0,
          total_bytes: msg.total_bytes,
          speed_bps: 0,
          active_connections: 0,
          queue_delay_ms: 0,
          priority: 0,
          delta_saved_bytes: 0,
        };
        cur.state = msg.state;
        cur.bytes_downloaded = msg.bytes_downloaded;
        if (msg.total_bytes != null) cur.total_bytes = msg.total_bytes;
        cur.speed_bps = msg.speed_bps;
        cur.active_connections = msg.active_connections;
        cur.queue_delay_ms = msg.queue_delay_ms;
        transfers.set(msg.id, cur);
        renderTransfers(true);
      } else if (msg.type === "state_changed") {
        const cur = transfers.get(msg.id);
        if (cur) {
          cur.state = msg.state;
          if (msg.state !== "Running") cur.speed_bps = 0;
          renderTransfers(false);
        } else {
          loadAll().catch(() => {});
        }
      } else if (msg.type === "config_changed") {
        applyRuntimeConfigUi(msg);
      }
    };
  }

  function drawSparkline() {
    const svg = $("sparkline");
    while (svg.firstChild) svg.removeChild(svg.firstChild);
    const maxVal = Math.max(1024 * 1024, ...speedHistory);
    const w = 360;
    const h = 90;
    const step = w / (speedHistory.length - 1);
    const points = speedHistory.map((v, i) => {
      const x = (i * step).toFixed(1);
      const y = (h - 6 - (v / maxVal) * (h - 14)).toFixed(1);
      return `${x},${y}`;
    });
    const poly = document.createElementNS("http://www.w3.org/2000/svg", "polyline");
    poly.setAttribute("fill", "none");
    poly.setAttribute("stroke", "#38bdf8");
    poly.setAttribute("stroke-width", "2.2");
    poly.setAttribute("points", points.join(" "));
    svg.appendChild(poly);
  }

  function renderTransfers(recordSample = false) {
    const list = $("transfers-list");
    while (list.firstChild) list.removeChild(list.firstChild);

    let totalSpeed = 0;
    let maxRtt = 0;
    let activeCount = 0;
    let queuedCount = 0;

    const arr = Array.from(transfers.values()).sort(
      (a, b) => (b.priority || 0) - (a.priority || 0) || b.id - a.id
    );

    if (arr.length === 0) {
      const empty = document.createElement("p");
      empty.className = "muted";
      empty.textContent = "No transfers yet. Enqueue a URL above to begin.";
      list.appendChild(empty);
    }

    for (const t of arr) {
      if (["Running", "Probing", "Verifying"].includes(t.state)) {
        activeCount++;
        totalSpeed += t.speed_bps || 0;
        maxRtt = Math.max(maxRtt, t.queue_delay_ms || 0);
      } else if (t.state === "Queued") {
        queuedCount++;
      }

      const pct = t.total_bytes > 0
        ? Math.min(100, (t.bytes_downloaded / t.total_bytes) * 100)
        : t.state === "Completed" ? 100 : 0;

      const card = document.createElement("div");
      card.className = "transfer-item";

      const top = document.createElement("div");
      top.className = "transfer-top";

      const title = document.createElement("div");
      title.className = "transfer-title";
      const idSpan = document.createElement("span");
      idSpan.className = "muted";
      idSpan.textContent = `#${t.id}`;
      const nameSpan = document.createElement("span");
      nameSpan.textContent = t.filename;
      const pill = document.createElement("span");
      pill.className = `state-pill state-${t.state}`;
      pill.textContent = t.state;
      title.append(idSpan, nameSpan, pill);

      if (t.delta_saved_bytes > 0) {
        const deltaPill = document.createElement("span");
        deltaPill.className = "badge";
        deltaPill.textContent = `Delta saved ${fmtBytes(t.delta_saved_bytes)}`;
        title.appendChild(deltaPill);
      }

      const actions = document.createElement("div");
      actions.className = "btn-group";

      if (t.state === "NeedsAuthRefresh") {
        const b = document.createElement("button");
        b.className = "btn small warn";
        b.textContent = "Refresh Auth";
        b.onclick = () => openRefreshModal(t.id);
        actions.appendChild(b);
      } else if (["Running", "Queued", "Probing"].includes(t.state)) {
        const b = document.createElement("button");
        b.className = "btn small";
        b.textContent = "Pause";
        b.onclick = () => controlTransfer(t.id, "pause");
        actions.appendChild(b);
      } else if (t.state === "Paused" || t.state === "Failed") {
        const b = document.createElement("button");
        b.className = "btn small primary";
        b.textContent = "Resume";
        b.onclick = () => controlTransfer(t.id, "resume");
        actions.appendChild(b);
      }

      const del = document.createElement("button");
      del.className = "btn small danger";
      del.textContent = "Remove";
      del.onclick = () => removeTransfer(t.id);
      actions.appendChild(del);

      top.append(title, actions);

      const bar = document.createElement("div");
      bar.className = "progress-bar";
      const fill = document.createElement("div");
      fill.className = "progress-fill";
      fill.style.width = `${pct.toFixed(1)}%`;
      bar.appendChild(fill);

      const meta = document.createElement("div");
      meta.className = "transfer-meta";
      const left = document.createElement("span");
      left.textContent = `${fmtBytes(t.bytes_downloaded)} / ${t.total_bytes != null ? fmtBytes(t.total_bytes) : "?"} (${pct.toFixed(1)}%)`;
      const right = document.createElement("span");
      right.textContent = `${fmtSpeed(t.speed_bps)} | ${t.active_connections || 0} conns | rtt +${(t.queue_delay_ms || 0).toFixed(1)} ms | prio ${t.priority || 0}`;
      meta.append(left, right);

      card.append(top, bar, meta);
      list.appendChild(card);
    }

    $("hdr-speed").textContent = fmtSpeed(totalSpeed);
    $("hdr-rtt").textContent = `+${maxRtt.toFixed(1)} ms`;
    $("kpi-active").textContent = String(activeCount);
    $("kpi-queued").textContent = String(queuedCount);

    if (recordSample) {
      speedHistory.push(totalSpeed);
      if (speedHistory.length > 36) speedHistory.shift();
    }
    drawSparkline();
  }

  function applyRuntimeConfigUi(cfg) {
    $("hdr-profile").textContent = cfg.default_profile || "Balanced";
    $("kpi-cap").textContent = cfg.global_max_rate_bps ? fmtSpeed(cfg.global_max_rate_bps) : "Unlimited";
    $("kpi-sched").textContent = cfg.active_schedule || "None";
    $("cfg-profile").value = cfg.default_profile || "Balanced";
    $("cfg-rate-mb").value = cfg.global_max_rate_bps
      ? (cfg.global_max_rate_bps / (1024 * 1024)).toFixed(1)
      : "0";
    if (cfg.max_concurrent_transfers) {
      $("cfg-conc").value = String(cfg.max_concurrent_transfers);
    }
  }

  async function controlTransfer(id, action) {
    try {
      await api("POST", `/v1/transfers/${id}/${action}`, action === "resume" ? { headers: [] } : undefined);
      toast(`Transfer #${id}: ${action}`);
      await loadTransfers();
    } catch (e) {
      toast(e.message);
    }
  }

  async function removeTransfer(id) {
    try {
      await api("DELETE", `/v1/transfers/${id}`);
      transfers.delete(id);
      renderTransfers();
      toast(`Removed transfer #${id}`);
    } catch (e) {
      toast(e.message);
    }
  }

  function openRefreshModal(id) {
    refreshTargetId = id;
    $("refresh-tid").textContent = `#${id}`;
    $("refresh-url").value = "";
    $("refresh-headers").value = "";
    $("refresh-modal").classList.remove("hidden");
  }

  async function loadTransfers() {
    const list = await api("GET", "/v1/transfers");
    transfers.clear();
    for (const t of list) transfers.set(t.id, t);
    renderTransfers();
  }

  async function loadConfig() {
    const cfg = await api("GET", "/v2/config");
    applyRuntimeConfigUi(cfg);
  }

  async function loadRules() {
    const rules = await api("GET", "/v2/rules");
    const box = $("rules-list");
    while (box.firstChild) box.removeChild(box.firstChild);
    if (!rules.length) {
      const p = document.createElement("p");
      p.className = "muted";
      p.textContent = "No smart routing rules configured.";
      box.appendChild(p);
      return;
    }
    for (const r of rules) {
      const row = document.createElement("div");
      row.className = "list-row";
      const info = document.createElement("div");
      const title = document.createElement("strong");
      title.textContent = `#${r.id} ${r.name}`;
      const sub = document.createElement("div");
      sub.className = "muted";
      sub.textContent = [
        r.host_pattern ? `host=${r.host_pattern}` : null,
        r.filename_pattern ? `file=${r.filename_pattern}` : null,
        r.target_subfolder ? `dir=${r.target_subfolder}` : null,
        r.congestion_profile ? `profile=${r.congestion_profile}` : null,
        r.extraction_mode ? `extract=${r.extraction_mode}` : null,
      ].filter(Boolean).join(" | ");
      info.append(title, sub);

      const del = document.createElement("button");
      del.className = "btn small danger";
      del.textContent = "Delete";
      del.onclick = async () => {
        try {
          await api("DELETE", `/v2/rules/${r.id}`);
          await loadRules();
        } catch (err) {
          toast(err.message);
        }
      };
      row.append(info, del);
      box.appendChild(row);
    }
  }

  async function loadSchedules() {
    const items = await api("GET", "/v2/schedules");
    const box = $("schedules-list");
    while (box.firstChild) box.removeChild(box.firstChild);
    if (!items.length) {
      const p = document.createElement("p");
      p.className = "muted";
      p.textContent = "No bandwidth schedules configured.";
      box.appendChild(p);
      return;
    }
    for (const s of items) {
      const row = document.createElement("div");
      row.className = "list-row";
      const info = document.createElement("div");
      const title = document.createElement("strong");
      title.textContent = `#${s.id} ${s.name}`;
      const sub = document.createElement("div");
      sub.className = "muted";
      sub.textContent = `${fmtMinute(s.start_minute)}–${fmtMinute(s.end_minute)} UTC | ${s.congestion_profile} | cap: ${s.global_max_rate_bps ? fmtSpeed(s.global_max_rate_bps) : "Unlimited"}`;
      info.append(title, sub);
      const del = document.createElement("button");
      del.className = "btn small danger";
      del.textContent = "Delete";
      del.onclick = async () => {
        try {
          await api("DELETE", `/v2/schedules/${s.id}`);
          await loadSchedules();
          await loadConfig();
        } catch (err) {
          toast(err.message);
        }
      };
      row.append(info, del);
      box.appendChild(row);
    }
  }

  async function loadAnalytics() {
    const data = await api("GET", "/v2/stats");
    $("st-total").textContent = String(data.stats.total_transfers);
    $("st-done").textContent = String(data.stats.completed_transfers);
    $("st-bytes").textContent = fmtBytes(data.stats.total_downloaded_bytes);
    $("st-saved").textContent = fmtBytes(data.stats.total_delta_saved_bytes);

    const box = $("events-list");
    while (box.firstChild) box.removeChild(box.firstChild);
    for (const ev of data.recent_events || []) {
      const line = document.createElement("div");
      line.className = "list-row";
      const left = document.createElement("span");
      const tid = ev.transfer_id != null ? `[#${ev.transfer_id}] ` : "";
      left.textContent = `${tid}${ev.event_type}: ${ev.message}`;
      const ts = document.createElement("span");
      ts.className = "muted";
      ts.textContent = new Date(ev.created_at * 1000).toLocaleTimeString();
      line.append(left, ts);
      box.appendChild(line);
    }
  }

  function renderZipEntries(filterText) {
    const box = $("zip-entries");
    while (box.firstChild) box.removeChild(box.firstChild);
    const needle = (filterText || "").toLowerCase();
    const table = document.createElement("table");
    const thead = document.createElement("thead");
    const hrow = document.createElement("tr");
    for (const col of ["", "Entry Name", "Uncompressed", "Compressed"]) {
      const th = document.createElement("th");
      th.textContent = col;
      hrow.appendChild(th);
    }
    thead.appendChild(hrow);
    table.appendChild(thead);

    const tbody = document.createElement("tbody");
    for (const entry of lastZipEntries) {
      if (needle && !entry.name.toLowerCase().includes(needle)) continue;
      const tr = document.createElement("tr");
      const tdCb = document.createElement("td");
      const cb = document.createElement("input");
      cb.type = "checkbox";
      cb.className = "zip-entry-cb";
      cb.value = entry.name;
      cb.style.width = "auto";
      tdCb.appendChild(cb);

      const tdName = document.createElement("td");
      tdName.textContent = entry.name;
      const tdUncomp = document.createElement("td");
      tdUncomp.textContent = fmtBytes(entry.uncompressed_size);
      const tdComp = document.createElement("td");
      tdComp.textContent = fmtBytes(entry.compressed_size);
      tr.append(tdCb, tdName, tdUncomp, tdComp);
      tbody.appendChild(tr);
    }
    table.appendChild(tbody);
    box.appendChild(table);
  }

  async function loadAll() {
    await Promise.all([loadTransfers(), loadConfig(), loadRules(), loadSchedules(), loadAnalytics()]);
  }

  async function boot() {
    if (!token) {
      showAuth();
      return;
    }
    try {
      await api("GET", "/v1/health");
      hideAuth();
      await loadAll();
      connectWs();
    } catch (_) {
      showAuth("Could not authenticate with daemon.");
    }
  }

  // Event bindings
  document.querySelectorAll(".tab").forEach((btn) => {
    btn.addEventListener("click", () => {
      document.querySelectorAll(".tab").forEach((b) => b.classList.remove("active"));
      document.querySelectorAll(".tab-panel").forEach((p) => p.classList.remove("active"));
      btn.classList.add("active");
      $(`tab-${btn.dataset.tab}`).classList.add("active");
      if (btn.dataset.tab === "analytics") loadAnalytics().catch(() => {});
      if (btn.dataset.tab === "rules") loadRules().catch(() => {});
      if (btn.dataset.tab === "config") { loadConfig().catch(() => {}); loadSchedules().catch(() => {}); }
    });
  });

  $("auth-form").addEventListener("submit", async (e) => {
    e.preventDefault();
    token = $("token-input").value.trim();
    sessionStorage.setItem(STORAGE_KEY, token);
    await boot();
  });

  $("btn-logout").addEventListener("click", () => {
    sessionStorage.removeItem(STORAGE_KEY);
    token = "";
    if (wsReconnectTimer) {
      clearTimeout(wsReconnectTimer);
      wsReconnectTimer = null;
    }
    if (ws) {
      ws.onclose = null;
      try { ws.close(); } catch (_) {}
      ws = null;
    }
    showAuth();
  });

  $("btn-refresh-list").addEventListener("click", () => loadTransfers().catch((e) => toast(e.message)));

  $("btn-pause-all").addEventListener("click", async () => {
    try {
      const res = await api("POST", "/v2/transfers/pause-all");
      toast(res.message);
      await loadTransfers();
    } catch (err) {
      toast(err.message);
    }
  });

  $("btn-resume-all").addEventListener("click", async () => {
    try {
      const res = await api("POST", "/v2/transfers/resume-all");
      toast(res.message);
      await loadTransfers();
    } catch (err) {
      toast(err.message);
    }
  });

  $("add-form").addEventListener("submit", async (e) => {
    e.preventDefault();
    const mirrorsRaw = $("add-mirrors").value.trim();
    const mirrors = mirrorsRaw
      ? mirrorsRaw.split(",").map((u, i) => ({ url: u.trim(), priority: i + 1 })).filter((m) => m.url)
      : [];
    const algo = $("add-hash-algo").value;
    const hex = $("add-hash-hex").value.trim();
    const prioRaw = $("add-priority").value.trim();

    const payload = {
      primary_url: $("add-url").value.trim(),
      mirrors,
      headers: [],
      output_dir: $("add-dir").value.trim() || null,
      output_filename: $("add-name").value.trim() || null,
      congestion_profile: $("add-profile").value,
      max_rate_bps: null,
      expected_hash: algo && hex ? [algo, hex] : null,
      extraction_mode: $("add-extract").value,
      priority: prioRaw ? parseInt(prioRaw, 10) : null,
      delta_seed_path: $("add-seed").value.trim() || null,
      delta_manifest: $("add-manifest").value.trim() || null,
      apply_rules: true,
    };

    try {
      const res = await api("POST", "/v1/transfers", payload);
      toast(`Enqueued transfer #${res.id}`);
      $("add-url").value = "";
      await loadTransfers();
    } catch (err) {
      toast(err.message);
    }
  });

  $("refresh-cancel").addEventListener("click", () => $("refresh-modal").classList.add("hidden"));
  $("refresh-form").addEventListener("submit", async (e) => {
    e.preventDefault();
    const headers = $("refresh-headers")
      .value.split("\n")
      .map((line) => line.trim())
      .filter((line) => line.includes(":"))
      .map((line) => {
        const idx = line.indexOf(":");
        return [line.slice(0, idx).trim(), line.slice(idx + 1).trim()];
      });
    try {
      await api("POST", `/v1/transfers/${refreshTargetId}/refresh`, {
        id: refreshTargetId,
        updated_url: $("refresh-url").value.trim() || null,
        updated_headers: headers,
      });
      $("refresh-modal").classList.add("hidden");
      toast(`Refreshed transfer #${refreshTargetId}`);
      loadTransfers();
    } catch (err) {
      toast(err.message);
    }
  });

  $("zip-inspect-form").addEventListener("submit", async (e) => {
    e.preventDefault();
    $("zip-result").textContent = "";
    try {
      const res = await api("POST", "/v2/remote-zip/inspect", {
        url: $("zip-url").value.trim(),
        headers: [],
      });
      lastZipEntries = res.entries || [];
      $("zip-meta").textContent = `Found ${lastZipEntries.length} entries using only ${fmtBytes(res.metadata_bytes_fetched)} of HTTP Range metadata.`;
      $("zip-controls").classList.remove("hidden");
      renderZipEntries($("zip-filter").value);
    } catch (err) {
      toast(err.message);
    }
  });

  $("zip-filter").addEventListener("input", (e) => renderZipEntries(e.target.value));

  $("zip-extract-btn").addEventListener("click", async () => {
    const selected = Array.from(document.querySelectorAll(".zip-entry-cb:checked")).map((c) => c.value);
    try {
      const res = await api("POST", "/v2/remote-zip/extract", {
        url: $("zip-url").value.trim(),
        headers: [],
        output_dir: $("zip-dir").value.trim() || null,
        pattern: selected.length === 0 ? ($("zip-filter").value.trim() || null) : null,
        entries: selected,
      });
      $("zip-result").textContent = `Extracted ${res.extracted_files.length} file(s) (${fmtBytes(res.total_extracted_bytes)}) to ${res.output_dir} using ${fmtBytes(res.range_bytes_fetched)} HTTP Range traffic.`;
    } catch (err) {
      toast(err.message);
    }
  });

  $("rule-form").addEventListener("submit", async (e) => {
    e.preventDefault();
    try {
      await api("POST", "/v2/rules", {
        name: $("rule-name").value.trim(),
        enabled: true,
        priority: 10,
        host_pattern: $("rule-host").value.trim() || null,
        filename_pattern: $("rule-file").value.trim() || null,
        url_pattern: null,
        target_subfolder: $("rule-subfolder").value.trim() || null,
        congestion_profile: $("rule-profile").value || null,
        max_rate_bps: null,
        queue_priority: null,
        extraction_mode: $("rule-extract").value || null,
      });
      toast("Smart routing rule added");
      $("rule-form").reset();
      loadRules();
    } catch (err) {
      toast(err.message);
    }
  });

  $("config-form").addEventListener("submit", async (e) => {
    e.preventDefault();
    const rateMb = parseFloat($("cfg-rate-mb").value || "0");
    const conc = parseInt($("cfg-conc").value || "4", 10);
    try {
      const cfg = await api("PATCH", "/v2/config", {
        default_profile: $("cfg-profile").value,
        global_max_rate_bps: rateMb > 0 ? Math.round(rateMb * 1024 * 1024) : null,
        clear_global_max_rate: rateMb <= 0,
        max_concurrent_transfers: conc,
      });
      applyRuntimeConfigUi(cfg);
      toast("Daemon configuration updated live");
    } catch (err) {
      toast(err.message);
    }
  });

  $("sched-form").addEventListener("submit", async (e) => {
    e.preventDefault();
    const parseHm = (s) => {
      const m = /^(\d{1,2}):(\d{2})$/.exec(s.trim());
      if (!m) throw new Error(`Invalid HH:MM time: ${s}`);
      const h = parseInt(m[1], 10);
      const min = parseInt(m[2], 10);
      if (h > 23 || min > 59) throw new Error(`Time out of range (00:00–23:59): ${s}`);
      return h * 60 + min;
    };
    const rateStr = $("sched-rate-mb").value.trim();
    const rateBps = rateStr && parseFloat(rateStr) > 0
      ? Math.round(parseFloat(rateStr) * 1024 * 1024)
      : null;
    try {
      const startMinute = parseHm($("sched-start").value);
      const endMinute = parseHm($("sched-end").value);
      await api("POST", "/v2/schedules", {
        name: $("sched-name").value.trim(),
        enabled: true,
        days_mask: 0x7F,
        start_minute: startMinute,
        end_minute: endMinute,
        congestion_profile: $("sched-profile").value,
        global_max_rate_bps: rateBps,
      });
      toast("Schedule saved");
      $("sched-name").value = "";
      await loadSchedules();
      await loadConfig();
    } catch (err) {
      toast(err.message);
    }
  });

  boot();
})();
