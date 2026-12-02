(() => {
  "use strict";

  const $ = (sel) => document.querySelector(sel);
  const rid = () => "web-" + Date.now().toString(36) + "-" +
    Math.random().toString(36).slice(2, 8);

  function show(el, value, kind) {
    el.textContent = typeof value === "string" ? value : JSON.stringify(value, null, 2);
    el.className = "out" + (kind ? " " + kind : "");
  }

  async function api(method, url, body, headers) {
    const init = { method, headers: Object.assign({}, headers || {}) };
    if (body !== undefined) {
      init.headers["Content-Type"] = "application/json";
      init.body = JSON.stringify(body);
    }
    const res = await fetch(url, init);
    let data;
    try { data = await res.json(); } catch (e) { data = { error: "non-JSON response" }; }
    if (!res.ok) {
      const err = new Error((data && data.error) || ("HTTP " + res.status));
      err.status = res.status;
      err.data = data;
      throw err;
    }
    return data;
  }

  function setConn(ok) {
    const el = $("#conn");
    el.textContent = ok ? "已连接" : "离线";
    el.className = "pill " + (ok ? "ok" : "bad");
  }

  function colorFor(client) {
    const palette = ["#38bdf8", "#34d399", "#fbbf24", "#f472b6", "#a78bfa", "#fb923c"];
    let h = 0;
    for (const ch of String(client)) h = (h * 31 + ch.charCodeAt(0)) >>> 0;
    return palette[h % palette.length];
  }

  function renderBar(leases, diskBytes) {
    const bar = $("#lease-bar");
    bar.innerHTML = "";
    const active = leases.filter((l) => l.status === "active");
    for (const l of active) {
      const seg = document.createElement("div");
      seg.className = "seg";
      seg.style.left = (100 * l.lo / diskBytes) + "%";
      seg.style.width = (100 * (l.hi - l.lo) / diskBytes) + "%";
      seg.style.background = colorFor(l.client_id);
      seg.title = `${l.client_id} · 锁 ${l.lease_id} · [${l.lo}, ${l.hi})`;
      seg.textContent = `${l.client_id}#${l.lease_id}`;
      bar.appendChild(seg);
    }
    for (const h of leases) {
      if (h.status !== "active" || h.lo === h.base_lo) continue;
      const tick = document.createElement("div");
      tick.className = "tick";
      tick.style.left = (100 * h.lo / diskBytes) + "%";
      bar.appendChild(tick);
    }
  }

  function renderLeases(data) {
    const tbody = $("#lease-table tbody");
    tbody.innerHTML = "";
    const active = data.leases.filter((l) => l.status === "active");
    for (const l of [...data.leases].reverse().slice(0, 30)) {
      const tr = document.createElement("tr");
      if (l.status !== "active") tr.className = "dim";
      tr.innerHTML = `<td class="mono">${l.lease_id}</td>
        <td>${l.client_id}</td>
        <td class="mono">[${l.lo}, ${l.hi})</td>
        <td class="mono">[${l.base_lo}, ${l.base_hi})</td>
        <td>${l.status}${l.status === "active" && (l.lo !== l.base_lo || l.hi !== l.base_hi) ? " · 已切" : ""}</td>`;
      tbody.appendChild(tr);
    }
    renderBar(data.leases, data.disk_bytes);
    const tail = data.tail && data.tail.range
      ? `尾段 [${data.tail.range[0]}, ${data.tail.range[1]}) : ${data.tail.ascii}`
      : "尾段：无";
    $("#tail-box").textContent = tail;
  }

  function renderHolds(data) {
    const tbody = $("#hold-table tbody");
    tbody.innerHTML = "";
    if (!data.held.length) {
      const tr = document.createElement("tr");
      tr.innerHTML = `<td colspan="5" class="dim">没有暂停中的写入</td>`;
      tbody.appendChild(tr);
      return;
    }
    for (const h of data.held) {
      const tr = document.createElement("tr");
      const pad = h.pad_byte === null || h.pad_byte === undefined
        ? "整段已展开（旧记录）"
        : `正文 ${h.stored_bytes}B · pad 0x${h.pad_byte.toString(16).padStart(2, "0")}`;
      tr.innerHTML = `<td>${h.request_id}</td><td class="mono">${h.lease_id}</td>
        <td class="mono">[${h.range[0]}, ${h.range[1]})</td>
        <td class="mono">${pad}</td><td></td>`;
      const btn = document.createElement("button");
      btn.textContent = "继续";
      btn.className = "ghost";
      btn.addEventListener("click", async () => {
        try {
          const out = await api("POST", `/api/holds/${encodeURIComponent(h.request_id)}/continue`);
          show($("#write-out"), out, out.status === "written" ? "ok" : "warn");
        } catch (e) { show($("#write-out"), e.data || e.message, "bad"); }
        refresh();
      });
      tr.lastElementChild.appendChild(btn);
      tbody.appendChild(tr);
    }
  }

  function renderHandoffLog(data) {
    const log = $("#handoff-log");
    log.innerHTML = "";
    if (!data.handoffs.length) {
      log.innerHTML = `<div class="row"><span>—</span><span>尚无移交</span></div>`;
      return;
    }
    for (const h of [...data.handoffs].reverse()) {
      const row = document.createElement("div");
      row.className = "row";
      row.innerHTML = `<span>#${h.seq}</span><span>${h.donor_client} 锁 ${h.donor_lease} → ${h.to_client} 新锁 ${h.new_lease}，切点 ${h.split}，区间 [${h.range[0]}, ${h.range[1]})，请求 ${h.request_id}</span>`;
      log.appendChild(row);
    }
  }

  function renderHistory(hist) {
    const log = $("#history-log");
    log.innerHTML = "";
    if (!hist.leases.length) {
      log.innerHTML = `<div class="row"><span>—</span><span>尚无锁</span></div>`;
      return;
    }
    const groups = {};
    for (const l of hist.leases) {
      (groups[l.client_id] = groups[l.client_id] || []).push(l);
    }
    for (const [client, leases] of Object.entries(groups)) {
      const row = document.createElement("div");
      row.className = "row";
      row.innerHTML = `<span>${client}</span><span>` +
        leases.map((l) => `锁 ${l.lease_id} [${l.lo}, ${l.hi}) ${l.status}`).join("；") +
        `</span>`;
      log.appendChild(row);
    }
  }

  async function refresh() {
    try {
      const [status, holds, hist] = await Promise.all([
        api("GET", "/api/status"),
        api("GET", "/api/holds"),
        api("GET", "/api/history"),
      ]);
      setConn(true);
      renderLeases(status);
      renderHolds(holds);
      renderHandoffLog(status);
      renderHistory(hist);
    } catch (e) {
      setConn(false);
    }
  }

  $("#refresh").addEventListener("click", refresh);

  $("#acquire-form").addEventListener("submit", async (ev) => {
    ev.preventDefault();
    const f = ev.target;
    const payload = {
      client_id: f.client_id.value.trim(),
      lo: Number(f.lo.value),
      hi: Number(f.hi.value),
      request_id: f.request_id.value.trim() || rid(),
    };
    try {
      const out = await api("POST", "/api/leases", payload,
        { "X-Client-Id": payload.client_id, "X-Request-Id": payload.request_id });
      show($("#acquire-out"), out, "ok");
    } catch (e) { show($("#acquire-out"), e.data || e.message, "bad"); }
    refresh();
  });

  $("#write-form").addEventListener("submit", async (ev) => {
    ev.preventDefault();
    const f = ev.target;
    const hold = f.hold.checked;
    const payload = {
      lease_id: Number(f.lease_id.value),
      lo: Number(f.lo.value),
      hi: Number(f.hi.value),
      request_id: f.request_id.value.trim() || rid(),
    };
    if (f.text.value.trim()) {
      payload.text = f.text.value;
      // Empty pad field means "no padding"; 0 is a valid, explicit pad byte.
      if (f.pad_byte.value.trim() !== "") {
        payload.pad_byte = Number(f.pad_byte.value);
      }
    } else {
      payload.data_hex = "00".repeat(payload.hi - payload.lo);
    }
    try {
      const out = await api("POST", hold ? "/api/holds" : "/api/writes", payload,
        { "X-Lease-Id": String(payload.lease_id), "X-Request-Id": payload.request_id });
      show($("#write-out"), out,
        out.status === "written" ? "ok" : out.status === "held" ? "warn" : "bad");
    } catch (e) { show($("#write-out"), e.data || e.message, "bad"); }
    refresh();
  });

  $("#handoff-form").addEventListener("submit", async (ev) => {
    ev.preventDefault();
    const f = ev.target;
    const lid = Number(f.lease_id.value);
    const payload = {
      to_client: f.to_client.value.trim(),
      split: Number(f.split.value),
      request_id: f.request_id.value.trim() || rid(),
    };
    try {
      const out = await api("POST", `/api/leases/${lid}/handoff`, payload,
        { "X-Request-Id": payload.request_id });
      show($("#handoff-out"), out, "ok");
    } catch (e) { show($("#handoff-out"), e.data || e.message, "bad"); }
    refresh();
  });

  $("#read-form").addEventListener("submit", async (ev) => {
    ev.preventDefault();
    const f = ev.target;
    try {
      const out = await api("GET",
        `/api/leases/${f.lease_id.value}/read?lo=${f.lo.value}&hi=${f.hi.value}`);
      show($("#read-out"), out, "ok");
    } catch (e) { show($("#read-out"), e.data || e.message, "bad"); }
  });

  $("#spot-form").addEventListener("submit", async (ev) => {
    ev.preventDefault();
    const f = ev.target;
    try {
      const out = await api("GET",
        `/api/disk?lo=${f.lo.value}&hi=${f.hi.value}`);
      show($("#spot-out"), out, "ok");
    } catch (e) { show($("#spot-out"), e.data || e.message, "bad"); }
  });

  $("#history-form").addEventListener("submit", async (ev) => {
    ev.preventDefault();
    const seq = ev.target.seq.value.trim();
    try {
      const out = await api("GET", "/api/history" + (seq ? `?seq=${seq}` : ""));
      show($("#history-out"), out, "ok");
    } catch (e) { show($("#history-out"), e.data || e.message, "bad"); }
  });

  $("#history-now").addEventListener("click", async () => {
    try {
      show($("#history-out"), await api("GET", "/api/history"), "ok");
    } catch (e) { show($("#history-out"), e.data || e.message, "bad"); }
  });

  refresh();
  setInterval(refresh, 4000);
})();
