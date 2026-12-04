/* QPACK 阻塞模拟台前端逻辑（原生 JS，无依赖）。 */

const $ = (id) => document.getElementById(id);
let state = null;

async function call(url, body) {
  const opts = body === undefined
    ? { method: "GET" }
    : { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(body) };
  const resp = await fetch(url, opts);
  const data = await resp.json();
  if (!resp.ok) throw new Error(data.error || `HTTP ${resp.status}`);
  return data;
}

function refresh(s) {
  state = s;
  renderStreams();
  renderAckBoard();
  renderPending();
  renderHistory();
  renderEvents();
  renderEncoderStatus();
}

function renderEncoderStatus() {
  const el = $("encoder-status");
  if (!state) {
    el.textContent = "编码器流：未初始化";
    el.className = "status-pill";
    return;
  }
  if (state.encoder_paused) {
    el.textContent = "编码器流：已暂停（指令排队中，不发送）";
    el.className = "status-pill paused";
  } else {
    el.textContent = "编码器流：运行中";
    el.className = "status-pill running";
  }
  $("budget-adjust").placeholder = state.budget;
}

function badge(st) {
  const map = {
    queued: ["queued", "排队中"],
    waiting: ["waiting", "等待表项"],
    delivered: ["delivered", "已交付"],
    error: ["error", "解码错误"],
  };
  const [cls, text] = map[st] || ["queued", st];
  return `<span class="badge ${cls}">${text}</span>`;
}

function renderStreams() {
  const tb = $("streams-table").querySelector("tbody");
  if (!state || !state.streams.length) {
    tb.innerHTML = `<tr><td colspan="10" style="color:var(--muted)">尚无请求流</td></tr>`;
    return;
  }
  tb.innerHTML = state.streams.map((s) => `
    <tr>
      <td class="mono">${s.stream_id}</td>
      <td class="mono">${escapeHtml(s.path)}</td>
      <td>${badge(s.state)}</td>
      <td>${s.created_tick}</td>
      <td>${s.delivered_tick ?? "—"}</td>
      <td class="mono">${s.ric ?? 0}</td>
      <td class="mono">${s.header_block_len}B<div class="hex small">${s.header_block_hex}</div></td>
      <td class="mono">${s.encoder_bytes_hex ? s.encoder_bytes_hex.length / 2 + "B" : "无"}
        ${s.encoder_bytes_hex ? `<div class="hex small">${s.encoder_bytes_hex}</div>` : ""}</td>
      <td class="mono">${s.bytes_sent}/${s.header_block_len}B</td>
      <td class="small mono">${s.decoded_headers
        ? s.decoded_headers.map(([n, v]) => `${escapeHtml(n)}:${escapeHtml(v)}`).join("<br>")
        : "—"}</td>
    </tr>`).join("");
}

function renderAckBoard() {
  const el = $("ack-board");
  if (!state) { el.innerHTML = ""; return; }
  const fbQueued = state.inserts_feedback_queued ?? 0;
  el.innerHTML = `
    <div>提前确认（early_ack）：<strong>${state.early_ack ? "开启" : "关闭"}</strong></div>
    <div>解码器已收齐的完整插入数 inserts_seen：<strong>${state.inserts_seen}</strong></div>
    <div>已入反馈队列覆盖到的插入数（ICI/节确认去重高水位）：<strong>${fbQueued}</strong></div>
    <div>编码器收齐反馈后已确认插入数 inserts_acknowledged：<strong>${state.inserts_acknowledged}</strong></div>
    <div>节确认 Section ACK 累计实发：<strong>${state.section_ack_bytes_sent}B</strong>
      ｜ Insert Count Increment 累计实发：<strong>${state.ici_bytes_sent}B</strong></div>`;
}

function renderPending() {
  const box = $("pending-view");
  if (!state) { box.innerHTML = ""; return; }
  const entries = Object.entries(state.pending);
  if (!entries.length) {
    box.innerHTML = `<span style="color:var(--muted)">所有队列已清空</span>`;
    return;
  }
  box.innerHTML = entries.map(([sid, chunks]) => {
    const pausedTag = labelOf(sid) === "encoder" && state.encoder_paused
      ? ` <span class="badge waiting">已暂停</span>` : "";
    return `<div class="stream-box">
      <h3>流 ${escapeHtml(labelOf(sid))} (id=${sid})${pausedTag}</h3>
      ${chunks.map((c) => `<span class="chip"><span class="kind">${escapeHtml(c.kind)}</span>
        ${c.fb_type ? `[${escapeHtml(c.fb_type)}] ` : ""}${c.len}B · ${escapeHtml(c.label)}${c.ref_stream !== null ? ` · ref流${c.ref_stream}` : ""}
        <span class="hex">${c.hex_preview}…</span></span>`).join("")}
    </div>`;
  }).join("");
}

function labelOf(sid) {
  sid = Number(sid);
  if (sid === 6) return "encoder";
  if (sid === 10) return "decoder";
  return `request/${sid}`;
}

function renderHistory() {
  const tb = $("history-table").querySelector("tbody");
  tb.innerHTML = state.history.map((h) => {
    const per = Object.entries(h.per_stream)
      .map(([k, v]) => `${k}:${v}B`).join("，") || "—";
    return `<tr>
      <td>${h.tick}</td>
      <td>${h.budget}B</td>
      <td class="mono"><strong>${h.bytes_sent}</strong>B</td>
      <td class="mono small">${per}</td>
      <td class="mono">${h.section_ack_bytes ? h.section_ack_bytes + "B" : "—"}</td>
      <td class="mono">${h.ici_bytes ? h.ici_bytes + "B" : "—"}</td>
      <td class="mono">${h.inserts_seen ?? 0}</td>
      <td class="mono"><strong>${h.inserts_acknowledged ?? 0}</strong>${h.inserts_acknowledged_delta ? ` (+${h.inserts_acknowledged_delta})` : ""}</td>
      <td class="mono">${h.delivered.length ? h.delivered.join(", ") : "—"}</td>
      <td class="mono">${h.blocked_now.length ? h.blocked_now.join(", ") : "—"}</td>
      <td>${h.encoder_paused ? '<span class="badge waiting">暂停</span>' : '<span class="badge delivered">运行</span>'}</td>
    </tr>`;
  }).join("") || `<tr><td colspan="11" style="color:var(--muted)">尚未推进任何拍</td></tr>`;
}

function renderEvents() {
  const ol = $("event-log");
  ol.innerHTML = state.event_log.slice().reverse().map((e) =>
    `<li><span class="kind-${e.kind}">[${e.kind}]</span> 拍${e.tick} — ${escapeHtml(e.message)}</li>`
  ).join("");
}

function escapeHtml(t) {
  return String(t).replace(/[&<>"']/g, (c) =>
    ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));
}

// ---- 事件绑定 ----
$("btn-init").onclick = async () => {
  try {
    refresh(await call("/api/session", {
      max_blocked: Number($("max-blocked").value),
      budget: Number($("budget").value),
      early_ack: $("early-ack").checked,
    }));
  } catch (e) { alert(e.message); }
};

$("btn-sample").onclick = async () => {
  try {
    refresh(await call("/api/sample/blocking", {
      max_blocked: Number($("max-blocked").value),
      budget: Number($("budget").value),
      early_ack: $("early-ack").checked,
    }));
  } catch (e) { alert(e.message); }
};

$("btn-sample-early").onclick = async () => {
  try {
    $("max-blocked").value = 1;
    $("early-ack").checked = true;
    refresh(await call("/api/sample/early-ack", {
      budget: Number($("budget").value) || 4,
    }));
  } catch (e) { alert(e.message); }
};

$("btn-tick").onclick = async () => {
  try {
    const r = await call("/api/tick");
    refresh(r.state);
  } catch (e) { alert(e.message); }
};

$("btn-pause").onclick = async () => {
  try { refresh(await call("/api/encoder/pause")); } catch (e) { alert(e.message); }
};
$("btn-resume").onclick = async () => {
  try { refresh(await call("/api/encoder/resume")); } catch (e) { alert(e.message); }
};

$("btn-budget").onclick = async () => {
  try {
    refresh(await call("/api/budget", { budget: Number($("budget-adjust").value) }));
  } catch (e) { alert(e.message); }
};

$("btn-add-request").onclick = async () => {
  try {
    const r = await call("/api/request", {
      path: $("req-path").value,
      method: $("req-method").value,
      headers: $("req-headers").value,
    });
    refresh(r.state);
  } catch (e) { alert(e.message); }
};

$("btn-decode").onclick = async () => {
  try {
    const url = `/api/decode?kind=${$("decode-kind").value}&hex=${encodeURIComponent($("decode-hex").value)}`;
    const r = await call(url);
    $("decode-out").textContent = JSON.stringify(r, null, 2);
  } catch (e) {
    $("decode-out").textContent = e.message;
  }
};
