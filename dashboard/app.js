(() => {
  const LOADGEN = `${location.protocol}//${location.hostname}:8002`;
  const STATS_TTL_MS = 2500;
  const statsByInstance = new Map();
  let alertBuffer = [];
  const WS_URL = `ws://${location.host}/ws`;

  const rpsEl = document.getElementById("rps");
  const fraudEl = document.getElementById("fraud");
  const rpsLabel = document.getElementById("rps-label");
  const fraudLabel = document.getElementById("fraud-label");
  const statusEl = document.getElementById("status");
  const alertsEl = document.getElementById("alerts");

  function sliderToRps(v) {
    const t = Number(v) / 100;
    return Math.round(100 * Math.pow(1000, t));
  }

  function rpsToSlider(rps) {
    const clamped = Math.min(100000, Math.max(100, Number(rps) || 100));
    return Math.round((Math.log(clamped / 100) / Math.log(1000)) * 100);
  }

  function currentMode() {
    const el = document.querySelector('input[name="mode"]:checked');
    return el ? el.value : "kafka";
  }

  function syncLabels() {
    rpsLabel.textContent = String(sliderToRps(rpsEl.value));
    fraudLabel.textContent = `${fraudEl.value}%`;
  }

  let pushTimer = null;
  function schedulePush() {
    syncLabels();
    clearTimeout(pushTimer);
    pushTimer = setTimeout(pushConfig, 150);
  }

  async function pushConfig() {
    const body = {
      rps: sliderToRps(rpsEl.value),
      fraud_rate: Number(fraudEl.value) / 100,
      mode: currentMode(),
    };
    try {
      const res = await fetch(`${LOADGEN}/config`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify(body),
      });
      if (!res.ok) throw new Error(`HTTP ${res.status}`);
      statusEl.textContent = `target ${body.rps} rps · ${body.mode} · fraud ${(body.fraud_rate * 100).toFixed(0)}%`;
    } catch (err) {
      statusEl.textContent = `config error: ${err.message}`;
    }
  }

  async function loadConfig() {
    try {
      const res = await fetch(`${LOADGEN}/config`);
      if (!res.ok) throw new Error(`HTTP ${res.status}`);
      const cfg = await res.json();
      rpsEl.value = String(rpsToSlider(cfg.rps));
      fraudEl.value = String(Math.round((cfg.fraud_rate || 0) * 100));
      const mode = cfg.mode === "http" ? "http" : "kafka";
      const radio = document.querySelector(`input[name="mode"][value="${mode}"]`);
      if (radio) radio.checked = true;
      syncLabels();
      statusEl.textContent = `loaded · ${cfg.rps} rps`;
    } catch (err) {
      statusEl.textContent = `loadgen offline: ${err.message}`;
      syncLabels();
    }
  }

  function renderAlerts() {
    const batch = alertBuffer.slice(-50);
    alertBuffer = [];
    for (const data of batch) {
      const li = document.createElement("li");
      if (data.decision === "decline") li.classList.add("decline");
      const amount = data.amount ?? "?";
      const score = typeof data.score === "number" ? data.score.toFixed(2) : data.score;
      li.textContent = `${data.decision} · ${data.account_id} · ${amount} · score=${score}`;
      alertsEl.prepend(li);
    }
    while (alertsEl.children.length > 50) alertsEl.removeChild(alertsEl.lastChild);
  }

  function renderStats() {
    const now = Date.now();
    let approve = 0, review = 0, decline = 0, p99 = 0;
    for (const [instance, entry] of statsByInstance) {
      if (now - entry.at > STATS_TTL_MS) {
        statsByInstance.delete(instance);
        continue;
      }
      approve += entry.data.approve_per_s || 0;
      review += entry.data.review_per_s || 0;
      decline += entry.data.decline_per_s || 0;
      p99 = Math.max(p99, Number(entry.data.e2e_p99_ms || 0));
    }
    document.getElementById("approve").textContent = String(approve);
    document.getElementById("review").textContent = String(review);
    document.getElementById("decline").textContent = String(decline);
    document.getElementById("p99").textContent = `${p99.toFixed(0)} ms`;
  }

  function connectWs() {
    const ws = new WebSocket(WS_URL);
    ws.onopen = () => {
      statusEl.dataset.ws = "up";
    };
    ws.onclose = () => {
      setTimeout(connectWs, 1500);
    };
    ws.onmessage = (ev) => {
      let msg;
      try {
        msg = JSON.parse(ev.data);
      } catch {
        return;
      }
      if (msg.type === "heartbeat") return;
      const channel = msg.channel;
      const data = msg.data;
      if (channel === "stats.tick" && data) {
        statsByInstance.set(data.instance || "default", { data, at: Date.now() });
      } else if (channel && String(channel).startsWith("alerts.") && data) {
        alertBuffer.push(data);
        if (alertBuffer.length > 500) alertBuffer = alertBuffer.slice(-50);
      }
    };
  }

  rpsEl.addEventListener("input", schedulePush);
  fraudEl.addEventListener("input", schedulePush);
  document.querySelectorAll('input[name="mode"]').forEach((el) => {
    el.addEventListener("change", schedulePush);
  });

  setInterval(renderAlerts, 250);
  setInterval(renderStats, 500);
  loadConfig();
  connectWs();
})();
