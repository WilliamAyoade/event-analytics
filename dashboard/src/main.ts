// Polls the analytics node and renders a per-minute chart and a top-types table. No framework.
const API = new URLSearchParams(location.search).get("api") ?? "http://localhost:8002";
const POLL_MS = 5000;

interface Bucket { bucket: string; count: number }
interface TopRow { type: string; count: number }
interface Health { rows_written: number; stream_len: number; pending: number }

async function get<T>(path: string): Promise<T> {
  const r = await fetch(`${API}${path}`);
  if (!r.ok) throw new Error(`${path}: ${r.status}`);
  return r.json() as Promise<T>;
}

const fmt = new Intl.NumberFormat();
const el = (id: string) => document.getElementById(id)!;

function drawChart(canvas: HTMLCanvasElement, data: Bucket[]): void {
  const dpr = window.devicePixelRatio || 1;
  const w = canvas.clientWidth, h = canvas.clientHeight;
  canvas.width = w * dpr; canvas.height = h * dpr;
  const ctx = canvas.getContext("2d")!;
  ctx.scale(dpr, dpr);
  ctx.clearRect(0, 0, w, h);
  if (data.length === 0) { ctx.fillText("no data in window", 8, 20); return; }
  const pad = { l: 48, r: 8, t: 8, b: 20 };
  const max = Math.max(...data.map(d => d.count));
  const x = (i: number) => pad.l + (i / Math.max(1, data.length - 1)) * (w - pad.l - pad.r);
  const y = (v: number) => h - pad.b - (v / max) * (h - pad.t - pad.b);
  ctx.strokeStyle = "#ddd"; ctx.fillStyle = "#666"; ctx.font = "11px system-ui";
  for (const f of [0, 0.5, 1]) {
    const v = Math.round(max * f);
    ctx.beginPath(); ctx.moveTo(pad.l, y(v)); ctx.lineTo(w - pad.r, y(v)); ctx.stroke();
    ctx.fillText(fmt.format(v), 4, y(v) + 4);
  }
  ctx.strokeStyle = "#2563eb"; ctx.lineWidth = 2; ctx.beginPath();
  data.forEach((d, i) => (i ? ctx.lineTo(x(i), y(d.count)) : ctx.moveTo(x(i), y(d.count))));
  ctx.stroke();
  const label = (s: string) => new Date(s).toLocaleTimeString([], { hour: "2-digit", minute: "2-digit" });
  ctx.fillText(label(data[0].bucket), pad.l, h - 4);
  ctx.fillText(label(data[data.length - 1].bucket), w - pad.r - 40, h - 4);
}

function renderTop(rows: TopRow[]): void {
  const t = el("top") as HTMLTableElement;
  t.replaceChildren();
  for (const r of rows) {
    const tr = t.insertRow();
    tr.insertCell().textContent = r.type;
    const c = tr.insertCell(); c.className = "n"; c.textContent = fmt.format(r.count);
  }
}

async function tick(): Promise<void> {
  try {
    const [counts, top, health, uniq] = await Promise.all([
      get<Bucket[]>("/v1/query/counts?bucket=minute"),
      get<TopRow[]>("/v1/query/top?dim=type&k=8"),
      get<Health>("/v1/health"),
      get<{ approx_unique_users: number }>("/v1/query/uniques"),
    ]);
    drawChart(el("chart") as HTMLCanvasElement, counts);
    renderTop(top);
    el("rows").textContent = fmt.format(health.rows_written);
    el("backlog").textContent = fmt.format(health.stream_len);
    el("uniques").textContent = fmt.format(uniq.approx_unique_users);
  } catch (err) {
    console.error(err);
  } finally {
    setTimeout(tick, POLL_MS);
  }
}

tick();
