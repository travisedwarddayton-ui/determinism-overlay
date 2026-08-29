/* determinism-overlay — the illustration.
 *
 * One idea, told as a loop: an LLM is a stochastic function (same prompt,
 * different draws). LangGraph wraps it in a FIXED control-flow graph —
 * schema contract + evaluator gates + a bounded refine loop — that accepts a
 * draw only when it passes. The core stays probabilistic; the system becomes
 * deterministic. Autoplays; snaps to a live LangGraph run via /events (SSE).
 *
 * Everything is drawn in a 2560x1440 "design space" and scaled to fit, so the
 * same scene reads on an OBS 1440p canvas and on a laptop browser.
 */
(() => {
"use strict";

const DW = 2560, DH = 1440;
const C = {
  ink:"#e8eef6", mut:"#8aa0b8", dim:"#5d7488",
  accent:"#39d0ff", accent2:"#7c5cff", good:"#46e0a0", warn:"#ffcf5c", hot:"#ff6b6b",
  glass:"rgba(18,26,36,0.55)", railIdle:"rgba(120,150,180,0.16)",
  frameStroke:"rgba(124,92,255,0.35)", frameFill:"rgba(20,28,44,0.28)",
};
const MONO = '600 ${px}px "JetBrains Mono","SF Mono",ui-monospace,monospace';
const SANS = '500 ${px}px "Inter",system-ui,sans-serif';
const mono = px => MONO.replace("${px}", px);
const sans = px => SANS.replace("${px}", px);

// ---------- canvas / fit ----------
const cv = document.getElementById("stage");
const ctx = cv.getContext("2d");
let scale = 1, ox = 0, oy = 0, dpr = 1;
function fit() {
  dpr = Math.min(window.devicePixelRatio || 1, 2);
  const w = window.innerWidth, h = window.innerHeight;
  cv.width = w * dpr; cv.height = h * dpr;
  cv.style.width = w + "px"; cv.style.height = h + "px";
  scale = Math.min(w / DW, h / DH);
  ox = (w - DW * scale) / 2;
  oy = (h - DH * scale) / 2;
}
window.addEventListener("resize", fit);
fit();

// ---------- geometry ----------
const N = {
  prompt: { x: 120, y: 660, w: 180, h: 120 },
  core:   { cx: 700, cy: 740, r: 150 },
  schema: { x: 1070, y: 545, w: 260, h: 130 },
  output: { x: 2180, y: 655, w: 300, h: 170 },
  frame:  { x: 380, y: 470, w: 1670, h: 560 },
};
// three evaluator gates, stacked
const GATES = [
  { label: "GROUNDEDNESS", crit: "≥ 0.80" },
  { label: "FAITHFULNESS", crit: "consistent" },
  { label: "SCORE",        crit: "≥ τ" },
];
const GATE = { x: 1530, w: 330, h: 78, gap: 22, cy: 760 };
function gateRect(i) {
  const total = GATES.length * GATE.h + (GATES.length - 1) * GATE.gap;
  const top = GATE.cy - total / 2;
  return { x: GATE.x, y: top + i * (GATE.h + GATE.gap), w: GATE.w, h: GATE.h };
}

// flow paths (polylines) — the fixed wiring of the graph
const P = {
  in:     [P_(300,720),P_(430,720),P_(500,740),P_(550,740)],
  toSchema:[P_(850,740),P_(960,740),P_(960,610),P_(1070,610)],
  toEval: [P_(1330,610),P_(1440,610),P_(1440,760),P_(1530,760)],
  toOut:  [P_(1860,760),P_(2010,760),P_(2010,740),P_(2180,740)],
  refine: [P_(1695,876),P_(1695,975),P_(700,975),P_(700,890)],
};
function P_(x, y) { return { x, y }; }

// ---------- story (autoplay timeline) ----------
const STORY = [
  { key:"prompt",  dur:1.7, status:"prompt received",  iter:0, gates:0, temp:"0.70",
    cap:"A prompt enters the system." },
  { key:"sample",  dur:2.4, status:"sampling",         iter:1, gates:0, temp:"0.70",
    cap:"The LLM samples a draw — temperature > 0, so every draw differs." },
  { key:"schema",  dur:2.0, status:"parsing",          iter:1, gates:0, temp:"0.70",
    cap:"Schema contract: malformed draws are rejected — only valid structure passes." },
  { key:"eval",    dur:2.8, status:"evaluating",       iter:1, gates:1, temp:"0.70", fail:true,
    cap:"Evaluator gates score the draw. Groundedness 0.63 < 0.80 — the gate fails." },
  { key:"refine",  dur:2.1, status:"refining",         iter:1, gates:0, temp:"0.70",
    cap:"Fail → bounded refine loop: the critique is fed back into the core." },
  { key:"sample",  dur:2.0, status:"re-sampling",      iter:2, gates:0, temp:"0.70",
    cap:"Re-sample with the critique as added context — a fresh draw." },
  { key:"schema",  dur:1.4, status:"parsing",          iter:2, gates:0, temp:"0.70",
    cap:"Schema contract: structure valid." },
  { key:"eval",    dur:2.8, status:"evaluating",       iter:2, gates:3, temp:"0.70",
    cap:"All gates pass: grounded, faithful, score ≥ τ." },
  { key:"commit",  dur:2.8, status:"committing",       iter:2, gates:3, temp:"0.70",
    cap:"Accepted → deterministic output: validated, grounded, reproducible." },
  { key:"hold",    dur:2.0, status:"converged",        iter:2, gates:3, temp:"0.70",
    cap:"Same harness, any prompt: stochastic inside, deterministic outside." },
];
const TOTAL = STORY.reduce((s, b) => s + b.dur, 0);

// ---------- live (SSE) override ----------
let live = null;          // { beat, ts } when a real run drives us
function applyLive(ev) {
  // map an emitted phase to a story-shaped beat
  const beat = {
    key: ev.phase || "sample", status: ev.status || ev.phase || "running",
    iter: ev.iter ?? 1, gates: ev.gates ?? 0, temp: (ev.temp ?? 0.7).toFixed(2),
    fail: ev.result === "fail", cap: ev.caption || "",
  };
  live = { beat, ts: tNow };
}
try {
  const es = new EventSource("/events");
  es.onmessage = (m) => {
    let ev; try { ev = JSON.parse(m.data); } catch { return; }
    if (ev.type === "beat") applyLive(ev);
    if (ev.type === "mode" && ev.mode === "autoplay") live = null;
  };
  es.onerror = () => {};
} catch {}

// ---------- helpers ----------
function rr(x, y, w, h, r) {
  ctx.beginPath();
  ctx.moveTo(x + r, y);
  ctx.arcTo(x + w, y, x + w, y + h, r);
  ctx.arcTo(x + w, y + h, x, y + h, r);
  ctx.arcTo(x, y + h, x, y, r);
  ctx.arcTo(x, y, x + w, y, r);
  ctx.closePath();
}
function node(x, y, w, h, o = {}) {
  rr(x, y, w, h, o.r ?? 20);
  ctx.fillStyle = o.fill ?? C.glass; ctx.fill();
  if (o.glow) { ctx.save(); ctx.shadowColor = o.accent; ctx.shadowBlur = o.glow; ctx.fill(); ctx.restore(); }
  ctx.lineWidth = o.lw ?? 2;
  ctx.strokeStyle = o.stroke ?? "rgba(150,180,210,0.25)";
  ctx.stroke();
}
function label(text, x, y, px, color, align = "center", font = mono) {
  ctx.font = font(px); ctx.fillStyle = color; ctx.textAlign = align;
  ctx.textBaseline = "middle"; ctx.fillText(text, x, y);
}
function polyLen(pts) {
  const segs = []; let total = 0;
  for (let i = 0; i < pts.length - 1; i++) {
    const L = Math.hypot(pts[i+1].x - pts[i].x, pts[i+1].y - pts[i].y);
    segs.push(L); total += L;
  }
  return { segs, total };
}
function polyAt(pts, f) {
  const { segs, total } = polyLen(pts);
  let d = Math.max(0, Math.min(1, f)) * total;
  for (let i = 0; i < segs.length; i++) {
    if (d <= segs[i] || i === segs.length - 1) {
      const t = segs[i] ? d / segs[i] : 0;
      return { x: pts[i].x + (pts[i+1].x - pts[i].x) * t,
               y: pts[i].y + (pts[i+1].y - pts[i].y) * t };
    }
    d -= segs[i];
  }
  return pts[pts.length - 1];
}
function rail(pts, color = C.railIdle, w = 3) {
  ctx.beginPath(); ctx.moveTo(pts[0].x, pts[0].y);
  for (let i = 1; i < pts.length; i++) ctx.lineTo(pts[i].x, pts[i].y);
  ctx.strokeStyle = color; ctx.lineWidth = w; ctx.lineJoin = "round"; ctx.stroke();
  // arrowhead at the end
  const a = pts[pts.length - 2], b = pts[pts.length - 1];
  const ang = Math.atan2(b.y - a.y, b.x - a.x), s = 13;
  ctx.beginPath();
  ctx.moveTo(b.x, b.y);
  ctx.lineTo(b.x - s * Math.cos(ang - 0.4), b.y - s * Math.sin(ang - 0.4));
  ctx.lineTo(b.x - s * Math.cos(ang + 0.4), b.y - s * Math.sin(ang + 0.4));
  ctx.closePath(); ctx.fillStyle = color; ctx.fill();
}
function particles(pts, color, n = 6, speed = 0.45, r = 7) {
  ctx.save();
  for (let i = 0; i < n; i++) {
    const f = (tNow * speed + i / n) % 1;
    const p = polyAt(pts, f);
    ctx.beginPath(); ctx.arc(p.x, p.y, r, 0, 7);
    ctx.fillStyle = color; ctx.shadowColor = color; ctx.shadowBlur = 20; ctx.fill();
  }
  ctx.restore();
}

// ---------- the LLM core (stochastic blob) ----------
function drawCore(active) {
  const { cx, cy, r } = N.core;
  // halo
  const g = ctx.createRadialGradient(cx, cy, r * 0.2, cx, cy, r * 1.5);
  g.addColorStop(0, active ? "rgba(255,107,107,0.30)" : "rgba(124,92,255,0.16)");
  g.addColorStop(1, "rgba(0,0,0,0)");
  ctx.fillStyle = g; ctx.beginPath(); ctx.arc(cx, cy, r * 1.5, 0, 7); ctx.fill();
  // body
  ctx.beginPath(); ctx.arc(cx, cy, r, 0, 7);
  ctx.fillStyle = "rgba(16,22,34,0.85)";
  ctx.fill();
  ctx.lineWidth = 2.5;
  ctx.strokeStyle = active ? C.hot : "rgba(124,92,255,0.55)";
  ctx.save(); ctx.shadowColor = ctx.strokeStyle; ctx.shadowBlur = active ? 30 : 14; ctx.stroke(); ctx.restore();
  // stochastic noise field (flickering samples) — the heart of the metaphor
  ctx.save();
  ctx.beginPath(); ctx.arc(cx, cy, r - 8, 0, 7); ctx.clip();
  const dots = 46;
  for (let i = 0; i < dots; i++) {
    const a = i * 2.39996 + tNow * 0.6;            // golden-angle scatter, slow drift
    const rad = (r - 16) * (0.25 + 0.7 * fract(Math.sin(i * 91.7) * 0.5 + 0.5 + tNow * 0.13));
    const jx = Math.sin(tNow * 3 + i) * 6, jy = Math.cos(tNow * 2.6 + i * 1.7) * 6;
    const x = cx + Math.cos(a) * rad + jx, y = cy + Math.sin(a) * rad + jy;
    const tw = 0.4 + 0.6 * (0.5 + 0.5 * Math.sin(tNow * 5 + i));
    ctx.beginPath(); ctx.arc(x, y, 2.4, 0, 7);
    ctx.fillStyle = `rgba(57,208,255,${tw.toFixed(3)})`;
    ctx.fill();
  }
  ctx.restore();
  // labels
  label("LLM CORE", cx, cy - 12, 26, C.ink);
  label("stochastic · temperature > 0", cx, cy + 18, 15, active ? C.hot : C.mut);
}
function fract(x) { return x - Math.floor(x); }

// ghost candidate draws fanning out of the core during sampling
function drawCandidates(p) {
  const { cx, cy, r } = N.core;
  for (let i = 0; i < 3; i++) {
    const oy2 = (i - 1) * 58;
    const ease = Math.min(1, p * 1.4);
    const x = cx + r + 30 + ease * 70 + Math.sin(tNow * 3 + i) * 4;
    const y = cy + oy2 + Math.cos(tNow * 2 + i) * 4;
    const alpha = (0.20 + 0.20 * i) * (1 - Math.abs(p - 0.5) * 0.6);
    ctx.globalAlpha = Math.max(0, alpha);
    node(x - 34, y - 16, 68, 32, { r: 8, fill: "rgba(57,208,255,0.10)",
      stroke: "rgba(57,208,255,0.45)", lw: 1.5 });
    ctx.globalAlpha = 1;
  }
}

// ---------- evaluator gates ----------
function drawGates(state /* {idx active, passed:int, fail:bool} */) {
  for (let i = 0; i < GATES.length; i++) {
    const g = gateRect(i);
    let col = C.dim, glow = 0, mark = "";
    const passed = i < state.passed;
    if (passed) { col = C.good; glow = 16; mark = "✓"; }
    else if (state.fail && i === state.passed) { col = C.hot; glow = 18; mark = "✗"; }
    else if (state.active) { col = C.accent; glow = 10; }
    node(g.x, g.y, g.w, g.h, { r: 14, glow, accent: col,
      stroke: col === C.dim ? "rgba(150,180,210,0.22)" : col, lw: 2 });
    label(GATES[i].label, g.x + 22, g.y + g.h / 2 - 11, 18, col === C.dim ? C.mut : C.ink, "left");
    label(GATES[i].crit, g.x + 22, g.y + g.h / 2 + 13, 14, C.mut, "left");
    if (mark) label(mark, g.x + g.w - 30, g.y + g.h / 2, 30, col, "center");
  }
}

// ---------- per-frame state derived from current beat ----------
function beatState() {
  if (live && (tNow - live.ts) < 12) {
    const b = live.beat;
    return { b, p: Math.min(1, (tNow - live.ts) / 1.6), liveMode: true };
  }
  const cyc = tNow % TOTAL;
  let acc = 0, b = STORY[0], p = 0;
  for (const s of STORY) {
    if (cyc < acc + s.dur) { b = s; p = (cyc - acc) / s.dur; break; }
    acc += s.dur;
  }
  return { b, p, liveMode: false };
}

// ---------- render ----------
let tNow = 0, t0 = null, lastKey = "";
function render(ts) {
  if (t0 === null) t0 = ts;
  tNow = (ts - t0) / 1000;
  const { b, p, liveMode } = beatState();

  ctx.setTransform(1, 0, 0, 1, 0, 0);
  ctx.clearRect(0, 0, cv.width, cv.height);
  ctx.setTransform(scale * dpr, 0, 0, scale * dpr, ox * dpr, oy * dpr);

  // ---- the harness frame (LangGraph: fixed, deterministic) ----
  node(N.frame.x, N.frame.y, N.frame.w, N.frame.h,
    { r: 28, fill: C.frameFill, stroke: C.frameStroke, lw: 2.5 });
  label("LANGGRAPH", N.frame.x + 28, N.frame.y + 34, 22, C.accent2, "left");
  label("DETERMINISTIC HARNESS · fixed control flow", N.frame.x + N.frame.w / 2,
    N.frame.y + 34, 18, C.mut, "center");

  // ---- rails (always visible = the fixed graph) ----
  rail(P.in); rail(P.toSchema); rail(P.toEval); rail(P.toOut);
  rail(P.refine, "rgba(255,207,92,0.20)");
  label("REFINE · bounded retries (≤ 4)", 1180, 1005, 16, C.warn, "center");

  // ---- which segments are "hot" this beat ----
  const k = b.key;
  if (k === "prompt") particles(P.in, C.accent, 5, 0.5);
  if (k === "sample") { drawCandidates(p); particles(P.in, C.accent, 3, 0.5, 5); }
  if (k === "schema") particles(P.toSchema, C.accent, 6, 0.55);
  if (k === "eval")   particles(P.toEval, b.gates >= 3 ? C.good : C.accent, 6, 0.55);
  if (k === "refine") particles(P.refine, C.warn, 7, 0.5);
  if (k === "commit" || k === "hold") particles(P.toOut, C.good, 7, 0.6);

  // ---- nodes ----
  // prompt
  node(N.prompt.x, N.prompt.y, N.prompt.w, N.prompt.h,
    { r: 16, glow: k === "prompt" ? 18 : 0, accent: C.accent,
      stroke: k === "prompt" ? C.accent : "rgba(150,180,210,0.25)" });
  label("PROMPT", N.prompt.x + N.prompt.w / 2, N.prompt.y + N.prompt.h / 2 - 10, 20, C.ink);
  label("input", N.prompt.x + N.prompt.w / 2, N.prompt.y + N.prompt.h / 2 + 16, 14, C.mut);

  // core
  drawCore(k === "sample" || k === "refine");

  // schema
  const schemaHot = k === "schema";
  node(N.schema.x, N.schema.y, N.schema.w, N.schema.h,
    { r: 16, glow: schemaHot ? 16 : 0, accent: C.accent,
      stroke: schemaHot ? C.accent : "rgba(150,180,210,0.25)" });
  label("SCHEMA", N.schema.x + N.schema.w / 2, N.schema.y + 42, 22, C.ink);
  label("CONTRACT", N.schema.x + N.schema.w / 2, N.schema.y + 70, 16, schemaHot ? C.accent : C.mut);
  label("structured output · validated parse", N.schema.x + N.schema.w / 2,
    N.schema.y + 100, 13, C.mut);

  // gates
  const passed = k === "eval" ? (b.fail ? 0 : Math.floor(p * 3 + 0.001))
              : (k === "commit" || k === "hold") ? 3
              : (b.gates >= 3 ? 3 : 0);
  drawGates({ active: k === "eval", passed: Math.min(3, passed), fail: k === "eval" && b.fail });
  label("EVALUATOR GATES", GATE.x + GATE.w / 2, gateRect(0).y - 26, 17, C.mut, "center");

  // output (lives OUTSIDE the harness — only validated draws leave)
  const done = k === "commit" || k === "hold";
  node(N.output.x, N.output.y, N.output.w, N.output.h,
    { r: 18, glow: done ? 26 : 0, accent: C.good,
      fill: done ? "rgba(70,224,160,0.12)" : "rgba(18,26,36,0.4)",
      stroke: done ? C.good : "rgba(150,180,210,0.22)", lw: done ? 2.5 : 2 });
  label("OUTPUT", N.output.x + N.output.w / 2, N.output.y + 48, 24, done ? C.ink : C.dim);
  label(done ? "validated · grounded" : "pending", N.output.x + N.output.w / 2,
    N.output.y + 84, 16, done ? C.good : C.dim);
  label(done ? "reproducible ✓" : "—", N.output.x + N.output.w / 2,
    N.output.y + 116, 16, done ? C.good : C.dim);

  // ---- DOM readout (only when the beat changes) ----
  const beatKey = (liveMode ? "L:" : "") + k + b.iter + b.gates + b.status;
  if (beatKey !== lastKey) { updateDOM(b, liveMode); lastKey = beatKey; }

  requestAnimationFrame(render);
}

// ---------- DOM chrome ----------
const $ = id => document.getElementById(id);
function updateDOM(b, liveMode) {
  $("r-status").textContent = b.status;
  $("r-temp").innerHTML = `${b.temp} <em>stochastic</em>`;
  $("r-iter").textContent = `${b.iter} / 4`;
  const g = (b.key === "commit" || b.key === "hold") ? 3 : b.gates;
  $("r-gates").innerHTML = (b.fail
    ? `<span style="color:var(--hot)">1 / 3 ✗</span>`
    : `${g} / 3${g === 3 ? " ✓" : ""}`);
  const done = b.key === "commit" || b.key === "hold";
  $("r-out").innerHTML = done
    ? `<span style="color:var(--good)">reproducible ✓</span>` : "pending";
  const cap = $("caption");
  cap.textContent = b.cap || "";
  cap.classList.remove("flash"); void cap.offsetWidth; cap.classList.add("flash");
  const m = $("mode");
  m.textContent = liveMode ? "LIVE" : "AUTOPLAY";
  m.classList.toggle("live", liveMode);
}

requestAnimationFrame(render);
})();
