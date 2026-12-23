"use strict";
// The Replay: plays back one Recording (recordings/*.json) written by `make run` or `make drill`.
// Everything shown comes from the Recording; nothing is simulated.

// Version 2 adds the Silver layer; version 1 plays until the published Recordings are re-recorded.
const SCHEMA_VERSIONS = [1, 2];
const PLAY_SECONDS = 75;          // one Run plays in 75 s at 1x
const MIN_TRAVEL = 1.4;           // a packet takes at least this long (playback seconds) to cross its wire
const SVG = "http://www.w3.org/2000/svg";
const reduceMotion = matchMedia("(prefers-reduced-motion: reduce)");
const narrow = matchMedia("(max-width: 640px)");

const $ = (id) => document.getElementById(id);
const fmt = (n) => (n ?? 0).toLocaleString("en-US");
const parseTime = (s) => (s ? Date.parse(s.replace(" ", "T").slice(0, 23) + "Z") / 1000 : null);
const clockOf = (sec) => new Date(sec * 1000).toISOString().slice(11, 19);
const minSec = (s) => `${Math.floor(s / 60)}:${String(Math.floor(s % 60)).padStart(2, "0")}`;
const median = (xs) => {
  const v = xs.filter((x) => x != null).sort((a, b) => a - b);
  if (!v.length) return null;
  const m = v.length >> 1;
  return v.length % 2 ? v[m] : (v[m - 1] + v[m]) / 2;
};
const duration = (s) => (s >= 90 ? `${Math.floor(s / 60)} min ${Math.round(s % 60)} s` : `${s.toFixed(s < 10 ? 1 : 0)} s`);

function el(tag, attrs = {}, ...children) {
  const node = document.createElement(tag);
  for (const [k, v] of Object.entries(attrs)) {
    if (k === "class") node.className = v;
    else if (k === "html") node.innerHTML = v;
    else if (k.startsWith("on")) node.addEventListener(k.slice(2), v);
    else node.setAttribute(k, v);
  }
  node.append(...children.filter((c) => c != null));
  return node;
}
function svg(tag, attrs = {}, parent) {
  const node = document.createElementNS(SVG, tag);
  for (const [k, v] of Object.entries(attrs)) node.setAttribute(k, v);
  if (parent) parent.append(node);
  return node;
}

// ---------------------------------------------------------------- model

let rec = null;     // the Recording
let model = null;   // derived timeline
const state = { playing: false, t: 0, speed: 1, last: null, statusIndex: -1, nowBatch: null };

function buildModel(r) {
  const batches = r.batches.map((b) => {
    const start = parseTime(b.started_at);
    const dur = b.duration_s ?? 2;
    return { ...b, start, dur, failed: b.outcome !== "succeeded" };
  });
  const legacy = (r.legacy_runs || []).map((l) => {
    const start = parseTime(l.started_at);
    const end = parseTime(l.finished_at) ?? start + 5;
    return { ...l, start, dur: end - start };
  });
  const t0 = Math.min(...batches.map((b) => b.start), ...legacy.map((l) => l.start)) - 5;
  const tEnd = Math.max(...batches.map((b) => b.start + b.dur), ...legacy.map((l) => l.start + l.dur)) + 10;
  const scale = (tEnd - t0) / PLAY_SECONDS; // recording seconds per playback second
  const travel = (dur) => Math.max(MIN_TRAVEL * scale, dur);
  for (const b of batches) { b.s = b.start - t0; b.arrive = b.s + (b.failed ? MIN_TRAVEL * scale * 0.5 : travel(b.dur)); }
  for (const l of legacy) { l.s = l.start - t0; l.arrive = l.s + travel(l.dur); }

  const fresh = (r.freshness || []).map((f) => ({ s: parseTime(f.at) - t0, sr: f.freshness_s, pg: f.postgres_freshness_s }));
  const liveStart = (parseTime(r.live?.started_at) ?? (r.freshness?.length ? parseTime(r.freshness[0].at) : null));
  const liveEnd = (parseTime(r.live?.ended_at) ?? (r.freshness?.length ? parseTime(r.freshness.at(-1).at) : null));

  // what the status line says, in order
  const events = [];
  const failedNumbers = new Set(batches.filter((b) => b.failed).map((b) => b.number));
  for (const b of batches) {
    if (b.failed) {
      events.push({ s: b.s + 0.2 * scale, batch: b.number,
        text: `Batch ${b.number} crashed. The drill stopped its SeaTunnel job before it read anything; Airflow marked it failed.` });
    } else if (b.number === 1) {
      events.push({ s: b.arrive, batch: 1,
        text: r.schema_version >= 2
          ? `Batch 1 copied the whole history into Bronze, ${fmt(b.documents_written)} documents; dbt built Silver, its tests passed and Gold was refreshed, ${duration(b.dur)} in all.`
          : `Batch 1 copied the whole history into StarRocks: ${fmt(b.documents_written)} documents in ${duration(b.dur)}.` });
    } else if (failedNumbers.has(b.number - 1)) {
      events.push({ s: b.arrive, batch: b.number,
        text: `Batch ${b.number} started from the crashed Batch's window at ${clockOf(parseTime(b.window_start))} and copied ${fmt(b.documents_written)} documents. Nothing was lost.` });
    } else {
      events.push({ s: b.arrive, batch: b.number,
        text: r.schema_version >= 2
          ? `Batch ${b.number} copied ${fmt(b.documents_written)} documents into Bronze, then Silver, its tests and Gold, in ${duration(b.dur)}.`
          : `Batch ${b.number} copied ${fmt(b.documents_written)} documents into StarRocks in ${duration(b.dur)}.` });
    }
  }
  for (const l of legacy) {
    const name = l.index_name.replace("_", " ");
    events.push({ s: l.arrive, text: l.outcome === "succeeded"
      ? `Legacy cron copied ${fmt(l.documents_copied)} ${name} into Postgres in ${duration(l.dur)}.`
      : `Legacy cron run for ${name} failed and will retry from the same Last-copied time.` });
  }
  if (r.drill?.injected_at) {
    events.push({ s: parseTime(r.drill.injected_at) - t0,
      text: "Two Late documents written behind the Cutoff: one 90 s back, inside the Overlap window, and one 5 minutes back, outside it." });
  }
  events.sort((a, b) => a.s - b.s);

  const span = tEnd - t0;
  events.push({ s: span - 0.01, end: true, text: endText(r) });
  return { batches, legacy, fresh, t0, span, scale, events,
    liveStart: liveStart != null ? liveStart - t0 : null, liveEnd: liveEnd != null ? liveEnd - t0 : null,
    injected: r.drill?.injected_at ? parseTime(r.drill.injected_at) - t0 : null };
}

function endText(r) {
  const o = r.counts.orders;
  if (r.drill) {
    return `Run over. Elasticsearch holds ${fmt(o.elasticsearch)} Orders; StarRocks ${fmt(o.starrocks)}, missing only the Late document outside the Overlap window; Postgres ${fmt(o.postgres)}, missing both.`;
  }
  return `Run over. All three stores hold ${fmt(o.elasticsearch)} Orders with no duplicates, and the checker passed.`;
}

// ---------------------------------------------------------------- diagram

// Where each station sits. A station is a node on a branch: `num` shows the
// documents copied so far and `fresh` how far behind the newest Order is (each
// names its pipeline's counter, sr or pg), and `step` the Batch
// step that ends there. Version 1 Recordings (made before the Bronze, Silver
// and Gold layers) keep the two-store diagram they were recorded with.
const LAYOUTS = {
  v1: {
    wide: { vb: [760, 500], src: [80, 250], hub: [280, 250], ring: 118, crash: "st",
      modern: [{ k: "st", at: [480, 140], name: "SeaTunnel · every minute", cls: "seatunnel" },
               { k: "sr", at: [668, 140], name: "StarRocks", num: "sr", fresh: "sr" }],
      legacy: [{ k: "cron", at: [480, 360], name: "Python cron · every 5 min", dy: 24 },
               { k: "pg", at: [668, 360], name: "Postgres", num: "pg", fresh: "pg" }] },
    tall: { vb: [360, 620], src: [180, 44], hub: [180, 196], ring: 92, crash: "st",
      modern: [{ k: "st", at: [92, 360], name: "SeaTunnel\nevery minute", cls: "seatunnel" },
               { k: "sr", at: [92, 486], name: "StarRocks", num: "sr", fresh: "sr" }],
      legacy: [{ k: "cron", at: [268, 360], name: "Python cron\nevery 5 min", dy: -26 },
               { k: "pg", at: [268, 486], name: "Postgres", num: "pg", fresh: "pg" }] },
  },
  v2: {
    wide: { vb: [800, 500], src: [64, 250], hub: [200, 250], ring: 96, crash: "st",
      modern: [{ k: "st", at: [320, 120], name: "SeaTunnel", sub: "every minute", cls: "seatunnel" },
               { k: "bronze", at: [405, 120], name: "Bronze", num: "sr", step: "bronze" },
               { k: "dbt", at: [490, 120], name: "dbt", sub: "+ tests" },
               { k: "silver", at: [575, 120], name: "Silver", fresh: "sr", step: "silver" },
               { k: "gold", at: [660, 120], name: "Gold", step: "gold" },
               { k: "superset", at: [745, 120], name: "Superset", reader: true }],
      legacy: [{ k: "cron", at: [320, 380], name: "Python cron", sub: "every 5 min · flatten + split" },
               { k: "pg", at: [575, 380], name: "Postgres", num: "pg", fresh: "pg" },
               { k: "metabase", at: [745, 380], name: "Metabase", reader: true }] },
    tall: { vb: [360, 800], src: [180, 44], hub: [180, 190], ring: 88, crash: "st",
      modern: [{ k: "st", at: [92, 330], name: "SeaTunnel", sub: "every minute", cls: "seatunnel" },
               { k: "bronze", at: [92, 420], name: "Bronze", num: "sr", step: "bronze" },
               { k: "dbt", at: [92, 520], name: "dbt", sub: "+ tests" },
               { k: "silver", at: [92, 600], name: "Silver", fresh: "sr", step: "silver" },
               { k: "gold", at: [92, 680], name: "Gold", step: "gold" },
               { k: "superset", at: [92, 760], name: "Superset", reader: true }],
      legacy: [{ k: "cron", at: [268, 330], name: "Python cron", sub: "every 5 min\nflatten + split", subDy: 30 },
               { k: "pg", at: [268, 470], name: "Postgres", num: "pg", fresh: "pg" },
               { k: "metabase", at: [268, 640], name: "Metabase", reader: true }] },
  },
};
const TITLES = {
  v1: "Live Orders flow into Elasticsearch. The Modern pipeline copies them with SeaTunnel into StarRocks every minute; the Legacy pipeline copies them with a Python cron job into Postgres every 5 minutes.",
  v2: "Live Orders flow into Elasticsearch. The Modern pipeline copies them every minute with SeaTunnel into the Bronze layer in StarRocks, then dbt builds and tests the Silver layer and refreshes the Gold layer, which Superset reads. The Legacy pipeline copies them every 5 minutes with a Python cron job that flattens them into Postgres, which Metabase reads.",
};
const layered = () => rec?.schema_version >= 2;
let L = null;
let refs = {};

function label(parent, x, y, text, cls = "") {
  const g = svg("g", { class: "label " + cls }, parent);
  const rect = svg("rect", { rx: 1 }, g);
  const lines = text.split("\n");
  lines.forEach((line, i) => {
    const t = svg("text", { x, y: y + i * 15 - (lines.length - 1) * 7.5, "text-anchor": "middle", "dominant-baseline": "central" }, g);
    t.textContent = line;
  });
  const box = g.getBBox();
  rect.setAttribute("x", box.x - 5); rect.setAttribute("y", box.y - 2.5);
  rect.setAttribute("width", box.width + 10); rect.setAttribute("height", box.height + 5);
  return g;
}

function drawDiagram() {
  const root = $("diagram");
  [...root.childNodes].forEach((n) => { if (n.nodeName !== "title") n.remove(); });
  const set = layered() ? LAYOUTS.v2 : LAYOUTS.v1;
  $("diagram-title").textContent = layered() ? TITLES.v2 : TITLES.v1;
  L = narrow.matches ? set.tall : set.wide;
  const tall = L === set.tall;
  root.setAttribute("viewBox", `0 0 ${L.vb[0]} ${L.vb[1]}`);
  const g = svg("g", {}, root);
  const [hx, hy] = L.hub;

  svg("circle", { class: "ring", cx: hx, cy: hy, r: L.ring }, g);
  svg("circle", { class: "ring inner", cx: hx, cy: hy, r: L.ring * 0.58 }, g);

  const wire = (pts, cls = "wire") => svg("polyline", { class: cls, points: pts.map((p) => p.join(",")).join(" ") }, g);
  wire([L.src, L.hub]);
  const flows = (branch) => branch.filter((st) => !st.reader).map((st) => st.at);
  const reads = (branch) => branch.filter((st) => st.reader);
  for (const branch of [L.modern, L.legacy]) {
    wire([L.hub, ...flows(branch)]);
    for (const st of reads(branch)) wire([flows(branch).at(-1), st.at], "wire reader");
  }
  for (const p of [L.src, ...L.modern.map((st) => st.at), ...L.legacy.map((st) => st.at)]) {
    svg("circle", { class: "joint", cx: p[0], cy: p[1], r: 3 }, g);
  }

  // Elasticsearch: a wireframe cube at the hub
  const c = 26, h = c * 0.58;
  svg("path", { class: "cube", d: `M${hx},${hy - c} L${hx + c},${hy - h} L${hx + c},${hy + h} L${hx},${hy + c} L${hx - c},${hy + h} L${hx - c},${hy - h} Z` }, g);
  svg("path", { class: "cube-in", d: `M${hx - c},${hy - h} L${hx},${hy} L${hx + c},${hy - h} M${hx},${hy} L${hx},${hy + c}` }, g);

  label(g, L.src[0], L.src[1] + (tall ? -22 : 26), "Live Orders", "");
  label(g, L.src[0] + (tall ? 78 : 0), L.src[1] + (tall ? 0 : 48), `${rec.volume?.live_orders_per_second ?? 20} per second`, "sub");
  label(g, hx, hy + c + 20, "Elasticsearch");

  refs.counters = {};
  for (const st of [...L.modern, ...L.legacy]) {
    const [x, y] = st.at;
    label(g, x, y + (st.dy ?? -22), st.name, [st.cls, st.reader ? "reader" : ""].filter(Boolean).join(" "));
    if (st.sub) label(g, x, y + (st.subDy ?? 22), st.sub, "sub");
    let below = y + 26;
    if (st.num) {
      const num = svg("text", { class: "num", x, y: below, "text-anchor": "middle" }, g);
      svg("text", { class: "cap", x, y: below + 18, "text-anchor": "middle" }, g).textContent = "documents copied";
      (refs.counters[st.num] ??= {}).num = num;
      below += 38;
    }
    if (st.fresh) {
      const fresh = svg("text", { class: "fresh", x, y: below, "text-anchor": "middle" }, g);
      (refs.counters[st.fresh] ??= {}).fresh = fresh;
    }
  }
  refs.stLabel = g.querySelector(".label.seatunnel");

  // the paths packets travel, and how far along each path each Batch step ends
  refs.modernPts = [L.hub, ...flows(L.modern)];
  refs.legacyPts = [L.hub, ...flows(L.legacy)];
  const lengths = cumulative(refs.modernPts);
  refs.marks = L.modern.filter((st) => !st.reader).map((st, i) => ({ step: st.step, at: lengths[i + 1] / lengths.at(-1) }));
  refs.crashAt = refs.marks[L.modern.findIndex((st) => st.k === L.crash)].at;
  const crash = L.modern.find((st) => st.k === L.crash);
  refs.packets = svg("g", {}, root);
  refs.stopped = svg("text", { class: "stopped", x: crash.at[0], y: crash.at[1] + (crash.sub ? 46 : 22), "text-anchor": "middle" }, root);
  refs.shown = {};
  render(true);
}

function cumulative(points) {
  const out = [0];
  for (let i = 1; i < points.length; i++) {
    out.push(out[i - 1] + Math.hypot(points[i][0] - points[i - 1][0], points[i][1] - points[i - 1][1]));
  }
  return out;
}

// How far along the Modern path a Batch's packet is, a fraction u of the way
// through its trip. With recorded step times it spends each step's share of
// the trip between the stations where that step starts and ends.
function modernProgress(b, u) {
  const steps = b.steps_s;
  const marks = refs.marks.filter((m) => m.step);
  if (!steps || !marks.length) return u;
  const share = { bronze: steps.bronze ?? 0, silver: (steps.silver ?? 0) + (steps.tests ?? 0), gold: steps.gold ?? 0 };
  const parts = marks.map((m) => Math.max(share[m.step] ?? 0, 0.12 * b.dur));
  const total = parts.reduce((x, y) => x + y, 0);
  let t0 = 0, p0 = 0;
  for (let i = 0; i < marks.length; i++) {
    const t1 = t0 + parts[i] / total;
    if (u <= t1 || i === marks.length - 1) return p0 + (marks[i].at - p0) * Math.min(1, (u - t0) / (t1 - t0));
    t0 = t1; p0 = marks[i].at;
  }
  return u;
}

function along(points, p) {
  // a point a fraction p of the way along a polyline
  const segs = [];
  let total = 0;
  for (let i = 1; i < points.length; i++) {
    const d = Math.hypot(points[i][0] - points[i - 1][0], points[i][1] - points[i - 1][1]);
    segs.push(d); total += d;
  }
  let want = Math.min(1, Math.max(0, p)) * total;
  for (let i = 0; i < segs.length; i++) {
    if (want <= segs[i] || i === segs.length - 1) {
      const f = segs[i] ? want / segs[i] : 0;
      return [points[i][0] + (points[i + 1][0] - points[i][0]) * f, points[i][1] + (points[i + 1][1] - points[i][1]) * f];
    }
    want -= segs[i];
  }
  return points.at(-1);
}

function setText(node, key, text) {
  if (refs.shown[key] !== text) { node.textContent = text; refs.shown[key] = text; }
}

// ---------------------------------------------------------------- render one moment

function render(force = false) {
  if (!model || !L) return;
  const t = state.t;
  const m = model;
  const animate = !reduceMotion.matches;

  // counters change when a packet lands
  const srDocs = m.batches.filter((b) => !b.failed && b.arrive <= t).reduce((a, b) => a + b.documents_written, 0);
  const pgDocs = m.legacy.filter((l) => l.outcome === "succeeded" && l.arrive <= t).reduce((a, l) => a + l.documents_copied, 0);
  setText(refs.counters.sr.num, "srn", fmt(srDocs));
  setText(refs.counters.pg.num, "pgn", fmt(pgDocs));
  const f = [...m.fresh].reverse().find((x) => x.s <= t);
  setText(refs.counters.sr.fresh, "srf", f?.sr != null ? `${Math.round(f.sr)} s behind` : "");
  setText(refs.counters.pg.fresh, "pgf", f?.pg != null ? `${Math.round(f.pg)} s behind` : "");

  // packets
  const frag = document.createDocumentFragment();
  const dot = (pt, cls, r = 4) => frag.append(svg("circle", { class: "packet " + cls, cx: pt[0].toFixed(1), cy: pt[1].toFixed(1), r }));
  const modernPts = refs.modernPts, legacyPts = refs.legacyPts;
  let crashed = null;
  for (const b of m.batches) {
    if (b.failed) {
      const next = m.batches.find((x) => x.s > b.s);
      if (t >= b.s && (!next || t < next.s)) crashed = b;
      if (animate && t >= b.s && t < b.arrive) dot(along(modernPts, ((t - b.s) / (b.arrive - b.s)) * refs.crashAt), "failed");
      else if (t >= b.arrive && crashed === b) dot(along(modernPts, refs.crashAt), "failed");
    } else if (animate && t >= b.s && t < b.arrive) {
      dot(along(modernPts, modernProgress(b, (t - b.s) / (b.arrive - b.s))), "", b.number === 1 ? 6 : 4);
    }
  }
  for (const l of m.legacy) {
    if (animate && t >= l.s && t < l.arrive) dot(along(legacyPts, (t - l.s) / (l.arrive - l.s)), "", l.documents_copied > 100000 ? 6 : 4);
  }
  if (animate && m.liveStart != null && t >= m.liveStart && t <= m.liveEnd + MIN_TRAVEL * m.scale) {
    const gap = 0.32 * m.scale, trip = 1.1 * m.scale;
    const first = Math.max(0, Math.ceil((t - m.liveStart - trip) / gap));
    const last = Math.floor((Math.min(t, m.liveEnd) - m.liveStart) / gap);
    for (let k = first; k <= last; k++) dot(along([L.src, L.hub], (t - (m.liveStart + k * gap)) / trip), "small", 2.2);
  }
  // Late documents sit in Elasticsearch once written; the one inside the Overlap window leaves with the next Batch
  if (m.injected != null && t >= m.injected) {
    const carrier = m.batches.find((b) => !b.failed && b.s >= m.injected);
    const [hx, hy] = L.hub;
    if (!carrier || t < carrier.s) frag.append(svg("circle", { class: "late", cx: hx - 12, cy: hy + 6, r: 5 }));
    frag.append(svg("circle", { class: "late", cx: hx + 12, cy: hy + 6, r: 5 }));
  }
  refs.packets.replaceChildren(frag);

  refs.stLabel?.classList.toggle("failed", !!crashed);
  setText(refs.stopped, "stop", crashed ? `Batch ${crashed.number} stopped` : "");

  // time, progress, status
  $("progress-bar").style.width = `${(t / m.span) * 100}%`;
  setText($("clock"), "clock", `${clockOf(m.t0 + t)} UTC, recorded`);
  setText($("elapsed"), "el", `${minSec(t / m.scale)} / ${minSec(m.span / m.scale)}`);
  let idx = -1;
  for (let i = 0; i < m.events.length && m.events[i].s <= t; i++) idx = i;
  if (idx !== state.statusIndex || force) {
    state.statusIndex = idx;
    $("status").textContent = idx < 0 ? "Press Play to watch the recorded Run." : m.events[idx].text;
  }

  // which Batch is running now, in the timeline
  const now = [...m.batches].reverse().find((b) => b.s <= t)?.number ?? null;
  if (now !== state.nowBatch || force) {
    state.nowBatch = now;
    for (const li of $("tl").children) {
      const n = Number(li.dataset.n);
      li.classList.toggle("now", n === now && state.t > 0 && state.t < m.span);
      li.classList.toggle("future", state.t > 0 && state.t < m.span && (now == null || n > now));
    }
  }
}

// ---------------------------------------------------------------- playback

function frame(ts) {
  if (!state.playing) return;
  if (state.last != null) state.t += ((ts - state.last) / 1000) * state.speed * model.scale;
  state.last = ts;
  if (state.t >= model.span) { state.t = model.span; render(); stop(true); return; }
  render();
  requestAnimationFrame(frame);
}
function play() {
  if (state.t >= model.span) { state.t = 0; state.statusIndex = -1; }
  state.playing = true; state.last = null;
  $("play").setAttribute("aria-pressed", "true");
  $("play-label").textContent = "Pause";
  requestAnimationFrame(frame);
}
function stop(ended = false) {
  state.playing = false;
  $("play").setAttribute("aria-pressed", "false");
  $("play-label").textContent = ended ? "Play again" : "Resume";
  if (ended) render(true);
}

// ---------------------------------------------------------------- sections below

function renderIntro(r) {
  const sr = median(r.freshness?.map((f) => f.freshness_s) || []);
  const pg = median(r.freshness?.map((f) => f.postgres_freshness_s) || []);
  $("lede").textContent = r.drill
    ? `A recorded Failure drill: one SeaTunnel Batch crashed on purpose and two Late documents written behind the Cutoff, while a Python cron job copies the same Orders into Postgres.`
    : r.schema_version >= 2
      ? `A recorded Run: ${fmt(r.volume?.orders)} synthetic nested Orders in Elasticsearch. A Python cron job flattens them into Postgres; SeaTunnel Batches land them in StarRocks, where dbt builds and tests the Silver and Gold layers.`
      : `A recorded Run: ${fmt(r.volume?.orders)} synthetic Orders in Elasticsearch, copied by a Python cron job into Postgres and by SeaTunnel Batches into StarRocks, side by side.`;
  $("result").innerHTML = sr != null && pg != null
    ? `While live Orders arrived, the newest one was typically <b>${Math.round(sr)}</b>&#8239;s old in ${r.schema_version >= 2 ? "the Silver layer" : "StarRocks"} and <b class="slow">${Math.round(pg)}</b>&#8239;s old in Postgres.`
    : "This Recording has no Freshness samples.";
}

function renderTimeline(r) {
  const list = $("tl");
  list.replaceChildren(...model.batches.map((b) => el("li", { "data-n": b.number, class: b.failed ? "failed" : "" },
    el("button", { type: "button", "aria-expanded": "false", "aria-controls": "detail", onclick: () => openBatch(b.number) },
      el("b", {}, `Batch ${b.number}`),
      el("span", { class: "n" }, clockOf(b.start)),
      el("span", {}, b.failed ? "crashed" : `${fmt(b.documents_written)} copied`)))));
  $("legacy").replaceChildren(...model.legacy.map((l) => el("li", {},
    el("b", {}, l.index_name.replace("_", " ")),
    el("span", { class: "n" }, clockOf(l.start)),
    el("span", {}, l.outcome === "succeeded" ? `${fmt(l.documents_copied)} copied` : "failed"))));
  $("detail").hidden = true;
}

let ddlCache = null;
async function tableDefinitions() {
  if (rec.table_definitions) return rec.table_definitions;
  if (ddlCache) return ddlCache;
  try {
    const res = await fetch("../starrocks/schema.sql");
    if (!res.ok) throw new Error();
    ddlCache = (await res.text()).split("-- One row per Batch")[0].trim();
  } catch { ddlCache = null; }
  return ddlCache;
}

// SeaTunnel logs every task's state change; show the job-level lines a reader
// can follow, without the thread names, and keep the raw lines one click away.
const LOG_LINE = /^\S+ (\d\d:\d\d:\d\d)[,.]\d+ (\w+)\s+\[[^\]]*\] \[.*?\] - (.*)$/;
const KEY_LOG = /Job batch-\d+ \(\d+\) turned from state|Using Scroll API for index|Closed the bounded|StarRocks|Total|Read Count|Write Count/;

function keyLogLines(lines) {
  const out = [];
  for (const line of lines) {
    const m = LOG_LINE.exec(line);
    if (!m) continue;
    const [, time, level, msg] = m;
    if (/task: \[|TaskLocation|^Catalog StarRocks/.test(msg)) continue;
    if (KEY_LOG.test(msg) || level === "ERROR" || level === "WARN") out.push(`${time}  ${level.padEnd(5)} ${msg}`);
  }
  return out;
}

function showLog(pane, lines) {
  const key = keyLogLines(lines);
  if (!key.length) { pane.textContent = lines.join("\n"); return; }
  pane.replaceChildren(
    el("pre", { class: "log-key" }, key.join("\n")),
    el("details", {}, el("summary", {}, `All ${lines.length} raw lines`), el("pre", {}, lines.join("\n"))));
}

function none(pane, text) { pane.replaceChildren(el("span", { class: "none" }, text)); }

async function openBatch(n) {
  const b = model.batches.find((x) => x.number === n);
  for (const btn of $("tl").querySelectorAll("button")) btn.setAttribute("aria-expanded", String(btn.closest("li").dataset.n == n));
  const from = parseTime(b.window_start) < 86400 ? "the beginning" : clockOf(parseTime(b.window_start));
  $("detail-head").innerHTML = "";
  $("detail-head").append(el("b", {}, `Batch ${b.number}`),
    ` read Orders, Deposits and Fund prices updated from ${from} up to the Cutoff ${clockOf(parseTime(b.cutoff))} UTC. `,
    b.failed ? `It crashed: ${b.note || "the job was stopped"}.` : `It copied ${fmt(b.documents_written)} documents in ${duration(b.dur)}.`,
    b.seatunnel_job_id ? ` SeaTunnel job ${b.seatunnel_job_id}.` : "");
  const steps = b.steps_s || {};
  if (Object.keys(steps).length) {
    const names = { bronze: "Bronze (SeaTunnel)", silver: "Silver (dbt)", tests: "dbt tests", gold: "Gold refresh" };
    const tests = b.dbt_tests || [];
    const passed = tests.filter((x) => x.status === "pass").length;
    $("detail-head").append(el("span", { class: "steps" },
      Object.entries(names).filter(([k]) => steps[k] != null).map(([k, n]) => `${n} ${duration(steps[k])}`).join(" · ") +
      (tests.length ? `. ${passed} of ${tests.length} dbt tests passed.` : ".")));
  }
  const log = $("pane-log"), job = $("pane-job"), ddl = $("pane-ddl");
  if (b.log_excerpt?.length) showLog(log, b.log_excerpt);
  else none(log, "This Recording was made before log lines were captured. The next recorded Run includes them.");
  if (b.job_config) job.textContent = JSON.stringify(b.job_config, null, 2);
  else none(job, "This Recording was made before job configs were captured. The next recorded Run includes them.");
  const text = await tableDefinitions();
  if (text) ddl.textContent = text; else none(ddl, "The table definitions could not be loaded.");
  $("detail").hidden = false;
}

function selectTab(tab) {
  for (const t of document.querySelectorAll('[role="tab"]')) {
    const on = t === tab;
    t.setAttribute("aria-selected", String(on));
    t.tabIndex = on ? 0 : -1;
    $(t.getAttribute("aria-controls")).hidden = !on;
  }
}

function renderBench(r) {
  const section = $("bench-title").closest("section");
  if (!r.benchmark) { section.hidden = true; return; }
  section.hidden = false;
  const three = r.benchmark.questions.some((q) => q.gold_median_ms != null);
  $("bench-title").textContent = three ? "Same question, three ways" : "Same question, both stores";
  $("bench-note").textContent = three
    ? `Asked after the Run, over the same data: as SQL on StarRocks' Silver layer, from the Gold layer dbt keeps answered, and as SQL on Postgres. All three answers matched row for row. Median of ${r.benchmark.timed_runs} timed runs; the bars fill in the measured time.`
    : `Asked of StarRocks and of Postgres over the same data, after the Run. Answers matched row for row. Median of ${r.benchmark.timed_runs} timed runs; the bars fill in the measured time.`;
  $("race").replaceChildren(...r.benchmark.questions.map((q) => {
    const most = Math.max(q.starrocks_median_ms, q.postgres_median_ms, q.gold_median_ms ?? 0);
    const lane = (name, cls, ms) => el("div", { class: "lane " + cls },
      el("span", {}, name),
      el("div", { class: "track" }, el("i", { "data-ms": ms, "data-w": (ms / most) * 100 })),
      el("span", { class: "ms" }, `${fmt(Math.round(ms))} ms`));
    return el("div", { class: "q" },
      el("h3", {}, q.title || q.id),
      el("p", {}, `${fmt(q.rows)} rows in the answer${q.answers_match ? (three ? ", identical all three ways" : ", identical in both stores") : ", answers differ"}.`),
      ...(three
        ? [lane("Silver SQL", "sr", q.starrocks_median_ms), lane("Gold", "gold", q.gold_median_ms), lane("Postgres", "pg", q.postgres_median_ms)]
        : [lane("StarRocks", "sr", q.starrocks_median_ms), lane("Postgres", "pg", q.postgres_median_ms)]));
  }));
  race(false);
}

function race(run) {
  for (const bar of $("race").querySelectorAll("i")) {
    bar.style.transition = "none";
    bar.style.setProperty("--w", run || reduceMotion.matches ? "0%" : `${bar.dataset.w}%`);
    if (reduceMotion.matches) bar.style.setProperty("--w", `${bar.dataset.w}%`);
  }
  if (!run || reduceMotion.matches) return;
  requestAnimationFrame(() => requestAnimationFrame(() => {
    for (const bar of $("race").querySelectorAll("i")) {
      bar.style.transition = `width ${bar.dataset.ms}ms linear`;
      bar.style.setProperty("--w", `${bar.dataset.w}%`);
    }
  }));
}

// How long each dashboard tool takes to fetch a chart's data, cache off, and
// one image of each dashboard (Recording version 2).
const TOOLS = { superset: { name: "Superset", cls: "gold" }, metabase: { name: "Metabase", cls: "pg" } };

function renderDashboards(r) {
  const d = r.dashboards || {};
  const tools = Object.keys(TOOLS).filter((t) => d[t]);
  $("dash").hidden = !tools.length;
  if (!tools.length) return;
  const first = d[tools[0]];
  $("dash-note").textContent = `Each chart's data request as the dashboard makes it, timed through the tool's API with caching off: ` +
    tools.map((t) => `${TOOLS[t].name} on ${d[t].store}`).join(" and ") +
    `. Median of ${first.timed_runs} requests; wall time on the demo machine.`;
  const ids = [...new Set(tools.flatMap((t) => d[t].charts.map((c) => c.id)))];
  const most = Math.max(...tools.flatMap((t) => d[t].charts.map((c) => c.median_ms)));
  $("dash-race").replaceChildren(...ids.map((id) => {
    const title = tools.map((t) => d[t].charts.find((c) => c.id === id)?.title).find(Boolean) || id;
    return el("div", { class: "q" }, el("h3", {}, title),
      ...tools.map((t) => {
        const c = d[t].charts.find((x) => x.id === id);
        return el("div", { class: "lane " + TOOLS[t].cls },
          el("span", {}, TOOLS[t].name),
          el("div", { class: "track" }, el("i", { style: `--w:${c ? (c.median_ms / most) * 100 : 0}%` })),
          el("span", { class: "ms" }, c ? `${fmt(Math.round(c.median_ms))} ms` : "not timed"));
      }));
  }));
  const base = new URL(recordingUrl(), location.href);
  $("dash-shots").replaceChildren(...tools.filter((t) => d[t].image).map((t) => el("figure", {},
    el("img", { src: new URL(d[t].image, base).href, loading: "lazy",
      alt: `The ${TOOLS[t].name} dashboard with both Benchmark charts, as it looked after the Run.` }),
    el("figcaption", {}, `${TOOLS[t].name} on ${d[t].store}, after the Run.`))));
}

function renderDrill(r) {
  const d = r.drill;
  $("drill").hidden = !d;
  if (!d) return;
  const next = model.batches.find((b) => b.number === d.crashed_batch + 1);
  $("drill-summary").textContent =
    `Batch ${d.crashed_batch} was stopped mid-run and marked failed. Batch ${d.crashed_batch + 1} started again from the same window${next ? ` and copied ${fmt(next.documents_written)} documents` : ""}. ` +
    `Then two Late documents were written with an update time behind the Cutoff ${clockOf(parseTime(d.modern_cutoff_before_injection))}: StarRocks re-reads ${r.overlap_s} s behind each Cutoff, so it catches one of them. The Legacy pipeline reads only after its Last-copied time, so it misses both.`;
  const yes = (v) => (v ? "copied" : el("span", { class: "miss" }, "missed"));
  $("late").replaceChildren(
    el("thead", {}, el("tr", {}, ...["Late document", "Updated at", "In StarRocks", "In Postgres"].map((h) => el("th", { scope: "col" }, h)))),
    el("tbody", {}, ...d.late_documents.map((x) => el("tr", {},
      el("td", {}, x.in_overlap ? `Inside the Overlap window` : `Outside the Overlap window`),
      el("td", { class: "n" }, clockOf(parseTime(x.updated_at))),
      el("td", {}, yes(x.in_starrocks)), el("td", {}, yes(x.in_postgres))))));
}

function renderEnd(r) {
  const stores = ["elasticsearch", "starrocks", "postgres"];
  const names = { elasticsearch: "Elasticsearch", starrocks: r.schema_version >= 2 ? "StarRocks Silver" : "StarRocks", postgres: "Postgres" };
  const idx = { orders: "Orders", deposits: "Deposits", fund_prices: "Fund prices" };
  const cell = (index, s) => {
    const v = r.counts[index][s];
    const short = s !== "elasticsearch" && v < r.counts[index].elasticsearch;
    return el("td", { class: "n" }, short ? el("span", { class: "miss" }, fmt(v)) : fmt(v));
  };
  $("counts").replaceChildren(
    el("thead", {}, el("tr", {}, el("th", { scope: "col" }, "Documents"), ...stores.map((s) => el("th", { scope: "col", class: "n" }, names[s])))),
    el("tbody", {},
      ...Object.keys(r.counts).map((i) => el("tr", {}, el("th", { scope: "row" }, idx[i] || i), ...stores.map((s) => cell(i, s)))),
      ...(r.order_status_counts ? Object.keys(r.order_status_counts.elasticsearch).map((st) => el("tr", {},
        el("th", { scope: "row" }, `Orders ${st}`),
        ...stores.map((s) => el("td", { class: "n" }, fmt(r.order_status_counts[s]?.[st]))))) : [])));
  const peak = r.resources ? ` The whole stack peaked at ${(r.resources.peak_total_mem_mb / 1000).toFixed(1)} GB of memory.` : "";
  $("end-note").textContent = (r.check?.passed
    ? "The checker compared every store after the Run and passed."
    : `The checker failed: ${(r.check?.failures || []).join("; ")}`) + peak;
  const v = r.versions;
  const day = new Date(parseTime(r.started_at) * 1000).toLocaleDateString("en-GB", { day: "numeric", month: "long", year: "numeric", timeZone: "UTC" });
  $("signature").textContent = `Recorded ${day} on ${r.machine ?? "the demo stack"}. Elasticsearch ${v.elasticsearch}, SeaTunnel ${v.seatunnel} (Zeta engine), StarRocks ${v.starrocks}, Airflow ${v.airflow}, Postgres ${v.postgres}. Synthetic data; no real customer data.`;
}

// ---------------------------------------------------------------- loading

function recordingUrl() {
  return new URLSearchParams(location.search).get("recording") || "../recordings/run.json";
}

async function load(url) {
  stop(); state.t = 0; state.statusIndex = -1; state.nowBatch = null;
  $("play").disabled = true;
  $("error").hidden = true;
  for (const b of $("kind").querySelectorAll("button")) b.setAttribute("aria-checked", String(b.dataset.recording === url));
  try {
    const res = await fetch(url);
    if (!res.ok) throw new Error(`Could not load the Recording ${url} (HTTP ${res.status}).`);
    const r = await res.json();
    if (!SCHEMA_VERSIONS.includes(r.schema_version)) {
      throw new Error(`This Replay reads Recordings of schema version ${SCHEMA_VERSIONS.join(" or ")}, but ${url} is version ${r.schema_version}. Record it again with the current code.`);
    }
    rec = r;
    model = buildModel(r);
    renderIntro(r); renderTimeline(r); renderBench(r); renderDashboards(r); renderDrill(r); renderEnd(r);
    $("play-label").textContent = "Play the Run";
    await document.fonts.ready;
    drawDiagram();
    $("play").disabled = false;
  } catch (err) {
    rec = model = null;
    $("error").textContent = err.message;
    $("error").hidden = false;
    $("result").textContent = "No Recording loaded.";
    $("status").textContent = "";
  }
}

$("play").addEventListener("click", () => (state.playing ? stop() : play()));
$("speed").addEventListener("click", (e) => {
  const b = e.target.closest("button"); if (!b) return;
  state.speed = Number(b.dataset.speed);
  for (const x of $("speed").children) x.setAttribute("aria-checked", String(x === b));
});
$("kind").addEventListener("click", (e) => {
  const b = e.target.closest("button"); if (!b) return;
  const url = new URL(location.href); url.searchParams.set("recording", b.dataset.recording);
  history.replaceState(null, "", url);
  load(b.dataset.recording);
});
for (const group of [$("speed"), $("kind")]) {
  group.addEventListener("keydown", (e) => {
    if (!["ArrowLeft", "ArrowRight"].includes(e.key)) return;
    const items = [...group.children], i = items.indexOf(document.activeElement);
    const next = items[(i + (e.key === "ArrowRight" ? 1 : items.length - 1)) % items.length];
    next.focus(); next.click();
  });
}
document.querySelector(".tabs").addEventListener("click", (e) => { const t = e.target.closest('[role="tab"]'); if (t) selectTab(t); });
document.querySelector(".tabs").addEventListener("keydown", (e) => {
  if (!["ArrowLeft", "ArrowRight"].includes(e.key)) return;
  const tabs = [...document.querySelectorAll('[role="tab"]')], i = tabs.indexOf(document.activeElement);
  const next = tabs[(i + (e.key === "ArrowRight" ? 1 : tabs.length - 1)) % tabs.length];
  next.focus(); selectTab(next);
});
$("race-again").addEventListener("click", () => race(true));
new IntersectionObserver((entries, obs) => {
  if (entries.some((e) => e.isIntersecting) && rec?.benchmark) { race(true); obs.disconnect(); }
}, { threshold: 0.4 }).observe($("race"));
narrow.addEventListener("change", () => rec && drawDiagram());
document.addEventListener("keydown", (e) => {
  if (e.key === " " && e.target === document.body && !$("play").disabled) { e.preventDefault(); $("play").click(); }
});

load(recordingUrl());
