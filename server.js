// WatchTogether — zero-dependency server.
// Serves the app, relays messages between people in a room (Server-Sent Events + POST),
// and remembers each room's current video so late joiners land in sync.
"use strict";
const http = require("http");
const fs = require("fs");
const path = require("path");
const crypto = require("crypto");

const PORT = process.env.PORT || 3000;
// index.html can sit in a "public" folder or next to this file (handy when uploading through the GitHub website).
const PUBLIC = fs.existsSync(path.join(__dirname, "public", "index.html")) ? path.join(__dirname, "public") : __dirname;
const MAX_PEERS = Number(process.env.MAX_PEERS || 8);

// Connection helpers for calls.
// STUN finds a direct path. TURN relays the voice/video when networks block direct calls
// (common on mobile networks and in some countries). TURN over port 443 looks like normal secure web traffic.
const STUN = { urls: "stun:stun.l.google.com:19302" };

// 1) Your own TURN server, if you set TURN_URL, TURN_USERNAME, TURN_CREDENTIAL on your host.
// 2) Metered.ca account (free 20 GB/month): set METERED_DOMAIN (e.g. majlis.metered.live) and METERED_API_KEY.
// 3) Otherwise: Metered's free public Open Relay, with short-lived passwords made here.
let meteredIce = null;
async function refreshMetered() {
  if (!process.env.METERED_DOMAIN || !process.env.METERED_API_KEY) return;
  try {
    const r = await fetch(`https://${process.env.METERED_DOMAIN}/api/v1/turn/credentials?apiKey=${encodeURIComponent(process.env.METERED_API_KEY)}`);
    if (r.ok) { const list = await r.json(); if (Array.isArray(list) && list.length) meteredIce = list; }
    else console.warn("Metered TURN credentials request failed:", r.status);
  } catch (e) { console.warn("Metered TURN credentials request failed:", e.message); }
}
refreshMetered();
setInterval(refreshMetered, 30 * 60 * 1000);

function openRelay() {
  const username = `${Math.floor(Date.now() / 1000) + 24 * 3600}:majlis`;
  const credential = crypto.createHmac("sha1", "openrelayprojectsecret").update(username).digest("base64");
  return {
    urls: [
      "turn:staticauth.openrelay.metered.ca:80",
      "turn:staticauth.openrelay.metered.ca:443?transport=tcp",
      "turns:staticauth.openrelay.metered.ca:443?transport=tcp",
    ],
    username, credential,
  };
}
function iceServers() {
  if (process.env.TURN_URL) {
    return [STUN, { urls: process.env.TURN_URL.split(",").map((u) => u.trim()), username: process.env.TURN_USERNAME || "", credential: process.env.TURN_CREDENTIAL || "" }];
  }
  if (meteredIce) return meteredIce;
  return [STUN, openRelay()];
}

/** rooms: code -> { peers: Map<id,{name,res,media}>, video: {...}|null, chat: [] } */
const rooms = new Map();

function room(code) {
  if (!rooms.has(code)) rooms.set(code, { peers: new Map(), video: null, chat: [], queue: [], subs: null, host: null, seq: 0, waiting: new Map(), autoPaused: false });
  return rooms.get(code);
}
// ----- one shared timeline for the room -----
// The host's player is the reference everyone follows. The server pauses the room when someone leaves
// or is stuck loading, and starts it again for everyone once they're ready.
function expectedNow(v) { if (!v.playing) return v.time || 0; const base = v.startAt || v.serverTime; return (v.time || 0) + Math.max(0, Date.now() - base) / 1000; }
function roomVideo(r, patch) {
  const t = Date.now();
  r.video = Object.assign({}, r.video, patch, { serverTime: t, seq: ++r.seq });
  if (!r.video.playing) delete r.video.startAt;
  broadcast(r, "msg", { from: "server", type: "video", data: r.video, serverTime: t });
}
function serverPause(r, note) { if (r.video && r.video.playing) roomVideo(r, { time: expectedNow(r.video), playing: false, by: "Majlis", note }); }
function serverResume(r, note) { if (r.video && !r.video.playing) roomVideo(r, { playing: true, startAt: Date.now() + 1500, by: "Majlis", note }); }
function maybeResume(r) { if (r.autoPaused && r.waiting.size === 0) { r.autoPaused = false; serverResume(r, "Everyone's ready ▶"); } }
function pickHost(r) {
  if (r.host && r.peers.has(r.host)) return;
  r.host = r.peers.size ? r.peers.keys().next().value : null;
  if (r.host) broadcast(r, "msg", { from: "server", type: "host", data: { id: r.host }, serverTime: Date.now() });
}
setInterval(() => {
  for (const r of rooms.values()) {
    for (const [id, at] of r.waiting) if (Date.now() - at > 20000) r.waiting.delete(id);   // don't wait forever for one person
    maybeResume(r);
  }
}, 5000);

function send(res, event, data) {
  res.write(`event: ${event}\ndata: ${JSON.stringify(data)}\n\n`);
}
function broadcast(r, event, data, exceptId) {
  for (const [id, p] of r.peers) if (id !== exceptId) send(p.res, event, data);
}
function peerList(r) {
  return [...r.peers].map(([id, p]) => ({ id, name: p.name, media: p.media }));
}
const cleanCode = (s) => String(s || "").toUpperCase().replace(/[^A-Z0-9]/g, "").slice(0, 12);
const cleanName = (s) => String(s || "").replace(/[\u0000-\u001f<>]/g, "").trim().slice(0, 30) || "Guest";

function readBody(req, limit = 2 * 1024 * 1024) {
  return new Promise((resolve, reject) => {
    let size = 0;
    const chunks = [];
    req.on("data", (c) => {
      size += c.length;
      if (size > limit) { reject(new Error("too large")); req.destroy(); }
      else chunks.push(c);
    });
    req.on("end", () => resolve(Buffer.concat(chunks).toString("utf8")));
    req.on("error", reject);
  });
}

// ----- movie queue -----
const qid = () => crypto.randomBytes(5).toString("hex");
function cleanItem(it) {
  if (!it || (it.kind !== "yt" && it.kind !== "url")) return null;
  const src = String(it.src || "").slice(0, 1000);
  if (!src) return null;
  if (it.kind === "url" && !/^https?:\/\//i.test(src)) return null;
  if (it.kind === "yt" && !/^[A-Za-z0-9_-]{11}$/.test(src)) return null;
  return { id: qid(), kind: it.kind, src, title: String(it.title || "").slice(0, 200) || null };
}
async function fillTitle(r, item) {
  if (item.title || item.kind !== "yt") return;
  try {
    const res = await fetch(`https://www.youtube.com/oembed?format=json&url=${encodeURIComponent("https://www.youtube.com/watch?v=" + item.src)}`);
    if (!res.ok) return;
    const j = await res.json();
    item.title = String(j.title || "").slice(0, 200) || null;
    if (item.title) broadcast(r, "msg", { from: "server", type: "queue", data: r.queue, serverTime: Date.now() });
  } catch {}
}
function startItem(r, item, by) {
  r.video = null; r.autoPaused = false; r.waiting.clear();
  roomVideo(r, { kind: item.kind, src: item.src, title: item.title, time: 0, playing: true, startAt: Date.now() + 2500, by });
}
const queueMsg = (r) => ({ from: "server", type: "queue", data: r.queue, serverTime: Date.now() });


// ----- turn a link copied from a website into something the player can use -----
// Direct video files (.mp4, .webm, .m3u8 …) play as they are. For a web page, look inside it for
// a YouTube video or a video file (og:video tags, <video>/<source>, contentUrl, or .mp4/.m3u8 links).
const VIDEO_EXT = /\.(mp4|m4v|webm|ogv|ogg|mov|m3u8|mkv)(\?|#|$)/i;
function privateHost(h) {
  h = h.toLowerCase().replace(/^\[|\]$/g, "");
  return h === "localhost" || h.endsWith(".local") || h.endsWith(".internal") || h === "::1" || h.startsWith("fc") || h.startsWith("fd") || h.startsWith("fe80") ||
    /^(127\.|10\.|0\.|169\.254\.|192\.168\.|172\.(1[6-9]|2\d|3[01])\.)/.test(h);
}
function ytFrom(s) { const m = String(s).match(/(?:youtube(?:-nocookie)?\.com\/(?:embed\/|watch\?v=|shorts\/|live\/)|youtu\.be\/)([A-Za-z0-9_-]{11})/); return m ? m[1] : null; }
const decodeHtml = (s) => s.replace(/&amp;/g, "&").replace(/&quot;/g, '"').replace(/&#39;/g, "'").replace(/\\\//g, "/").replace(/\\u0026/g, "&");
async function resolveLink(raw) {
  let u;
  try { u = new URL(String(raw || "").trim()); } catch { return { error: "That doesn't look like a link." }; }
  if (!/^https?:$/.test(u.protocol) || privateHost(u.hostname)) return { error: "That link can't be used." };
  const yt = ytFrom(u.href);
  if (yt) return { kind: "yt", src: yt };
  if (VIDEO_EXT.test(u.pathname)) return { kind: "url", src: u.href };
  let r;
  try {
    r = await fetch(u.href, { redirect: "follow", signal: AbortSignal.timeout(9000), headers: { "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124 Safari/537.36", "Accept": "text/html,*/*" } });
  } catch { return { error: "That website didn't answer. Check the link, or use a direct video link." }; }
  const type = (r.headers.get("content-type") || "").toLowerCase();
  if (type.startsWith("video/") || type.includes("mpegurl")) { try { r.body && r.body.cancel(); } catch {} return { kind: "url", src: r.url || u.href }; }
  if (!r.ok) return { error: "That website refused the request (" + r.status + ")." };
  if (!type.includes("html")) return { error: "No video found at that link." };
  let html = "";
  try {
    const reader = r.body.getReader(); const dec = new TextDecoder(); let size = 0;
    while (size < 3 * 1024 * 1024) { const { done, value } = await reader.read(); if (done) break; size += value.length; html += dec.decode(value, { stream: true }); }
    try { reader.cancel(); } catch {}
  } catch {}
  const base = r.url || u.href;
  const abs = (x) => { try { const a = new URL(decodeHtml(x.trim()), base); return /^https?:$/.test(a.protocol) ? a.href : null; } catch { return null; } };
  const meta = (name) => { const m = html.match(new RegExp(`<meta[^>]+(?:property|name)=["']${name}["'][^>]*>`, "i")); const c = m && m[0].match(/content=["']([^"']+)["']/i); return c ? c[1] : null; };
  const title = decodeHtml(meta("og:title") || (html.match(/<title[^>]*>([^<]{1,200})<\/title>/i) || [])[1] || "").trim().slice(0, 200) || null;
  const pageYt = ytFrom(html);
  const candidates = [meta("og:video:secure_url"), meta("og:video:url"), meta("og:video"), meta("twitter:player:stream")];
  for (const m of html.matchAll(/<(?:video|source)[^>]+src=["']([^"']+)["']/gi)) candidates.push(m[1]);
  for (const m of html.matchAll(/"contentUrl"\s*:\s*"([^"]+)"/gi)) candidates.push(m[1]);
  for (const m of html.matchAll(/https?:(?:\\?\/){2}[^"'\s<>()]+?\.(?:m3u8|mp4|webm)(?:\?[^"'\s<>()]*)?/gi)) candidates.push(m[0]);
  for (const c of candidates) {
    if (!c) continue;
    const a = abs(c); if (!a) continue;
    const y = ytFrom(a); if (y) return { kind: "yt", src: y, title };
    if (VIDEO_EXT.test(new URL(a).pathname) || /\.(m3u8|mp4|webm)/i.test(a)) return { kind: "url", src: a, title };
  }
  if (pageYt) return { kind: "yt", src: pageYt, title };
  return { error: "No playable video found on that page. Sites like Netflix or Shahid lock their videos, so use Share screen from a computer for those." };
}


// ----- YouTube search and "up next" suggestions (free, no API key) -----
// Reads the same data YouTube's own pages use. If YouTube ever blocks this, the app simply hides the lists.
const YT_HEADERS = { "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124 Safari/537.36", "Accept-Language": "en-US,en;q=0.9", "Cookie": "CONSENT=YES+cb; SOCS=CAI" };
const ytCache = new Map();
const ytText = (t) => !t ? "" : typeof t === "string" ? t : t.simpleText || t.content || (t.runs || []).map((x) => x.text).join("") || "";
function ytCollect(data, skip, max = 20) {
  const out = [], seen = new Set(skip ? [skip] : []);
  (function walk(o, d) {
    if (!o || typeof o !== "object" || out.length >= max || d > 60) return;
    if (Array.isArray(o)) { for (const x of o) walk(x, d + 1); return; }
    const r = o.videoRenderer || o.compactVideoRenderer || o.gridVideoRenderer || o.playlistVideoRenderer || o.playlistPanelVideoRenderer;
    if (r && /^[\w-]{11}$/.test(r.videoId || "") && !seen.has(r.videoId) && !r.upcomingEventData) {
      const title = ytText(r.title);
      if (title) { seen.add(r.videoId); out.push({ id: r.videoId, title, channel: ytText(r.ownerText || r.shortBylineText || r.longBylineText), len: ytText(r.lengthText) }); }
    }
    const l = o.lockupViewModel;
    if (l && /^[\w-]{11}$/.test(l.contentId || "") && /VIDEO/.test(l.contentType || "") && !seen.has(l.contentId)) {
      const md = l.metadata && l.metadata.lockupMetadataViewModel;
      const title = md && ytText(md.title);
      let channel = "";
      try { channel = ytText(md.metadata.contentMetadataViewModel.metadataRows[0].metadataParts[0].text); } catch {}
      if (title) { seen.add(l.contentId); out.push({ id: l.contentId, title, channel, len: "" }); }
    }
    for (const k in o) walk(o[k], d + 1);
  })(data, 0);
  return out;
}
async function ytData(url) {
  const hit = ytCache.get(url);
  if (hit && Date.now() - hit.at < 30 * 60 * 1000) return hit.data;
  const r = await fetch(url, { headers: YT_HEADERS, redirect: "follow", signal: AbortSignal.timeout(9000) });
  if (!r.ok) throw new Error("status " + r.status);
  const html = await r.text();
  const m = html.match(/ytInitialData"?\]?\s*=\s*(\{.+?\})\s*;\s*<\/script>/s) || html.match(/ytInitialData"?\]?\s*=\s*(\{.+?\})\s*;/s);
  if (!m) throw new Error("no data");
  const data = JSON.parse(m[1]);
  ytCache.set(url, { at: Date.now(), data });
  if (ytCache.size > 300) ytCache.delete(ytCache.keys().next().value);
  return data;
}
// Only the videos that belong to a playlist (not the suggestions around it).
function ytPlaylistItems(data) {
  const out = [], seen = new Set();
  (function walk(o, d) {
    if (!o || typeof o !== "object" || out.length >= 300 || d > 60) return;
    if (Array.isArray(o)) { for (const x of o) walk(x, d + 1); return; }
    const r = o.playlistVideoRenderer || o.playlistPanelVideoRenderer;
    if (r && /^[\w-]{11}$/.test(r.videoId || "") && !seen.has(r.videoId) && r.isPlayable !== false) {
      const title = ytText(r.title);
      if (title && !/^\[(Private|Deleted) video\]$/.test(title)) { seen.add(r.videoId); out.push({ id: r.videoId, title, channel: ytText(r.shortBylineText || r.longBylineText), len: ytText(r.lengthText) }); }
    }
    for (const k in o) walk(o[k], d + 1);
  })(data, 0);
  return out;
}
async function ytPlaylist(list, v) {
  if (!/^[\w-]{10,64}$/.test(list || "")) return { items: [] };
  let items = [];
  try { items = ytPlaylistItems(await ytData("https://www.youtube.com/playlist?hl=en&list=" + list)); } catch {}
  if (!items.length && /^[\w-]{11}$/.test(v || "")) { try { items = ytPlaylistItems(await ytData("https://www.youtube.com/watch?hl=en&v=" + v + "&list=" + list)); } catch {} }
  return items.length ? { items } : { items: [], error: "Couldn't open that playlist. It may be private." };
}
async function ytSuggest(kind, value) {
  try {
    if (kind === "related") {
      if (!/^[\w-]{11}$/.test(value || "")) return { items: [] };
      return { items: ytCollect(await ytData("https://www.youtube.com/watch?v=" + value + "&hl=en"), value, 15) };
    }
    const q = String(value || "").trim().slice(0, 150);
    if (!q) return { items: [] };
    return { items: ytCollect(await ytData("https://www.youtube.com/results?hl=en&search_query=" + encodeURIComponent(q)), null, 20) };
  } catch (e) { return { items: [], error: "YouTube didn't answer right now." }; }
}

// ----- install as an app on phones and computers (icons are embedded so the project stays 2 files) -----
const ICONS = {
  "/icon-192.png": Buffer.from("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", "base64"),
  "/icon-512.png": Buffer.from("iVBORw0KGgoAAAANSUhEUgAAAgAAAAIACAYAAAD0eNT6AABBv0lEQVR42u3de7RfdX3n/9f7s/f3cr63nAAhBTU6xZGfhItKpYCXcxISAhRIUU9EEG+oWMeiljVLltaepKLVNVOGpa1rqFK1iDJJcap12qFBctJ6aykzY4fLYIuzpqtiCSHn8j3f+96fz++P/U1yQEAuSThnn+fjHxZZQeR7Ts7ntT+f9359TDgsQpBpx4TTqj0mSbZudyopPOHv3X7uUfO+d3y5WDy+201G48id3k+SINkvFyL3b5I0hBBkkk6MI6snPgSTjE8ZwKL4eSeF2JklaWhKesBMIY7MBqn/v1L4STGOLUn93eVyPNPt9x+qudJDtuWv9j3J/5yFXWORJOmRY4MmdnizJ/7ZieeGReTQ/QEwhUnT1JTTI8cG27Ij/bnf8+1fWzk7N39CMYrXRk6/3Oulv2LOjjLphNSHxkgpKilIhYKTguRDkPcHv+97yWP/HgAWE+dMpdge8/fOsseVwcBLJnV6aS9yNhekB4MP+0ql6O9Tr5/00+TeFY3ag3bhf5v++YekiUir9pjGx71sWzARCAgAz7PJSbmtayeyJ/zHLfjhWxdW2t32ybHcWm/h1JD41/igfxs5Gy2PxNknnwYFH9QbeKVeSnwIZgoKIez/4gQzW/DFcnzqABb5w5A/+Cg//GEmSWYWgix2ZpGTSgUncyZF2XLe7SRKfZhxpn+02H3PBfuHRP7eSrlyj1387fbPBQJJW+/dEbZtO/jvAwHg8C/6GnPaOu7NtvmDW/4T0eAb+141GITXOOl1PoRfiZxbUyo6yZnSgVc/8RqkIYQQvMmCFMwkBZlTFpL5egDI/XHBcMt0uJ9pISiYmblCZFaMnaKCk3xQr++Vev/PzuzvvfQ3hYJ9r/CGo/6H2cEHrhAmnbZOua3a7QkDBIDDd54/cVJYuOi3bht7YeQLZ/jEXxhMZ0ZmLy+VIilk37i9gQ9S8JIFU7Agc2Z85gDwJD9rQxYMsgckyVyp4KxUdJKZer1UaQj3W9APXey+nbrB31XfuPtfHhMGdtxnzA0QAJ6z7dsnoonHbe+3bht7oRu4jUH26yFovFKKGjJpkHh1ej5ISrONezOxZQ8Az5XPThIsSIpGSs4KcTYn1e6lc2aaMoU/8wW/8zFhYPtEtEPSlieYxwIB4Bc87R9MkOHPLq63us1LImdv9KnGKyNRQ15q91IlqU9lFiQ5zugB4IjMGHiFYHHkokopkpzU7qRzLtJU6sNt1XL9v9qvf6v5ZD/TQQB47DfVpJzGx5yt253s/7X219edLbN3mOn8ciF6oUxqd1MNUp9mHxxb+gDwfB4ZaDhLUIhcVClH2UDhIP2XEPSXCuHLlbfs+v6B379rLNbUbm/MChAAFp4Z7d/mb35t/epiwV2cpOEdsensYsmp10vVG/jhNhKLPgAs1jAgSaWCi0qlSP2eVxL0/TiyL/cH/lv1y+58+MBbBI+b6SIALKdvlu0T0cItoeatG0+OnX978P6KkXJhtU+85rtpCAreWPQBYEmFgf0/u2vlyFzs1OkOHjbnbk68+0r90p33LDwesGU6J2DLcuG/d0fYvwU03Oa/MkhvrYzExU4nUX/gUzOZmXGmDwBLOgwEH4JCseCikZFY7U7SN+mrCuGm/ccDYVJOaydsuQUBW1Zn/Au+wJ3t6zea7N9Hpo1x7DTfSeS9EkkRT/sAkMcjAqXOKa6NxEoSrzRoZ1D4DyNb7tz5RA+IBICcTPUfOOP/+vg5xSj6SORsY+Sk2XYSTPIycxTxAMByKCIKPkhuRSW21EupDzv7afqZ+lumvvNER8QEgKXYzb99wcJ/69jJzqLfiszeWYqd5toDP2zajfgjAQDL8ngglWSNSsH1Eq80hC/5kF5fv3T3PQeCwJYdPq93D1hez/kPLPx/svHYQin9bZldVSq64tx8EqTgWfgBAAeDgLlGLbZe3/cVwo2DXnRd/W079zx+TSEALIHt/htvPL3w1hWj74tc+O1SITp2vp0o9SF1joUfAPDzvA9p5CyqVWL1Bume1Nt1X52d+c9XXXX3II/HApbLp/6vj59TcO6TpVL8q53ucKrfccYPAPjFMwLBB18suGikHKvXS/524P3HFs4H5GU3wHLx1L91LLJtu5MHb9yw4gWj/hPOud90Js13ktSMd/gBAM+iSyAEXxuJIx8k7/3nfjrjPn7CVXfMhsmxWFt3p0t9N8Dy8tQ/f8v4pkLsPlssxy+bmx/4EIIc7/EDAPScbiLyZqZGreD63eTHg8RfXbt86vY87AYs2QAQdo3Ftu6xT/1SUKfnEzPFfNsCAA7hjkAyUnKxZI/dDRiuRUvxv8ktxUKfECadrdudzNwyvumFo/7vSuX4Nzv91Hd6qWfxBwAc8qdlU9zppb7TT32pHP/mC0f9383cMr7J1u1OQph0YXLprae2ZLf8v7Z+slSwrUHiqR8AcMR3A0xSbxC21i67c9tSPBKwpbblv+fm1x1XKxa+NFKONzXnB95z1g8A0JGfDXBmqtcKrtNNbp/vD9557BV/87OldCRgS2LKX5Nmts3P3DK+qRy5L5VK0XFzrYSnfgDA874b0KjGca+X/qyb+neOXj51ewiTTtoWFvtbArbYz/v3X8rQunX9h4qx+09pGtTtpxT6AAAWTYFQuRhFUWTqJ/7D1UvvvOHxaxgB4Fmc9z/yxbPr9Ub5hlI5flez2U+DZCa2/AEAi6lAKHiTQr1ejHrd5I+bc90PrXr395uLeS7AFvV5/42vO67WKHxzpBq/enZukJgpptEHALBIWwQVgpIVjULcaSV3zc8NNh971eKdC7DFuvg/cvPrX90oFb4ZOztuvpty3g8AWDJzAbVyFCc+/GyuN9i86oq/vmsxhoBFtZW+a/gBzXxlfFOtGN/uzI5rdpKUxR8AoCXUGdDsJKkzO65WjG+f+UrWF7Br11jMDsBTPPlPf3Xde1ZU4j/q9lL1U+95xQ8AoCX6qmAxcq5cijTbTt678q27vrCYdgJsMS7+7W6Spj6YsfgDALSUjwOCj5yFSjmOFlsIsMW4+CdeznGDHwAgFzsBCrGTX2whwLH4AwBwGBdakyVert1N0hWV+I+mv7ruPbZudxKe55kAx+IPAMDyCwGOxR8AgOUXAuzID0RMRGY7UhZ/AICYCchmAoZrY253AMKusZjFHwDATsDjdgJsR3qkdwLsSG/7z3xlbEOjXtzJ4g8AYCcg2wmYa/Y3jr599x1H8u0Ad8Qu9lm3O9n75dedMTIS3drtpz71wVj8AQDLeScg9cG6/dSPjES37v3y686wdbuTsH0iysUOQAhyZvI/+/xZxzZWjtxTjG1Vq5fS8AcAwLAxsFqKXD8Jj8xNd04+7v0/2LN/7VyyASAEmbZOmo6/u9xqtKbKhejV850kdc4ivuQAAAxDgA9pbSSOuoP0rupcdVwPnd7V1m3BTGFpHgFMjUW2bZtv1lqfr1YLr25104TFHwCAxy3GzqJWN02q1cKrm7XW523bNq+psWhJzgDsH2SYvXn9h+qN4tvnmoMBt/oBAKAnvUVwrjkY1BvFt8/evP5Dh7sjwA7b0N+WHeneP3n9xtFK8a86vTTxUmRi6A8AgCddP6XgpHSkFMUz7f65x7ztr3fuX1MXfQAIk3LaqjD/9fXHOhd+5MyO7Q9CMBNDfwAA/OL5OV8smPkQ9nhvp9XecucebZXZtkM7FHjoF+WtE+ZMwUK4uVKKV/f63rP4AwDwtI8CXK/vfaUUr7YQbnamoK0TtqhnAPY3/e27eWxrtV7YONdKGPoDAOBZDAXOtZKkWi9s3Hfz2NbD0RRoh/rcf/rm8XNqI/HObi/xQSz+AAA8+0U6pOVS7OY7ycaVV0x951DOA8SH7H1/nRQe+eLZ9ULkbgwhWBpkjpE/AACetTTIQghWiNyNj3zx7Fdq4qRWCLJD0Q/gDtn7/rbNx+XSp6vV+IR2N01p+gMA4LnWBZtrd9O0Wo1PiMulT5sdun4AO5Rb//WR+I52L0nF1j8AAIdQSCulOGp2kg2H6iggPpRb/96HMNyaAAAAh7Ba3/sQDuVRwHPcpp9wZtt8XBxu/fdSb2z9AwCgQ/tqoLl2L/XVanxCXBweBWjCPS8zAGH7RGS2I527ef3rapXo/c1mn0t+AADQ4Xs1sNnsp7VK9P65m9e/zmxH+lyuDo6fy9Z/2DUWNx/yN0hOXuLRHwCAw8jvn91z/oawa+xXNX6Sf7ZHAc9uzd6Rbf3P/tSuqteKr2p1Eqb+AQA4Am8FtDpJWq8VXzX7U7vKbJvXjmd3FGDP7ulfmv3aa0cLrvCgc7aiPwhmxkU/AADo8A8EhmLBgvdhduAHJ6y47LszwwrhcHh3AHZMODOF4KNPVEbilb2+Dyz+AADoSN0VYL2+D5WReGXw0SfMFJ7NLoA9s9Qx6aRtYe6r615WLLh7Uu+dz3YECAAAABzBjQBnCpFzvj/wJzfeuuvH0qRlbwcclh2A+8xMIVj4aLkcxUkaAos/AABHfiMgSUMol6M4WPhotv1/nx2WI4D9r/3tu2V8rFqOLp9v8dofAAB6Hl8LnG/102o5unzfLeNjz/S1wKe/AzBxUpCkKNjWyLnIBz58AACeTz5IkXNRFGzrwrX6kAWA7Ol/m29+/ZzxSjkan28PUjOe/gEA0PPbEBjNtwdppRyNN79+zrjZNv90dwHc0336D0EuTdNJ5w7BHYQAAOCQCNlxgNI0nQxB7unuArin8/Qv2xbaX9/wqkopHm+1B56nfwAAFs8uQKs98JVSPN7++oZXybaFp7ML4J7mu4JhkCb/rhCbfGADAAAALa5ZgFCITYM0+Xemp7dO2y9oG3KSQvPWDf9fbP5/pWko+Owf4tU/AAC0aI4BgpMURTZIgntF/dI7/k+2OSD/7HYApsacmYJP03ePjMRFH5Sy+AMAsLiYZD4oHRmJiz5N322moKkx96x2APZ3/je/NnZ0ZO5ec7ZqkARR+wsAwOK8I6AQm4IPj6TBr61ftvvRp7ojwD3F039kpiBzl1SqhWP7A+9Z/AEAWLx3BPQH3leqhWNl7pLhLkD0zI8Axsd9mJQLPrwnTXwwln4AABZ7CFCa+BB8eE+YlNP4+DObAdhf/NN++Tmnl4vR6e1uEnj1DwCAxf9KYLubhHIxOr398nNOf6pioCfeAZjI/pIk6XuLxciFYJ6PFQAALYFZAPPFYuSSJH3vwjX9Fw4BhiAzU3h4+1htpG//VCxEq3sDHzj/BwBgaQwDlgrO+oP04U4xvHT1lt3z+9f2p94BGA4MlAbx5lqlsLrXT1MWfwAAtGSGAXv9NK1VCqtLg3jzwrX9qQPAcGAg+PRyM/HWPwAAS7EYwLK1fOHa/qRHAPu3COa3j/2SJe4BmTWSNLD9DwCAltYxQByZKYS5EPsTa1t2/+vjjwHcE23/p/3ovEolbiSJZ/sfAIAleAyQJD6tVOJG2o/Oe6JjAPdE2/9efiIEtv8BAFjKxwAhZGv6Ex0D2OO3/1tfO/t4Wel+ie1/AAC01I8BFOYUei+vXvb9hxYeAxzcAdgx4SQpDeUzKiW2/wEAyMUxQClupKF8xsK1/rEBYGL/ncL+YjmTzAIfHwAASzoFBDnL1vbHlQItmAHY4cNfnFdy0muSQSrZL7gqGAAALPY5AJcMUjnpNeEvzitJO/xjAkAIk85MYfaRzimlYvTSdi8NJgIAAABLfA7QtXtpKBWjl84+0jnFTCGESXdwB2BqykmSuei1xWLkJEv52AAAyEUMSIvFyJmLXrtwzc8CwCPHZuf95scUgqTA8B8AALkQTCFka/yCNd/2vxIQ/mRjdc4NHigXoxd0+1z+AwBAXl4HLBeddfvpTxu+cKK9bWcrBJmTJk2SZiw9caQY/VK3n7L4AwCg/LwO2O2nYaQY/dKMpSdmvzpp7sBZQAinFQouUpDn4wIAIE/bAPKFgotcCKdJkqamnLv7x/MmSVFkr+D9fwAA8tsHEEX2Ckm6+8fzFv/5Qxemf3+jCj6E1/qBlxQclwAAAJCrLQDnB14+hNf+/Y2nF/78oQtTk6Tp/zo2ai37f8XYNQYJ/f8AAORtELAQm/UTPxeq4cUrL9k94ySp0HMvrhSjSsLiDwCA8nkvQAiVYlQp9NyLpWEPQJr4VxZKLg4hMAAIAEAudwGCL5RcnCb+lQeLgMxeJmMAEACAXA8CZmv9yw4EAGd2slIaAAEAyHUjYBqyNV+Su2fypGIIOtb7MLw3AAAA5HEPwPugEHTsPZMnFd3xx4+MhKAT+onPxgQAAEAuzwD6iVcIOuH440dGnArVNXGkSurF+T8AADmWeoU4UkWF6hrnCtFxxdhV0jSIVwABAMjvq4BpGlSMXcUVouOcpFEe/QEA0DK5FkCSNOqc0xmFyEmiAwAAgJwv/74QOTmnM5wFa/OBAACwfFiwtvPyJ3ofJOMNAAAAcj4IYN4HefkTnaQTfWAKAACA5WC45p/oZNbn4wAAYHlVAjjx+A8AwLLbBnAye3kvoQYYAIDl8OzfS4Jk9nIXR1b3PsgIAAAA5Hv1H94HEEdWdwlHAAAALCuJD8Hx5A8AwPLbCXB8DAAALD8EAAAACAAAAIAAAAAACAAAAIAAAAAACAAAAIAAAAAACAAAAIAAAAAACAAAAIAAAAAACAAAAIAAAIhLrAGAAIBlqBBnf/WezwIACABYHt+0Jj086xU5qVY2pZ4dAQAgACDXEi9VK05f/pu2LvqP+/R/fpZotOpUiKUklcgBAEAAQI4VnOnOf+hq3af26ppbZjXdClpZdzJJKccCAEAAQD4FScURkzPpD3bO67WfeESf/mZTZtJo1eQ9QQAACADIpdRn38BHVZ2mW0Efv21O6z65V7f+oKt6xdQYMSVe8pwLAAABAPnbCUi8VIikY+pO9z+U6F1fmNbm6/fpzvt6WllzKhcsmw8gCAAAAQD56wVIUqlayp78d97T0xtu2KervjijB/ckWrnCKY6ysAAAIAAgZ3zIjgZGK6aRoumm3S1t+syjuu62ZjYoWMu+5ZkPAEAAAJTP+QAfpFUNp3Y/aPIbc1r/e3v1pd0tSdKKiskH5gMAEACAXEpSKXLSsQ2nh2dTXXXTjDZ8+lH9xY96qpdNlWI2KMh8AAACAKB8zgcUY9PRNaf7fjrQxGf36U2f3af7fppoZc2pEGeDggBAAADyGAS8VCma6mXTX/6op3M+vVfvu2lGD8+mWtnI/jgwKAiAAAAon4OCPmRzACbppt0trf/U3qxISNLKmlMIDAoCIAAAyuugoJT1B0y3gz7+p9mg4Jd3t1UumlZUsmMBBgUBEAAA5XNQsBBJx9SyIqH33DStS27Ypzvv7Wll3TEoCIAAAGgZzAccU3e6896efv2GfXrfTTO676HhoGAkBgUBEAAA5XQ+IEmz+YBK0fTHu1s65/f2auufzmm6nd04KDEfAIAAACjPRUJH17Irhq/7ZlPrPkWREAACALAs7H8lcBVFQgAIAMDyHBSkSAgAAQAQRUIUCQEgAACiSIgiIQAEAEAUCVEkBIAAAIgiIQYFARAAAC3TIiGOBQAQAAAtnyKh2+Y03QpaWaVICAABANByKBKSpE99s6nXfOIR/eHOeTk3LBLykicIACAAAMplkZCTdHTdaaYV9Fu3zGrdJ4dFQiOmajkbFGQ+AAABAMiZsH9QMJaOqjrd/9BAb/7cPl18/T7d9ZO+VjYOFgkRBAAQAIAcDwpWy6Y77u3pwt/f95giochx4yAAAgCg3BYJeWm0YnIm3TSVDQp+4htzaveDVjacPEVCAAgAgPJdJFRzmm4FTd7W1LmfeVRfGRYJjVbswDAhABAAAOVvUDCOpNUrnB7ck+jdX5zWG27Yp7+6p6fGiKlSYj4AAAEAUG7nA1JppGA6pua0676eNl+/T+/8wozufyjRyjpFQgAIAIByXSTkpcaIqVEx3fqDjtZ/kiIhAAQAQMumSMhLK6smM4qEABAAgGUXBEwUCQEgAACiSIgiIQAEAIAiIYqEABAAAFEkRJEQAAIAIIqEOBYAQAAAtCyLhFLPfAAAAgCg5VYkNFp1KsQUCQEgAABaDkVC/+WHHY1ft1fX3DJLkRAAAgCgZVIkNFoxRU76g53zes3vHiwSGqVICCAA8BEA+R8UPKp6sEho/Lq9uvWHXTUqB4uEGBQECAAAlM9BwYNFQone9YVpXbSgSKhcoEgIWG5iPgJAy2dQMEjVUna/wB339PTDf+zrjWeM6OpNVa1dU1Cr5dVPsrcKALADAED5GhRMh/MBNiwSOu8zj+q625oHioQkBgUBAgAA5Xk+YFXDqd0P+p3b5rTpM4/qy1NtyUSREEAAAJBnSSpF7rFFQhf//j7tpEgIIAAA0LIoEioXTKsaTnf9pK+LKRICCAAAtHyKhFKpWqZICCAAAFh+QYAiIYAAAEAUCVEkBBAAAIgiIYqEAFEEBEAUCWVFQu22Vy+RYh4tAHYAAGjZFAlNt4JW1hgUBAgAALRcioQmvzGn9b+3V1+aaslswaAgxwIAAQCAclskdGzDac9sqvfcNKOLfn+fdt7bU7VsqhQpEgIIAACU5yKhQnywSGjz9fu05XP7dN/CIqFUIgcABAAAOQ0C1bKpPmL6yx/1tP6TC4qE6k4m5gMAAgAA5blIaEXF5IZFQq/9xCP69Deb2XxANZsPIAgABAAAyneR0HQr6OO3zWndJ/fq1h90Va+YGiOmhEFBgAAAQPktEoqkY+oHi4Q2X79Pd97X08oaRUIAAQCAcj8fUMqe/Hfe09Mbbtinq744owf3JFq5wimOuHEQIAAAUN6LhEaKppt2t7SJIiGAAABAy2Y+wAeKhAACAABRJESREEAAACCKhCgSAggAACgSokgIIAAAEEVCBAGAAABAFAkBIAAA0LIpEqoUsyDAoCBAAACg/BcJXXLDPr3vphnd91CilTWnQpT9HgAEAADKb5FQpWj6490tnfN7e7X1T+c03c4GBSXmAwACAADluUjo6Fr2ZsB132xq3af26ku7W5KyAUIfmA8ACAAAlNf5AClrFHx4NtVVN81ow6cf1V/8qKf6sEiI+QCAAAAgx42Cxdh0dM3pvp8ONPHZfXrTZ/fpvp8O5wPi7MZBAAQAAMrhoKCXKkVTvZwVCZ3z6b16300zeng21cqGe8yuAUAAAADla1DQh2wOwCTdtLul9Z/amxUJSVpZcwqBQUEQAABAeS4SOqbuNN0O+vifZjcOfnl3W+WiaUUlOxZgUBAEAABQPucDCpF0TC0rEnrPTdO65IZ9uvPenlbWKRICAQAAtBzmA46pO915b0+/TpEQCAAAoGUzH5Ck2XwARUIgAACAKBKiSAgEAAAQRUIUCYEAAADLvEioOCwSIgiAAAAAWj5FQv86LBKKHIOCIAAAgJZLkdA5v7dXn/jGnNr9oJUNd+BWQoAAAADKaZFQzWm6FTR5W1PnfuZRfWVYJDRasQPDhAABAACUv0HBOJJWr3B6cE+id39xWm+4YZ/+6p6eGiOmSon5ABAAAEC5nQ9IpZGC6Zia0677etp8/T698wszuv+hRCvrwyIhjgVAAAAA5bNIyEuNEVOjYrr1Bx2t/+Rebb1tTtOtoJVVioRAAAAA5bpIyEsrqyYz6VPfbOo1n3hEf7hzXs4Ni4SGvwcgAABADoOASTq67jTTCvqtW2a17pPDIqERU7XMfAAIAACQS0HDGwdj6aiq0/0PDfTmz+3Txdfv010/6Wtlw6lAkRAIAACQ/yKhatl0x709Xfj72Y2DD1MkBAIAACj/RUJeGq2YnEk3TVEkBAIAAIgiIYqEQAAAAFEkxHwACAAAIIqEAAIAAIgiIYAAAACiSAggAADAsigSYlAQBAAA0PIrEioXGBTEoRXzEQDAIhoUDFmRkEy6496efvhPfb3xjBFdvamqtWsKarW8+kn2VgHADgAAKJ9FQjYsEjrvM4/qutuaB4qEJAYFQQAAAOW5SGhVw6ndD/qd2+a06TOP6stTbclEkRAIAACQZ0kqRe6xRUIX//4+7VxQJJR65gNAAAAA5bVIqFwwrWo43fWTvi5eUCQ0WnUqxBQJgQAAAMptkVAqVctZkdB/+WFH49ft1TW3zFIkBAIAAOQ+CPiDg4KRk/5g57xe87sHi4RGKRICAQAAlPtBwaOqB4uExq/bq1t/2FWjQpEQCAAAoLzfOHiwSCjRu74wrYsoEoIoAgIALZcioWop6w+4456efviPFAmBHQAA0HIZFEwpEgIBAABEkRBFQiAAAIAoEqJIiADARwAAokiIIiECAABAFAkRBAgAAIDlWyREECAAAAC0vIqE6hVTY8SUMChIAAAAaNkUCW2+fp/uvK+nlTWKhAgAAADlelDQZ0VCjRHTznt6esMN+3TVF2f04J5EK1c4xRGDggQAAIDyXiQ0UjTdtLulTcMioelW0Moag4IEAACA8jwf4MPBIqHJb8xp/e/t1ZemWjJbcOMgxwIEAACAclskdGzDac9sqvfcNKOLfn+fdt7bU7VsqhQpEiIAAACU5yKhQnywSGjz9fu05XP7dN9DiUbr2aAgIUDcBggAyG8QqJZNCtJ//4eevvvjvXrTq0f0wfOqeuFRkdJUMuOzYgcAAJC/IOAl56RK0fRo0+tvH+zrkaZXxMrPDgAAIKcLRyT1E+nROa+Xro71Hy9r6M1nVlSMpflukCMDEAAAAPkRuezNgEfmvI4bjfTh8xp65+sresHRkZptr/4g2xUAAQAAkAPOsjP9mXZQrWS6cryqqzdVtXZNQe221/S8V+xY/AkAAIBcMJMik5rdIB+kDSeX9LGLazrrxJJ6vaDpWa/ISTELPwEAAJCTxcFJ3YE02/c69UUFXXNBXW8+s6zUS9NzXs5lswAgAAAAlJ9z/n0tr+NXRrpuYoXe8fqKqkXTbDscGAIEAQAAkJOFPyg7568UTR/YWNM1F9R0/MpIzY7XTDsoYqufAAAAUG4G/JxJs52gEKQ3nzmiay6o6dQXFdTpe023sgE/Fn8CAABAORnwc1KrF9TpB517Slkf3FTVhrUlpUGaaXk5Y8CPAAAAyNWAXy+R9ja9TltT0IfOq+nSs0ZUirIjgP3hAAQAAIDyM+C3d95rzdGRPnx+Xe9bX9Wq0Uiz816dwMJPAAAAKE/n/BoW+VSHRT7XXljTS1bHarW9pud8NtlPhS8BAACg3BT5zPeyAb8Na0v62OasyKfTDZqeGxb58FofAQAAkJ8Lezr9oHYv6JUvKep3Lqnr/FNL8kEs/CAAAEAeB/yS4YU9J6yOde1FNb3p1SOqlU1zFPmAAAAAyl+RT5AenfdqVJx+e3Nd711f1fFHZTf1zVLkAwIAACiXN/UVIuldY1X9xoaqTntxQZ2u13QzG/Bj8QcBAACUnyKfZie7qW/jyaWsyOeUsgaDoOl5r8jY7gcBAADydVNfIk23vF6xJrupb8uZZSlI0/M0+IEAAADK6019Lzgq0kd+raEPnFtVrWyabQUFsfCDAAAAueGGi/rs42/qGw74zbQY8AMBAADydVPfgnP+808rafINDZ22ZnhTX9MrYsAPBAAAUK4G/Nq9oFYv6HUnlvTRzTWte3lJYeFNfQz4gQAAAPlp8OsPb+p7xZqCrt5U0xvPKKteMs22g8RNfSAAAIByN+D3yJzXcaORPnxeQ1etr2jVaKRmy2uGIh8QAABAuSzyqQ1v6rt6U1Vr1xTUah28qY/FHwQAAFB+buprdrMBvw0nl/Sxi7Ob+nq9oOlZLuwBAQAA8rPwS4oiqduXZvtep74oK/J585llpT67qc+x8IMAAADK3Tn/o82syOe6iRV6x+srqhaHA37c1AcCAADk7KY+SdOtoHrZ9NHNdb13fHhTX4cBPxAAAEC5K/IxabYTFIJ06VkjuuaCmk5dM7ypr+UVOwb8QAAAAOWpyKfVC+r0g849pZzd1Le2pDQoa/Bz9PaDAAAAubqprzcs8jltTUEfOq+mS88aUSnKXvUzGvxAAAAA5W7Ab++815qjI334/Lret76qVaORZue9OoGtfhAAAEB5OueXspv6qmXTlWNVXXtRTS9ZHavVPljkI+OzAgEAAJSXIp/5XlDqhzf1XdLQaS8pqNsLmp6jyAcEAADI3YU9nX5Quxf0ypcU9TuX1HX+qaWsyGfeK+KcHwQAAMjXgF8yvLDnhNWxrr2opje9ekS1smmuEw78HoAAAADKSZFPkB6d92pUnH57c13vXT8s8ml7zVLkAwIAACiXN/UVIuldY1X9xoaqTnvxsMinyU19IAAAgPJW5NPsZDf1bTy5lBX5nFLWYBA45wcBAADyeM7fTaTpltcr1mQ39W05syyFbMDPGef8IAAAgPJW5LOvld3U95Ffa+gD51ZVK5tmW0GBAT8QAAAgP5w7WORTKZo+sLGmay6oHRjwm2kx4AcCAADk66a+Bef8559W0uQbGjptTUGdfjbgFzHgBwIAAChXA37tXlCrF/S6E0v66Oaa1r28pBCkmdbwnJ8BPxAAACA/DX794U19r1hT0NWbanrjGWXVS6bZdpCMJ34QAABAeRvwe2TO67jRSB8+r6Gr1le0ajRSs+U1Q5EPCAAAoHzd1Dcs8qmVTFeOV3X1pqrWrimo1Tp4Ux+LPwgAAKB83dQXgrRhbUkf21zTWSeW1OsFTc9yUx9AAACQn4VfUhRJ3b402/c6bU1Rk2/IburzQZqe83Is/AABAIByd87/aDMr8rluYoXe8fqKKkXTXDscGAIEQAAAkJeb+iRNt4LqZdNHN9f13vHhTX0dbuoDCAAAlLsiH5NmO9k5/6VnjeiaC2o6dc3wpr6WV+wY8AMIAACUtwG/7iDo3FPK2U19a0tKg7IGP0dvP0AAAJCrIp/uQJruer3yxQW9f0NNl509omKUvepnNPgBBAAAyt2A396m14uOivSRCxv6wIaqahWnuZZXO7DVDxAAAChXRT7Kbuqrlk1XjlV17UU1vWR1rGbLa3p+eM5vfFYAAQCA8nTOn/rhTX2XNHTaSwrq9MKBBj/O+QECAIAc3dTX6Qe1e0GvfElRv3NJVuSTeml63ivinB8gAADI3019j857vXR1rGsvqulNrx5RrWya6wyLfHjiBwgAAJSfIp/w2Jv63vn6il5wdKRmmyIfgAAAQHkb8LPhTX3FSLpyrKoPnlfVSWsKarcXDPix+AMEAADKzTl/sxPkg7Tx5FJW5HNKWb3+gpv6WPgBAgCAnPzAcVI3kaZbXq9YU9A1F9S15cyyFLIBP8eAH0AAAKD83dTX8nrhUZE+8msNfeDcqmpl02wrKDDgBxAAAOSHGy7qM+2gStH0mxtruuaCWnZTX9trpsWAH0AAAJCvm/qG5/ypl9585vCmvhcV1On77MKeiAE/gAAAQHka8Gv3glq9oNedWNJHL67pnOFNfTMtzvkBAgCAXBb57G1mA35Xb6rpjWeUVS/ZgZv6eOIHCAAAlK8Bv4VFPletr2jVaKRmy2uGIh+AAABA+bqpb1jkUyuZrhyv6upNVa1dU1Cr5Q9c2MPiDxAAAChfN/WFIG1YW9LHNtd01okl9XoLinw45wcIAABysPBLiiKp25dm+16nrSlq8g3ZTX0+SNNzXo6FHyAAAFD+inyaXi84KtJ1Eyv0jtdXVCma5trhwBAgAAIAgLzc1CdpuhVUL5s+urmu945XsyKfDjf1AQQAAMpdkY9Js53snP/Ss4ZFPmsK6nS9plvc1AcQAAAojwN+3UHQuaeUs5v6hkU+001u6gMIAAByV+TTHUjTXa9Xvrig92+o6bKzR1SMdKDIh3N+gAAAQPka8Nvb9HrRUZE+cmFDH9hQVa3iNNfyage2+gECAADl7aa+2XZQtWy6cqyqay+q6SWrYzVbXtPzw3N+47MCCAAAlJcLe5qdIB+k808rafKShk57SUGdXjjQ4Mc5P0AAAJCjhb/bD9rXHd7Ut7mmdS8vKQRpet4r4pwfIAAAyN9NfY/Oe710dazrL69p4ldHVCuZZttBMp74AQIAAOWqyCc89qa+d76+ohccHanZ5qY+gAAAQHkr8rHhTX3FSLpyrKoPnlfVSWsKarcXDPix+AMEAADKTZFPs5sN+G08uZQV+ZxSVq+/4KY+Fn6AAMBHAOTkD7PLinxm+16nvqigay6oa8uZZWk44OcY8ANAAACUuyKffS2v41cevKmvWswG/IJ44gdAAACUtyKfmXZQpWj6wMaarrmgpuNXZjf1MeAHgAAA5O2mvmGRT+qlN585vKnvRQV1+tzUB4AAACiPRT7tXlCrNyzyubimc4Y39c20huf8LPwACABAfgb8ekl2Yc8r1hR09aaa3nhGWfWSHbipjyd+AAQAQDm7qW/ea83RkT58fl3vW1/VqtFIzRbn/AAIAIDyds6vYZFPtWS6cryqay/Mbuprtf2BC3tY/AEQAADlp8hnvhcUgrRhbUkf21zTWSeW1OlmN/VFjvf5ARAAgHws/JKiSOr2syKf09YUNfmGus4/tSQfxMIPgAAA5HHAb+ClmabXC446WORTKZrm2uHAbX4AQAAAlJ+b+h6d92pUnD66ua73jld1/FFZkc8sA34ACACAclfkM9MKiiPpXWNV/caGqk57cUGdLkU+AAgAgPI64NcdBJ17Slm/dV5V55xS1mAQND3vFVHkA4AAAOToD1qU3dQ33fV65YsLev+Gmi47e0SFSJpuejmu6AVAAACUvyKfpteLjor0kQsb+sCGqmoVp7mWVzsw4AeAAAAobzf1zbaDqmXTlWNVXXtRVuTTbHlNzw/P+Y3PCgABAFBeLuxpdoJ8kM4/raTJSxo67SUFdXrhQIMf2/0ACABAjhb+bj9oX3d4U9/mmta9vKQQdHDAj+1+AAQAID8Dfv0ke5//patjXX95TRO/OqJayTTbDhKT/QAIAIByV+TzyJzXcaORPnxeQ+98fUUvODpSs81NfQAIAIDyVuRjw5v6ipF05VhVHzyvqpPWFNRuLxjwY/EHQAAAlJsin2Y3G/DbeHJJH9xU1YZTyur1g6Znhxf2sPADIAAA+bmwpzvIbuo79UUFXXNBXVvOLEvDAT/HgB8AAgCg3BX57Gt5Hb/y4E191WI24BfEEz8AAgCQrwE/Zef8laLpAxtruuaCmo5fmd3Ux4AfAAIAoJzd1GfSbCcoBOnNZ47omgtqOvVFBXX63NQHgAAAKI9FPq1eUKef3dT3wU1VbVhbUhqkmdbwnJ+FHwABAMjPgF8vyS7sOW1NQR86r6ZLzxpRKcqOAPaHAwAgAADK0U19815rjo704fPret/6qlaNRpqd9+oEFn4ABABAeTrn17DIp1oyXTle1bUXZjf1tdr+wIU94qY+AAQAQLkp8pnvZQN+G9aW9LHNNZ11YkmdbnZTX+R4nx8AAQDI1YU9nX5Quxf0ypcU9TuX1HX+qSX5IBZ+AAQAII8DfonPLuw5YXWsay+q6U2vHlGtbJprhwPhAAAIAIDyc1Pfo/NejYrTb2+u673rqzr+qOymvlmKfAAQAADlq8jHSTOtoDiS3jVW1W9sqOq0FxfU6XpNN7MBPxZ/AAQAQPka8OsOsiKf3zqvqnNOKWswCJqe94q4sAcACADIycK//6a+RJruer3yxQW9f0NNl509okIkTTe9HFf0AgABAMrVOb+XNN3yesFRkT7yaw19YGNVtYrTXMurHXjiBwACAHL35N/vBPmKDt7UNxzwm54fXthDkQ8AEACQLwMftP7Usj779hVa+8LhTX1Nryhiux8AntaD1Nwt6wIfA7TEJv0faXod23AqxaZmN8hZNggIAHiaP0v5CLDU+CCtXuGUemm+m73Pz+IPAAQALAODZPgNzHcwABAAoGX13j8AgAAAAAAIAAAAgAAAAAAIAAAAEAAAAAABAAAAEAAAAAABAAAAEAAAAAABAAAAEAAAAAABAAAAEAAAAMDzFwCCFPgYAABYPoIUXOy4WBUAgOUkdmYuSUPTORM7AQAALIMnf2dK0tB0CuH+UmzDXwcAAHnOAKXYpBDud+IIAACA5cWZOYVQ5JMAAGA57QOEopP0AJsAAAAsm4d/SXrAObkHnDMpBGYAAADI95N/cM7k5B5wwUKFTwQAgGWUAyxUnPf6u0HqJRmtgAAA5Jq5Qerlvf7OSZphAgAAgGUSAbK/zDg/SH/WT3w7ikwh0AUAAIByefyvEEWmfuLbfpD+zGnQ+uckVTtyYiMAAIAci5wsSdXWoPXP7qGHOh0zPViMXZYPAABAPl/+j53M9OBDD3U67uRt9/XNtMc56oABAMhzAnDOZKY9J2+7r+8kyYdwjyKTZAQAAAByyYIiy9Z8SW64K/BjhSCFwBwAAAD5PAGw4Vr/4wMBIIrd/xz0fGJGFwAAALl8/jdzg55Potj9zwMBYFDy/6/dT9txbMargAAA5O8VwDg2a/fT9qDk/58kucnJSffgnvmWk/1TiTcBAADIZQQoxU5O9k8P7plvTU5OOnfR8d+OfuWquwfO7Luu4CSZ54MCACBPzLuCkzP77q9cdffgouO/HbnTX1YLkpSm4X/JMwgIAEAuBwB9yNZ6Sae/rBacxse9JHmzHw0GPpWJQUAAAPJ1AYAbDHzqzX4kSRof907aFiRpNEQPdPrpv5aLEYOAAADkaACwXIys00//dTRED2S/ui04M4WwfSKyt+1sSbqrWHCSAnMAAADkIwL4bG3XXfa2na2wfSIyU8i2+1ftsWFJ4G4ZjYAAAChPDYBm2Rq/YM13+88CsoyQfrffT70UIj4wAABysQMQ9fupDz797sI132XtQNt8CLIVq0b+d6+f/lOlFFmQOAYAAGApL/2Sr5Qi6/XTf1qxauR/hyAz23YwAGQmnF3w33te+l5ciKRAAAAAYIknAB8XInnpe3bBf+9JEwfW/YMBYMfwF8x9iz4AAADy8/6/M/ethWu9JNmC1wTMTKH1tbOPl5Xul6yRpCGYiSAAAMBS7P+PzKQwp9B7efWy7z+0f61/zA6AmUIIk6562fcf6qfhuyPliNcBAQBYwq//jZQj9dPw3Wzxn3T7F//HzQBImppy2S+6HWbZ9AAAAFiaE4Bm2Zq+cI3/uSOAhccA89vHfskS94CMYwAAAJbs9n8IcyH2J9a27P7Xhdv/P7cDsP8YoLZl97/20/C9CscAAAAsye3/Srb9/71s8X/s9v/PHwEs2CIwF90SAscAAAAsxe3/ELK1/Im2/584AIzvTiWpV0i+Od8ePFwqRhGXAwEAsHS2/0vFKJpvDx7uFZJvLlzbnzIAZMcAE9HqLbvng/TnpVIkSSkfKQAAS0JaKkUK0p+v3rJ7PoTs8p9fvAMgHSgKiOPoj/r91JsFx+cJAMDiZxZcv5/6OI7+6PHlP78wANiWHWkIk65y/3fu7vbTuyvl2EII7AIAAKDFvP0f0ko5tm4/vbty/3fuDmHS2ZYd6dMOAJKkqSln2+TN2Rei2FlgCgAAgMV+/q8odmbOvmDb5J9o+O8JewAe3wkgSc2vjR0dmbvXnK0aJEF0AgAAsDiH/wqxKfjwSBr82vplux/dP9v3jHYAzBQ0NRY1Lt+9d+D11ZGR2MQwIAAAi1U6MhLbwOurjct379XUWPRki/9THwFI0vhuH4LMRdEXO52k70xRoBkAAIBF99q/M0WdTtJ3UfTFEGQa3/2URX7uqScJ5bVjwjXecsf9/YH/Wq0SW/A0AwIAsLh6/4KvVWLrD/zXGm+5437tmHBmevYBYOF9AoUo/sNBEuSYAQAAYFFxJhskQYUo/sOgp7dO29MbLJh00jbN3jL+nXqlMD7fHqRmFvGRAwDw/L/6V6sUomZ7MLXi8qlzpEmZbfuFu/VPr+Bnx31mJh9F0TbvA1sAAAAsEibJ+6AoirZlR/f3HbodgP27AGbb/OxX1+2qV+LxJrsAAAA870//9UoharaTqRVv3bVu/1r9dP7Zp1/xO0wUqYWtqfepYxsAAAA9z2f/Sr1PUwtbF67Vh3QHIEsaE5HZjnTmq+NfWVErvm222U+dYxcAAIAjzfuQrqgXo9n5/p+MvnXq7fvX6KcdHp7Zv+6kEILMgn2q202TODITvQAAABxpIY7Mut00sWCfytp7T3pG67F7ZjcMbfPaMeFWXLHrge4gubFaiZ2nFwAAgCP99O+rldh1B8mNK67Y9UD23v82/0yHB59p17BJ0uzXXjtacIUHnbMV/UEw7ggAAODIdP4XCxa8D7MDPzhhxWXfnXmqzv9DdAQw/BfsmHCjl393epCGj5fLsQuBXQAAAI7Q5L8vl2M3SMPHRy//7vSw9S88m9cH9ex2ASZNU1Ou+ZD97UgpflWrm3hn5vjSAABwePgQfLUcu04v+R/148OvanzcS9vCswkAz2rBznYB7jNbtzuRdx8a/g8xDAgAwGF0YK317kO2bncyLOoLz7ZA6DlsQ2SvHEz/ybo/HF1ReP/sHK8FAgBw2F77axSjmdnB51e+bde/e6av/R2SHYCDdvgQJl3S713baiUPVkoR8wAAAOjQn/tXSpFrtZIHk37v2uyOnh3+Oe4mPHv7jwJWvfv7zUHqr3LOnvVWBAAAePL11jmzQeqvWvXu7zefy9b/IdoBkGzLjjTsGotXXjH1nWY3/Xy9Voy8DylfLgAAdEi2/uu1YtTspp9fecXUd8Kusdi27EgPxSVCOgTvJJo0aXtv2lkdqZT/Z7FgJ7R7KW8FAADwHKf+K6XI9QfhwU67+8pjrtzYerZT/4d8B+CJjgLMLEQcBQAA8JxEpmBm4VBu/R/SAPD4o4D5zuB3a/ViFIISvnwAAOjZ7K4ntXoxmu8MfvdQbv0f0iOAx78a6GxH2rxl3V9VK/HG2fkBrwYCAKBn+MpfrRC12snO+uW7zvXP8ZW/w7oDcMDWHcEHWTC7ot1LHi4VnQtBvBoIAMDTe/L3paJz7V7ycDC7wgeZtu4Ih6FU6NCybfLaMeHql935cKefXlGInDmTDzQFAgDw1Iu/FJzJFyJnnX56Rf2yOx/Wjgln2w79g/RhmdLfPw9wzNv+emer4z9caxRjiXkAAAB+gaTWKMatjv/wMW/7652H+tz/sM4APCbJ7BqLbd3uZO6WdV+u1wtvn5sbJGaK+foCAPDzQ3+NRiFuNgdfaVy+6x3719DD9e+zw/wfY9o6aTr+7nKr0ZoqF6JXz3cShgIBANBjh/5qI3HUHaR3Veeq43ro9K62Hpr3/Z+XADAMAc5M/mefP+vYxsqRe4qxrWpREgQAwMErfkuR6yfhkbnpzsnHvf8He/avnTq8NwvqcPcX+7B9Ijru/T/Y0+kNLvQhPFqMnbg0CAAgLvnxxdjJh/Bopze48Lj3/2BP2D4RHe7F/4jsADx+HmDmK2MbGvXiznY3SRMv5+zI/X8AAGDxPPkrxE6+Uo6juWZ/4+jbd99xuM/9j+gOwIGksW53EnaNxaNv333HbDt5b6UcR7GT94HXAwEAy3fxn20n7z3Si/8R3QFY2BRotiOd/uq696yoxH/ETgAAYDkv/ivfuusL4TA0/S2aHYCDMwHDOwPeuusL7AQAAJb94r9rLD7Si//zEgAWHgcQAgAAy37xP4Lb/s97ACAEAABY/J+/xf95DQCEAAAAi//zuAYvhg9n/wexcDAw9cGMsiAAgJb2e/6Rs7DYFv9FEwCeKAR0e6n6qacxEACwZBv+ipFz5VKkxbb4S8/zEcDjjwN2DY8D5pqD88xpulqKnfch5dsIALDUuv2rpdiZ0/Rcc3Deyrfu+sKuRbT4L6odgMfvBDxy8+tf3SgVvhk7O26+m3KLIABAS+VWv1o5ihMffjbXG2xedcVf3xUW2eK/qHYAHj8YuOqKv75rdrp/em/g72o0CrEPSpgMBAAs2oU/G/hLGo1C3Bv4u2an+6cv1sV/UQaAAyFg+0R07FV/87NWq3tOr5v88YpGITaFNIhLhAAAi23xD94U0hWNQtzrJn/canXPOfaqv/lZ2D4RLcbFf1EeATzmA52Us23ZjUitW9d/qBi7/5SmQd1+mjpnEd9yAAAtgvP+cjGKosjUT/yHq5feecPj1zACwLM7SzFp0sy2+ZlbxjeVI/elUik6bq6VMBcAAHjez/sb1Tju9dKfdVP/ztHLp24PYdJJ24LZ4u60WfSv2JkpmG3zYddYPHr51O1zg8HpnX56e6NeiLPgxZEAAODIv+InyTfqhbjTT2+fGwxOH7186vas13+bX+yL/5LYAXhM0to+EdmW7MKE+a+tnywVbGuQ1Ol5dgMAAEfsqX+k5GKT1BuErbXL7tz2+DVqKVhSJTu2ZUcaJuVCmHS1y+7c1uqn5wUfftyoF+Ig+cBuAADgMLb6heFTf/Dhx61+el7tsju3hTDpwqTcUlr8l9wOwBP1BTx444YVLxj1n3DO/aYU2A0AABy2p37J5L3/3E9n3MdPuOqO2cX6il+uA8DPHQncMr6pELvPFsvxy+bmBz6EIGqEAQB6jmf9ZqZGreD63eTHg8RfXbt86valuOWvpXwE8IRHAkEWJsfi2uVTt//LjDuj100+N1KMXK2c1QgHbhYEADzzJ/7gfUhr5diNFCPX6yaf+5cZd0bt8qnbw+RYHIJsKS/+S34H4Ml2A5pfHz+n4NwnS6X4VzvdRP2BT82Zsxz99wIADkubXwg++GLBRSPlWL1e8rcD7z9Wf8vUd/Lw1J+bHYAn3A3YPhHV3zL1na/MzL6u3U2vdk57VtQKkZOMi4UAAHqKQh8n2YpaIXJOe9rd9OqvzMy+rv6Wqe+E7RNRHp76c7kD8KS7AX+y8dhCKf1tmV1VKrri3HwSpODNaBIEAEghhFQy16jF1uv7vkK4cdCLrqu/beeevD315z4AKNvGMW2fOPBaRvPWsZOdRb8Vmb2zFDvNtQdeUiAIAMByXvhljUrB9RKvNIQv+ZBeX7909z37F35t2eFN+Zwls2UwyGHasSAIfH38nGIUfSRytjFy0mw7CSZ5GTMCALAczviVvc/vVlRiS72U+rCzn6afWXjOr4kdS6LNjwDwNC8W0tqJA+c3ne3rN5rs30emjXHsNN9J5L0SSZEZQQAA8jbVLyl1TnFtJFaSeKVBO4PCfxjZcufOAwv/vTvCYr7AhwDwHOcDFn6B219fd7bMrgzSWysjcbHTGb41YDKjRwAAln57X1AoFlw0MhKr3Un6Jn1VIdxUecuu7z/RA+JysWyfdB+/xdO8dePJsfNvD95fMVIurPaJ13w3Ddkdz+bYFQCApfO0v/9nd60cmYudOt3Bw+bczYl3X6lfuvOeJzoiXm6Mb5RJpx33HUh+za+tX10suIuTNLwjNp1dLDn1eql6Az/8BiEMAMDi3OLP7oMpFVxUKkXq97ySoO/HkX25P/Dfql9258MHHwBPCmbblvX9MSxkC2cExsfcwk7n4fHAO8x0frkQvVAmtbupBqlPjTAAAIti0Q+SCpGLKuVIClJ3kP5LCPpLhfDl/dv8+++Q0dRuv1zO+AkAz/KtgYXHA+HPLq63us1LImdv9KnGKyNRQ15q91IlqU9lFiQ5y1GxEgAs0il+L8krBIsjF1VKkeSkdiedc5GmUh9uq5br/9V+/VvNJ/uZDgLAL7R9+0Q0MWwZ3P9rrdvGXugGbmOQ/XoIGq+UooZMGiRenZ4PktKsXsBMBAIA0HO/jycEyYKkaKTkrBA7KUjtXjpnpilT+DNf8Durb9z9LwvnvHZI2rJMz/cJAId8V+CxZ0at28ZeGPnCGT7xFwbTmZHZy0ulSApBvb5Xb+CHZ1IWTMECRwYA8JRb+qbggyxIwSRzpYKzUtFJZur1UqUh3G9BP3Sx+3bqBn/3mEV/ONPF0z4B4LCYnJTbqjGnreN+YRgIYSIafGPfqwaD8Bonvc6H8CuRc2tKRSc5Uzrw6idegzSEEIK34Te4SQoyp6yFiK8HgGVQxCPZ8OxeshCyXVNXiMyKsVNUcJLPHqRS7//Zmf29l/6mULDvFd5w1P8wO/hUH8Kk09Ypt1W7/TbO9gkARzQMrJ0wPe6YQJLCty6stLvtk2O5td7CqSHxr/FB/zZyNloeibNPPg0KPqg38Eq9lPgQzBQUQtj/xQnZUcL+LxZHCgCWwhn9/qU9HHgMN7MQZLEzi5xUKjiZMynKina7nUSpDzPO9I8Wu++5YP+QyN9bKVfusYu/3f6517glbb13R2DRJwAsjrsHwqRpasrpkWPDE71XGr79aytn5+ZPKEbx2sjpl3u99FfM2VEmnZD60BgpRSUFqVDIzrd8CPL+4C5WL3ns3wPAYuKcqRTbY/7eWba3ORh4yaROL+1FzuaC9GDwYV+pFP196vWTfprcu6JRe9Au/G/TeqLellV7TOPjXrYt5LWbnwCQt7mBVXuyHYJ1u1M9yTdt2H7uUfO+d3y5WDy+201G48id3k+SINkvFyL3b5I0hBBkkk6MI6snPgSOCwAspm392JklaWhKesBMIY7MBqn/v1L4STGOLUn93eVyPNPt9x+qudJDtuWv9j3ZuhR2jWWXtD1ybOA8//D5/wHwmD4CGIawqwAAAABJRU5ErkJggg==", "base64"),
  "/icon-maskable.png": Buffer.from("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", "base64"),
};
const MANIFEST = JSON.stringify({
  name: "Majlis", short_name: "Majlis", description: "Watch together with friends, with voice and video.",
  start_url: "/", scope: "/", display: "standalone", orientation: "any", background_color: "#14172A", theme_color: "#14172A",
  icons: [
    { src: "/icon-192.png", sizes: "192x192", type: "image/png" },
    { src: "/icon-512.png", sizes: "512x512", type: "image/png" },
    { src: "/icon-maskable.png", sizes: "512x512", type: "image/png", purpose: "maskable" },
  ],
});
// A tiny service worker: lets browsers offer "Install app". It never caches, so you always get the latest version.
const SW = "self.addEventListener('install',()=>self.skipWaiting());self.addEventListener('activate',e=>e.waitUntil(self.clients.claim()));self.addEventListener('fetch',()=>{});";

const TYPES = { ".html": "text/html; charset=utf-8", ".js": "text/javascript", ".css": "text/css", ".svg": "image/svg+xml", ".json": "application/json", ".ico": "image/x-icon", ".png": "image/png", ".webmanifest": "application/manifest+json" };

function serveStatic(req, res, pathname) {
  let file = pathname === "/" || pathname.startsWith("/r/") ? "/index.html" : pathname;
  const full = path.normalize(path.join(PUBLIC, file));
  if (!full.startsWith(PUBLIC)) { res.writeHead(403).end(); return; }
  fs.stat(full, (err, st) => {
    if (err || !st.isFile()) { res.writeHead(404, { "Content-Type": "text/plain" }).end("Not found"); return; }
    const type = TYPES[path.extname(full)] || "application/octet-stream";
    const range = /bytes=(\d*)-(\d*)/.exec(req.headers.range || "");
    if (range) {
      const start = range[1] ? Number(range[1]) : Math.max(0, st.size - Number(range[2]));
      const end = range[1] && range[2] ? Math.min(Number(range[2]), st.size - 1) : st.size - 1;
      if (start >= st.size || start > end) { res.writeHead(416, { "Content-Range": `bytes */${st.size}` }).end(); return; }
      res.writeHead(206, { "Content-Type": type, "Content-Range": `bytes ${start}-${end}/${st.size}`, "Accept-Ranges": "bytes", "Content-Length": end - start + 1 });
      fs.createReadStream(full, { start, end }).pipe(res);
      return;
    }
    res.writeHead(200, { "Content-Type": type, "Content-Length": st.size, "Accept-Ranges": "bytes", "Cache-Control": "no-cache" });
    fs.createReadStream(full).pipe(res);
  });
}

const server = http.createServer(async (req, res) => {
  const url = new URL(req.url, "http://x");
  const p = url.pathname;

  // Live stream of room events for one person.
  if (p === "/events" && req.method === "GET") {
    const code = cleanCode(url.searchParams.get("room"));
    const id = String(url.searchParams.get("id") || "").slice(0, 40);
    if (!code || !id) { res.writeHead(400).end("room and id required"); return; }
    const r = room(code);
    if (!r.peers.has(id) && r.peers.size >= MAX_PEERS) {
      res.writeHead(200, { "Content-Type": "text/event-stream", "Cache-Control": "no-cache" });
      send(res, "full", { max: MAX_PEERS });
      res.end();
      return;
    }
    res.writeHead(200, {
      "Content-Type": "text/event-stream",
      "Cache-Control": "no-cache, no-transform",
      Connection: "keep-alive",
      "X-Accel-Buffering": "no",
    });
    res.write("retry: 2000\n\n");
    const old = r.peers.get(id);
    if (old) { try { old.res.end(); } catch {} }
    const name = cleanName(url.searchParams.get("name"));
    const peer = { name, res, media: { mic: false, cam: false, screen: false } };
    const others = peerList(r);
    r.peers.set(id, peer);
    if (!r.host || !r.peers.has(r.host)) r.host = id;
    send(res, "welcome", { host: r.host, lock: !!r.lock, fresh: !old, you: id, peers: others, video: r.video, queue: r.queue, subs: r.subs, chat: r.chat.slice(-50), serverTime: Date.now(), ice: iceServers() });
    if (!old) broadcast(r, "join", { id, name, media: peer.media }, id);

    const ping = setInterval(() => res.write(": ping\n\n"), 20000);
    req.on("close", () => {
      clearInterval(ping);
      if (r.peers.get(id) === peer) {
        r.peers.delete(id);
        broadcast(r, "leave", { id });
        pickHost(r);
        if (r.waiting.delete(id)) maybeResume(r);
        // Someone left mid-movie: pause for everyone (unless they come straight back).
        setTimeout(() => { if (!r.peers.has(id) && r.peers.size) serverPause(r, name + " left, so the movie paused. Press Play to continue."); }, 4000);
        if (r.peers.size === 0) setTimeout(() => { if (r.peers.size === 0) rooms.delete(code); }, 10 * 60 * 1000);
      }
    });
    return;
  }

  // Send a message to the room (or to one person).
  if (p === "/send" && req.method === "POST") {
    let msg;
    try { msg = JSON.parse(await readBody(req)); } catch { res.writeHead(400).end(); return; }
    const r = rooms.get(cleanCode(msg.room));
    const from = String(msg.from || "");
    if (!r || !r.peers.has(from)) { res.writeHead(404).end(); return; }
    const me = r.peers.get(from);
    const out = { from, type: msg.type, data: msg.data, serverTime: Date.now() };

    let seq = null;
    const hostOnly = r.lock && from !== r.host;
    if (msg.type === "lock") {
      if (from !== r.host) { res.writeHead(403).end(); return; }
      r.lock = !!(msg.data && msg.data.on);
      out.data = { on: r.lock, by: me.name };
    } else if (msg.type === "video" && hostOnly) {
      res.writeHead(403).end(); return;
    } else if (msg.type === "video" && msg.data && typeof msg.data === "object") {
      r.video = { ...msg.data, by: me.name, serverTime: out.serverTime, seq: (seq = ++r.seq) };
      delete r.video.note; r.autoPaused = false;
      out.data = r.video;
    } else if (msg.type === "pos") {
      // The host's player reports where it really is; everyone else lines up to it.
      const d = msg.data || {};
      if (from === r.host && r.video && r.video.playing && d.seq === r.video.seq && d.src === r.video.src && isFinite(d.time)) {
        r.video.time = Number(d.time); delete r.video.startAt;
        r.video.serverTime = isFinite(d.at) && Math.abs(Number(d.at) - Date.now()) < 5000 ? Number(d.at) : Date.now();
        broadcast(r, "msg", { from, type: "pos", data: { time: r.video.time, at: r.video.serverTime, seq: r.video.seq }, serverTime: Date.now() }, from);
      }
      res.writeHead(204).end(); return;
    } else if (msg.type === "wait") {
      // Someone's video is stuck loading: pause everyone until they catch up.
      if (msg.data && msg.data.on) {
        r.waiting.set(from, Date.now());
        if (r.video && r.video.playing && Date.now() > (r.video.startAt || 0) + 1000) { serverPause(r, "Waiting for " + me.name + "'s video to load…"); r.autoPaused = true; }
      } else if (r.waiting.delete(from)) maybeResume(r);
      res.writeHead(204).end(); return;
    } else if (msg.type === "chat") {
      const text = String(msg.data && msg.data.text || "").slice(0, 500);
      if (!text.trim()) { res.writeHead(204).end(); return; }
      out.data = { text, name: me.name, at: out.serverTime };
      r.chat.push(out.data);
      if (r.chat.length > 200) r.chat.shift();
    } else if (msg.type === "media" && msg.data) {
      me.media = { mic: !!msg.data.mic, cam: !!msg.data.cam, screen: !!msg.data.screen };
      out.data = me.media;
    } else if (msg.type === "beat") {
      res.writeHead(204).end(); return;
    } else if (msg.type === "subs") {
      const d = msg.data;
      if (d && typeof d.vtt === "string" && d.vtt.length <= 1500000) r.subs = { name: String(d.name || "subtitles").slice(0, 120), vtt: d.vtt, src: String(d.src || ""), by: me.name };
      else r.subs = null;
      out.data = r.subs;
    } else if (msg.type === "queue") {
      const d = msg.data || {};
      if (d.action === "add" || d.action === "addMany") {
        // one video, or a whole playlist / several links at once
        const list = (d.action === "add" ? [d.item] : Array.isArray(d.items) ? d.items : []).map(cleanItem).filter(Boolean).slice(0, Math.max(0, 300 - r.queue.length));
        if (!list.length) { res.writeHead(400).end(); return; }
        if (d.front) r.queue.unshift(...list); else r.queue.push(...list);
        list.slice(0, 30).forEach((it) => fillTitle(r, it));
        // nothing playing yet (or the last video finished): start the first one straight away
        if (d.autostart && !hostOnly) { const first = r.queue.indexOf(list[0]); const [it] = r.queue.splice(first, 1); startItem(r, it, me.name); }
      } else if (d.action === "clear" && !hostOnly) {
        r.queue = [];
      } else if (d.action === "remove") {
        r.queue = r.queue.filter((x) => x.id !== d.id);
      } else if (d.action === "up") {
        const i = r.queue.findIndex((x) => x.id === d.id);
        if (i > 0) [r.queue[i - 1], r.queue[i]] = [r.queue[i], r.queue[i - 1]];
      } else if (d.action === "play" && hostOnly) {
        res.writeHead(403).end(); return;
      } else if (d.action === "play") {
        const i = r.queue.findIndex((x) => x.id === d.id);
        if (i < 0) { res.writeHead(404).end(); return; }
        const [item] = r.queue.splice(i, 1);
        startItem(r, item, me.name);
      }
      broadcast(r, "msg", queueMsg(r));
      res.writeHead(204).end(); return;
    } else if (msg.type === "next") {
      // Someone's video ended. Move on once, even if several people report it.
      const src = String(msg.data && msg.data.src || "");
      if (r.video && r.video.src === src && r.queue.length && r.lastNext !== src + r.video.serverTime) {
        r.lastNext = src + r.video.serverTime;
        const item = r.queue.shift();
        startItem(r, item, "Queue");
        broadcast(r, "msg", queueMsg(r));
      }
      res.writeHead(204).end(); return;
    } else if (msg.type === "away") {
      out.data = { on: !!(msg.data && msg.data.on) };
    } else if (msg.type !== "signal" && msg.type !== "react") {
      res.writeHead(400).end(); return;
    }

    if (msg.to) {
      const target = r.peers.get(String(msg.to));
      if (target) send(target.res, "msg", out);
    } else {
      broadcast(r, "msg", out, msg.type === "chat" || msg.type === "react" ? null : from);
    }
    res.writeHead(204, seq ? { "X-Seq": String(seq) } : {}).end();
    return;
  }

  if (ICONS[p]) { res.writeHead(200, { "Content-Type": "image/png", "Cache-Control": "public, max-age=86400" }).end(ICONS[p]); return; }
  if (p === "/manifest.webmanifest") { res.writeHead(200, { "Content-Type": "application/manifest+json" }).end(MANIFEST); return; }
  if (p === "/sw.js") { res.writeHead(200, { "Content-Type": "text/javascript", "Cache-Control": "no-cache" }).end(SW); return; }
  if (p === "/yt/playlist") {
    const out = await ytPlaylist(url.searchParams.get("list"), url.searchParams.get("v"));
    res.writeHead(200, { "Content-Type": "application/json", "Cache-Control": "no-store" }).end(JSON.stringify(out));
    return;
  }
  if (p === "/yt/related" || p === "/yt/search") {
    const out = await ytSuggest(p === "/yt/related" ? "related" : "search", url.searchParams.get(p === "/yt/related" ? "id" : "q"));
    res.writeHead(200, { "Content-Type": "application/json", "Cache-Control": "no-store" }).end(JSON.stringify(out));
    return;
  }
  if (p === "/resolve") {
    const out = await resolveLink(url.searchParams.get("url"));
    res.writeHead(200, { "Content-Type": "application/json", "Cache-Control": "no-store" }).end(JSON.stringify(out));
    return;
  }
  if (p === "/time") { res.writeHead(200, { "Content-Type": "text/plain", "Cache-Control": "no-store" }).end(String(Date.now())); return; }
  if (p === "/health") { res.writeHead(200, { "Content-Type": "text/plain" }).end("ok"); return; }
  if (p === "/new") {
    const code = crypto.randomBytes(4).toString("hex").toUpperCase().slice(0, 6);
    res.writeHead(302, { Location: "/r/" + code }).end();
    return;
  }
  if (req.method === "GET") return serveStatic(req, res, p);
  res.writeHead(405).end();
});

server.listen(PORT, () => console.log(`WatchTogether running on http://localhost:${PORT}`));
