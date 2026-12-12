"use strict";
/*
 * Near Stop server. No dependencies, Node 18 or newer.
 *   node server.js            then open http://localhost:8000
 *
 * It does three things:
 *   1. Serves index.html.
 *   2. Keeps rider-shared train positions in memory only (nothing is written to disk).
 *   3. Relays GTFS-realtime feeds that do not allow browser requests (/api/rt).
 *
 * Environment variables:
 *   PORT         port to listen on (default 8000)
 *   RT_ALLOW     comma-separated hostnames the feed relay may fetch. Set this when
 *                the server is public, e.g. RT_ALLOW=api.example-transit.org
 *   TRUST_PROXY  set to 1 if you run behind a proxy that sets X-Forwarded-For
 */
const http = require("http");
const fs = require("fs");
const path = require("path");
const crypto = require("crypto");
const dns = require("dns").promises;
const net = require("net");

const PORT = Number(process.env.PORT) || 8000;
const INDEX = path.join(__dirname, "index.html");
const RT_ALLOW = (process.env.RT_ALLOW || "").split(",").map(s => s.trim().toLowerCase()).filter(Boolean);
const TTL_MS = 90 * 1000;          // a shared position expires after 90 seconds without an update
const MAX_RIDERS = 5000;

const riders = new Map();          // id -> {h, lat, lon, line, t}
const hits = new Map();            // rate-limit buckets

function clientIp(req) {
  if (process.env.TRUST_PROXY === "1") {
    const f = String(req.headers["x-forwarded-for"] || "").split(",")[0].trim();
    if (f) return f;
  }
  return req.socket.remoteAddress || "?";
}
function limited(ip, bucket, max) {
  const k = bucket + "|" + ip, now = Date.now();
  const a = (hits.get(k) || []).filter(t => now - t < 60000);
  a.push(now);
  hits.set(k, a);
  return a.length > max;
}
setInterval(() => {
  const now = Date.now();
  for (const [k, v] of riders) if (now - v.t > TTL_MS) riders.delete(k);
  for (const [k, a] of hits) {
    const f = a.filter(t => now - t < 60000);
    if (f.length) hits.set(k, f); else hits.delete(k);
  }
}, 30000).unref();

function send(res, code, obj) {
  const body = JSON.stringify(obj);
  res.writeHead(code, { "Content-Type": "application/json", "Cache-Control": "no-store", "X-Content-Type-Options": "nosniff" });
  res.end(body);
}
function readJson(req, res, cb) {
  let size = 0; const chunks = [];
  req.on("data", c => {
    size += c.length;
    if (size > 2048) { send(res, 413, { error: "too large" }); req.destroy(); return; }
    chunks.push(c);
  });
  req.on("end", () => {
    try { cb(JSON.parse(Buffer.concat(chunks).toString("utf8") || "{}")); }
    catch (e) { send(res, 400, { error: "bad json" }); }
  });
}

function privateAddress(ip) {
  if (net.isIPv6(ip)) {
    const l = ip.toLowerCase();
    if (l === "::1" || l === "::") return true;
    if (l.startsWith("fc") || l.startsWith("fd") || l.startsWith("fe8") || l.startsWith("fe9") || l.startsWith("fea") || l.startsWith("feb")) return true;
    const m = l.match(/^::ffff:(\d+\.\d+\.\d+\.\d+)$/);
    return m ? privateAddress(m[1]) : false;
  }
  const p = ip.split(".").map(Number);
  if (p.length !== 4 || p.some(n => !Number.isInteger(n))) return true;
  const [a, b] = p;
  return a === 0 || a === 10 || a === 127 || a >= 224 ||
    (a === 169 && b === 254) || (a === 172 && b >= 16 && b <= 31) ||
    (a === 192 && b === 168) || (a === 100 && b >= 64 && b <= 127);
}

async function relayFeed(req, res, target) {
  let u;
  try { u = new URL(target); } catch (e) { return send(res, 400, { error: "bad url" }); }
  if (u.protocol !== "http:" && u.protocol !== "https:") return send(res, 400, { error: "http(s) only" });
  if (u.port && !["80", "443", "8080", "8443"].includes(u.port)) return send(res, 400, { error: "port not allowed" });
  const host = u.hostname.toLowerCase();
  if (RT_ALLOW.length && !RT_ALLOW.includes(host)) return send(res, 403, { error: "host not in RT_ALLOW" });
  try {
    const addrs = net.isIP(host) ? [{ address: host }] : await dns.lookup(host, { all: true });
    if (!addrs.length || addrs.some(a => privateAddress(a.address))) return send(res, 400, { error: "address not allowed" });
    // Note: DNS is resolved again by fetch. Set RT_ALLOW on a public server to rule out DNS rebinding.
    const r = await fetch(u, { redirect: "manual", signal: AbortSignal.timeout(8000), headers: { "User-Agent": "NearStop/1.0" } });
    if (!r.ok) return send(res, 502, { error: "upstream " + r.status });
    const reader = r.body.getReader(); const chunks = []; let size = 0;
    for (;;) {
      const { done, value } = await reader.read();
      if (done) break;
      size += value.length;
      if (size > 5e6) { reader.cancel(); return send(res, 413, { error: "feed too large" }); }
      chunks.push(value);
    }
    res.writeHead(200, { "Content-Type": "application/octet-stream", "Cache-Control": "no-store", "X-Content-Type-Options": "nosniff" });
    res.end(Buffer.concat(chunks));
  } catch (e) {
    send(res, 502, { error: "could not fetch feed" });
  }
}

const server = http.createServer((req, res) => {
  const u = new URL(req.url, "http://localhost");
  const ip = clientIp(req);

  if (req.method === "GET" && (u.pathname === "/" || u.pathname === "/index.html")) {
    fs.readFile(INDEX, (err, data) => {
      if (err) { res.writeHead(500); return res.end("index.html not found next to server.js"); }
      res.writeHead(200, { "Content-Type": "text/html; charset=utf-8", "X-Content-Type-Options": "nosniff", "Cache-Control": "no-cache" });
      res.end(data);
    });
    return;
  }
  if (req.method === "GET" && u.pathname === "/api/health") return send(res, 200, { ok: true, relay: true });

  if (req.method === "GET" && u.pathname === "/api/riders") {
    if (limited(ip, "riders", 60)) return send(res, 429, { error: "slow down" });
    const b = (u.searchParams.get("bbox") || "").split(",").map(Number);
    if (b.length !== 4 || b.some(x => !Number.isFinite(x))) return send(res, 400, { error: "bbox=minLon,minLat,maxLon,maxLat" });
    const now = Date.now(), out = [];
    for (const r of riders.values()) {
      if (now - r.t > TTL_MS) continue;
      if (r.lon >= b[0] && r.lat >= b[1] && r.lon <= b[2] && r.lat <= b[3]) {
        out.push({ h: r.h, lat: r.lat, lon: r.lon, line: r.line, age: Math.round((now - r.t) / 1000) });
        if (out.length >= 300) break;
      }
    }
    return send(res, 200, { riders: out });
  }

  if (req.method === "POST" && u.pathname === "/api/share") {
    if (limited(ip, "share", 20)) return send(res, 429, { error: "slow down" });
    return readJson(req, res, body => {
      const id = String(body.id || ""), lat = Number(body.lat), lon = Number(body.lon);
      const line = String(body.line || "").replace(/[^\p{L}\p{N} .\-\/+]/gu, "").trim().slice(0, 40);
      if (!/^[a-f0-9]{16,64}$/.test(id) || !line) return send(res, 400, { error: "bad id or line" });
      if (!(lat >= -90 && lat <= 90 && lon >= -180 && lon <= 180)) return send(res, 400, { error: "bad position" });
      if (!riders.has(id) && riders.size >= MAX_RIDERS) return send(res, 503, { error: "full" });
      const h = crypto.createHash("sha256").update(id).digest("hex").slice(0, 10);
      riders.set(id, { h, lat, lon, line, t: Date.now() });
      send(res, 200, { ok: true, h });
    });
  }

  if (req.method === "POST" && u.pathname === "/api/stop") {
    return readJson(req, res, body => {
      riders.delete(String(body.id || ""));
      send(res, 200, { ok: true });
    });
  }

  if (req.method === "GET" && u.pathname === "/api/rt") {
    if (limited(ip, "rt", 30)) return send(res, 429, { error: "slow down" });
    return relayFeed(req, res, u.searchParams.get("url") || "");
  }

  res.writeHead(404, { "Content-Type": "text/plain" });
  res.end("Not found");
});

server.listen(PORT, () => console.log("Near Stop running at http://localhost:" + PORT));
