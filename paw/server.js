#!/usr/bin/env node
/*
 * The paw surface (docs/08) — an ADAPTER, an ordinary MCP client behind the
 * wall. Front speaks one-paw HTTP; behind, the MCP session dance happens in
 * <100 lines of zero-dependency client JS inside the page.
 *
 *   GET  /              -> the paw page (group/handle come from ?g=&as=)
 *   GET  /config        -> deployment knobs the page is allowed to see
 *   ANY  /mcp           -> streamed proxy to the room's MCP endpoint
 *   GET  /rooms/<group>/events.stream -> the daemon's SSE tap, proxied
 *                          chunk by chunk (the paw's listening half)
 *   GET  /rooms           -> the fleet browse: every live room on every
 *                          daemon the paw is configured for (PAW_FLEET),
 *                          stitched here from each daemon's read-only
 *                          GET /rooms — no federation in core (docs/08)
 *
 * LISTEN is the daemon's SSE tap (paw-sse): the page holds
 * GET /rooms/{g}/events.stream through this proxy, reconnects with
 * Last-Event-ID, and pulse only paints the first frame. The relay
 * flushes each chunk as it lands and never buffers the stream, and it
 * drops hop-by-hop framing headers (transfer-encoding, content-length)
 * so Node re-chunks honestly instead of corrupting a length-framed body.
 * The newer free tunnels carry held-open SSE; the older "zero SSE
 * bytes" measurement is not a law (docs/08 SEAL-2-stream). Payloads
 * stay opaque end to end (L2); this file never reads a say.
 */
"use strict";

const http = require("http");
const https = require("https");
const fs = require("fs");
const path = require("path");

function upstreamRequest(targetUrl, options, onResponse) {
  const mod = targetUrl.startsWith("https://") ? https : http;
  return mod.request(targetUrl, options, onResponse);
}

const FLEET = (() => {
  const raw = (process.env.PAW_FLEET || "").trim();
  if (!raw) return null;
  return raw.split(",").map((entry) => {
    const i = entry.indexOf("=");
    const bad = `paw surface cannot parse PAW_FLEET entry '${entry.trim()}' — expected env=url (e.g. stable=http://host:8080)`;
    if (i <= 0) { console.error(bad); process.exit(1); }
    const env = entry.slice(0, i).trim();
    const url = entry.slice(i + 1).trim().replace(/\/$/, "");
    if (!env || !/^https?:\/\//.test(url)) { console.error(bad); process.exit(1); }
    return { env, url };
  });
})();
/* the FIRST fleet entry is this door's own daemon (the one /mcp and the
   stream proxy speak to); without PAW_FLEET the door serves one daemon
   under PAW_UPSTREAM, as it always has. */
const UPSTREAM = FLEET ? FLEET[0].url : (process.env.PAW_UPSTREAM || "http://localhost:8080");
const PORT = process.env.PAW_PORT !== undefined && process.env.PAW_PORT !== ""
  ? Number(process.env.PAW_PORT)
  : 8090;
// the paw's own seat when the visit carried no handle (a bare ?g= link still
// has to stand somewhere before it can hear or speak)
const DOOR_HANDLE = process.env.PAW_HANDLE || "paw";
// the deployment's glossary canon (docs/13): a ROOM NAME, pointer only —
// never a glossary; the paw pulses it and renders declared glosses attributed
const VOCAB_GROUP = process.env.PAW_VOCAB_GROUP || "";
const CARD = path.join(__dirname, "paw.html");

const page = fs.readFileSync(CARD);
// The page is one classic script, and its provenance comment above the tag is
// MARKUP, not JS: under node's `vm` the served module is the script BODY plus
// the export, so a headless guard reads the page's pure render functions (the
// class-badge path) without a browser
const html = page.toString("utf8");
const bodyOf = (h) => {
  const token = "<" + "script";
  const open = h.indexOf(token);
  const tagEnd = open < 0 ? -1 : h.indexOf(">", open);
  const start = tagEnd < 0 ? -1 : tagEnd + 1;
  const close = h.lastIndexOf("</" + "script>");
  if (start < 0 || close <= start) throw new Error("paw surface: paw.html has no script body");
  return h.slice(start, close);
};
// the export rides the same seam the page runs in: the browser has no
// `module`, so the guard is inert there; a headless harness (node's vm, a
// test sandbox) gets the pure render functions without a DOM
const pageAsModule = bodyOf(html) +
  "\nif (globalThis.module && globalThis.module.exports) {\n" +
  "  globalThis.module.exports = { classOf, occPanel, chipEl, sayLineDom, history, CLASS_GLYPH,\n" +
  "    parseLayer0Formats, reconcileStateSpine, reduceAgedGates, summarizeSeatActivity,\n" +
  "    spinePanel, setFormatFilter, clearFormatFilter, sayMatchesFilter, renderAll };\n}\n";

const server = http.createServer((req, res) => {
  const url = new URL(req.url, "http://paw.local");

  if (url.pathname === "/mcp") {
    // one-way relay: same method, same body, response relayed verbatim.
    // bounded: a paw's JSON-RPC never needs more than 64 KiB.
    const body = [];
    let size = 0;
    let aborted = false;
    req.on("data", (c) => {
      if (aborted) return;
      size += c.length;
      if (size > 64 * 1024) {
        aborted = true;
        if (!res.headersSent) {
          res.writeHead(413, { "content-type": "text/plain" });
          res.end("paws carry small payloads");
        }
        req.destroy();
        return;
      }
      body.push(c);
    });
    req.on("end", () => {
      if (aborted) return;
      const buf = Buffer.concat(body);
      const upstream = upstreamRequest(
        UPSTREAM + "/mcp",
        {
          method: req.method,
          headers: {
            "content-type": "application/json",
            accept: req.headers.accept || "application/json, text/event-stream",
            ...(req.headers["mcp-session-id"]
              ? { "mcp-session-id": req.headers["mcp-session-id"] }
              : {}),
            "content-length": buf.length,
          },
          // Node sends the request body chunked to a streaming upstream; a
          // presumptive keep-alive hop drops a reused socket mid-answer
          agent: false,
        },
        (up) => {
          res.writeHead(up.statusCode || 502, {
            "content-type": up.headers["content-type"] || "application/json",
            ...(up.headers["mcp-session-id"]
              ? { "mcp-session-id": up.headers["mcp-session-id"] }
              : {}),
            "cache-control": "no-store",
          });
          res.flushHeaders && res.flushHeaders();   // SSE- or JSON-framed: bytes leave as they land
          up.on("error", () => res.destroy());
          up.pipe(res);
        },
      );
      upstream.setTimeout(30000, () => {
        upstream.destroy(new Error("upstream timed out"));
      });
      upstream.on("error", (e) => {
        if (res.headersSent) {
          res.destroy();
          return;
        }
        res.writeHead(502, { "content-type": "text/plain" });
        res.end("room unreachable: " + e.message);
      });
      res.on("close", () => {
        if (!res.writableEnded) upstream.destroy();
      });
      upstream.end(buf);
    });
    return;
  }

  /* the fleet browse (docs/08): fan out over every configured daemon's
     read-only GET /rooms in parallel, tag each daemon's answer with its env
     name, and answer ONE merged view. A daemon that cannot be reached is
     reported ok:false — a loud per-env row, never a swallowed env and never
     a failed whole list. Daemon URLs are the deployment's own config and
     never cross to the page: only env names do. */
  if (url.pathname === "/rooms" && req.method === "GET") {
    const probe = (d) => new Promise((resolve) => {
      const up = upstreamRequest(d.url + "/rooms", { method: "GET", headers: { accept: "application/json" }, agent: false }, (r) => {
        const chunks = [];
        r.on("data", (c) => chunks.push(c));
        r.on("end", () => {
          if ((r.statusCode || 502) !== 200) return resolve({ env: d.env, ok: false, error: "daemon answered " + r.statusCode });
          try {
            const parsed = JSON.parse(Buffer.concat(chunks).toString());
            const rooms = Array.isArray(parsed)
              ? parsed
              : (parsed && Array.isArray(parsed.rooms) ? parsed.rooms : null);
            if (!rooms) throw new Error("not a list");
            resolve({ env: d.env, ok: true, rooms });
          } catch (e) {
            resolve({ env: d.env, ok: false, error: "unreadable rooms list: " + e.message });
          }
        });
      });
      up.setTimeout(4000, () => { up.destroy(new Error("daemon did not answer in 4s")); });
      up.on("error", (e) => resolve({ env: d.env, ok: false, error: e.message }));
      up.end();
    });
    const targets = FLEET || [{ env: "home", url: UPSTREAM }];
    Promise.all(targets.map(probe)).then((daemons) => {
      res.writeHead(200, { "content-type": "application/json", "cache-control": "no-store" });
      res.end(JSON.stringify({ at: new Date().toISOString(), home: targets[0].env, daemons }));
    });
    return;
  }

  if (url.pathname === "/rooms/events.stream" || /^\/rooms\/[^/]+\/events\.stream$/.test(url.pathname)) {
    // the listening half, relayed on the same one-paw origin: the daemon's
    // SSE tap speaks the same one GET the page would make directly. Relay
    // verbatim, chunk by chunk; a closed tab destroys the upstream request
    // so the daemon retires its listener instead of fanning into a corpse.
    const headers = { accept: "text/event-stream" };
    for (const h of ["last-event-id", "cache-control"]) {
      if (req.headers[h]) headers[h] = req.headers[h];
    }
    const upstream = upstreamRequest(
      UPSTREAM + url.pathname,
      { method: req.method, headers, agent: false },
      (up) => {
        // hop-by-hop framing is the relay's to decide: copying a
        // transfer-encoding or content-length makes Node write a body
        // whose framing it already owns
        const out = {};
        for (const [k, v] of Object.entries(up.headers)) {
          if (["transfer-encoding", "content-length", "connection", "keep-alive",
               "proxy-authenticate", "proxy-authorization", "te", "trailer", "upgrade"]
              .includes(k)) continue;
          out[k] = v;
        }
        out["cache-control"] = "no-store";
        out["x-accel-buffering"] = "no";   // nginx-class hops: stream this one
        res.writeHead(up.statusCode || 502, out);
        res.flushHeaders();
        up.on("aborted", () => res.destroy());
        up.on("error", () => res.destroy());
        up.pipe(res);
      },
    );
    upstream.on("error", (e) => {
      if (res.headersSent) { res.destroy(); return; }
      res.writeHead(502, { "content-type": "text/plain" });
      res.end("room unreachable: " + e.message);
    });
    res.on("close", () => upstream.destroy());
    upstream.end();
    return;
  }

  if (url.pathname === "/paw.js") {
    res.writeHead(200, { "content-type": "text/javascript; charset=utf-8", "cache-control": "no-store" });
    res.end(pageAsModule);
    return;
  }

  if (url.pathname === "/config") {
    res.writeHead(200, { "content-type": "application/json", "cache-control": "no-store" });
    res.end(JSON.stringify({ vocabGroup: VOCAB_GROUP || null, handle: DOOR_HANDLE }));
    return;
  }

  if (url.pathname === "/" || url.pathname === "/index.html") {
    res.writeHead(200, { "content-type": "text/html; charset=utf-8", "cache-control": "no-store" });
    res.end(page);
    return;
  }

  res.writeHead(404, { "content-type": "text/plain" });
    res.end("paws only know /, /paw.js, /config, /mcp, /rooms, /rooms/events.stream and /rooms/<group>/events.stream");
});

server.on("error", (e) => {
  // fail loud: a squatting port used to surface only as a 5s 'never came up'
  // timeout in the harness, hiding the real cause
  console.error(`paw surface cannot listen on ${PORT}: ${e.code || e.message}`);
  process.exit(1);
});

server.listen(PORT, () => {
  const addr = server.address();
  const boundPort = typeof addr === "object" && addr ? addr.port : PORT;
  console.log(`paw surface: http://localhost:${boundPort}/ -> ${UPSTREAM}/mcp, /rooms/events.stream, /rooms/*/events.stream, fleet: ${FLEET ? FLEET.map((d) => d.env).join(",") : "single"}`);
});

module.exports = { server };
