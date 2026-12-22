#!/usr/bin/env node
// Root-jailed, no-cache static server for the staged Open Resumable Chat Stream site.
// Copyright (c) 2026 Haoyang (Phil) Li. MIT License.
//
// Usage:
//   node site/serve.mjs
//   node site/serve.mjs --port 4321 --root .site --subpath /open-resumable-chat-stream/

import fs from "node:fs";
import http from "node:http";
import path from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";

const REPO_ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const DEFAULT_ROOT = path.join(REPO_ROOT, ".site");

export const MIME = {
  ".html": "text/html; charset=utf-8",
  ".css": "text/css; charset=utf-8",
  ".js": "text/javascript; charset=utf-8",
  ".mjs": "text/javascript; charset=utf-8",
  ".json": "application/json; charset=utf-8",
  ".webmanifest": "application/manifest+json; charset=utf-8",
  ".md": "text/markdown; charset=utf-8",
  ".txt": "text/plain; charset=utf-8",
  ".xml": "application/xml; charset=utf-8",
  ".vtt": "text/vtt; charset=utf-8",
  ".svg": "image/svg+xml",
  ".png": "image/png",
  ".jpg": "image/jpeg",
  ".jpeg": "image/jpeg",
  ".webp": "image/webp",
  ".ico": "image/x-icon",
  ".wav": "audio/wav",
  ".mp4": "video/mp4",
  ".webm": "video/webm",
  ".woff2": "font/woff2",
  ".woff": "font/woff",
  ".ttf": "font/ttf",
};

function normalizeSubpath(raw) {
  const trimmed = String(raw || "/").replace(/^\/+|\/+$/g, "");
  return trimmed ? `/${trimmed}/` : "/";
}

function resolvePath(root, pathname) {
  if (pathname.includes("\0")) return null;
  const file = path.join(root, pathname);
  if (file !== root && !file.startsWith(root + path.sep)) return null;
  if (path.relative(root, file).split(path.sep).some((part) => part.startsWith("."))) return null;
  return file;
}

function inside(root, file) {
  try {
    const real = fs.realpathSync(file);
    return real === root || real.startsWith(root + path.sep);
  } catch {
    return false;
  }
}

export function startServer({ root = DEFAULT_ROOT, port = 4321, host = "127.0.0.1", subpath = "/", log = null } = {}) {
  const base = fs.realpathSync(path.resolve(root));
  const prefix = normalizeSubpath(subpath);

  const server = http.createServer((req, res) => {
    if (log) res.on("finish", () => log(`${req.method} ${req.url} ${res.statusCode}`));
    if (req.method !== "GET" && req.method !== "HEAD") {
      res.writeHead(405, { Allow: "GET, HEAD", "Content-Type": "text/plain; charset=utf-8" });
      res.end("method not allowed\n");
      return;
    }
    let url;
    let pathname;
    try {
      url = new URL(req.url || "/", "http://127.0.0.1");
      pathname = decodeURIComponent(url.pathname);
    } catch {
      res.writeHead(400, { "Content-Type": "text/plain; charset=utf-8" });
      res.end("bad request\n");
      return;
    }
    if (prefix !== "/") {
      if (pathname === prefix.slice(0, -1)) {
        res.writeHead(301, { Location: `${prefix}${url.search}` });
        res.end();
        return;
      }
      if (!pathname.startsWith(prefix)) {
        res.writeHead(404, { "Content-Type": "text/plain; charset=utf-8" });
        res.end("not found\n");
        return;
      }
      pathname = pathname.slice(prefix.length - 1);
    }

    let file = resolvePath(base, pathname);
    let info = file && fs.existsSync(file) ? fs.statSync(file) : null;
    if (info?.isDirectory()) {
      if (!pathname.endsWith("/")) {
        res.writeHead(301, { Location: `${url.pathname}/${url.search}` });
        res.end();
        return;
      }
      file = path.join(file, "index.html");
      info = fs.existsSync(file) ? fs.statSync(file) : null;
    }
    if (!info?.isFile() || !inside(base, file)) {
      res.writeHead(404, { "Content-Type": "text/plain; charset=utf-8", "Cache-Control": "no-store" });
      res.end(req.method === "HEAD" ? undefined : "not found\n");
      return;
    }

    const headers = {
      "Content-Type": MIME[path.extname(file).toLowerCase()] ?? "application/octet-stream",
      "Cache-Control": "no-cache",
      "Last-Modified": info.mtime.toUTCString(),
      "Content-Length": String(info.size),
    };
    res.writeHead(200, headers);
    if (req.method === "HEAD" || !info.size) {
      res.end();
      return;
    }
    fs.createReadStream(file).on("error", () => res.destroy()).pipe(res);
  });

  return new Promise((resolve, reject) => {
    server.once("error", reject);
    server.listen(port, host, () => {
      const bound = server.address().port;
      resolve({
        url: `http://${host}:${bound}${prefix}`,
        port: bound,
        root: base,
        close: () => new Promise((done) => {
          server.closeAllConnections();
          server.close(() => done());
        }),
      });
    });
  });
}

const isMain = process.argv[1] && fs.existsSync(process.argv[1]) && pathToFileURL(fs.realpathSync(process.argv[1])).href === import.meta.url;
if (isMain) {
  const args = process.argv.slice(2);
  const opt = (name, fallback) => {
    const i = args.indexOf(name);
    return i >= 0 && args[i + 1] ? args[i + 1] : fallback;
  };
  const port = Number(opt("--port", "4321"));
  const root = opt("--root", DEFAULT_ROOT);
  const subpath = opt("--subpath", "/");
  const { url } = await startServer({ root, port, subpath, log: (line) => console.log(line) });
  console.log(`serving ${path.resolve(root)} at ${url}`);
}
