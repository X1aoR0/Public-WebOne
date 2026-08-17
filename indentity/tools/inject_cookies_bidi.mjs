#!/usr/bin/env node
// 通过 Firefox BiDi 把已存 session 的 cookie 注入,再导航到验证 URL,然后保持会话不关闭,
// 让本地可视 Firefox 窗口停在目标页面,供人工肉眼确认登录态。
//
// 复用 fetcher/tools/fetch_firefox_bidi.mjs 里已验证的 storage.setCookie 注入逻辑,
// 区别是:注入 + 导航后不 session.end、不关窗,常驻直到被杀。
//
// usage: inject_cookies_bidi.mjs <ws-endpoint> <url> <session-json> [timeout-ms]
import process from "node:process";
import fs from "node:fs/promises";

const endpoint = process.argv[2];
const targetUrl = process.argv[3];
const sessionPath = process.argv[4];
const timeoutMs = Number(process.argv[5] ?? "30000");

if (!endpoint || !targetUrl || !sessionPath) {
  console.error("usage: inject_cookies_bidi.mjs <ws-endpoint> <url> <session-json> [timeout-ms]");
  process.exit(2);
}

let nextId = 1;

function send(ws, method, params = {}, timeout = timeoutMs) {
  const id = nextId++;
  ws.send(JSON.stringify({ id, method, params }));
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error(`BiDi timeout: ${method}`)), timeout);
    function onMessage(event) {
      const message = JSON.parse(event.data);
      if (message.id !== id) return;
      clearTimeout(timer);
      ws.removeEventListener("message", onMessage);
      if (message.type === "error") reject(new Error(`${method}: ${message.error} ${message.message ?? ""}`));
      else resolve(message);
    }
    ws.addEventListener("message", onMessage);
  });
}

async function connectWebSocket(url, timeout = timeoutMs) {
  const started = Date.now();
  let lastError = null;
  while (Date.now() - started < timeout) {
    try {
      const ws = new WebSocket(url);
      await new Promise((resolve, reject) => {
        ws.addEventListener("open", resolve, { once: true });
        ws.addEventListener("error", reject, { once: true });
      });
      return ws;
    } catch (error) {
      lastError = error;
      await new Promise((resolve) => setTimeout(resolve, 250));
    }
  }
  throw new Error(`Timed out waiting for BiDi endpoint ${url}: ${lastError?.message ?? lastError}`);
}

function cookieValue(value) {
  return { type: "string", value: String(value ?? "") };
}

function normalizeSameSite(value) {
  const normalized = String(value ?? "lax").toLowerCase();
  if (normalized === "strict") return "strict";
  if (normalized === "none" || normalized === "no_restriction") return "none";
  return "lax";
}

async function addCookies(ws, context) {
  const payload = JSON.parse(await fs.readFile(sessionPath, "utf8"));
  const cookies = Array.isArray(payload.cookies) ? payload.cookies : [];
  const stats = { attempted: 0, set: 0, failed: [] };
  for (const cookie of cookies) {
    if (!cookie || typeof cookie !== "object" || !cookie.name) continue;
    stats.attempted += 1;
    const partialCookie = {
      name: String(cookie.name),
      value: cookieValue(cookie.value),
      domain: cookie.domain ? String(cookie.domain) : new URL(targetUrl).hostname,
      path: cookie.path ? String(cookie.path) : "/",
      httpOnly: Boolean(cookie.httpOnly),
      secure: Boolean(cookie.secure),
      sameSite: normalizeSameSite(cookie.sameSite),
    };
    if (typeof cookie.expiry === "number") partialCookie.expiry = cookie.expiry;
    try {
      await send(ws, "storage.setCookie", { cookie: partialCookie });
      stats.set += 1;
    } catch (error) {
      try {
        await send(ws, "storage.setCookie", { cookie: partialCookie, partition: { type: "context", context } });
        stats.set += 1;
      } catch (fallbackError) {
        stats.failed.push({ name: String(cookie.name), error: String(fallbackError?.message ?? fallbackError ?? error) });
      }
    }
  }
  return stats;
}

async function main() {
  const ws = await connectWebSocket(endpoint);
  await send(ws, "session.new", { capabilities: { acceptInsecureCerts: true } });
  const tree = await send(ws, "browsingContext.getTree", {});
  const context = tree.result.contexts.find((item) => !item.parent)?.context;
  if (!context) throw new Error("No top-level browsing context found");

  const cookieStats = await addCookies(ws, context);
  await send(ws, "browsingContext.navigate", { context, url: targetUrl, wait: "none" });
  console.log(`[inject] cookies attempted=${cookieStats.attempted} set=${cookieStats.set} failed=${cookieStats.failed.length}`);
  if (cookieStats.failed.length) {
    console.log(`[inject] failed cookies: ${cookieStats.failed.map((f) => f.name).join(", ")}`);
  }
  console.log(`[inject] navigated to ${targetUrl}; 保持会话常驻,请在 Firefox 窗口里肉眼确认登录态。`);
  console.log("[inject] 看完直接关闭 Firefox 窗口(或 Ctrl-C 本进程)。");
  // 不 session.end、不关 ws:让浏览器窗口保持在目标页面。等 WebSocket 断开(Firefox 关闭)再退出。
  await new Promise((resolve) => {
    ws.addEventListener("close", resolve, { once: true });
  });
  console.log("[inject] BiDi 连接已断开(Firefox 已关闭),退出。");
}

main().catch((error) => {
  console.error(error);
  process.exit(1);
});
