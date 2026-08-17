#!/usr/bin/env node
import process from "node:process";

const endpoint = process.argv[2];
const outputPath = process.argv[3];

if (!endpoint || !outputPath) {
  console.error("usage: capture_firefox_session.mjs <ws-endpoint> <output-path>");
  process.exit(2);
}

let nextId = 1;

function send(ws, method, params = {}, timeout = 30000) {
  const id = nextId++;
  ws.send(JSON.stringify({ id, method, params }));
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error(`BiDi timeout: ${method}`)), timeout);
    function onMessage(event) {
      const message = JSON.parse(event.data);
      if (message.id !== id) return;
      clearTimeout(timer);
      ws.removeEventListener("message", onMessage);
      if (message.type === "error") {
        reject(new Error(`${method}: ${message.error} ${message.message ?? ""}`));
      } else {
        resolve(message);
      }
    }
    ws.addEventListener("message", onMessage);
  });
}

function fromRemoteValue(value) {
  if (!value || typeof value !== "object") return value;
  if ("value" in value) {
    if (value.type === "array") return value.value.map(fromRemoteValue);
    if (value.type === "object") {
      return Object.fromEntries(value.value.map(([key, item]) => [key, fromRemoteValue(item)]));
    }
    return value.value;
  }
  if (value.type === "undefined") return undefined;
  if (value.type === "null") return null;
  return value;
}

async function main() {
  const ws = new WebSocket(endpoint);
  await new Promise((resolve, reject) => {
    ws.addEventListener("open", resolve, { once: true });
    ws.addEventListener("error", reject, { once: true });
  });

  await send(ws, "session.new", { capabilities: { acceptInsecureCerts: true } });
  const cookiesResult = await send(ws, "storage.getCookies", {});
  const cookies = (cookiesResult.result?.cookies ?? []).map((cookie) => ({
    name: cookie.name,
    value: fromRemoteValue(cookie.value),
    domain: cookie.domain,
    path: cookie.path,
    size: cookie.size,
    httpOnly: cookie.httpOnly,
    secure: cookie.secure,
    sameSite: cookie.sameSite,
    expiry: cookie.expiry ?? null,
  }));

  const payload = {
    cookies,
    origins: [],
  };
  const fs = await import("node:fs/promises");
  await fs.writeFile(outputPath, JSON.stringify(payload, null, 2) + "\n", "utf8");
  await send(ws, "session.end", {}).catch(() => {});
  ws.close();
  console.log(JSON.stringify({ outputPath, cookieCount: cookies.length }));
}

main().catch((error) => {
  console.error(error);
  process.exit(1);
});
