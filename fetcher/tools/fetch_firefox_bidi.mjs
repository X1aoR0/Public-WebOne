#!/usr/bin/env node
import process from "node:process";
import fs from "node:fs/promises";

const endpoint = process.argv[2];
const targetUrl = process.argv[3];
const sessionPath = process.argv[4];
const outputPath = process.argv[5];
const timeoutMs = Number(process.argv[6] ?? "30000");
const viewportWidth = Number(process.argv[7] ?? "1280");
const viewportHeight = Number(process.argv[8] ?? "648");
const devicePixelRatio = Number(process.argv[9] ?? "1");
const headless = process.argv[10] === "1";

if (!endpoint || !targetUrl || !sessionPath || !outputPath) {
  console.error("usage: fetch_firefox_bidi.mjs <ws-endpoint> <url> <session-json> <output-json> [timeout-ms]");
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
  if (typeof value === "string") return { type: "string", value };
  return { type: "string", value: String(value ?? "") };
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
        await send(ws, "storage.setCookie", {
          cookie: partialCookie,
          partition: { type: "context", context },
        });
        stats.set += 1;
      } catch (fallbackError) {
        stats.failed.push({
          name: String(cookie.name),
          error: String(fallbackError?.message ?? fallbackError ?? error),
        });
      }
    }
  }
  return stats;
}

async function readCookieNames(ws) {
  const result = await send(ws, "storage.getCookies", {}).catch(() => null);
  const cookies = result?.result?.cookies;
  if (!Array.isArray(cookies)) return [];
  return cookies.map((cookie) => String(cookie.name)).sort();
}

function normalizeSameSite(value) {
  const normalized = String(value ?? "lax").toLowerCase();
  if (normalized === "strict") return "strict";
  if (normalized === "none" || normalized === "no_restriction") return "none";
  return "lax";
}

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

async function navigateWithRetry(ws, context) {
  try {
    return await send(ws, "browsingContext.navigate", { context, url: targetUrl, wait: "none" });
  } catch (error) {
    if (!String(error?.message ?? error).includes("NS_ERROR_NET_RESET")) throw error;
    await sleep(1000);
    return send(ws, "browsingContext.navigate", { context, url: targetUrl, wait: "none" });
  }
}

async function readPageState(ws, context) {
  const result = await send(ws, "script.evaluate", {
    expression: `(() => ({
      url: location.href,
      title: document.title,
      readyState: document.readyState,
      contentType: document.contentType || "",
      htmlLength: document.documentElement?.outerHTML?.length || 0,
      textLength: document.body?.innerText?.length || 0,
      hasChallenge: Boolean(document.querySelector("#zh-zse-ck")),
      hasRoot: Boolean(document.querySelector("#root")),
      hasQuestionTitle: Boolean(document.querySelector(".QuestionHeader-title")),
      hasAnswerBody: Boolean(
        document.querySelector(".AnswerItem .RichContent-inner .RichText")
        || document.querySelector(".AnswerItem .RichContent-inner")
      ),
      followSkeletonCount: document.querySelectorAll(".Topstory-follow .skeleton").length,
      followItemCount: document.querySelectorAll(
        ".Topstory-follow .TopstoryItem, .Topstory-follow .ContentItem, .Topstory-follow .List-item"
      ).length,
    }))()`,
    target: { context },
    awaitPromise: false,
    resultOwnership: "none",
  });
  return fromRemoteValue(result.result?.result) ?? {};
}

async function readBrowserEnvironment(ws, context) {
  const result = await send(ws, "script.evaluate", {
    expression: `(() => {
      const canvas = document.createElement("canvas");
      const gl = canvas.getContext("webgl") || canvas.getContext("experimental-webgl");
      const extension = gl?.getExtension("WEBGL_debug_renderer_info");
      return {
        navigator: {
          userAgent: navigator.userAgent,
          platform: navigator.platform,
          oscpu: navigator.oscpu || null,
          language: navigator.language,
          languages: Array.from(navigator.languages || []),
          hardwareConcurrency: navigator.hardwareConcurrency,
          maxTouchPoints: navigator.maxTouchPoints,
          webdriver: navigator.webdriver,
        },
        screen: {
          width: screen.width,
          height: screen.height,
          availWidth: screen.availWidth,
          availHeight: screen.availHeight,
          colorDepth: screen.colorDepth,
          pixelDepth: screen.pixelDepth,
        },
        window: {
          innerWidth,
          innerHeight,
          outerWidth,
          outerHeight,
          screenX,
          screenY,
          devicePixelRatio,
        },
        visualViewport: visualViewport ? {
          width: visualViewport.width,
          height: visualViewport.height,
          scale: visualViewport.scale,
        } : null,
        media: {
          hover: matchMedia("(hover: hover)").matches,
          pointerFine: matchMedia("(pointer: fine)").matches,
          reducedMotion: matchMedia("(prefers-reduced-motion: reduce)").matches,
          dark: matchMedia("(prefers-color-scheme: dark)").matches,
        },
        webgl: gl && extension ? {
          vendor: gl.getParameter(extension.UNMASKED_VENDOR_WEBGL),
          renderer: gl.getParameter(extension.UNMASKED_RENDERER_WEBGL),
        } : null,
        timezone: Intl.DateTimeFormat().resolvedOptions().timeZone,
      };
    })()`,
    target: { context },
    awaitPromise: false,
    resultOwnership: "none",
  });
  return fromRemoteValue(result.result?.result) ?? {};
}

async function waitForZhihuPage(ws, context) {
  const started = Date.now();
  const deadline = started + timeoutMs;
  let samples = 0;
  let state = {};
  let ready = false;
  const path = new URL(targetUrl).pathname;
  const isQuestionPage = path.startsWith("/question/");
  const isAnswerPage = isQuestionPage && path.includes("/answer/");
  const isFollowPage = path === "/follow";

  while (Date.now() < deadline) {
    state = await readPageState(ws, context);
    samples += 1;
    const shellFinished = !state.hasChallenge
      && (isQuestionPage || isFollowPage ? Boolean(state.hasRoot) : true);
    const businessContentReady = isAnswerPage
      ? Boolean(state.hasQuestionTitle) && Boolean(state.hasAnswerBody)
      : isQuestionPage
        ? Boolean(state.hasQuestionTitle)
        : isFollowPage
          ? Number(state.followSkeletonCount || 0) === 0
            && Number(state.followItemCount || 0) > 0
          : Boolean(state.title) && Number(state.textLength || 0) > 100;
    ready = shellFinished && businessContentReady;
    if (ready) break;
    await sleep(500);
  }

  return {
    elapsedMs: Date.now() - started,
    samples,
    stable: ready,
    readinessType: isAnswerPage
      ? "question_title_and_answer_body"
      : isQuestionPage
        ? "question_title"
        : isFollowPage
          ? "follow_items"
          : "root_and_text",
    state,
  };
}

async function main() {
  const ws = await connectWebSocket(endpoint);
  try {
    await send(ws, "session.new", { capabilities: { acceptInsecureCerts: true } });
    const tree = await send(ws, "browsingContext.getTree", {});
    const context = tree.result.contexts.find((item) => !item.parent)?.context;
    if (!context) throw new Error("No top-level browsing context found");
    if (headless) {
      await send(ws, "browsingContext.setViewport", {
        context,
        viewport: { width: viewportWidth, height: viewportHeight },
        devicePixelRatio,
      });
    }
    const cookieStats = await addCookies(ws, context);
    const cookieNamesAfterSet = await readCookieNames(ws);
    const navigate = await navigateWithRetry(ws, context);
    const readiness = await waitForZhihuPage(ws, context);
    const result = await send(ws, "script.evaluate", {
      expression: `(() => ({
        url: location.href,
        title: document.title,
        contentType: document.contentType || "",
        html: document.documentElement?.outerHTML || "",
        text: document.body?.innerText || "",
      }))()`,
      target: { context },
      awaitPromise: false,
      resultOwnership: "none",
    });
    const page = fromRemoteValue(result.result?.result) ?? {};
    const browserEnvironment = await readBrowserEnvironment(ws, context);
    await fs.writeFile(outputPath, JSON.stringify({
      url: page.url || navigate.result?.url || targetUrl,
      title: page.title || "",
      contentType: page.contentType || "",
      html: page.html || "",
      text: page.text || "",
      cookieStats,
      cookieNamesAfterSet,
      readiness,
      browserEnvironment,
    }) + "\n", "utf8");
    await send(ws, "session.end", {}).catch(() => {});
  } finally {
    ws.close();
  }
}

main().catch((error) => {
  console.error(error);
  process.exit(1);
});
