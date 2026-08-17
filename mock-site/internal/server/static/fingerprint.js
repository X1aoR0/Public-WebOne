(function () {
  var result = document.getElementById("fingerprint-result");
  if (!result) {
    return;
  }

  var lastReport = null;
  // 指纹采集入口
  collectFingerprint(result)
    .then(function (report) {
      lastReport = report;
      renderReport(report);
      return fetch("/api/fingerprint", {
        method: "POST",
        credentials: "same-origin",
        headers: {
          "Content-Type": "application/json",
        },
        body: JSON.stringify(report),
      });
    })
    .then(function (response) {
      return response.json().then(function (body) {
        return { status: response.status, body: body };
      });
    })
    .then(function (payload) {
      result.dataset.state = payload.body.ok ? "ready" : "error";
      result.dataset.statusCode = String(payload.status);
      result.textContent = payload.body.ok ? "采集完成" : "上报失败";
      renderServerResult(payload.body, lastReport);
    })
    .catch(function (error) {
      result.dataset.state = "error";
      result.textContent = String(error);
    });
})();

function collectFingerprint(result) {
  return Promise.all([collectAudio(), collectMediaDevices(), collectWebGPU()])
    .then(function (asyncParts) {
      var audio = asyncParts[0];
      var mediaDevices = asyncParts[1];
      var webgpu = asyncParts[2];
      return {
        trace_id: buildTraceID(),
        url: window.location.href,
        collected_at: new Date().toISOString(),
        header: {},
        browser: collectBrowser(),
        graphics: Object.assign(collectGraphics(), webgpu),
        audio: audio,
        device: Object.assign(collectDevice(), { mediaDevices: mediaDevices }),
        locale: collectLocale(),
        storage: collectStorage(),
        automation: collectAutomation(result),
      };
    });
}

function renderReport(report) {
  renderDetails("fingerprint-header", report.header);
  renderDetails("fingerprint-browser", report.browser);
  renderDetails("fingerprint-graphics", report.graphics);
  renderDetails("fingerprint-audio", report.audio);
  renderDetails("fingerprint-device", report.device);
  renderDetails("fingerprint-locale", report.locale);
  renderDetails("fingerprint-storage", report.storage);
  renderDetails("fingerprint-automation", report.automation);
  setText("summary-browser", report.browser.userAgent || "-");
  setText("summary-timezone", report.locale.timeZone || "-");
  setText("fingerprint-json", JSON.stringify({ report: report }, null, 2));
}

function renderServerResult(body, report) {
  setText("fingerprint-id", body.fingerprint_id || "-");
  setText("risk-count", Array.isArray(body.risk_flags) ? String(body.risk_flags.length) : "-");
  if (body.summary) {
    setText("summary-browser", body.summary.user_agent || (report && report.browser.userAgent) || "-");
    setText("summary-timezone", body.summary.timezone || (report && report.locale.timeZone) || "-");
  }
  renderRiskFlags(body.risk_flags || []);
  setText("fingerprint-json", JSON.stringify({ report: report, server: body }, null, 2));
}

function renderDetails(id, data) {
  var root = document.getElementById(id);
  if (!root) {
    return;
  }
  root.textContent = "";
  Object.keys(data || {}).sort().forEach(function (key) {
    var term = document.createElement("dt");
    var desc = document.createElement("dd");
    term.textContent = key;
    desc.textContent = formatValue(data[key]);
    root.appendChild(term);
    root.appendChild(desc);
  });
}

function renderRiskFlags(flags) {
  var root = document.getElementById("risk-flags");
  if (!root) {
    return;
  }
  root.textContent = "";
  if (!flags.length) {
    var empty = document.createElement("span");
    empty.className = "risk-flag is-empty";
    empty.textContent = "no_risk_flags";
    root.appendChild(empty);
    return;
  }
  flags.forEach(function (flag) {
    var item = document.createElement("span");
    item.className = "risk-flag";
    item.textContent = flag;
    root.appendChild(item);
  });
}

function formatValue(value) {
  if (value === undefined || value === null || value === "") {
    return "-";
  }
  if (typeof value === "object") {
    return JSON.stringify(value, null, 2);
  }
  return String(value);
}

function setText(id, value) {
  var node = document.getElementById(id);
  if (node) {
    node.textContent = value;
  }
}

function collectBrowser() {
  return {
    userAgent: navigator.userAgent || "",
    platform: navigator.platform || "",
    vendor: navigator.vendor || "",
    webdriver: Boolean(navigator.webdriver),
    cookieEnabled: Boolean(navigator.cookieEnabled),
    doNotTrack: navigator.doNotTrack || "",
    hasChromeObject: Boolean(window.chrome),
    userAgentData: navigator.userAgentData ? {
      brands: navigator.userAgentData.brands || [],
      mobile: navigator.userAgentData.mobile,
      platform: navigator.userAgentData.platform || "",
    } : null,
  };
}

function collectGraphics() {
  var canvas = collectCanvas();
  var webgl = collectWebGL();
  return {
    canvasHash: canvas.hash,
    canvasDataURLLength: canvas.dataURLLength,
    offscreenCanvas: typeof OffscreenCanvas !== "undefined",
    webglVendor: webgl.vendor,
    webglRenderer: webgl.renderer,
    webglVersion: webgl.version,
    webglShadingLanguageVersion: webgl.shadingLanguageVersion,
    webglExtensions: webgl.extensions,
    clientRects: collectClientRects(),
  };
}

function collectCanvas() {
  try {
    var canvas = document.createElement("canvas");
    canvas.width = 240;
    canvas.height = 80;
    var ctx = canvas.getContext("2d");
    ctx.fillStyle = "#f7f7f7";
    ctx.fillRect(0, 0, canvas.width, canvas.height);
    ctx.textBaseline = "top";
    ctx.font = "16px Arial";
    ctx.fillStyle = "#123456";
    ctx.fillText("WebOne 指纹 Canvas 123", 8, 8);
    ctx.fillStyle = "rgba(20, 120, 220, 0.55)";
    ctx.arc(80, 48, 22, 0, Math.PI * 2);
    ctx.fill();
    var dataURL = canvas.toDataURL();
    return {
      hash: hashString(dataURL),
      dataURLLength: dataURL.length,
    };
  } catch (error) {
    return { hash: "", dataURLLength: 0, error: String(error) };
  }
}

function collectWebGL() {
  try {
    var canvas = document.createElement("canvas");
    var gl = canvas.getContext("webgl") || canvas.getContext("experimental-webgl");
    if (!gl) {
      return {};
    }
    var debugInfo = gl.getExtension("WEBGL_debug_renderer_info");
    return {
      vendor: debugInfo ? gl.getParameter(debugInfo.UNMASKED_VENDOR_WEBGL) : gl.getParameter(gl.VENDOR),
      renderer: debugInfo ? gl.getParameter(debugInfo.UNMASKED_RENDERER_WEBGL) : gl.getParameter(gl.RENDERER),
      version: gl.getParameter(gl.VERSION),
      shadingLanguageVersion: gl.getParameter(gl.SHADING_LANGUAGE_VERSION),
      extensions: gl.getSupportedExtensions() || [],
    };
  } catch (error) {
    return { error: String(error) };
  }
}

function collectWebGPU() {
  if (!navigator.gpu || !navigator.gpu.requestAdapter) {
    return Promise.resolve({ webgpuSupported: false });
  }
  return navigator.gpu.requestAdapter()
    .then(function (adapter) {
      if (!adapter) {
        return { webgpuSupported: false };
      }
      return {
        webgpuSupported: true,
        webgpuFeatures: Array.from(adapter.features || []),
      };
    })
    .catch(function (error) {
      return { webgpuSupported: false, webgpuError: String(error) };
    });
}

function collectClientRects() {
  var probe = document.createElement("span");
  probe.style.cssText = "position:absolute;left:-9999px;top:-9999px;font:16px Arial;";
  probe.textContent = "WebOne Client Rects 指纹";
  document.body.appendChild(probe);
  var rect = probe.getBoundingClientRect();
  document.body.removeChild(probe);
  return {
    width: round(rect.width),
    height: round(rect.height),
    top: round(rect.top),
    left: round(rect.left),
  };
}

function collectAudio() {
  var AudioContext = window.OfflineAudioContext || window.webkitOfflineAudioContext;
  if (!AudioContext) {
    return Promise.resolve({ supported: false });
  }
  try {
    var context = new AudioContext(1, 44100, 44100);
    var oscillator = context.createOscillator();
    var compressor = context.createDynamicsCompressor();
    oscillator.type = "triangle";
    oscillator.frequency.value = 10000;
    oscillator.connect(compressor);
    compressor.connect(context.destination);
    oscillator.start(0);
    return context.startRendering().then(function (buffer) {
      var data = buffer.getChannelData(0).slice(0, 128);
      return {
        supported: true,
        sampleRate: buffer.sampleRate,
        length: buffer.length,
        hash: hashNumbers(data),
      };
    });
  } catch (error) {
    return Promise.resolve({ supported: false, error: String(error) });
  }
}

function collectDevice() {
  return {
    screen: screen.width + "x" + screen.height,
    screenWidth: screen.width,
    screenHeight: screen.height,
    availWidth: screen.availWidth,
    availHeight: screen.availHeight,
    colorDepth: screen.colorDepth,
    devicePixelRatio: window.devicePixelRatio || 1,
    innerWidth: window.innerWidth,
    innerHeight: window.innerHeight,
    maxTouchPoints: navigator.maxTouchPoints || 0,
    hardwareConcurrency: navigator.hardwareConcurrency || 0,
    deviceMemory: navigator.deviceMemory || 0,
  };
}

function collectMediaDevices() {
  if (!navigator.mediaDevices || !navigator.mediaDevices.enumerateDevices) {
    return Promise.resolve({ supported: false, devices: [] });
  }
  return navigator.mediaDevices.enumerateDevices()
    .then(function (devices) {
      return {
        supported: true,
        devices: devices.map(function (device) {
          return {
            kind: device.kind,
            hasLabel: Boolean(device.label),
          };
        }),
      };
    })
    .catch(function (error) {
      return { supported: false, error: String(error), devices: [] };
    });
}

function collectLocale() {
  return {
    language: navigator.language || "",
    languages: navigator.languages ? Array.from(navigator.languages) : [],
    timeZone: Intl.DateTimeFormat().resolvedOptions().timeZone || "",
    timezoneOffset: new Date().getTimezoneOffset(),
    dateTimeLocale: Intl.DateTimeFormat().resolvedOptions().locale || "",
    numberLocale: Intl.NumberFormat().resolvedOptions().locale || "",
    clientTime: Date.now(),
  };
}

function collectStorage() {
  return {
    localStorage: storageAvailable("localStorage"),
    sessionStorage: storageAvailable("sessionStorage"),
    indexedDB: typeof indexedDB !== "undefined",
    caches: typeof caches !== "undefined",
    storageEstimate: Boolean(navigator.storage && navigator.storage.estimate),
  };
}

function collectAutomation(result) {
  return {
    webdriver: Boolean(navigator.webdriver),
    pluginsLength: navigator.plugins ? navigator.plugins.length : 0,
    languagesLength: navigator.languages ? navigator.languages.length : 0,
    documentHidden: document.hidden,
    focus: document.hasFocus(),
    section: result.dataset.section || "summary",
    nativeToString: String(Function.prototype.toString).indexOf("[native code]") >= 0,
  };
}

function storageAvailable(name) {
  try {
    var storage = window[name];
    var key = "__webone_fingerprint__";
    storage.setItem(key, "1");
    storage.removeItem(key);
    return true;
  } catch (error) {
    return false;
  }
}

function buildTraceID() {
  if (window.crypto && window.crypto.randomUUID) {
    return window.crypto.randomUUID();
  }
  return "fingerprint-" + Date.now() + "-" + Math.random().toString(16).slice(2);
}

function hashString(value) {
  var hash = 2166136261;
  for (var i = 0; i < value.length; i++) {
    hash ^= value.charCodeAt(i);
    hash = Math.imul(hash, 16777619);
  }
  return (hash >>> 0).toString(16);
}

function hashNumbers(values) {
  var parts = [];
  for (var i = 0; i < values.length; i++) {
    parts.push(values[i].toFixed(6));
  }
  return hashString(parts.join(","));
}

function round(value) {
  return Math.round(value * 1000) / 1000;
}
