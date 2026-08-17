(function () {
  var result = document.getElementById("signed-result");
  if (!result) {
    return;
  }

  var level = result.dataset.level || "basic";
  var secret = result.dataset.signSecret || "change-me-mock-sign-secret";
  var ts = Math.floor(Date.now() / 1000).toString();
  var nonce = randomNonce();
  var cookieValue = "";
  var fingerprint = "";

  if (level === "cookie" || level === "fingerprint") {
    cookieValue = "signed-" + nonce;
    document.cookie = "signed_session=" + encodeURIComponent(cookieValue) + "; path=/; SameSite=Lax";
  }
  if (level === "fingerprint") {
    fingerprint = buildFingerprint();
  }

  sign(secret, ["/api/signed", ts, nonce, level, cookieValue, fingerprint].join("\n"))
    .then(function (signature) {
      var params = new URLSearchParams({
        ts: ts,
        nonce: nonce,
        level: level,
        sign: signature,
      });
      if (fingerprint) {
        params.set("fp", fingerprint);
      }
      return fetch("/api/signed?" + params.toString(), {
        credentials: "same-origin",
        headers: {
          "X-WebOne-Signed-Level": level,
        },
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
      result.dataset.signedLevel = level;
      result.textContent = JSON.stringify(payload.body);
    })
    .catch(function (error) {
      result.dataset.state = "error";
      result.textContent = String(error);
    });
})();

function randomNonce() {
  var bytes = new Uint8Array(8);
  window.crypto.getRandomValues(bytes);
  return Array.prototype.map.call(bytes, function (item) {
    return item.toString(16).padStart(2, "0");
  }).join("");
}

function buildFingerprint() {
  return [
    navigator.userAgent || "",
    navigator.language || "",
    Intl.DateTimeFormat().resolvedOptions().timeZone || "",
    screen.width + "x" + screen.height,
    String(navigator.hardwareConcurrency || ""),
  ].join("|");
}

function sign(secret, payload) {
  var encoder = new TextEncoder();
  return window.crypto.subtle
    .importKey("raw", encoder.encode(secret), { name: "HMAC", hash: "SHA-256" }, false, ["sign"])
    .then(function (key) {
      return window.crypto.subtle.sign("HMAC", key, encoder.encode(payload));
    })
    .then(function (signature) {
      return Array.prototype.map.call(new Uint8Array(signature), function (item) {
        return item.toString(16).padStart(2, "0");
      }).join("");
    });
}
