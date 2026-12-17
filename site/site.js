(function () {
  "use strict";
  // Synchronous SHA-256 for contexts without crypto.subtle (the digest check stays local either way).
  function sha256Hex(bytes) {
    var K = [], H = [], i, j, n = 2, c = 0;
    function frac(x) { return ((x - Math.floor(x)) * 4294967296) | 0; }
    while (c < 64) {
      var prime = true;
      for (i = 2; i * i <= n; i++) if (n % i === 0) { prime = false; break; }
      if (prime) { if (c < 8) H[c] = frac(Math.pow(n, 1 / 2)); K[c++] = frac(Math.pow(n, 1 / 3)); }
      n++;
    }
    var l = bytes.length, total = ((l + 9 + 63) >> 6) << 6, m = new Uint8Array(total), w = new Int32Array(64);
    m.set(bytes); m[l] = 0x80;
    var bits = l * 8, dv = new DataView(m.buffer);
    dv.setUint32(total - 8, Math.floor(bits / 4294967296)); dv.setUint32(total - 4, bits >>> 0);
    function r(x, s) { return (x >>> s) | (x << (32 - s)); }
    for (var o = 0; o < total; o += 64) {
      for (i = 0; i < 16; i++) w[i] = dv.getInt32(o + i * 4);
      for (i = 16; i < 64; i++) {
        var a0 = w[i - 15], a1 = w[i - 2];
        w[i] = (w[i - 16] + (r(a0, 7) ^ r(a0, 18) ^ (a0 >>> 3)) + w[i - 7] + (r(a1, 17) ^ r(a1, 19) ^ (a1 >>> 10))) | 0;
      }
      var a = H[0], b = H[1], cc = H[2], d = H[3], e = H[4], f = H[5], g = H[6], h = H[7];
      for (i = 0; i < 64; i++) {
        var t1 = (h + (r(e, 6) ^ r(e, 11) ^ r(e, 25)) + ((e & f) ^ (~e & g)) + K[i] + w[i]) | 0;
        var t2 = ((r(a, 2) ^ r(a, 13) ^ r(a, 22)) + ((a & b) ^ (a & cc) ^ (b & cc))) | 0;
        h = g; g = f; f = e; e = (d + t1) | 0; d = cc; cc = b; b = a; a = (t1 + t2) | 0;
      }
      H[0] = (H[0] + a) | 0; H[1] = (H[1] + b) | 0; H[2] = (H[2] + cc) | 0; H[3] = (H[3] + d) | 0;
      H[4] = (H[4] + e) | 0; H[5] = (H[5] + f) | 0; H[6] = (H[6] + g) | 0; H[7] = (H[7] + h) | 0;
    }
    var out = "";
    for (j = 0; j < 8; j++) out += (H[j] >>> 0).toString(16).padStart(8, "0");
    return out;
  }
  function digestHex(bytes) {
    if (window.crypto && crypto.subtle) {
      return crypto.subtle.digest("SHA-256", bytes).then(function (buf) {
        return Array.from(new Uint8Array(buf), function (v) { return v.toString(16).padStart(2, "0"); }).join("");
      });
    }
    return Promise.resolve(sha256Hex(bytes));
  }
  window.siteSha256Hex = sha256Hex;

  window.initSite = function (root, opts) {
    opts = opts || {};
    var site = root.querySelector(".site");
    function one(s) { return site.querySelector(s); }
    function all(s) { return Array.from(site.querySelectorAll(s)); }
    var views = all(".view"), nodes = all("[data-node]"), records = all("[data-record]");
    var steps = records.map(function (r) { return r.dataset.record; });
    var chapters = all("[data-chapter]");
    var pages = chapters.map(function (r) { return r.dataset.chapter; });
    var lead = views[0].id;
    var defaults = { inspector: steps[1], guide: pages[0] };
    defaults[lead] = site.dataset.default;
    var field = one(".brief-field"), status = one(".copy-status"), map = one(".map");
    var hasBytes = all(".artifact").length > 0;
    var previous = null, timer = 0, returnFocus = null;
    var titles = { inspector: "Evidence inspector", guide: "Quick start" }, baseTitle = document.title;
    // Keep native anchor scrolling (reload or deep link with a hash) clear of the sticky header.
    function padScroll() {
      document.documentElement.style.scrollPaddingTop = one("header").offsetHeight + 18 + "px";
    }
    if (opts.history) { padScroll(); window.addEventListener("resize", padScroll); }

    function select(el, active, type) {
      if (active) el.setAttribute("aria-current", type || "step"); else el.removeAttribute("aria-current");
    }
    function clearFeedback() { clearTimeout(timer); status.textContent = ""; field.hidden = true; }

    function render(hash, initial) {
      var parts = String(hash || "").replace(/^#/, "").split("/");
      var view = views.find(function (v) { return v.id === parts[0]; }) || views[0];
      var name = view.id, key = parts[1], changed = previous !== name;
      views.forEach(function (v) { v.hidden = v !== view; });
      site.dataset.page = name === lead ? "lead" : name;
      if (opts.history) document.title = titles[name] ? site.dataset.name + " \u2014 " + titles[name] : baseTitle;
      all(".primary a").forEach(function (a) { select(a, a.getAttribute("href") === "#" + name, "page"); });
      if (name === "guide") {
        var chapter = pages.indexOf(key) >= 0 ? key : defaults.guide;
        chapters.forEach(function (el) { el.hidden = el.dataset.chapter !== chapter; });
        all(".chapters a").forEach(function (a) { select(a, a.getAttribute("href") === "#guide/" + chapter); });
        one(".folio-step").textContent = "Step 0" + (pages.indexOf(chapter) + 1) + " of 0" + pages.length;
      } else {
        var step = steps.indexOf(key) >= 0 ? key : defaults[name];
        var at = steps.indexOf(step), middle = at > 0 && at < steps.length - 1;
        nodes.forEach(function (el) { select(el, el.dataset.node === step); });
        all("[data-caption]").forEach(function (p) { p.hidden = p.dataset.caption !== step; });
        map.dataset.active = step;
        all(".branch").forEach(function (b) { b.classList.toggle("dim", middle && b.dataset.branch !== step); });
        one(".inspect-link").setAttribute("href", "#inspector/" + step);
        one(".see-node").setAttribute("href", "#" + lead + "/" + step);
        all("[data-step]").forEach(function (el) { select(el, el.dataset.step === step); });
        var current = null;
        records.forEach(function (el) { el.hidden = el.dataset.record !== step; if (!el.hidden) current = el; });
        // The hint explains the byte check where there is one; pages without any keep their pointer to the guide.
        one(".byte-help").hidden = hasBytes && !current.querySelector(".artifact");
        var next = steps[at + 1], link = one(".next");
        link.textContent = next ? "Next record \u2192" : "Run it locally \u2192";
        link.setAttribute("href", next ? "#inspector/" + next : "#guide");
      }
      clearFeedback();
      if (changed) {
        // Move focus to the new view's heading so keyboard and screen-reader users land on it.
        if (!initial) { var heading = view.querySelector("h1"); if (heading) heading.focus({ preventScroll: true }); }
        if (opts.toTop) opts.toTop(); else window.scrollTo(0, 0);
      }
      previous = name;
    }

    // In-page routes are handled here, so they also work where pushState is unavailable.
    site.addEventListener("click", function (e) {
      var a = e.target.closest('a[href^="#"]');
      if (!a || e.ctrlKey || e.shiftKey || e.metaKey || e.altKey) return;
      e.preventDefault();
      if (a.classList.contains("skip")) { one("main").focus(); return; }
      var hash = a.getAttribute("href");
      if (opts.history) { try { history.pushState(null, "", hash); } catch (err) { /* file:// or sandbox */ } }
      render(hash);
    });
    if (opts.history) window.addEventListener("popstate", function () { render(location.hash); });

    all(".artifact").forEach(function (box) {
      var input = box.querySelector("textarea"), result = box.querySelector('[role="status"]'), check = 0;
      function clearResult() { check++; result.textContent = ""; delete box.dataset.result; }
      input.addEventListener("input", clearResult);
      box.querySelector("[data-reset]").addEventListener("click", function () {
        clearResult(); input.value = input.defaultValue; input.focus();
      });
      box.querySelector("[data-check]").addEventListener("click", function () {
        var id = ++check, bytes = new TextEncoder().encode(input.value);
        digestHex(bytes).then(function (hex) {
          if (check !== id) return;
          var size = bytes.length === Number(box.dataset.size), exact = size && hex === box.dataset.digest;
          box.dataset.result = exact ? "match" : "changed";
          result.textContent = exact ? "Size and digest match" : size ? "Digest mismatch" : "Size mismatch \u00b7 " + bytes.length + " bytes";
        }).catch(function () { if (check === id) result.textContent = "Digest check unavailable in this browser."; });
      });
    });

    all("[data-brief],[data-copy]").forEach(function (button) {
      button.addEventListener("click", function (e) {
        if (e.metaKey || e.ctrlKey || e.shiftKey || e.altKey) return;
        e.preventDefault();
        clearFeedback();
        var isBrief = button.hasAttribute("data-brief");
        var text = isBrief ? field.defaultValue : button.closest(".commands").querySelector("code").textContent;
        function fallback() {
          returnFocus = button; field.value = text; field.hidden = false; field.focus(); field.select();
          status.textContent = "Text selected. Use Copy, then press Escape to return.";
        }
        if (!navigator.clipboard || !navigator.clipboard.writeText) return fallback();
        navigator.clipboard.writeText(text).then(function () {
          status.textContent = isBrief ? "Setup brief copied. Paste it into your agent." : "Copied to clipboard.";
          timer = setTimeout(clearFeedback, 3500);
        }, fallback);
      });
    });
    field.addEventListener("keydown", function (e) {
      if (e.key === "Escape") { clearFeedback(); if (returnFocus) returnFocus.focus(); }
    });

    render(opts.history ? location.hash : opts.route || "", true);
    site.classList.add("ready");
    return { render: render };
  };
})();

(function () {
  function start() { window.initSite(document, { history: true }); }
  if (document.readyState === "loading") document.addEventListener("DOMContentLoaded", start); else start();
})();
