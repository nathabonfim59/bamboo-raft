(function () {
  "use strict";

  var STREAM = "/__bbraft/stream";
  var HEALTH = "/__bbraft/stream/health";
  var ACK_EVERY_MS = 40;      // the guest allows an ack every 33 ms
  var MOVE_EVERY_MS = 20;
  var PING_EVERY_MS = 5000;
  var MAX_RETRIES = 5;
  var HEALTH_TRIES = 5;
  var MAX_PER_SECOND = 150;   // the guest closes the socket over 200

  var params = new URLSearchParams(location.search);
  var canvas = document.getElementById("screen");
  var note = document.getElementById("note");
  var statsBox = document.getElementById("stats");
  var ctx = canvas.getContext("2d", { alpha: false, desynchronized: true });
  var showStats = params.get("stats") === "1";
  if (showStats) { statsBox.hidden = false; }

  // fallback leaves for the noVNC view of the same desktop.
  function fallback() {
    var next = new URL(location.href);
    next.pathname = "/vnc.html";
    next.searchParams.set("vnc", "1");
    if (!next.searchParams.has("autoconnect")) { next.searchParams.set("autoconnect", "1"); }
    if (!next.searchParams.has("resize")) { next.searchParams.set("resize", "remote"); }
    location.replace(next.toString());
  }

  function say(text) { note.textContent = text; note.hidden = !text; }

  var ws = null;
  var decoder = null;
  var cfg = null;            // the last config message
  var needKey = true;        // no keyframe seen since the decoder was made
  var lastSeq = 0, ackedSeq = 0, haveSeq = false;
  var gotFrame = false;
  var retries = 0;
  var closing = false;
  var decoded = 0, decodedAt = performance.now(), decodeFps = 0;
  var lastStats = null;

  var sent = 0, sentWindow = 0;
  function budget(essential) {
    var now = Math.floor(performance.now() / 1000);
    if (now !== sentWindow) { sentWindow = now; sent = 0; }
    if (!essential && sent >= MAX_PER_SECOND * 0.8) { return false; }
    if (sent >= MAX_PER_SECOND) { return false; }
    sent++;
    return true;
  }
  function send(obj, essential) {
    if (!ws || ws.readyState !== 1) { return; }
    if (!budget(essential)) { return; }
    ws.send(JSON.stringify(obj));
  }

  function makeDecoder() {
    if (decoder && decoder.state !== "closed") { try { decoder.close(); } catch (e) { /* closed */ } }
    needKey = true;
    decoder = new VideoDecoder({
      output: function (frame) {
        ctx.drawImage(frame, 0, 0);
        frame.close();
        decoded++;
        gotFrame = true;
        say("");
      },
      error: function () {
        // Ask for a fresh start; a decoder in the error state is dead.
        makeDecoder();
        applyConfig();
        send({ t: "keyframe" }, true);
      }
    });
  }

  function applyConfig() {
    if (!cfg || !decoder) { return; }
    decoder.configure({
      codec: cfg.codec,
      codedWidth: cfg.width,
      codedHeight: cfg.height,
      hardwareAcceleration: "prefer-software",
      optimizeForLatency: true,
      avc: { format: "annexb" }
    });
  }

  function onConfig(msg) {
    if (typeof msg.codec !== "string" || !(msg.width > 0) || !(msg.height > 0)) { return; }
    cfg = msg;
    if (canvas.width !== msg.width) { canvas.width = msg.width; }
    if (canvas.height !== msg.height) { canvas.height = msg.height; }
    VideoDecoder.isConfigSupported({ codec: msg.codec, avc: { format: "annexb" } }).then(function (r) {
      if (!r || !r.supported) { fallback(); return; }
      makeDecoder();
      applyConfig();
    }, fallback);
  }

  function onFrame(buf) {
    if (buf.byteLength <= 16 || !decoder || decoder.state !== "configured") { return; }
    var view = new DataView(buf);
    if (view.getUint8(0) !== 1) { return; }
    var flags = view.getUint8(1);
    var key = (flags & 1) !== 0;
    var seq = view.getUint32(4);
    var ts = Number(view.getBigUint64(8));
    lastSeq = seq; haveSeq = true;
    if (needKey && !key) { return; }
    if ((flags & 2) !== 0 && !key) {
      // Frames were dropped before this one: its reference is gone.
      needKey = true;
      send({ t: "keyframe" }, true);
      return;
    }
    if (key) { needKey = false; }
    try {
      decoder.decode(new EncodedVideoChunk({
        type: key ? "key" : "delta",
        timestamp: ts,
        data: new Uint8Array(buf, 16)
      }));
    } catch (e) {
      needKey = true;
      send({ t: "keyframe" }, true);
    }
  }

  function renderStats() {
    if (!showStats) { return; }
    var s = lastStats || {};
    var lines = ["decode " + decodeFps.toFixed(0) + " fps"];
    ["fps", "kbps", "targetKbps", "sentKbps", "queueMs", "restartMs", "unsentBytes", "rttMs", "drops", "droppedFrames", "viewers"].forEach(function (k) {
      if (typeof s[k] === "number") { lines.push(k + " " + s[k]); }
    });
    statsBox.textContent = lines.join("\n");
  }

  function onText(text) {
    var msg;
    try { msg = JSON.parse(text); } catch (e) { return; }
    if (!msg || typeof msg !== "object") { return; }
    if (msg.t === "config") { onConfig(msg); }
    else if (msg.t === "stats") { lastStats = msg; renderStats(); }
  }

  function connect() {
    var scheme = location.protocol === "https:" ? "wss:" : "ws:";
    var query = "";
    var fps = parseInt(params.get("fps") || "", 10);
    if (fps > 0 && fps <= 120) { query = "?fps=" + fps; }
    ws = new WebSocket(scheme + "//" + location.host + STREAM + query);
    ws.binaryType = "arraybuffer";
    haveSeq = false; ackedSeq = 0; gotFrame = false;
    ws.onopen = function () { retries = 0; say("Waiting for the first frame…"); };
    ws.onmessage = function (ev) {
      if (typeof ev.data === "string") { onText(ev.data); } else { onFrame(ev.data); }
    };
    ws.onclose = function (ev) {
      if (closing) { return; }
      releaseAll();
      if (ev.code === 1011) { fallback(); return; }
      if (ev.code >= 4400 && ev.code <= 4499 && ev.code !== 4429) {
        say("The stream closed after an invalid message (" + ev.code + ").");
        return;
      }
      retries++;
      if (retries > MAX_RETRIES || (!gotFrame && retries > 2)) { fallback(); return; }
      say("Reconnecting…");
      setTimeout(connect, 500 * retries);
    };
  }

  // Acks and pings.
  setInterval(function () {
    if (haveSeq && lastSeq !== ackedSeq) {
      ackedSeq = lastSeq;
      send({ t: "ack", seq: lastSeq }, true);
    }
  }, ACK_EVERY_MS);
  setInterval(function () { send({ t: "ping", id: Date.now() % 1000000000 }, true); }, PING_EVERY_MS);
  setInterval(function () {
    var now = performance.now();
    decodeFps = decoded * 1000 / (now - decodedAt);
    decoded = 0; decodedAt = now;
    renderStats();
  }, 1000);

  // Mouse: screen space is the stream's width and height; the canvas is drawn
  // centred and scaled to fit the window.
  function toScreen(ev) {
    if (!cfg) { return null; }
    var rect = canvas.getBoundingClientRect();
    var scale = Math.min(rect.width / cfg.width, rect.height / cfg.height);
    if (!(scale > 0)) { return null; }
    var left = rect.left + (rect.width - cfg.width * scale) / 2;
    var top = rect.top + (rect.height - cfg.height * scale) / 2;
    var x = Math.round((ev.clientX - left) / scale);
    var y = Math.round((ev.clientY - top) / scale);
    return { x: Math.max(0, Math.min(cfg.width - 1, x)), y: Math.max(0, Math.min(cfg.height - 1, y)) };
  }

  var pendingMove = null, moveTimer = 0;
  function queueMove(pos) {
    pendingMove = pos;
    if (moveTimer) { return; }
    moveTimer = setTimeout(function () {
      moveTimer = 0;
      if (pendingMove) { send({ t: "move", x: pendingMove.x, y: pendingMove.y }, false); pendingMove = null; }
    }, MOVE_EVERY_MS);
  }
  function flushMove() {
    if (pendingMove) { send({ t: "move", x: pendingMove.x, y: pendingMove.y }, true); pendingMove = null; }
  }

  canvas.addEventListener("mousemove", function (ev) {
    var pos = toScreen(ev);
    if (pos) { queueMove(pos); }
  });
  var buttons = {};
  canvas.addEventListener("mousedown", function (ev) {
    canvas.focus();
    var pos = toScreen(ev);
    if (pos) { pendingMove = pos; flushMove(); }
    var b = ev.button + 1;
    if (b < 1 || b > 3) { return; }
    buttons[b] = true;
    send({ t: "button", button: b, down: true }, true);
    ev.preventDefault();
  });
  window.addEventListener("mouseup", function (ev) {
    var b = ev.button + 1;
    if (b < 1 || b > 3 || !buttons[b]) { return; }
    delete buttons[b];
    flushMove();
    send({ t: "button", button: b, down: false }, true);
    ev.preventDefault();
  });
  canvas.addEventListener("contextmenu", function (ev) { ev.preventDefault(); });
  function wheelStep(delta, mode) {
    if (!delta) { return 0; }
    var steps = mode === 0 ? delta / 100 : delta;
    var n = Math.round(steps);
    if (n === 0) { n = steps > 0 ? 1 : -1; }
    return Math.max(-10, Math.min(10, n));
  }
  canvas.addEventListener("wheel", function (ev) {
    var dx = wheelStep(ev.deltaX, ev.deltaMode), dy = wheelStep(ev.deltaY, ev.deltaMode);
    if (dx || dy) { send({ t: "wheel", dx: dx, dy: dy }, false); }
    ev.preventDefault();
  }, { passive: false });

  // Keyboard. A printable character typed alone goes as text; anything else as
  // a key by its keysym name.
  var NAMED = {
    Enter: "Return", Backspace: "BackSpace", Tab: "Tab", Escape: "Escape", Delete: "Delete",
    Insert: "Insert", Home: "Home", End: "End", PageUp: "Prior", PageDown: "Next",
    ArrowLeft: "Left", ArrowRight: "Right", ArrowUp: "Up", ArrowDown: "Down",
    CapsLock: "Caps_Lock", " ": "space", ContextMenu: "Menu"
  };
  var MODIFIERS = {
    ShiftLeft: "Shift_L", ShiftRight: "Shift_R", ControlLeft: "Control_L", ControlRight: "Control_R",
    AltLeft: "Alt_L", AltRight: "Alt_R", MetaLeft: "Super_L", MetaRight: "Super_R"
  };
  function keyName(ev) {
    if (MODIFIERS[ev.code]) { return MODIFIERS[ev.code]; }
    if (NAMED[ev.key]) { return NAMED[ev.key]; }
    if (/^F([1-9]|1[0-2])$/.test(ev.key)) { return ev.key; }
    if (/^[A-Za-z0-9]$/.test(ev.key)) { return ev.key.toLowerCase(); }
    return "";
  }
  function printable(ev) {
    return !ev.ctrlKey && !ev.altKey && !ev.metaKey && ev.key.length > 0 && Array.from(ev.key).length === 1 &&
      ev.key !== " " && ev.key.codePointAt(0) > 0x20 && ev.key.codePointAt(0) !== 0x7f &&
      !(ev.key.codePointAt(0) >= 0x80 && ev.key.codePointAt(0) < 0xa0);
  }
  var held = {};
  function releaseAll() {
    Object.keys(held).forEach(function (name) { send({ t: "key", key: name, down: false }, true); });
    held = {};
    Object.keys(buttons).forEach(function (b) { send({ t: "button", button: Number(b), down: false }, true); });
    buttons = {};
  }
  document.addEventListener("keydown", function (ev) {
    if (printable(ev)) {
      send({ t: "text", text: ev.key }, true);
      ev.preventDefault();
      return;
    }
    var name = keyName(ev);
    if (!name) { return; }
    if (ev.repeat && MODIFIERS[ev.code]) { ev.preventDefault(); return; }
    held[name] = true;
    send({ t: "key", key: name, down: true }, true);
    ev.preventDefault();
  });
  document.addEventListener("keyup", function (ev) {
    if (printable(ev)) { ev.preventDefault(); return; }
    var name = keyName(ev);
    if (!name || !held[name]) { return; }
    delete held[name];
    send({ t: "key", key: name, down: false }, true);
    ev.preventDefault();
  });
  window.addEventListener("blur", releaseAll);
  window.addEventListener("pagehide", function () { closing = true; if (ws) { ws.close(1000); } });

  // Start: the browser must decode H.264, and the edge must reach a streamer.
  if (typeof VideoDecoder !== "function" || typeof EncodedVideoChunk !== "function") { fallback(); return; }
  VideoDecoder.isConfigSupported({ codec: "avc1.42E01E", avc: { format: "annexb" } }).then(function (r) {
    if (!r || !r.supported) { fallback(); return; }
    // 503 also means the display is not up yet: ask a few times before leaving.
    function probe(attempt) {
      return fetch(HEALTH, { credentials: "same-origin", cache: "no-store" }).then(function (res) {
        if (res.status === 200) { canvas.focus(); connect(); return; }
        if (res.status === 503 && attempt < HEALTH_TRIES) {
          return new Promise(function (resolve) { setTimeout(resolve, 1000); }).then(function () { return probe(attempt + 1); });
        }
        fallback();
      });
    }
    return probe(1);
  }).catch(fallback);
})();
