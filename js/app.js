/* ============================================================
   SINAX · Watch Party
   Sincronización en tiempo real sin backend propio:
   - MQTT sobre WebSocket (broker público EMQX) para sala/chat/presencia
   - YouTube IFrame API para video sincronizado
   - WebRTC (PeerJS) para compartir pantalla / cualquier plataforma
   ============================================================ */

(() => {
  "use strict";

  /* ---------------- Helpers ---------------- */
  const $ = (id) => document.getElementById(id);
  const clamp = (v, a, b) => Math.min(b, Math.max(a, v));

  const fmtTime = (s) => {
    if (!isFinite(s) || s < 0) s = 0;
    const h = Math.floor(s / 3600);
    const m = Math.floor((s % 3600) / 60);
    const sec = Math.floor(s % 60);
    return h > 0
      ? `${h}:${String(m).padStart(2, "0")}:${String(sec).padStart(2, "0")}`
      : `${m}:${String(sec).padStart(2, "0")}`;
  };

  const initials = (name) =>
    (name || "?")
      .trim()
      .split(/\s+/)
      .slice(0, 2)
      .map((w) => w[0])
      .join("")
      .toUpperCase();

  const colorFor = (seed) => {
    let h = 0;
    for (let i = 0; i < seed.length; i++) h = (h * 31 + seed.charCodeAt(i)) % 360;
    return `linear-gradient(140deg, hsl(${h} 72% 58%), hsl(${(h + 48) % 360} 72% 46%))`;
  };

  const randId = (n = 6) => {
    const chars = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789";
    let out = "";
    for (let i = 0; i < n; i++) out += chars[Math.floor(Math.random() * chars.length)];
    return out;
  };

  const makeRoomCode = () => `SNX-${randId(3)}`;

  const sanitize = (s) => String(s).replace(/[^a-zA-Z0-9-]/g, "").toUpperCase();

  /* ---------------- Estado ---------------- */
  const state = {
    name: localStorage.getItem("sinax:name") || "",
    room: null,
    uid: randId(8),
    joinedAt: Date.now(),
    source: "youtube",
    mqtt: null,
    mqttReady: false,
    peer: null,
    peerReady: false,
    sharing: false,
    localStream: null,
    remoteCalls: new Map(),
    participants: new Map(), // uid -> {uid,name,ts,sharing}
    yt: null,
    ytApiReady: false,
    ytVideoId: null,
    pendingSeek: null,
    directUrl: null,
    applyingRemote: false,
    lastTickSent: 0,
    hostUid: null,
  };

  const roomTopic = (kind) => `sinax/v1/${state.room}/${kind}`;

  /* ---------------- UI: toast ---------------- */
  let toastTimer = null;
  function toast(text, ms = 1900) {
    const el = $("toast");
    if (!el) return;
    $("toast-text").textContent = text;
    el.classList.add("show");
    clearTimeout(toastTimer);
    toastTimer = setTimeout(() => el.classList.remove("show"), ms);
  }

  function setNet(status, text) {
    const dot = $("net-dot");
    const label = $("net-text");
    if (!dot || !label) return;
    dot.className = "dot" + (status === "ok" ? " live" : status === "warn" ? " warn" : "");
    label.textContent = text;
  }

  /* ============================================================
     MQTT
     ============================================================ */
  function connectMQTT() {
    if (state.mqtt) return Promise.resolve();
    return new Promise((resolve) => {
      const clientId = `sinax_${state.uid}_${Math.floor(Math.random() * 9999)}`;
      const client = mqtt.connect("wss://broker.emqx.io:8084/mqtt", {
        clientId,
        clean: true,
        connectTimeout: 9000,
        reconnectPeriod: 3000,
        keepalive: 30,
      });

      let settled = false;
      const done = () => {
        if (!settled) {
          settled = true;
          resolve();
        }
      };

      client.on("connect", () => {
        state.mqttReady = true;
        setNet("ok", "Conectado · listo para salas");
        if (state.room) subscribeRoom();
        done();
      });

      client.on("reconnect", () => setNet("warn", "Reconectando…"));
      client.on("error", () => {
        setNet("warn", "Sin conexión al servidor de salas");
        done();
      });
      client.on("close", () => {
        state.mqttReady = false;
        if (state.room) setNet("warn", "Conexión perdida · reconectando");
      });

      client.on("message", onMessage);
      state.mqtt = client;

      setTimeout(done, 10000);
    });
  }

  function subscribeRoom() {
    if (!state.mqtt || !state.room) return;
    ["sync", "chat", "presence"].forEach((k) => {
      state.mqtt.subscribe(roomTopic(k), { qos: 0 }, () => {});
    });
  }

  function publish(kind, payload) {
    if (!state.mqtt || !state.mqttReady || !state.room) return;
    state.mqtt.publish(roomTopic(kind), JSON.stringify(payload), { qos: 0 });
  }

  function onMessage(topic, buf) {
    let msg;
    try {
      msg = JSON.parse(buf.toString());
    } catch {
      return;
    }
    if (!msg || msg.uid === state.uid) return;

    if (topic.endsWith("/presence")) return handlePresence(msg);
    if (topic.endsWith("/chat")) return handleChat(msg);
    if (topic.endsWith("/sync")) return handleSync(msg);
  }

  /* ============================================================
     PRESENCIA
     ============================================================ */
  let presenceTimer = null;

  function startPresence() {
    const beat = () => {
      publish("presence", {
        uid: state.uid,
        name: state.name,
        ts: Date.now(),
        joinedAt: state.joinedAt,
        sharing: state.sharing,
      });
      pruneParticipants();
      renderPeople();
    };
    beat();
    clearInterval(presenceTimer);
    presenceTimer = setInterval(beat, 4000);
  }

  function handlePresence(msg) {
    const prev = state.participants.get(msg.uid);
    const isNew = !prev;
    state.participants.set(msg.uid, {
      uid: msg.uid,
      name: msg.name || "Invitado",
      ts: Date.now(),
      joinedAt: msg.joinedAt || Date.now(),
      sharing: !!msg.sharing,
    });

    if (isNew && state.room) {
      addSystemMessage(`${msg.name || "Alguien"} se unió a la sala`);
      // Si soy el anfitrión, le envío el estado actual para que entre sincronizado
      if (isHost()) setTimeout(broadcastState, 500);
      // Si estoy compartiendo, le envío el stream al recién llegado
      if (state.sharing && state.peerReady) callPeer(msg.uid);
    }
    if (prev && prev.sharing !== !!msg.sharing) {
      addSystemMessage(
        `${msg.name || "Alguien"} ${msg.sharing ? "empezó a compartir pantalla" : "dejó de compartir"}`
      );
      if (!msg.sharing) clearRemoteScreen(msg.uid);
    }

    computeHost();
    renderPeople();
  }

  function pruneParticipants() {
    const now = Date.now();
    let changed = false;
    state.participants.forEach((p, uid) => {
      if (now - p.ts > 14000) {
        state.participants.delete(uid);
        changed = true;
      }
    });
    if (changed) computeHost();
  }

  function computeHost() {
    let best = null;
    state.participants.forEach((p) => {
      if (!best || p.joinedAt < best.joinedAt) best = p;
    });
    const prev = state.hostUid;
    state.hostUid = best ? best.uid : state.uid;
    if (prev && prev !== state.hostUid) renderPeople();
  }

  const isHost = () => state.hostUid === state.uid;

  /* ============================================================
     CHAT
     ============================================================ */
  function chatKey() {
    return `sinax:chat:${state.room}`;
  }

  function loadChat() {
    try {
      const raw = localStorage.getItem(chatKey());
      if (!raw) return;
      JSON.parse(raw).slice(-60).forEach((m) => renderMessage(m, false));
    } catch {}
  }

  function saveChat(m) {
    try {
      const raw = localStorage.getItem(chatKey());
      const list = raw ? JSON.parse(raw) : [];
      list.push(m);
      localStorage.setItem(chatKey(), JSON.stringify(list.slice(-60)));
    } catch {}
  }

  function renderMessage(m, animate = true) {
    const list = $("chat-list");
    if (!list) return;

    if (m.system) {
      const div = document.createElement("div");
      div.className = "msg system";
      div.innerHTML = `<div class="msg-text"></div>`;
      div.querySelector(".msg-text").textContent = m.text;
      list.appendChild(div);
      list.scrollTop = list.scrollHeight;
      return;
    }

    const div = document.createElement("div");
    div.className = "msg" + (m.uid === state.uid ? " mine" : "");
    div.innerHTML = `
      <div class="avatar" style="background:${colorFor(m.uid)}">${initials(m.name)}</div>
      <div class="msg-body">
        <div class="msg-head">
          <span class="msg-name"></span>
          <span class="msg-time"></span>
        </div>
        <div class="msg-text"></div>
      </div>`;
    div.querySelector(".msg-name").textContent = m.name || "Invitado";
    div.querySelector(".msg-time").textContent = new Date(m.ts || Date.now()).toLocaleTimeString(
      [],
      { hour: "2-digit", minute: "2-digit" }
    );
    div.querySelector(".msg-text").textContent = m.text;
    if (!animate) div.style.animation = "none";
    list.appendChild(div);
    list.scrollTop = list.scrollHeight;
  }

  function addSystemMessage(text) {
    renderMessage({ system: true, text });
  }

  function handleChat(msg) {
    const m = { uid: msg.uid, name: msg.name, text: msg.text, ts: msg.ts };
    renderMessage(m);
    saveChat(m);
  }

  function sendChat(text) {
    const clean = text.trim().slice(0, 400);
    if (!clean) return;
    const m = { uid: state.uid, name: state.name, text: clean, ts: Date.now() };
    renderMessage(m);
    saveChat(m);
    publish("chat", m);
  }

  /* ============================================================
     SINCRONIZACIÓN
     ============================================================ */
  function mediaTime() {
    if (state.source === "youtube" && state.yt && state.yt.getCurrentTime) {
      try {
        return state.yt.getCurrentTime() || 0;
      } catch {
        return 0;
      }
    }
    if (state.source === "direct") {
      const v = $("direct-video");
      return v ? v.currentTime || 0 : 0;
    }
    return 0;
  }

  function mediaDuration() {
    if (state.source === "youtube" && state.yt && state.yt.getDuration) {
      try {
        return state.yt.getDuration() || 0;
      } catch {
        return 0;
      }
    }
    if (state.source === "direct") {
      const v = $("direct-video");
      return v && isFinite(v.duration) ? v.duration : 0;
    }
    return 0;
  }

  function sendSync(action, extra = {}) {
    if (state.applyingRemote) return;
    publish("sync", {
      uid: state.uid,
      action,
      time: mediaTime(),
      source: state.source,
      videoId: state.ytVideoId,
      url: state.directUrl,
      ts: Date.now(),
      ...extra,
    });
  }

  function broadcastState() {
    if (!state.room) return;
    const time = mediaTime();
    if (state.source === "youtube" && state.ytVideoId) {
      publish("sync", {
        uid: state.uid,
        action: "load",
        source: "youtube",
        videoId: state.ytVideoId,
        time,
        ts: Date.now(),
      });
    } else if (state.source === "direct" && state.directUrl) {
      publish("sync", {
        uid: state.uid,
        action: "load",
        source: "direct",
        url: state.directUrl,
        time,
        ts: Date.now(),
      });
    }
  }

  function applySeek(time) {
    if (state.source === "youtube" && state.yt && state.yt.seekTo) {
      try {
        state.yt.seekTo(time, true);
      } catch {}
    } else if (state.source === "direct") {
      const v = $("direct-video");
      if (v) v.currentTime = time;
    }
  }

  function applyPlay() {
    if (state.source === "youtube" && state.yt && state.yt.playVideo) {
      try {
        state.yt.playVideo();
      } catch {}
    } else if (state.source === "direct") {
      const v = $("direct-video");
      if (v) v.play().catch(() => toast("Toca reproducir para activar el audio"));
    }
  }

  function applyPause() {
    if (state.source === "youtube" && state.yt && state.yt.pauseVideo) {
      try {
        state.yt.pauseVideo();
      } catch {}
    } else if (state.source === "direct") {
      const v = $("direct-video");
      if (v) v.pause();
    }
  }

  function handleSync(msg) {
    if (msg.action === "load") {
      state.pendingSeek = msg.time || 0;
      if (msg.source === "youtube" && msg.videoId) loadYouTube(msg.videoId, true);
      if (msg.source === "direct" && msg.url) loadDirect(msg.url, true);
      return;
    }

    if (msg.source !== state.source) return;

    state.applyingRemote = true;
    const latency = Math.min(1.5, Math.max(0, (Date.now() - (msg.ts || Date.now())) / 1000));
    const target = (msg.time || 0) + (msg.action === "play" ? latency : 0);

    if (msg.action === "play") {
      if (Math.abs(mediaTime() - target) > 1.2) applySeek(target);
      applyPlay();
      toast("Reproduciendo en sincronía");
    } else if (msg.action === "pause") {
      applyPause();
      applySeek(msg.time || 0);
      toast("Pausado por la sala");
    } else if (msg.action === "seek") {
      applySeek(msg.time || 0);
      toast("Saltaste a " + fmtTime(msg.time || 0));
    } else if (msg.action === "tick") {
      // Solo corrige deriva
      if (Math.abs(mediaTime() - (msg.time || 0)) > 1.2) applySeek(msg.time || 0);
    }

    setTimeout(() => (state.applyingRemote = false), 250);
  }

  /* ============================================================
     YOUTUBE
     ============================================================ */
  function loadYouTubeAPI() {
    if (window.YT && window.YT.Player) {
      state.ytApiReady = true;
      return;
    }
    const tag = document.createElement("script");
    tag.src = "https://www.youtube.com/iframe_api";
    document.head.appendChild(tag);
    window.onYouTubeIframeAPIReady = () => {
      state.ytApiReady = true;
      if (state.pendingVideo) {
        const v = state.pendingVideo;
        state.pendingVideo = null;
        createYTPlayer(v);
      }
    };
  }

  function extractYouTubeId(url) {
    const patterns = [
      /(?:youtube\.com\/watch\?v=)([\w-]{11})/,
      /(?:youtu\.be\/)([\w-]{11})/,
      /(?:youtube\.com\/embed\/)([\w-]{11})/,
      /(?:youtube\.com\/shorts\/)([\w-]{11})/,
      /(?:youtube\.com\/live\/)([\w-]{11})/,
      /^([\w-]{11})$/,
    ];
    for (const p of patterns) {
      const m = String(url).match(p);
      if (m) return m[1];
    }
    return null;
  }

  function createYTPlayer(videoId) {
    $("yt-empty").classList.add("hidden");
    if (state.yt) {
      try {
        state.yt.loadVideoById(videoId);
        state.ytVideoId = videoId;
        if (state.pendingSeek != null) {
          const t = state.pendingSeek;
          state.pendingSeek = null;
          setTimeout(() => applySeek(t), 900);
        }
        return;
      } catch {}
    }
    state.yt = new YT.Player("yt-target", {
      videoId,
      playerVars: {
        autoplay: 1,
        rel: 0,
        modestbranding: 1,
        playsinline: 1,
        origin: location.origin,
      },
      events: {
        onReady: (e) => {
          state.ytVideoId = videoId;
          if (state.pendingSeek != null) {
            const t = state.pendingSeek;
            state.pendingSeek = null;
            try {
              e.target.seekTo(t, true);
            } catch {}
          }
          e.target.playVideo();
        },
        onStateChange: (e) => {
          if (state.applyingRemote) return;
          if (e.data === YT.PlayerState.PLAYING) sendSync("play");
          if (e.data === YT.PlayerState.PAUSED) sendSync("pause");
        },
      },
    });
  }

  function loadYouTube(videoId, remote = false) {
    state.source = "youtube";
    state.ytVideoId = videoId;
    switchSourceUI("youtube");
    if (!state.ytApiReady) {
      state.pendingVideo = videoId;
      loadYouTubeAPI();
      return;
    }
    createYTPlayer(videoId);
    if (!remote) sendSync("load", { videoId, source: "youtube" });
  }

  /* ============================================================
     VIDEO DIRECTO / HLS
     ============================================================ */
  let hlsInstance = null;

  function loadDirect(url, remote = false) {
    state.source = "direct";
    state.directUrl = url;
    switchSourceUI("direct");
    const v = $("direct-video");
    $("direct-empty").classList.add("hidden");

    if (hlsInstance) {
      hlsInstance.destroy();
      hlsInstance = null;
    }

    if (/\.m3u8(\?|$)/i.test(url)) {
      if (v.canPlayType("application/vnd.apple.mpegurl")) {
        v.src = url;
      } else {
        loadHlsJs().then(() => {
          if (window.Hls && window.Hls.isSupported()) {
            hlsInstance = new window.Hls({ lowLatencyMode: true });
            hlsInstance.loadSource(url);
            hlsInstance.attachMedia(v);
          } else {
            v.src = url;
          }
        });
      }
    } else {
      v.src = url;
    }

    v.play().catch(() => {});
    if (state.pendingSeek != null) {
      const t = state.pendingSeek;
      state.pendingSeek = null;
      const apply = () => {
        state.applyingRemote = true;
        try {
          v.currentTime = t;
        } catch {}
        setTimeout(() => (state.applyingRemote = false), 400);
      };
      if (v.readyState >= 1) apply();
      else v.addEventListener("loadedmetadata", apply, { once: true });
    }
    if (!remote) sendSync("load", { url, source: "direct" });
  }

  function loadHlsJs() {
    if (window.Hls) return Promise.resolve();
    return new Promise((resolve) => {
      const s = document.createElement("script");
      s.src = "https://cdn.jsdelivr.net/npm/hls.js@1.5.13/dist/hls.min.js";
      s.onload = resolve;
      s.onerror = resolve;
      document.head.appendChild(s);
    });
  }

  /* ============================================================
     COMPARTIR PANTALLA (WebRTC / PeerJS)
     ============================================================ */
  function initPeer() {
    if (state.peer) return;
    const id = `sinax-${sanitize(state.room)}-${state.uid}`;
    try {
      state.peer = new Peer(id, { debug: 0 });
    } catch (e) {
      console.warn("Peer init error", e);
      return;
    }

    state.peer.on("open", () => {
      state.peerReady = true;
    });

    state.peer.on("error", (err) => {
      console.warn("Peer error", err.type);
      if (err.type === "unavailable-id") {
        // reintenta con sufijo
        state.uid = randId(8);
        state.peer = null;
        initPeer();
      }
    });

    state.peer.on("call", (call) => {
      call.answer();
      state.remoteCalls.set(call.peer, call);
      call.on("stream", (remoteStream) => showRemoteScreen(remoteStream));
      call.on("close", () => clearRemoteScreen());
      call.on("error", () => clearRemoteScreen());
    });
  }

  function callPeer(uid) {
    if (!state.peer || !state.peerReady || !state.localStream) return;
    const targetId = `sinax-${sanitize(state.room)}-${uid}`;
    if (state.remoteCalls.has(targetId)) return;
    try {
      const call = state.peer.call(targetId, state.localStream);
      if (!call) return;
      state.remoteCalls.set(targetId, call);
      call.on("close", () => state.remoteCalls.delete(targetId));
      call.on("error", () => state.remoteCalls.delete(targetId));
    } catch (e) {
      console.warn("call error", e);
    }
  }

  function showRemoteScreen(stream) {
    const v = $("screen-video");
    v.srcObject = stream;
    v.muted = false;
    v.classList.remove("hidden");
    $("screen-empty").classList.add("hidden");
    v.play().catch(() => {
      v.muted = true;
      v.play().catch(() => {});
      toast("Toca el video para activar el audio");
    });
  }

  function clearRemoteScreen(uid) {
    if (state.sharing) return;
    const v = $("screen-video");
    if (v) v.srcObject = null;
  }

  async function startScreenShare() {
    try {
      const stream = await navigator.mediaDevices.getDisplayMedia({
        video: { frameRate: 30 },
        audio: true,
      });

      state.localStream = stream;
      state.sharing = true;
      state.source = "screen";
      switchSourceUI("screen");

      const v = $("screen-video");
      v.srcObject = stream;
      v.muted = true;
      v.classList.remove("hidden");
      $("screen-empty").classList.add("hidden");

      stream.getVideoTracks()[0].addEventListener("ended", stopScreenShare);

      initPeer();
      publish("presence", {
        uid: state.uid,
        name: state.name,
        ts: Date.now(),
        joinedAt: state.joinedAt,
        sharing: true,
      });
      addSystemMessage("Estás compartiendo tu pantalla");

      const tryCallAll = () => {
        if (!state.peerReady) return setTimeout(tryCallAll, 400);
        state.participants.forEach((p) => callPeer(p.uid));
      };
      tryCallAll();
      toast("Transmisión iniciada");
    } catch (err) {
      console.warn(err);
      toast("No se pudo iniciar la transmisión");
    }
  }

  function stopScreenShare() {
    state.sharing = false;
    if (state.localStream) {
      state.localStream.getTracks().forEach((t) => t.stop());
      state.localStream = null;
    }
    state.remoteCalls.forEach((c) => {
      try {
        c.close();
      } catch {}
    });
    state.remoteCalls.clear();

    const v = $("screen-video");
    v.srcObject = null;
    v.classList.add("hidden");
    $("screen-empty").classList.remove("hidden");
    addSystemMessage("Dejaste de compartir pantalla");
    publish("presence", {
      uid: state.uid,
      name: state.name,
      ts: Date.now(),
      joinedAt: state.joinedAt,
      sharing: false,
    });
  }

  /* ============================================================
     UI: fuente y controles
     ============================================================ */
  function switchSourceUI(source) {
    state.source = source;
    document.querySelectorAll(".chip").forEach((c) => {
      c.classList.toggle("active", c.dataset.source === source);
    });
    ["youtube", "direct", "screen"].forEach((s) => {
      $("view-" + s).classList.toggle("hidden", s !== source);
    });
    $("url-bar").classList.toggle("hidden", source === "screen");
    $("url-input").placeholder =
      source === "youtube"
        ? "Pega un link de YouTube"
        : "Pega un .mp4, .webm o .m3u8";
  }

  function togglePlay() {
    if (state.source === "screen") return toast("La pantalla se controla desde el origen");
    const playing =
      state.source === "youtube"
        ? state.yt && state.yt.getPlayerState && state.yt.getPlayerState() === 1
        : !$("direct-video").paused;
    if (playing) {
      applyPause();
      sendSync("pause");
    } else {
      applyPlay();
      sendSync("play");
    }
  }

  let seeking = false;

  function updateProgress() {
    const dur = mediaDuration();
    const cur = mediaTime();
    const pct = dur > 0 ? clamp((cur / dur) * 100, 0, 100) : 0;
    $("seek-fill").style.width = pct + "%";
    $("seek-knob").style.left = pct + "%";
    $("time-cur").textContent = fmtTime(cur);
    $("time-dur").textContent = fmtTime(dur);

    const playing =
      state.source === "youtube"
        ? state.yt && state.yt.getPlayerState && state.yt.getPlayerState() === 1
        : state.source === "direct" && !$("direct-video").paused;
    $("play-icon").innerHTML = playing
      ? '<path d="M6 4h4v16H6zM14 4h4v16h-4z"/>'
      : '<path d="M8 5v14l11-7z"/>';

    // Tick del host para corregir deriva
    if (playing && isHost() && Date.now() - state.lastTickSent > 4000) {
      state.lastTickSent = Date.now();
      sendSync("tick");
    }
    requestAnimationFrame(updateProgress);
  }

  /* ============================================================
     PARTICIPANTES UI
     ============================================================ */
  function renderPeople() {
    const list = $("people-list");
    if (!list) return;

    const people = [
      {
        uid: state.uid,
        name: state.name,
        sharing: state.sharing,
        joinedAt: state.joinedAt,
        me: true,
      },
      ...Array.from(state.participants.values()).filter((p) => p.uid !== state.uid),
    ].sort((a, b) => a.joinedAt - b.joinedAt);

    list.innerHTML = "";
    people.forEach((p) => {
      const div = document.createElement("div");
      div.className = "person";
      const host = p.uid === state.hostUid;
      div.innerHTML = `
        <div class="avatar" style="background:${colorFor(p.uid)}">${initials(p.name)}</div>
        <div class="person-info">
          <div class="person-name"></div>
          <div class="person-role"></div>
        </div>
        ${host ? '<span class="badge">Anfitrión</span>' : ""}
        ${p.sharing ? '<span class="badge green">En vivo</span>' : ""}`;
      div.querySelector(".person-name").textContent = p.name + (p.me ? " (tú)" : "");
      div.querySelector(".person-role").textContent = p.sharing
        ? "Compartiendo pantalla"
        : host
        ? "Controla la sala"
        : "Viendo";
      list.appendChild(div);
    });

    $("people-count").textContent = people.length;

    const stack = $("avatar-stack");
    stack.innerHTML = "";
    people.slice(0, 4).forEach((p) => {
      const a = document.createElement("div");
      a.className = "avatar";
      a.style.background = colorFor(p.uid);
      a.textContent = initials(p.name);
      a.title = p.name;
      stack.appendChild(a);
    });
    if (people.length > 4) {
      const more = document.createElement("div");
      more.className = "avatar more";
      more.textContent = "+" + (people.length - 4);
      stack.appendChild(more);
    }
  }

  /* ============================================================
     ENTRAR / SALIR
     ============================================================ */
  async function enterRoom(code) {
    state.room = sanitize(code);
    state.joinedAt = Date.now();
    state.participants.clear();

    $("lobby").classList.add("hidden");
    $("room").classList.remove("hidden");
    $("room-code-text").textContent = state.room;

    const url = new URL(location.href);
    url.searchParams.set("room", state.room);
    history.replaceState({}, "", url);

    $("chat-list").innerHTML = "";
    loadChat();
    addSystemMessage(`Sala ${state.room} · comparte el enlace para invitar`);

    computeHost();
    renderPeople();
    initPeer();
    startPresence();

    if (!state.mqtt || !state.mqttReady) {
      await connectMQTT();
    }
    subscribeRoom();

    // Re-anuncia al entrar
    publish("presence", {
      uid: state.uid,
      name: state.name,
      ts: Date.now(),
      joinedAt: state.joinedAt,
      sharing: state.sharing,
    });

    loadYouTubeAPI();
    switchSourceUI("youtube");
    requestAnimationFrame(updateProgress);
    toast("¡Estás en la sala!");
  }

  function leaveRoom() {
    clearInterval(presenceTimer);
    if (state.sharing) stopScreenShare();
    if (state.mqtt && state.room) {
      ["sync", "chat", "presence"].forEach((k) => state.mqtt.unsubscribe(roomTopic(k)));
    }
    if (state.peer) {
      try {
        state.peer.destroy();
      } catch {}
      state.peer = null;
      state.peerReady = false;
    }
    state.participants.clear();
    state.room = null;

    const url = new URL(location.href);
    url.searchParams.delete("room");
    history.replaceState({}, "", url);

    $("room").classList.add("hidden");
    $("lobby").classList.remove("hidden");
    setNet(state.mqttReady ? "ok" : "warn", state.mqttReady ? "Conectado · listo para salas" : "Sin conexión");
  }

  /* ============================================================
     EVENTOS
     ============================================================ */
  function bind() {
    $("name-input").value = state.name;

    $("create-btn").addEventListener("click", async () => {
      const name = $("name-input").value.trim();
      if (!name) return toast("Escribe tu nombre");
      state.name = name;
      localStorage.setItem("sinax:name", name);
      await connectMQTT();
      enterRoom(makeRoomCode());
    });

    $("join-btn").addEventListener("click", async () => {
      const name = $("name-input").value.trim();
      const code = $("code-input").value.trim();
      if (!name) return toast("Escribe tu nombre");
      if (!code) return toast("Escribe el código de la sala");
      state.name = name;
      localStorage.setItem("sinax:name", name);
      await connectMQTT();
      enterRoom(code);
    });

    $("code-input").addEventListener("keydown", (e) => {
      if (e.key === "Enter") $("join-btn").click();
    });

    document.querySelectorAll(".chip").forEach((chip) => {
      chip.addEventListener("click", () => {
        const s = chip.dataset.source;
        if (s === "screen") {
          switchSourceUI("screen");
          if (!state.sharing) $("screen-empty").classList.remove("hidden");
        } else {
          switchSourceUI(s);
        }
      });
    });

    $("load-btn").addEventListener("click", () => {
      const raw = $("url-input").value.trim();
      if (!raw) return toast("Pega un link primero");

      const ytId = extractYouTubeId(raw);
      if (ytId && !/\.(mp4|webm|m3u8)(\?|$)/i.test(raw)) {
        loadYouTube(ytId);
        toast("Video cargado para todos");
      } else if (/^https?:\/\//i.test(raw)) {
        loadDirect(raw);
        toast("Link cargado para todos");
      } else {
        toast("Link no válido");
      }
    });

    $("url-input").addEventListener("keydown", (e) => {
      if (e.key === "Enter") $("load-btn").click();
    });

    $("play-btn").addEventListener("click", togglePlay);

    $("seek").addEventListener("pointerdown", (e) => {
      seeking = true;
      handleSeekPointer(e);
    });
    window.addEventListener("pointermove", (e) => {
      if (seeking) handleSeekPointer(e);
    });
    window.addEventListener("pointerup", () => {
      if (!seeking) return;
      seeking = false;
      sendSync("seek");
    });

    function handleSeekPointer(e) {
      const rect = $("seek").getBoundingClientRect();
      const pct = clamp((e.clientX - rect.left) / rect.width, 0, 1);
      const dur = mediaDuration();
      if (dur > 0) {
        applySeek(pct * dur);
        $("seek-fill").style.width = pct * 100 + "%";
        $("seek-knob").style.left = pct * 100 + "%";
        $("time-cur").textContent = fmtTime(pct * dur);
      }
    }

    $("chat-form").addEventListener("submit", (e) => {
      e.preventDefault();
      sendChat($("chat-input").value);
      $("chat-input").value = "";
    });

    document.querySelectorAll(".side-tab").forEach((tab) => {
      tab.addEventListener("click", () => {
        document.querySelectorAll(".side-tab").forEach((t) => t.classList.remove("active"));
        tab.classList.add("active");
        $("panel-chat").classList.toggle("hidden", tab.dataset.panel !== "chat");
        $("panel-people").classList.toggle("hidden", tab.dataset.panel !== "people");
      });
    });

    $("side-toggle").addEventListener("click", () => toggleSide());
    $("side-close").addEventListener("click", () => toggleSide(false));
    $("side-backdrop").addEventListener("click", () => toggleSide(false));

    $("start-share-btn").addEventListener("click", startScreenShare);

    $("share-btn").addEventListener("click", openShareModal);
    $("code-btn").addEventListener("click", openShareModal);
    $("close-modal-btn").addEventListener("click", () =>
      $("share-modal").classList.add("hidden")
    );
    $("copy-link-btn").addEventListener("click", async () => {
      const input = $("share-url");
      try {
        await navigator.clipboard.writeText(input.value);
        toast("Enlace copiado");
      } catch {
        input.select();
        document.execCommand("copy");
        toast("Enlace copiado");
      }
    });

    $("leave-btn").addEventListener("click", leaveRoom);

    // Eventos del video directo
    const v = $("direct-video");
    v.addEventListener("play", () => {
      if (!state.applyingRemote) sendSync("play");
    });
    v.addEventListener("pause", () => {
      if (!state.applyingRemote) sendSync("pause");
    });
    v.addEventListener("seeked", () => {
      if (!state.applyingRemote) sendSync("seek");
    });

    window.addEventListener("beforeunload", () => {
      if (state.mqtt && state.room) {
        state.mqtt.publish(
          roomTopic("presence"),
          JSON.stringify({ uid: state.uid, name: state.name, ts: 0, joinedAt: 0 })
        );
      }
    });
  }

  function toggleSide(force) {
    const side = $("side");
    const backdrop = $("side-backdrop");
    const open = typeof force === "boolean" ? force : !side.classList.contains("open");
    side.classList.toggle("open", open);
    backdrop.classList.toggle("show", open);
  }

  function openShareModal() {    const url = new URL(location.href);
    url.searchParams.set("room", state.room);
    $("share-url").value = url.toString();
    $("share-modal").classList.remove("hidden");
  }

  /* ============================================================
     ARRANQUE
     ============================================================ */
  async function init() {
    bind();
    setNet("warn", "Conectando…");
    await connectMQTT();

    const params = new URLSearchParams(location.search);
    const room = params.get("room");
    if (room && state.name) {
      enterRoom(room);
    } else if (room) {
      $("code-input").value = sanitize(room);
      $("name-input").focus();
      toast("Escribe tu nombre para entrar");
    }
  }

  document.addEventListener("DOMContentLoaded", init);
})();
