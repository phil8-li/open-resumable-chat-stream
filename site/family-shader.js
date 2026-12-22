// Original MIT WebGL1 shader host — zero dependencies, zero third-party shader code.
// Copyright (c) 2026 Haoyang (Phil) Li. MIT License.
//
// Features:
// - Deferred creation for below-the-fold hosts via IntersectionObserver
// - Automatic pause when offscreen, document.hidden, or a modal dialog is open
// - DPR capped at <= 1.5 for crisp visuals without GPU waste
// - prefers-reduced-motion renders exactly one settled still frame and stops
// - Clean CSS fallback when WebGL is unavailable or shader compilation fails
// - Responsive pitch uniform scaled by viewport width
// - Explicit WEBGL_lose_context cleanup on destroy()

const VERT_SRC = `
attribute vec2 a_pos;
varying vec2 v_uv;
void main() {
  v_uv = a_pos * 0.5 + 0.5;
  gl_Position = vec4(a_pos, 0.0, 1.0);
}
`;

export function hexToRgb(hex) {
  const clean = String(hex || "#000000").trim().replace(/^#/, "");
  const full = clean.length === 3
    ? clean.split("").map((c) => c + c).join("")
    : clean.padEnd(6, "0").slice(0, 6);
  const n = parseInt(full, 16);
  if (!Number.isFinite(n)) return [0, 0, 0];
  return [((n >> 16) & 255) / 255, ((n >> 8) & 255) / 255, (n & 255) / 255];
}

function compileShader(gl, type, src) {
  const sh = gl.createShader(type);
  if (!sh) return null;
  gl.shaderSource(sh, src);
  gl.compileShader(sh);
  if (!gl.getShaderParameter(sh, gl.COMPILE_STATUS)) {
    gl.deleteShader(sh);
    return null;
  }
  return sh;
}

function hasOpenModal() {
  return Boolean(document.querySelector('dialog[open], [aria-modal="true"]:not([hidden]):not([inert])'));
}

export function mountShader({
  host,
  fragment,
  colorA = "#4a5df9",
  colorB = "#798cff",
  bg = "#000000",
  intensity = 0.28,
  isDark = true,
  mode = 0,
  angle = 0.42,
  defer = false,
  stillTime = 6.4,
  mobileStatic = true,
  pointerTarget = null,
}) {
  if (!host) {
    return {
      ready: Promise.resolve(false),
      setPalette() {},
      setParams() {},
      destroy() {},
    };
  }

  const reducedMq = window.matchMedia("(prefers-reduced-motion: reduce)");
  const coarseNarrowMq = window.matchMedia("(pointer: coarse) and (max-width: 768px)");

  const state = {
    colorA: hexToRgb(colorA),
    colorB: hexToRgb(colorB),
    bg: hexToRgb(bg),
    intensity,
    isDark: isDark ? 1 : 0,
    mode,
    angle,
    px: 0.52,
    py: 0.46,
    tx: 0.52,
    ty: 0.46,
    time: stillTime,
    lastNow: 0,
    visible: false,
    mounted: false,
    destroyed: false,
    failed: false,
    rafId: 0,
  };

  let canvas = null;
  let gl = null;
  let prog = null;
  let buf = null;
  let locs = null;
  let ro = null;
  let io = null;
  let resolveReady = () => {};
  const ready = new Promise((r) => {
    resolveReady = r;
  });

  const isStatic = () => reducedMq.matches || (mobileStatic && coarseNarrowMq.matches);

  function resize() {
    if (!canvas || !gl || state.destroyed) return;
    const rect = host.getBoundingClientRect();
    const dpr = Math.min(window.devicePixelRatio || 1, 1.5);
    const w = Math.max(1, Math.round(rect.width * dpr));
    const h = Math.max(1, Math.round(rect.height * dpr));
    if (canvas.width !== w || canvas.height !== h) {
      canvas.width = w;
      canvas.height = h;
      gl.viewport(0, 0, w, h);
    }
  }

  function drawFrame() {
    if (!gl || !prog || !locs || state.destroyed) return;
    const vw = Math.max(320, window.innerWidth || 1280);
    // Keep visual rib/pattern pitch balanced from 13-inch laptops to 27-inch monitors.
    const pitch = Math.max(4.5, Math.min(18.0, vw / 118.0));

    gl.useProgram(prog);
    gl.uniform2f(locs.res, canvas.width, canvas.height);
    gl.uniform1f(locs.time, state.time);
    gl.uniform2f(locs.ptr, state.px, state.py);
    gl.uniform3fv(locs.colA, state.colorA);
    gl.uniform3fv(locs.colB, state.colorB);
    gl.uniform3fv(locs.bg, state.bg);
    gl.uniform1f(locs.intensity, state.intensity);
    gl.uniform1f(locs.isDark, state.isDark);
    gl.uniform1f(locs.mode, state.mode);
    gl.uniform1f(locs.angle, state.angle);
    gl.uniform1f(locs.pitch, pitch);
    gl.drawArrays(gl.TRIANGLES, 0, 6);
  }

  function stopLoop() {
    if (state.rafId) {
      cancelAnimationFrame(state.rafId);
      state.rafId = 0;
    }
    state.lastNow = 0;
  }

  function tick(now) {
    state.rafId = 0;
    if (state.destroyed || !state.mounted || !state.visible || document.hidden || isStatic() || hasOpenModal()) {
      state.lastNow = 0;
      return;
    }
    const dt = state.lastNow ? Math.min(0.05, (now - state.lastNow) / 1000) : 0.016;
    state.lastNow = now;
    state.time += dt;
    const ease = 1 - Math.exp(-dt / 0.24);
    state.px += (state.tx - state.px) * ease;
    state.py += (state.ty - state.py) * ease;
    drawFrame();
    state.rafId = requestAnimationFrame(tick);
  }

  function syncRun() {
    if (state.destroyed || !state.mounted) return;
    if (!state.visible || document.hidden) {
      stopLoop();
      return;
    }
    resize();
    if (isStatic()) {
      stopLoop();
      state.time = stillTime;
      state.px = 0.52;
      state.py = 0.46;
      drawFrame();
      return;
    }
    if (!state.rafId && !hasOpenModal()) {
      state.lastNow = 0;
      drawFrame();
      state.rafId = requestAnimationFrame(tick);
    }
  }

  function initGl() {
    if (state.mounted || state.failed || state.destroyed) return;
    canvas = host.querySelector("canvas") || document.createElement("canvas");
    canvas.setAttribute("aria-hidden", "true");
    if (!canvas.parentNode) host.appendChild(canvas);

    try {
      gl = canvas.getContext("webgl", {
        alpha: false,
        antialias: false,
        depth: false,
        stencil: false,
        powerPreference: "low-power",
        preserveDrawingBuffer: false,
      });
    } catch {
      gl = null;
    }
    if (!gl) {
      state.failed = true;
      canvas.hidden = true;
      host.classList.add("is-fallback");
      resolveReady(false);
      return;
    }

    const vs = compileShader(gl, gl.VERTEX_SHADER, VERT_SRC);
    const fs = compileShader(gl, gl.FRAGMENT_SHADER, fragment);
    if (!vs || !fs) {
      if (vs) gl.deleteShader(vs);
      if (fs) gl.deleteShader(fs);
      state.failed = true;
      canvas.hidden = true;
      host.classList.add("is-fallback");
      resolveReady(false);
      return;
    }

    prog = gl.createProgram();
    gl.attachShader(prog, vs);
    gl.attachShader(prog, fs);
    gl.linkProgram(prog);
    gl.deleteShader(vs);
    gl.deleteShader(fs);

    if (!gl.getProgramParameter(prog, gl.LINK_STATUS)) {
      gl.deleteProgram(prog);
      prog = null;
      state.failed = true;
      canvas.hidden = true;
      host.classList.add("is-fallback");
      resolveReady(false);
      return;
    }

    buf = gl.createBuffer();
    gl.bindBuffer(gl.ARRAY_BUFFER, buf);
    gl.bufferData(
      gl.ARRAY_BUFFER,
      new Float32Array([-1, -1, 1, -1, -1, 1, -1, 1, 1, -1, 1, 1]),
      gl.STATIC_DRAW,
    );
    const posLoc = gl.getAttribLocation(prog, "a_pos");
    gl.enableVertexAttribArray(posLoc);
    gl.vertexAttribPointer(posLoc, 2, gl.FLOAT, false, 0, 0);

    locs = {
      res: gl.getUniformLocation(prog, "u_resolution"),
      time: gl.getUniformLocation(prog, "u_time"),
      ptr: gl.getUniformLocation(prog, "u_pointer"),
      colA: gl.getUniformLocation(prog, "u_colorA"),
      colB: gl.getUniformLocation(prog, "u_colorB"),
      bg: gl.getUniformLocation(prog, "u_bg"),
      intensity: gl.getUniformLocation(prog, "u_intensity"),
      isDark: gl.getUniformLocation(prog, "u_isDark"),
      mode: gl.getUniformLocation(prog, "u_mode"),
      angle: gl.getUniformLocation(prog, "u_angle"),
      pitch: gl.getUniformLocation(prog, "u_pitch"),
    };

    state.mounted = true;
    resize();
    drawFrame();
    host.classList.add("is-on");

    ro = new ResizeObserver(() => {
      resize();
      drawFrame();
    });
    ro.observe(host);

    resolveReady(true);
    syncRun();
  }

  const target = pointerTarget || host.parentElement || host;
  const onPointerMove = (e) => {
    if (isStatic() || !state.visible) return;
    const rect = host.getBoundingClientRect();
    if (rect.width <= 0 || rect.height <= 0) return;
    state.tx = Math.max(0, Math.min(1, (e.clientX - rect.left) / rect.width));
    state.ty = Math.max(0, Math.min(1, 1 - (e.clientY - rect.top) / rect.height));
  };
  const onPointerLeave = () => {
    state.tx = 0.52;
    state.ty = 0.46;
  };
  const onVisChange = () => syncRun();
  const onMqChange = () => syncRun();

  target.addEventListener("pointermove", onPointerMove, { passive: true });
  target.addEventListener("pointerleave", onPointerLeave, { passive: true });
  document.addEventListener("visibilitychange", onVisChange);
  reducedMq.addEventListener("change", onMqChange);
  coarseNarrowMq.addEventListener("change", onMqChange);

  io = new IntersectionObserver(
    (entries) => {
      const entry = entries[entries.length - 1];
      if (!entry) return;
      state.visible = entry.isIntersecting;
      if (state.visible && !state.mounted && !state.failed) initGl();
      syncRun();
    },
    { rootMargin: defer ? "260px 0px" : "80px 0px", threshold: 0.01 },
  );
  io.observe(host);

  if (!defer) {
    state.visible = true;
    initGl();
  } else {
    // Allow deferred shader readiness to resolve promptly after idle warm-up or intersection.
    const idle = window.requestIdleCallback || ((fn) => setTimeout(fn, 1800));
    idle(() => {
      if (!state.mounted && !state.failed && !state.destroyed) resolveReady(false);
    });
  }

  return {
    ready,
    setPalette(next = {}) {
      if (next.colorA) state.colorA = hexToRgb(next.colorA);
      if (next.colorB) state.colorB = hexToRgb(next.colorB);
      if (next.bg) state.bg = hexToRgb(next.bg);
      if (typeof next.isDark === "boolean") state.isDark = next.isDark ? 1 : 0;
      if (typeof next.intensity === "number") state.intensity = next.intensity;
      if (state.mounted) drawFrame();
    },
    setParams(next = {}) {
      if (typeof next.mode === "number") state.mode = next.mode;
      if (typeof next.angle === "number") state.angle = next.angle;
      if (typeof next.intensity === "number") state.intensity = next.intensity;
      if (typeof next.time === "number") state.time = next.time;
      if (state.mounted) drawFrame();
    },
    destroy() {
      if (state.destroyed) return;
      state.destroyed = true;
      stopLoop();
      io?.disconnect();
      ro?.disconnect();
      target.removeEventListener("pointermove", onPointerMove);
      target.removeEventListener("pointerleave", onPointerLeave);
      document.removeEventListener("visibilitychange", onVisChange);
      reducedMq.removeEventListener("change", onMqChange);
      coarseNarrowMq.removeEventListener("change", onMqChange);
      if (gl) {
        if (buf) gl.deleteBuffer(buf);
        if (prog) gl.deleteProgram(prog);
        gl.getExtension("WEBGL_lose_context")?.loseContext();
      }
      gl = null;
      prog = null;
      buf = null;
      locs = null;
    },
  };
}
