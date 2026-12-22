// Original MIT GLSL ES 1.00 fragment shaders for Open Resumable Chat Stream.
// Copyright (c) 2026 Haoyang (Phil) Li. MIT License.
//
// Two companion shaders on flowing NDJSON packet-frame cadence bars and
// a cursor-lock telemetry pulse grid:
// 1. HERO_CADENCE_FRAG — steady horizontal packet cadence bars and subtle
//    cursor-lock grid ticks flowing behind the headerless hero.
// 2. FOOTER_SPOTLIGHT_FRAG — pointer-lit packet-timeline spotlight behind the
//    closing stage, adapting cleanly to Dark/Light polarity (u_isDark) and
//    fault mode (u_mode: 0 = clean, 1 = crash-replay, 2 = duplicates).

export const HERO_CADENCE_FRAG = `
precision highp float;

varying vec2 v_uv;

uniform vec2 u_resolution;
uniform float u_time;
uniform vec2 u_pointer;
uniform vec3 u_colorA;
uniform vec3 u_colorB;
uniform vec3 u_bg;
uniform float u_intensity;
uniform float u_isDark;
uniform float u_mode;
uniform float u_angle;
uniform float u_pitch;

float hash21(vec2 p) {
  p = fract(p * vec2(127.1, 311.7));
  p += dot(p, p + 34.57);
  return fract(p.x * p.y);
}

void main() {
  vec2 res = max(u_resolution, vec2(1.0));
  vec2 uv = gl_FragCoord.xy / res;
  float aspect = res.x / res.y;
  vec2 centered = (uv - 0.5) * vec2(aspect, 1.0);

  // Subtle architectural cant matching telemetry oscilloscope scan lines.
  float ca = cos(u_angle);
  float sa = sin(u_angle);
  vec2 scan = vec2(centered.x * ca - centered.y * sa, centered.x * sa + centered.y * ca);

  // Horizontal NDJSON line lanes (row index + per-row frame velocity).
  float laneDensity = max(7.0, u_pitch * 1.15);
  float laneCoord = scan.y * laneDensity;
  float laneId = floor(laneCoord);
  float laneFrac = fract(laneCoord);

  float rowSeed = hash21(vec2(laneId, 13.7));
  float speed = 0.22 + rowSeed * 0.28;
  float flowX = scan.x * (2.6 + rowSeed * 1.8) - u_time * speed + rowSeed * 6.28;
  float pktId = floor(flowX);
  float pktFrac = fract(flowX);
  float pktActive = step(0.36, hash21(vec2(pktId, laneId * 3.1 + 5.0)));

  // Crisp rounded packet-frame bar profile inside each NDJSON line lane.
  float barY = smoothstep(0.24, 0.42, laneFrac) * (1.0 - smoothstep(0.58, 0.76, laneFrac));
  float barX = smoothstep(0.06, 0.14, pktFrac) * (1.0 - smoothstep(0.74, 0.88, pktFrac));
  float packetBar = barX * barY * pktActive;

  // Leading ACK tick at the front edge of active packet frames.
  float ackHead = exp(-pow((pktFrac - 0.76) * 16.0, 2.0)) * barY * pktActive;

  // Fine cursor-lock telemetry pulse grid (vertical byte boundaries + horizontal baseline).
  float gridX = abs(fract(scan.x * laneDensity * 0.5) - 0.5);
  float gridY = abs(laneFrac - 0.5);
  float vRule = (1.0 - smoothstep(0.0, 0.022, gridX)) * 0.14;
  float hRule = (1.0 - smoothstep(0.0, 0.028, gridY)) * 0.10;
  float gridNode = (1.0 - smoothstep(0.0, 0.05, length(vec2(gridX, gridY)))) * 0.28;

  // Traveling cursor-lock pulse wave sweeping gently across the frame lanes.
  float pulsePos = fract(u_time * 0.07) * 2.4 - 1.2;
  float lockSweep = exp(-pow((scan.x - pulsePos) * 3.0, 2.0));

  // Calm overhead focal dome slightly above headline lockup.
  vec2 domeFocus = vec2(0.5 + (u_pointer.x - 0.5) * 0.08, 0.66);
  vec2 dDome = (uv - domeFocus) * vec2(aspect * 0.72, 1.12);
  float dome = exp(-dot(dDome, dDome) * 1.35);

  float horiz = 1.0 - smoothstep(0.30, 0.96, abs(uv.x - 0.5) * 1.85);
  float field = (packetBar * 0.62 + ackHead * 0.56 + (vRule + hRule + gridNode) * (0.45 + lockSweep * 0.85))
    * dome * mix(0.42, 1.0, horiz);

  vec3 tint = mix(u_colorA, u_colorB, clamp(ackHead * 0.68 + lockSweep * 0.42, 0.0, 1.0));
  float amt = clamp(field * u_intensity, 0.0, 0.85);
  vec3 col = u_isDark > 0.5
    ? u_bg + tint * amt
    : mix(u_bg, tint, amt * 0.55);

  // Subtle dither to eliminate 8-bit banding on deep slate grounds.
  float grain = (hash21(gl_FragCoord.xy + fract(u_time) * 19.0) - 0.5) * 0.015;
  col = clamp(col + grain, 0.0, 1.0);

  gl_FragColor = vec4(col, 1.0);
}
`;

export const FOOTER_SPOTLIGHT_FRAG = `
precision highp float;

varying vec2 v_uv;

uniform vec2 u_resolution;
uniform float u_time;
uniform vec2 u_pointer;
uniform vec3 u_colorA;
uniform vec3 u_colorB;
uniform vec3 u_bg;
uniform float u_intensity;
uniform float u_isDark;
uniform float u_mode;
uniform float u_angle;
uniform float u_pitch;

float hash21(vec2 p) {
  p = fract(p * vec2(213.7, 419.3));
  p += dot(p, p + 29.41);
  return fract(p.x * p.y);
}

void main() {
  vec2 res = max(u_resolution, vec2(1.0));
  vec2 uv = gl_FragCoord.xy / res;
  float aspect = res.x / res.y;
  vec2 centered = (uv - 0.5) * vec2(aspect, 1.0);

  // Mode blends: 0 = Clean stream, 1 = Crash & Replay reconnect, 2 = Duplicate suppression.
  float isReplay = 1.0 - smoothstep(0.15, 0.85, abs(u_mode - 1.0));
  float isDupes = 1.0 - smoothstep(0.15, 0.85, abs(u_mode - 2.0));
  float isClean = clamp(1.0 - isReplay - isDupes, 0.0, 1.0);

  float tilt = u_angle + isReplay * 0.06 - isDupes * 0.04;
  float ca = cos(tilt);
  float sa = sin(tilt);
  vec2 scan = vec2(centered.x * ca - centered.y * sa, centered.x * sa + centered.y * ca);

  float laneDensity = max(7.0, u_pitch * 1.18);
  float laneCoord = scan.y * laneDensity;
  float laneId = floor(laneCoord);
  float laneFrac = fract(laneCoord);

  float rowSeed = hash21(vec2(laneId, 27.3));
  float drift = 0.24 + rowSeed * 0.24;
  // Replay mode introduces a rhythmic reconnect pulse; Dupes adds twin-echo cadence.
  float flowX = scan.x * (2.8 + rowSeed * 1.5) - u_time * drift + rowSeed * 5.1;
  float pktId = floor(flowX);
  float pktFrac = fract(flowX);
  float pktPresent = step(0.32, hash21(vec2(pktId, laneId * 2.7 + 9.0)));

  float barY = smoothstep(0.22, 0.40, laneFrac) * (1.0 - smoothstep(0.60, 0.78, laneFrac));
  float barX = smoothstep(0.05, 0.14, pktFrac) * (1.0 - smoothstep(0.76, 0.90, pktFrac));
  float mainBar = barX * barY * pktPresent;

  // Echo bar for duplicate-suppression cadence (u_mode == 2).
  float echoFrac = fract(flowX + 0.16);
  float echoBar = smoothstep(0.08, 0.16, echoFrac) * (1.0 - smoothstep(0.50, 0.62, echoFrac)) * barY * pktPresent * isDupes * 0.55;

  // Reconnect cursor-lock vertical gate (u_mode == 1).
  float gateX = sin(u_time * 0.45) * 0.26;
  float reconnectGate = exp(-pow((scan.x - gateX) * 9.5, 2.0)) * (0.14 + 0.52 * isReplay);

  // Crisp telemetry pulse grid.
  float gx = abs(fract(scan.x * laneDensity * 0.55) - 0.5);
  float gy = abs(laneFrac - 0.5);
  float gridLines = (1.0 - smoothstep(0.0, 0.022, gx)) * 0.18 + (1.0 - smoothstep(0.0, 0.024, gy)) * 0.12;
  float gridCross = (1.0 - smoothstep(0.0, 0.048, length(vec2(gx, gy)))) * (0.28 + 0.22 * isClean);

  // Pointer-following spotlight clamped cleanly above bottom link row.
  vec2 spotTarget = vec2(
    clamp(u_pointer.x, 0.22, 0.78),
    clamp(u_pointer.y, 0.46, 0.78)
  );
  vec2 dSpot = (uv - spotTarget) * vec2(aspect * 0.86, 1.05);
  float spot = exp(-dot(dSpot, dSpot) * 2.1);

  vec2 dCenter = (uv - vec2(0.5, 0.56)) * vec2(aspect * 0.70, 1.0);
  float ambient = exp(-dot(dCenter, dCenter) * 1.45) * 0.45;

  // Keep lower band calm behind footer links and CTAs.
  float bandGuard = mix(0.24, 1.0, smoothstep(0.08, 0.42, uv.y));
  float lightField = clamp(ambient + spot * 0.92, 0.0, 1.25) * bandGuard;
  float sideFade = 1.0 - smoothstep(0.35, 0.98, abs(uv.x - 0.5) * 1.9);

  float energy = (mainBar * 0.70 + echoBar + reconnectGate * 0.55 + gridLines + gridCross)
    * lightField * mix(0.28, 1.0, sideFade);

  float hiMix = clamp(spot * 0.45 + reconnectGate * 0.5 + mainBar * 0.35, 0.0, 1.0);
  vec3 tint = mix(u_colorA, u_colorB, hiMix);
  float amt = clamp(energy * u_intensity, 0.0, 0.88);
  vec3 col = u_isDark > 0.5
    ? u_bg + tint * amt
    : mix(u_bg, tint, amt * 0.52);

  float grain = (hash21(gl_FragCoord.xy + fract(u_time) * 23.0) - 0.5) * 0.018;
  col = clamp(col + grain, 0.0, 1.0);

  gl_FragColor = vec4(col, 1.0);
}
`;
