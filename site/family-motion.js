// Shared motion for the open-source landing pages. MIT. No dependencies.
// import { initFamily, copyText, announce } from "./family-motion.js"; initFamily();
const reduce = matchMedia("(prefers-reduced-motion: reduce)");
const finePointer = matchMedia("(hover: hover) and (pointer: fine)");
const clamp = (n, lo, hi) => Math.min(hi, Math.max(lo, n));
const html = document.documentElement;
const quiet = { passive: true };

/* Hero cover. The paper rises over a pinned hero; the hero contents fall back on a spring. */
export function initCover() {
  const hero = document.querySelector("[data-hero]");
  const scene = hero?.querySelector("[data-hero-scene]");
  const paper = document.querySelector("[data-paper]");
  const nav = document.querySelector("[data-nav]");
  const footer = document.querySelector("footer");
  if (!hero || !scene || !paper) return;
  let target = 0, x = 0, v = 0, last = 0, frame = 0, queued = false;

  const paint = () => {
    const still = reduce.matches || x < 0.0005;
    scene.style.setProperty("--hero-scale", still ? "1" : (1 - 0.14 * x).toFixed(4));
    scene.style.setProperty("--hero-radius", still ? "0px" : `${(16 * x).toFixed(2)}px`);
  };
  const step = (now) => {
    const dt = Math.min(1 / 30, (now - last) / 1000);
    last = now;
    v += (170 * (target - x) - 26 * v) * dt;
    x = clamp(x + v * dt, 0, 1);
    const settled = Math.abs(target - x) < 0.0005 && Math.abs(v) < 0.005;
    if (settled) { x = target; v = 0; }
    paint();
    frame = settled ? 0 : requestAnimationFrame(step);
  };
  // Raw scroll position decides the nav ground and inert. Only the picture is smoothed.
  const read = () => {
    queued = false;
    const top = paper.getBoundingClientRect().top;
    const raw = clamp(1 - top / innerHeight, 0, 1);
    if (nav) {
      const line = nav.offsetHeight;
      const foot = footer ? footer.getBoundingClientRect().top <= line : false;
      nav.dataset.on = foot ? "end" : top <= line ? "paper" : "stage";
    }
    hero.inert = !reduce.matches && raw >= 0.98 && !hero.contains(document.activeElement);
    target = reduce.matches ? 0 : raw;
    if (reduce.matches) { x = v = 0; paint(); }
    else if (!frame && target !== x) { last = performance.now(); frame = requestAnimationFrame(step); }
  };
  const queue = () => { if (!queued) { queued = true; requestAnimationFrame(read); } };
  // A hero taller than the screen pins at its own bottom edge, so nothing in it is skipped.
  const measure = () => {
    hero.style.setProperty("--hero-top", `${Math.min(0, innerHeight - hero.offsetHeight)}px`);
    queue();
  };
  // Keyboard focus must never land under the paper.
  hero.addEventListener("focusin", (event) => {
    const covered = paper.getBoundingClientRect().top < event.target.getBoundingClientRect().bottom;
    if (covered && event.target.matches(":focus-visible")) scrollTo({ top: 0, behavior: "instant" });
  });
  addEventListener("scroll", queue, quiet);
  addEventListener("resize", measure, quiet);
  new ResizeObserver(measure).observe(hero);
  reduce.addEventListener("change", queue);
  measure();
}

/* Pointer tilt. Writes --tx and --ty from -1 to 1 on [data-stage-tilt]; the scene CSS decides what they do.
   Keyboard focus aims the stage at the focused control, so both inputs get the same view. */
export function initTilt() {
  let scrolledAt = -1e3;
  addEventListener("scroll", () => { scrolledAt = performance.now(); }, quiet);
  for (const el of document.querySelectorAll("[data-stage-tilt]")) {
    const area = el.closest("[data-tilt-area]") ?? el;
    let tx = 0, ty = 0, x = 0, y = 0, last = 0, frame = 0, seen = false;
    const write = () => { el.style.setProperty("--tx", x.toFixed(4)); el.style.setProperty("--ty", y.toFixed(4)); };
    const tick = (now) => {
      frame = 0;
      if (!seen || reduce.matches) return;
      const k = 1 - Math.exp(-Math.min(64, now - last) / 140);
      last = now;
      if (now - scrolledAt > 120) { x += (tx - x) * k; y += (ty - y) * k; write(); }
      if (Math.abs(tx - x) + Math.abs(ty - y) > 0.002) frame = requestAnimationFrame(tick);
    };
    const wake = () => { if (!frame && seen && !reduce.matches) { last = performance.now(); frame = requestAnimationFrame(tick); } };
    const aim = (cx, cy) => {
      const box = area.getBoundingClientRect();
      tx = clamp(((cx - box.left) / box.width) * 2 - 1, -1, 1);
      ty = clamp(((cy - box.top) / box.height) * 2 - 1, -1, 1);
      wake();
    };
    const rest = () => { tx = ty = 0; wake(); };
    area.addEventListener("pointermove", (e) => { if (finePointer.matches) aim(e.clientX, e.clientY); }, quiet);
    area.addEventListener("pointerleave", rest);
    area.addEventListener("focusin", (e) => {
      if (!e.target.matches(":focus-visible")) return;
      const box = e.target.getBoundingClientRect();
      aim(box.left + box.width / 2, box.top + box.height / 2);
    });
    area.addEventListener("focusout", rest);
    reduce.addEventListener("change", () => { x = y = tx = ty = 0; write(); });
    new IntersectionObserver(([entry]) => { seen = entry.isIntersecting; wake(); }).observe(area);
  }
}

/* One polite live region for the whole page. */
let region;
export function announce(message) {
  if (!region) {
    region = document.createElement("p");
    region.className = "sr-only";
    region.setAttribute("role", "status");
    region.setAttribute("aria-live", "polite");
    document.body.append(region);
  }
  region.textContent = "";
  setTimeout(() => { region.textContent = message; }, 40);
}

/* Copy. data-copy="text" copies that text. data-copy with data-copy-from="#id" copies the text of that element.
   For a changing value, set button.dataset.copy. */
const labels = new WeakMap();
export async function copyText(text, button) {
  let ok = true;
  try { await navigator.clipboard.writeText(text); } catch { ok = false; }
  announce(ok ? "Copied to the clipboard" : "Copy failed. Select the text and copy it.");
  const slot = button?.querySelector("[data-copy-label]") ?? button;
  if (!slot) return ok;
  const saved = labels.get(slot) ?? { text: slot.textContent };
  clearTimeout(saved.timer);
  slot.textContent = ok ? "Copied" : "Copy failed";
  saved.timer = setTimeout(() => { slot.textContent = saved.text; labels.delete(slot); }, 1800);
  labels.set(slot, saved);
  return ok;
}
export function initCopy() {
  document.addEventListener("click", (event) => {
    const button = event.target.closest?.("[data-copy]");
    if (!button) return;
    const from = button.dataset.copyFrom;
    copyText(from ? document.querySelector(from)?.textContent.trim() ?? "" : button.dataset.copy, button);
  });
}

/* Demo index. Buttons carry data-value; the list fires "index:change" with { value }. */
export function initIndex() {
  for (const list of document.querySelectorAll("[data-index]")) {
    const items = [...list.querySelectorAll("button[data-value]")];
    list.addEventListener("click", (event) => {
      const button = event.target.closest("button[data-value]");
      if (!button) return;
      for (const item of items) item.setAttribute("aria-pressed", String(item === button));
      list.dispatchEvent(new CustomEvent("index:change", { bubbles: true, detail: { value: button.dataset.value } }));
    });
  }
}

/* Reveal. Everything is visible until this runs, and everything is visible again after two seconds. */
export function initReveal() {
  const items = [...document.querySelectorAll("[data-reveal]")];
  const show = (el) => el.classList.add("is-visible");
  if (reduce.matches || !("IntersectionObserver" in window)) return items.forEach(show);
  for (const el of items) if (el.getBoundingClientRect().top < innerHeight) show(el);
  const observer = new IntersectionObserver((entries) => {
    for (const entry of entries) if (entry.isIntersecting) { show(entry.target); observer.unobserve(entry.target); }
  }, { threshold: 0.05 });
  items.forEach((el) => observer.observe(el));
  setTimeout(() => { items.forEach(show); observer.disconnect(); }, 2000);
}

export function initFamily() {
  if (matchMedia("(max-width: 860px)").matches) document.querySelector("[data-more]")?.removeAttribute("open");
  initReveal();
  html.classList.add("motion-ready");
  initCover();
  initTilt();
  initCopy();
  initIndex();
}
