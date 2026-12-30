// Compositor-only WAAPI + FLIP animation helpers for BAJ Games (Linkle).
// Strict CSP safe (zero inline styles beyond CSS custom properties & WAAPI).

const EASE_OUT_EXPO = 'cubic-bezier(0.22, 1, 0.36, 1)';
const scoreAnimFrames = new WeakMap();

/**
 * Respect user OS reduced-motion preference.
 */
export function prefersReducedMotion() {
  return (
    typeof window !== 'undefined' &&
    typeof window.matchMedia === 'function' &&
    window.matchMedia('(prefers-reduced-motion: reduce)').matches
  );
}

/**
 * Move `node` inside `container` before `refNode` while preserving media/focus state
 * via Element.prototype.moveBefore when supported, falling back to insertBefore.
 */
export function atomicMove(container, node, refNode = null) {
  if (!container || !node) return;
  if (node.parentNode === container && node.nextSibling === refNode) return;
  if (typeof Element !== 'undefined' && 'moveBefore' in Element.prototype && typeof container.moveBefore === 'function') {
    try {
      container.moveBefore(node, refNode);
      return;
    } catch {
      // Fallback if node is disconnected or crosses shadow/document boundaries.
    }
  }
  container.insertBefore(node, refNode);
}

/**
 * FLIP-reorder `orderedNodes` inside `container` using compositor-only `translate`.
 */
export function flipReorder(container, orderedNodes, opts = {}) {
  if (!container || !Array.isArray(orderedNodes) || orderedNodes.length === 0) return;

  const nodes = orderedNodes.filter((n) => n instanceof Element);
  if (nodes.length === 0) return;

  const duration = Number.isFinite(Number(opts.duration)) ? Number(opts.duration) : 220;
  const easing = typeof opts.easing === 'string' && opts.easing ? opts.easing : EASE_OUT_EXPO;
  const skipNode = opts.skipNode || null;
  const reduceMotion = prefersReducedMotion();

  // Finish any in-flight animations so First rects reflect settled layout positions.
  for (const node of nodes) {
    if (typeof node.getAnimations === 'function') {
      for (const anim of node.getAnimations()) {
        try {
          anim.finish();
        } catch {
          anim.cancel();
        }
      }
    }
  }

  const firstRects = new Map();
  if (!reduceMotion) {
    for (const node of nodes) {
      if (node.isConnected) {
        firstRects.set(node, node.getBoundingClientRect());
      }
    }
  }

  // Reorder from back to front so each refNode is already placed in final order.
  let refNode = null;
  for (let i = nodes.length - 1; i >= 0; i--) {
    const node = nodes[i];
    atomicMove(container, node, refNode);
    refNode = node;
  }

  if (reduceMotion) return;

  for (const node of nodes) {
    if (node === skipNode) continue;
    const first = firstRects.get(node);
    if (!first || typeof node.animate !== 'function') continue;
    const last = node.getBoundingClientRect();
    const dx = first.left - last.left;
    const dy = first.top - last.top;
    if (Math.abs(dx) < 0.5 && Math.abs(dy) < 0.5) continue;

    node.animate(
      [
        { translate: `${dx}px ${dy}px` },
        { translate: '0px 0px' },
      ],
      { duration, easing }
    );
  }
}

/**
 * 240ms horizontal shake feedback for wrong guesses / rejected moves.
 */
export function animateShake(el) {
  if (!el || prefersReducedMotion() || typeof el.animate !== 'function') return null;
  return el.animate(
    [
      { translate: '0px 0px' },
      { translate: '-6px 0px' },
      { translate: '6px 0px' },
      { translate: '-4px 0px' },
      { translate: '4px 0px' },
      { translate: '0px 0px' },
    ],
    { duration: 240, easing: 'ease-out' }
  );
}

/**
 * 220ms crisp scale pulse for newly locked/exact matches.
 */
export function animateLockPulse(el) {
  if (!el || prefersReducedMotion() || typeof el.animate !== 'function') return null;
  return el.animate(
    [
      { scale: '1' },
      { scale: '1.015' },
      { scale: '1' },
    ],
    { duration: 220, easing: EASE_OUT_EXPO }
  );
}

/**
 * 260ms compositor pop for winning/revealed answer cards.
 */
export function animateWinPop(el) {
  if (!el || prefersReducedMotion() || typeof el.animate !== 'function') return null;
  return el.animate(
    [
      { scale: '1' },
      { scale: '1.03', offset: 0.45 },
      { scale: '1' },
    ],
    { duration: 260, easing: EASE_OUT_EXPO }
  );
}

/**
 * 260ms highlight pop for newly unlocked clue tabs.
 */
export function animateClueUnlock(el) {
  if (!el || prefersReducedMotion() || typeof el.animate !== 'function') return null;
  return el.animate(
    [
      { scale: '0.93', opacity: 0.7 },
      { scale: '1.06', opacity: 1, offset: 0.55 },
      { scale: '1', opacity: 1 },
    ],
    { duration: 260, easing: EASE_OUT_EXPO }
  );
}

/**
 * 220ms compositor slide-up + fade-in for reveal dock appearance.
 */
export function animateRevealEnter(el) {
  if (!el || prefersReducedMotion() || typeof el.animate !== 'function') return null;
  return el.animate(
    [
      { translate: '0px 8px', opacity: 0 },
      { translate: '0px 0px', opacity: 1 },
    ],
    { duration: 220, easing: EASE_OUT_EXPO }
  );
}

/**
 * 1150ms compositor float-and-fade for inline HUD +points delta pills.
 */
export function animateScoreDelta(el, onDone) {
  const finish = () => {
    if (typeof onDone === 'function') onDone();
  };
  if (!el) {
    finish();
    return null;
  }
  if (prefersReducedMotion() || typeof el.animate !== 'function') {
    window.setTimeout(finish, 900);
    return null;
  }
  if (typeof el.getAnimations === 'function') {
    for (const anim of el.getAnimations()) {
      try {
        anim.cancel();
      } catch {
        // Ignore
      }
    }
  }
  const anim = el.animate(
    [
      { translate: '0px 4px', scale: '0.88', opacity: 0 },
      { translate: '0px 0px', scale: '1.05', opacity: 1, offset: 0.16 },
      { translate: '0px 0px', scale: '1', opacity: 1, offset: 0.74 },
      { translate: '0px -4px', scale: '0.96', opacity: 0 },
    ],
    { duration: 1150, easing: EASE_OUT_EXPO }
  );
  anim.finished.catch(() => {}).then(finish);
  return anim;
}

/**
 * 150ms pop-in animation for emote keypad tiles.
 */
export function animateTilePop(el) {
  if (!el || prefersReducedMotion() || typeof el.animate !== 'function') return null;
  return el.animate(
    [
      { scale: '0.85', opacity: 0.75 },
      { scale: '1.04', opacity: 1, offset: 0.65 },
      { scale: '1', opacity: 1 },
    ],
    { duration: 150, easing: EASE_OUT_EXPO }
  );
}

/**
 * Staggered 110ms/cell vertical flip reveal for Emote-le matrix rows.
 * Calls `onMidpoint(cell, idx)` at the collapsed midpoint of each cell.
 */
export function animateRowReveal(cells, onMidpoint) {
  const list = Array.from(cells || []).filter((c) => c instanceof Element);
  if (list.length === 0) return Promise.resolve();

  const reduceMotion = prefersReducedMotion();
  if (reduceMotion) {
    list.forEach((cell, idx) => {
      if (typeof onMidpoint === 'function') onMidpoint(cell, idx);
    });
    return Promise.resolve();
  }

  const tasks = list.map((cell, idx) => {
    if (typeof cell.animate !== 'function') {
      if (typeof onMidpoint === 'function') onMidpoint(cell, idx);
      return Promise.resolve();
    }
    const collapse = cell.animate(
      [
        { transform: 'scaleY(1)' },
        { transform: 'scaleY(0.06)' },
      ],
      {
        duration: 110,
        delay: idx * 110,
        easing: 'ease-in',
        fill: 'forwards',
      }
    );

    return collapse.finished
      .catch(() => {})
      .then(() => {
        if (typeof onMidpoint === 'function') onMidpoint(cell, idx);
        const expand = cell.animate(
          [
            { transform: 'scaleY(0.06)' },
            { transform: 'scaleY(1)' },
          ],
          {
            duration: 140,
            easing: EASE_OUT_EXPO,
          }
        );
        return expand.finished.catch(() => {}).then(() => {
          collapse.cancel();
        });
      });
  });

  return Promise.all(tasks).then(() => undefined);
}

/**
 * Smooth 220ms rAF integer counter for HUD score transitions.
 */
export function animateScoreCount(el, fromVal, toVal) {
  if (!el) return;
  const prevRaf = scoreAnimFrames.get(el);
  if (prevRaf && typeof cancelAnimationFrame === 'function') {
    cancelAnimationFrame(prevRaf);
    scoreAnimFrames.delete(el);
  }

  const from = Math.trunc(Number(fromVal) || 0);
  const to = Math.trunc(Number(toVal) || 0);
  if (from === to || prefersReducedMotion() || typeof requestAnimationFrame !== 'function') {
    el.textContent = String(to);
    return;
  }

  const duration = 220;
  const start = performance.now();

  const tick = (now) => {
    const t = Math.min(1, (now - start) / duration);
    const eased = 1 - Math.pow(1 - t, 3);
    el.textContent = String(Math.round(from + (to - from) * eased));
    if (t < 1) {
      const id = requestAnimationFrame(tick);
      scoreAnimFrames.set(el, id);
    } else {
      el.textContent = String(to);
      scoreAnimFrames.delete(el);
    }
  };

  const id = requestAnimationFrame(tick);
  scoreAnimFrames.set(el, id);
}

/**
 * Position dual pins + delta span on ForsGuesser timeline track and play pin drop + span sweep.
 */
export function animateTimelineReveal(trackEl, guessPct, actualPct) {
  if (!trackEl) return;

  const clampPct = (v) => {
    const n = Number(v);
    if (!Number.isFinite(n)) return 0;
    return Math.max(0, Math.min(100, n));
  };

  const g = clampPct(guessPct);
  const a = clampPct(actualPct);
  const startPct = Math.min(g, a);
  const spanPct = Math.abs(a - g);

  trackEl.style.setProperty('--guessed-pct', `${g.toFixed(2)}%`);
  trackEl.style.setProperty('--actual-pct', `${a.toFixed(2)}%`);
  trackEl.style.setProperty('--start-pct', `${startPct.toFixed(2)}%`);
  trackEl.style.setProperty('--span-pct', `${spanPct.toFixed(2)}%`);

  const guessPin = trackEl.querySelector('[data-guess-pin]');
  const actualPin = trackEl.querySelector('[data-actual-pin]');
  const deltaSpan = trackEl.querySelector('[data-delta-span]');

  if (guessPin) {
    guessPin.style.setProperty('--pct', `${g.toFixed(2)}%`);
    guessPin.style.setProperty('--pin-pct', `${g.toFixed(2)}%`);
    guessPin.toggleAttribute('hidden', false);
  }
  if (actualPin) {
    actualPin.style.setProperty('--pct', `${a.toFixed(2)}%`);
    actualPin.style.setProperty('--pin-pct', `${a.toFixed(2)}%`);
    actualPin.toggleAttribute('hidden', false);
  }
  if (deltaSpan) {
    deltaSpan.style.setProperty('--start-pct', `${startPct.toFixed(2)}%`);
    deltaSpan.style.setProperty('--span-pct', `${spanPct.toFixed(2)}%`);
    deltaSpan.style.setProperty('--guessed-pct', `${g.toFixed(2)}%`);
    deltaSpan.style.setProperty('--actual-pct', `${a.toFixed(2)}%`);
    deltaSpan.toggleAttribute('hidden', false);
  }

  if (prefersReducedMotion()) return;

  if (guessPin && typeof guessPin.animate === 'function') {
    guessPin.animate(
      [
        { translate: '0px -10px', opacity: 0 },
        { translate: '0px 0px', opacity: 1 },
      ],
      { duration: 180, easing: EASE_OUT_EXPO }
    );
  }

  if (deltaSpan && typeof deltaSpan.animate === 'function') {
    deltaSpan.style.transformOrigin = g <= a ? 'left center' : 'right center';
    deltaSpan.animate(
      [
        { transform: 'scaleX(0)' },
        { transform: 'scaleX(1)' },
      ],
      { duration: 240, delay: 60, easing: EASE_OUT_EXPO, fill: 'backwards' }
    );
  }

  if (actualPin && typeof actualPin.animate === 'function') {
    actualPin.animate(
      [
        { translate: '0px -14px', opacity: 0 },
        { translate: '0px 0px', opacity: 1 },
      ],
      { duration: 240, delay: 100, easing: EASE_OUT_EXPO, fill: 'backwards' }
    );
  }
}

/**
 * Draw an SVG Bézier patch cable in via stroke-dashoffset.
 */
export function animateCableDraw(pathEl) {
  if (!pathEl || prefersReducedMotion() || typeof pathEl.getTotalLength !== 'function') return null;
  let len = 0;
  try {
    len = pathEl.getTotalLength();
  } catch {
    return null;
  }
  if (!Number.isFinite(len) || len <= 0 || typeof pathEl.animate !== 'function') return null;

  pathEl.style.strokeDasharray = `${len}`;
  const anim = pathEl.animate(
    [
      { strokeDashoffset: len },
      { strokeDashoffset: 0 },
    ],
    { duration: 180, easing: EASE_OUT_EXPO }
  );
  anim.finished
    .catch(() => {})
    .then(() => {
      pathEl.style.strokeDasharray = '';
    });
  return anim;
}

/**
 * Shake and retract an incorrect SVG Bézier patch cable, invoking `onDone` when finished.
 */
export function animateCableRetract(pathEl, onDone) {
  const finish = () => {
    if (typeof onDone === 'function') onDone();
  };
  if (!pathEl || prefersReducedMotion() || typeof pathEl.getTotalLength !== 'function' || typeof pathEl.animate !== 'function') {
    finish();
    return null;
  }

  let len = 0;
  try {
    len = pathEl.getTotalLength();
  } catch {
    finish();
    return null;
  }
  if (!Number.isFinite(len) || len <= 0) {
    finish();
    return null;
  }

  pathEl.style.strokeDasharray = `${len}`;
  const anim = pathEl.animate(
    [
      { strokeDashoffset: 0, opacity: 1, translate: '0px 0px' },
      { strokeDashoffset: 0, opacity: 1, translate: '-3px 0px', offset: 0.2 },
      { strokeDashoffset: 0, opacity: 1, translate: '3px 0px', offset: 0.35 },
      { strokeDashoffset: len, opacity: 0.2, translate: '0px 0px' },
    ],
    { duration: 240, easing: 'ease-in' }
  );
  anim.finished.catch(() => {}).then(finish);
  return anim;
}
