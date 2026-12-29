import {
  assignWire,
  buildTimelineTicks,
  clampDay,
  clearWireDraft,
  createKeypadDraft,
  createWireState,
  dayOffsetToISO,
  formatSharePct,
  isWireComplete,
  moveOrderItem,
  swapOrderItems,
  toggleKeypadCode,
} from './linkle_core.js';

const wireBoards = new WeakMap();
const keypadBoards = new WeakMap();
const orderBoards = new WeakMap();

/* ============================================================================
   1. Timeline Slider (ForsGuesser)
   ============================================================================ */

function syncTimelineForm(form) {
  const slider = form.querySelector('.linkle-date-slider');
  if (!slider) return;

  const min = Number(slider.min || 0);
  const max = Number(slider.max || 0);
  const val = clampDay(slider.value, min, max);
  slider.value = String(val);
  slider.style.setProperty('--slider-min', String(min));
  slider.style.setProperty('--slider-max', String(max));
  slider.style.setProperty('--slider-val', String(val));

  const iso = dayOffsetToISO(slider.dataset.minDate || '', val);
  if (iso) {
    slider.setAttribute('aria-valuetext', iso);
    const out = form.querySelector('[data-date-output]');
    if (out) out.textContent = iso;
    const hidden = form.querySelector('.linkle-date-iso');
    if (hidden) hidden.value = iso;
  }

  const ticksEl = form.querySelector('[data-timeline-ticks]');
  if (ticksEl && ticksEl.dataset.ticksRendered !== '1') {
    const ticks = buildTimelineTicks(slider.dataset.minDate || '', max, 5);
    ticksEl.replaceChildren();
    for (const tick of ticks) {
      const span = document.createElement('span');
      span.className = 'linkle-slider-tick';
      span.textContent = tick.label;
      span.dataset.day = String(tick.day);
      ticksEl.append(span);
    }
    ticksEl.dataset.ticksRendered = '1';
  }
}

/* ============================================================================
   2. WireGrid (Link Grid & Hear the Chat)
   ============================================================================ */

function initWireBoard(board) {
  const lockedPairs = {};
  const requiredDossiers = [];
  const badgeByDossier = {};
  const labelByTarget = {};

  for (const el of board.querySelectorAll('[data-wire-dossier]')) {
    const dk = el.dataset.wireDossier;
    if (!dk) continue;
    requiredDossiers.push(dk);
    badgeByDossier[dk] = el.dataset.wireBadge || dk;
    if (el.dataset.wireLocked === '1' && el.dataset.wireLockedTo) {
      lockedPairs[dk] = el.dataset.wireLockedTo;
    }
  }
  for (const el of board.querySelectorAll('[data-wire-target]')) {
    const tk = el.dataset.wireTarget;
    if (tk) labelByTarget[tk] = el.dataset.wireTargetLabel || tk;
  }

  // Preserve SSR-rendered revealed matches on completed/lost games,
  // while ensuring locked target badges keep their color-coding attribute.
  if (board.dataset.wireActive !== '1') {
    for (const el of board.querySelectorAll('[data-wire-target]')) {
      const lockedBy = el.dataset.wireTargetLockedBy || '';
      if (lockedBy) {
        el.dataset.wireColorBadge = badgeByDossier[lockedBy] || el.dataset.wireColorBadge || '';
      }
    }
    return;
  }

  const firstUnlocked = requiredDossiers.find((dk) => !Object.prototype.hasOwnProperty.call(lockedPairs, dk)) || null;
  const ctx = {
    state: createWireState(lockedPairs),
    activeDossier: firstUnlocked,
    requiredDossiers,
    badgeByDossier,
    labelByTarget,
  };
  wireBoards.set(board, ctx);
  renderWireBoard(board, ctx);
}

function handleWireTargetClick(board, ctx, tk) {
  if (!tk) return;
  if (Object.values(ctx.state.locked).includes(tk)) return;

  if (!ctx.activeDossier) {
    // All dossiers already wired: clicking an already-wired target un-assigns it and activates its dossier.
    const wiredDossier = Object.keys(ctx.state.pairs).find(
      (dk) => ctx.state.pairs[dk] === tk && !Object.prototype.hasOwnProperty.call(ctx.state.locked, dk)
    );
    if (!wiredDossier) return;
    ctx.state = assignWire(ctx.state, wiredDossier, '');
    ctx.activeDossier = wiredDossier;
    renderWireBoard(board, ctx);
    return;
  }

  const dk = ctx.activeDossier;
  if (Object.prototype.hasOwnProperty.call(ctx.state.locked, dk)) {
    ctx.activeDossier =
      ctx.requiredDossiers.find(
        (k) => !Object.prototype.hasOwnProperty.call(ctx.state.locked, k) && !ctx.state.pairs[k]
      ) || null;
    renderWireBoard(board, ctx);
    return;
  }

  const current = ctx.state.pairs[dk];
  if (current === tk) {
    ctx.state = assignWire(ctx.state, dk, '');
    ctx.activeDossier = dk;
  } else {
    ctx.state = assignWire(ctx.state, dk, tk);
    // Auto-advance to the next unassigned unlocked dossier, or clear activeDossier once all 4 are wired.
    ctx.activeDossier =
      ctx.requiredDossiers.find(
        (k) => !Object.prototype.hasOwnProperty.call(ctx.state.locked, k) && !ctx.state.pairs[k]
      ) || null;
  }
  renderWireBoard(board, ctx);
}

function renderWireBoard(board, ctx) {
  const { state, activeDossier, requiredDossiers, badgeByDossier, labelByTarget } = ctx;
  const isActive = board.dataset.wireActive === '1';

  const targetToDossier = {};
  for (const [dk, tk] of Object.entries(state.pairs)) {
    if (tk) targetToDossier[tk] = dk;
  }

  for (const el of board.querySelectorAll('[data-wire-dossier]')) {
    const dk = el.dataset.wireDossier;
    const isLocked = Object.prototype.hasOwnProperty.call(state.locked, dk);
    el.classList.toggle('is-selected', isActive && !isLocked && dk === activeDossier);
    const assignedEl = el.querySelector(`[data-wire-assigned-for="${CSS.escape(dk)}"]`);
    if (assignedEl) {
      const tk = state.pairs[dk];
      assignedEl.textContent = tk ? (labelByTarget[tk] || tk) : '';
    }
  }

  for (const el of board.querySelectorAll('[data-wire-target]')) {
    const tk = el.dataset.wireTarget;
    const lockedBy = el.dataset.wireTargetLockedBy || '';
    const isLocked = Boolean(lockedBy);
    const assignedDossier = targetToDossier[tk] || '';
    const colorBadge = isLocked
      ? (badgeByDossier[lockedBy] || el.dataset.wireColorBadge || '')
      : (assignedDossier ? (badgeByDossier[assignedDossier] || assignedDossier) : '');

    el.classList.toggle('is-wired', !isLocked && Boolean(assignedDossier));
    el.dataset.wireColorBadge = colorBadge;

    const stamp = el.querySelector(`[data-wire-stamp-for="${CSS.escape(tk)}"]`);
    if (stamp && !isLocked) {
      stamp.textContent = colorBadge;
      stamp.classList.toggle('is-wired', Boolean(assignedDossier));
    }
  }

  for (const dk of requiredDossiers) {
    const pill = board.querySelector(`[data-wire-pill-for="${CSS.escape(dk)}"]`);
    if (!pill) continue;
    const badge = badgeByDossier[dk] || dk;
    const isLocked = Object.prototype.hasOwnProperty.call(state.locked, dk);
    const tk = state.pairs[dk] || '';
    const targetLabel = tk ? (labelByTarget[tk] || tk) : '?';
    pill.textContent = `${badge} → ${targetLabel}`;
    pill.classList.toggle('is-locked', isLocked);
    pill.classList.toggle('is-wired', !isLocked && Boolean(tk));
    pill.classList.toggle('is-active', isActive && !isLocked && dk === activeDossier);
  }

  const statusEl = board.querySelector('[data-wire-status]');
  if (statusEl && isActive) {
    if (activeDossier) {
      const badge = badgeByDossier[activeDossier] || activeDossier;
      statusEl.textContent = `Active dossier: ${badge}. Click a candidate card on the right to wire it.`;
    } else {
      statusEl.textContent = 'All dossiers wired — click Check Wiring to lock in your matches.';
    }
  }

  const input = board.querySelector('.linkle-pairs-json');
  if (input) {
    input.value = JSON.stringify(state.pairs);
  }
  const submitBtn = board.querySelector('[data-wire-submit]');
  if (submitBtn) {
    submitBtn.disabled = !isWireComplete(state, requiredDossiers);
  }
}

/* ============================================================================
   3. Emote-le Keypad
   ============================================================================ */

function initKeypadBoard(board) {
  const targetSize = Math.max(1, Number(board.dataset.targetSize || 3));
  const urlByCode = {};
  for (const btn of board.querySelectorAll('[data-emote-key]')) {
    const code = btn.dataset.emoteKey;
    if (code) urlByCode[code] = btn.dataset.emoteUrl || '';
  }
  const ctx = {
    draft: createKeypadDraft(targetSize),
    targetSize,
    urlByCode,
  };
  keypadBoards.set(board, ctx);
  renderKeypadBoard(board, ctx);
}

function renderKeypadBoard(board, ctx) {
  const { draft, targetSize, urlByCode } = ctx;
  const selected = new Set(draft);

  for (const btn of board.querySelectorAll('[data-emote-key]')) {
    const code = btn.dataset.emoteKey;
    const isPicked = selected.has(code);
    btn.classList.toggle('is-selected', isPicked);
    btn.setAttribute('aria-pressed', isPicked ? 'true' : 'false');
  }

  const slots = board.querySelectorAll('[data-keypad-slot]');
  slots.forEach((slot, idx) => {
    const code = draft[idx];
    slot.replaceChildren();
    if (code) {
      slot.classList.add('is-filled');
      slot.disabled = false;
      slot.dataset.removeCode = code;
      const url = urlByCode[code];
      if (url) {
        const img = document.createElement('img');
        img.src = url;
        img.alt = '';
        img.className = 'linkle-emote';
        slot.append(img);
      }
      const span = document.createElement('span');
      span.textContent = code;
      slot.append(span);
    } else {
      slot.classList.remove('is-filled');
      slot.disabled = true;
      delete slot.dataset.removeCode;
      slot.textContent = `Pick #${idx + 1}`;
    }
  });

  const input = board.querySelector('.linkle-emote-codes-json');
  if (input) input.value = JSON.stringify(draft);

  const submitBtn = board.querySelector('[data-keypad-submit]');
  if (submitBtn) submitBtn.disabled = draft.length !== targetSize;
}

/* ============================================================================
   4. Views Rankle (Order List)
   ============================================================================ */

function initOrderBoard(board) {
  const list = board.querySelector('[data-order-list]');
  if (!list) return;

  const keys = [];
  const lockedIndices = new Set();
  const nodesByKey = new Map();

  Array.from(list.querySelectorAll('[data-order-item]')).forEach((item, idx) => {
    const key = item.dataset.orderKey;
    if (!key) return;
    keys.push(key);
    nodesByKey.set(key, item);
    if (item.dataset.orderLocked === '1') {
      lockedIndices.add(idx);
    }
  });

  const ctx = {
    keys,
    lockedIndices,
    nodesByKey,
    selectedIdx: -1,
  };
  orderBoards.set(board, ctx);
  renderOrderBoard(board, ctx);
}

function handleOrderTapSwap(board, ctx, item) {
  const idx = ctx.keys.indexOf(item.dataset.orderKey || '');
  if (idx < 0 || ctx.lockedIndices.has(idx)) return;
  if (ctx.selectedIdx < 0) {
    ctx.selectedIdx = idx;
  } else if (ctx.selectedIdx === idx) {
    ctx.selectedIdx = -1;
  } else {
    ctx.keys = swapOrderItems(ctx.keys, ctx.lockedIndices, ctx.selectedIdx, idx);
    ctx.selectedIdx = -1;
  }
  renderOrderBoard(board, ctx);
}

function renderOrderBoard(board, ctx) {
  const list = board.querySelector('[data-order-list]');
  if (!list) return;

  const { keys, lockedIndices, nodesByKey, selectedIdx } = ctx;
  keys.forEach((key, idx) => {
    const item = nodesByKey.get(key);
    if (!item) return;
    list.append(item);
    const rankEl = item.querySelector('[data-order-rank]');
    if (rankEl) rankEl.textContent = `#${idx + 1}`;
    const isLocked = lockedIndices.has(idx);
    const isSelected = idx === selectedIdx && !isLocked;
    item.classList.toggle('is-selected', isSelected);
    const swapBtn = item.querySelector('[data-order-select]');
    if (swapBtn) {
      swapBtn.classList.toggle('is-active', isSelected);
      swapBtn.setAttribute('aria-pressed', isSelected ? 'true' : 'false');
      swapBtn.textContent = isSelected ? 'Cancel' : 'Swap';
    }
    let canMoveUp = false;
    for (let j = idx - 1; j >= 0; j--) {
      if (!lockedIndices.has(j)) {
        canMoveUp = true;
        break;
      }
    }
    let canMoveDown = false;
    for (let j = idx + 1; j < keys.length; j++) {
      if (!lockedIndices.has(j)) {
        canMoveDown = true;
        break;
      }
    }
    const upBtn = item.querySelector('[data-order-move="-1"]');
    if (upBtn) upBtn.disabled = isLocked || !canMoveUp;
    const downBtn = item.querySelector('[data-order-move="1"]');
    if (downBtn) downBtn.disabled = isLocked || !canMoveDown;
  });

  const input = board.querySelector('.linkle-order-keys-json');
  if (input) input.value = JSON.stringify(keys);
}

/* ============================================================================
   5. Emote Share Pct Formatting & Board Hydration
   ============================================================================ */

function hydrateEmoteShares(root) {
  for (const el of root.querySelectorAll('[data-share]')) {
    const pct = formatSharePct(el.dataset.share);
    if (pct) {
      el.textContent = pct;
    }
  }
}

function hydrateRoot(root = document) {
  if (!root || !root.querySelectorAll) return;

  for (const form of root.querySelectorAll('[data-timeline-form]')) {
    syncTimelineForm(form);
  }
  for (const board of root.querySelectorAll('[data-wire-board]')) {
    initWireBoard(board);
  }
  for (const board of root.querySelectorAll('[data-keypad-board]')) {
    initKeypadBoard(board);
  }
  for (const board of root.querySelectorAll('[data-order-board]')) {
    initOrderBoard(board);
  }
  hydrateEmoteShares(root);
}

/* ============================================================================
   6. Document-Delegated Events (CSP-safe, survives HTMX swaps)
   ============================================================================ */

document.addEventListener('input', (event) => {
  const slider = event.target.closest?.('.linkle-date-slider');
  if (!slider) return;
  const form = slider.closest('[data-timeline-form]');
  if (form) syncTimelineForm(form);
});

document.addEventListener('click', (event) => {
  const target = event.target;
  if (!(target instanceof Element)) return;

  // Timeline nudge buttons (-7d, -1d, +1d, +7d)
  const nudgeBtn = target.closest('[data-date-nudge]');
  if (nudgeBtn) {
    const form = nudgeBtn.closest('[data-timeline-form]');
    const slider = form?.querySelector('.linkle-date-slider');
    if (slider) {
      const delta = Number(nudgeBtn.dataset.dateNudge || 0);
      const next = clampDay(Number(slider.value) + delta, slider.min, slider.max);
      slider.value = String(next);
      syncTimelineForm(form);
    }
    return;
  }

  // WireGrid: select active dossier (button or sticky bar pill)
  const selectDossierBtn = target.closest('[data-wire-select-dossier], [data-wire-pill-for]');
  if (selectDossierBtn) {
    const board = selectDossierBtn.closest('[data-wire-board]');
    const ctx = board && wireBoards.get(board);
    const dk = selectDossierBtn.dataset.wireSelectDossier || selectDossierBtn.dataset.wirePillFor || '';
    if (ctx && dk && !Object.prototype.hasOwnProperty.call(ctx.state.locked, dk)) {
      ctx.activeDossier = dk;
      renderWireBoard(board, ctx);
    }
    return;
  }

  // WireGrid: whole-card click on an unlocked dossier selects it
  const wireDossierCard = target.closest('[data-wire-dossier]');
  if (wireDossierCard && !target.closest('a, audio, video, input, select, textarea')) {
    const board = wireDossierCard.closest('[data-wire-board]');
    const ctx = board && wireBoards.get(board);
    const dk = wireDossierCard.dataset.wireDossier || '';
    if (ctx && dk && !Object.prototype.hasOwnProperty.call(ctx.state.locked, dk)) {
      ctx.activeDossier = dk;
      renderWireBoard(board, ctx);
    }
    return;
  }

  // WireGrid: stamp target card (button)
  const pickTargetBtn = target.closest('[data-wire-pick-target]');
  if (pickTargetBtn) {
    const board = pickTargetBtn.closest('[data-wire-board]');
    const ctx = board && wireBoards.get(board);
    if (ctx) {
      handleWireTargetClick(board, ctx, pickTargetBtn.dataset.wirePickTarget || '');
    }
    return;
  }

  // WireGrid: whole-card click on an unlocked target wires (or un-assigns when all 4 wired)
  const wireTargetCard = target.closest('[data-wire-target]');
  if (wireTargetCard && !target.closest('a, audio, video, input, select, textarea')) {
    const board = wireTargetCard.closest('[data-wire-board]');
    const ctx = board && wireBoards.get(board);
    if (ctx) {
      handleWireTargetClick(board, ctx, wireTargetCard.dataset.wireTarget || '');
    }
    return;
  }

  // WireGrid: clear unlocked assignments
  const wireClearBtn = target.closest('[data-wire-clear]');
  if (wireClearBtn) {
    const board = wireClearBtn.closest('[data-wire-board]');
    const ctx = board && wireBoards.get(board);
    if (ctx) {
      ctx.state = clearWireDraft(ctx.state);
      ctx.activeDossier =
        ctx.requiredDossiers.find((dk) => !Object.prototype.hasOwnProperty.call(ctx.state.locked, dk)) || null;
      renderWireBoard(board, ctx);
    }
    return;
  }

  // Keypad: toggle emote key
  const emoteKeyBtn = target.closest('[data-emote-key]');
  if (emoteKeyBtn && !emoteKeyBtn.disabled) {
    const board = emoteKeyBtn.closest('[data-keypad-board]');
    const ctx = board && keypadBoards.get(board);
    if (ctx) {
      ctx.draft = toggleKeypadCode(ctx.draft, emoteKeyBtn.dataset.emoteKey || '', ctx.targetSize);
      renderKeypadBoard(board, ctx);
    }
    return;
  }

  // Keypad: click a filled draft slot to remove it
  const slotBtn = target.closest('[data-keypad-slot]');
  if (slotBtn && slotBtn.dataset.removeCode) {
    const board = slotBtn.closest('[data-keypad-board]');
    const ctx = board && keypadBoards.get(board);
    if (ctx) {
      ctx.draft = toggleKeypadCode(ctx.draft, slotBtn.dataset.removeCode, ctx.targetSize);
      renderKeypadBoard(board, ctx);
    }
    return;
  }

  // Keypad: clear draft
  const keypadClearBtn = target.closest('[data-keypad-clear]');
  if (keypadClearBtn) {
    const board = keypadClearBtn.closest('[data-keypad-board]');
    const ctx = board && keypadBoards.get(board);
    if (ctx) {
      ctx.draft = createKeypadDraft(ctx.targetSize);
      renderKeypadBoard(board, ctx);
    }
    return;
  }

  // OrderList: Up / Down arrow move
  const moveBtn = target.closest('[data-order-move]');
  if (moveBtn && !moveBtn.disabled) {
    const board = moveBtn.closest('[data-order-board]');
    const item = moveBtn.closest('[data-order-item]');
    const ctx = board && orderBoards.get(board);
    if (ctx && item) {
      const idx = ctx.keys.indexOf(item.dataset.orderKey || '');
      const delta = Number(moveBtn.dataset.orderMove || 0);
      ctx.keys = moveOrderItem(ctx.keys, ctx.lockedIndices, idx, delta);
      ctx.selectedIdx = -1;
      renderOrderBoard(board, ctx);
    }
    return;
  }

  // OrderList: Tap-to-swap button
  const swapBtn = target.closest('[data-order-select]');
  if (swapBtn) {
    const board = swapBtn.closest('[data-order-board]');
    const item = swapBtn.closest('[data-order-item]');
    const ctx = board && orderBoards.get(board);
    if (ctx && item && board.dataset.orderActive === '1') {
      handleOrderTapSwap(board, ctx, item);
    }
    return;
  }

  // OrderList: Whole-card tap-to-swap on unlocked cards
  const orderItem = target.closest('[data-order-item]');
  if (orderItem && !target.closest('a, button, audio, input')) {
    const board = orderItem.closest('[data-order-board]');
    const ctx = board && orderBoards.get(board);
    if (ctx && board.dataset.orderActive === '1') {
      handleOrderTapSwap(board, ctx, orderItem);
    }
    return;
  }

  // Admin AST Playground: clickable example query chips
  const exampleBtn = target.closest('[data-ast-example]');
  if (exampleBtn) {
    const dsl = exampleBtn.dataset.astExample || '';
    const entity = exampleBtn.dataset.astEntity || '';
    const textarea = document.getElementById('ast-dsl-input');
    const entitySelect = document.getElementById('ast-entity-select');
    if (entitySelect && entity) {
      entitySelect.value = entity;
    }
    if (textarea) {
      textarea.value = dsl;
      textarea.focus();
    }
    return;
  }

  // Reveal Share Clipboard Copy
  const copyBtn = target.closest('[data-copy-text]');
  if (copyBtn) {
    const text = copyBtn.dataset.copyText || '';
    const defaultLabel = copyBtn.dataset.copyLabel || copyBtn.textContent || 'Copy';
    if (!text) return;
    if (navigator.clipboard && navigator.clipboard.writeText) {
      navigator.clipboard.writeText(text).then(
        () => {
          copyBtn.textContent = 'Copied!';
          window.setTimeout(() => {
            copyBtn.textContent = defaultLabel;
          }, 1600);
        },
        () => {
          copyBtn.textContent = 'Copy failed';
          window.setTimeout(() => {
            copyBtn.textContent = defaultLabel;
          }, 1600);
        }
      );
    }
  }
});

document.addEventListener('keydown', (event) => {
  if (event.key !== 'Enter' || event.defaultPrevented || event.repeat) return;
  if (event.metaKey || event.ctrlKey || event.altKey || event.shiftKey) return;

  const target = event.target;
  if (target instanceof Element) {
    if (target.closest('input, textarea, select, [contenteditable="true"]')) return;
    if (target.closest('a, [data-keypad-clear], [data-keypad-submit]')) return;
    if (target.closest('button') && !target.closest('[data-keypad-board]')) return;
  }

  const board = document.querySelector('[data-keypad-board]');
  if (!board) return;
  const submitBtn = board.querySelector('[data-keypad-submit]');
  if (!submitBtn || submitBtn.disabled) return;

  event.preventDefault();
  submitBtn.click();
});

document.addEventListener('htmx:afterSwap', (event) => {
  // On outerHTML swaps, event.detail.target points to the detached old node;
  // always hydrate the live inserted element (or document fallback).
  const target = event.target instanceof Element && event.target.isConnected ? event.target : document;
  hydrateRoot(target);
});

if (document.readyState === 'loading') {
  document.addEventListener('DOMContentLoaded', () => hydrateRoot(document), { once: true });
} else {
  hydrateRoot(document);
}
