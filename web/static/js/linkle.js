import {
  assignWire,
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
}

/* ============================================================================
   2. WireGrid (Link Grid & Hear the Chat)
   ============================================================================ */

function initWireBoard(board) {
  // Preserve SSR-rendered revealed matches on completed/lost games.
  if (board.dataset.wireActive !== '1') return;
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
    const assignedDossier = targetToDossier[tk] || '';
    const isLocked = Boolean(el.dataset.wireTargetLockedBy);
    el.classList.toggle('is-wired', !isLocked && Boolean(assignedDossier));

    const stamp = el.querySelector(`[data-wire-stamp-for="${CSS.escape(tk)}"]`);
    if (stamp && !isLocked) {
      stamp.textContent = assignedDossier ? (badgeByDossier[assignedDossier] || assignedDossier) : '';
      stamp.classList.toggle('is-wired', Boolean(assignedDossier));
    }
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
    const isSelected = idx === selectedIdx && !lockedIndices.has(idx);
    item.classList.toggle('is-selected', isSelected);
    const swapBtn = item.querySelector('[data-order-select]');
    if (swapBtn) {
      swapBtn.classList.toggle('is-active', isSelected);
      swapBtn.setAttribute('aria-pressed', isSelected ? 'true' : 'false');
      swapBtn.textContent = isSelected ? 'Cancel' : 'Swap';
    }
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

  // WireGrid: select active dossier
  const selectDossierBtn = target.closest('[data-wire-select-dossier]');
  if (selectDossierBtn) {
    const board = selectDossierBtn.closest('[data-wire-board]');
    const ctx = board && wireBoards.get(board);
    if (ctx) {
      ctx.activeDossier = selectDossierBtn.dataset.wireSelectDossier || null;
      renderWireBoard(board, ctx);
    }
    return;
  }

  // WireGrid: stamp target card
  const pickTargetBtn = target.closest('[data-wire-pick-target]');
  if (pickTargetBtn) {
    const board = pickTargetBtn.closest('[data-wire-board]');
    const ctx = board && wireBoards.get(board);
    if (ctx && ctx.activeDossier) {
      const tk = pickTargetBtn.dataset.wirePickTarget || '';
      const current = ctx.state.pairs[ctx.activeDossier];
      ctx.state = assignWire(ctx.state, ctx.activeDossier, current === tk ? '' : tk);
      // Auto-advance to the next unassigned unlocked dossier for fast wiring.
      const nextOpen = ctx.requiredDossiers.find(
        (dk) => !Object.prototype.hasOwnProperty.call(ctx.state.locked, dk) && !ctx.state.pairs[dk]
      );
      if (nextOpen) {
        ctx.activeDossier = nextOpen;
      }
      renderWireBoard(board, ctx);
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
  if (moveBtn) {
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

  // OrderList: Tap-to-swap
  const swapBtn = target.closest('[data-order-select]');
  if (swapBtn) {
    const board = swapBtn.closest('[data-order-board]');
    const item = swapBtn.closest('[data-order-item]');
    const ctx = board && orderBoards.get(board);
    if (ctx && item) {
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
