// Pure deterministic state machine, keyboard/focus router, and scroll policy
// for the BAJ VODS video player. Zero DOM globals required at import time so it
// runs identically in browsers (ES module + window.VodPlayerCore) and Node tests.

export const SPEED_STEPS = Object.freeze([0.25, 0.5, 0.75, 1, 1.25, 1.5, 1.75, 2]);
export const DEFAULT_FRAME_RATE = 60;
export const IDLE_HIDE_DELAY_MS = 2800;
export const LIVE_EDGE_THRESHOLD_SEC = 12;
export const NATIVE_SEEK_DEDUP_TOLERANCE_SEC = 1.5;

export const CONTROLS_STATE = Object.freeze({
  PINNED: 'pinned',
  ARMED: 'armed',
  HIDDEN: 'hidden',
});

export const POINTER_STATE = Object.freeze({
  UNKNOWN: 'unknown',
  INSIDE: 'inside',
  OUTSIDE: 'outside',
});

export const CONTROLS_HOLD = Object.freeze({
  FOCUS: 'focus',
  SCRUB: 'scrub',
  MENU: 'menu',
});

export const TEXT_INPUT_TYPES = Object.freeze(new Set([
  '',
  'text',
  'search',
  'url',
  'email',
  'password',
  'number',
  'tel',
  'date',
  'time',
  'datetime-local',
  'month',
  'week',
]));

const FORM_SPACE_INPUT_TYPES = new Set(['checkbox', 'radio', 'submit']);

function clamp(val, min, max) {
  return Math.max(min, Math.min(max, val));
}

function clampVolume(val) {
  const n = Number(val);
  if (!Number.isFinite(n)) return 1;
  return clamp(n, 0, 1);
}

export function formatTime(seconds, forceHours = false) {
  const total = Math.max(0, Math.floor(Number.isFinite(seconds) ? seconds : 0));
  const h = Math.floor(total / 3600);
  const m = Math.floor((total % 3600) / 60);
  const s = total % 60;
  const pad = (n) => String(n).padStart(2, '0');
  if (h > 0 || forceHours) {
    return `${pad(h)}:${pad(m)}:${pad(s)}`;
  }
  return `${pad(m)}:${pad(s)}`;
}

export function formatRemainingTime(currentSec, totalSec, forceHours = false) {
  const cur = Number.isFinite(currentSec) ? Math.max(0, currentSec) : 0;
  const total = Number.isFinite(totalSec) ? Math.max(0, totalSec) : 0;
  const rem = Math.max(0, total - cur);
  return `-${formatTime(rem, forceHours)}`;
}

export function findLinkAt(links, ms) {
  if (!Array.isArray(links) || links.length === 0 || !Number.isFinite(ms)) return null;
  for (let i = 0; i < links.length; i += 1) {
    const l = links[i];
    if (!l) continue;
    const s = Number(l.start_ms);
    const e = Number(l.end_ms);
    if (Number.isFinite(s) && Number.isFinite(e) && ms >= s && ms <= e) {
      return l;
    }
  }
  return null;
}

export function isMutedAt(mutedSegments, ms) {
  if (!Array.isArray(mutedSegments) || mutedSegments.length === 0 || !Number.isFinite(ms)) return false;
  for (let i = 0; i < mutedSegments.length; i += 1) {
    const m = mutedSegments[i];
    if (!m) continue;
    const s = Number(m.offset_ms);
    const d = Number(m.duration_ms);
    if (Number.isFinite(s) && Number.isFinite(d) && d > 0 && ms >= s && ms <= s + d) {
      return true;
    }
  }
  return false;
}

export function formatDeepLinkTime(seconds) {
  const total = Math.max(0, Math.floor(Number.isFinite(seconds) ? seconds : 0));
  const h = Math.floor(total / 3600);
  const m = Math.floor((total % 3600) / 60);
  const s = total % 60;
  let out = '';
  if (h > 0) out += `${h}h`;
  if (m > 0 || h > 0) out += `${m}m`;
  out += `${s}s`;
  return out;
}

export function parseDeepLinkSeconds(searchString) {
  const params = new URLSearchParams(searchString || '');
  const raw = (params.get('t') || '').trim();
  if (!raw) return null;

  if (/^\d+$/.test(raw)) {
    return parseInt(raw, 10);
  }

  // Matches 1h23m45s, 23m45s, 45s, etc.
  const hmsMatch = raw.match(/^(?:(\d+)h)?(?:(\d+)m)?(?:(\d+)s)?$/i);
  if (hmsMatch && (hmsMatch[1] || hmsMatch[2] || hmsMatch[3])) {
    const h = parseInt(hmsMatch[1] || '0', 10);
    const m = parseInt(hmsMatch[2] || '0', 10);
    const s = parseInt(hmsMatch[3] || '0', 10);
    return h * 3600 + m * 60 + s;
  }

  // Matches HH:MM:SS or MM:SS
  const colonParts = raw.split(':');
  if (colonParts.length === 2 || colonParts.length === 3) {
    const nums = colonParts.map((p) => Number(p));
    if (nums.every((n) => Number.isFinite(n) && n >= 0)) {
      if (nums.length === 3) return nums[0] * 3600 + nums[1] * 60 + nums[2];
      return nums[0] * 60 + nums[1];
    }
  }
  return null;
}

export function computeZoomBounds(link, durationSec = 0) {
  const startSec = Math.max(0, ((link && link.start_ms) || 0) / 1000);
  const endSec = Math.max(startSec + 1, ((link && link.end_ms) || 0) / 1000);
  const zStart = Math.max(0, startSec - 5);
  let zEnd = durationSec > 0 ? Math.min(durationSec, endSec + 10) : endSec + 10;
  if (zEnd <= zStart) zEnd = zStart + 1;
  return { start: zStart, end: zEnd };
}

export function isZoomedState(state) {
  return Boolean(state && state.mode === 'segment' && state.activeLink && state.zoomEndSec > state.zoomStartSec);
}

export function isAtSegmentEnd(state, currentTimeSec = state?.currentTimeSec) {
  if (!isZoomedState(state)) return false;
  const cur = Number.isFinite(currentTimeSec) ? currentTimeSec : state.currentTimeSec;
  return Boolean(state.segmentAutoPaused || cur >= state.zoomEndSec);
}

export function isPlayingState(state) {
  return Boolean(
    state &&
      (state.playbackState === 'playing' || state.playbackState === 'playing_muted_fallback'),
  );
}

export function formatBitrate(bps) {
  const n = Number(bps);
  if (!Number.isFinite(n) || n <= 0) return '—';
  if (n >= 1_000_000) return `${(n / 1_000_000).toFixed(2)} Mbps`;
  if (n >= 1_000) return `${Math.round(n / 1_000)} kbps`;
  return `${Math.round(n)} bps`;
}

export function computeForwardBufferSec(ranges, currentTimeSec) {
  const cur = Number.isFinite(currentTimeSec) ? Math.max(0, currentTimeSec) : 0;
  if (!ranges || typeof ranges.length !== 'number' || ranges.length === 0) return 0;
  for (let i = 0; i < ranges.length; i += 1) {
    const start = typeof ranges.start === 'function' ? ranges.start(i) : ranges[i].start;
    const end = typeof ranges.end === 'function' ? ranges.end(i) : ranges[i].end;
    if (Number.isFinite(start) && Number.isFinite(end) && start <= cur + 0.5 && end >= cur) {
      return Math.max(0, end - cur);
    }
  }
  return 0;
}

export function isScrubbingState(state) {
  return Boolean(state && Array.isArray(state.controlsHolds) && state.controlsHolds.includes(CONTROLS_HOLD.SCRUB));
}

export function hasControlsFocus(state) {
  return Boolean(state && Array.isArray(state.controlsHolds) && state.controlsHolds.includes(CONTROLS_HOLD.FOCUS));
}

export function hasControlsMenuOpen(state) {
  return Boolean(state && Array.isArray(state.controlsHolds) && state.controlsHolds.includes(CONTROLS_HOLD.MENU));
}

export function isControlsVisible(state) {
  return Boolean(!state || state.controlsState !== CONTROLS_STATE.HIDDEN);
}

export function canAutoHideControls(state) {
  return isPlayingState(state) && Boolean(state && state.controlsHolds.length === 0);
}

export function computeInitialSeekTarget(state) {
  if (isZoomedState(state)) {
    return {
      startPosition: state.zoomStartSec,
      targetSec: state.zoomStartSec,
      kind: 'segment',
    };
  }
  if (state.deepLinkSec !== null && Number.isFinite(state.deepLinkSec) && state.deepLinkSec >= 0) {
    return {
      startPosition: state.deepLinkSec,
      targetSec: state.deepLinkSec,
      kind: 'deeplink',
    };
  }
  if (!state.isLive && state.resumePosSec !== null && Number.isFinite(state.resumePosSec) && state.resumePosSec > 0) {
    return {
      startPosition: state.resumePosSec,
      targetSec: state.resumePosSec,
      kind: 'resume',
    };
  }
  return {
    startPosition: -1,
    targetSec: null,
    kind: state.isLive ? 'live' : 'start',
  };
}

export function clampSeekTarget(state, seconds) {
  const sec = Number.isFinite(seconds) ? seconds : 0;
  if (state.durationSec > 0) {
    return clamp(sec, 0, state.durationSec);
  }
  return Math.max(0, sec);
}

export function computeRelativeSeekTarget(state, deltaSec) {
  const base = Number.isFinite(state.currentTimeSec) ? state.currentTimeSec : 0;
  const next = base + deltaSec;
  if (isZoomedState(state)) {
    return clamp(next, state.zoomStartSec, state.zoomEndSec);
  }
  return clampSeekTarget(state, next);
}

export function computePercentSeekTarget(state, percent) {
  const pct = clamp(Number.isFinite(percent) ? percent : 0, 0, 1);
  if (isZoomedState(state)) {
    const span = state.zoomEndSec - state.zoomStartSec;
    return state.zoomStartSec + pct * span;
  }
  if (state.durationSec > 0) {
    return pct * state.durationSec;
  }
  return null;
}

export function computeBoundarySeekTarget(state, boundary) {
  if (isZoomedState(state)) {
    return boundary === 'end' ? state.zoomEndSec : state.zoomStartSec;
  }
  if (boundary === 'end') {
    return state.durationSec > 0 ? state.durationSec : null;
  }
  return 0;
}

export function stepPlaybackSpeed(currentRate, direction) {
  const idx = SPEED_STEPS.indexOf(currentRate);
  if (direction < 0) {
    if (idx > 0) return SPEED_STEPS[idx - 1];
    if (idx === 0) return SPEED_STEPS[0];
    // Find nearest slower step when rate is non-standard.
    for (let i = SPEED_STEPS.length - 1; i >= 0; i -= 1) {
      if (SPEED_STEPS[i] < currentRate) return SPEED_STEPS[i];
    }
    return SPEED_STEPS[0];
  }
  if (idx >= 0 && idx < SPEED_STEPS.length - 1) return SPEED_STEPS[idx + 1];
  if (idx === SPEED_STEPS.length - 1) return SPEED_STEPS[SPEED_STEPS.length - 1];
  for (let i = 0; i < SPEED_STEPS.length; i += 1) {
    if (SPEED_STEPS[i] > currentRate) return SPEED_STEPS[i];
  }
  return SPEED_STEPS[SPEED_STEPS.length - 1];
}

// Only scroll the player into view if it is partially or fully outside the
// visible viewport below any fixed site header.
export function shouldScrollPlayerIntoView(rect, viewportHeight, topOffset = 0) {
  if (!rect || !Number.isFinite(viewportHeight) || viewportHeight <= 0) return false;
  if (!Number.isFinite(rect.top) || !Number.isFinite(rect.bottom)) return false;
  if (rect.bottom <= rect.top) return false;
  const safeTop = Number.isFinite(topOffset) && topOffset > 0 ? topOffset : 0;
  return rect.top < safeTop || rect.bottom > viewportHeight;
}

export function normalizeTargetInfo(target) {
  if (!target || typeof target !== 'object') {
    return {
      tagName: '',
      id: '',
      type: '',
      role: '',
      isContentEditable: false,
      inPlayer: false,
      inForm: false,
      inDialog: false,
    };
  }
  return {
    tagName: String(target.tagName || '').toUpperCase(),
    id: String(target.id || ''),
    type: String(target.type || '').toLowerCase(),
    role: String(target.role || '').toLowerCase(),
    isContentEditable: Boolean(target.isContentEditable),
    inPlayer: Boolean(target.inPlayer),
    inForm: Boolean(target.inForm),
    inDialog: Boolean(target.inDialog),
  };
}

export function isTextEntryTarget(rawTarget) {
  const t = normalizeTargetInfo(rawTarget);
  if (t.isContentEditable) return true;
  if (t.tagName === 'TEXTAREA' || t.tagName === 'SELECT') return true;
  if (t.role === 'textbox' || t.role === 'searchbox' || t.role === 'combobox') return true;
  if (t.tagName === 'INPUT') {
    return TEXT_INPUT_TYPES.has(t.type);
  }
  return false;
}

export function isRangeInputTarget(rawTarget) {
  const t = normalizeTargetInfo(rawTarget);
  return t.tagName === 'INPUT' && t.type === 'range';
}

export function isFormSpaceTarget(rawTarget) {
  const t = normalizeTargetInfo(rawTarget);
  if (!t.inForm || t.inPlayer) return false;
  if (t.tagName === 'INPUT' && FORM_SPACE_INPUT_TYPES.has(t.type)) return true;
  if (t.tagName === 'BUTTON' && t.type === 'submit') return true;
  return false;
}

export function isScrubSliderTarget(rawTarget) {
  const t = normalizeTargetInfo(rawTarget);
  return t.id === 'scrub-container' || (t.inPlayer && t.role === 'slider');
}

export function isMenuItemTarget(rawTarget) {
  const t = normalizeTargetInfo(rawTarget);
  return t.role === 'menuitem' || t.role === 'menuitemradio' || t.role === 'menuitemcheckbox';
}

export function shouldBlurAfterPointerInteraction(rawTarget) {
  const t = normalizeTargetInfo(rawTarget);
  if (!t.inPlayer) return false;
  if (t.id === 'player-container') return true;
  if (isScrubSliderTarget(t)) return true;
  if (t.tagName === 'BUTTON' || t.tagName === 'SELECT') return true;
  if (t.tagName === 'INPUT' && t.type === 'range') return true;
  return false;
}

export function describeKeyEvent(domEvent, context = {}) {
  const el = domEvent && domEvent.target && typeof domEvent.target === 'object' ? domEvent.target : null;
  const tagName = el && typeof el.tagName === 'string' ? el.tagName.toUpperCase() : '';
  const id = el && typeof el.id === 'string' ? el.id : '';
  const type = el && typeof el.type === 'string' ? el.type.toLowerCase() : '';
  const role = el && typeof el.getAttribute === 'function' ? String(el.getAttribute('role') || '').toLowerCase() : '';
  const isContentEditable = Boolean(el && el.isContentEditable);

  const playerContainer = context.playerContainer || null;
  let inPlayer = false;
  if (playerContainer && el && typeof playerContainer.contains === 'function') {
    inPlayer = el === playerContainer || playerContainer.contains(el);
  } else if (el && typeof el.closest === 'function') {
    inPlayer = Boolean(el.closest('#player-container'));
  }

  const inForm = Boolean(el && typeof el.closest === 'function' && el.closest('form'));
  const inDialog = Boolean(el && typeof el.closest === 'function' && el.closest('dialog[open]'));

  let dialogOpen = Boolean(context.dialogOpen);
  if (!dialogOpen && typeof document !== 'undefined' && typeof document.querySelector === 'function') {
    dialogOpen = Boolean(document.querySelector('dialog[open]'));
  }

  let isFullscreen = Boolean(context.isFullscreen);
  if (!isFullscreen && typeof document !== 'undefined') {
    isFullscreen = Boolean(document.fullscreenElement || document.webkitFullscreenElement);
  }

  return {
    key: domEvent ? String(domEvent.key || '') : '',
    code: domEvent ? String(domEvent.code || '') : '',
    shiftKey: Boolean(domEvent && domEvent.shiftKey),
    ctrlKey: Boolean(domEvent && domEvent.ctrlKey),
    metaKey: Boolean(domEvent && domEvent.metaKey),
    altKey: Boolean(domEvent && domEvent.altKey),
    repeat: Boolean(domEvent && domEvent.repeat),
    isComposing: Boolean(domEvent && domEvent.isComposing),
    dialogOpen,
    isFullscreen,
    target: {
      tagName,
      id,
      type,
      role,
      isContentEditable,
      inPlayer,
      inForm,
      inDialog,
    },
  };
}

// Pure keyboard action router enforcing the exact player input/scroll contract.
export function resolveKeyAction(state, keyEvent) {
  const noop = { type: 'noop', preventDefault: false, stopPropagation: false };
  if (!keyEvent) return noop;
  if (keyEvent.isComposing) return noop;
  if (keyEvent.ctrlKey || keyEvent.metaKey || keyEvent.altKey) return noop;
  if (keyEvent.dialogOpen) return noop;

  const target = normalizeTargetInfo(keyEvent.target);
  if (target.inDialog) return noop;
  if (isTextEntryTarget(target)) return noop;
  if (isMenuItemTarget(target)) return noop;

  const key = keyEvent.key;
  const isSpace = key === ' ' || key === 'Spacebar' || keyEvent.code === 'Space';
  const repeat = Boolean(keyEvent.repeat);

  // Never intercept vertical scrolling keys outside fullscreen.
  // In fullscreen, ArrowUp / ArrowDown step volume cleanly.
  if (key === 'PageUp' || key === 'PageDown') {
    return noop;
  }
  if (key === 'ArrowUp' || key === 'ArrowDown') {
    if (keyEvent.isFullscreen && !isRangeInputTarget(target)) {
      return {
        type: 'step_volume',
        delta: key === 'ArrowUp' ? 0.05 : -0.05,
        preventDefault: true,
        stopPropagation: true,
      };
    }
    return noop;
  }

  if (isSpace) {
    // Allow native Space interaction on form checkboxes, radios, and submit buttons outside player.
    if (isFormSpaceTarget(target)) {
      return noop;
    }
    if (repeat) {
      return { type: 'noop', preventDefault: true, stopPropagation: true };
    }
    return {
      type: 'toggle_play',
      preventDefault: true,
      stopPropagation: true,
      blurContainer: target.id === 'player-container',
    };
  }

  if (key === 'k' || key === 'K') {
    if (repeat) return { type: 'noop', preventDefault: true, stopPropagation: false };
    return { type: 'toggle_play', preventDefault: true, stopPropagation: false, blurContainer: false };
  }

  if (key === 'j' || key === 'J') {
    return { type: 'seek_relative', deltaSec: -10, preventDefault: true, stopPropagation: false };
  }

  if (key === 'l' || key === 'L') {
    return { type: 'seek_relative', deltaSec: 10, preventDefault: true, stopPropagation: false };
  }

  if (key === 'ArrowLeft' || key === 'ArrowRight') {
    // Preserve native horizontal slider/radio stepping when keyboard-focused on range or form radio.
    if (isRangeInputTarget(target)) {
      return noop;
    }
    if (target.inForm && !target.inPlayer && target.tagName === 'INPUT' && target.type === 'radio') {
      return noop;
    }
    const magnitude = keyEvent.shiftKey ? 30 : 5;
    const deltaSec = key === 'ArrowLeft' ? -magnitude : magnitude;
    return {
      type: 'seek_relative',
      deltaSec,
      preventDefault: true,
      stopPropagation: true,
    };
  }

  if (key === 'Home' || key === 'End') {
    // Only jump timeline when focus is explicitly on the scrub slider; elsewhere let page/chat scroll natively.
    if (isScrubSliderTarget(target)) {
      return {
        type: 'seek_boundary',
        boundary: key === 'End' ? 'end' : 'start',
        preventDefault: true,
        stopPropagation: true,
      };
    }
    return noop;
  }

  if (key === 'm' || key === 'M') {
    if (repeat) return { type: 'noop', preventDefault: true, stopPropagation: false };
    return { type: 'toggle_mute', preventDefault: true, stopPropagation: false };
  }

  if (key === 'f' || key === 'F') {
    if (repeat) return { type: 'noop', preventDefault: true, stopPropagation: false };
    return { type: 'toggle_fullscreen', preventDefault: true, stopPropagation: false };
  }

  if (key === 'c' || key === 'C') {
    if (repeat) return { type: 'noop', preventDefault: true, stopPropagation: false };
    return { type: 'toggle_chat', preventDefault: true, stopPropagation: false };
  }

  if (key === 's' || key === 'S') {
    if (repeat) return { type: 'noop', preventDefault: true, stopPropagation: false };
    return { type: 'share_timestamp', preventDefault: true, stopPropagation: false };
  }

  if (keyEvent.shiftKey && (key === 'P' || key === 'p')) {
    if (repeat) return { type: 'noop', preventDefault: true, stopPropagation: false };
    if (state && Array.isArray(state.links) && state.links.length > 0) {
      return { type: 'prev_segment', preventDefault: true, stopPropagation: false };
    }
    return noop;
  }

  if (keyEvent.shiftKey && (key === 'N' || key === 'n')) {
    if (repeat) return { type: 'noop', preventDefault: true, stopPropagation: false };
    if (state && Array.isArray(state.links) && state.links.length > 0) {
      return { type: 'next_segment', preventDefault: true, stopPropagation: false };
    }
    return noop;
  }

  if (key === 'i' || key === 'I') {
    if (repeat) return { type: 'noop', preventDefault: true, stopPropagation: false };
    return { type: 'toggle_stats', preventDefault: true, stopPropagation: false };
  }

  if (key.length === 1 && key >= '0' && key <= '9') {
    const pctTarget = computePercentSeekTarget(state, Number(key) / 10);
    if (pctTarget !== null) {
      return {
        type: 'seek_percent',
        percent: Number(key) / 10,
        preventDefault: true,
        stopPropagation: false,
      };
    }
    return noop;
  }

  if (key === '<') {
    return { type: 'step_speed', direction: -1, preventDefault: true, stopPropagation: false };
  }

  if (key === '>') {
    return { type: 'step_speed', direction: 1, preventDefault: true, stopPropagation: false };
  }

  if (key === ',') {
    return { type: 'step_frame', direction: -1, preventDefault: true, stopPropagation: false };
  }

  if (key === '.') {
    return { type: 'step_frame', direction: 1, preventDefault: true, stopPropagation: false };
  }

  if (key === '[') {
    return { type: 'clip_hotkey', which: 'start', preventDefault: true, stopPropagation: false };
  }

  if (key === ']') {
    return { type: 'clip_hotkey', which: 'end', preventDefault: true, stopPropagation: false };
  }

  if (key === '?') {
    if (repeat) return { type: 'noop', preventDefault: true, stopPropagation: false };
    return { type: 'open_shortcuts', preventDefault: true, stopPropagation: false };
  }

  return noop;
}

export function createPlayerState(options = {}) {
  const durationSec = Math.max(0, Number(options.durationSec) || 0);
  const links = Array.isArray(options.links) ? options.links.slice() : [];
  const savedMuted = Boolean(options.savedMuted);
  const volume = clampVolume(options.savedVolume !== undefined ? options.savedVolume : 1);
  const isLive = Boolean(options.isLive);

  let mode = 'full';
  let activeLink = null;
  let activeLinkIndex = -1;
  let zoomStartSec = 0;
  let zoomEndSec = 0;

  if (options.initialLinkId) {
    const idx = links.findIndex((l) => l && l.id === options.initialLinkId);
    if (idx >= 0) {
      mode = 'segment';
      activeLink = links[idx];
      activeLinkIndex = idx;
      const bounds = computeZoomBounds(activeLink, durationSec);
      zoomStartSec = bounds.start;
      zoomEndSec = bounds.end;
    }
  }

  const deepLinkSec =
    options.deepLinkSec !== undefined && options.deepLinkSec !== null && Number.isFinite(options.deepLinkSec)
      ? Math.max(0, options.deepLinkSec)
      : null;

  const resumePosSec =
    options.resumePosSec !== undefined && options.resumePosSec !== null && Number.isFinite(options.resumePosSec) && options.resumePosSec > 0
      ? options.resumePosSec
      : null;

  const rawSpeed = Number(options.savedSpeed);
  const playbackRate = Number.isFinite(rawSpeed) && rawSpeed > 0 ? rawSpeed : 1;

  return {
    playbackState: 'idle',
    isLive,
    atLiveEdge: isLive,
    durationSec,
    currentTimeSec: 0,
    playbackRate,

    volume,
    muted: savedMuted,
    savedMuted,
    policyMuted: false,

    deepLinkSec,
    resumePosSec,
    appliedInitialSeek: false,

    mode,
    links,
    activeLink,
    activeLinkIndex,
    zoomStartSec,
    zoomEndSec,
    segmentAutoplay: Boolean(options.segmentAutoplay),
    segmentAutoPaused: false,
    segmentNextReady: false,

    controlsState: CONTROLS_STATE.PINNED,
    pointerState: POINTER_STATE.UNKNOWN,
    controlsHolds: [],

    seekToken: 0,
    pendingSeek: null,
  };
}

function applySeekTransition(state, targetSec, effects) {
  const clamped = clampSeekTarget(state, targetSec);
  const nextToken = state.seekToken + 1;
  const targetMs = Math.floor(clamped * 1000);
  const nextState = {
    ...state,
    currentTimeSec: clamped,
    seekToken: nextToken,
    pendingSeek: {
      token: nextToken,
      targetSec: clamped,
      targetMs,
      emitted: true,
    },
  };
  if (isZoomedState(nextState) && clamped < nextState.zoomEndSec - 0.5) {
    nextState.segmentAutoPaused = false;
    nextState.segmentNextReady = false;
  }
  effects.push({ type: 'seek_video', seconds: clamped, seekToken: nextToken });
  effects.push({ type: 'emit_seeked', currentTimeMs: targetMs, seekToken: nextToken });
  return nextState;
}

function addControlsHold(holds, hold) {
  return holds.includes(hold) ? holds : [...holds, hold];
}

function removeControlsHold(holds, hold) {
  return holds.includes(hold) ? holds.filter((h) => h !== hold) : holds;
}

// Single authoritative FSM transition for controlsState (`pinned` | `armed` | `hidden`).
// Timer effects are derived strictly from state entry/exit so state and timer can never diverge.
function transitionControls(nextState, prevControlsState, event, effects) {
  const unlocked = canAutoHideControls(nextState);
  let target;

  if (!unlocked) {
    target = CONTROLS_STATE.PINNED;
  } else if (event === 'leave' || event === 'timeout') {
    target = CONTROLS_STATE.HIDDEN;
  } else if (event === 'activity') {
    target = CONTROLS_STATE.ARMED;
  } else if (
    prevControlsState === CONTROLS_STATE.HIDDEN ||
    nextState.pointerState === POINTER_STATE.OUTSIDE
  ) {
    target = CONTROLS_STATE.HIDDEN;
  } else {
    target = CONTROLS_STATE.ARMED;
  }

  if (target === CONTROLS_STATE.ARMED && (prevControlsState !== CONTROLS_STATE.ARMED || event === 'activity')) {
    effects.push({ type: 'schedule_idle_hide', delayMs: IDLE_HIDE_DELAY_MS });
  } else if (prevControlsState === CONTROLS_STATE.ARMED && target !== CONTROLS_STATE.ARMED && event !== 'timeout') {
    effects.push({ type: 'cancel_idle_hide' });
  }

  return target === nextState.controlsState ? nextState : { ...nextState, controlsState: target };
}

export function reducePlayerState(state, action) {
  const effects = [];
  if (!action || typeof action.type !== 'string') {
    return { state, effects };
  }

  switch (action.type) {
    case 'LOAD_START': {
      return {
        state: { ...state, playbackState: 'loading' },
        effects,
      };
    }

    case 'MEDIA_READY': {
      if (state.appliedInitialSeek) {
        return { state, effects };
      }
      let nextState = { ...state, appliedInitialSeek: true };
      const initial = computeInitialSeekTarget(nextState);
      if (initial.targetSec !== null) {
        nextState = applySeekTransition(nextState, initial.targetSec, effects);
      }
      effects.push({ type: 'attempt_autoplay' });
      return { state: nextState, effects };
    }

    case 'MEDIA_RESTORED': {
      const targetSec =
        action.seconds !== undefined && action.seconds !== null && Number.isFinite(action.seconds) && action.seconds >= 0
          ? clampSeekTarget(state, action.seconds)
          : null;
      if (action.autoPlay) {
        let nextState = { ...state };
        if (targetSec !== null) {
          nextState = applySeekTransition(nextState, targetSec, effects);
        }
        effects.push({ type: 'attempt_autoplay' });
        return { state: nextState, effects };
      }
      let nextState = transitionControls(
        { ...state, playbackState: 'paused' },
        state.controlsState,
        'sync',
        effects,
      );
      if (targetSec !== null) {
        nextState = applySeekTransition(nextState, targetSec, effects);
      }
      return { state: nextState, effects };
    }

    case 'AUTOPLAY_RESOLVED': {
      const playbackState = state.policyMuted ? 'playing_muted_fallback' : 'playing';
      const nextState = transitionControls(
        { ...state, playbackState },
        state.controlsState,
        'sync',
        effects,
      );
      return { state: nextState, effects };
    }

    case 'AUTOPLAY_REJECTED': {
      const errorName = action.errorName || '';
      if (errorName === 'NotAllowedError' && !state.muted) {
        const nextState = {
          ...state,
          muted: true,
          policyMuted: true,
          // savedMuted is intentionally NOT modified so localStorage preference stays intact.
          playbackState: 'playing_muted_fallback',
        };
        effects.push({ type: 'apply_audio', volume: nextState.volume, muted: true });
        effects.push({
          type: 'show_status',
          message: 'Autoplayed muted — press M or click volume to unmute',
          persist: false,
        });
        effects.push({ type: 'retry_autoplay_muted' });
        return { state: nextState, effects };
      }
      const nextState = transitionControls(
        {
          ...state,
          playbackState: isPlayingState(state) ? state.playbackState : 'paused',
        },
        state.controlsState,
        'sync',
        effects,
      );
      return { state: nextState, effects };
    }

    case 'REQUEST_TOGGLE_PLAY': {
      const isPaused = action.paused !== undefined ? Boolean(action.paused) : !isPlayingState(state);
      if (!isPaused) {
        effects.push({ type: 'pause_video' });
        return { state, effects };
      }
      const curSec = Number.isFinite(action.currentTimeSec) ? action.currentTimeSec : state.currentTimeSec;
      if (isAtSegmentEnd(state, curSec)) {
        const hasNext =
          state.activeLinkIndex >= 0 && state.activeLinkIndex < state.links.length - 1;
        if (hasNext) {
          return reducePlayerState(state, { type: 'NEXT_SEGMENT' });
        }
        const exited = reducePlayerState(state, {
          type: 'EXIT_SEGMENT_FOCUS',
          currentTimeSec: curSec,
        });
        exited.effects.push({ type: 'play_video' });
        return exited;
      }
      effects.push({ type: 'play_video' });
      return { state, effects };
    }

    case 'VIDEO_PLAY': {
      const playbackState = state.policyMuted ? 'playing_muted_fallback' : 'playing';
      const curSec = Number.isFinite(action.currentTimeSec) ? action.currentTimeSec : state.currentTimeSec;
      if (isAtSegmentEnd(state, curSec)) {
        const hasNext =
          state.activeLinkIndex >= 0 && state.activeLinkIndex < state.links.length - 1;
        const transitioned = hasNext
          ? reducePlayerState(state, { type: 'NEXT_SEGMENT' })
          : reducePlayerState(state, { type: 'EXIT_SEGMENT_FOCUS', currentTimeSec: curSec });
        const nextEffects = transitioned.effects.slice();
        const nextState = transitionControls(
          { ...transitioned.state, playbackState },
          transitioned.state.controlsState,
          'sync',
          nextEffects,
        );
        return { state: nextState, effects: nextEffects };
      }
      const nextState = transitionControls(
        { ...state, playbackState },
        state.controlsState,
        'sync',
        effects,
      );
      return { state: nextState, effects };
    }

    case 'VIDEO_PAUSE': {
      const playbackState =
        state.playbackState === 'ended' || state.playbackState === 'error'
          ? state.playbackState
          : 'paused';
      const nextState = transitionControls(
        { ...state, playbackState },
        state.controlsState,
        'sync',
        effects,
      );
      return { state: nextState, effects };
    }

    case 'VIDEO_ENDED': {
      const nextState = transitionControls(
        { ...state, playbackState: 'ended' },
        state.controlsState,
        'sync',
        effects,
      );
      return { state: nextState, effects };
    }

    case 'VIDEO_ERROR': {
      const message = action.message || 'Playback error';
      const fatal = Boolean(action.fatal);
      effects.push({ type: 'show_status', message, persist: fatal });
      if (fatal) {
        const nextState = transitionControls(
          { ...state, playbackState: 'error' },
          state.controlsState,
          'sync',
          effects,
        );
        return { state: nextState, effects };
      }
      return { state, effects };
    }

    case 'USER_TOGGLE_MUTE': {
      const currentlyMuted = state.muted || state.volume === 0;
      const nextMuted = !currentlyMuted;
      const nextVolume = !nextMuted && state.volume === 0 ? 0.7 : state.volume;
      const nextPlaybackState =
        !nextMuted && state.playbackState === 'playing_muted_fallback'
          ? 'playing'
          : state.playbackState;

      const nextState = {
        ...state,
        volume: nextVolume,
        muted: nextMuted,
        savedMuted: nextMuted,
        policyMuted: false,
        playbackState: nextPlaybackState,
      };
      effects.push({ type: 'apply_audio', volume: nextVolume, muted: nextMuted });
      effects.push({ type: 'persist_audio', volume: nextVolume, muted: nextMuted, persistMuted: true });
      return { state: nextState, effects };
    }

    case 'USER_SET_VOLUME': {
      const nextVolume = clampVolume(action.volume);
      const nextMuted = nextVolume === 0;
      const nextPlaybackState =
        !nextMuted && state.playbackState === 'playing_muted_fallback'
          ? 'playing'
          : state.playbackState;

      const nextState = {
        ...state,
        volume: nextVolume,
        muted: nextMuted,
        savedMuted: nextMuted,
        policyMuted: false,
        playbackState: nextPlaybackState,
      };
      effects.push({ type: 'apply_audio', volume: nextVolume, muted: nextMuted });
      effects.push({ type: 'persist_audio', volume: nextVolume, muted: nextMuted, persistMuted: true });
      return { state: nextState, effects };
    }

    case 'STEP_VOLUME': {
      const baseVol = state.muted ? 0 : state.volume;
      const nextVolume = Math.round(clampVolume(baseVol + (Number(action.delta) || 0)) * 100) / 100;
      const nextMuted = nextVolume === 0;
      const nextPlaybackState =
        !nextMuted && state.playbackState === 'playing_muted_fallback'
          ? 'playing'
          : state.playbackState;

      const nextState = {
        ...state,
        volume: nextVolume,
        muted: nextMuted,
        savedMuted: nextMuted,
        policyMuted: false,
        playbackState: nextPlaybackState,
      };
      effects.push({ type: 'apply_audio', volume: nextVolume, muted: nextMuted });
      effects.push({ type: 'persist_audio', volume: nextVolume, muted: nextMuted, persistMuted: true });
      effects.push({ type: 'show_status', message: `Volume ${Math.round(nextVolume * 100)}%`, persist: false });
      return { state: nextState, effects };
    }

    case 'VIDEO_VOLUMECHANGE': {
      const nextVolume = clampVolume(action.volume);
      const nextMuted = Boolean(action.muted);

      // While policyMuted is active and the video remains muted, NEVER overwrite
      // the user's saved mute preference (completely eliminates timing races).
      if (state.policyMuted && nextMuted) {
        const nextState = { ...state, volume: nextVolume, muted: true };
        effects.push({ type: 'persist_audio', volume: nextVolume, muted: state.savedMuted, persistMuted: false });
        return { state: nextState, effects };
      }

      // If unmuted externally (e.g. browser media controls / PiP) or normal user change:
      const nextPlaybackState =
        !nextMuted && state.playbackState === 'playing_muted_fallback'
          ? 'playing'
          : state.playbackState;
      const nextState = {
        ...state,
        volume: nextVolume,
        muted: nextMuted,
        savedMuted: nextMuted,
        policyMuted: false,
        playbackState: nextPlaybackState,
      };
      effects.push({ type: 'persist_audio', volume: nextVolume, muted: nextMuted, persistMuted: true });
      return { state: nextState, effects };
    }

    case 'SET_SPEED': {
      const rate = Number(action.rate);
      if (!Number.isFinite(rate) || rate <= 0) return { state, effects };
      const nextState = { ...state, playbackRate: rate };
      effects.push({ type: 'apply_speed', rate });
      effects.push({ type: 'show_status', message: `Speed ${rate}x`, persist: false });
      return { state: nextState, effects };
    }

    case 'STEP_SPEED': {
      const nextRate = stepPlaybackSpeed(state.playbackRate, action.direction || 1);
      const nextState = { ...state, playbackRate: nextRate };
      effects.push({ type: 'apply_speed', rate: nextRate });
      effects.push({ type: 'show_status', message: `Speed ${nextRate}x`, persist: false });
      return { state: nextState, effects };
    }

    case 'REQUEST_SEEK': {
      const nextState = applySeekTransition(state, action.seconds, effects);
      return { state: nextState, effects };
    }

    case 'REQUEST_RELATIVE_SEEK': {
      const target = computeRelativeSeekTarget(state, action.deltaSec || 0);
      const nextState = applySeekTransition(state, target, effects);
      return { state: nextState, effects };
    }

    case 'REQUEST_FRAME_STEP': {
      const dir = action.direction < 0 ? -1 : 1;
      const fps = Number.isFinite(action.fps) && action.fps > 0 ? action.fps : DEFAULT_FRAME_RATE;
      const deltaSec = dir / fps;
      let nextState = state;
      const wasPlaying = isPlayingState(state);
      if (wasPlaying) {
        nextState = transitionControls(
          { ...state, playbackState: 'paused' },
          state.controlsState,
          'sync',
          effects,
        );
        effects.push({ type: 'pause_video' });
      }
      const useVideoTime =
        Number.isFinite(action.currentTimeSec) &&
        (wasPlaying || Math.abs(action.currentTimeSec - nextState.currentTimeSec) > 0.5);
      const baseState = useVideoTime
        ? { ...nextState, currentTimeSec: Math.max(0, action.currentTimeSec) }
        : nextState;
      const target = computeRelativeSeekTarget(baseState, deltaSec);
      nextState = applySeekTransition(baseState, target, effects);
      return { state: nextState, effects };
    }

    case 'REQUEST_PERCENT_SEEK': {
      const target = computePercentSeekTarget(state, action.percent);
      if (target === null) return { state, effects };
      const nextState = applySeekTransition(state, target, effects);
      return { state: nextState, effects };
    }

    case 'REQUEST_BOUNDARY_SEEK': {
      const target = computeBoundarySeekTarget(state, action.boundary);
      if (target === null) return { state, effects };
      const nextState = applySeekTransition(state, target, effects);
      return { state: nextState, effects };
    }

    case 'VIDEO_SEEKED': {
      const actualSec = Math.max(0, Number.isFinite(action.currentTimeSec) ? action.currentTimeSec : 0);
      const pending = state.pendingSeek;
      if (pending && pending.emitted) {
        const diff = Math.abs(actualSec - pending.targetSec);
        if (diff <= NATIVE_SEEK_DEDUP_TOLERANCE_SEC) {
          // Suppress duplicate vod:seeked for the already-emitted programmatic seek.
          return {
            state: {
              ...state,
              currentTimeSec: actualSec,
              pendingSeek: null,
            },
            effects,
          };
        }
      }

      // External/native seek (e.g. OS media controls, PiP) or large keyframe drift.
      const nextToken = state.seekToken + 1;
      const nextState = {
        ...state,
        currentTimeSec: actualSec,
        seekToken: nextToken,
        pendingSeek: null,
      };
      effects.push({
        type: 'emit_seeked',
        currentTimeMs: Math.floor(actualSec * 1000),
        seekToken: nextToken,
      });
      return { state: nextState, effects };
    }

    case 'TIME_UPDATE': {
      const curSec = Math.max(0, Number.isFinite(action.currentTimeSec) ? action.currentTimeSec : 0);
      const paused = action.paused !== undefined ? Boolean(action.paused) : !isPlayingState(state);
      let nextState = { ...state, currentTimeSec: curSec };

      // Clear stale pendingSeek if playback moved away without native seeked firing.
      if (nextState.pendingSeek && Math.abs(curSec - nextState.pendingSeek.targetSec) > 2.0) {
        nextState.pendingSeek = null;
      }

      if (nextState.isLive) {
        const liveSync = action.liveSyncPosition;
        const liveTarget =
          Number.isFinite(liveSync) && liveSync > 0 ? liveSync : nextState.durationSec;
        if (liveTarget > 0) {
          nextState.atLiveEdge = (liveTarget - curSec) < LIVE_EDGE_THRESHOLD_SEC;
        }
      }

      if (isZoomedState(nextState)) {
        if (!paused && !isScrubbingState(nextState) && curSec >= nextState.zoomEndSec) {
          if (!nextState.segmentAutoPaused) {
            const hasNext =
              nextState.activeLinkIndex >= 0 && nextState.activeLinkIndex < nextState.links.length - 1;
            if (nextState.segmentAutoplay && hasNext) {
              return reducePlayerState(nextState, { type: 'NEXT_SEGMENT' });
            }
            nextState.segmentAutoPaused = true;
            nextState.segmentNextReady = hasNext;
            nextState.playbackState = 'paused';
            nextState = transitionControls(nextState, state.controlsState, 'sync', effects);
            effects.push({ type: 'pause_video' });
            effects.push({
              type: 'show_status',
              message: hasNext
                ? 'Segment finished — press Play or Next for next link'
                : 'Segment finished — press Play to continue Full VOD',
              persist: false,
            });
          }
        } else if (curSec < nextState.zoomEndSec - 0.5) {
          nextState.segmentAutoPaused = false;
          nextState.segmentNextReady = false;
        }
      }

      return { state: nextState, effects };
    }

    case 'UPDATE_DURATION': {
      const dur = Number(action.durationSec);
      if (!Number.isFinite(dur) || dur <= 0) return { state, effects };
      let nextState = { ...state, durationSec: dur };
      if (isZoomedState(nextState)) {
        const bounds = computeZoomBounds(nextState.activeLink, dur);
        nextState = {
          ...nextState,
          zoomStartSec: bounds.start,
          zoomEndSec: bounds.end,
        };
      }
      return { state: nextState, effects };
    }

    case 'ENTER_SEGMENT_FOCUS': {
      const idx = state.links.findIndex((l) => l && l.id === action.linkId);
      if (idx < 0) return { state, effects };
      const link = state.links[idx];
      const bounds = computeZoomBounds(link, state.durationSec);
      let nextState = {
        ...state,
        mode: 'segment',
        activeLink: link,
        activeLinkIndex: idx,
        zoomStartSec: bounds.start,
        zoomEndSec: bounds.end,
        segmentAutoPaused: false,
        segmentNextReady: false,
      };
      effects.push({ type: 'sync_url', mode: 'segment', linkId: link.id });
      if (action.seekNow !== false) {
        nextState = applySeekTransition(nextState, bounds.start, effects);
      }
      if (action.play) {
        effects.push({ type: 'play_video' });
      }
      return { state: nextState, effects };
    }

    case 'EXIT_SEGMENT_FOCUS': {
      if (state.mode !== 'segment' && !state.activeLink) {
        return { state, effects };
      }
      const curSec =
        Number.isFinite(action.currentTimeSec) ? action.currentTimeSec : state.currentTimeSec;
      const nextState = {
        ...state,
        mode: 'full',
        activeLink: null,
        activeLinkIndex: -1,
        zoomStartSec: 0,
        zoomEndSec: 0,
        segmentAutoPaused: false,
        segmentNextReady: false,
      };
      effects.push({ type: 'sync_url', mode: 'full', timeSec: Math.max(0, Math.floor(curSec || 0)) });
      return { state: nextState, effects };
    }

    case 'NEXT_SEGMENT': {
      if (state.activeLinkIndex < 0 || state.activeLinkIndex >= state.links.length - 1) {
        return { state, effects };
      }
      const nextLink = state.links[state.activeLinkIndex + 1];
      return reducePlayerState(state, {
        type: 'ENTER_SEGMENT_FOCUS',
        linkId: nextLink.id,
        seekNow: true,
        play: true,
      });
    }

    case 'PREV_SEGMENT': {
      if (state.activeLinkIndex <= 0) {
        return { state, effects };
      }
      const prevLink = state.links[state.activeLinkIndex - 1];
      return reducePlayerState(state, {
        type: 'ENTER_SEGMENT_FOCUS',
        linkId: prevLink.id,
        seekNow: true,
        play: true,
      });
    }

    case 'SYNC_LINKS': {
      const nextLinks = Array.isArray(action.links) ? action.links.slice() : [];
      if (state.mode !== 'segment' || !state.activeLink) {
        return { state: { ...state, links: nextLinks }, effects };
      }
      const nextIdx = nextLinks.findIndex((l) => l && l.id === state.activeLink.id);
      if (nextIdx >= 0) {
        const updatedLink = nextLinks[nextIdx];
        const bounds = computeZoomBounds(updatedLink, state.durationSec);
        return {
          state: {
            ...state,
            links: nextLinks,
            activeLink: updatedLink,
            activeLinkIndex: nextIdx,
            zoomStartSec: bounds.start,
            zoomEndSec: bounds.end,
          },
          effects,
        };
      }
      // Active link was deleted via SSE: exit segment focus cleanly.
      const withLinks = { ...state, links: nextLinks };
      return reducePlayerState(withLinks, {
        type: 'EXIT_SEGMENT_FOCUS',
        currentTimeSec: action.currentTimeSec,
      });
    }

    case 'SET_SEGMENT_AUTOPLAY': {
      return {
        state: { ...state, segmentAutoplay: Boolean(action.enabled) },
        effects,
      };
    }

    case 'SET_LIVE_STATUS': {
      const nextLive = Boolean(action.isLive);
      return {
        state: {
          ...state,
          isLive: nextLive,
          atLiveEdge: nextLive ? state.atLiveEdge : false,
        },
        effects,
      };
    }

    case 'JUMP_TO_LIVE': {
      const liveSync = action.liveSyncPosition;
      const target =
        Number.isFinite(liveSync) && liveSync > 0 ? liveSync : state.durationSec;
      if (target <= 0) return { state, effects };
      let nextState = applySeekTransition({ ...state, atLiveEdge: true }, target, effects);
      effects.push({ type: 'play_video' });
      return { state: nextState, effects };
    }

    case 'POINTER_ACTIVITY': {
      const pointerState =
        action.pointerType === 'touch' ? state.pointerState : POINTER_STATE.INSIDE;
      const nextState = transitionControls(
        { ...state, pointerState },
        state.controlsState,
        'activity',
        effects,
      );
      return { state: nextState, effects };
    }

    case 'POINTER_LEAVE': {
      const nextState = transitionControls(
        { ...state, pointerState: POINTER_STATE.OUTSIDE },
        state.controlsState,
        'leave',
        effects,
      );
      return { state: nextState, effects };
    }

    case 'TOUCH_TAP_TOGGLE_CONTROLS': {
      const event = isControlsVisible(state) ? 'leave' : 'activity';
      const nextState = transitionControls(
        state,
        state.controlsState,
        event,
        effects,
      );
      return { state: nextState, effects };
    }

    case 'CONTROLS_FOCUS_IN': {
      const controlsHolds = addControlsHold(state.controlsHolds, CONTROLS_HOLD.FOCUS);
      const nextState = transitionControls(
        { ...state, controlsHolds },
        state.controlsState,
        'sync',
        effects,
      );
      return { state: nextState, effects };
    }

    case 'CONTROLS_FOCUS_OUT': {
      const controlsHolds = removeControlsHold(state.controlsHolds, CONTROLS_HOLD.FOCUS);
      if (controlsHolds === state.controlsHolds) return { state, effects };
      const nextState = transitionControls(
        { ...state, controlsHolds },
        state.controlsState,
        'sync',
        effects,
      );
      return { state: nextState, effects };
    }

    case 'SCRUB_START': {
      const controlsHolds = addControlsHold(state.controlsHolds, CONTROLS_HOLD.SCRUB);
      const nextState = transitionControls(
        { ...state, controlsHolds },
        state.controlsState,
        'sync',
        effects,
      );
      return { state: nextState, effects };
    }

    case 'SCRUB_END': {
      const controlsHolds = removeControlsHold(state.controlsHolds, CONTROLS_HOLD.SCRUB);
      if (controlsHolds === state.controlsHolds) return { state, effects };
      const nextState = transitionControls(
        { ...state, controlsHolds },
        state.controlsState,
        'sync',
        effects,
      );
      return { state: nextState, effects };
    }

    case 'CONTROLS_MENU_OPEN': {
      const controlsHolds = addControlsHold(state.controlsHolds, CONTROLS_HOLD.MENU);
      if (controlsHolds === state.controlsHolds) return { state, effects };
      const nextState = transitionControls(
        { ...state, controlsHolds },
        state.controlsState,
        'sync',
        effects,
      );
      return { state: nextState, effects };
    }

    case 'CONTROLS_MENU_CLOSE': {
      const controlsHolds = removeControlsHold(state.controlsHolds, CONTROLS_HOLD.MENU);
      if (controlsHolds === state.controlsHolds) return { state, effects };
      const nextState = transitionControls(
        { ...state, controlsHolds },
        state.controlsState,
        'sync',
        effects,
      );
      return { state: nextState, effects };
    }

    case 'IDLE_TIMEOUT': {
      const nextState = transitionControls(state, state.controlsState, 'timeout', effects);
      return { state: nextState, effects };
    }

    default:
      return { state, effects };
  }
}

export function createPlayerController(options = {}) {
  let state = createPlayerState(options);
  return {
    getState() {
      return state;
    },
    dispatch(action) {
      const result = reducePlayerState(state, action);
      state = result.state;
      return result;
    },
    resolveKey(keyEvent) {
      return resolveKeyAction(state, keyEvent);
    },
  };
}

export const VodPlayerCore = Object.freeze({
  SPEED_STEPS,
  DEFAULT_FRAME_RATE,
  IDLE_HIDE_DELAY_MS,
  LIVE_EDGE_THRESHOLD_SEC,
  NATIVE_SEEK_DEDUP_TOLERANCE_SEC,
  CONTROLS_STATE,
  POINTER_STATE,
  CONTROLS_HOLD,
  TEXT_INPUT_TYPES,
  formatTime,
  formatRemainingTime,
  formatDeepLinkTime,
  formatBitrate,
  computeForwardBufferSec,
  findLinkAt,
  isMutedAt,
  parseDeepLinkSeconds,
  computeZoomBounds,
  isZoomedState,
  isAtSegmentEnd,
  isPlayingState,
  isScrubbingState,
  hasControlsFocus,
  hasControlsMenuOpen,
  isControlsVisible,
  canAutoHideControls,
  computeInitialSeekTarget,
  clampSeekTarget,
  computeRelativeSeekTarget,
  computePercentSeekTarget,
  computeBoundarySeekTarget,
  stepPlaybackSpeed,
  shouldScrollPlayerIntoView,
  normalizeTargetInfo,
  isTextEntryTarget,
  isRangeInputTarget,
  isFormSpaceTarget,
  isScrubSliderTarget,
  isMenuItemTarget,
  shouldBlurAfterPointerInteraction,
  describeKeyEvent,
  resolveKeyAction,
  createPlayerState,
  reducePlayerState,
  createPlayerController,
});

if (typeof globalThis !== 'undefined') {
  globalThis.VodPlayerCore = VodPlayerCore;
}
