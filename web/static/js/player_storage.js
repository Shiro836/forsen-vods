// Safe localStorage helpers for player audio, speed, resume position, viewer curve, and autoplay.

const KEY_VOLUME = 'forsen_vods_volume';
const KEY_MUTED = 'forsen_vods_muted';
const KEY_SPEED = 'forsen_vods_speed';
const KEY_SEG_AUTOPLAY = 'forsen_vods_seg_autoplay';
const KEY_VIEWER_CURVE = 'forsen_vods_viewer_curve';
const KEY_TIME_REMAINING = 'forsen_vods_time_remaining';
const KEY_POS_PREFIX = 'forsen_vods_pos:';

function safeGet(key) {
  try {
    return localStorage.getItem(key);
  } catch {
    return null;
  }
}

function safeSet(key, value) {
  try {
    localStorage.setItem(key, String(value));
  } catch {
    // Ignore storage quota or privacy-mode errors
  }
}

function safeRemove(key) {
  try {
    localStorage.removeItem(key);
  } catch {
    // Ignore storage errors
  }
}

export function loadAudioPrefs() {
  let volume = 1;
  let muted = false;
  const rawVol = safeGet(KEY_VOLUME);
  if (rawVol !== null) {
    const v = Number(rawVol);
    if (Number.isFinite(v) && v >= 0 && v <= 1) {
      volume = v;
    }
  }
  if (safeGet(KEY_MUTED) === 'true') {
    muted = true;
  }
  return { volume, muted };
}

export function saveAudioPrefs(volume, muted, persistMuted = true) {
  safeSet(KEY_VOLUME, volume);
  if (persistMuted) {
    safeSet(KEY_MUTED, Boolean(muted));
  }
}

export function loadPlaybackSpeed() {
  const raw = safeGet(KEY_SPEED);
  if (raw === null) return 1;
  const n = Number(raw);
  return Number.isFinite(n) && n >= 0.25 && n <= 4 ? n : 1;
}

export function savePlaybackSpeed(rate) {
  const n = Number(rate);
  if (Number.isFinite(n) && n >= 0.25 && n <= 4) {
    safeSet(KEY_SPEED, n);
  }
}

export function loadResumePosition(archiveId, durationSec = 0) {
  if (!archiveId) return null;
  const raw = safeGet(KEY_POS_PREFIX + archiveId);
  if (raw === null) return null;
  const sec = Number(raw);
  if (!Number.isFinite(sec) || sec < 5) return null;
  if (durationSec > 0 && sec >= durationSec - 15) return null;
  return sec;
}

export function saveResumePosition(archiveId, currentSec, durationSec = 0) {
  if (!archiveId) return;
  const sec = Math.floor(Number(currentSec) || 0);
  if (sec < 5 || (durationSec > 0 && sec >= durationSec - 15)) {
    safeRemove(KEY_POS_PREFIX + archiveId);
    return;
  }
  safeSet(KEY_POS_PREFIX + archiveId, sec);
}

export function clearResumePosition(archiveId) {
  if (!archiveId) return;
  safeRemove(KEY_POS_PREFIX + archiveId);
}

export function loadSegmentAutoplay() {
  return safeGet(KEY_SEG_AUTOPLAY) === 'true';
}

export function saveSegmentAutoplay(enabled) {
  safeSet(KEY_SEG_AUTOPLAY, Boolean(enabled));
}

export function loadViewerCurvePref() {
  const raw = safeGet(KEY_VIEWER_CURVE);
  return raw === null ? true : raw === 'true';
}

export function saveViewerCurvePref(enabled) {
  safeSet(KEY_VIEWER_CURVE, Boolean(enabled));
}

export function loadShowRemainingTime() {
  return safeGet(KEY_TIME_REMAINING) === 'true';
}

export function saveShowRemainingTime(enabled) {
  safeSet(KEY_TIME_REMAINING, Boolean(enabled));
}
