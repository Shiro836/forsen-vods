// Safe localStorage helpers for player audio, speed, LRU-capped resume positions,
// viewer curve, and autoplay preferences.

import { safeStorageGet, safeStorageRemove, safeStorageSet } from './vod_shared.js';

const KEY_VOLUME = 'forsen_vods_volume';
const KEY_MUTED = 'forsen_vods_muted';
const KEY_SPEED = 'forsen_vods_speed';
const KEY_SEG_AUTOPLAY = 'forsen_vods_seg_autoplay';
const KEY_VIEWER_CURVE = 'forsen_vods_viewer_curve';
const KEY_TIME_REMAINING = 'forsen_vods_time_remaining';
const KEY_POS_PREFIX = 'forsen_vods_pos:';
const KEY_POS_INDEX = 'forsen_vods_pos_index';

export const MAX_RESUME_ENTRIES = 50;

function readResumeIndex() {
  const raw = safeStorageGet(KEY_POS_INDEX);
  if (!raw) return [];
  try {
    const parsed = JSON.parse(raw);
    if (!Array.isArray(parsed)) return [];
    return parsed.filter((id) => typeof id === 'string' && id.length > 0);
  } catch {
    return [];
  }
}

function writeResumeIndex(ids) {
  safeStorageSet(KEY_POS_INDEX, JSON.stringify(ids));
}

function listAllPosKeys() {
  const ids = [];
  try {
    for (let i = 0; i < localStorage.length; i += 1) {
      const k = localStorage.key(i);
      if (k && k.startsWith(KEY_POS_PREFIX)) {
        ids.push(k.slice(KEY_POS_PREFIX.length));
      }
    }
  } catch {
    // Ignore storage enumeration errors
  }
  return ids;
}

function touchResumeIndex(archiveId) {
  const existing = readResumeIndex();
  const seen = new Set(existing);
  // Pick up any legacy untracked keys once so old entries get pruned too.
  for (const id of listAllPosKeys()) {
    if (!seen.has(id)) {
      existing.unshift(id);
      seen.add(id);
    }
  }
  const filtered = existing.filter((id) => id !== archiveId);
  filtered.push(archiveId);
  while (filtered.length > MAX_RESUME_ENTRIES) {
    const evicted = filtered.shift();
    if (evicted) {
      safeStorageRemove(KEY_POS_PREFIX + evicted);
    }
  }
  writeResumeIndex(filtered);
}

function removeFromResumeIndex(archiveId) {
  const existing = readResumeIndex();
  if (existing.length === 0) return;
  const next = existing.filter((id) => id !== archiveId);
  if (next.length !== existing.length) {
    writeResumeIndex(next);
  }
}

export function loadAudioPrefs() {
  let volume = 1;
  let muted = false;
  const rawVol = safeStorageGet(KEY_VOLUME);
  if (rawVol !== null) {
    const v = Number(rawVol);
    if (Number.isFinite(v) && v >= 0 && v <= 1) {
      volume = v;
    }
  }
  if (safeStorageGet(KEY_MUTED) === 'true') {
    muted = true;
  }
  return { volume, muted };
}

export function saveAudioPrefs(volume, muted, persistMuted = true) {
  safeStorageSet(KEY_VOLUME, volume);
  if (persistMuted) {
    safeStorageSet(KEY_MUTED, Boolean(muted));
  }
}

export function loadPlaybackSpeed() {
  const raw = safeStorageGet(KEY_SPEED);
  if (raw === null) return 1;
  const n = Number(raw);
  return Number.isFinite(n) && n >= 0.25 && n <= 4 ? n : 1;
}

export function savePlaybackSpeed(rate) {
  const n = Number(rate);
  if (Number.isFinite(n) && n >= 0.25 && n <= 4) {
    safeStorageSet(KEY_SPEED, n);
  }
}

export function loadResumePosition(archiveId, durationSec = 0) {
  if (!archiveId) return null;
  const raw = safeStorageGet(KEY_POS_PREFIX + archiveId);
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
    clearResumePosition(archiveId);
    return;
  }
  safeStorageSet(KEY_POS_PREFIX + archiveId, sec);
  touchResumeIndex(archiveId);
}

export function clearResumePosition(archiveId) {
  if (!archiveId) return;
  safeStorageRemove(KEY_POS_PREFIX + archiveId);
  removeFromResumeIndex(archiveId);
}

export function loadSegmentAutoplay() {
  return safeStorageGet(KEY_SEG_AUTOPLAY) === 'true';
}

export function saveSegmentAutoplay(enabled) {
  safeStorageSet(KEY_SEG_AUTOPLAY, Boolean(enabled));
}

export function loadViewerCurvePref() {
  const raw = safeStorageGet(KEY_VIEWER_CURVE);
  return raw === null ? true : raw === 'true';
}

export function saveViewerCurvePref(enabled) {
  safeStorageSet(KEY_VIEWER_CURVE, Boolean(enabled));
}

export function loadShowRemainingTime() {
  return safeStorageGet(KEY_TIME_REMAINING) === 'true';
}

export function saveShowRemainingTime(enabled) {
  safeStorageSet(KEY_TIME_REMAINING, Boolean(enabled));
}
