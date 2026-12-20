// Shared watch-page utilities: VOD config reader, safe localStorage wrappers,
// timestamp formatters/parsers, and canonical custom event names.

export const VOD_EVENTS = Object.freeze({
  TIMEUPDATE: 'vod:timeupdate',
  SEEKED: 'vod:seeked',
  SEEKTO: 'vod:seekto',
  DURATIONCHANGE: 'vod:durationchange',
  TOGGLECHAT: 'vod:togglechat',
  OPENCLIP: 'vod:openclip',
  CLIPHOTKEY: 'vod:cliphotkey',
  EXITSEGMENTFOCUS: 'vod:exitsegmentfocus',
});

export function dispatchVodEvent(name, detail) {
  if (typeof window === 'undefined') return;
  window.dispatchEvent(new CustomEvent(name, detail === undefined ? undefined : { detail }));
}

export function readVodConfig(elementId = 'vod-config') {
  if (typeof document === 'undefined') return null;
  const el = document.getElementById(elementId);
  if (!el) return null;
  try {
    return JSON.parse(el.textContent || '{}');
  } catch {
    return null;
  }
}

export function safeStorageGet(key) {
  try {
    return localStorage.getItem(key);
  } catch {
    return null;
  }
}

export function safeStorageSet(key, value) {
  try {
    localStorage.setItem(key, String(value));
  } catch {
    // Ignore storage quota or privacy-mode errors
  }
}

export function safeStorageRemove(key) {
  try {
    localStorage.removeItem(key);
  } catch {
    // Ignore storage errors
  }
}

export function formatHMS(ms) {
  const totalSec = Math.max(0, Math.floor((Number.isFinite(ms) ? ms : 0) / 1000));
  const h = Math.floor(totalSec / 3600);
  const m = Math.floor((totalSec % 3600) / 60);
  const s = totalSec % 60;
  const pad = (n) => String(n).padStart(2, '0');
  return `${pad(h)}:${pad(m)}:${pad(s)}`;
}

export function formatCompactDuration(ms) {
  const totalSec = Math.max(0, Math.round((Number.isFinite(ms) ? ms : 0) / 1000));
  const h = Math.floor(totalSec / 3600);
  const m = Math.floor((totalSec % 3600) / 60);
  const s = totalSec % 60;
  if (h > 0) return `${h}h ${m}m ${s}s`;
  if (m > 0) return `${m}m ${String(s).padStart(2, '0')}s`;
  return `${s}s`;
}

export function parseTimeToMS(raw) {
  const s = (raw || '').trim();
  if (!s) return null;
  if (/^\d+(\.\d+)?$/.test(s)) {
    return Math.round(Number(s) * 1000);
  }
  const parts = s.split(':');
  if (parts.length < 2 || parts.length > 3) return null;
  const nums = parts.map((p) => Number(p));
  if (nums.some((n) => !Number.isFinite(n) || n < 0)) return null;
  if (parts.length === 3) {
    return Math.round((nums[0] * 3600 + nums[1] * 60 + nums[2]) * 1000);
  }
  return Math.round((nums[0] * 60 + nums[1]) * 1000);
}
