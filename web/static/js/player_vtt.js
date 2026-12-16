// WebVTT sprite preview parser and binary-search cue lookup.

function parseVTTTimestamp(ts) {
  const parts = ts.trim().split(':');
  if (parts.length === 3) {
    return Number(parts[0]) * 3600 + Number(parts[1]) * 60 + Number(parts[2]);
  }
  if (parts.length === 2) {
    return Number(parts[0]) * 60 + Number(parts[1]);
  }
  return NaN;
}

export function parseWebVTT(vttText, baseUrl) {
  const cues = [];
  const lines = String(vttText || '').replace(/\r\n?/g, '\n').split('\n');
  let i = 0;
  while (i < lines.length) {
    const line = lines[i].trim();
    if (!line || line === 'WEBVTT' || line.startsWith('NOTE')) {
      i += 1;
      continue;
    }
    if (line.includes('-->')) {
      const [startRaw, endRaw] = line.split('-->');
      const start = parseVTTTimestamp(startRaw);
      const end = parseVTTTimestamp(endRaw.trim().split(/\s+/)[0]);
      i += 1;
      const payloadLines = [];
      while (i < lines.length && lines[i].trim() !== '') {
        payloadLines.push(lines[i].trim());
        i += 1;
      }
      const payload = payloadLines[0] || '';
      if (Number.isFinite(start) && Number.isFinite(end) && payload) {
        const [rawUrl, hash] = payload.split('#');
        let resolvedUrl = rawUrl;
        try {
          const origin = typeof window !== 'undefined' ? window.location.origin : 'https://vods.local';
          resolvedUrl = new URL(rawUrl, new URL(baseUrl || '/', origin)).pathname;
        } catch {
          // Keep rawUrl
        }
        let x = 0;
        let y = 0;
        let w = 160;
        let h = 90;
        if (hash && hash.startsWith('xywh=')) {
          const coords = hash.slice(5).split(',').map(Number);
          if (coords.length === 4 && coords.every(Number.isFinite)) {
            [x, y, w, h] = coords;
          }
        }
        cues.push({ start, end, url: resolvedUrl, x, y, w, h });
      }
      continue;
    }
    i += 1;
  }
  return cues;
}

export function findCueAt(cues, sec) {
  if (!Array.isArray(cues) || !cues.length) return null;
  let lo = 0;
  let hi = cues.length - 1;
  while (lo <= hi) {
    const mid = (lo + hi) >> 1;
    const c = cues[mid];
    if (sec < c.start) {
      hi = mid - 1;
    } else if (sec >= c.end) {
      lo = mid + 1;
    } else {
      return c;
    }
  }
  const clamped = Math.max(0, Math.min(cues.length - 1, hi));
  return cues[clamped] || null;
}
