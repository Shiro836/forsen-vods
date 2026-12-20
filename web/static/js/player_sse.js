// Shares the watch page's single HTMX-managed EventSource with player_segments.js
// and chat.js so neither opens a duplicate SSE connection.

let currentSource = null;
const listeners = new Set();

function isSourceClosed(source) {
  return !source || (typeof EventSource !== 'undefined' && source.readyState === EventSource.CLOSED);
}

if (typeof document !== 'undefined') {
  document.addEventListener('htmx:sseOpen', (evt) => {
    const source = evt.detail?.source;
    if (!source || isSourceClosed(source)) return;
    currentSource = source;
    for (const cb of listeners) {
      cb(source);
    }
  });

  const clearIfClosed = (evt) => {
    const source = evt.detail?.source;
    if (!currentSource) return;
    if (!source || source === currentSource) {
      if (evt.type === 'htmx:sseClose' || isSourceClosed(currentSource)) {
        currentSource = null;
      }
    }
  };
  document.addEventListener('htmx:sseClose', clearIfClosed);
  document.addEventListener('htmx:sseError', clearIfClosed);
}

export function getSharedSseSource() {
  if (isSourceClosed(currentSource)) {
    currentSource = null;
  }
  return currentSource;
}

export function onSharedSseOpen(cb) {
  listeners.add(cb);
  const src = getSharedSseSource();
  if (src) {
    cb(src);
  }
}
