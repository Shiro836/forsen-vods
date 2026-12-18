// Shares the watch page's single HTMX-managed EventSource with player_segments.js
// and chat.js so neither opens a duplicate SSE connection.

let currentSource = null;
const listeners = new Set();

if (typeof document !== 'undefined') {
  document.addEventListener('htmx:sseOpen', (evt) => {
    const source = evt.detail?.source;
    if (!source) return;
    currentSource = source;
    for (const cb of listeners) {
      cb(source);
    }
  });
}

export function getSharedSseSource() {
  return currentSource;
}

export function onSharedSseOpen(cb) {
  listeners.add(cb);
  if (currentSource) {
    cb(currentSource);
  }
}
