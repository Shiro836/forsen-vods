(function () {
  'use strict';

  var boundSources = new WeakSet();
  var skippedContainers = new WeakSet();
  var pendingProgress = new Map();
  var recentClipStatuses = new Map();
  var MAX_RECENT_CLIP_STATUSES = 20;
  var flushScheduled = false;

  function cssEscape(val) {
    if (typeof CSS !== 'undefined' && typeof CSS.escape === 'function') {
      return CSS.escape(String(val));
    }
    return String(val).replace(/["\\]/g, '\\$&');
  }

  function safeParseJSON(raw) {
    if (typeof raw !== 'string' || raw.length === 0) {
      return null;
    }
    try {
      return JSON.parse(raw);
    } catch (_err) {
      return null;
    }
  }

  function recordClipStatus(rawData) {
    var payload = typeof rawData === 'string' ? safeParseJSON(rawData) : rawData;
    if (!payload || !payload.clip_id || !payload.status) {
      return;
    }
    var clipId = String(payload.clip_id);
    var status = String(payload.status);
    recentClipStatuses.delete(clipId);
    recentClipStatuses.set(clipId, status);
    while (recentClipStatuses.size > MAX_RECENT_CLIP_STATUSES) {
      var oldest = recentClipStatuses.keys().next().value;
      recentClipStatuses.delete(oldest);
    }
  }

  function reconcileSwappedClipCard(root) {
    if (!root || typeof window.htmx === 'undefined') return;
    var card = null;
    if (root.id === 'clip-status-card') {
      card = root;
    } else if (typeof root.querySelector === 'function') {
      card = root.querySelector('#clip-status-card');
    }
    if (!card) return;
    var clipId = card.getAttribute('data-clip-id');
    var status = card.getAttribute('data-clip-status');
    if (!clipId || (status !== 'queued' && status !== 'running')) {
      return;
    }
    var seenStatus = recentClipStatuses.get(clipId);
    if (seenStatus && seenStatus !== status) {
      window.htmx.ajax('GET', '/clips/' + encodeURIComponent(clipId), {
        target: card,
        swap: 'outerHTML',
      });
    }
  }

  function isElementSkipped(el) {
    if (document.hidden) {
      return true;
    }
    var cur = el;
    while (cur && cur.nodeType === 1) {
      if (skippedContainers.has(cur)) {
        return true;
      }
      cur = cur.parentElement;
    }
    return false;
  }

  function applyJobProgress(payload) {
    if (!payload || !payload.job_id || !payload.progress) {
      return;
    }
    var jobId = String(payload.job_id);
    var prog = payload.progress;
    var escapedId = cssEscape(jobId);

    var bar = document.querySelector('progress[data-job-progress="' + escapedId + '"]');
    if (!bar) {
      return;
    }

    if (isElementSkipped(bar)) {
      pendingProgress.set(jobId, payload);
      return;
    }

    var total = Number(prog.total) || 0;
    var current = Number(prog.current) || 0;
    var pct = Number(prog.pct) || 0;
    if (pct <= 0 && total > 0 && current > 0) {
      pct = Math.round((current * 100) / total);
    }
    if (pct < 0) pct = 0;
    if (pct > 100) pct = 100;

    var indeterminate = total <= 0 && pct <= 0;
    if (indeterminate) {
      bar.max = 100;
      bar.removeAttribute('value');
    } else if (total > 0) {
      bar.max = total;
      bar.value = Math.min(Math.max(current, 0), total);
    } else {
      bar.max = 100;
      bar.value = pct;
    }

    var pctEl = document.querySelector('[data-job-pct="' + escapedId + '"]');
    if (pctEl) {
      if (indeterminate) {
        pctEl.textContent = 'Working\u2026';
      } else if (total > 0) {
        pctEl.textContent = pct + '% (' + current + '/' + total + ')';
      } else {
        pctEl.textContent = pct + '%';
      }
    }

    var msgEl = document.querySelector('[data-job-msg="' + escapedId + '"]');
    if (msgEl && typeof prog.message === 'string') {
      msgEl.textContent = prog.message;
    }
  }

  function flushPendingProgress() {
    flushScheduled = false;
    if (document.hidden || pendingProgress.size === 0) {
      return;
    }
    var entries = Array.from(pendingProgress.entries());
    pendingProgress.clear();
    for (var i = 0; i < entries.length; i += 1) {
      applyJobProgress(entries[i][1]);
    }
  }

  function scheduleFlush() {
    if (flushScheduled || pendingProgress.size === 0) {
      return;
    }
    flushScheduled = true;
    if (typeof window.requestAnimationFrame === 'function') {
      window.requestAnimationFrame(flushPendingProgress);
    } else {
      window.setTimeout(flushPendingProgress, 16);
    }
  }

  function announceStatus(message) {
    var region = document.getElementById('sse-live-status');
    if (!region || !message) {
      return;
    }
    region.textContent = '';
    window.setTimeout(function () {
      region.textContent = message;
    }, 30);
  }

  function handleJobProgressMessage(rawData) {
    var payload = typeof rawData === 'string' ? safeParseJSON(rawData) : rawData;
    if (!payload || !payload.job_id) {
      return;
    }
    if (document.hidden) {
      pendingProgress.set(String(payload.job_id), payload);
      return;
    }
    applyJobProgress(payload);
  }

  function handleJobStatusMessage(rawData) {
    var payload = typeof rawData === 'string' ? safeParseJSON(rawData) : rawData;
    if (!payload || !payload.status) {
      return;
    }
    var name = payload.label || payload.job_type || 'Pipeline job';
    if (payload.status === 'completed') {
      announceStatus(name + ' completed.');
    } else if (payload.status === 'failed') {
      var suffix = payload.error ? ': ' + payload.error : '.';
      announceStatus(name + ' failed' + suffix);
    }
  }

  function bindEventSource(source, target) {
    if (!source || boundSources.has(source)) {
      return;
    }
    boundSources.add(source);

    source.addEventListener('clip.status_changed', function (evt) {
      recordClipStatus(evt.data);
    });

    if (target && target.matches && target.matches('[data-sse-job-progress]')) {
      source.addEventListener('job.progress', function (evt) {
        handleJobProgressMessage(evt.data);
      });

      source.addEventListener('job.status_changed', function (evt) {
        handleJobStatusMessage(evt.data);
      });
    }

    source.addEventListener('error', function () {
      window.dispatchEvent(new CustomEvent('baj:sse-error', { detail: { source: source } }));
    });
  }

  // Expose the page's single HTMX-managed EventSource so player.js & chat.js
  // can attach listeners directly without opening a second SSE connection.
  document.addEventListener('htmx:sseOpen', function (evt) {
    var target = evt.target;
    var source = evt.detail && evt.detail.source;
    if (!source) {
      return;
    }
    window.__bajSseSource = source;
    bindEventSource(source, target);
    window.dispatchEvent(new CustomEvent('baj:sse-open', { detail: { source: source, target: target } }));
  });

  document.addEventListener('htmx:sseError', function (evt) {
    var source = evt.detail && evt.detail.source;
    window.dispatchEvent(new CustomEvent('baj:sse-error', { detail: { source: source || window.__bajSseSource } }));
  });

  // Pause rendering-heavy updates for off-screen content-visibility: auto containers.
  document.addEventListener(
    'contentvisibilityautostatechange',
    function (event) {
      var target = event.target;
      if (!target || target.nodeType !== 1) {
        return;
      }
      if (event.skipped) {
        skippedContainers.add(target);
        target.classList.add('is-bg-paused');
      } else {
        skippedContainers.delete(target);
        target.classList.remove('is-bg-paused');
        scheduleFlush();
      }
    },
    { capture: true }
  );

  var fallbackObserver = null;
  function observeFallbackPanels() {
    if ('contentVisibility' in document.documentElement.style) {
      return;
    }
    if (typeof IntersectionObserver === 'undefined') {
      return;
    }
    if (!fallbackObserver) {
      fallbackObserver = new IntersectionObserver(
        function (entries) {
          for (var i = 0; i < entries.length; i += 1) {
            var entry = entries[i];
            if (entry.isIntersecting) {
              skippedContainers.delete(entry.target);
              entry.target.classList.remove('is-bg-paused');
              scheduleFlush();
            } else {
              skippedContainers.add(entry.target);
              entry.target.classList.add('is-bg-paused');
            }
          }
        },
        { rootMargin: '200px' }
      );
    }
    var panels = document.querySelectorAll('.batches-panel');
    for (var i = 0; i < panels.length; i += 1) {
      fallbackObserver.observe(panels[i]);
    }
  }

  document.addEventListener('visibilitychange', function () {
    document.documentElement.classList.toggle('is-tab-hidden', document.hidden);
    if (!document.hidden) {
      scheduleFlush();
    }
  });

  document.addEventListener('DOMContentLoaded', observeFallbackPanels);
  document.addEventListener('htmx:afterSwap', function (evt) {
    observeFallbackPanels();
    reconcileSwappedClipCard(evt.target);
  });
})();
