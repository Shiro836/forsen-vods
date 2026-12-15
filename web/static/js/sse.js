(function () {
  'use strict';

  var boundSources = new WeakSet();
  var skippedContainers = new WeakSet();
  var pendingProgress = new Map();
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
    for (var i = 0; i < entries.length; i++) {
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
    // Clear first so consecutive announcements with similar text still trigger assistive tech.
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

  function bindEventSource(source) {
    if (!source || boundSources.has(source)) {
      return;
    }
    boundSources.add(source);

    source.addEventListener('job.progress', function (evt) {
      handleJobProgressMessage(evt.data);
    });

    source.addEventListener('job.status_changed', function (evt) {
      handleJobStatusMessage(evt.data);
    });
  }

  // Hook into HTMX SSE extension lifecycle to attach high-frequency progress handlers
  // directly to the managed EventSource without triggering full DOM swaps.
  document.addEventListener('htmx:sseOpen', function (evt) {
    var target = evt.target;
    var source = evt.detail && evt.detail.source;
    if (!source) {
      return;
    }
    if (target && target.matches && target.matches('[data-sse-job-progress]')) {
      bindEventSource(source);
    }
  });

  // Also support synthetic or HTMX-relayed htmx:sseMessage events.
  document.addEventListener('htmx:sseMessage', function (evt) {
    var detail = evt.detail;
    if (!detail) {
      return;
    }
    if (detail.type === 'job.progress') {
      handleJobProgressMessage(detail.data);
    } else if (detail.type === 'job.status_changed') {
      handleJobStatusMessage(detail.data);
    }
  });

  // Pause rendering-heavy updates for off-screen content-visibility: auto containers.
  // Use capture: true because contentvisibilityautostatechange does not bubble in all browsers.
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

  // Fallback for older browsers without content-visibility support.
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
          for (var i = 0; i < entries.length; i++) {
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
    for (var i = 0; i < panels.length; i++) {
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
  document.addEventListener('htmx:afterSwap', observeFallbackPanels);
})();
