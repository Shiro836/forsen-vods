(function () {
  'use strict';

  var STORAGE_KEY = 'color-scheme';
  var meta = document.querySelector('meta[name="color-scheme"]');

  function getSystemScheme() {
    return window.matchMedia('(prefers-color-scheme: dark)').matches ? 'dark' : 'light';
  }

  function getRenderedScheme() {
    var content = meta ? meta.content : 'light dark';
    if (content === 'light' || content === 'dark') {
      return content;
    }
    return getSystemScheme();
  }

  function syncButtonLabel() {
    var btn = document.getElementById('light_switch');
    if (!btn) return;
    var rendered = getRenderedScheme();
    btn.setAttribute('aria-label', rendered === 'dark' ? 'Switch to light theme' : 'Switch to dark theme');
  }

  function applyScheme(value, useTransition) {
    if (!meta) return;
    var update = function () {
      meta.content = value;
      syncButtonLabel();
    };
    var reduceMotion = window.matchMedia('(prefers-reduced-motion: reduce)').matches;
    if (useTransition && typeof document.startViewTransition === 'function' && !reduceMotion) {
      document.startViewTransition(update);
    } else {
      update();
    }
  }

  function toggleTheme() {
    var rendered = getRenderedScheme();
    var target = rendered === 'dark' ? 'light' : 'dark';
    var sys = getSystemScheme();

    if (target === sys) {
      try {
        localStorage.removeItem(STORAGE_KEY);
      } catch (_err) {
        // Still apply the scheme even when storage is unavailable.
      }
      applyScheme('light dark', true);
    } else {
      try {
        localStorage.setItem(STORAGE_KEY, target);
      } catch (_err) {
        // Still apply the scheme even when storage is unavailable.
      }
      applyScheme(target, true);
    }
  }

  function bindToggle() {
    var btn = document.getElementById('light_switch');
    if (btn) {
      btn.addEventListener('click', toggleTheme);
      syncButtonLabel();
    }
  }

  // Keep open tabs synchronized when the user changes theme elsewhere.
  window.addEventListener('storage', function (evt) {
    if (evt.key !== STORAGE_KEY && evt.key !== null) {
      return;
    }
    var val = evt.newValue;
    var next = val === 'light' || val === 'dark' ? val : 'light dark';
    applyScheme(next, false);
  });

  if (document.readyState === 'loading') {
    document.addEventListener('DOMContentLoaded', bindToggle);
  } else {
    bindToggle();
  }
})();
