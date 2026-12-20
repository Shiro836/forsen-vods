// Consolidated BAJ VODS shell helpers:
//   1. Cookie-backed color-scheme toggle with compositor startViewTransition
//   2. Local timezone <time datetime="..." data-fmt="..."> formatting
//   3. CSP-safe VOD poster fallback (including eager broken-image sweep)
(function () {
  'use strict';

  // --- 1. Theme toggle (SSR cookie + View Transitions) ---
  var THEME_COOKIE = 'theme';
  var metaColorScheme = document.querySelector('meta[name="color-scheme"]');

  function getSystemScheme() {
    return window.matchMedia('(prefers-color-scheme: dark)').matches ? 'dark' : 'light';
  }

  function getRenderedScheme() {
    var content = metaColorScheme ? metaColorScheme.content : 'light dark';
    if (content === 'light' || content === 'dark') {
      return content;
    }
    return getSystemScheme();
  }

  function setThemeCookie(val) {
    if (val === 'light' || val === 'dark') {
      document.cookie = THEME_COOKIE + '=' + val + '; max-age=31536000; path=/; SameSite=Lax';
    } else {
      document.cookie = THEME_COOKIE + '=; max-age=0; path=/; SameSite=Lax';
    }
  }

  function applyScheme(value, useTransition) {
    if (!metaColorScheme) return;
    var update = function () {
      metaColorScheme.content = value;
    };
    var reduceMotion = window.matchMedia('(prefers-reduced-motion: reduce)').matches;
    if (useTransition && typeof document.startViewTransition === 'function' && !reduceMotion) {
      document.startViewTransition(update);
    } else {
      update();
    }
  }

  function syncGrafanaTheme(scheme, root) {
    if (scheme !== 'light' && scheme !== 'dark') return;
    var scope = root && typeof root.querySelectorAll === 'function' ? root : document;
    var frames = scope.querySelectorAll('iframe#grafana-metrics-frame, iframe[src*="/grafana/public-dashboards/"]');
    for (var i = 0; i < frames.length; i += 1) {
      var frame = frames[i];
      var rawSrc = frame.getAttribute('src');
      if (!rawSrc) continue;
      try {
        var u = new URL(rawSrc, window.location.href);
        if ((u.searchParams.get('theme') || 'dark') !== scheme) {
          u.searchParams.set('theme', scheme);
          frame.src = u.toString();
        }
      } catch (_err) {}
    }
    var links = scope.querySelectorAll('a[href*="/grafana/public-dashboards/"]');
    for (var j = 0; j < links.length; j += 1) {
      var link = links[j];
      var rawHref = link.getAttribute('href');
      if (!rawHref) continue;
      try {
        var lu = new URL(rawHref, window.location.href);
        if ((lu.searchParams.get('theme') || 'dark') !== scheme) {
          lu.searchParams.set('theme', scheme);
          link.href = lu.toString();
        }
      } catch (_err) {}
    }
  }

  function toggleTheme() {
    var rendered = getRenderedScheme();
    var target = rendered === 'dark' ? 'light' : 'dark';
    var sys = getSystemScheme();
    if (target === sys) {
      setThemeCookie('');
      applyScheme('light dark', true);
    } else {
      setThemeCookie(target);
      applyScheme(target, true);
    }
    syncGrafanaTheme(target, document);
  }

  var systemSchemeMedia = window.matchMedia('(prefers-color-scheme: dark)');
  if (typeof systemSchemeMedia.addEventListener === 'function') {
    systemSchemeMedia.addEventListener('change', function () {
      if (!metaColorScheme || metaColorScheme.content === 'light dark') {
        syncGrafanaTheme(getRenderedScheme(), document);
      }
    });
  }

  function bindThemeToggle() {
    var btn = document.getElementById('light_switch');
    if (btn && !btn.dataset.themeBound) {
      btn.dataset.themeBound = '1';
      btn.addEventListener('click', toggleTheme);
    }
  }

  // --- 2. Local timezone <time datetime="..." data-fmt="..."> formatting ---
  var timeFormatters = {};

  function getTimeFormatter(kind) {
    if (Object.prototype.hasOwnProperty.call(timeFormatters, kind)) {
      return timeFormatters[kind];
    }
    try {
      if (kind === 'date') {
        timeFormatters[kind] = new Intl.DateTimeFormat(undefined, {
          month: 'short',
          day: 'numeric',
          year: 'numeric',
        });
      } else if (kind === 'time') {
        timeFormatters[kind] = new Intl.DateTimeFormat(undefined, {
          hour: '2-digit',
          minute: '2-digit',
        });
      } else {
        timeFormatters[kind] = new Intl.DateTimeFormat(undefined, {
          month: 'short',
          day: 'numeric',
          year: 'numeric',
          hour: '2-digit',
          minute: '2-digit',
        });
      }
    } catch (_err) {
      timeFormatters[kind] = null;
    }
    return timeFormatters[kind];
  }

  function formatLocalTimes(root) {
    var scope = root && typeof root.querySelectorAll === 'function' ? root : document;
    var nodes = scope.querySelectorAll('time[datetime][data-fmt]');
    for (var i = 0; i < nodes.length; i += 1) {
      var el = nodes[i];
      var raw = el.getAttribute('datetime');
      if (!raw) continue;
      var parsed = new Date(raw);
      if (Number.isNaN(parsed.getTime())) continue;
      var fmt = getTimeFormatter(el.getAttribute('data-fmt') || 'datetime');
      if (!fmt) continue;
      el.textContent = fmt.format(parsed);
      if (!el.title) {
        el.title = parsed.toISOString().replace('T', ' ').replace(/\.\d+Z$/, ' UTC');
      }
    }
  }

  // --- 3. CSP-safe VOD poster fallback (poster.webp -> sprite_000.webp -> boxart) ---
  function applyPosterFallback(target) {
    if (!(target instanceof HTMLImageElement)) return;

    if (target.classList.contains('vod-thumb-poster')) {
      var fallbackSprite = target.getAttribute('data-fallback-sprite');
      if (fallbackSprite && target.getAttribute('src') !== fallbackSprite) {
        target.classList.remove('vod-thumb-poster');
        target.classList.add('vod-thumb-sprite');
        target.width = 1600;
        target.height = 900;
        target.src = fallbackSprite;
        return;
      }
    }

    if (target.classList.contains('vod-thumb-poster') || target.classList.contains('vod-thumb-sprite')) {
      var boxArt = target.getAttribute('data-fallback-boxart') || '';
      var placeholder = document.createElement('div');
      placeholder.className = 'vod-thumb-placeholder';
      if (boxArt) {
        var bg = document.createElement('img');
        bg.className = 'vod-thumb-boxart-bg';
        bg.src = boxArt;
        bg.alt = '';
        bg.width = 285;
        bg.height = 380;
        bg.loading = 'lazy';
        bg.decoding = 'async';
        placeholder.appendChild(bg);
      }
      target.replaceWith(placeholder);
    }
  }

  function scanBrokenPosters(root) {
    var scope = root && typeof root.querySelectorAll === 'function' ? root : document;
    var imgs = scope.querySelectorAll('img.vod-thumb-poster, img.vod-thumb-sprite');
    for (var i = 0; i < imgs.length; i += 1) {
      var img = imgs[i];
      if (img.complete && img.naturalWidth === 0) {
        applyPosterFallback(img);
      }
    }
  }

  document.addEventListener('error', function (evt) {
    applyPosterFallback(evt.target);
  }, true);

  function hydrate(root) {
    bindThemeToggle();
    syncGrafanaTheme(getRenderedScheme(), root);
    formatLocalTimes(root);
    scanBrokenPosters(root);
  }

  if (document.readyState === 'loading') {
    document.addEventListener('DOMContentLoaded', function () {
      hydrate(document);
    });
  } else {
    hydrate(document);
  }

  document.addEventListener('htmx:afterSwap', function (evt) {
    var target = evt.detail && evt.detail.target ? evt.detail.target : (evt.target || document);
    hydrate(target);
  });
})();
