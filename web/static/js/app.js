// Consolidated BAJ VODS shell helpers:
//   1. Cookie-backed color-scheme toggle with compositor startViewTransition
//   2. Active sidebar tab syncing across HTMX in-place swaps & popstate
//   3. Local timezone <time datetime="..." data-fmt="..."> formatting
//   4. CSP-safe VOD poster fallback (including eager broken-image sweep)
//   5. Delegated /admin inline archive management wiring across HTMX swaps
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

  function syncThemeButtonLabel() {
    var btn = document.getElementById('light_switch');
    if (!btn) return;
    var rendered = getRenderedScheme();
    btn.setAttribute('aria-label', rendered === 'dark' ? 'Switch to light theme' : 'Switch to dark theme');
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
      syncThemeButtonLabel();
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
      setThemeCookie('');
      applyScheme('light dark', true);
    } else {
      setThemeCookie(target);
      applyScheme(target, true);
    }
  }

  function bindThemeToggle() {
    var btn = document.getElementById('light_switch');
    if (btn && !btn.dataset.themeBound) {
      btn.dataset.themeBound = '1';
      btn.addEventListener('click', toggleTheme);
      syncThemeButtonLabel();
    }
  }

  // --- 2. Active sidebar tab highlighting (HTMX in-place swaps + history) ---
  function updateActiveTab() {
    var tabs = document.querySelectorAll('#tabs [data-path]');
    if (!tabs.length) return;
    var curPath = window.location.pathname;
    var best = null;
    var bestLen = -1;
    for (var i = 0; i < tabs.length; i += 1) {
      var tab = tabs[i];
      var patterns = (tab.getAttribute('data-path') || '').split(',');
      for (var j = 0; j < patterns.length; j += 1) {
        var p = patterns[j].trim();
        if (!p) continue;
        var match = p === '/' ? curPath === '/' : (curPath === p || curPath.indexOf(p + '/') === 0);
        if (match && p.length > bestLen) {
          best = tab;
          bestLen = p.length;
        }
      }
    }
    for (var k = 0; k < tabs.length; k += 1) {
      var isActive = tabs[k] === best;
      tabs[k].classList.toggle('tab-active', isActive);
      if (isActive) {
        tabs[k].setAttribute('aria-current', 'page');
      } else {
        tabs[k].removeAttribute('aria-current');
      }
    }
  }

  // --- 3. Local timezone <time datetime="..." data-fmt="..."> formatting ---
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

  // --- 4. CSP-safe VOD poster fallback (poster.webp -> sprite_000.webp -> boxart) ---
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

  // --- 5. Admin inline archive management wiring (works after HTMX tab swaps too) ---
  function initAdminArchives(root) {
    var scope = root && typeof root.querySelector === 'function' ? root : document;
    var select = scope.querySelector('#manage-archive-id') || document.getElementById('manage-archive-id');
    if (!select) return;

    function syncEndpoints() {
      var id = (select.value || '').trim();
      var hasId = id.length > 0;
      var encId = encodeURIComponent(id);

      var titleForm = document.getElementById('admin-archive-title-form');
      var titleInput = document.getElementById('manage-archive-title');
      var btnTitle = document.getElementById('btn-manage-archive-title');
      var btnImportChat = document.getElementById('btn-manage-import-chat');
      var btnExtractLinks = document.getElementById('btn-manage-extract-links');
      var btnFullVodLinks = document.getElementById('btn-manage-extract-links-full');
      var btnDelete = document.getElementById('btn-manage-delete-archive');
      var linkView = document.getElementById('manage-archive-view-link');

      if (titleForm) {
        titleForm.setAttribute('action', hasId ? '/admin/archives/' + encId + '/title' : '#');
        titleForm.setAttribute('hx-post', hasId ? '/admin/archives/' + encId + '/title' : '');
        if (window.htmx) window.htmx.process(titleForm);
      }
      if (btnTitle) btnTitle.disabled = !hasId;
      if (titleInput) titleInput.disabled = !hasId;

      if (btnImportChat) {
        btnImportChat.disabled = !hasId;
        btnImportChat.setAttribute('hx-post', hasId ? '/admin/archives/' + encId + '/import-chat' : '');
        if (window.htmx) window.htmx.process(btnImportChat);
      }
      if (btnExtractLinks) {
        btnExtractLinks.disabled = !hasId;
        btnExtractLinks.setAttribute('hx-post', hasId ? '/admin/archives/' + encId + '/extract-links' : '');
        if (window.htmx) window.htmx.process(btnExtractLinks);
      }
      if (btnFullVodLinks) {
        btnFullVodLinks.disabled = !hasId;
        btnFullVodLinks.setAttribute('hx-post', hasId ? '/admin/archives/' + encId + '/extract-links' : '');
        if (window.htmx) window.htmx.process(btnFullVodLinks);
      }
      if (btnDelete) {
        btnDelete.disabled = !hasId;
        btnDelete.setAttribute('hx-post', hasId ? '/admin/archives/' + encId + '/delete' : '');
        if (window.htmx) window.htmx.process(btnDelete);
      }
      if (linkView) {
        if (hasId) {
          linkView.href = '/vod/' + encId;
          linkView.hidden = false;
        } else {
          linkView.href = '#';
          linkView.hidden = true;
        }
      }
    }

    if (!select.dataset.adminArchivesBound) {
      select.dataset.adminArchivesBound = '1';
      select.addEventListener('change', syncEndpoints);
    }
    syncEndpoints();
  }

  function hydrate(root) {
    bindThemeToggle();
    updateActiveTab();
    formatLocalTimes(root);
    scanBrokenPosters(root);
    initAdminArchives(root);
  }

  if (document.readyState === 'loading') {
    document.addEventListener('DOMContentLoaded', function () {
      hydrate(document);
    });
  } else {
    hydrate(document);
  }

  window.addEventListener('popstate', updateActiveTab);
  document.addEventListener('htmx:pushedIntoHistory', updateActiveTab);
  document.addEventListener('htmx:replacedInHistory', updateActiveTab);
  document.addEventListener('htmx:afterSwap', function (evt) {
    var target = evt.detail && evt.detail.target ? evt.detail.target : (evt.target || document);
    hydrate(target);
  });
})();
