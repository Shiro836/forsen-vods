// CSP-safe VOD poster fallback (zero inline onerror= attributes).
// Falls back from poster.webp -> sprite_000.webp -> boxart/gradient placeholder,
// including eager images that already failed before this deferred script ran.
(function () {
  'use strict';

  function applyFallback(target) {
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

  function scanBroken(root) {
    var scope = root && typeof root.querySelectorAll === 'function' ? root : document;
    var imgs = scope.querySelectorAll('img.vod-thumb-poster, img.vod-thumb-sprite');
    for (var i = 0; i < imgs.length; i++) {
      var img = imgs[i];
      if (img.complete && img.naturalWidth === 0) {
        applyFallback(img);
      }
    }
  }

  document.addEventListener('error', function (evt) {
    applyFallback(evt.target);
  }, true);

  if (document.readyState === 'loading') {
    document.addEventListener('DOMContentLoaded', function () {
      scanBroken(document);
    });
  } else {
    scanBroken(document);
  }

  document.addEventListener('htmx:afterSwap', function (evt) {
    scanBroken(evt.detail && evt.detail.target ? evt.detail.target : document);
  });
})();
