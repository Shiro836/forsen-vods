// CSP-safe VOD poster fallback (zero inline onerror= attributes).
// Falls back from poster.webp -> sprite_000.webp -> boxart/gradient placeholder.
(function () {
  'use strict';

  function handleThumbError(evt) {
    var target = evt.target;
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

  document.addEventListener('error', handleThumbError, true);
})();
