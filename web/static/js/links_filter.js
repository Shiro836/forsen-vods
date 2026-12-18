// BAJ VODS /links unified filter bar & cascading popover controller.
// Works on full page loads and after HTMX sidebar tab swaps. Strict CSP safe.
(function () {
  'use strict';

  var supportsAnchor = typeof CSS !== 'undefined' && typeof CSS.supports === 'function' && CSS.supports('position-area: block-end');
  var supportsInvoker = typeof HTMLButtonElement !== 'undefined' && 'commandForElement' in HTMLButtonElement.prototype;
  var supportsFocusGroup = typeof HTMLElement !== 'undefined' && 'focusGroup' in HTMLElement.prototype;
  var canHover = window.matchMedia('(hover: hover)');

  var DURATION_LABELS = {
    short: 'Short (< 5m)',
    medium: 'Medium (5\u201320m)',
    long: 'Long (20m+)',
  };
  var KIND_LABELS = { youtube: 'YouTube', custom: 'Custom' };
  var SOURCE_LABELS = { auto: 'Auto', manual: 'Manual' };
  var SORT_LABELS = {
    date: 'Date',
    views: 'Views',
    watched: 'Watched',
    duration: 'Length',
    title: 'Title',
    channel: 'Channel',
  };

  function formatMinWatched(raw) {
    var sec = parseInt(raw, 10);
    if (!sec || sec <= 0) return '';
    return sec % 60 === 0 ? (sec / 60) + 'm+' : sec + 's+';
  }

  function formatDateRange(from, to) {
    if (from && to) return from === to ? from : from + ' \u2013 ' + to;
    if (from) return 'From ' + from;
    if (to) return 'Until ' + to;
    return '';
  }

  function formatISODate(d) {
    var y = d.getFullYear();
    var m = String(d.getMonth() + 1).padStart(2, '0');
    var day = String(d.getDate()).padStart(2, '0');
    return y + '-' + m + '-' + day;
  }

  function avatarInitial(name) {
    var s = (name || '').trim();
    if (!s) return '?';
    return Array.from(s)[0].toUpperCase();
  }

  function safeShowPopover(el, source) {
    if (!el || typeof el.showPopover !== 'function') return;
    if (el.matches(':popover-open')) return;
    try {
      el.showPopover(source ? { source: source } : undefined);
    } catch (_err) {
      try { el.showPopover(); } catch (_err2) { /* ignore */ }
    }
  }

  function safeHidePopover(el) {
    if (!el || typeof el.hidePopover !== 'function') return;
    if (!el.matches(':popover-open')) return;
    try { el.hidePopover(); } catch (_err) { /* ignore */ }
  }

  function positionFallback(popover, anchor) {
    if (supportsAnchor || !popover || !anchor) return;
    var aRect = anchor.getBoundingClientRect();
    var pRect = popover.getBoundingClientRect();
    var vw = window.innerWidth;
    var vh = window.innerHeight;
    var gap = 6;
    var isSide = popover.getAttribute('data-placement') === 'side';
    var alignEnd = popover.getAttribute('data-align') === 'end';

    var left, top;
    if (isSide && vw >= 640) {
      left = aRect.right + gap;
      if (left + pRect.width > vw - 8) {
        left = aRect.left - pRect.width - gap;
      }
      if (left < 8) {
        left = Math.max(8, Math.min(aRect.left + 12, vw - pRect.width - 8));
        top = aRect.bottom + gap;
      } else {
        top = aRect.top - 4;
      }
    } else if (alignEnd) {
      left = aRect.right - pRect.width;
      top = aRect.bottom + gap;
    } else {
      left = aRect.left;
      top = aRect.bottom + gap;
    }

    left = Math.max(8, Math.min(left, vw - pRect.width - 8));
    top = Math.max(8, Math.min(top, vh - pRect.height - 8));
    popover.style.left = left + 'px';
    popover.style.top = top + 'px';
  }

  function startBridge(submenu, event) {
    if (!canHover.matches || !submenu || !submenu.matches(':popover-open')) return;
    var rect = submenu.getBoundingClientRect();
    var isLeft = event.clientX < rect.left;
    if (!isLeft && event.clientX <= rect.right) return;
    submenu.style.setProperty('--pointer-x', (event.clientX - rect.left) + 'px');
    submenu.style.setProperty('--pointer-y', (event.clientY - rect.top) + 'px');
    submenu.dataset.bridge = '';
    var lastX = event.clientX;
    var timer;
    function stop() {
      clearTimeout(timer);
      submenu.removeEventListener('pointermove', extend);
      submenu.removeAttribute('data-bridge');
    }
    function extend(ev) {
      if (ev.target !== submenu || (isLeft ? ev.clientX < lastX : ev.clientX > lastX)) {
        stop();
        return;
      }
      lastX = ev.clientX;
      clearTimeout(timer);
      timer = setTimeout(stop, 300);
    }
    timer = setTimeout(stop, 300);
    submenu.addEventListener('pointermove', extend);
    submenu.addEventListener('toggle', stop, { once: true });
  }

  function initLinksFilter(root) {
    var scope = root && typeof root.querySelector === 'function' ? root : document;
    var wrap = scope.querySelector('#links-filter-wrap') || document.getElementById('links-filter-wrap');
    if (!wrap || wrap.dataset.lfbBound) return;
    wrap.dataset.lfbBound = '1';

    var form = wrap.querySelector('#links-filter-form');
    var searchInput = wrap.querySelector('#filter-links-q');
    var chipsEl = wrap.querySelector('#lfb-active-chips');
    var countEl = wrap.querySelector('#lfb-filters-count');
    var filtersBtn = wrap.querySelector('#lfb-filters-trigger');
    var filtersMenu = wrap.querySelector('#lfb-filters-menu');
    var sortBtn = wrap.querySelector('#lfb-sort-trigger');
    var sortMenu = wrap.querySelector('#lfb-sort-menu');
    var sortLabel = wrap.querySelector('#lfb-sort-label');
    var dirBtn = wrap.querySelector('#lfb-dir-toggle');
    var clearAllBtn = wrap.querySelector('#lfb-clear-all');
    var channelSub = wrap.querySelector('#lfb-sub-channel');
    var channelSearch = wrap.querySelector('#lfb-channel-search');
    var channelResults = wrap.querySelector('#lfb-channel-results');
    var dateFromInput = wrap.querySelector('#lfb-date-from');
    var dateToInput = wrap.querySelector('#lfb-date-to');
    var dateApplyBtn = wrap.querySelector('#lfb-date-apply');

    if (!form) return;

    // Remember selected channel avatar key across chip rebuilds.
    var channelAvatarKey = '';
    var existingAvatar = chipsEl && chipsEl.querySelector('[data-chip="channel"] img.lfb-chip-avatar');
    if (existingAvatar) {
      var src = existingAvatar.getAttribute('src') || '';
      if (src.indexOf('/media/') === 0) channelAvatarKey = src.slice('/media/'.length);
    }

    var channelsLoaded = false;
    var hoverTimer = null;

    function field(name) {
      return form.querySelector('input[name="' + name + '"]');
    }

    function val(name) {
      var el = field(name);
      return el ? (el.value || '').trim() : '';
    }

    function setVal(name, v) {
      var el = field(name);
      if (el) el.value = v || '';
    }

    function closeAllPopovers() {
      var subs = wrap.querySelectorAll('.lfb-sub-popover');
      for (var i = 0; i < subs.length; i++) safeHidePopover(subs[i]);
      safeHidePopover(filtersMenu);
      safeHidePopover(sortMenu);
    }

    function closeSiblingSubmenus(exceptId) {
      var subs = wrap.querySelectorAll('.lfb-sub-popover');
      for (var i = 0; i < subs.length; i++) {
        if (subs[i].id !== exceptId) safeHidePopover(subs[i]);
      }
    }

    function buildChip(key, label, value, subId, avatarKey) {
      var span = document.createElement('span');
      span.className = 'lfb-chip';
      span.setAttribute('data-chip', key);

      var editBtn = document.createElement('button');
      editBtn.type = 'button';
      editBtn.className = 'lfb-chip-edit';
      editBtn.setAttribute('data-open-sub', subId);
      editBtn.title = 'Change ' + (label || key) + ' filter';

      if (key === 'channel') {
        if (avatarKey) {
          var img = document.createElement('img');
          img.className = 'lfb-chip-avatar';
          img.src = '/media/' + avatarKey;
          img.width = 16;
          img.height = 16;
          img.alt = '';
          editBtn.appendChild(img);
        } else {
          var fb = document.createElement('span');
          fb.className = 'lfb-chip-avatar lfb-avatar-fallback';
          fb.setAttribute('aria-hidden', 'true');
          fb.textContent = avatarInitial(value);
          editBtn.appendChild(fb);
        }
      } else if (label) {
        var keySpan = document.createElement('span');
        keySpan.className = 'lfb-chip-key';
        keySpan.textContent = label;
        editBtn.appendChild(keySpan);
      }

      var valSpan = document.createElement('span');
      valSpan.className = 'lfb-chip-val';
      valSpan.textContent = value;
      editBtn.appendChild(valSpan);

      var rmBtn = document.createElement('button');
      rmBtn.type = 'button';
      rmBtn.className = 'lfb-chip-remove';
      rmBtn.setAttribute('data-filter-clear', key);
      rmBtn.setAttribute('aria-label', 'Remove ' + (label || key) + ' filter');
      rmBtn.textContent = '\u00d7';

      span.appendChild(editBtn);
      span.appendChild(rmBtn);
      return span;
    }

    function syncUI() {
      var ch = val('channel');
      var from = val('from');
      var to = val('to');
      var kind = val('kind');
      var source = val('source');
      var duration = val('duration');
      var minWatched = val('min_watched');
      var q = searchInput ? (searchInput.value || '').trim() : '';
      var sort = val('sort') || 'date';
      var dir = val('dir') === 'asc' ? 'asc' : 'desc';

      var chips = [];
      if (ch) chips.push(buildChip('channel', '', ch, 'lfb-sub-channel', channelAvatarKey));
      var dr = formatDateRange(from, to);
      if (dr) chips.push(buildChip('date', 'Date', dr, 'lfb-sub-date', ''));
      if (kind && KIND_LABELS[kind]) chips.push(buildChip('kind', 'Type', KIND_LABELS[kind], 'lfb-sub-kind', ''));
      if (source && SOURCE_LABELS[source]) chips.push(buildChip('source', 'Source', SOURCE_LABELS[source], 'lfb-sub-source', ''));
      if (duration && DURATION_LABELS[duration]) chips.push(buildChip('duration', 'Length', DURATION_LABELS[duration], 'lfb-sub-duration', ''));
      var mw = formatMinWatched(minWatched);
      if (mw) chips.push(buildChip('min_watched', 'Watched', mw, 'lfb-sub-watched', ''));

      if (chipsEl) {
        chipsEl.replaceChildren.apply(chipsEl, chips);
      }

      if (countEl) {
        countEl.textContent = String(chips.length);
        countEl.hidden = chips.length === 0;
      }
      if (filtersBtn) {
        filtersBtn.classList.toggle('has-active', chips.length > 0);
      }
      if (clearAllBtn) {
        clearAllBtn.hidden = chips.length === 0 && !q;
      }

      // Sync category active dots.
      var activeMap = {
        channel: !!ch,
        date: !!(from || to),
        kind: !!kind,
        source: !!source,
        duration: !!duration,
        min_watched: !!mw,
      };
      wrap.querySelectorAll('.lfb-menu-item[data-cat]').forEach(function (btn) {
        var cat = btn.getAttribute('data-cat');
        var isAct = !!activeMap[cat];
        btn.classList.toggle('is-active', isAct);
        var dot = btn.querySelector('.lfb-item-dot');
        if (dot) dot.hidden = !isAct;
      });

      // Sync radio states for filter options.
      wrap.querySelectorAll('[data-filter-set]').forEach(function (btn) {
        var k = btn.getAttribute('data-filter-set');
        var v = btn.getAttribute('data-value') || '';
        if (k === 'channel') return;
        var cur = val(k);
        btn.setAttribute('aria-checked', cur === v ? 'true' : 'false');
      });

      // Sync date inputs inside submenu.
      if (dateFromInput && dateFromInput.value !== from) dateFromInput.value = from;
      if (dateToInput && dateToInput.value !== to) dateToInput.value = to;

      // Sync sort label & radios.
      if (sortLabel) sortLabel.textContent = SORT_LABELS[sort] || 'Date';
      wrap.querySelectorAll('[data-sort-set]').forEach(function (btn) {
        btn.setAttribute('aria-checked', btn.getAttribute('data-sort-set') === sort ? 'true' : 'false');
      });

      // Sync direction toggle (SVGElement requires toggleAttribute, not .hidden).
      if (dirBtn) {
        dirBtn.setAttribute('data-dir', dir);
        dirBtn.title = dir === 'asc' ? 'Ascending (click to reverse)' : 'Descending (click to reverse)';
        dirBtn.setAttribute('aria-label', dir === 'asc' ? 'Sort ascending' : 'Sort descending');
        var descIcon = dirBtn.querySelector('.lfb-dir-icon-desc');
        var ascIcon = dirBtn.querySelector('.lfb-dir-icon-asc');
        if (descIcon) descIcon.toggleAttribute('hidden', dir === 'asc');
        if (ascIcon) ascIcon.toggleAttribute('hidden', dir !== 'asc');
      }
    }

    function applyFilters() {
      syncUI();
      if (window.htmx) {
        window.htmx.trigger(form, 'lfb:apply');
      } else {
        form.submit();
      }
    }

    function loadChannels() {
      if (!channelResults || !window.htmx) return;
      var cq = channelSearch ? (channelSearch.value || '').trim() : '';
      var ch = val('channel');
      var params = new URLSearchParams();
      if (cq) params.set('channel_q', cq);
      if (ch) params.set('channel', ch);
      var url = '/links/partials/channels' + (params.toString() ? '?' + params.toString() : '');
      window.htmx.ajax('GET', url, { target: channelResults, swap: 'innerHTML' });
      channelsLoaded = true;
    }

    // Keep URLs clean by stripping empty and default filter params before HTMX GET /links.
    form.addEventListener('htmx:configRequest', function (evt) {
      var p = evt.detail.parameters;
      if (!p) return;
      ['q', 'channel', 'from', 'to', 'kind', 'source', 'duration', 'min_watched'].forEach(function (k) {
        if (p[k] === '' || p[k] === null || p[k] === undefined || (k === 'min_watched' && p[k] === '0')) {
          delete p[k];
        }
      });
      if (p.sort === 'date') delete p.sort;
      if (p.dir === 'desc' || p.dir === '') delete p.dir;
    });

    // Popover toggle handlers: aria-expanded + anchor fallback + channel lazy load.
    wrap.querySelectorAll('.lfb-popover').forEach(function (pop) {
      pop.addEventListener('toggle', function (evt) {
        var isOpen = evt.newState === 'open';
        var anchorId = pop.getAttribute('data-anchor');
        var anchor = anchorId ? document.getElementById(anchorId) : null;
        if (anchor) {
          anchor.setAttribute('aria-expanded', isOpen ? 'true' : 'false');
          anchor.classList.toggle('is-open', isOpen);
        }
        if (isOpen) {
          if (pop.classList.contains('lfb-sub-popover')) {
            closeSiblingSubmenus(pop.id);
          } else if (pop === filtersMenu) {
            safeHidePopover(sortMenu);
          } else if (pop === sortMenu) {
            safeHidePopover(filtersMenu);
          }
          positionFallback(pop, anchor);
          if (pop === channelSub) {
            if (!channelsLoaded) loadChannels();
            if (channelSearch) {
              requestAnimationFrame(function () { channelSearch.focus({ preventScroll: true }); });
            }
          }
        }
      });
    });

    // Fallback toggle for browsers without Invoker Commands (commandfor).
    if (!supportsInvoker) {
      wrap.addEventListener('click', function (evt) {
        var trig = evt.target.closest('[data-popover-target], [data-sub-target]');
        if (!trig) return;
        var targetId = trig.getAttribute('data-popover-target') || trig.getAttribute('data-sub-target');
        var pop = document.getElementById(targetId);
        if (!pop) return;
        if (pop.matches(':popover-open')) {
          safeHidePopover(pop);
        } else {
          safeShowPopover(pop, trig);
        }
      });
    }

    // Hover preview for category submenus with safe-triangle bridge.
    if (canHover.matches) {
      wrap.querySelectorAll('.lfb-menu-item[data-sub-target]').forEach(function (btn) {
        var subId = btn.getAttribute('data-sub-target');
        var sub = document.getElementById(subId);
        if (!sub) return;
        btn.addEventListener('pointerenter', function (ev) {
          var hit = document.elementFromPoint(ev.clientX, ev.clientY);
          if (hit && !btn.contains(hit)) return;
          clearTimeout(hoverTimer);
          hoverTimer = setTimeout(function () {
            if (filtersMenu && filtersMenu.matches(':popover-open')) {
              safeShowPopover(sub, btn);
            }
          }, 70);
        });
        btn.addEventListener('pointerleave', function (ev) {
          clearTimeout(hoverTimer);
          if (sub.matches(':popover-open')) {
            startBridge(sub, ev);
          }
        });
      });
    }

    // Keyboard navigation (focusgroup fallback + submenu ArrowRight/ArrowLeft/Escape).
    if (!supportsFocusGroup) {
      wrap.querySelectorAll('[focusgroup~="menu"]').forEach(function (group) {
        group.setAttribute('role', 'menu');
        group.querySelectorAll('button:not([role])').forEach(function (item) {
          item.setAttribute('role', 'menuitem');
        });
        group.addEventListener('keydown', function (ev) {
          if (ev.key !== 'ArrowDown' && ev.key !== 'ArrowUp' && ev.key !== 'Home' && ev.key !== 'End') return;
          var items = Array.from(group.querySelectorAll('button')).filter(function (item) {
            return item.closest('[focusgroup]') === group && !item.disabled;
          });
          var cur = items.indexOf(document.activeElement);
          if (cur < 0 || items.length === 0) return;
          var next = ev.key === 'Home' ? 0 : ev.key === 'End' ? items.length - 1 :
            (cur + (ev.key === 'ArrowUp' ? -1 : 1) + items.length) % items.length;
          ev.preventDefault();
          ev.stopPropagation();
          items[next].focus({ preventScroll: true });
        }, true);
      });
    }

    wrap.addEventListener('keydown', function (ev) {
      var active = document.activeElement;
      if (ev.key === 'ArrowDown' && (active === filtersBtn || active === sortBtn)) {
        ev.preventDefault();
        var pop = active === filtersBtn ? filtersMenu : sortMenu;
        safeShowPopover(pop, active);
        var first = pop && pop.querySelector('button:not([disabled])');
        if (first) requestAnimationFrame(function () { first.focus({ preventScroll: true }); });
        return;
      }
      if (ev.key === 'ArrowRight' && active && active.matches('.lfb-menu-item[data-sub-target]')) {
        ev.preventDefault();
        var sub = document.getElementById(active.getAttribute('data-sub-target'));
        if (sub) {
          safeShowPopover(sub, active);
          var subFirst = sub.querySelector('input, button:not([disabled])');
          if (subFirst) requestAnimationFrame(function () { subFirst.focus({ preventScroll: true }); });
        }
        return;
      }
      if ((ev.key === 'ArrowLeft' || ev.key === 'Escape') && active) {
        var inSub = active.closest('.lfb-sub-popover');
        if (inSub && !(ev.key === 'ArrowLeft' && active.tagName === 'INPUT')) {
          ev.preventDefault();
          ev.stopPropagation();
          var anchorId = inSub.getAttribute('data-anchor');
          var anchor = anchorId ? document.getElementById(anchorId) : null;
          if (anchor) anchor.focus({ preventScroll: true });
          safeHidePopover(inSub);
        }
      }
    });

    // Delegated click actions inside wrap.
    wrap.addEventListener('click', function (evt) {
      var setBtn = evt.target.closest('[data-filter-set]');
      if (setBtn) {
        var k = setBtn.getAttribute('data-filter-set');
        var v = setBtn.getAttribute('data-value') || '';
        if (k === 'channel') {
          channelAvatarKey = setBtn.getAttribute('data-avatar') || '';
          channelsLoaded = false; // refresh checkmark next open
        }
        setVal(k, v);
        closeAllPopovers();
        applyFilters();
        return;
      }

      var clearBtn = evt.target.closest('[data-filter-clear]');
      if (clearBtn) {
        var ck = clearBtn.getAttribute('data-filter-clear');
        if (ck === 'date') {
          setVal('from', '');
          setVal('to', '');
        } else {
          if (ck === 'channel') {
            channelAvatarKey = '';
            channelsLoaded = false;
          }
          setVal(ck, '');
        }
        closeAllPopovers();
        applyFilters();
        return;
      }

      var editBtn = evt.target.closest('.lfb-chip-edit[data-open-sub]');
      if (editBtn) {
        var subId = editBtn.getAttribute('data-open-sub');
        var sub = document.getElementById(subId);
        safeShowPopover(filtersMenu, filtersBtn);
        if (sub) {
          var anchorId = sub.getAttribute('data-anchor');
          var anchor = anchorId ? document.getElementById(anchorId) : filtersBtn;
          requestAnimationFrame(function () { safeShowPopover(sub, anchor); });
        }
        return;
      }

      var presetBtn = evt.target.closest('[data-date-preset]');
      if (presetBtn) {
        var days = parseInt(presetBtn.getAttribute('data-date-preset'), 10) || 0;
        var now = new Date();
        var start = new Date(now.getFullYear(), now.getMonth(), now.getDate() - days);
        setVal('from', formatISODate(start));
        setVal('to', formatISODate(now));
        closeAllPopovers();
        applyFilters();
        return;
      }

      var sortSetBtn = evt.target.closest('[data-sort-set]');
      if (sortSetBtn) {
        var newSort = sortSetBtn.getAttribute('data-sort-set');
        setVal('sort', newSort);
        closeAllPopovers();
        applyFilters();
        return;
      }
    });

    if (dateApplyBtn) {
      dateApplyBtn.addEventListener('click', function () {
        setVal('from', dateFromInput ? dateFromInput.value : '');
        setVal('to', dateToInput ? dateToInput.value : '');
        closeAllPopovers();
        applyFilters();
      });
    }

    if (dirBtn) {
      dirBtn.addEventListener('click', function () {
        var next = val('dir') === 'asc' ? 'desc' : 'asc';
        setVal('dir', next);
        applyFilters();
      });
    }

    if (clearAllBtn) {
      clearAllBtn.addEventListener('click', function () {
        if (searchInput) searchInput.value = '';
        ['channel', 'from', 'to', 'kind', 'source', 'duration', 'min_watched'].forEach(function (k) {
          setVal(k, '');
        });
        channelAvatarKey = '';
        channelsLoaded = false;
        closeAllPopovers();
        applyFilters();
      });
    }

    if (searchInput) {
      searchInput.addEventListener('input', function () {
        if (clearAllBtn) {
          clearAllBtn.hidden = !searchInput.value.trim() && chipsEl && chipsEl.children.length === 0;
        }
      });
      searchInput.addEventListener('keydown', function (ev) {
        if (ev.key === 'Backspace' && searchInput.value === '' && chipsEl && chipsEl.lastElementChild) {
          var rm = chipsEl.lastElementChild.querySelector('.lfb-chip-remove');
          if (rm) rm.click();
        }
      });
    }

    // Re-sync after browser back/forward history navigation.
    syncUI();
  }

  if (document.readyState === 'loading') {
    document.addEventListener('DOMContentLoaded', function () { initLinksFilter(document); });
  } else {
    initLinksFilter(document);
  }
  document.addEventListener('htmx:afterSwap', function (evt) {
    var target = evt.detail && evt.detail.target ? evt.detail.target : (evt.target || document);
    initLinksFilter(target);
  });
})();
