// Shared BAJ VODS unified filter bar & cascading popover controller.
// Driven declaratively by [data-filter-bar] markup. Strict CSP safe.
(function () {
  'use strict';

  var supportsAnchor = typeof CSS !== 'undefined' && typeof CSS.supports === 'function' && CSS.supports('position-area: block-end');
  var supportsInvoker = typeof HTMLButtonElement !== 'undefined' && 'commandForElement' in HTMLButtonElement.prototype;
  var supportsFocusGroup = typeof HTMLElement !== 'undefined' && 'focusGroup' in HTMLElement.prototype;
  var canHover = window.matchMedia('(hover: hover)');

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
    return s ? Array.from(s)[0].toUpperCase() : '?';
  }

  function safeShowPopover(el, source) {
    if (!el || typeof el.showPopover !== 'function' || el.matches(':popover-open')) return;
    try {
      el.showPopover(source ? { source: source } : undefined);
    } catch (_err) {
      try { el.showPopover(); } catch (_err2) { /* ignore */ }
    }
  }

  function safeHidePopover(el) {
    if (!el || typeof el.hidePopover !== 'function' || !el.matches(':popover-open')) return;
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
      if (left + pRect.width > vw - 8) left = aRect.left - pRect.width - gap;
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

    popover.style.left = Math.max(8, Math.min(left, vw - pRect.width - 8)) + 'px';
    popover.style.top = Math.max(8, Math.min(top, vh - pRect.height - 8)) + 'px';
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

  function initFilterBar(wrap) {
    if (!wrap || wrap.dataset.fbBound) return;
    wrap.dataset.fbBound = '1';

    var form = wrap.querySelector('form.lfb-bar');
    if (!form) return;

    var byRole = function (r) { return wrap.querySelector('[data-fb-role="' + r + '"]'); };
    var searchInput = byRole('search');
    var chipsEl = byRole('chips');
    var countEl = byRole('count');
    var filtersBtn = byRole('filters-trigger');
    var filtersMenu = byRole('filters-menu');
    var sortBtn = byRole('sort-trigger');
    var sortMenu = byRole('sort-menu');
    var sortLabel = byRole('sort-label');
    var dirBtn = byRole('dir-toggle');
    var clearAllBtn = byRole('clear-all');
    var dateFromInput = byRole('date-from');
    var dateToInput = byRole('date-to');
    var dateApplyBtn = byRole('date-apply');

    var defaultSort = form.dataset.defaultSort || 'date';
    var defaultDir = form.dataset.defaultDir || 'desc';
    var hoverTimer = null;

    function field(name) {
      return form.querySelector('input[type="hidden"][name="' + name + '"]');
    }

    function filterFields() {
      return Array.from(form.querySelectorAll('input[type="hidden"][data-chip-group]'));
    }

    function val(name) {
      var el = field(name);
      return el ? (el.value || '').trim() : '';
    }

    function setField(name, v, display, avatar, avatarShape) {
      var el = field(name);
      if (!el) return;
      el.value = v || '';
      if (display !== undefined) el.dataset.display = display || '';
      if (avatar !== undefined) el.dataset.avatar = avatar || '';
      if (avatarShape !== undefined) el.dataset.avatarShape = avatarShape || '';
    }

    function markPickerDirty(fieldName) {
      wrap.querySelectorAll('.lfb-sub-popover[data-list-field="' + fieldName + '"]').forEach(function (sub) {
        delete sub.dataset.loaded;
      });
    }

    function closeAllPopovers() {
      wrap.querySelectorAll('.lfb-sub-popover').forEach(safeHidePopover);
      safeHidePopover(filtersMenu);
      safeHidePopover(sortMenu);
    }

    function closeSiblingSubmenus(exceptId) {
      wrap.querySelectorAll('.lfb-sub-popover').forEach(function (sub) {
        if (sub.id !== exceptId) safeHidePopover(sub);
      });
    }

    function loadPicker(sub) {
      if (sub.dataset.loading === '1') return;
      var urlBase = sub.getAttribute('data-list-url');
      var param = sub.getAttribute('data-list-param');
      var fName = sub.getAttribute('data-list-field');
      var results = sub.querySelector('[data-fb-role="picker-results"]');
      if (!urlBase || !results || !window.htmx) return;
      var input = sub.querySelector('[data-fb-role="picker-search"]');
      var q = input ? (input.value || '').trim() : '';
      var cur = fName ? val(fName) : '';
      var params = new URLSearchParams();
      if (q && param) params.set(param, q);
      if (cur && fName) params.set(fName, cur);
      sub.dataset.loading = '1';
      Promise.resolve(window.htmx.ajax('GET', urlBase + (params.toString() ? '?' + params.toString() : ''), {
        target: results,
        swap: 'innerHTML',
      })).then(function () {
        sub.dataset.loaded = '1';
      }, function () {
        delete sub.dataset.loaded;
      }).finally(function () {
        delete sub.dataset.loading;
      });
    }

    function prefetchPickers() {
      wrap.querySelectorAll('.lfb-sub-popover[data-list-url]').forEach(function (sub) {
        if (!sub.dataset.loaded) loadPicker(sub);
      });
    }

    function buildChip(group, label, value, subId, avatar, avatarShape) {
      var isRect = avatarShape === 'rect';
      var span = document.createElement('span');
      span.className = 'lfb-chip';
      span.setAttribute('data-chip', group);

      var editBtn = document.createElement('button');
      editBtn.type = 'button';
      editBtn.className = 'lfb-chip-edit';
      editBtn.setAttribute('data-open-sub', subId);
      editBtn.title = 'Change ' + (label || group) + ' filter';

      if (!label) {
        if (avatar) {
          var img = document.createElement('img');
          img.className = 'lfb-chip-avatar' + (isRect ? ' lfb-chip-avatar-rect' : '');
          img.src = avatar;
          img.width = isRect ? 13 : 16;
          img.height = isRect ? 17 : 16;
          img.alt = '';
          editBtn.appendChild(img);
        } else {
          var fb = document.createElement('span');
          fb.className = 'lfb-chip-avatar' + (isRect ? ' lfb-chip-avatar-rect' : '') + ' lfb-avatar-fallback';
          fb.setAttribute('aria-hidden', 'true');
          fb.textContent = avatarInitial(value);
          editBtn.appendChild(fb);
        }
      } else {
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
      rmBtn.setAttribute('data-filter-clear', group);
      rmBtn.setAttribute('aria-label', 'Remove ' + (label || group) + ' filter');
      rmBtn.textContent = '\u00d7';

      span.appendChild(editBtn);
      span.appendChild(rmBtn);
      return span;
    }

    function syncUI() {
      var chips = [];
      var activeGroups = {};
      var dateAdded = false;

      filterFields().forEach(function (inp) {
        var group = inp.dataset.chipGroup;
        if (group === 'date') {
          if (dateAdded) return;
          dateAdded = true;
          var dr = formatDateRange(val('from'), val('to'));
          if (dr) {
            activeGroups.date = true;
            chips.push(buildChip('date', 'Date', dr, inp.dataset.chipSub || '', '', ''));
          }
          return;
        }
        var v = (inp.value || '').trim();
        if (!v) return;
        activeGroups[group] = true;
        var display = (inp.dataset.display || '').trim() || v;
        chips.push(buildChip(group, inp.dataset.chipLabel || '', display, inp.dataset.chipSub || '', inp.dataset.avatar || '', inp.dataset.avatarShape || ''));
      });

      if (chipsEl) chipsEl.replaceChildren.apply(chipsEl, chips);
      if (countEl) {
        countEl.textContent = String(chips.length);
        countEl.hidden = chips.length === 0;
      }
      if (filtersBtn) filtersBtn.classList.toggle('has-active', chips.length > 0);
      var q = searchInput ? (searchInput.value || '').trim() : '';
      if (clearAllBtn) clearAllBtn.hidden = chips.length === 0 && !q;

      wrap.querySelectorAll('.lfb-menu-item[data-cat]').forEach(function (btn) {
        var isAct = !!activeGroups[btn.getAttribute('data-cat')];
        btn.classList.toggle('is-active', isAct);
        var dot = btn.querySelector('.lfb-item-dot');
        if (dot) dot.hidden = !isAct;
      });

      wrap.querySelectorAll('.lfb-radio-item[data-filter-set]').forEach(function (btn) {
        var k = btn.getAttribute('data-filter-set');
        var v = btn.getAttribute('data-value') || '';
        btn.setAttribute('aria-checked', val(k) === v ? 'true' : 'false');
      });

      if (dateFromInput && dateFromInput.value !== val('from')) dateFromInput.value = val('from');
      if (dateToInput && dateToInput.value !== val('to')) dateToInput.value = val('to');

      var sort = val('sort') || defaultSort;
      var activeSortShort = sort;
      wrap.querySelectorAll('[data-sort-set]').forEach(function (btn) {
        var isSel = btn.getAttribute('data-sort-set') === sort;
        btn.setAttribute('aria-checked', isSel ? 'true' : 'false');
        if (isSel && btn.getAttribute('data-label')) activeSortShort = btn.getAttribute('data-label');
      });
      if (sortLabel) sortLabel.textContent = activeSortShort;

      var dir = val('dir') === 'asc' ? 'asc' : 'desc';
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
      if (filtersBtn) {
      filtersBtn.addEventListener('pointerenter', prefetchPickers, { passive: true });
      filtersBtn.addEventListener('focus', prefetchPickers);
    }

    syncUI();
      if (window.htmx) {
        window.htmx.trigger(form, 'lfb:apply');
      } else {
        form.submit();
      }
    }

    // Expose programmatic pick for external pills (e.g. clicking a game tag on a VOD card).
    wrap._fbPick = function (name, value, label, avatar, avatarShape) {
      if (!field(name)) return false;
      setField(name, value, label || value, avatar || '', avatarShape || field(name).dataset.avatarShape || '');
      markPickerDirty(name);
      closeAllPopovers();
      applyFilters();
      return true;
    };

    form.addEventListener('htmx:configRequest', function (evt) {
      var p = evt.detail.parameters;
      if (!p) return;
      Object.keys(p).forEach(function (k) {
        if (p[k] === '' || p[k] === null || p[k] === undefined || (k === 'min_watched' && p[k] === '0')) {
          delete p[k];
        }
      });
      if (p.sort === defaultSort) delete p.sort;
      if (p.dir === defaultDir) delete p.dir;
    });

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
            prefetchPickers();
          } else if (pop === sortMenu) {
            safeHidePopover(filtersMenu);
          }
          positionFallback(pop, anchor);
          if (pop.hasAttribute('data-list-url')) {
            if (!pop.dataset.loaded) loadPicker(pop);
            var inp = pop.querySelector('[data-fb-role="picker-search"]');
            if (inp) requestAnimationFrame(function () { inp.focus({ preventScroll: true }); });
          }
        }
      });
    });

    if (!supportsInvoker) {
      wrap.addEventListener('click', function (evt) {
        var trig = evt.target.closest('[data-popover-target], [data-sub-target]');
        if (!trig) return;
        var targetId = trig.getAttribute('data-popover-target') || trig.getAttribute('data-sub-target');
        var pop = document.getElementById(targetId);
        if (!pop) return;
        if (pop.matches(':popover-open')) safeHidePopover(pop);
        else safeShowPopover(pop, trig);
      });
    }

    if (canHover.matches) {
      wrap.querySelectorAll('.lfb-menu-item[data-sub-target]').forEach(function (btn) {
        var sub = document.getElementById(btn.getAttribute('data-sub-target'));
        if (!sub) return;
        btn.addEventListener('pointerenter', function (ev) {
          var hit = document.elementFromPoint(ev.clientX, ev.clientY);
          if (hit && !btn.contains(hit)) return;
          clearTimeout(hoverTimer);
          hoverTimer = setTimeout(function () {
            if (filtersMenu && filtersMenu.matches(':popover-open')) safeShowPopover(sub, btn);
          }, 70);
        });
        btn.addEventListener('pointerleave', function (ev) {
          clearTimeout(hoverTimer);
          if (sub.matches(':popover-open')) startBridge(sub, ev);
        });
      });
    }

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
          var anchor = document.getElementById(inSub.getAttribute('data-anchor'));
          if (anchor) anchor.focus({ preventScroll: true });
          safeHidePopover(inSub);
        }
      }
    });

    wrap.addEventListener('click', function (evt) {
      var setBtn = evt.target.closest('[data-filter-set]');
      if (setBtn) {
        var k = setBtn.getAttribute('data-filter-set');
        var v = setBtn.getAttribute('data-value') || '';
        var lbl = setBtn.getAttribute('data-label') || '';
        var av = setBtn.getAttribute('data-avatar');
        var shape = setBtn.getAttribute('data-avatar-shape');
        setField(k, v, lbl, av !== null ? av : undefined, shape !== null ? shape : undefined);
        markPickerDirty(k);
        closeAllPopovers();
        applyFilters();
        return;
      }

      var clearBtn = evt.target.closest('[data-filter-clear]');
      if (clearBtn) {
        var ck = clearBtn.getAttribute('data-filter-clear');
        if (ck === 'date') {
          setField('from', '', '', '', '');
          setField('to', '', '', '', '');
        } else {
          filterFields().forEach(function (inp) {
            if (inp.dataset.chipGroup === ck) {
              setField(inp.name, '', '', '', inp.dataset.avatarShape);
              markPickerDirty(inp.name);
            }
          });
        }
        closeAllPopovers();
        applyFilters();
        return;
      }

      var editBtn = evt.target.closest('.lfb-chip-edit[data-open-sub]');
      if (editBtn) {
        var sub = document.getElementById(editBtn.getAttribute('data-open-sub'));
        safeShowPopover(filtersMenu, filtersBtn);
        if (sub) {
          var anchor = document.getElementById(sub.getAttribute('data-anchor')) || filtersBtn;
          requestAnimationFrame(function () { safeShowPopover(sub, anchor); });
        }
        return;
      }

      var presetBtn = evt.target.closest('[data-date-preset]');
      if (presetBtn) {
        var days = parseInt(presetBtn.getAttribute('data-date-preset'), 10) || 0;
        var now = new Date();
        var start = new Date(now.getFullYear(), now.getMonth(), now.getDate() - days);
        setField('from', formatISODate(start));
        setField('to', formatISODate(now));
        closeAllPopovers();
        applyFilters();
        return;
      }

      var sortSetBtn = evt.target.closest('[data-sort-set]');
      if (sortSetBtn) {
        setField('sort', sortSetBtn.getAttribute('data-sort-set'));
        closeAllPopovers();
        applyFilters();
      }
    });

    if (dateApplyBtn) {
      dateApplyBtn.addEventListener('click', function () {
        setField('from', dateFromInput ? dateFromInput.value : '');
        setField('to', dateToInput ? dateToInput.value : '');
        closeAllPopovers();
        applyFilters();
      });
    }

    if (dirBtn) {
      dirBtn.addEventListener('click', function () {
        setField('dir', val('dir') === 'asc' ? 'desc' : 'asc');
        applyFilters();
      });
    }

    if (clearAllBtn) {
      clearAllBtn.addEventListener('click', function () {
        if (searchInput) searchInput.value = '';
        filterFields().forEach(function (inp) {
          setField(inp.name, '', '', '', inp.dataset.avatarShape);
          markPickerDirty(inp.name);
        });
        closeAllPopovers();
        applyFilters();
      });
    }

    if (searchInput) {
      searchInput.addEventListener('input', function () {
        if (clearAllBtn) clearAllBtn.hidden = !searchInput.value.trim() && chipsEl && chipsEl.children.length === 0;
      });
      searchInput.addEventListener('keydown', function (ev) {
        if (ev.key === 'Backspace' && searchInput.value === '' && chipsEl && chipsEl.lastElementChild) {
          var rm = chipsEl.lastElementChild.querySelector('.lfb-chip-remove');
          if (rm) rm.click();
        }
      });
    }

    if (filtersBtn) {
      filtersBtn.addEventListener('pointerenter', prefetchPickers, { passive: true });
      filtersBtn.addEventListener('focus', prefetchPickers);
    }

    syncUI();
  }

  function hydrate(root) {
    var scope = root && typeof root.querySelectorAll === 'function' ? root : document;
    if (scope.matches && scope.matches('[data-filter-bar]')) initFilterBar(scope);
    scope.querySelectorAll('[data-filter-bar]').forEach(initFilterBar);
  }

  // Intercept external [data-filter-pick] links (e.g. game pills on VOD cards) so the filter bar stays in sync.
  document.addEventListener('click', function (evt) {
    if (evt.metaKey || evt.ctrlKey || evt.shiftKey || evt.altKey || evt.button !== 0) return;
    var pill = evt.target.closest('[data-filter-pick]');
    if (!pill) return;
    var wrap = document.querySelector('[data-filter-bar]');
    if (!wrap || typeof wrap._fbPick !== 'function') return;
    var name = pill.getAttribute('data-filter-pick');
    var value = pill.getAttribute('data-value') || '';
    if (wrap._fbPick(name, value, pill.getAttribute('data-label') || value, pill.getAttribute('data-avatar') || '', pill.getAttribute('data-avatar-shape') || '')) {
      evt.preventDefault();
      window.scrollTo({ top: 0, behavior: 'smooth' });
    }
  });

  if (document.readyState === 'loading') {
    document.addEventListener('DOMContentLoaded', function () { hydrate(document); });
  } else {
    hydrate(document);
  }
  document.addEventListener('htmx:afterSwap', function () {
    hydrate(document);
  });
  document.addEventListener('htmx:afterSettle', function () {
    hydrate(document);
  });
})();
