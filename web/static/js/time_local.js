// Localize <time datetime="..." data-fmt="date|datetime|time"> elements using
// the viewer's browser timezone on initial load and after every HTMX swap.
(function () {
  'use strict';

  var formatters = {};

  function getFormatter(kind) {
    if (formatters[kind]) return formatters[kind];
    try {
      if (kind === 'date') {
        formatters[kind] = new Intl.DateTimeFormat(undefined, {
          month: 'short',
          day: 'numeric',
          year: 'numeric',
        });
      } else if (kind === 'time') {
        formatters[kind] = new Intl.DateTimeFormat(undefined, {
          hour: '2-digit',
          minute: '2-digit',
        });
      } else {
        formatters[kind] = new Intl.DateTimeFormat(undefined, {
          month: 'short',
          day: 'numeric',
          year: 'numeric',
          hour: '2-digit',
          minute: '2-digit',
        });
      }
    } catch (_err) {
      formatters[kind] = null;
    }
    return formatters[kind];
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
      var fmt = getFormatter(el.getAttribute('data-fmt') || 'datetime');
      if (!fmt) continue;
      el.textContent = fmt.format(parsed);
      if (!el.title) {
        el.title = parsed.toISOString().replace('T', ' ').replace(/\.\d+Z$/, ' UTC');
      }
    }
  }

  document.addEventListener('DOMContentLoaded', function () {
    formatLocalTimes(document);
  });

  document.addEventListener('htmx:afterSwap', function (evt) {
    formatLocalTimes(evt.target || document);
  });
})();
