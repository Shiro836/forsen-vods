// Wires inline archive management actions on /admin using the selected archive ID.
(function () {
  'use strict';

  function initAdminArchives() {
    var panel = document.getElementById('admin-archive-manage-panel');
    var select = document.getElementById('manage-archive-id');
    if (!panel || !select) return;

    var titleForm = document.getElementById('admin-archive-title-form');
    var titleInput = document.getElementById('manage-archive-title');
    var btnTitle = document.getElementById('btn-manage-archive-title');
    var btnImportChat = document.getElementById('btn-manage-import-chat');
    var btnExtractLinks = document.getElementById('btn-manage-extract-links');
    var btnFullVodLinks = document.getElementById('btn-manage-extract-links-full');
    var btnDelete = document.getElementById('btn-manage-delete-archive');
    var linkView = document.getElementById('manage-archive-view-link');

    function syncEndpoints() {
      var id = (select.value || '').trim();
      var hasId = id.length > 0;
      var encId = encodeURIComponent(id);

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

    select.addEventListener('change', syncEndpoints);
    document.addEventListener('htmx:afterSwap', function (evt) {
      if (evt.target === select) {
        syncEndpoints();
      }
    });
    syncEndpoints();
  }

  if (document.readyState === 'loading') {
    document.addEventListener('DOMContentLoaded', initAdminArchives);
  } else {
    initAdminArchives();
  }
})();
