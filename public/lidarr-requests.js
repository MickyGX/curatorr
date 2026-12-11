// Discover → Lidarr Requests: every open request, including failed ones and their errors,
// with Retry, Force search and Remove. Data comes from GET /api/music/lidarr/requests.
(function () {
  'use strict';

  var root = document.getElementById('lidarrRequestsRoot');
  if (!root || !window.CuratorrLidarr) return;
  var L = window.CuratorrLidarr;
  var esc = L.esc;
  var CSRF = root.getAttribute('data-csrf') || '';

  var FILTERS = {
    all: null,
    waiting: ['queued', 'waiting_quota', 'processing'],
    searching: ['searching', 'artist_added'],
    failed: ['failed'],
  };
  // Failed first, then waiting, then searching; newest first within each.
  var ORDER = { failed: 0, waiting_quota: 1, queued: 2, processing: 3, searching: 4, artist_added: 5, downloaded: 6 };

  var state = { requests: [], filter: 'all', selected: new Set(), busy: false, lidarrEnabled: true };
  var el = {
    list: document.getElementById('lidarrRequestsList'),
    status: document.getElementById('lidarrRequestsStatus'),
    filter: document.getElementById('lidarrRequestsFilter'),
    selection: document.getElementById('lidarrRequestsSelection'),
    retry: document.getElementById('lidarrRequestsRetry'),
    force: document.getElementById('lidarrRequestsForce'),
    remove: document.getElementById('lidarrRequestsRemove'),
    reload: document.getElementById('lidarrRequestsReload'),
  };

  function stateOf(request) {
    return (request.lidarr && request.lidarr.state) || 'queued';
  }

  function shown() {
    var states = FILTERS[state.filter];
    return state.requests
      .filter(function (request) { return !states || states.indexOf(stateOf(request)) !== -1; })
      .sort(function (a, b) {
        return (ORDER[stateOf(a)] || 9) - (ORDER[stateOf(b)] || 9)
          || Number(b.updatedAt || 0) - Number(a.updatedAt || 0);
      });
  }

  function selectedRequests() {
    return state.requests.filter(function (request) { return state.selected.has(Number(request.id)); });
  }

  function idsWith(flag) {
    return selectedRequests().filter(function (request) { return request.lidarr && request.lidarr[flag]; })
      .map(function (request) { return Number(request.id); });
  }

  function renderStatus() {
    var failed = state.requests.filter(function (r) { return stateOf(r) === 'failed'; }).length;
    var text = state.requests.length.toLocaleString() + ' open request' + (state.requests.length === 1 ? '' : 's');
    if (failed) text += ' · ' + failed.toLocaleString() + ' failed';
    el.status.textContent = text;
    var selected = selectedRequests().length;
    el.selection.textContent = selected ? selected.toLocaleString() + ' selected' : '';
    var retry = idsWith('canRetry').length;
    var force = idsWith('canForceSearch').length;
    var remove = idsWith('canRemove').length;
    var allowed = state.lidarrEnabled && !state.busy;
    el.retry.textContent = retry ? 'Retry ' + retry : 'Retry';
    el.force.textContent = force ? 'Force search ' + force : 'Force search';
    el.remove.textContent = remove ? 'Remove ' + remove : 'Remove';
    el.retry.disabled = !allowed || !retry;
    el.force.disabled = !allowed || !force;
    el.remove.disabled = state.busy || !remove;
  }

  function renderItem(request) {
    var id = Number(request.id);
    var lidarr = request.lidarr || {};
    var album = lidarr.albumTitle || request.albumTitle || (request.detail && request.detail.selectedAlbumTitle) || '';
    var source = request.sourceKind === 'automatic' ? 'Automatic' : 'Requested';
    var note = request.detail && request.detail.note ? request.detail.note : '';
    return '<div class="cur-lidarr-item" data-request-row="' + id + '">' +
      '<input type="checkbox" aria-label="Select request for ' + esc(request.artistName) + '" data-select-request="' + id + '"' + (state.selected.has(id) ? ' checked' : '') + ' />' +
      '<div><div class="cur-lidarr-item__title">' + esc(request.artistName || 'Unknown artist') + '</div>' +
        '<div class="cur-lidarr-item__sub">' + esc(source + (request.createdAt ? ' ' + L.relativeTime(request.createdAt) : '')) + '</div></div>' +
      '<div><div>' + (album ? esc(album) : '<span class="cur-lidarr-item__sub">Any album</span>') + '</div>' +
        (note ? '<div class="cur-lidarr-item__sub">' + esc(note) + '</div>' : '') + '</div>' +
      '<div class="cur-lidarr-status-cell">' + L.badge(lidarr) + L.detailLine(lidarr) + '</div>' +
      '<div class="cur-lidarr-actions">' + L.actionButtons(lidarr, { allowRemove: true, disabled: !state.lidarrEnabled }) + '</div>' +
    '</div>';
  }

  function render() {
    var list = shown();
    if (!state.requests.length) {
      el.list.innerHTML = '<div class="cur-lidarr-empty">No open Lidarr requests.</div>';
    } else if (!list.length) {
      el.list.innerHTML = '<div class="cur-lidarr-empty">No requests match this filter.</div>';
    } else {
      el.list.innerHTML = list.map(renderItem).join('');
    }
    renderStatus();
  }

  function load() {
    return fetch('/api/music/lidarr/requests')
      .then(function (res) { return res.json(); })
      .then(function (data) {
        if (!data.ok) throw new Error(data.error || 'Could not load Lidarr requests.');
        state.lidarrEnabled = data.lidarrEnabled !== false;
        state.requests = Array.isArray(data.queued) ? data.queued : [];
        var known = new Set(state.requests.map(function (r) { return Number(r.id); }));
        state.selected.forEach(function (id) { if (!known.has(id)) state.selected.delete(id); });
        render();
      })
      .catch(function (err) {
        el.list.innerHTML = '<div class="cur-lidarr-empty">' + esc(err.message) + '</div>';
      });
  }

  function bulk(button, action, ids) {
    if (!ids.length || state.busy) return;
    var go = function () {
      state.busy = true;
      renderStatus();
      L.runBulk(ids, action, CSRF).then(function (data) {
        if (window.CuratorrUI) window.CuratorrUI.toast(data.message || 'Done.', { type: data.failed ? 'error' : 'success' });
        ids.forEach(function (id) { state.selected.delete(id); });
      }).catch(function (err) {
        if (window.CuratorrUI) window.CuratorrUI.toast(err.message, { type: 'error' });
      }).then(function () {
        state.busy = false;
        load();
      });
    };
    if (action === 'remove' && window.CuratorrUI) {
      window.CuratorrUI.confirm('Remove ' + ids.length + ' Lidarr request' + (ids.length === 1 ? '' : 's') + ' from Curatorr? Lidarr itself is not changed.', { confirmLabel: 'Remove', danger: true })
        .then(function (ok) { if (ok) go(); });
    } else {
      go();
    }
  }

  el.list.addEventListener('change', function (event) {
    var target = event.target;
    if (!target.matches('[data-select-request]')) return;
    var id = Number(target.getAttribute('data-select-request'));
    if (target.checked) state.selected.add(id); else state.selected.delete(id);
    renderStatus();
  });

  L.bindActions(el.list, CSRF, function () { load(); });

  el.filter.addEventListener('click', function (event) {
    var button = event.target.closest('[data-filter]');
    if (!button) return;
    state.filter = button.getAttribute('data-filter') || 'all';
    el.filter.querySelectorAll('[data-filter]').forEach(function (b) {
      b.setAttribute('aria-pressed', b === button ? 'true' : 'false');
    });
    render();
  });

  el.retry.addEventListener('click', function () { bulk(el.retry, 'retry', idsWith('canRetry')); });
  el.force.addEventListener('click', function () { bulk(el.force, 'force-search', idsWith('canForceSearch')); });
  el.remove.addEventListener('click', function () { bulk(el.remove, 'remove', idsWith('canRemove')); });
  el.reload.addEventListener('click', function () { load(); });

  load();
})();
