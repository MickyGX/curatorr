// Missing Tracks page: every imported playlist's missing tracks with their Lidarr status,
// filters, and bulk Lidarr actions. Data comes from GET /api/music/missing-tracks.
(function () {
  'use strict';

  var root = document.getElementById('missingTracksRoot');
  if (!root || !window.CuratorrLidarr) return;
  var L = window.CuratorrLidarr;
  var esc = L.esc;
  var CSRF = root.getAttribute('data-csrf') || '';
  var LIDARR_CONFIGURED = root.getAttribute('data-lidarr-configured') === '1';
  var PAGE_SIZE = 300;

  var FILTER_STATES = {
    all: null,
    not_requested: ['not_requested'],
    waiting: ['queued', 'waiting_quota', 'processing'],
    searching: ['searching', 'artist_added'],
    failed: ['failed'],
    downloaded: ['downloaded'],
  };
  var SUMMARY = [
    ['not_requested', 'Not requested', ['not_requested']],
    ['waiting', 'Waiting', FILTER_STATES.waiting],
    ['searching', 'Searching', FILTER_STATES.searching],
    ['failed', 'Failed', ['failed']],
    ['downloaded', 'Downloaded', ['downloaded']],
  ];

  var state = {
    rows: [],
    playlists: [],
    counts: {},
    lidarrEnabled: false,
    filter: 'all',
    playlistKey: '',
    groupBy: 'artist',
    query: '',
    selected: new Set(),
    limit: PAGE_SIZE,
    busy: false,
  };

  var el = {
    list: document.getElementById('missingList'),
    summary: document.getElementById('missingSummary'),
    search: document.getElementById('missingSearch'),
    stateFilter: document.getElementById('missingStateFilter'),
    playlistFilter: document.getElementById('missingPlaylistFilter'),
    groupBy: document.getElementById('missingGroupBy'),
    selectShown: document.getElementById('missingSelectShown'),
    clear: document.getElementById('missingClearSelection'),
    selectionLabel: document.getElementById('missingSelectionLabel'),
    bulkQueue: document.getElementById('missingBulkQueue'),
    bulkRetry: document.getElementById('missingBulkRetry'),
    bulkForce: document.getElementById('missingBulkForce'),
    rematchAll: document.getElementById('missingRematchAll'),
    reload: document.getElementById('missingReload'),
    moreWrap: document.getElementById('missingMoreWrap'),
    more: document.getElementById('missingShowMore'),
    note: document.getElementById('missingLidarrNote'),
  };

  function toast(message, type) {
    if (window.CuratorrUI) window.CuratorrUI.toast(message, { type: type || 'info' });
  }

  function rowState(row) {
    return (row.lidarr && row.lidarr.state) || 'not_requested';
  }

  function filteredRows() {
    var states = FILTER_STATES[state.filter];
    var q = state.query.trim().toLowerCase();
    return state.rows.filter(function (row) {
      if (states && states.indexOf(rowState(row)) === -1) return false;
      if (state.playlistKey && row.playlistKey !== state.playlistKey) return false;
      if (!q) return true;
      return [row.title, row.lidarrArtist, row.artistName, row.albumTitle, row.playlistTitle]
        .some(function (value) { return String(value || '').toLowerCase().indexOf(q) !== -1; });
    });
  }

  function groupRows(rows) {
    var groups = new Map();
    rows.forEach(function (row) {
      var key = state.groupBy === 'playlist'
        ? (row.playlistTitle || row.playlistKey || 'Playlist')
        : (row.lidarrArtist || row.artistName || 'Unknown artist');
      if (!groups.has(key)) groups.set(key, []);
      groups.get(key).push(row);
    });
    return Array.from(groups.entries()).map(function (entry) { return { name: entry[0], rows: entry[1] }; })
      .sort(function (a, b) { return b.rows.length - a.rows.length || a.name.localeCompare(b.name); });
  }

  function selectedRows() {
    return state.rows.filter(function (row) { return state.selected.has(Number(row.id)); });
  }

  function uniqueRequestIds(rows, flag) {
    var ids = new Set();
    rows.forEach(function (row) {
      if (row.lidarr && row.lidarr.requestId && row.lidarr[flag]) ids.add(Number(row.lidarr.requestId));
    });
    return Array.from(ids);
  }

  function renderSummary() {
    var total = state.rows.length;
    var html = '<span class="cur-lidarr-badge cur-lidarr-badge--muted">' + total.toLocaleString() + ' missing in ' +
      state.playlists.length.toLocaleString() + ' playlist' + (state.playlists.length === 1 ? '' : 's') + '</span>';
    SUMMARY.forEach(function (entry) {
      var count = entry[2].reduce(function (sum, key) { return sum + Number(state.counts[key] || 0); }, 0);
      if (!count) return;
      html += ' ' + L.badge({ state: entry[2][0], label: entry[1] + ': ' + count.toLocaleString() });
    });
    el.summary.innerHTML = html;
  }

  function renderPlaylistOptions() {
    var current = state.playlistKey;
    el.playlistFilter.innerHTML = '<option value="">All playlists</option>' + state.playlists.map(function (playlist) {
      return '<option value="' + esc(playlist.playlistKey) + '"' + (playlist.playlistKey === current ? ' selected' : '') + '>' +
        esc(playlist.playlistTitle) + ' (' + Number(playlist.missingCount || 0).toLocaleString() + ')</option>';
    }).join('');
  }

  function renderBulkBar() {
    var rows = selectedRows();
    var queueable = rows.filter(function (row) { return row.lidarr && row.lidarr.canQueue; }).length;
    var retry = uniqueRequestIds(rows, 'canRetry').length;
    var force = uniqueRequestIds(rows, 'canForceSearch').length;
    var allowed = state.lidarrEnabled && !state.busy;
    el.selectionLabel.textContent = rows.length ? rows.length.toLocaleString() + ' selected' : '';
    el.bulkQueue.textContent = queueable ? 'Add ' + queueable.toLocaleString() + ' to Lidarr queue' : 'Add to Lidarr queue';
    el.bulkRetry.textContent = retry ? 'Retry ' + retry.toLocaleString() : 'Retry';
    el.bulkForce.textContent = force ? 'Force search ' + force.toLocaleString() : 'Force search';
    el.bulkQueue.disabled = !allowed || !queueable;
    el.bulkRetry.disabled = !allowed || !retry;
    el.bulkForce.disabled = !allowed || !force;
    el.rematchAll.disabled = state.busy || !state.rows.length;
  }

  function renderItem(row) {
    var id = Number(row.id);
    var checked = state.selected.has(id) ? ' checked' : '';
    var artist = row.lidarrArtist || row.artistName || 'Unknown artist';
    var secondary = state.groupBy === 'playlist' ? artist : row.playlistTitle;
    return '<div class="cur-lidarr-item" data-row-id="' + id + '">' +
      '<input type="checkbox" aria-label="Select ' + esc(row.title || 'track') + '" data-select-row="' + id + '"' + checked + ' />' +
      '<div><div class="cur-lidarr-item__title">' + esc(row.title || 'Untitled track') + '</div>' +
        '<div class="cur-lidarr-item__sub">' + esc(secondary || '') + '</div></div>' +
      '<div class="cur-lidarr-item__sub">' + (row.albumTitle ? esc(row.albumTitle) : '—') + '</div>' +
      '<div class="cur-lidarr-status-cell">' + L.badge(row.lidarr) + L.detailLine(row.lidarr) + '</div>' +
      '<div class="cur-lidarr-actions">' + L.actionButtons(row.lidarr, { disabled: !state.lidarrEnabled }) + '</div>' +
    '</div>';
  }

  function renderList() {
    var rows = filteredRows();
    if (!state.rows.length) {
      el.list.innerHTML = '<div class="cur-lidarr-empty">No missing tracks. Every track in your imported playlists is in your library.</div>';
      el.moreWrap.hidden = true;
      renderBulkBar();
      return;
    }
    if (!rows.length) {
      el.list.innerHTML = '<div class="cur-lidarr-empty">No missing tracks match these filters.</div>';
      el.moreWrap.hidden = true;
      renderBulkBar();
      return;
    }
    var shown = rows.slice(0, state.limit);
    var html = groupRows(shown).map(function (group) {
      var groupIds = group.rows.map(function (row) { return Number(row.id); });
      var allChecked = groupIds.every(function (id) { return state.selected.has(id); });
      return '<div class="cur-lidarr-group">' +
        '<div class="cur-lidarr-group__head">' +
          '<label class="cur-lidarr-group__title"><input type="checkbox" data-select-group="' + esc(groupIds.join(',')) + '"' + (allChecked ? ' checked' : '') + ' /> ' + esc(group.name) + '</label>' +
          '<span class="cur-lidarr-group__meta">' + group.rows.length.toLocaleString() + ' track' + (group.rows.length === 1 ? '' : 's') + '</span>' +
        '</div>' +
        group.rows.map(renderItem).join('') +
      '</div>';
    }).join('');
    el.list.innerHTML = html;
    el.moreWrap.hidden = rows.length <= state.limit;
    el.more.textContent = 'Show more (' + (rows.length - state.limit).toLocaleString() + ' remaining)';
    renderBulkBar();
  }

  function render() {
    renderSummary();
    renderList();
  }

  function load() {
    el.list.innerHTML = '<div class="cur-lidarr-empty">Loading missing tracks…</div>';
    return fetch('/api/music/missing-tracks')
      .then(function (res) { return res.json(); })
      .then(function (data) {
        if (!data.ok) throw new Error(data.error || 'Could not load missing tracks.');
        state.rows = Array.isArray(data.rows) ? data.rows : [];
        state.playlists = Array.isArray(data.playlists) ? data.playlists : [];
        state.counts = data.counts || {};
        state.lidarrEnabled = Boolean(data.lidarrEnabled);
        var known = new Set(state.rows.map(function (row) { return Number(row.id); }));
        state.selected.forEach(function (id) { if (!known.has(id)) state.selected.delete(id); });
        if (state.playlistKey && !state.playlists.some(function (p) { return p.playlistKey === state.playlistKey; })) state.playlistKey = '';
        el.note.hidden = state.lidarrEnabled;
        el.note.textContent = state.lidarrEnabled ? '' : (LIDARR_CONFIGURED
          ? 'Lidarr actions are not enabled for your account. Ask your admin to turn on Lidarr automation for your role.'
          : 'Lidarr is not set up, so tracks can only be rematched.');
        renderPlaylistOptions();
        render();
      })
      .catch(function (err) {
        el.list.innerHTML = '<div class="cur-lidarr-empty">' + esc(err.message) + '</div>';
      });
  }

  function runBusy(button, work) {
    if (state.busy) return;
    state.busy = true;
    if (button) button.disabled = true;
    renderBulkBar();
    return work().then(function (data) {
      if (data && data.message) toast(data.message, data.failed ? 'error' : 'success');
    }).catch(function (err) {
      toast(err.message, 'error');
    }).then(function () {
      state.busy = false;
      if (button) button.disabled = false;
      return load();
    });
  }

  // ── Events ────────────────────────────────────────────────────────────────

  el.list.addEventListener('change', function (event) {
    var target = event.target;
    if (target.matches('[data-select-row]')) {
      var id = Number(target.getAttribute('data-select-row'));
      if (target.checked) state.selected.add(id); else state.selected.delete(id);
      renderList();
    } else if (target.matches('[data-select-group]')) {
      String(target.getAttribute('data-select-group') || '').split(',').forEach(function (value) {
        var id = Number(value);
        if (!id) return;
        if (target.checked) state.selected.add(id); else state.selected.delete(id);
      });
      renderList();
    }
  });

  L.bindActions(el.list, CSRF, function () { load(); });

  el.search.addEventListener('input', function () {
    state.query = el.search.value || '';
    state.limit = PAGE_SIZE;
    renderList();
  });

  el.stateFilter.addEventListener('click', function (event) {
    var button = event.target.closest('[data-filter]');
    if (!button) return;
    state.filter = button.getAttribute('data-filter') || 'all';
    state.limit = PAGE_SIZE;
    el.stateFilter.querySelectorAll('[data-filter]').forEach(function (b) {
      b.setAttribute('aria-pressed', b === button ? 'true' : 'false');
    });
    renderList();
  });

  el.playlistFilter.addEventListener('change', function () {
    state.playlistKey = el.playlistFilter.value || '';
    state.limit = PAGE_SIZE;
    renderList();
  });

  el.groupBy.addEventListener('change', function () {
    state.groupBy = el.groupBy.value === 'playlist' ? 'playlist' : 'artist';
    renderList();
  });

  el.selectShown.addEventListener('click', function () {
    filteredRows().slice(0, state.limit).forEach(function (row) { state.selected.add(Number(row.id)); });
    renderList();
  });

  el.clear.addEventListener('click', function () {
    state.selected.clear();
    renderList();
  });

  el.more.addEventListener('click', function () {
    state.limit += PAGE_SIZE;
    renderList();
  });

  el.reload.addEventListener('click', function () { load(); });

  el.bulkQueue.addEventListener('click', function () {
    var rowIds = selectedRows().filter(function (row) { return row.lidarr && row.lidarr.canQueue; }).map(function (row) { return Number(row.id); });
    if (!rowIds.length) return;
    runBusy(el.bulkQueue, function () {
      return L.postJson('/api/music/missing-tracks/lidarr-queue', { rowIds: rowIds }, CSRF).then(function (data) {
        rowIds.forEach(function (id) { state.selected.delete(id); });
        return data;
      });
    });
  });

  el.bulkRetry.addEventListener('click', function () {
    var ids = uniqueRequestIds(selectedRows(), 'canRetry');
    if (ids.length) runBusy(el.bulkRetry, function () { return L.runBulk(ids, 'retry', CSRF); });
  });

  el.bulkForce.addEventListener('click', function () {
    var ids = uniqueRequestIds(selectedRows(), 'canForceSearch');
    if (ids.length) runBusy(el.bulkForce, function () { return L.runBulk(ids, 'force-search', CSRF); });
  });

  el.rematchAll.addEventListener('click', function () {
    runBusy(el.rematchAll, function () {
      toast('Looking for missing tracks in your library. This can take a while with many playlists.');
      return L.postJson('/api/music/missing-tracks/rematch', {}, CSRF);
    });
  });

  load();
})();
