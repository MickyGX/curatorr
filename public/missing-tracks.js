// Missing page: two tabs.
//   Missing Tracks  — every imported playlist's missing tracks with their Lidarr status
//                     (GET /api/music/missing-tracks).
//   Lidarr Requests — every open Lidarr request, including failed ones
//                     (GET /api/music/lidarr/requests).
// Both tables follow the layout of the Tracks and History tables.
(function () {
  'use strict';

  var root = document.getElementById('missingTracksRoot');
  if (!root || !window.CuratorrLidarr) return;
  var L = window.CuratorrLidarr;
  var esc = L.esc;
  var CSRF = root.getAttribute('data-csrf') || '';
  var LIDARR_CONFIGURED = root.getAttribute('data-lidarr-configured') === '1';
  var PAGE_SIZE = 300;

  // Status filter groups and the order rows sort in by status.
  var STATE_GROUPS = [
    ['not_requested', 'Not requested', ['not_requested']],
    ['waiting', 'Waiting', ['queued', 'waiting_quota', 'processing']],
    ['searching', 'Searching', ['searching', 'artist_added']],
    ['failed', 'Failed', ['failed']],
    ['downloaded', 'Downloaded', ['downloaded']],
  ];
  var STATE_ORDER = { failed: 0, waiting_quota: 1, queued: 2, processing: 3, searching: 4, artist_added: 5, downloaded: 6, not_requested: 7 };

  function toast(message, type) {
    if (window.CuratorrUI) window.CuratorrUI.toast(message, { type: type || 'info' });
  }
  function stateOf(item) { return (item.lidarr && item.lidarr.state) || 'not_requested'; }
  function text(value) { return String(value == null ? '' : value).toLowerCase(); }

  // ── Generic table controller ──────────────────────────────────────────────
  // config: { list, countLabel, search, stateFilter, selectAll, selectionLabel, head, idOf,
  //           searchText, sortValue, renderRow, groups, extraFilter, defaultSort, onSelection }
  function createTable(config) {
    var t = {
      items: [],
      selected: new Set(),
      query: '',
      stateFilter: 'all',
      sortKey: config.defaultSort || 'status',
      sortDir: 'asc',
      limit: PAGE_SIZE,
      busy: false,
    };

    t.visible = function () {
      var group = config.groups.find(function (g) { return g[0] === t.stateFilter; });
      var states = group ? group[2] : null;
      var q = t.query.trim().toLowerCase();
      var rows = t.items.filter(function (item) {
        if (states && states.indexOf(stateOf(item)) === -1) return false;
        if (config.extraFilter && !config.extraFilter(item)) return false;
        return !q || config.searchText(item).indexOf(q) !== -1;
      });
      var dir = t.sortDir === 'desc' ? -1 : 1;
      return rows.sort(function (a, b) {
        var av = config.sortValue(a, t.sortKey);
        var bv = config.sortValue(b, t.sortKey);
        if (typeof av === 'number' && typeof bv === 'number') return (av - bv) * dir;
        return String(av).localeCompare(String(bv)) * dir;
      });
    };

    t.selectedItems = function () {
      return t.items.filter(function (item) { return t.selected.has(config.idOf(item)); });
    };

    t.renderStateFilter = function (allLabel) {
      var counts = {};
      t.items.forEach(function (item) { counts[stateOf(item)] = (counts[stateOf(item)] || 0) + 1; });
      var html = '<option value="all">' + esc(allLabel) + ' (' + t.items.length.toLocaleString() + ')</option>';
      config.groups.forEach(function (g) {
        var n = g[2].reduce(function (sum, key) { return sum + (counts[key] || 0); }, 0);
        if (n || t.stateFilter === g[0]) html += '<option value="' + g[0] + '"' + (t.stateFilter === g[0] ? ' selected' : '') + '>' + esc(g[1]) + ' (' + n.toLocaleString() + ')</option>';
      });
      config.stateFilter.innerHTML = html;
      config.stateFilter.value = t.stateFilter;
    };

    t.render = function () {
      var rows = t.visible();
      var shown = rows.slice(0, t.limit);
      if (!t.items.length) {
        config.list.innerHTML = '<div class="cur-empty">' + esc(config.emptyText) + '</div>';
      } else if (!rows.length) {
        config.list.innerHTML = '<div class="cur-empty">Nothing matches the current filter.</div>';
      } else {
        config.list.innerHTML = shown.map(function (item) { return config.renderRow(item, t.selected.has(config.idOf(item))); }).join('');
      }
      if (config.moreWrap) {
        config.moreWrap.hidden = rows.length <= t.limit;
        config.more.textContent = 'Show more (' + Math.max(0, rows.length - t.limit).toLocaleString() + ' remaining)';
      }
      config.countLabel.textContent = rows.length === t.items.length
        ? t.items.length.toLocaleString() + ' ' + config.noun
        : rows.length.toLocaleString() + ' / ' + t.items.length.toLocaleString() + ' ' + config.noun;
      var shownIds = shown.map(config.idOf);
      config.selectAll.checked = shownIds.length > 0 && shownIds.every(function (id) { return t.selected.has(id); });
      config.selectAll.indeterminate = !config.selectAll.checked && shownIds.some(function (id) { return t.selected.has(id); });
      config.head.querySelectorAll('[data-sort]').forEach(function (btn) {
        var active = btn.getAttribute('data-sort') === t.sortKey;
        btn.classList.toggle('is-active', active);
        var arrow = btn.querySelector('.cur-pl-sort-arrow');
        if (arrow) arrow.textContent = !active ? '↕' : (t.sortDir === 'asc' ? '↑' : '↓');
      });
      t.renderSelection();
    };

    t.renderSelection = function () {
      var n = t.selectedItems().length;
      config.selectionLabel.textContent = n ? n.toLocaleString() + ' selected' : '';
      if (config.onSelection) config.onSelection(t);
    };

    t.setItems = function (items) {
      t.items = items;
      var known = new Set(items.map(config.idOf));
      t.selected.forEach(function (id) { if (!known.has(id)) t.selected.delete(id); });
      t.renderStateFilter(config.allLabel);
      t.render();
    };

    config.list.addEventListener('change', function (event) {
      var box = event.target.closest('[data-select-id]');
      if (!box) return;
      var id = Number(box.getAttribute('data-select-id'));
      if (box.checked) t.selected.add(id); else t.selected.delete(id);
      t.render();
    });
    config.selectAll.addEventListener('change', function () {
      var ids = t.visible().slice(0, t.limit).map(config.idOf);
      ids.forEach(function (id) { if (config.selectAll.checked) t.selected.add(id); else t.selected.delete(id); });
      t.render();
    });
    config.search.addEventListener('input', function () {
      t.query = config.search.value || '';
      t.limit = PAGE_SIZE;
      t.render();
    });
    config.stateFilter.addEventListener('change', function () {
      t.stateFilter = config.stateFilter.value || 'all';
      t.limit = PAGE_SIZE;
      t.render();
    });
    config.head.addEventListener('click', function (event) {
      var btn = event.target.closest('[data-sort]');
      if (!btn) return;
      var key = btn.getAttribute('data-sort');
      t.sortDir = t.sortKey === key && t.sortDir === 'asc' ? 'desc' : 'asc';
      t.sortKey = key;
      t.render();
    });
    if (config.more) {
      config.more.addEventListener('click', function () { t.limit += PAGE_SIZE; t.render(); });
    }
    return t;
  }

  function uniqueRequestIds(items, flag) {
    var ids = new Set();
    items.forEach(function (item) {
      if (item.lidarr && item.lidarr.requestId && item.lidarr[flag]) ids.add(Number(item.lidarr.requestId));
    });
    return Array.from(ids);
  }

  function statusCell(lidarr) {
    return '<span class="cur-lidarr-status-cell">' + L.badge(lidarr) + L.detailLine(lidarr) + '</span>';
  }

  function runBusy(table, button, work, reload) {
    if (table.busy) return;
    table.busy = true;
    if (button) button.disabled = true;
    table.renderSelection();
    work().then(function (data) {
      if (data && data.message) toast(data.message, data.failed ? 'error' : 'success');
    }).catch(function (err) {
      toast(err.message, 'error');
    }).then(function () {
      table.busy = false;
      if (button) button.disabled = false;
      reload();
    });
  }

  // ── Missing Tracks tab ────────────────────────────────────────────────────

  var mt = {
    lidarrEnabled: false,
    playlistKey: '',
    playlists: [],
    filter: document.getElementById('missingPlaylistFilter'),
    queue: document.getElementById('missingBulkQueue'),
    retry: document.getElementById('missingBulkRetry'),
    force: document.getElementById('missingBulkForce'),
    rematch: document.getElementById('missingRematchAll'),
    note: document.getElementById('missingLidarrNote'),
  };
  var missingList = document.getElementById('missingList');

  var missing = createTable({
    list: missingList,
    head: missingList.closest('.cur-mt-table').querySelector('.cur-mt-head'),
    countLabel: document.getElementById('missingCountLabel'),
    search: document.getElementById('missingSearch'),
    stateFilter: document.getElementById('missingStateFilter'),
    selectAll: document.getElementById('missingSelectAll'),
    selectionLabel: document.getElementById('missingSelectionLabel'),
    moreWrap: document.getElementById('missingMoreWrap'),
    more: document.getElementById('missingShowMore'),
    groups: STATE_GROUPS,
    allLabel: 'All statuses',
    noun: 'missing',
    emptyText: 'No missing tracks. Every track in your imported playlists is in your library.',
    defaultSort: 'status',
    idOf: function (row) { return Number(row.id); },
    extraFilter: function (row) { return !mt.playlistKey || row.playlistKey === mt.playlistKey; },
    searchText: function (row) {
      return [row.title, row.lidarrArtist, row.artistName, row.albumTitle, row.playlistTitle].map(text).join(' ');
    },
    sortValue: function (row, key) {
      if (key === 'title') return text(row.title);
      if (key === 'artist') return text(row.lidarrArtist || row.artistName);
      if (key === 'album') return text(row.albumTitle);
      if (key === 'playlist') return text(row.playlistTitle);
      return (STATE_ORDER[stateOf(row)] ?? 9) * 1e6 + Number(row.position || 0);
    },
    renderRow: function (row, checked) {
      var id = Number(row.id);
      var artist = row.lidarrArtist || row.artistName || 'Unknown artist';
      return '<div class="cur-mt-row' + (stateOf(row) === 'failed' ? ' cur-mt-row--failed' : '') + '">' +
        '<input type="checkbox" data-select-id="' + id + '" aria-label="Select ' + esc(row.title || 'track') + '"' + (checked ? ' checked' : '') + ' />' +
        '<span class="cur-mt-text cur-mt-text--strong" title="' + esc(row.title || '') + '">' + esc(row.title || 'Untitled track') + '</span>' +
        '<span class="cur-mt-text" title="' + esc(artist) + '">' + esc(artist) + '</span>' +
        '<span class="cur-mt-text" title="' + esc(row.albumTitle || '') + '">' + (row.albumTitle ? esc(row.albumTitle) : '<span class="cur-pl-cell-empty">—</span>') + '</span>' +
        '<span class="cur-mt-text" title="' + esc(row.playlistTitle || '') + '">' + esc(row.playlistTitle || '') + '</span>' +
        statusCell(row.lidarr) +
        '<span class="cur-tr-col-actions">' + L.actionButtons(row.lidarr, { disabled: !mt.lidarrEnabled }) + '</span>' +
      '</div>';
    },
    onSelection: function (table) {
      var rows = table.selectedItems();
      var queueable = rows.filter(function (row) { return row.lidarr && row.lidarr.canQueue; }).length;
      var retry = uniqueRequestIds(rows, 'canRetry').length;
      var force = uniqueRequestIds(rows, 'canForceSearch').length;
      var allowed = mt.lidarrEnabled && !table.busy;
      mt.queue.textContent = queueable ? 'Add ' + queueable.toLocaleString() + ' to Lidarr queue' : 'Add to Lidarr queue';
      mt.retry.textContent = retry ? 'Retry ' + retry.toLocaleString() : 'Retry';
      mt.force.textContent = force ? 'Force search ' + force.toLocaleString() : 'Force search';
      mt.queue.disabled = !allowed || !queueable;
      mt.retry.disabled = !allowed || !retry;
      mt.force.disabled = !allowed || !force;
      mt.rematch.disabled = table.busy || !table.items.length;
    },
  });

  function renderPlaylistFilter() {
    mt.filter.innerHTML = '<option value="">All playlists (' + mt.playlists.length.toLocaleString() + ')</option>' + mt.playlists.map(function (p) {
      return '<option value="' + esc(p.playlistKey) + '"' + (p.playlistKey === mt.playlistKey ? ' selected' : '') + '>' +
        esc(p.playlistTitle) + ' (' + Number(p.missingCount || 0).toLocaleString() + ')</option>';
    }).join('');
  }

  function loadMissing() {
    return fetch('/api/music/missing-tracks')
      .then(function (res) { return res.json(); })
      .then(function (data) {
        if (!data.ok) throw new Error(data.error || 'Could not load missing tracks.');
        mt.lidarrEnabled = Boolean(data.lidarrEnabled);
        mt.playlists = Array.isArray(data.playlists) ? data.playlists : [];
        if (mt.playlistKey && !mt.playlists.some(function (p) { return p.playlistKey === mt.playlistKey; })) mt.playlistKey = '';
        mt.note.hidden = mt.lidarrEnabled;
        mt.note.textContent = mt.lidarrEnabled ? '' : (LIDARR_CONFIGURED
          ? 'Lidarr actions are not enabled for your account. Ask your admin to turn on Lidarr automation for your role.'
          : 'Lidarr is not set up, so missing tracks can only be rematched.');
        renderPlaylistFilter();
        missing.setItems(Array.isArray(data.rows) ? data.rows : []);
      })
      .catch(function (err) {
        missingList.innerHTML = '<div class="cur-empty">' + esc(err.message) + '</div>';
      });
  }

  mt.filter.addEventListener('change', function () {
    mt.playlistKey = mt.filter.value || '';
    missing.limit = PAGE_SIZE;
    missing.render();
  });
  mt.queue.addEventListener('click', function () {
    var rowIds = missing.selectedItems().filter(function (row) { return row.lidarr && row.lidarr.canQueue; }).map(function (row) { return Number(row.id); });
    if (!rowIds.length) return;
    runBusy(missing, mt.queue, function () {
      return L.postJson('/api/music/missing-tracks/lidarr-queue', { rowIds: rowIds }, CSRF).then(function (data) {
        rowIds.forEach(function (id) { missing.selected.delete(id); });
        return data;
      });
    }, reloadAll);
  });
  mt.retry.addEventListener('click', function () {
    var ids = uniqueRequestIds(missing.selectedItems(), 'canRetry');
    if (ids.length) runBusy(missing, mt.retry, function () { return L.runBulk(ids, 'retry', CSRF); }, reloadAll);
  });
  mt.force.addEventListener('click', function () {
    var ids = uniqueRequestIds(missing.selectedItems(), 'canForceSearch');
    if (ids.length) runBusy(missing, mt.force, function () { return L.runBulk(ids, 'force-search', CSRF); }, reloadAll);
  });
  mt.rematch.addEventListener('click', function () {
    runBusy(missing, mt.rematch, function () {
      toast('Looking for missing tracks in your library. This can take a while with many playlists.');
      return L.postJson('/api/music/missing-tracks/rematch', {}, CSRF);
    }, reloadAll);
  });
  L.bindActions(missingList, CSRF, function () { reloadAll(); });

  // ── Lidarr Requests tab ───────────────────────────────────────────────────

  var requestsList = document.getElementById('requestsList');
  var requests = null;
  var rq = {
    lidarrEnabled: false,
    retry: document.getElementById('requestsBulkRetry'),
    force: document.getElementById('requestsBulkForce'),
    remove: document.getElementById('requestsBulkRemove'),
  };

  function requestAlbum(request) {
    return (request.lidarr && request.lidarr.albumTitle) || request.albumTitle || (request.detail && request.detail.selectedAlbumTitle) || '';
  }

  if (requestsList) {
    requests = createTable({
      list: requestsList,
      head: requestsList.closest('.cur-mt-table').querySelector('.cur-mt-head'),
      countLabel: document.getElementById('requestsCountLabel'),
      search: document.getElementById('requestsSearch'),
      stateFilter: document.getElementById('requestsStateFilter'),
      selectAll: document.getElementById('requestsSelectAll'),
      selectionLabel: document.getElementById('requestsSelectionLabel'),
      groups: STATE_GROUPS.filter(function (g) { return g[0] !== 'not_requested'; }),
      allLabel: 'All open requests',
      noun: 'open',
      emptyText: 'No open Lidarr requests.',
      defaultSort: 'status',
      idOf: function (request) { return Number(request.id); },
      searchText: function (request) {
        return [request.artistName, requestAlbum(request), request.detail && request.detail.note, request.lidarr && request.lidarr.detail].map(text).join(' ');
      },
      sortValue: function (request, key) {
        if (key === 'artist') return text(request.artistName);
        if (key === 'album') return text(requestAlbum(request));
        if (key === 'source') return text(request.sourceKind);
        if (key === 'requested') return Number(request.createdAt || 0);
        return (STATE_ORDER[stateOf(request)] ?? 9) * 1e13 - Number(request.updatedAt || 0);
      },
      renderRow: function (request, checked) {
        var id = Number(request.id);
        var album = requestAlbum(request);
        var note = request.detail && request.detail.note ? request.detail.note : '';
        var source = request.sourceKind === 'automatic' ? 'Automatic' : 'Manual';
        return '<div class="cur-mt-row' + (stateOf(request) === 'failed' ? ' cur-mt-row--failed' : '') + '">' +
          '<input type="checkbox" data-select-id="' + id + '" aria-label="Select request for ' + esc(request.artistName) + '"' + (checked ? ' checked' : '') + ' />' +
          '<span class="cur-mt-text cur-mt-text--strong" title="' + esc(request.artistName || '') + '">' + esc(request.artistName || 'Unknown artist') + '</span>' +
          '<span class="cur-mt-text" title="' + esc(note || album) + '">' + (album ? esc(album) : '<span class="cur-pl-cell-empty">Any album</span>') +
            (note ? '<span class="cur-mt-sub">' + esc(note) + '</span>' : '') + '</span>' +
          '<span class="cur-mt-text">' + esc(source) + '</span>' +
          '<span class="cur-mt-text">' + esc(L.relativeTime(request.createdAt)) + '</span>' +
          statusCell(request.lidarr) +
          '<span class="cur-tr-col-actions">' + L.actionButtons(request.lidarr, { allowRemove: true, disabled: !rq.lidarrEnabled }) + '</span>' +
        '</div>';
      },
      onSelection: function (table) {
        var items = table.selectedItems();
        var ids = function (flag) { return items.filter(function (r) { return r.lidarr && r.lidarr[flag]; }).length; };
        var retry = ids('canRetry');
        var force = ids('canForceSearch');
        var remove = ids('canRemove');
        var allowed = rq.lidarrEnabled && !table.busy;
        rq.retry.textContent = retry ? 'Retry ' + retry : 'Retry';
        rq.force.textContent = force ? 'Force search ' + force : 'Force search';
        rq.remove.textContent = remove ? 'Remove ' + remove : 'Remove';
        rq.retry.disabled = !allowed || !retry;
        rq.force.disabled = !allowed || !force;
        rq.remove.disabled = table.busy || !remove;
      },
    });

    var selectedRequestIds = function (flag) {
      return requests.selectedItems().filter(function (r) { return r.lidarr && r.lidarr[flag]; }).map(function (r) { return Number(r.id); });
    };
    var bulkRequests = function (button, action, flag) {
      var ids = selectedRequestIds(flag);
      if (!ids.length) return;
      var go = function () {
        runBusy(requests, button, function () {
          return L.runBulk(ids, action, CSRF).then(function (data) {
            ids.forEach(function (id) { requests.selected.delete(id); });
            return data;
          });
        }, reloadAll);
      };
      if (action === 'remove' && window.CuratorrUI) {
        window.CuratorrUI.confirm('Remove ' + ids.length + ' Lidarr request' + (ids.length === 1 ? '' : 's') + ' from Curatorr? Lidarr itself is not changed.', { confirmLabel: 'Remove', danger: true })
          .then(function (ok) { if (ok) go(); });
      } else {
        go();
      }
    };
    rq.retry.addEventListener('click', function () { bulkRequests(rq.retry, 'retry', 'canRetry'); });
    rq.force.addEventListener('click', function () { bulkRequests(rq.force, 'force-search', 'canForceSearch'); });
    rq.remove.addEventListener('click', function () { bulkRequests(rq.remove, 'remove', 'canRemove'); });
    L.bindActions(requestsList, CSRF, function () { reloadAll(); });
  }

  function loadRequests() {
    if (!requests) return Promise.resolve();
    return fetch('/api/music/lidarr/requests')
      .then(function (res) { return res.json(); })
      .then(function (data) {
        if (!data.ok) throw new Error(data.error || 'Could not load Lidarr requests.');
        rq.lidarrEnabled = data.lidarrEnabled !== false;
        requests.setItems(Array.isArray(data.queued) ? data.queued : []);
      })
      .catch(function (err) {
        requestsList.innerHTML = '<div class="cur-empty">' + esc(err.message) + '</div>';
      });
  }

  // An action on one tab can change the other (a retried request changes its tracks' status).
  function reloadAll() {
    return Promise.all([loadMissing(), loadRequests()]);
  }

  // ── Tabs (same behaviour as Settings: click, arrow keys, #hash) ───────────

  var tabButtons = Array.prototype.slice.call(root.querySelectorAll('.settings-tab-btn[data-tab]'));
  function showTab(name, focus) {
    var found = tabButtons.some(function (b) { return b.getAttribute('data-tab') === name; });
    if (!found) name = 'tracks';
    tabButtons.forEach(function (btn) {
      var active = btn.getAttribute('data-tab') === name;
      btn.classList.toggle('is-active', active);
      btn.setAttribute('aria-selected', active ? 'true' : 'false');
      btn.tabIndex = active ? 0 : -1;
      if (active && focus) btn.focus();
    });
    root.querySelectorAll('.settings-tab-panel[data-tab]').forEach(function (panel) {
      panel.classList.toggle('is-active', panel.getAttribute('data-tab') === name);
    });
  }
  tabButtons.forEach(function (btn, index) {
    btn.addEventListener('click', function () {
      var name = btn.getAttribute('data-tab');
      showTab(name);
      history.replaceState(null, '', name === 'tracks' ? location.pathname : '#' + name);
    });
    btn.addEventListener('keydown', function (event) {
      if (event.key !== 'ArrowRight' && event.key !== 'ArrowLeft') return;
      event.preventDefault();
      var next = tabButtons[(index + (event.key === 'ArrowRight' ? 1 : tabButtons.length - 1)) % tabButtons.length];
      showTab(next.getAttribute('data-tab'), true);
      next.click();
    });
  });
  showTab((location.hash || '').replace('#', '') || 'tracks');
  window.addEventListener('hashchange', function () { showTab((location.hash || '').replace('#', '') || 'tracks'); });

  reloadAll();
})();
