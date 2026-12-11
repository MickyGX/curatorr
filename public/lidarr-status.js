// Lidarr request status badges and actions, shared by the Playlists page, the Missing Tracks
// page and the Missing and Lidarr Requests pages. The server describes each state (see
// src/services/missing-tracks.js); this file only renders it and calls the action routes.
(function () {
  'use strict';

  // Uses the app's existing .cur-badge colours (as on the Tracks page).
  var TONES = {
    not_requested: 'neutral',
    queued: 'decent',
    waiting_quota: 'warn',
    processing: 'decent',
    failed: 'skip',
    searching: 'decent',
    artist_added: 'neutral',
    downloaded: 'ok',
  };

  function esc(value) {
    return String(value == null ? '' : value)
      .replace(/&/g, '&amp;')
      .replace(/</g, '&lt;')
      .replace(/>/g, '&gt;')
      .replace(/"/g, '&quot;')
      .replace(/'/g, '&#39;');
  }

  function relativeTime(ms) {
    var value = Number(ms || 0);
    if (!value) return '';
    var seconds = Math.round((Date.now() - value) / 1000);
    if (seconds < 60) return 'just now';
    var minutes = Math.round(seconds / 60);
    if (minutes < 60) return minutes + ' min ago';
    var hours = Math.round(minutes / 60);
    if (hours < 48) return hours + ' h ago';
    return Math.round(hours / 24) + ' days ago';
  }

  function badge(lidarr) {
    var state = (lidarr && lidarr.state) || 'not_requested';
    var tone = TONES[state] || 'neutral';
    var label = (lidarr && lidarr.label) || 'Not requested';
    var detail = (lidarr && lidarr.detail) || '';
    return '<span class="cur-badge cur-badge--' + tone + '" data-lidarr-state="' + esc(state) + '"' +
      (detail ? ' title="' + esc(detail) + '"' : '') + '>' + esc(label) + '</span>';
  }

  // One line under the badge: the error for a failed request, otherwise when it last changed.
  function detailLine(lidarr) {
    if (!lidarr || lidarr.state === 'not_requested') return '';
    var parts = [];
    if (lidarr.state === 'failed' && lidarr.detail) parts.push(lidarr.detail);
    if (lidarr.forcedSearchAt) parts.push('Force searched ' + relativeTime(lidarr.forcedSearchAt));
    else if (lidarr.updatedAt) parts.push('Updated ' + relativeTime(lidarr.updatedAt));
    return parts.length ? '<span class="cur-lidarr-detail">' + esc(parts.join(' · ')) + '</span>' : '';
  }

  // Buttons for the actions the state allows. Clicks are handled by bindActions().
  function actionButtons(lidarr, options) {
    options = options || {};
    if (!lidarr || !lidarr.requestId || options.disabled) return '';
    var id = Number(lidarr.requestId);
    var html = '';
    if (lidarr.canForceSearch) html += '<button type="button" class="btn btn-sm btn-ghost cur-lidarr-action" data-lidarr-action="force-search" data-request-id="' + id + '">Force search</button>';
    if (lidarr.canRetry) html += '<button type="button" class="btn btn-sm btn-ghost cur-lidarr-action" data-lidarr-action="retry" data-request-id="' + id + '">Retry</button>';
    if (options.allowRemove && lidarr.canRemove) html += '<button type="button" class="btn btn-sm btn-ghost cur-lidarr-action" data-lidarr-action="remove" data-request-id="' + id + '">Remove</button>';
    return html;
  }

  function postJson(url, body, csrf) {
    return fetch(url, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', 'X-CSRF-Token': csrf || '' },
      body: JSON.stringify(body || {}),
    }).then(function (res) {
      return res.json().catch(function () { return {}; }).then(function (data) {
        if (!res.ok || data.ok === false) throw new Error(data.error || data.message || ('Request failed (HTTP ' + res.status + ').'));
        return data;
      });
    });
  }

  var ACTION_PATHS = { retry: 'retry', 'force-search': 'force-search', remove: 'delete' };
  var ACTION_DONE = { retry: 'Request queued again.', 'force-search': 'Lidarr is searching for the album.', remove: 'Request removed.' };

  function runAction(requestId, action, csrf) {
    var path = ACTION_PATHS[action];
    if (!path) return Promise.reject(new Error('Unknown action.'));
    return postJson('/api/music/lidarr/requests/' + encodeURIComponent(requestId) + '/' + path, {}, csrf);
  }

  function runBulk(ids, action, csrf) {
    return postJson('/api/music/lidarr/requests/bulk', { action: action, ids: ids }, csrf);
  }

  // Wires every [data-lidarr-action] button inside root. onDone runs after a success.
  function bindActions(root, csrf, onDone) {
    if (!root || root.__curLidarrBound) return;
    root.__curLidarrBound = true;
    root.addEventListener('click', function (event) {
      var button = event.target.closest('[data-lidarr-action]');
      if (!button || !root.contains(button)) return;
      event.preventDefault();
      event.stopPropagation();
      var action = button.getAttribute('data-lidarr-action');
      var id = button.getAttribute('data-request-id');
      var go = function () {
        button.disabled = true;
        runAction(id, action, csrf).then(function () {
          if (window.CuratorrUI) window.CuratorrUI.toast(ACTION_DONE[action] || 'Done.', { type: 'success' });
          if (typeof onDone === 'function') onDone(action, id);
        }).catch(function (err) {
          button.disabled = false;
          if (window.CuratorrUI) window.CuratorrUI.toast(err.message, { type: 'error' });
        });
      };
      if (action === 'remove' && window.CuratorrUI) {
        window.CuratorrUI.confirm('Remove this Lidarr request from Curatorr? Lidarr itself is not changed.', { confirmLabel: 'Remove', danger: true })
          .then(function (ok) { if (ok) go(); });
      } else {
        go();
      }
    });
  }

  window.CuratorrLidarr = {
    esc: esc,
    relativeTime: relativeTime,
    badge: badge,
    detailLine: detailLine,
    actionButtons: actionButtons,
    postJson: postJson,
    runAction: runAction,
    runBulk: runBulk,
    bindActions: bindActions,
  };
})();
