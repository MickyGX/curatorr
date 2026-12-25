(function() {
  var modalState = {
    backdrop: null,
    lastTrigger: null,
  };

  function escHtml(value) {
    return String(value == null ? '' : value)
      .replace(/&/g, '&amp;')
      .replace(/</g, '&lt;')
      .replace(/>/g, '&gt;')
      .replace(/"/g, '&quot;');
  }

  function buildUrl(trigger) {
    var kind = trigger.dataset.curOverviewKind;
    var user = trigger.dataset.curOverviewUser || '';
    if (kind === 'artist') {
      return '/api/music/overview/artist/' + encodeURIComponent(trigger.dataset.curOverviewName || '') + (user ? ('?user=' + encodeURIComponent(user)) : '');
    }
    if (kind === 'album') {
      var artist = trigger.dataset.curOverviewArtist || '';
      var album = trigger.dataset.curOverviewAlbum || '';
      return '/api/music/overview/album?artist=' + encodeURIComponent(artist) + '&album=' + encodeURIComponent(album) + (user ? ('&user=' + encodeURIComponent(user)) : '');
    }
    if (kind === 'track') {
      return '/api/music/overview/track/' + encodeURIComponent(trigger.dataset.curOverviewKey || '') + (user ? ('?user=' + encodeURIComponent(user)) : '');
    }
    if (kind === 'manual-album') {
      var params = new URLSearchParams();
      params.set('artist', trigger.dataset.curOverviewArtist || '');
      params.set('album', trigger.dataset.curOverviewAlbum || '');
      if (trigger.dataset.curOverviewAlbumId) params.set('albumId', trigger.dataset.curOverviewAlbumId);
      if (trigger.dataset.curOverviewForeignAlbumId) params.set('foreignAlbumId', trigger.dataset.curOverviewForeignAlbumId);
      if (trigger.dataset.curOverviewSource) params.set('source', trigger.dataset.curOverviewSource);
      if (trigger.dataset.curOverviewAlbumType) params.set('albumType', trigger.dataset.curOverviewAlbumType);
      if (trigger.dataset.curOverviewReleaseDate) params.set('releaseDate', trigger.dataset.curOverviewReleaseDate);
      if (trigger.dataset.curOverviewStatusKey) params.set('statusKey', trigger.dataset.curOverviewStatusKey);
      if (trigger.dataset.curOverviewStatusLabel) params.set('statusLabel', trigger.dataset.curOverviewStatusLabel);
      if (trigger.dataset.curOverviewThumb) params.set('thumb', trigger.dataset.curOverviewThumb);
      return '/api/music/lidarr/manual/album-overview?' + params.toString();
    }
    if (kind === 'manual-curatorr-pick') {
      var pickParams = new URLSearchParams();
      pickParams.set('artist', trigger.dataset.curOverviewArtist || '');
      if (trigger.dataset.curOverviewForeignArtistId) pickParams.set('foreignArtistId', trigger.dataset.curOverviewForeignArtistId);
      return '/api/music/lidarr/manual/curatorr-pick-overview?' + pickParams.toString();
    }
    return '';
  }

  function getCsrfToken() {
    var field = document.querySelector('[name="_csrf"]');
    return field ? String(field.value || '').trim() : '';
  }

  function handleBuiltInAction(kind, payload, button) {
    if (kind !== 'track-pin-toggle') return false;
    if (!payload || !payload.ratingKey || (button && button.disabled)) return true;
    var csrfToken = getCsrfToken();
    if (!csrfToken) return true;
    if (button) button.disabled = true;
    fetch('/api/music/tracks/' + encodeURIComponent(String(payload.ratingKey || '')) + '/include', {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        'X-CSRF-Token': csrfToken,
      },
      body: JSON.stringify({ included: payload.included !== false }),
    }).then(function(response) {
      if (!response.ok) throw new Error('Track pin update failed.');
      window.location.reload();
    }).catch(function() {
      if (button) button.disabled = false;
    });
    return true;
  }

  function ensureModal() {
    if (modalState.backdrop) return modalState.backdrop;
    var backdrop = document.createElement('div');
    backdrop.className = 'plex-modal-backdrop plex-hidden';
    backdrop.innerHTML =
      '<div class="plex-modal" role="dialog" aria-modal="true" aria-labelledby="curOverviewTitle">' +
        '<button type="button" class="plex-modal-close" aria-label="Close overview">×</button>' +
        '<div class="plex-modal-header">' +
          '<h2 class="plex-modal-title" id="curOverviewTitle">Loading…</h2>' +
          '<div class="plex-modal-subtitle"></div>' +
        '</div>' +
        '<div class="plex-modal-body">' +
          '<div class="plex-modal-scroll">' +
            '<div class="plex-modal-hero">' +
              '<div class="plex-modal-bg"></div>' +
              '<div class="plex-modal-content">' +
                '<div class="plex-modal-poster"></div>' +
                '<div class="plex-modal-meta">' +
                  '<div class="plex-pills"></div>' +
                  '<div class="plex-modal-meta-scroll">' +
                    '<div class="cur-overview-details"></div>' +
                    '<div class="plex-section plex-section--tracks plex-hidden">' +
                      '<h4>Tracks</h4>' +
                      '<div class="cur-overview-track-list"></div>' +
                    '</div>' +
                  '</div>' +
                '</div>' +
              '</div>' +
            '</div>' +
          '</div>' +
        '</div>' +
        '<div class="plex-modal-footer">' +
          '<div class="plex-pills plex-pills--stats"></div>' +
          '<div class="plex-modal-actions"></div>' +
        '</div>' +
      '</div>';
    if (window.CuratorrDetailDrawer) window.CuratorrDetailDrawer.prepare(backdrop);
    document.body.appendChild(backdrop);
    backdrop.addEventListener('click', function(event) {
      if (event.target === backdrop) closeModal();
    });
    backdrop.querySelector('.plex-modal-close').addEventListener('click', closeModal);
    backdrop.addEventListener('click', function(event) {
      var actionBtn = event.target.closest('[data-cur-overview-action-kind]');
      if (!actionBtn || actionBtn.disabled) return;
      var payload = {};
      try {
        payload = JSON.parse(actionBtn.dataset.curOverviewActionPayload || '{}');
      } catch (_err) {
        payload = {};
      }
      if (handleBuiltInAction(actionBtn.dataset.curOverviewActionKind || '', payload, actionBtn)) return;
      var handler = window.curatorrOverviewHandleAction;
      if (typeof handler !== 'function') return;
      handler(actionBtn.dataset.curOverviewActionKind || '', payload, actionBtn, modalState.lastTrigger);
    });
    modalState.backdrop = backdrop;
    return backdrop;
  }

  function closeModal() {
    if (!modalState.backdrop) return;
    modalState.backdrop.classList.add('plex-hidden');
    document.body.classList.remove('cur-modal-open');
    if (modalState.lastTrigger) {
      modalState.lastTrigger.focus();
      modalState.lastTrigger = null;
    }
  }

  function renderPoster(container, item) {
    var title = String(item.title || item.subtitle || item.kind || '?').trim();
    if (item.thumb) {
      container.innerHTML = '<img src="' + escHtml(item.thumb) + '" alt="' + escHtml(title) + '" loading="lazy" />';
      return;
    }
    container.innerHTML = '<div class="plex-placeholder-big">' + escHtml(title.slice(0, 1).toUpperCase() || '?') + '</div>';
  }

  function renderPills(container, pills) {
    var items = Array.isArray(pills) ? pills.filter(Boolean) : [];
    if (!items.length) {
      container.innerHTML = '';
      return;
    }
    container.innerHTML = items.map(function(pill) {
      return '<span class="plex-pill2">' + escHtml(pill) + '</span>';
    }).join('');
  }

  function renderStats(container, stats) {
    var items = Array.isArray(stats) ? stats.filter(function(stat) {
      return stat && stat.label && typeof stat.value !== 'undefined' && stat.value !== null && stat.value !== '';
    }) : [];
    if (!items.length) {
      container.innerHTML = '';
      return;
    }
    container.innerHTML = items.map(function(stat) {
      return '<span class="plex-pill2 plex-pill2--stat">' +
        '<span class="plex-pill2-stat-label">' + escHtml(stat.label) + '</span>' +
        '<strong class="plex-pill2-stat-value">' + escHtml(stat.value) + '</strong>' +
      '</span>';
    }).join('');
  }

  function renderDetailSections(container, sections, collapseBiography) {
    var items = Array.isArray(sections) ? sections.filter(Boolean) : [];
    if (!items.length) {
      container.innerHTML = '';
      return;
    }
    container.innerHTML = items.map(function(section) {
      var rows = Array.isArray(section.rows) ? section.rows.filter(function(row) {
        return row && row.label && typeof row.value !== 'undefined' && row.value !== null && row.value !== '';
      }) : [];
      var text = String(section.text || '').trim();
      var textHtml = text ? '<p class="cur-overview-detail-text">' + escHtml(text) + '</p>' : '';
      if (collapseBiography && text.length > 360) {
        var end = text.lastIndexOf(' ', 240);
        if (end < 160) end = 240;
        textHtml = '<div class="b-biography"><p class="b-biography-excerpt cur-overview-detail-text">' + escHtml(text.slice(0,end)) + '…</p><details><summary><span class="b-biography-more">Read more</span><span class="b-biography-less">Read less</span></summary><p class="cur-overview-detail-text">' + escHtml(text) + '</p></details></div>';
      }
      return '<div class="plex-section">' +
        (section.title ? '<h4>' + escHtml(section.title) + '</h4>' : '') +
        textHtml +
        (rows.length
          ? '<div class="cur-overview-detail-grid">' + rows.map(function(row) {
            return '<div class="cur-overview-detail-row' + (String(row.value).length > 64 ? ' is-wide' : '') + '">' +
              '<span class="cur-overview-detail-label">' + escHtml(row.label) + '</span>' +
              '<span class="cur-overview-detail-value">' + escHtml(row.value) + '</span>' +
            '</div>';
          }).join('') + '</div>'
          : '') +
      '</div>';
    }).join('');
  }

  function renderTrackList(container, tracks, more, append) {
    var items = Array.isArray(tracks) ? tracks.filter(function(track) {
      return track && track.title;
    }) : [];
    var section = container.closest('.plex-section--tracks');
    if (!items.length) {
      container.innerHTML = '';
      if (section) section.classList.add('plex-hidden');
      return;
    }
    var mediaNumbers = items
      .map(function(track) { return Number(track.mediumNumber || 0) || 0; })
      .filter(function(value) { return value > 0; });
    var mediumDisplayMap = new Map();
    Array.from(new Set(mediaNumbers))
      .sort(function(left, right) { return left - right; })
      .forEach(function(value, index) {
        mediumDisplayMap.set(value, index + 1);
      });
    var hasDiscHeaders = (new Set(mediaNumbers)).size > 1;
    var currentMedium = null;
    var rowsHtml = items.map(function(track) {
      var mediumNumber = Number(track.mediumNumber || 0) || 0;
      var html = '';
      if (hasDiscHeaders && mediumNumber > 0 && mediumNumber !== currentMedium) {
        currentMedium = mediumNumber;
        html += '<div class="cur-overview-track-group">CD ' + escHtml(mediumDisplayMap.get(mediumNumber) || mediumNumber) + '</div>';
      }
      html += '<div class="cur-overview-track-row' + (track.thumb ? ' has-thumb' : '') + (track.key ? ' player-track-row' : '') + '"' + (track.key ? ' data-player-track-key="' + escHtml(track.key) + '" data-player-track-title="' + escHtml(track.title) + '"' : '') + '>' +
        (track.key ? '<button type="button" class="drawer-track-open" data-cur-overview-kind="track" data-cur-overview-key="' + escHtml(track.key) + '" aria-label="Track details for ' + escHtml(track.title) + '">' : '') +
        '<span class="cur-overview-track-index">' + escHtml(track.index || '') + '</span>' +
        (track.thumb
          ? '<span class="cur-overview-track-thumb"><img src="' + escHtml(track.thumb) + '" alt="" loading="lazy" /></span>'
          : '') +
        '<span class="cur-overview-track-body">' +
          '<span class="cur-overview-track-title">' + escHtml(track.title || '') + '</span>' +
          (track.meta ? '<span class="cur-overview-track-meta">' + escHtml(track.meta || '') + '</span>' : '') +
        '</span>' +
        (track.key ? '</button>' : '') +
      '</div>';
      return html;
    }).join('');
    container.querySelector('[data-drawer-more]')?.remove();
    if(append)container.insertAdjacentHTML('beforeend',rowsHtml);else container.innerHTML=rowsHtml;
    if(more){var button=document.createElement('button');button.type='button';button.className='btn';button.dataset.drawerMore='true';button.textContent='Show more tracks';button.addEventListener('click',async function(){button.disabled=true;try{var response=await fetch(more);if(!response.ok)throw Error('Tracks could not be loaded.');var data=await response.json();if(button.isConnected)renderTrackList(container,data.trackList,data.trackMore,true);}catch(error){button.disabled=false;button.textContent='Retry loading tracks';}});container.append(button);}
    if (section) section.classList.remove('plex-hidden');
  }

  function renderActions(container, actions) {
    var items = Array.isArray(actions) ? actions.filter(Boolean) : [];
    if (!items.length) {
      container.innerHTML = '';
      return;
    }
    container.innerHTML = items.map(function(action) {
      var payload = '{}';
      try {
        payload = JSON.stringify(action.payload || {});
      } catch (_err) {
        payload = '{}';
      }
      return '<button type="button" class="plex-modal-link plex-modal-link--action' + (action.disabled ? ' is-disabled' : '') + '"' +
        ' data-cur-overview-action-kind="' + escHtml(action.kind || '') + '"' +
        ' data-cur-overview-action-payload="' + escHtml(payload) + '"' +
        (action.disabled ? ' disabled' : '') + '>' + escHtml(action.label || 'Action') + '</button>';
    }).join('');
  }

  function renderItem(item) {
    var backdrop = ensureModal();
    var modal = backdrop.querySelector('.plex-modal');
    var bg = modal.querySelector('.plex-modal-bg');
    var poster = modal.querySelector('.plex-modal-poster');
    var title = modal.querySelector('.plex-modal-title');
    var subtitle = modal.querySelector('.plex-modal-subtitle');
    var pills = modal.querySelector('.plex-pills');
    var statsPills = modal.querySelector('.plex-pills--stats');
    var actions = modal.querySelector('.plex-modal-actions');
    var detailSections = modal.querySelector('.cur-overview-details');
    var scroll = modal.querySelector(document.body.classList.contains('ui-next') ? '.plex-modal-body' : '.plex-modal-meta-scroll');
    var trackList = modal.querySelector('.cur-overview-track-list');
    var trackHeading = modal.querySelector('.plex-section--tracks h4');
    var kindPills = pills;
    var sections = Array.isArray(item.detailSections) ? item.detailSections.slice() : [];
    var overviewText = String(item.overview || '').trim();
    if (!sections.length && overviewText) {
      sections = [{ text: overviewText }];
    }

    bg.style.backgroundImage = item.art ? 'url("' + String(item.art).replace(/"/g, '&quot;') + '")' : '';
    poster.classList.toggle('is-square', item.posterRatio === 'square');
    poster.classList.toggle('is-contain', item.posterFit === 'contain');
    renderPoster(poster, item);
    title.textContent = item.title || 'Untitled';
    subtitle.textContent = item.subtitle || '';
    renderPills(kindPills, item.pills);
    renderDetailSections(detailSections, sections, backdrop.classList.contains('b-overview-drawer'));
    renderStats(statsPills, item.stats);
    if (trackHeading) trackHeading.textContent = item.trackSectionTitle || 'Tracks';
    renderTrackList(trackList, item.trackList, item.trackMore);
    modal.querySelector('.drawer-track-sort')?.remove();
    if(item.kind==='artist'&&item.trackArtist){
      var sortControls=document.createElement('div');sortControls.className='drawer-track-sort';sortControls.setAttribute('role','group');sortControls.setAttribute('aria-label','Artist track order');
      [['personal','Your most played'],['popularity','Plex popularity']].forEach(function(choice){var button=document.createElement('button');button.type='button';button.className='btn';button.textContent=choice[1];button.setAttribute('aria-pressed',String(choice[0]===item.trackSort));if(choice[0]==='popularity')button.title='Overall Plex rating count, where available';button.addEventListener('click',async function(){if(button.getAttribute('aria-pressed')==='true')return;sortControls.querySelectorAll('button').forEach(function(b){b.disabled=true;});try{var response=await fetch('/api/music/overview/tracks?'+new URLSearchParams({artist:item.trackArtist,user:item.trackUser||'',sort:choice[0]}));if(!response.ok)throw Error('Track order could not be loaded.');var data=await response.json();if(!sortControls.isConnected)return;renderTrackList(trackList,data.trackList,data.trackMore);sortControls.querySelectorAll('button').forEach(function(b){b.setAttribute('aria-pressed',String(b===button));});}catch(error){window.CuratorrUI?.toast(error.message,{type:'error'});}finally{sortControls.querySelectorAll('button').forEach(function(b){b.disabled=false;});}});sortControls.append(button);});
      trackList.before(sortControls);
    }
    renderActions(actions, item.actions);
    if (scroll) scroll.scrollTop = 0;

    backdrop.classList.remove('plex-hidden');
    document.body.classList.add('cur-modal-open');
    modal.querySelector('.plex-modal-close').focus();
  }

  function renderPlaybackAction(trigger) {
    var backdrop = ensureModal();
    backdrop.querySelectorAll('[data-player-kind]').forEach(function(button) { button.remove(); });
    if (!document.body.classList.contains('ui-next') || !['artist','album','manual-album','manual-curatorr-pick'].includes(trigger.dataset.curOverviewKind)) return;
    var action = document.createElement('button');
    action.type = 'button';
    action.className = 'drawer-art-play';
    action.dataset.playerKind = ['artist','manual-curatorr-pick'].includes(trigger.dataset.curOverviewKind) ? 'artist' : 'album';
    action.dataset.playerArtist = trigger.dataset.curOverviewName || trigger.dataset.curOverviewArtist || '';
    action.dataset.playerAlbum = trigger.dataset.curOverviewAlbum || '';
    action.setAttribute('aria-label', action.dataset.playerKind === 'artist' ? 'Play artist radio' : 'Play album');
    action.title = action.getAttribute('aria-label');
    action.innerHTML = '<svg viewBox="0 0 24 24" aria-hidden="true"><path d="M9 5.5 19 12 9 18.5Z" fill="currentColor" stroke="currentColor" stroke-linejoin="round"/></svg>';
    backdrop.querySelector('.plex-modal-poster').append(action);
  }
  function loadOverview(trigger) {
    if(document.body.classList.contains('ui-next')&&trigger.dataset.curOverviewKind==='track'&&window.CuratorrTrackDrawer){window.CuratorrTrackDrawer.open(trigger.dataset.curOverviewKey,trigger);return;}
    var url = buildUrl(trigger);
    if (!url) return;
    modalState.lastTrigger = trigger;
    ensureModal().classList.toggle('b-overview-drawer', document.body.classList.contains('ui-next'));
    ensureModal().classList.toggle('b-artist-drawer', document.body.classList.contains('ui-next') && ['artist', 'manual-curatorr-pick'].includes(trigger.dataset.curOverviewKind));
    renderItem({
      title: 'Loading…',
      subtitle: '',
      overview: 'Fetching item details…',
      pills: [],
      stats: [],
    });
    renderPlaybackAction(trigger);
    fetch(url)
      .then(function(response) {
        return response.text().then(function(text) {
          var data = null;
          try {
            data = text ? JSON.parse(text) : {};
          } catch (_err) {
            data = { error: text || 'Failed to load item overview.' };
          }
          return { ok: response.ok, data: data };
        });
      })
      .then(function(result) {
        if (!result.ok || !result.data || !result.data.item) {
          throw new Error((result.data && result.data.error) || 'Failed to load item overview.');
        }
        renderItem(result.data.item);
        renderPlaybackAction(trigger);
      })
      .catch(function(error) {
        renderItem({
          title: 'Overview unavailable',
          subtitle: '',
          overview: error.message || 'Failed to load item overview.',
          pills: [],
          stats: [],
        });
        renderPlaybackAction(trigger);
      });
  }

  document.addEventListener('click', function(event) {
    var trigger = event.target.closest('[data-cur-overview-kind]');
    if (!trigger) return;
    event.preventDefault();
    loadOverview(trigger);
  });

  document.addEventListener('keydown', function(event) {
    if (event.key === 'Escape' && event.target.closest('dialog[open]')) return;
    if (event.key === 'Escape' && modalState.backdrop && !modalState.backdrop.classList.contains('plex-hidden')) {
      closeModal();
      return;
    }
    if (event.key !== 'Enter' && event.key !== ' ') return;
    var trigger = event.target.closest('[data-cur-overview-kind]');
    if (!trigger) return;
    event.preventDefault();
    loadOverview(trigger);
  });
})();
