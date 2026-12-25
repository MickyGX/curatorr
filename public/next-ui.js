// Presentation controls only; existing action handlers continue to own all data changes.
(() => {
  if (!document.body.classList.contains('ui-next')) return;
  const playlistToolbar = document.querySelector('.pl-view-toolbar');
  const playlistHeader = document.querySelector('.cur-panel-header--playlist-carousel');
  if (playlistToolbar && playlistHeader) {
    const actions = playlistHeader.querySelector('.cur-panel-actions');
    playlistHeader.insertBefore(playlistToolbar, actions);
    playlistHeader.classList.add('next-playlist-toolbar');
  }
  const table = document.getElementById('trackTable');
  if (!table) return;
  if (table.dataset.libraryPage === 'true') {
    table.querySelectorAll('.cur-tr-head-btn[data-sort]').forEach(button => {
      button.setAttribute('aria-label', 'Sort library by ' + button.dataset.sort);
      button.addEventListener('click', event => {
        event.preventDefault(); event.stopImmediatePropagation();
        const url = new URL(location.href), sort = button.dataset.sort;
        const current = url.searchParams.get('sort') || 'plays';
        const direction = url.searchParams.get('direction') || (['track','artist','album'].includes(current) ? 'asc' : 'desc');
        url.searchParams.set('sort', sort);
        url.searchParams.set('direction', sort === current ? direction === 'asc' ? 'desc' : 'asc' : ['track','artist','album'].includes(sort) ? 'asc' : 'desc');
        url.searchParams.set('page', '1');
        location.assign(url.pathname + url.search);
      }, true);
    });
  }
  let view = 'artwork';
  try { view = localStorage.getItem('curatorr-next-track-view') === 'table' ? 'table' : 'artwork'; } catch { /* private browsing */ }
  const choices = document.createElement('div');
  choices.className = 'next-track-views';
  choices.setAttribute('role', 'group'); choices.setAttribute('aria-label', 'Track view');
  const buttons = ['artwork', 'table'].map(mode => {
    const button = document.createElement('button'); button.type = 'button'; button.className = 'btn btn-ghost';
    button.textContent = mode === 'artwork' ? 'Artwork view' : 'Table view';
    button.addEventListener('click', () => { view = mode; apply(); try { localStorage.setItem('curatorr-next-track-view', view); } catch { /* unavailable storage */ } });
    choices.appendChild(button); return button;
  });
  function apply() { table.classList.toggle('next-track-gallery', view === 'artwork'); buttons.forEach((button, index) => button.setAttribute('aria-pressed', String(view === ['artwork', 'table'][index]))); }
  table.before(choices); apply();
})();
