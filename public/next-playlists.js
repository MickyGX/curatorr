// Shared focused view for card and list selection. Existing playlist handlers own
// loading, sorting, imports, exports, edits and permission checks.
(() => {
  if (!document.body.classList.contains('ui-next')) return;
  if (!document.querySelector('.dash-content--playlists')) return;
  const collection = document.querySelector('.cur-panel-header--playlist-carousel')?.closest('.cur-panel');
  const tracks = document.getElementById('playlistTracksPanel');
  if (!collection || !tracks) return;
  const intro = document.querySelector('.dash-content > .next-intro');
  const detail = document.createElement('section');
  detail.className = 'next-playlist-detail next-playlist-popup playlists-b'; detail.hidden = true;
  const back = document.createElement('button');
  back.className = 'btn btn-ghost next-playlist-back'; back.type = 'button'; back.textContent = '×';back.setAttribute('aria-label','Close playlist');
  const summary = document.createElement('header'); summary.className = 'next-playlist-detail-header';
  const dialog=document.createElement('section');dialog.className='b-playlist-dialog';dialog.setAttribute('role','dialog');dialog.setAttribute('aria-modal','true');dialog.setAttribute('aria-label','Playlist contents');
  const cardHeader=document.createElement('header');cardHeader.className='b-playlist-card-header';const cardFooter=document.createElement('footer');cardFooter.className='b-playlist-card-footer';
  document.body.append(detail);detail.append(dialog);cardHeader.append(back,summary);dialog.append(cardHeader,tracks,cardFooter);
  // Track headings follow the page scroll, below the responsive navigation.
  const navigation = document.querySelector('.dash-sidebar');
  const trackToolbar = tracks.querySelector(':scope > .cur-panel-header');
  function updateStickyOffsets() {
    detail.style.setProperty('--playlist-nav-height',Math.ceil(navigation?.getBoundingClientRect().height || 72)+'px');
    detail.style.setProperty('--playlist-toolbar-height',Math.ceil(trackToolbar?.getBoundingClientRect().height || 0)+'px');
  }
  const stickySizes = new ResizeObserver(updateStickyOffsets);
  if (navigation) stickySizes.observe(navigation);
  if (trackToolbar) stickySizes.observe(trackToolbar);
  updateStickyOffsets();
  let selected = null, observer, insights = null, insightGeneration = 0, returnFocus = null;
  const number = value => Number(value || 0).toLocaleString();
  const date = value => Number(value) ? new Date(Number(value)).toLocaleDateString('en-GB', {day:'numeric',month:'short',year:'numeric'}) : 'Not recorded';
  function artwork(card) {
    const original = card.querySelector('.cur-playlist-carousel-art');
    const visual = original ? original.cloneNode(true) : document.createElement('div');
    visual.className = 'next-playlist-detail-art'; visual.removeAttribute('aria-hidden');
    visual.querySelectorAll('button,label,.pl-card-audience-badge').forEach(node => node.remove());
    return visual;
  }
  function addText(parent, tag, text, className) {
    const node = document.createElement(tag); node.textContent = text;
    if (className) node.className = className;
    parent.append(node); return node;
  }
  function renderSummary(card) {
    const data = card.dataset;
    summary.replaceChildren(artwork(card));
    const copy = document.createElement('div'); copy.className = 'next-playlist-detail-copy'; summary.append(copy);
    const source=(data.playlistSourceType || data.playlistType || 'Curatorr').replaceAll('-',' ');
    const eyebrow=addText(copy,'div',(data.playlistAudience || 'personal') + ' playlist · '+source,'next-eyebrow');eyebrow.title='Last stored status: '+(data.playlistState||'pending');
    const title = addText(copy,'h2',data.plTitle || 'Playlist'); title.tabIndex = -1;title.title=data.plTitle||'Playlist';
    const stats = document.createElement('dl'); stats.className = 'next-playlist-detail-stats'; copy.append(stats);
    for (const [label,value] of [['Tracks',number(data.playlistTrackCount)],['Missing',number(data.playlistMissingCount)],['Updated',date(data.playlistUpdatedAt)]]) {
      const item = document.createElement('div'); addText(item,'dt',label); addText(item,'dd',value); stats.append(item);
    }
    copy.append(insightsPanel);
    const actions = document.createElement('div'); actions.className = 'next-playlist-detail-actions'; cardFooter.replaceChildren(actions);
    if(data.plKey){const play=addText(summary.querySelector('.next-playlist-detail-art'),'button','','drawer-art-play');play.type='button';play.setAttribute('aria-label','Play playlist');play.title='Play playlist';play.innerHTML='<svg viewBox="0 0 24 24" aria-hidden="true"><path d="M9 5.5 19 12 9 18.5Z" fill="currentColor" stroke="currentColor" stroke-linejoin="round"/></svg>';play.dataset.playerKind='playlist';play.dataset.playerKey=data.plKey;}
    const used = new Set();
    const candidates = [card.querySelector('.pl-card-btn--edit'), ...card.querySelectorAll('.pl-card-menu button')].filter(Boolean);
    for (const original of candidates) {
      const text = original.matches('.pl-card-btn--edit') ? 'Edit' : original.textContent.trim();
      if (!text || used.has(text)) continue; used.add(text);
      const button = addText(actions,'button',text,'btn btn-ghost'); button.type = 'button'; button.disabled = original.disabled;
      if (/delete/i.test(text)) button.classList.add('btn-ghost-danger');
      button.addEventListener('click',() => original.click());
    }
    renderInsights();
  }
  const insightsPanel = document.createElement('section'); insightsPanel.className = 'next-playlist-insights';
  function renderInsights() {
    insightsPanel.replaceChildren();
    const basic=summary.querySelector('.next-playlist-detail-stats');if(basic)basic.hidden=Boolean(insights&&!insights.error);
    if (!insights) { addText(insightsPanel,'p','Loading playlist listening insights…','next-insights-note'); return; }
    if (insights.error) { addText(insightsPanel,'p',insights.error,'next-insights-note'); return; }
    const grid = document.createElement('div'); grid.className = 'next-insights-grid'; insightsPanel.append(grid);
    const minutes=Math.round(insights.duration/60000),data=selected?.dataset||{};
    const runtime = insights.durationCoverage ? (minutes>=60 ? Math.floor(minutes/60)+'h '+minutes%60+'m' : minutes+' min') : 'Unavailable';
    for (const [label,value,note] of [
      ['Tracks',number(insights.tracks),'Stored playlist tracks'],
      ['Played by you',insights.heardPercent==null?'—':insights.heardPercent+'%',insights.heard+' of '+insights.tracks+' stored tracks'],
      ['Duration',runtime,insights.durationCoverage+' of '+insights.tracks+' tracks with durations'],
      ['Blended rating',insights.blendedRating==null?'Unrated':insights.blendedRating.toFixed(1)+' / 10','Equal weight across '+insights.rated+' rated tracks. Belter 10; Decent 7.5; Half decent 2.5; Skip 0. Unranked excluded.'],
      ['Artists',number(insights.artists),'Distinct artist names'],
      ['Missing',number(data.playlistMissingCount),'Unmatched source tracks'],
      ['Pin / exclude',number(insights.pinned)+' / '+number(insights.excluded),'Your pinned tracks / excluded from smart mixes'],
      ['Updated',date(data.playlistUpdatedAt),'Last stored playlist update']
    ]) { const metric=document.createElement('div');metric.title=note;metric.setAttribute('role','group');metric.setAttribute('aria-label',label+': '+value+'. '+note);addText(metric,'small',label);addText(metric,'strong',value);grid.append(metric); }
    const note=addText(insightsPanel,'p','Stored data · '+insights.rated+'/'+insights.tracks+' tracks rated · '+insights.durationCoverage+'/'+insights.tracks+' durations known','next-insights-note');
    note.title='Played means at least one non-skipped event in your recorded listening history. Hover a metric for its calculation and coverage.';
  }
  function show(card) {
    tracks.scrollTop=0;
    if(!detail.contains(document.activeElement))returnFocus=document.activeElement;
    selected = card; insights = null; const generation=++insightGeneration; observer?.disconnect(); renderSummary(card);
    collection.hidden = false; detail.hidden = false; document.body.classList.add('b-playlist-popup-open');
    dialog.scrollTop=0;dialog.setAttribute('aria-label',(card.dataset.plTitle || 'Playlist')+' contents');
    tracks.classList.remove('is-collapsed');
    const toggle = tracks.querySelector('.cur-panel-toggle');
    if (toggle) { toggle.setAttribute('aria-expanded','true'); toggle.title = 'Collapse section'; }
    back.focus({preventScroll:true});
    observer = new MutationObserver(() => renderSummary(card));
    observer.observe(card,{attributes:true,attributeFilter:['data-pl-title','data-playlist-track-count','data-playlist-missing-count','data-playlist-updated-at','data-playlist-active','data-playlist-state']});
    if (card.dataset.plKey) fetch('/api/music/playlists/insights?'+new URLSearchParams({playlistKey:card.dataset.plKey}))
      .then(response=>response.json()).then(data=>{if(generation!==insightGeneration)return;insights=data.ok?data.insights:{error:'Listening insights are unavailable for this playlist.'};renderInsights();})
      .catch(()=>{if(generation!==insightGeneration)return;insights={error:'Could not load playlist insights.'};renderInsights();});
    else { insights={error:'No stored playlist contents are available for these insights.'};renderInsights(); }
  }
  back.addEventListener('click',() => {
    observer?.disconnect(); ++insightGeneration; detail.hidden = true; collection.hidden = false; document.body.classList.remove('b-playlist-popup-open');
    collection.classList.remove('is-collapsed');
    const toggle = collection.querySelector('.cur-panel-toggle');
    if (toggle) { toggle.setAttribute('aria-expanded','true'); toggle.title = 'Collapse section'; }
    if(returnFocus?.isConnected)returnFocus.focus({preventScroll:true});
  });
  detail.addEventListener('click',event=>{if(event.target===detail)back.click();});
  detail.addEventListener('keydown',event=>{
    if(event.key==='Escape'){event.preventDefault();event.stopPropagation();back.click();return;}
    if(event.key!=='Tab')return;
    const controls=[...dialog.querySelectorAll('button,a,input,select,[tabindex="0"]')].filter(node=>!node.disabled&&node.getClientRects().length);
    const first=controls[0],last=controls.at(-1);if(event.shiftKey&&document.activeElement===first){event.preventDefault();last?.focus();}else if(!event.shiftKey&&document.activeElement===last){event.preventDefault();first?.focus();}
  });
  function cardForRow(row) { return [...collection.querySelectorAll('.cur-playlist-carousel-card')].find(card => card.dataset.plKey === row.dataset.plKey); }
  collection.addEventListener('click',event => {
    const row = event.target.closest('.pl-list-row');
    if (row) {
      if (event.target.closest('input,label')) return;
      const card = cardForRow(row); if (!card) return;
      show(card);
      if (!event.target.closest('.pl-list-name')) { window.selectPlaylist(card); window.syncPlaylistListActiveRow?.(); }
      return;
    }
    const card = event.target.closest('.cur-playlist-carousel-card');
    if (!card || event.target.closest('input,label,a,button:not(.pl-card-btn--view)')) return;
    show(card);
  },true);
  collection.addEventListener('keydown',event => {
    if (!['Enter',' '].includes(event.key)) return;
    const card = event.target.closest('.cur-playlist-carousel-card');
    if (card && event.target === card) show(card);
    const row = event.target.closest('.pl-list-row');
    if (row && event.target === row) { const selectedCard = cardForRow(row); if (selectedCard) { event.preventDefault(); show(selectedCard); window.selectPlaylist(selectedCard); } }
  },true);
  const listBody = document.getElementById('playlistListBody');
  function decoratePopupTracks(){
    tracks.querySelectorAll('.cur-pl-row:not([data-b-popup-track])').forEach(row=>{
      const cell=row.querySelector('.cur-pl-col-track'),artist=row.querySelector('.cur-pl-col-artist');if(!cell)return;
      row.dataset.bPopupTrack='true';const copy=document.createElement('span');copy.className='b-popup-track-copy';copy.append(...cell.childNodes);if(artist)copy.append(artist);
      const image=document.createElement('img');image.src='/api/music/thumb/track/'+encodeURIComponent(row.dataset.ratingKey||'');image.alt='';image.loading='lazy';image.addEventListener('error',()=>{image.src='/icons/next/music.svg';},{once:true});cell.replaceChildren(image,copy);
    });
  }
  const trackBody=document.getElementById('trackList');if(trackBody)new MutationObserver(decoratePopupTracks).observe(trackBody,{childList:true});decoratePopupTracks();
  function decorateList() {
    listBody?.querySelectorAll('.pl-list-row:not([data-next-list-ready])').forEach(row => {
      const card = cardForRow(row), cell = row.querySelector('.pl-list-col-name'); if (!card || !cell) return;
      row.dataset.nextListReady = 'true'; row.tabIndex = 0;
      row.setAttribute('aria-label','Open playlist ' + card.dataset.plTitle);
      const existing = [...cell.childNodes]; const copy = document.createElement('span'); copy.className = 'next-list-copy'; copy.append(...existing);
      addText(copy,'small',(card.dataset.playlistSourceType || card.dataset.playlistType || 'Curatorr').replaceAll('-',' ') + ' · ' + (card.dataset.playlistAudience || 'personal'),'next-list-source');
      addText(copy,'small',number(card.dataset.playlistTrackCount)+' tracks · '+number(card.dataset.playlistMissingCount)+' missing · updated '+date(card.dataset.playlistUpdatedAt),'next-list-inline-stats');
      const cover = artwork(card); cover.className = 'next-list-art'; cell.replaceChildren(cover,copy);
    });
  }
  if (listBody) { new MutationObserver(decorateList).observe(listBody,{childList:true}); decorateList(); }
})();
