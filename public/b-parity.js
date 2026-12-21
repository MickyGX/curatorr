// B layout adapters retain the original controls and their event handlers.
(() => {
  if (!document.body.classList.contains('ui-next')) return;
  const status=document.querySelector('.main-window-status'), menu=document.querySelector('.user-menu');
  if(status&&menu){const tools=document.createElement('div');tools.className='next-shell-tools';tools.append(status);menu.append(tools);}
  const reportSlot=document.querySelector('.b-report-period-slot');
  if(reportSlot){const bar=document.querySelector('.lr-period-bar');if(bar)reportSlot.append(bar);}
  const playlistContent=document.querySelector('.cur-playlists-page');
  const playlistHeader=document.querySelector('.dash-content--playlists .cur-panel-header--playlist-carousel');
  if(playlistHeader&&!document.querySelector('.playlists-b')){
    const collection=playlistHeader.closest('.cur-panel'),intro=collection.parentElement.querySelector('.next-intro'),track=collection.querySelector('.cur-playlist-carousel-track');
    if(intro){const title=intro.querySelector('h1');title.replaceChildren('Good music.',document.createElement('br'),'Ready when you are.');intro.classList.add('b-playlists-intro');intro.querySelector('.next-eyebrow').textContent='Made for your listening';
      const create=playlistHeader.querySelector('[title="Create smart playlist"]');if(create){const button=document.createElement('button');button.type='button';button.className='btn btn-primary b-build-playlist';button.textContent='Build a playlist';button.addEventListener('click',()=>create.click());intro.append(button);}}
    const summary=document.createElement('div');summary.className='b-playlist-summary';const tabs=document.createElement('nav');tabs.className='b-library-scopes b-playlist-scopes';tabs.setAttribute('aria-label','Playlist collection');playlistHeader.before(summary,tabs);
    let scope='all';const cards=()=>[...collection.querySelectorAll('.cur-playlist-carousel-card')];
    const isImport=c=>Boolean(c.dataset.playlistSourceType||c.dataset.playlistSourceRef)||c.dataset.playlistType==='external';
    const scopes=[['all','All playlists'],['generated','Generated'],['imported','Imported'],['shared','Shared'],['attention','Needs attention']];
    const choices=scopes.map(([key,label])=>{const b=document.createElement('button');b.type='button';b.textContent=label;b.addEventListener('click',()=>{scope=key;apply();window.renderPlaylistList?.();});tabs.append(b);return b;});
    const sort=document.createElement('select');sort.className='b-playlist-sort';sort.setAttribute('aria-label','Sort playlists');for(const [key,label] of [['recent','Recently synced'],['title','Playlist name'],['tracks','Most tracks']]){const option=document.createElement('option');option.value=key;option.textContent=label;sort.append(option);}collection.querySelector('.pl-view-toolbar')?.append(sort);
    function apply(){
      const all=cards();choices.forEach((b,i)=>b.setAttribute('aria-pressed',String(scopes[i][0]===scope)));
      const match=c=>scope==='all'||scope==='imported'&&isImport(c)||scope==='generated'&&!isImport(c)||scope==='shared'&&c.dataset.playlistAudience==='global'||scope==='attention'&&Number(c.dataset.playlistMissingCount)>0;
      all.forEach(c=>c.classList.toggle('b-playlist-filtered',!match(c)));
      collection.querySelectorAll('.pl-list-row').forEach(row=>{const card=all.find(c=>c.dataset.plKey===row.dataset.plKey);row.classList.toggle('b-playlist-filtered',Boolean(card&&!match(card)));});
      summary.replaceChildren();for(const [count,label] of [[all.length,'active playlists'],[all.filter(c=>!isImport(c)).length,'generated mixes'],[all.filter(c=>Number(c.dataset.playlistMissingCount)>0).length,'with missing tracks']]){const item=document.createElement('span'),n=document.createElement('strong');n.textContent=count;item.append(n,' '+label);summary.append(item);}
    }
    sort.addEventListener('change',()=>{const sorted=cards().sort((a,b)=>sort.value==='title'?a.dataset.plTitle.localeCompare(b.dataset.plTitle):sort.value==='tracks'?Number(b.dataset.playlistTrackCount)-Number(a.dataset.playlistTrackCount):Number(b.dataset.playlistUpdatedAt)-Number(a.dataset.playlistUpdatedAt));sorted.forEach(card=>track.append(card));apply();window.setNextPlaylistSort?.(sort.value);});
    new MutationObserver(apply).observe(collection.querySelector('#playlistListBody')||collection.querySelector('.pl-list-body')||track,{childList:true});apply();
  }
  const tracksContent=document.querySelector('.dash-content--tracks');
  if(tracksContent){
    const table=tracksContent.querySelector('#trackTable'),panel=table?.closest('.cur-panel'),intro=tracksContent.querySelector('.next-intro');
    if(panel&&intro){
      intro.querySelector('h1').textContent='Tracks';intro.querySelector('.next-eyebrow').textContent='Your library';intro.querySelector('p').textContent='Your whole library. Your own listening context.';
      intro.after(panel);panel.classList.add('b-library-panel');
      const scopes=panel.querySelector('.b-library-scopes');if(scopes)panel.before(scopes);
      const header=panel.querySelector(':scope > .cur-panel-header');if(header){const details=document.createElement('details');details.className='b-library-page-tools';const summary=document.createElement('summary');summary.textContent='Filter the current page and table help';details.append(summary,header);const explainer=panel.querySelector('.cur-score-explainer');if(explainer)details.append(explainer);panel.append(details);}
      const views=panel.querySelector('.next-track-views'),pager=panel.querySelector('.next-library-pager');if(views&&pager){pager.append(views);}
    }
  }
  const overviewContent=document.querySelector('.dash-content--overview'),profile=overviewContent?.querySelector(':scope > .ov-profile');
  if(profile){const details=document.createElement('details');details.className='b-lifetime-summary';const summary=document.createElement('summary');summary.textContent='Lifetime listening, membership and top track';details.append(summary);overviewContent.append(details);details.append(profile);}
  const recommendations=document.querySelector('.cur-panel--artist-pipeline'),recommendationsHeading=document.getElementById('b-recommendations');
  if(recommendations&&recommendationsHeading){recommendationsHeading.after(recommendations);recommendations.classList.add('b-recommendation-cards');}
  const profileContent=document.querySelector('.next-profile-content');
  if(profileContent){
    const cards=[...profileContent.querySelectorAll('.settings-card')],nav=document.createElement('nav');nav.className='b-profile-sections';nav.setAttribute('aria-label','Profile sections');
    const groups=[['Account',/profile|password|avatar|account/i],['Music',/artist|genre|curation|playlist|filter/i],['Connections',/last.fm|listenbrainz|tidal|spotify|import|history|backfill/i],['Appearance',/theme|appearance/i]];
    const assigned=cards.map(card=>{const title=card.querySelector('.settings-card-title')?.textContent||'';return Math.max(0,groups.findIndex(g=>g[1].test(title)));});
    function choose(index){cards.forEach((card,i)=>{card.hidden=assigned[i]!==index;});[...nav.children].forEach((b,i)=>b.setAttribute('aria-pressed',String(Number(b.dataset.group)===index)));}
    groups.forEach(([label],i)=>{if(!assigned.includes(i))return;const button=document.createElement('button');button.type='button';button.className='btn btn-ghost';button.textContent=label;button.dataset.group=i;button.addEventListener('click',()=>choose(i));nav.append(button);});
    profileContent.querySelector('.next-intro')?.after(nav);choose(assigned[0]||0);
  }
  const settings=document.querySelector('.dash-content--settings');
  if(!settings)return;
  const tabs=settings.querySelector('.settings-tabs');
  if(!tabs)return;
  const buttons=[...tabs.querySelectorAll('.settings-tab-btn')];
  const categories=[
    ['server','Server','Identity and analysis','next/settings.svg',['general']],
    ['connections','Connections','Services and library','next/settings.svg',['plex','jellyfin','emby','navidrome','tautulli','music-assistant','lidarr']],
    ['curation','Curation','Playlists and discovery','music.svg',['smart-playlist','discovery']],
    ['people','Users','Listening, accounts and permissions','user-profile.svg',['users']],
    ['jobs','Jobs','Schedules and background tasks','activity-queue.svg',['jobs']],
    ['activity','Activity','Logs and app details','activity-queue.svg',['logs','about']],
    ['appearance','Appearance','Theme and density','settings.svg',['appearance']]
  ].filter(c=>buttons.some(b=>c[4].includes(b.dataset.tab)));
  const nav=document.createElement('nav');nav.className='b-settings-categories';nav.setAttribute('aria-label','Settings categories');
  tabs.before(nav);tabs.classList.add('b-settings-subnav');tabs.setAttribute('aria-label','Settings in this category');
  const intro=settings.querySelector('.next-intro');
  if(intro){intro.querySelector('.next-eyebrow').textContent='Administrator workspace';intro.querySelector('h1').textContent='Server settings';intro.querySelector('p').textContent='Connections, people and curation. Clearly separated.';}
  const note=document.createElement('div');note.className='b-settings-note';
  const strong=document.createElement('strong');strong.textContent='Server connection ≠ listener sign-in';note.append(strong,document.createElement('br'),'The saved source connection reads your library. Signing in with your music account identifies the listener and owns their history, preferences and personal playlists. Each instance uses one primary source.');
  tabs.after(note);
  let connectionsLanding=false;
  const services=document.createElement('section');services.className='b-connections-overview';services.hidden=true;
  const servicesTitle=document.createElement('h2');servicesTitle.textContent='Connected services';
  const servicesHelp=document.createElement('p');servicesHelp.textContent='Manage connections separately from your primary source and listener accounts.';
  services.append(servicesTitle,servicesHelp);tabs.after(services);
  const purposes={tautulli:'Listening history backup','music-assistant':'Additional playback source',lidarr:'Library requests and acquisition'};
  buttons.filter(b=>categories.find(c=>c[0]==='connections')?.[4].includes(b.dataset.tab)).forEach(original=>{
    const row=document.createElement('div');row.className='b-service-row';
    const copy=document.createElement('span'),name=document.createElement('strong'),help=document.createElement('small');
    name.textContent=original.textContent.trim();help.textContent=purposes[original.dataset.tab]||'Service configuration';copy.append(name,help);
    const details=document.createElement('button');details.type='button';details.className='btn btn-ghost';details.textContent='Details';details.setAttribute('aria-label','Manage '+name.textContent);
    details.addEventListener('click',()=>{connectionsLanding=false;original.click();sync();});row.append(copy,details);services.append(row);
  });
  const choices=categories.map(category=>{
    const button=document.createElement('button');button.type='button';button.className='b-settings-category';
    const image=document.createElement('img');image.src='/icons/'+category[3];image.alt='';image.addEventListener('error',()=>{image.src='/icons/settings.svg';},{once:true});
    const title=document.createElement('strong');title.textContent=category[1];const description=document.createElement('small');description.textContent=category[2];
    button.append(image,title,description);nav.append(button);
    button.addEventListener('click',()=>{
      const active=buttons.find(b=>b.classList.contains('is-active')&&category[4].includes(b.dataset.tab));
      (active||buttons.find(b=>category[4].includes(b.dataset.tab)))?.click();connectionsLanding=category[0]==='connections';sync();
    });return button;
  });
  function sync(){
    const active=buttons.find(b=>b.classList.contains('is-active'));
    const index=Math.max(0,categories.findIndex(c=>c[4].includes(active?.dataset.tab)));
    buttons.forEach(b=>{b.hidden=!categories[index][4].includes(b.dataset.tab);b.setAttribute('aria-selected',String(b===active));});
    choices.forEach((button,i)=>button.setAttribute('aria-pressed',String(i===index)));
    note.hidden=categories[index][0]!=='server';
    services.hidden=!(connectionsLanding&&categories[index][0]==='connections');
    settings.classList.toggle('b-show-connections',!services.hidden);
  }
  buttons.forEach(b=>b.addEventListener('click',()=>{connectionsLanding=false;sync();}));
  const observer=new MutationObserver(sync);buttons.forEach(b=>observer.observe(b,{attributes:true,attributeFilter:['class']}));sync();
  // Advanced analysis stays in its existing form so every field is still saved.
  const general=settings.querySelector('.settings-tab-panel[data-tab="general"] .settings-form');
  if(general){const cards=[...general.querySelectorAll(':scope > .settings-card')];if(cards.length>1){const advanced=document.createElement('details');advanced.className='b-settings-advanced';const summary=document.createElement('summary');summary.textContent='Track analysis and advanced server options';advanced.append(summary);cards[1].before(advanced);cards.slice(1).forEach(card=>advanced.append(card));general.addEventListener('invalid',event=>{if(advanced.contains(event.target))advanced.open=true;},true);}}
  const identity=general?.querySelector('.settings-card'),nameField=identity?.querySelector('input[name="serverName"]')?.closest('label');
  if(identity&&nameField){const label=document.createElement('label');label.className='field';const caption=document.createElement('span');caption.textContent='Primary media source';const input=document.createElement('input');input.readOnly=true;input.value=buttons.find(b=>['plex','jellyfin','emby','navidrome'].includes(b.dataset.tab))?.textContent.trim()||'Music server';label.append(caption,input);nameField.after(label);}
  const curation=settings.querySelector('.settings-tab-panel[data-tab="smart-playlist"] .settings-card'),thresholds=curation?.querySelector('.cur-tier-table-wrap');
  if(curation&&thresholds){const advanced=document.createElement('details');advanced.className='b-settings-advanced';const summary=document.createElement('summary');summary.textContent='Advanced curation controls';advanced.append(summary);const children=[...curation.children],start=children.indexOf(thresholds);thresholds.before(advanced);children.slice(start).forEach(child=>advanced.append(child));curation.querySelector('.settings-card-title').textContent='Curation defaults';curation.closest('form')?.addEventListener('invalid',event=>{if(advanced.contains(event.target))advanced.open=true;},true);}
})();
