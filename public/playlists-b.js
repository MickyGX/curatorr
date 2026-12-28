import {playlistGroup,playlistMatches,comparePlaylists} from './playlist-collection.js';
const page=document.querySelector('.dash-content--playlists.playlists-b');
if(page){
 const collection=document.getElementById('playlistCarouselPanel'),track=document.getElementById('playlistCarouselTrack'),header=collection?.querySelector('.cur-panel-header--playlist-carousel'),tools=document.getElementById('b-playlist-tools'),toolbar=document.getElementById('b-playlist-toolbar');
 const search=document.getElementById('playlistSearchInput')||Object.assign(document.createElement('input'),{type:'search',id:'playlistSearchInput'});
 search.placeholder='Find a playlist…';search.setAttribute('aria-label','Search playlists');document.getElementById('b-playlist-search').append(search);
 if(header){header.querySelector('.cur-panel-toggle')?.remove();document.getElementById('b-playlist-tools-content').append(header);}
 document.getElementById('b-build-playlist').addEventListener('click',()=>header?.querySelector('[title="Create smart playlist"]')?.click());
 collection?.querySelector('.pl-view-toolbar')?.remove();
 document.getElementById('playlistListWrap')?.setAttribute('hidden','');
 const listView=document.getElementById('playlistListView');if(listView)listView.hidden=true;
 track?.classList.add('playlist-grid');
 let scope=new URLSearchParams(location.search).get('scope')||'all',view='artwork';if(!['all','generated','imported','shared','attention'].includes(scope))scope='all';try{view=localStorage.getItem('curatorr-b-playlist-view')==='list'?'list':'artwork';}catch{}
 const cards=()=>[...(track?.querySelectorAll('.cur-playlist-carousel-card')||[])];
 const n=v=>Number(v||0).toLocaleString(),date=v=>Number(v)?new Date(Number(v)).toLocaleDateString('en-GB',{day:'numeric',month:'short',timeZone:'UTC'}):'Not synced';
 const text=(parent,tag,value,cls)=>{const e=document.createElement(tag);e.textContent=value;if(cls)e.className=cls;parent.append(e);return e;};
 function decorate(card){
   if(!card.querySelector('.b-card-source')){const old=document.createElement('div');old.className='b-card-source';old.append(...card.childNodes);card.append(old);card.classList.add('mix-card');}
   card.querySelector(':scope>.playlist-mosaic')?.remove();card.querySelector(':scope>.mix-copy')?.remove();
   const data=card.dataset,mosaic=document.createElement('div');mosaic.className='playlist-mosaic';mosaic.setAttribute('aria-label','Album artwork collage from stored playlist tracks');
   const images=[...card.querySelectorAll('.b-card-source .next-playlist-collage img')];
   const fallback=card.querySelector('.b-card-source .cur-playlist-carousel-art > img');
   const stored=fallback?.getAttribute('src')?.startsWith('/api/music/playlists/artwork/');
   if(stored)mosaic.setAttribute('aria-label','Playlist cover');
   for(const original of (stored?[fallback]:images.length?images:fallback?[fallback]:[]).slice(0,4)){const image=original.cloneNode();image.className='mosaic-cover';image.alt='';image.loading='lazy';mosaic.append(image);}
   if(!mosaic.children.length){const image=document.createElement('img');image.src='/icons/next/playlists.svg';image.alt='';image.className='mosaic-cover cover-fallback';mosaic.append(image);}
   const copy=document.createElement('span');copy.className='mix-copy';text(copy,'span',playlistGroup(data)+' · '+(data.playlistAudience||'personal'),'eyebrow');text(copy,'strong',data.plTitle||'Playlist');
   text(copy,'span',n(data.playlistTrackCount)+' tracks · '+(data.playlistSourceType||data.playlistType||'Curatorr').replaceAll('-',' '),'mix-meta');
   const bottom=document.createElement('span');bottom.className='mix-bottom';text(bottom,'small',data.playlistKind==='draft'?'Draft saved in Curatorr':data.playlistActive==='false'?'Disabled':'Synced '+date(data.playlistUpdatedAt));
   text(bottom,'span',Number(data.playlistMissingCount)>0?n(data.playlistMissingCount)+' missing':'No missing tracks','status '+(Number(data.playlistMissingCount)>0?'half-decent':'decent'));copy.append(bottom);card.append(mosaic,copy);
   const input=card.querySelector('.b-card-source input[type="checkbox"]');if(input&&!card.querySelector(':scope>.b-playlist-select')){const label=input.closest('label');if(label){label.classList.add('b-playlist-select');card.append(label);}}
 }
 function apply(){
   const all=cards(),sort=document.getElementById('b-playlist-sort').value,ordered=[...all].sort((a,b)=>comparePlaylists(a.dataset,b.dataset,sort));
   if(ordered.some((card,index)=>card!==all[index]))for(const card of ordered)track.append(card);
   let visible=0;for(const card of ordered){const match=playlistMatches(card.dataset,{scope,search:search.value})&&(!window.cardMatchesPlaylistFilters||window.cardMatchesPlaylistFilters(card));card.classList.toggle('b-collection-hidden',!match);if(match)visible++;}
   page.classList.toggle('b-playlists-list',view==='list');page.classList.toggle('b-playlists-manage',tools.open);
   page.querySelectorAll('[data-b-scope]').forEach(button=>{const active=button.dataset.bScope===scope;button.classList.toggle('active',active);button.setAttribute('aria-pressed',String(active));});
   page.querySelectorAll('[data-b-view]').forEach(button=>button.setAttribute('aria-pressed',String(button.dataset.bView===view)));
   document.getElementById('b-playlist-count').textContent=visible+(visible===1?' playlist':' playlists');
   window.updateSelectionBar?.(); const summary=document.getElementById('b-playlist-summary');summary.replaceChildren();
   for(const [count,label]of [[all.filter(c=>c.dataset.playlistActive!=='false'&&c.dataset.playlistKind!=='draft').length,'active playlists'],[all.filter(c=>playlistGroup(c.dataset)==='generated').length,'generated mixes'],[all.filter(c=>Number(c.dataset.playlistMissingCount)>0).length,'with missing tracks']]){
     const e=document.createElement(label==='with missing tracks'?'button':'span');if(e.tagName==='BUTTON'){e.type='button';e.addEventListener('click',()=>{scope='attention';apply();});}text(e,'strong',n(count));e.append(' '+label+(e.tagName==='BUTTON'?' →':''));summary.append(e);
   }
   text(summary,'small','Stored values · live sync not checked');
   let empty=document.getElementById('b-playlist-empty');if(!empty){empty=document.createElement('p');empty.id='b-playlist-empty';empty.className='empty';empty.textContent='No playlists match this view.';track?track.after(empty):collection?.append(empty);}empty.hidden=visible>0;
 }
 for(const card of cards())decorate(card);
 page.addEventListener('click',event=>{if(event.target.closest('[data-playlist-type-filter],[data-playlist-status-filter]'))apply();}); search.addEventListener('input',apply);document.getElementById('b-playlist-sort').addEventListener('change',apply);tools.addEventListener('toggle',apply);
 page.querySelectorAll('[data-b-scope]').forEach(button=>button.addEventListener('click',()=>{scope=button.dataset.bScope;apply();}));
 page.querySelectorAll('[data-b-view]').forEach(button=>button.addEventListener('click',()=>{view=button.dataset.bView;apply();try{localStorage.setItem('curatorr-b-playlist-view',view);}catch{}}));
 if(track)new MutationObserver(records=>{for(const record of records){const card=record.target.closest?.('.cur-playlist-carousel-card');if(card&&record.type==='attributes')decorate(card);}for(const card of cards())if(!card.querySelector('.b-card-source'))decorate(card);apply();}).observe(track,{childList:true,subtree:true,attributes:true,attributeFilter:['data-pl-title','data-playlist-track-count','data-playlist-missing-count','data-playlist-updated-at','data-playlist-active','data-playlist-state']});
 apply();
}


