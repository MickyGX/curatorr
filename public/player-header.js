// A compact view of the persistent engine, placed below the navigation.
export function installHeaderPlayer(document,send) {
 const sidebar=document.querySelector('.dash-sidebar');if(!sidebar)return;
 const host=document.createElement('div');host.className='header-mini-player';host.hidden=true;host.setAttribute('role','group');host.setAttribute('aria-label','Mini player');
 const controls=document.createElement('div');controls.className='header-mini-controls';controls.id='header-mini-controls';host.append(controls);
 const artwork=document.createElement('button');artwork.type='button';artwork.className='header-mini-art';artwork.setAttribute('aria-label','Now playing. Show bottom player');
 const image=document.createElement('img');image.alt='';image.src='/icons/next/music.svg';artwork.append(image);controls.append(artwork);artwork.addEventListener('click',()=>send({type:'curatorr:compact',compact:false}));
 image.addEventListener('error',()=>{if(image.getAttribute('src')!=='/icons/next/music.svg')image.src='/icons/next/music.svg';});
 const icons={previous:'M5 5v14M19 5l-11 7 11 7z',play:'M8 5v14l11-7z',pause:'M8 5v14M16 5v14',next:'M19 5v14M5 5l11 7-11 7z',queue:'M3 6h18M3 12h12M3 18h8',expand:'M4 14v6h16v-6M7 7l5-4 5 4M12 3v12'};
 const svg=path=>'<svg viewBox="0 0 24 24" aria-hidden="true" fill="none" stroke="currentColor" stroke-width="1.6" stroke-linecap="round" stroke-linejoin="round"><path d="'+path+'"/></svg>';
 const handle=document.createElement('button');handle.type='button';handle.className='header-mini-handle';handle.setAttribute('aria-controls',controls.id);const handleImage=document.createElement('img');handleImage.alt='';handleImage.src='/icons/next/music.svg';handle.append(handleImage);const chevron=document.createElement('span');chevron.innerHTML=svg('M7 14l5-5 5 5');handle.append(chevron);host.append(handle);let retracted=false,retractPending=false;handle.addEventListener('click',()=>send({type:'curatorr:mini-drawer',retracted:!retracted}));handleImage.addEventListener('error',()=>{if(handleImage.getAttribute('src')!=='/icons/next/music.svg')handleImage.src='/icons/next/music.svg';});
 const buttons={};let artKey='';
 for(const [action,label,key]of [['previous','Previous track','previous'],['toggle','Play','play'],['next','Next track','next'],['queue','Open Queue and Related','queue'],['expand','Show bottom player','expand']]){
  const button=document.createElement('button');button.type='button';button.setAttribute('aria-label',label);button.title=label;button.innerHTML=svg(icons[key]);buttons[action]=button;controls.append(button);
  button.addEventListener('click',()=>send(action==='queue'?{type:'curatorr:open-queue'}:action==='expand'?{type:'curatorr:compact',compact:false}:{type:'curatorr:command',action}));
 }
 sidebar.append(host);
 const window=document.defaultView;
 const onScroll=event=>{
  const target=event.target,pageScroll=target===document||target===document.documentElement||target===document.body||target?.matches?.('.dash-main,.dash-content');
  if(!pageScroll||host.hidden||retracted||retractPending||(host.getClientRects&&!host.getClientRects().length))return;
  retractPending=true;send({type:'curatorr:mini-drawer',retracted:true});
 };
 window.addEventListener('scroll',onScroll,{capture:true,passive:true});window.addEventListener('pagehide',()=>window.removeEventListener('scroll',onScroll,true),{once:true});
 window.addEventListener('message',event=>{
  if(event.origin!==window.location.origin||event.source!==window.parent||event.data?.type!=='curatorr:header-state')return;
  const state=event.data;retractPending=false;host.hidden=!state.compact||!state.track;retracted=state.retracted===true;host.classList.toggle('is-retracted',retracted);controls.inert=retracted;controls.setAttribute('aria-hidden',String(retracted));handle.setAttribute('aria-expanded',String(!retracted));handle.setAttribute('aria-label',retracted?'Show mini player controls':'Hide mini player controls');handle.title=retracted?'Show mini player controls':'Hide mini player controls';handleImage.hidden=!retracted;
  const title=state.track?state.track.title+' · '+state.track.artist:'';host.title=title;
  host.setAttribute('aria-label',state.track?'Mini player: '+state.track.title+' by '+state.track.artist:'Mini player');
  artwork.setAttribute('aria-label',state.track?'Now playing: '+title+'. Show bottom player':'Now playing. Show bottom player');artwork.title=title+' · Show bottom player';
  const key=String(state.track?.key||'');if(key!==artKey){artKey=key;image.src=handleImage.src=key?'/api/music/thumb/track/'+encodeURIComponent(key):'/icons/next/music.svg';}
  const label=state.paused?'Play':'Pause';if(buttons.toggle.getAttribute('aria-label')!==label){buttons.toggle.innerHTML=svg(state.paused?icons.play:icons.pause);buttons.toggle.setAttribute('aria-label',label);buttons.toggle.title=label;}
  buttons.next.disabled=!state.canNext;
 });
 send({type:'curatorr:header-ready'});
}
