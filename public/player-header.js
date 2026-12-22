// A compact view of the same persistent engine, never a second audio player.
export function installHeaderPlayer(document,send) {
 const sidebar=document.querySelector('.dash-sidebar');if(!sidebar)return;
 const host=document.createElement('div');host.className='header-mini-player';host.hidden=true;host.setAttribute('role','group');host.setAttribute('aria-label','Mini player');
 const icons={previous:'M5 5v14M19 5l-11 7 11 7z',play:'M8 5v14l11-7z',pause:'M8 5v14M16 5v14',next:'M19 5v14M5 5l11 7-11 7z',queue:'M3 6h18M3 12h12M3 18h8',expand:'M4 14v6h16v-6M7 7l5-4 5 4M12 3v12'};
 const svg=path=>'<svg viewBox="0 0 24 24" aria-hidden="true" fill="none" stroke="currentColor" stroke-width="1.6" stroke-linecap="round" stroke-linejoin="round"><path d="'+path+'"/></svg>';
 const buttons={};
 for(const [action,label,key]of [['previous','Previous track','previous'],['toggle','Play','play'],['next','Next track','next'],['queue','Open Queue and Related','queue'],['expand','Show bottom player','expand']]){
  const button=document.createElement('button');button.type='button';button.setAttribute('aria-label',label);button.title=label;button.innerHTML=svg(icons[key]);buttons[action]=button;host.append(button);
  button.addEventListener('click',()=>send(action==='queue'?{type:'curatorr:open-queue'}:action==='expand'?{type:'curatorr:compact',compact:false}:{type:'curatorr:command',action}));
 }
 sidebar.insertBefore(host,sidebar.querySelector('.b-notification-host')||sidebar.querySelector('.dash-user'));
 const window=document.defaultView;
 window.addEventListener('message',event=>{
  if(event.origin!==window.location.origin||event.source!==window.parent||event.data?.type!=='curatorr:header-state')return;
  const state=event.data;host.hidden=!state.compact||!state.track;
  host.title=state.track?state.track.title+' · '+state.track.artist:'';
  host.setAttribute('aria-label',state.track?'Mini player: '+state.track.title+' by '+state.track.artist:'Mini player');
  const label=state.paused?'Play':'Pause';if(buttons.toggle.getAttribute('aria-label')!==label){buttons.toggle.innerHTML=svg(state.paused?icons.play:icons.pause);buttons.toggle.setAttribute('aria-label',label);buttons.toggle.title=label;}
  buttons.next.disabled=!state.canNext;
 });
 send({type:'curatorr:header-ready'});
}
