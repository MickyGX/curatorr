import {createMiniPreferences} from './player-preferences.js';
import {progressPath} from './player-progress.js';
const $=id=>document.getElementById(id),room=$('workspace-room'),content=$('workspace-content'),mini=$('mini-player');
const routes=new Set(['/overview','/report','/discover','/history','/playlists','/library','/tracks','/artists','/settings','/user-settings','/users','/blend','/listening-room']);
const preferences=createMiniPreferences({document,fetch:window.fetch.bind(window),csrf:document.body.dataset.csrf});
let compact=false;
let contentPath='',path='',roomReady=false,pendingSelection=null,state=null,identity=document.body.dataset.identity;
function safePath(value){try{const url=new URL(value,location.origin);return url.origin===location.origin&&routes.has(url.pathname)&&url.searchParams.get('ui')!=='classic'?url.pathname+url.search+url.hash:null;}catch{return null;}}
function tell(message){if(room.contentWindow)room.contentWindow.postMessage(message,location.origin);}
function ensureRoom(){if(!room.getAttribute('src'))room.src='/listening-room';}
window.addEventListener('storage',event=>{if(!['curatorr-theme','curatorr-brand-theme'].includes(event.key))return;const theme=localStorage.getItem('curatorr-theme'),brand=localStorage.getItem('curatorr-brand-theme');if(['day','night'].includes(theme))document.documentElement.dataset.theme=theme;if(brand)document.documentElement.dataset.brandTheme=brand;tell({type:'curatorr:theme',theme,brand});});
function navigate(value,push=true){preferences.close();const next=safePath(value);if(!next)return;path=next;const full=new URL(path,location.origin).pathname==='/listening-room';if(full){ensureRoom();room.hidden=false;content.hidden=true;$('workspace-loading').hidden=roomReady;tell({type:'curatorr:room-visible',visible:true});}else{room.hidden=true;content.hidden=false;const current=contentPath;if(current!==path){$('workspace-loading').hidden=false;contentPath=path;content.src=path;}else $('workspace-loading').hidden=true;tell({type:'curatorr:room-visible',visible:false});}if(push&&location.pathname+location.search+location.hash!==path)history.pushState({},'',path);render();}
function render(){const visible=!!state?.track&&!compact;
 const header={type:'curatorr:header-state',compact,track:state?.track?{title:state.track.title,artist:state.track.artist}:null,paused:state?.paused??true,canNext:!!state?.canNext};
 for(const frame of [content,room])frame.contentWindow?.postMessage(header,location.origin);
mini.hidden=!visible;document.body.classList.toggle('has-mini',visible);if(!state)return;const t=state.track;preferences.setTrack(t?.key||'');$('mini-title').textContent=t?.title||'Listening Room';$('mini-artist').textContent=t?.artist||'';const art=$('mini-art');if(t){const src='/api/music/thumb/album?'+new URLSearchParams({artist:t.artist,album:t.album,noArtistFallback:'1'});if(art.getAttribute('src')!==src){art.hidden=false;art.src=src;art.onerror=()=>art.hidden=true;}}else art.hidden=true;$('mini-play').innerHTML=state.paused?"<svg viewBox=\"0 0 24 24\" width=\"18\" height=\"18\" aria-hidden=\"true\" fill=\"none\" stroke=\"currentColor\" stroke-width=\"1.6\" stroke-linecap=\"round\" stroke-linejoin=\"round\"><path d=\"M8 5v14l11-7z\"/></svg>":"<svg viewBox=\"0 0 24 24\" width=\"18\" height=\"18\" aria-hidden=\"true\" fill=\"none\" stroke=\"currentColor\" stroke-width=\"1.6\" stroke-linecap=\"round\" stroke-linejoin=\"round\"><path d=\"M8 5v14M16 5v14\"/></svg>";$('mini-play').setAttribute('aria-label',state.paused?'Play':'Pause');$('mini-shuffle').setAttribute('aria-pressed',String(!!state.shuffle));$('mini-shuffle').disabled=!t;$('mini-repeat').setAttribute('aria-pressed',String((state.repeat||'off')!=='off'));$('mini-repeat').setAttribute('aria-label','Repeat '+(state.repeat||'off'));$('mini-repeat').disabled=!t;$('mini-repeat-one').hidden=state.repeat!=='one';$('mini-previous').disabled=!t;$('mini-next').disabled=!state.canNext;$('mini-play').disabled=!t;const duration=state.duration||0,position=state.position||0;$('mini-time').textContent=fmt(position)+' / '+fmt(duration);$('mini-seek').value=duration?String(Math.round(position/duration*1000)):'0';$('mini-seek').disabled=!state.seekable;$('mini-seek').setAttribute('aria-valuetext',fmt(position)+' of '+fmt(duration));for(const id of ['mini-wave-base','mini-wave-played'])$(id).setAttribute('d',progressPath(!state.paused));$('mini-wave-played').style.clipPath=`inset(0 ${duration?Math.max(0,100-position/duration*100):100}% 0 0)`;$('mini-volume').value=String(Math.round((state.volume??.65)*100));$('mini-mute').setAttribute('aria-label',state.muted?'Unmute':'Mute');$('mini-status').textContent=state.status||'';}
function fmt(n){return Math.floor((n||0)/60)+':'+String(Math.floor((n||0)%60)).padStart(2,'0');}
window.addEventListener('message',event=>{
 if(event.origin!==location.origin||![room.contentWindow,content.contentWindow].includes(event.source))return;const m=event.data||{};
 if(m.type==='curatorr:page'){
  if(m.identity&&m.identity!==identity){tell({type:'curatorr:command',action:'stop'});location.replace(safePath(m.path)||'/overview');return;}
  if(event.source===room.contentWindow){if(!room.hidden)$('workspace-loading').hidden=true;}
  else{const next=safePath(m.path);if(next){contentPath=next;if(content.hidden)return;path=next;history.replaceState({},'',next);document.title=m.title||'Curatorr';$('workspace-loading').hidden=true;render();}}
 }else if(m.type==='curatorr:engine-ready'&&event.source===room.contentWindow){roomReady=true;tell({type:'curatorr:room-visible',visible:!room.hidden});if(pendingSelection){tell({type:'curatorr:selection',selection:pendingSelection});pendingSelection=null;}}
 else if(m.type==='curatorr:location'&&event.source===content.contentWindow&&!content.hidden){const next=safePath(m.path);if(next){path=next;contentPath=next;history[m.replace?'replaceState':'pushState']({},'',next);render();}}
 else if(m.type==='curatorr:header-ready')render();
 else if(m.type==='curatorr:compact'){compact=!!m.compact;preferences.close();render();}
 else if(m.type==='curatorr:command'&&['toggle','previous','next'].includes(m.action))tell({type:'curatorr:command',action:m.action});
 else if(m.type==='curatorr:navigate')navigate(m.path);
 else if(m.type==='curatorr:leave'){tell({type:'curatorr:command',action:'stop'});const url=new URL(m.path,location.origin);if(url.origin===location.origin)location.assign(url.href);}
 else if(m.type==='curatorr:play'){pendingSelection=m.selection;ensureRoom();if(roomReady){tell({type:'curatorr:selection',selection:pendingSelection});pendingSelection=null;}}
 else if(m.type==='curatorr:state'&&event.source===room.contentWindow){state=m.state;render();}
});
content.addEventListener('load',()=>{try{const url=new URL(content.contentWindow.location.href);if(url.origin!==location.origin||!routes.has(url.pathname)){tell({type:'curatorr:command',action:'stop'});if(url.origin===location.origin)location.replace(url.href);}}catch{}});
$('mini-compact').addEventListener('click',()=>{compact=true;preferences.close();render();});
$('mini-open').addEventListener('click',()=>navigate('/listening-room'));
for(const [id,action]of [['mini-play','toggle'],['mini-next','next'],['mini-previous','previous'],['mini-mute','mute'],['mini-stop','stop'],['mini-shuffle','shuffle'],['mini-repeat','repeat']])$(id).addEventListener('click',()=>tell({type:'curatorr:command',action}));
$('mini-seek').addEventListener('input',()=>tell({type:'curatorr:command',action:'seek',value:Number($('mini-seek').value)/1000}));$('mini-volume').addEventListener('input',()=>tell({type:'curatorr:command',action:'volume',value:Number($('mini-volume').value)/100}));
window.addEventListener('popstate',()=>navigate(location.pathname+location.search+location.hash,false));
window.addEventListener('beforeunload',event=>{if(state&&!state.paused){event.preventDefault();event.returnValue='';}});
const initial=new URLSearchParams(location.search),start=safePath(initial.get('path'))||'/listening-room';history.replaceState({},'',start);navigate(start,false);
