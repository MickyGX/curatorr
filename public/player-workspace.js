import {createFlowRenderer} from './player-flow.js';
import {renderUpNext} from './player-up-next.js';
import {mountPlayerSettings} from './player-settings.js';
import {createMiniPreferences} from './player-preferences.js';
import {progressPath} from './player-progress.js';
import {createPlayerHost} from './player-host.js';
import {mountQueuePanel} from './player-queue-panel.js';
const $=id=>document.getElementById(id),room=$('workspace-room'),content=$('workspace-content'),mini=$('mini-player'),dialog=$('player-queue-drawer'),backdrop=$('queue-backdrop');
const routes=new Set(['/overview','/report','/discover','/history','/playlists','/library','/tracks','/artists','/settings','/user-settings','/users','/blend','/listening-room']);
const preferences=createMiniPreferences({document,fetch:window.fetch.bind(window),csrf:document.body.dataset.csrf});
let roomNow={key:'',visible:false};
let compact=false,miniRetracted=false,contentPath='',path='',roomReady=false,state=null,identity=document.body.dataset.identity,queueTrigger=null;
const canSave=document.body.dataset.canSave==='1';
const panel=mountQueuePanel({root:$('queue-panel'),send:queueCommand,fetch:window.fetch.bind(window),csrf:document.body.dataset.csrf,canSave});panel.setActive(false);
let playerSettings,flowRenderer,playerAppearance={};
function appearance(value){playerAppearance=value;document.body.classList.toggle('player-flowing',value.progressStyle==='flowing');document.body.classList.toggle('player-art-background',value.artBackground===true);render();}
const host=createPlayerHost({enabled:canSave,audio:$('workspace-audio'),document,window,onState:value=>{state={...state,...value,queue:value.queue||state?.queue||[],canSave};render();panel.update(state);playerSettings?.update(state);tell({type:'curatorr:player-state',state:{...value,canSave}});}});
flowRenderer=createFlowRenderer({root:$('mini-flow'),window,document,sample:()=>host.sample(1),getState:()=>state});
playerSettings=mountPlayerSettings({document,window,host,getState:()=>state,onPreferences:preferences=>{appearance(preferences);tell({type:'curatorr:room-preferences',preferences});}});
appearance(playerSettings.preferences());
function safePath(value){try{const url=new URL(value,location.origin);return url.origin===location.origin&&routes.has(url.pathname)&&url.searchParams.get('ui')!=='classic'?url.pathname+url.search+url.hash:null;}catch{return null;}}
function tell(message){if(message.type==='curatorr:command'){if(canSave)host.engine.command(message.action,message.value);return;}room.contentWindow?.postMessage(message,location.origin);}
function ensureRoom(){if(!room.getAttribute('src')){roomReady=false;room.src='/listening-room';}}
function openQueue(tab='next'){queueTrigger=document.activeElement;backdrop.hidden=false;if(!dialog.open)dialog.show();panel.setActive(true);panel.update({...host.engine.snapshot(true),canSave});panel.showTab(tab);$('queue-drawer-close').focus();}
function closeQueue(){if(dialog.open)dialog.close();}
dialog.addEventListener('close',()=>{backdrop.hidden=true;panel.setActive(false);queueTrigger?.focus();});backdrop.addEventListener('click',closeQueue);$('queue-drawer-close').addEventListener('click',closeQueue);
document.addEventListener('keydown',event=>{if(event.key==='Escape'&&dialog.open&&!document.querySelector('.player-queue-menu:popover-open')){event.preventDefault();closeQueue();}});
function queueCommand(command){if(!canSave){navigate('/listening-room');return;}if(host.ready)host.ready.then(()=>applyQueueCommand(command));else applyQueueCommand(command);}
function applyQueueCommand(command){const c=command||{},engine=host.engine,snapshot=engine.snapshot(true);switch(c.action){
 case'queue-replace':if(Array.isArray(c.tracks))engine.setQueue(c.tracks,Number(c.index)||0,true,{origin:String(c.origin||'Your selection')});break;
 case'queue-add':if(c.track)engine.add([c.track],c.where==='next'?'next':'end');break;
 case'queue-play-track':if(c.track){if(!engine.current())engine.setQueue([c.track],0,true);else{engine.add([c.track],'next');if(engine.snapshot().total>snapshot.total)engine.select(snapshot.index+1,true);}}break;
 case'queue-select':{const index=snapshot.queue.findIndex(t=>t.id===c.id);if(index>=0)engine.select(index,true);break;}
 case'queue-remove':engine.remove(String(c.id));break;
 case'queue-move':engine.move(String(c.id),String(c.target));break;
 case'queue-step':if(['next','up','down'].includes(c.direction))engine.moveStep(String(c.id),c.direction);break;
 default:if(['toggle','play','pause','previous','next','stop','shuffle','repeat','mute','volume','seek','undo'].includes(c.action))engine.command(c.action,c.value);
}}
window.addEventListener('storage',event=>{if(!['curatorr-theme','curatorr-brand-theme'].includes(event.key))return;const theme=localStorage.getItem('curatorr-theme'),brand=localStorage.getItem('curatorr-brand-theme');if(['day','night'].includes(theme))document.documentElement.dataset.theme=theme;if(brand)document.documentElement.dataset.brandTheme=brand;tell({type:'curatorr:theme',theme,brand});});
function navigate(value,push=true){const next=safePath(value);if(!next)return;preferences.close();closeQueue();playerSettings.close();path=next;const full=new URL(path,location.origin).pathname==='/listening-room';if(full){ensureRoom();host.seed();room.hidden=false;content.hidden=true;$('workspace-loading').hidden=roomReady;tell({type:'curatorr:room-visible',visible:true});}else{room.hidden=true;content.hidden=false;if(contentPath!==path){$('workspace-loading').hidden=false;contentPath=path;content.src=path;}else $('workspace-loading').hidden=true;tell({type:'curatorr:room-visible',visible:false});}if(push&&location.pathname+location.search+location.hash!==path)history.pushState({},'',path);render();}
function render(){flowRenderer?.update(playerAppearance.progressStyle==='flowing'&&!compact);document.body.classList.toggle('player-is-playing',!!state?.track&&!state.paused&&state.phase==='playing');mini.style.setProperty?.('--player-art',state?.track?'url("/api/music/thumb/track/'+encodeURIComponent(state.track.key)+'")':'none');$('mini-retry').hidden=!state?.canRetry;const visible=!!state?.track&&!compact;
 const header={type:'curatorr:header-state',compact,retracted:miniRetracted,track:state?.track?{key:state.track.key,title:state.track.title,artist:state.track.artist}:null,paused:state?.paused??true,canNext:!!state?.canNext};
 for(const frame of [content,room])frame.contentWindow?.postMessage(header,location.origin);
const contextual=!room.hidden&&roomNow.visible&&!!state?.track&&roomNow.key===String(state.track.key);$('mini-open').hidden=false;mini.classList.toggle('mini-contextual',contextual);mini.hidden=!visible;document.body.classList.toggle('has-mini',visible);if(!state)return;renderUpNext({button:$('mini-up-next'),image:$('mini-up-next-art'),label:$('mini-up-next-label'),title:$('mini-up-next-title')},state);const t=state.track;preferences.setTrack(canSave?t?.key||'':'');$('mini-queue').disabled=!state.total;$('mini-title').textContent=t?.title||'Listening Room';$('mini-artist').textContent=t?.artist||'';const art=$('mini-art');if(t){const src='/api/music/thumb/track/'+encodeURIComponent(t.key);if(art.getAttribute('src')!==src){art.hidden=false;art.src=src;art.onerror=()=>art.hidden=true;}}else art.hidden=true;if($('mini-play').getAttribute('aria-label')!==(state.paused?'Play':'Pause'))$('mini-play').innerHTML=state.paused?"<svg viewBox=\"0 0 24 24\" width=\"18\" height=\"18\" aria-hidden=\"true\" fill=\"none\" stroke=\"currentColor\" stroke-width=\"1.6\" stroke-linecap=\"round\" stroke-linejoin=\"round\"><path d=\"M8 5v14l11-7z\"/></svg>":"<svg viewBox=\"0 0 24 24\" width=\"18\" height=\"18\" aria-hidden=\"true\" fill=\"none\" stroke=\"currentColor\" stroke-width=\"1.6\" stroke-linecap=\"round\" stroke-linejoin=\"round\"><path d=\"M8 5v14M16 5v14\"/></svg>";$('mini-play').setAttribute('aria-label',state.paused?'Play':'Pause');$('mini-shuffle').setAttribute('aria-pressed',String(!!state.shuffle));$('mini-shuffle').disabled=!t;$('mini-repeat').setAttribute('aria-pressed',String((state.repeat||'off')!=='off'));$('mini-repeat').setAttribute('aria-label','Repeat '+(state.repeat||'off'));$('mini-repeat').disabled=!t;$('mini-repeat-one').hidden=state.repeat!=='one';$('mini-previous').disabled=!t;$('mini-next').disabled=!state.canNext;$('mini-play').disabled=!t;const duration=state.duration||0,position=state.position||0;$('mini-time').textContent=fmt(position)+' / '+fmt(duration);$('mini-seek').value=duration?String(Math.round(position/duration*1000)):'0';$('mini-seek').disabled=!state.seekable;$('mini-seek').setAttribute('aria-valuetext',fmt(position)+' of '+fmt(duration));for(const id of ['mini-wave-base','mini-wave-played'])$(id).setAttribute('d',progressPath(!state.paused&&playerAppearance.progressStyle!=='flowing',state.transitions?.peaks));$('mini-flow').style.clipPath=$('mini-wave-played').style.clipPath=`inset(0 ${duration?Math.max(0,100-position/duration*100):100}% 0 0)`;$('mini-volume').value=String(Math.round((state.volume??.65)*100));$('mini-mute').setAttribute('aria-label',state.muted?'Unmute':'Mute');const notice=['Ready to play in this browser.','Playing in this browser.','Paused.'].includes(state.status)?'':state.status||'';$('mini-status').textContent=notice;$('mini-status').hidden=!notice;const hasNotice=!!notice||!!state.canRetry;$('mini-notice').hidden=!hasNotice;document.body.classList.toggle('has-player-notice',hasNotice);}
function fmt(n){return Math.floor((n||0)/60)+':'+String(Math.floor((n||0)%60)).padStart(2,'0');}

window.addEventListener('curatorr:rating-changed',event=>{if(!event.detail?.relayed)for(const frame of [room,content])frame.contentWindow?.postMessage({type:'curatorr:rating-changed',...event.detail},location.origin);});
window.addEventListener('message',event=>{
 if(event.origin!==location.origin||![room.contentWindow,content.contentWindow].includes(event.source))return;const m=event.data||{};
 if(m.type==='curatorr:page'){
  if(m.identity&&m.identity!==identity){host.engine.command('stop');location.replace(safePath(m.path)||'/overview');return;}
  if(event.source===room.contentWindow){if(!room.hidden)$('workspace-loading').hidden=true;}
  else{const next=safePath(m.path);if(next){contentPath=next;if(content.hidden)return;path=next;history.replaceState({},'',next);document.title=m.title||'Curatorr';$('workspace-loading').hidden=true;render();}}
 }else if(m.type==='curatorr:room-ready'&&event.source===room.contentWindow){roomReady=true;tell({type:'curatorr:room-preferences',preferences:playerSettings.preferences()});if(!room.hidden)$('workspace-loading').hidden=true;tell({type:'curatorr:room-visible',visible:!room.hidden});tell({type:'curatorr:player-state',state:{...host.engine.snapshot(true),...state,canSave}});}
 else if(m.type==='curatorr:state-request')event.source.postMessage({type:'curatorr:player-state',state:{...host.engine.snapshot(true),canSave}},location.origin);
 else if(m.type==='curatorr:flow-request'&&event.source===room.contentWindow&&!room.hidden)tell({type:'curatorr:flow-frame',sample:host.sample(1)});
 else if(m.type==='curatorr:visualiser-request'&&event.source===room.contentWindow&&!room.hidden)tell({type:'curatorr:visualiser-frame',sample:host.sample([0,1,2].includes(m.mode)?m.mode:0)});
 else if(m.type==='curatorr:location'&&event.source===content.contentWindow&&!content.hidden){const next=safePath(m.path);if(next){path=next;contentPath=next;history[m.replace?'replaceState':'pushState']({},'',next);render();}}
 else if(m.type==='curatorr:rating-changed'){window.dispatchEvent(new CustomEvent('curatorr:rating-changed',{detail:{...m,relayed:true}}));for(const frame of [room,content])if(frame.contentWindow!==event.source)frame.contentWindow?.postMessage(m,location.origin);}
 else if(m.type==='curatorr:cache-option'&&event.source===room.contentWindow)host.setCacheEnabled(m.enabled!==false);
 else if(m.type==='curatorr:transition-option'&&event.source===room.contentWindow)host.setTransitionMode(m.mode);
 else if(m.type==='curatorr:sound-option'&&event.source===room.contentWindow)host.setSoundMode(m.mode);
 else if(m.type==='curatorr:radio-option'&&event.source===room.contentWindow)host.engine.command('radio',m.value);
 else if(m.type==='curatorr:sleep-option'&&event.source===room.contentWindow)host.engine.command('sleep',m.value);
 else if(m.type==='curatorr:cache-clear'&&event.source===room.contentWindow)host.clearCache();
 else if(m.type==='curatorr:header-ready')render();
 else if(m.type==='curatorr:mini-drawer'){miniRetracted=!!m.retracted;render();}
 else if(m.type==='curatorr:compact'){compact=!!m.compact;miniRetracted=false;preferences.close();render();}
 else if(m.type==='curatorr:now-playing-visible'&&event.source===room.contentWindow){roomNow={key:String(m.key||''),visible:m.visible===true};render();}
 else if(m.type==='curatorr:fullscreen-request'&&event.source===room.contentWindow&&!room.hidden){document.documentElement.requestFullscreen().catch(()=>tell({type:'curatorr:fullscreen-state',failed:true}));}
 else if(m.type==='curatorr:fullscreen-exit'&&event.source===room.contentWindow){if(document.fullscreenElement)document.exitFullscreen().catch(()=>{});}
 else if(m.type==='curatorr:open-player-settings'){closeQueue();playerSettings.open(()=>event.source.postMessage({type:'curatorr:settings-closed'},location.origin));}
 else if(m.type==='curatorr:open-queue')openQueue();
 else if(m.type==='curatorr:command'&&['toggle','previous','next','play','pause'].includes(m.action)){if(canSave)host.engine.command(m.action);else navigate('/listening-room');}
 else if(m.type==='curatorr:queue-command')queueCommand(m.command);
 else if(m.type==='curatorr:navigate')navigate(m.path);
 else if(m.type==='curatorr:leave'){host.engine.command('stop');const url=new URL(m.path,location.origin);if(url.origin===location.origin)location.assign(url.href);}
 else if(m.type==='curatorr:play'){if(canSave)host.playSelection(m.selection,['next','end','shuffle'].includes(m.mode)?m.mode:'play');else navigate('/listening-room');}
});
content.addEventListener('load',()=>{try{const url=new URL(content.contentWindow.location.href);if(url.origin!==location.origin||!routes.has(url.pathname)){host.engine.command('stop');if(url.origin===location.origin)location.replace(url.href);}}catch{}});
$('mini-compact').addEventListener('click',()=>{compact=true;miniRetracted=false;preferences.close();render();});$('mini-open').addEventListener('click',()=>navigate('/listening-room'));$('mini-queue').addEventListener('click',()=>openQueue());$('mini-up-next').addEventListener('click',()=>openQueue());
for(const [id,action]of [['mini-retry','retry'],['mini-play','toggle'],['mini-next','next'],['mini-previous','previous'],['mini-mute','mute'],['mini-shuffle','shuffle'],['mini-repeat','repeat']])$(id).addEventListener('click',()=>host.engine.command(action));
$('mini-seek').addEventListener('input',()=>host.engine.command('seek',Number($('mini-seek').value)/1000));$('mini-volume').addEventListener('input',()=>host.engine.command('volume',Number($('mini-volume').value)/100));
document.addEventListener('keydown',event=>{if(event.key==='Escape'&&document.fullscreenElement&&!document.querySelector('dialog[open],:popover-open')){event.preventDefault();document.exitFullscreen().catch(()=>{});}});
document.addEventListener('fullscreenchange',()=>tell({type:'curatorr:fullscreen-state',active:!!document.fullscreenElement}));
window.addEventListener('popstate',()=>navigate(location.pathname+location.search+location.hash,false));window.addEventListener('beforeunload',event=>{if(state&&!state.paused){event.preventDefault();event.returnValue='';}});window.addEventListener('pagehide',()=>{flowRenderer.destroy();host.destroy();});
const initial=new URLSearchParams(location.search),start=safePath(initial.get('path'))||'/listening-room';history.replaceState({},'',start);navigate(start,false);
