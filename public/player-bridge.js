import {installDrawerQueueActions} from './player-drawer-actions.js';
import {installHeaderPlayer} from './player-header.js';
const routes=new Set(['/overview','/report','/discover','/history','/playlists','/library','/tracks','/artists','/settings','/user-settings','/users','/blend','/listening-room']);
const localPath=url=>url.pathname+url.search+url.hash;
if(document.body.classList.contains('ui-next')){
  if(window===window.top&&routes.has(location.pathname))location.replace('/listening-workspace?path='+encodeURIComponent(localPath(location)));
  else if(window!==window.parent){
    document.documentElement.dataset.playerWorkspace="1";
    const send=message=>parent.postMessage(message,location.origin);
    installHeaderPlayer(document,send);
    let settingsTrigger;
    window.addEventListener('message',event=>{if(event.origin===location.origin&&event.source===parent&&event.data?.type==='curatorr:settings-closed')settingsTrigger?.focus();});
    function settingsEntry(){
      const server=document.querySelector('.b-settings-categories'),profile=document.querySelector('.b-profile-sections'),nav=server||profile;if(!nav)return;
      const button=document.createElement('button');button.type='button';button.dataset.openPlayerSettings='';button.setAttribute('aria-haspopup','dialog');
      if(server){button.className='b-settings-category settings-choice';const icon=document.createElement('img');icon.src='/icons/next/settings.svg';icon.alt='';const title=document.createElement('h3');title.textContent='Player';const help=document.createElement('p');help.textContent='Playback, radio and visuals';button.append(icon,title,help);}else{button.textContent='Player';}
      nav.append(button);
    }
    if(document.readyState==='complete')settingsEntry();else document.addEventListener('DOMContentLoaded',settingsEntry,{once:true});
    installDrawerQueueActions(document);
    window.addEventListener('curatorr:rating-changed',event=>{if(!event.detail?.relayed)send({type:'curatorr:rating-changed',...event.detail});});
    window.addEventListener('message',event=>{if(event.origin===location.origin&&event.source===parent&&event.data?.type==='curatorr:rating-changed')window.dispatchEvent(new CustomEvent('curatorr:rating-changed',{detail:{...event.data,relayed:true}}));});
    send({type:'curatorr:page',path:localPath(location),title:document.title,identity:document.querySelector('meta[name="curatorr-player-identity"]')?.content||''});
    for(const method of ['pushState','replaceState']){const original=history[method];history[method]=function(...args){const result=original.apply(this,args);send({type:'curatorr:location',path:localPath(location),title:document.title,replace:method==='replaceState'});return result;};}
    document.addEventListener('click',event=>{
      if(event.ctrlKey||event.metaKey||event.shiftKey||event.altKey)return;
      const settings=event.target.closest('[data-open-player-settings]');if(settings){settingsTrigger=settings;event.preventDefault();send({type:'curatorr:open-player-settings'});return;}
      const play=event.target.closest('[data-player-kind]');
      if(play){play.dispatchEvent(new Event('curatorr:before-play'));event.preventDefault();event.stopImmediatePropagation();send({type:'curatorr:play',mode:['next','end','shuffle'].includes(play.dataset.playerMode)?play.dataset.playerMode:'play',selection:{kind:play.dataset.playerKind,key:play.dataset.playerKey||'',artist:play.dataset.playerArtist||'',album:play.dataset.playerAlbum||''}});return;}
      if(event.target.closest('[data-cur-overview-kind]'))return;
      const link=event.target.closest('a[href]');if(!link||event.defaultPrevented||event.button!==0||event.ctrlKey||event.metaKey||event.shiftKey||event.altKey||link.hasAttribute('download')||link.target==='_blank')return;
      const url=new URL(link.href,location.href);if(url.origin!==location.origin||!['http:','https:'].includes(url.protocol)||url.pathname.startsWith('/api/'))return;
      if(url.pathname===location.pathname&&url.search===location.search&&url.hash)return;
      link.dispatchEvent(new Event('curatorr:before-navigate'));
      event.preventDefault();event.stopImmediatePropagation();send({type:routes.has(url.pathname)&&url.searchParams.get('ui')!=='classic'?'curatorr:navigate':'curatorr:leave',path:localPath(url)});
    },true);
  }
}
export {routes};
