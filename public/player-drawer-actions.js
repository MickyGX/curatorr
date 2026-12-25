import {appendItemRatingActions} from './item-rating-actions.js';
// Shared playback actions for detail drawers and dynamically loaded track rows.
export function positionPlayerMenu(menu,trigger,window) {
 const rect=trigger.getBoundingClientRect(),size=menu.getBoundingClientRect();
 menu.style.left=Math.max(8,Math.min(window.innerWidth-size.width-8,rect.right-size.width))+'px';
 const below=rect.bottom+6,top=below+size.height<=window.innerHeight-8?below:rect.top-size.height-6;
 menu.style.top=Math.max(8,Math.min(window.innerHeight-size.height-8,top))+'px';
}
export function installDrawerQueueActions(document) {
 if(document.getElementById('drawer-queue-menu'))return;
 const window=document.defaultView,selector='.drawer-art-play[data-player-kind]';let trigger=null;
 const dots='<svg viewBox="0 0 24 24" aria-hidden="true" fill="currentColor"><circle cx="5" cy="12" r="1.8"/><circle cx="12" cy="12" r="1.8"/><circle cx="19" cy="12" r="1.8"/></svg>';
 const menu=document.createElement('div');menu.id='drawer-queue-menu';menu.className='player-queue-menu';menu.setAttribute('popover','auto');menu.setAttribute('role','menu');menu.hidden=true;document.body.append(menu);
 function close(){const restore=menu.contains(document.activeElement);if(menu.matches(':popover-open'))menu.hidePopover();menu.hidden=true;trigger?.setAttribute('aria-expanded','false');if(restore&&trigger?.isConnected)trigger.focus();}
 menu.addEventListener('toggle',()=>{if(!menu.matches(':popover-open'))trigger?.setAttribute('aria-expanded','false');});
 function open(button,selection){if(trigger===button&&menu.matches(':popover-open')){close();return;}close();trigger=button;(button.closest('dialog[open]')||document.body).append(menu);menu.replaceChildren();
  for(const [mode,label]of [['next','Play next'],['end','Add to queue']]){const action=document.createElement('button');action.type='button';action.textContent=label;action.setAttribute('role','menuitem');for(const key of ['playerKind','playerKey','playerArtist','playerAlbum'])action.dataset[key]=selection[key]||'';action.dataset.playerMode=mode;action.addEventListener('curatorr:before-play',close);menu.append(action);}
  appendItemRatingActions(menu,selection,{document,fetch:window.fetch.bind(window),csrf:document.querySelector('meta[name="csrf-token"]')?.content||document.querySelector('[name="_csrf"]')?.value||'',onLayout:()=>{if(menu.matches(':popover-open'))positionPlayerMenu(menu,button,window);}});
  menu.hidden=false;menu.showPopover();positionPlayerMenu(menu,button,window);button.setAttribute('aria-expanded','true');menu.querySelector('button').focus();
 }
 function enhance(play){play.innerHTML='<svg viewBox="0 0 24 24" aria-hidden="true"><path d="M6 3.5 21 12 6 20.5Z" fill="#fff"/></svg>';const card=play.closest('.plex-modal,.overview-playlist-card,.b-playlist-dialog,dialog'),header=card?.querySelector('.plex-modal-header,.overview-playlist-header,.b-playlist-card-header');if(!header||header.querySelector('.drawer-queue-action'))return;
  header.classList.add('has-drawer-menu');const button=document.createElement('button');button.type='button';button.className='drawer-queue-action';button.setAttribute('aria-label','More options');button.setAttribute('aria-haspopup','menu');button.setAttribute('aria-controls',menu.id);button.setAttribute('aria-expanded','false');button.title='More options';button.innerHTML=dots;header.append(button);
  button.addEventListener('click',()=>{const current=card.querySelector(selector);if(current)open(button,current.dataset);});
 }
 function enhanceTrackRow(row){const key=row.dataset.playerTrackKey||row.dataset.ratingKey;if(!key||row.querySelector('[data-player-row-key]'))return;const button=document.createElement('button');button.type='button';button.className='player-row-queue';button.dataset.playerRowKey=key;button.setAttribute('aria-label','Track options for '+(row.dataset.playerTrackTitle||row.querySelector('.cur-track-titletext')?.textContent||'Unknown track'));button.setAttribute('aria-haspopup','menu');button.setAttribute('aria-expanded','false');button.setAttribute('aria-controls',menu.id);button.innerHTML=dots;(row.querySelector('.cur-pl-col-act')||row).append(button);}
 const trackRows='.player-track-row[data-player-track-key],.cur-pl-row[data-rating-key]';
 function scan(node){if(node.nodeType===1&&node.matches(trackRows))enhanceTrackRow(node);node.querySelectorAll?.(trackRows).forEach(enhanceTrackRow);if(node.nodeType===1&&node.matches(selector))enhance(node);node.querySelectorAll?.(selector).forEach(enhance);}
 document.addEventListener('click',event=>{const button=event.target.closest('[data-player-row-key],[data-player-menu-kind]');if(!button)return;event.preventDefault();event.stopPropagation();open(button,{playerKind:button.dataset.playerMenuKind||'track',playerKey:button.dataset.playerRowKey||'',playerArtist:button.dataset.playerMenuArtist||'',playerAlbum:button.dataset.playerMenuAlbum||''});});
 document.addEventListener('close',event=>{if(event.target.contains?.(menu))close();},true);
 const reposition=()=>{if(trigger?.isConnected&&menu.matches(':popover-open'))positionPlayerMenu(menu,trigger,window);};window.addEventListener('resize',reposition);document.addEventListener('scroll',reposition,true);
 scan(document);
 new window.MutationObserver(records=>{for(const record of records)for(const node of record.addedNodes)scan(node);if(trigger&&!trigger.isConnected)close();}).observe(document.body,{childList:true,subtree:true});
}
