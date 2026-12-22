// One shared queue menu for every artwork play control, including lazy drawers.
export function installDrawerQueueActions(document) {
 if(document.getElementById('drawer-queue-menu'))return;
 const window=document.defaultView,selector='.drawer-art-play[data-player-kind]';let trigger=null;
 const menu=document.createElement('div');menu.id='drawer-queue-menu';menu.className='player-queue-menu';menu.setAttribute('popover','auto');menu.setAttribute('role','menu');menu.hidden=true;document.body.append(menu);
 function close(){const restore=menu.contains(document.activeElement);if(menu.matches(':popover-open'))menu.hidePopover();menu.hidden=true;trigger?.setAttribute('aria-expanded','false');if(restore&&trigger?.isConnected)trigger.focus();}
 menu.addEventListener('toggle',()=>{if(!menu.matches(':popover-open'))trigger?.setAttribute('aria-expanded','false');});
 function enhance(play){const art=play.parentElement;if(!art||art.querySelector(':scope > .drawer-queue-action'))return;
  const button=document.createElement('button');button.type='button';button.className='drawer-queue-action';button.setAttribute('aria-label','Queue options');button.setAttribute('aria-haspopup','menu');button.setAttribute('aria-controls',menu.id);button.setAttribute('aria-expanded','false');button.title='Play next or add to queue';button.innerHTML='<svg viewBox="0 0 24 24" aria-hidden="true" fill="none" stroke="currentColor" stroke-width="1.6" stroke-linecap="round"><path d="M3 6h18M3 12h12M3 18h8M18 13v8m-4-4h8"/></svg>';art.append(button);
  button.addEventListener('click',()=>{const current=art.querySelector(selector);if(!current)return;if(trigger===button&&menu.matches(':popover-open')){close();return;}close();trigger=button;(button.closest('dialog[open]')||document.body).append(menu);menu.replaceChildren();
   for(const [mode,label]of [['next','Play next'],['end','Add to queue']]){const action=document.createElement('button');action.type='button';action.textContent=label;action.setAttribute('role','menuitem');for(const key of ['playerKind','playerKey','playerArtist','playerAlbum'])action.dataset[key]=current.dataset[key]||'';action.dataset.playerMode=mode;action.addEventListener('curatorr:before-play',close);menu.append(action);}
   const rect=button.getBoundingClientRect();menu.style.left=Math.max(8,Math.min(window.innerWidth-198,rect.right-190))+'px';menu.style.top=Math.max(8,Math.min(window.innerHeight-100,rect.bottom+5))+'px';menu.hidden=false;menu.showPopover();button.setAttribute('aria-expanded','true');menu.querySelector('button').focus();
  });
 }
 function scan(node){if(node.nodeType===1&&node.matches(selector))enhance(node);node.querySelectorAll?.(selector).forEach(enhance);}
 document.addEventListener('close',event=>{if(event.target.contains?.(menu))close();},true);
 scan(document);
 new window.MutationObserver(records=>{for(const record of records)for(const node of record.addedNodes)scan(node);if(trigger&&!trigger.isConnected)close();}).observe(document.body,{childList:true,subtree:true});
}
