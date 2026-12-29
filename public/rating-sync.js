// One registry per window; disconnected menus are pruned without retaining their DOM.
const registries=new WeakMap();
export function sameRatedItem(a,b){return a?.kind===b?.kind&&(a.kind==='track'?String(a.key)===String(b.key):String(a.artist||'').toLowerCase()===String(b.artist||'').toLowerCase()&&(a.kind!=='album'||String(a.album||'').toLowerCase()===String(b.album||'').toLowerCase()));}
export function watchRatings(window,entry){
 let entries=registries.get(window);
 if(!entries){entries=new Set();registries.set(window,entries);
  const visit=fn=>{for(const e of entries){if(!e.live())entries.delete(e);else fn(e);}};
  window.addEventListener('curatorr:rating-changed',event=>visit(e=>{if(sameRatedItem(e.item(),event.detail))e.update(event.detail.preferences);}));
  window.addEventListener('focus',()=>visit(e=>e.refresh()));
 }
 // Prune at registration as well as notification, even if no changes are made.
 for(const e of entries)if(!e.live())entries.delete(e);
 entries.add(entry);return ()=>entries.delete(entry);
}
export function announceRating(window,item,preferences){window.dispatchEvent(new window.CustomEvent('curatorr:rating-changed',{detail:{...item,preferences}}));}
