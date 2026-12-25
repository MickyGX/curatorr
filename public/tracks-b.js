(() => {
 if(!document.getElementById('tracks-b-dialog'))return;const status=document.getElementById('tracks-update-status');
 let timer,controller,view='artwork';try{view=localStorage.getItem('curatorr-b-tracks-view')==='table'?'table':'artwork';}catch{}
 function applyView(){const page=document.querySelector('.tracks-b-page');page.classList.toggle('b-track-table',view==='table');page.querySelectorAll('[data-track-view]').forEach(b=>b.setAttribute('aria-pressed',String(b.dataset.trackView===view)));page.querySelector('.track-view-label').textContent=view==='table'?'Table view':'Artwork view';page.querySelector('.tracks-table-view').hidden=view!=='table';}
 async function update(url,{mode='replace',searchFocus=false}={}){
   controller?.abort();const current=new AbortController();controller=current;status.textContent='';status.classList.remove('is-error');const previous=document.querySelector('.tracks-b-page');previous.setAttribute('aria-busy','true');
   try{const response=await fetch(url,{headers:{Accept:'text/html'},signal:current.signal});if(!response.ok)throw Error('Tracks could not be loaded.');const html=await response.text();if(current.signal.aborted)return false;const next=new DOMParser().parseFromString(html,'text/html').querySelector('.tracks-b-page');if(!next)throw Error('Refresh the page to sign in again.');const input=document.getElementById('track-search'),restore=searchFocus&&document.activeElement===input,selection=[input.selectionStart,input.selectionEnd];previous.replaceWith(next);if(mode!=='none')history[mode==='push'?'pushState':'replaceState'](null,'',url);applyView();status.textContent=next.querySelector('.table-count>span').textContent;if(restore){const search=document.getElementById('track-search');search.focus();if(selection.every(v=>v!=null))search.setSelectionRange(...selection);}return true;
   }catch(error){if(error.name!=='AbortError'){status.classList.add('is-error');status.textContent=error.message;}return false;}finally{if(controller===current){document.querySelector('.tracks-b-page').removeAttribute('aria-busy');controller=null;}}
 }
 const filters=()=>'/library?'+new URLSearchParams(new FormData(document.getElementById('tracks-b-filters'))).toString();
 document.addEventListener('input',event=>{if(event.target.id!=='track-search'||event.isComposing)return;clearTimeout(timer);controller?.abort();timer=setTimeout(()=>update(filters(),{searchFocus:true}),220);});
 document.addEventListener('change',event=>{if(event.target.closest('#tracks-b-filters')&&event.target.tagName==='SELECT'){clearTimeout(timer);update(filters());}});
 document.addEventListener('submit',event=>{if(event.target.id==='tracks-b-filters'){event.preventDefault();clearTimeout(timer);update(filters(),{searchFocus:true});}});
 document.addEventListener('click',async event=>{
   const mode=event.target.closest('[data-track-view]');if(mode){view=mode.dataset.trackView;applyView();try{localStorage.setItem('curatorr-b-tracks-view',view);}catch{}return;}
   const nav=event.target.closest('a[data-track-nav]');if(nav&&!event.ctrlKey&&!event.metaKey&&!event.shiftKey&&!event.altKey&&event.button===0){event.preventDefault();clearTimeout(timer);update(nav.href,{mode:'push'});return;}
   const trigger=event.target.closest('[data-track-key]');if(trigger)window.CuratorrTrackDrawer.open(trigger.dataset.trackKey,trigger);
 });
 window.CuratorrLibraryRefresh=()=>update(location.href,{mode:'none'});
 window.addEventListener('popstate',()=>{clearTimeout(timer);update(location.href,{mode:'none'});});applyView();
  window.addEventListener('curatorr:rating-changed',event=>{const form=document.querySelector('#tracks-b-filters');if(event.detail?.kind==='track'&&form?.querySelector('[name="scope"]')?.value==='favourites')form.requestSubmit();});
})();
