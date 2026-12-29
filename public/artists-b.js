(() => {
  if (!document.querySelector('#artists-b-filters')) return;
  let timer, controller, view='artwork';
  try { view=localStorage.getItem('curatorr-b-artists-view')==='table'?'table':'artwork'; } catch {}
  function applyView() {
    const page=document.querySelector('.artists-b-page');
    page.classList.toggle('b-artist-table',view==='table');
    page.querySelectorAll('[data-artist-view]').forEach(button=>button.setAttribute('aria-pressed',String(button.dataset.artistView===view)));
    page.querySelector('.artist-view-label').textContent=view==='table'?'Table view':'Artwork view';
    page.querySelector('.artists-table-view').hidden=view!=='table';
    page.querySelector('.artist-gallery').hidden=view!=='artwork';
  }
  const filters=()=>'/library?'+new URLSearchParams(new FormData(document.querySelector('#artists-b-filters')));
  async function update(url,{push=false,restoreFocus=false,historyChange=true}={}) {
    controller?.abort(); const current=new AbortController();controller=current;
    const previous=document.querySelector('.artists-b-page');previous.setAttribute('aria-busy','true');
    try {
      const response=await fetch(url,{headers:{Accept:'text/html'},signal:current.signal});
      if (!response.ok) throw Error('Artists could not be loaded. Please try again.');
      const html=await response.text();if(current.signal.aborted)return;
      const next=new DOMParser().parseFromString(html,'text/html').querySelector('.artists-b-page');
      if(!next)throw Error('Refresh the page to sign in again.');
      const input=document.querySelector('#artist-search'),focused=restoreFocus&&document.activeElement===input,selection=[input.selectionStart,input.selectionEnd];
      previous.replaceWith(next);applyView();
      if(historyChange)history[push?'pushState':'replaceState'](null,'',url);
      if(focused){const search=document.querySelector('#artist-search');search.focus();if(selection.every(v=>v!=null))search.setSelectionRange(...selection);}
    } catch(error) {if(error.name!=='AbortError')document.querySelector('#artists-action-status').textContent=error.message;}
    finally {if(controller===current){document.querySelector('.artists-b-page').removeAttribute('aria-busy');controller=null;}}
  }
  document.addEventListener('input',event=>{if(event.target.id!=='artist-search'||event.isComposing)return;clearTimeout(timer);controller?.abort();timer=setTimeout(()=>update(filters(),{restoreFocus:true}),220);});
  document.addEventListener('change',event=>{if(event.target.closest('#artists-b-filters')&&event.target.matches('select')){clearTimeout(timer);update(filters());}});
  document.addEventListener('submit',event=>{if(event.target.id==='artists-b-filters'){event.preventDefault();clearTimeout(timer);update(filters(),{restoreFocus:true});}});
  document.addEventListener('click',async event=>{
    const mode=event.target.closest('[data-artist-view]');
    if(mode){view=mode.dataset.artistView;applyView();try{localStorage.setItem('curatorr-b-artists-view',view);}catch{}return;}
    const nav=event.target.closest('.artists-b-page a');
    if(nav&&!event.ctrlKey&&!event.metaKey&&!event.shiftKey&&!event.altKey&&event.button===0){const url=new URL(nav.href);if(url.pathname==='/library'&&url.searchParams.get('tab')==='artists'){event.preventDefault();clearTimeout(timer);update(nav.href,{push:true});return;}}
    const button=event.target.closest('[data-artist-reset]');
    if(!button||button.disabled)return;
    const name=button.dataset.artistReset,status=document.querySelector('#artists-action-status');
    button.disabled=true;button.textContent='Resetting…';status.textContent='';
    try {
      const response=await fetch('/api/music/artists/'+encodeURIComponent(name)+'/reset-skips',{method:'POST',headers:{'Content-Type':'application/json','X-CSRF-Token':document.querySelector('#artists-b-csrf').value}});
      if(!response.ok)throw Error('Unable to reset skips. Please try again.');
      location.reload();
    } catch(error){status.textContent=error.message;button.disabled=false;button.textContent='Reset skips';}
  });
  window.addEventListener('popstate',()=>{clearTimeout(timer);update(location.href,{historyChange:false});});
  applyView();
  window.addEventListener('curatorr:rating-changed',event=>{const form=document.querySelector('#artists-b-filters');if(event.detail?.kind==='artist'&&form?.querySelector('[name="filter"]')?.value==='favourites')form.requestSubmit();});
})();
