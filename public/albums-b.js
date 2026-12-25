(() => {
  if (!document.querySelector('#albums-b-filters')) return;
  let timer, controller, view='artwork';
  try { view=localStorage.getItem('curatorr-b-albums-view')==='table'?'table':'artwork'; } catch {}
  function applyView() {
    const page=document.querySelector('.albums-b-page');
    page.classList.toggle('b-album-table',view==='table');
    page.querySelectorAll('[data-album-view]').forEach(button=>button.setAttribute('aria-pressed',String(button.dataset.albumView===view)));
    page.querySelector('.album-view-label').textContent=view==='table'?'Table view':'Artwork view';
    page.querySelector('.albums-table-view').hidden=view!=='table';
    page.querySelector('.library-album-gallery').hidden=view!=='artwork';
  }
  const filters=()=>'/library?'+new URLSearchParams(new FormData(document.querySelector('#albums-b-filters')));
  async function update(url,{push=false,restoreFocus=false,historyChange=true}={}) {
    controller?.abort(); const current=new AbortController();controller=current;
    const previous=document.querySelector('.albums-b-page');previous.setAttribute('aria-busy','true');
    try {
      const response=await fetch(url,{headers:{Accept:'text/html'},signal:current.signal});
      if (!response.ok) throw Error('Albums could not be loaded. Please try again.');
      const html=await response.text();if(current.signal.aborted)return;
      const next=new DOMParser().parseFromString(html,'text/html').querySelector('.albums-b-page');
      if(!next)throw Error('Refresh the page to sign in again.');
      const input=document.querySelector('#album-search'),focused=restoreFocus&&document.activeElement===input,selection=[input.selectionStart,input.selectionEnd];
      previous.replaceWith(next);applyView();
      if(historyChange)history[push?'pushState':'replaceState'](null,'',url);
      if(focused){const search=document.querySelector('#album-search');search.focus();if(selection.every(v=>v!=null))search.setSelectionRange(...selection);}
    } catch(error) {if(error.name!=='AbortError')document.querySelector('#albums-action-status').textContent=error.message;}
    finally {if(controller===current){document.querySelector('.albums-b-page').removeAttribute('aria-busy');controller=null;}}
  }
  document.addEventListener('input',event=>{if(event.target.id!=='album-search'||event.isComposing)return;clearTimeout(timer);controller?.abort();timer=setTimeout(()=>update(filters(),{restoreFocus:true}),220);});
  document.addEventListener('change',event=>{if(event.target.closest('#albums-b-filters')&&event.target.matches('select')){clearTimeout(timer);update(filters());}});
  document.addEventListener('submit',event=>{if(event.target.id==='albums-b-filters'){event.preventDefault();clearTimeout(timer);update(filters(),{restoreFocus:true});}});
  document.addEventListener('click',async event=>{
    const mode=event.target.closest('[data-album-view]');
    if(mode){view=mode.dataset.albumView;applyView();try{localStorage.setItem('curatorr-b-albums-view',view);}catch{}return;}
    const nav=event.target.closest('.albums-b-page a');
    if(nav&&!event.ctrlKey&&!event.metaKey&&!event.shiftKey&&!event.altKey&&event.button===0){const url=new URL(nav.href);if(url.pathname==='/library'&&url.searchParams.get('tab')==='albums'){event.preventDefault();clearTimeout(timer);update(nav.href,{push:true});return;}}
  });
  window.addEventListener('popstate',()=>{clearTimeout(timer);update(location.href,{historyChange:false});});
  applyView();
  window.addEventListener('curatorr:rating-changed',event=>{const form=document.querySelector('#albums-b-filters');if(event.detail?.kind==='album'&&form?.querySelector('[name="filter"]')?.value==='favourites')form.requestSubmit();});
})();
