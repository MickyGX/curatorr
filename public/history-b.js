(() => {
 const dialog=document.getElementById('history-event-dialog');if(!dialog)return;
 let timer,controller,returnFocus;
 const status=document.getElementById('history-update-status');
 async function update(url,{mode='replace',searchFocus=false}={}) {
   controller?.abort();const current=new AbortController();controller=current;status.classList.remove('is-error');status.textContent='';
   const previous=document.querySelector('.history-b:not(dialog)');previous?.setAttribute('aria-busy','true');
   try {
     const response=await fetch(url,{headers:{Accept:'text/html'},signal:current.signal});
     if(!response.ok)throw Error('History could not be loaded.');
     const html=await response.text();if(current.signal.aborted)return;
     const next=new DOMParser().parseFromString(html,'text/html').querySelector('.history-b:not(dialog)');
     if(!next)throw Error('History could not be loaded. Refresh the page to sign in again.');
     const input=document.getElementById('history-search'),restoreSearch=searchFocus&&document.activeElement===input,selection=input?[input.selectionStart,input.selectionEnd]:null;
     previous.replaceWith(next);if(mode!=='none')history[mode==='push'?'pushState':'replaceState'](null,'',url);
     status.textContent=next.querySelector('.table-footer>span')?.textContent||'History updated.';
     if(restoreSearch){const search=document.getElementById('history-search');search.focus();if(selection?.every(v=>v!=null))search.setSelectionRange(...selection);}
   }catch(error){if(error.name!=='AbortError'){status.classList.add('is-error');status.textContent=error.message;}}
   finally{if(controller===current){document.querySelector('.history-b:not(dialog)')?.removeAttribute('aria-busy');controller=null;}}
 }
 function filters(){const form=document.getElementById('history-filters');return '/history?'+new URLSearchParams(new FormData(form)).toString();}
 document.addEventListener('input',event=>{if(event.target.id!=='history-search'||event.isComposing)return;clearTimeout(timer);controller?.abort();timer=setTimeout(()=>update(filters(),{searchFocus:true}),220);});
 document.addEventListener('change',event=>{if(event.target.id==='history-outcome'){clearTimeout(timer);update(filters());}});
 document.addEventListener('submit',event=>{if(event.target.id==='history-filters'){event.preventDefault();clearTimeout(timer);update(filters(),{searchFocus:true});}});
 document.addEventListener('click',event=>{
   const link=event.target.closest('a[data-history-nav]');if(link&&!event.ctrlKey&&!event.metaKey&&!event.shiftKey&&!event.altKey&&event.button===0){event.preventDefault();clearTimeout(timer);update(link.href,{mode:'push'});return;}
   const row=event.target.closest('[data-history-event]');if(!row)return;
   const template=document.getElementById('history-event-'+row.dataset.historyEvent);if(!template)return;
   returnFocus=row;dialog.replaceChildren(template.content.cloneNode(true));window.CuratorrDetailDrawer?.prepare(dialog);dialog.showModal();
 });
 dialog.addEventListener('close',()=>{returnFocus?.focus();});
 dialog.addEventListener('click',event=>{if(event.target!==dialog)return;const box=dialog.getBoundingClientRect();if(event.clientX<box.left||event.clientX>box.right||event.clientY<box.top||event.clientY>box.bottom)dialog.close();});
 window.addEventListener('popstate',()=>{clearTimeout(timer);update(location.href,{mode:'none'});});
})();
