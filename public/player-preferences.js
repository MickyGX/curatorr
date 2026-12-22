import {watchRatings,announceRating} from './rating-sync.js';
export function createMiniPreferences({document,fetch,csrf}) {
 const $=id=>document.getElementById(id),root=$('mini-feedback'),star=$('mini-rating'),heart=$('mini-favourite'),menu=$('mini-rating-menu'),fill=$('mini-rating-fill'),status=$('mini-feedback-status');
 const options=Array.from(menu.querySelectorAll('[data-mini-rating]')).sort((a,b)=>Number(b.dataset.miniRating)-Number(a.dataset.miniRating));
 let key='',version=0,data={rating:0,favourite:false},loading=false,saving=false,controller;
 const announce=(text,error=false)=>{status.textContent=text;status.classList.toggle('is-error',error);};
 function render(){
  star.disabled=heart.disabled=!key||loading||saving;
  fill.style.clipPath='inset('+(100-data.rating*20)+'% 0 0 0)';
  $('mini-rating-value').textContent=data.rating?String(data.rating):'';
  star.setAttribute('aria-label',data.rating?'Rating: '+data.rating+' of 5 stars. Change rating':'Rate track');
  star.title=data.rating?data.rating+' of 5 stars':'Rate track';
  heart.setAttribute('aria-pressed',String(data.favourite));
  heart.setAttribute('aria-label',data.favourite?'Remove from favourites':'Favourite track');
  heart.title=data.favourite?'Remove from favourites':'Favourite track';
  for(const button of options){const rating=Number(button.dataset.miniRating);button.disabled=loading||saving;button.classList.toggle('is-filled',rating>0&&rating<=data.rating);if(rating)button.setAttribute('aria-checked',String(rating===Math.round(data.rating)));}
 }
 function close(focus=false){menu.hidden=true;star.setAttribute('aria-expanded','false');if(focus&&!star.disabled)star.focus();}
 function open(){if(star.disabled)return;announce('');menu.hidden=false;star.setAttribute('aria-expanded','true');(options.find(b=>Number(b.dataset.miniRating)===Math.round(data.rating)&&data.rating>0)||options.find(b=>Number(b.dataset.miniRating)===1)).focus();}
 async function load(selected,token){
  try{const response=await fetch('/api/player/preferences/'+encodeURIComponent(selected),{signal:controller.signal});const value=await response.json();if(!response.ok)throw Error(value.error||'Ratings could not be loaded.');if(token!==version)return;data=value;announce('');}
  catch(error){if(token!==version||error.name==='AbortError')return;announce(error.message,true);}
  finally{if(token===version){loading=false;render();}}
 }
 async function save(change,focus=false){
  if(!key||loading||saving)return;const selected=key,token=version;saving=true;close();announce('');render();
  try{const response=await fetch('/api/player/preferences/'+encodeURIComponent(selected),{method:'POST',headers:{'Content-Type':'application/json','X-CSRF-Token':csrf},body:JSON.stringify({...change,_csrf:csrf})});const value=await response.json();if(!response.ok)throw Error(value.error||'Your choice could not be saved.');announceRating(document.defaultView,{kind:'track',key:selected},value);if(token!==version)return;data=value;announce('rating'in change?(value.rating?'Rating saved.':'Rating cleared.'):(value.favourite?'Added to favourites.':'Removed from favourites.'));}
  catch(error){if(token===version)announce(error.message,true);}
  finally{if(token===version){saving=false;render();if(focus)star.focus();}}
 }
 star.addEventListener('click',()=>menu.hidden?open():close());
 star.addEventListener('keydown',event=>{if(['ArrowUp','ArrowDown'].includes(event.key)){event.preventDefault();open();}});
 heart.addEventListener('click',()=>save({favourite:!data.favourite}));
 for(const button of options)button.addEventListener('click',()=>save({rating:Number(button.dataset.miniRating)},true));
 menu.addEventListener('keydown',event=>{
  if(event.key==='Escape'){event.preventDefault();close(true);return;}
  if(event.key==='Tab'){close();return;}
  const current=options.indexOf(document.activeElement);let next;
  if(['ArrowRight','ArrowDown'].includes(event.key))next=(current+1)%options.length;
  if(['ArrowLeft','ArrowUp'].includes(event.key))next=(current+options.length-1)%options.length;
  if(event.key==='Home')next=0;if(event.key==='End')next=options.length-1;
  if(next!==undefined){event.preventDefault();options[next].focus();}
 });
 document.addEventListener('click',event=>{if(!root.contains(event.target))close();});
 function refresh(){if(key&&!saving){controller?.abort();controller=new AbortController();version++;loading=true;render();load(key,version);}}
 watchRatings(document.defaultView,{live:()=>root.isConnected,item:()=>({kind:'track',key}),update:value=>{if(value&&!saving){version++;controller?.abort();loading=false;data=value;announce('');render();}},refresh});
 return {refresh,setTrack(value){const next=String(value||'');if(next===key)return;key=next;version++;controller?.abort();controller=new AbortController();close();saving=false;loading=Boolean(key);data={rating:0,favourite:false};announce('');render();if(key)load(key,version);},close};
}
